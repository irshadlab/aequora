use super::*;
use aequora_store_postgres::feed_store::{
    OrderedHistoryBoundary, OrderedScopeEvent, PostgresOrderedScopeProjection,
};

struct OrderedProjection {
    consumer: ConsumerId,
    expected: Vec<EventId>,
    fail: bool,
}

#[async_trait::async_trait]
impl PostgresOrderedScopeProjection for OrderedProjection {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[OrderedScopeEvent],
    ) -> Result<(), FeedError> {
        assert_eq!(
            events
                .iter()
                .map(|entry| entry.event.event_id)
                .collect::<Vec<_>>(),
            self.expected
        );
        for entry in events {
            sqlx::query("INSERT INTO feed_test_projection (consumer_id,event_id) VALUES ($1,$2)")
                .bind(self.consumer.as_uuid())
                .bind(entry.event.event_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(|_| FeedError::EffectNotDurable)?;
        }
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scopes = [SyncScopeId::new(), SyncScopeId::new()];
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let mut spec = registration(tenant)?;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    spec.bootstrap = ConsumerBootstrapMode::CurrentOnly;
    spec.authorization.can_skip_history = true;
    let historical = commit(authority, tenant, scopes[0], 2)?;
    backend.commit_operation(historical.clone()).await?;
    let start = store
        .register_ordered_scopes(&spec, tenant, &scopes)
        .await?;

    // An earlier insert on another scope becomes visible only after its transaction commits.
    let first_insert = commit(authority, tenant, scopes[0], 2)?;
    let first_commit = commit(authority, tenant, scopes[1], 2)?;
    let mut pending = backend.pool().begin().await?;
    SqlxPostgresBackend::publish_in_transaction(&mut pending, &first_insert, &first_insert.payload)
        .await?;
    backend.commit_operation(first_commit.clone()).await?;
    pending.commit().await?;
    backend.commit_operation(first_commit.clone()).await?;
    backend
        .commit_operation(commit(authority, tenant, SyncScopeId::new(), 2)?)
        .await?;

    let mut projection = OrderedProjection {
        consumer: spec.consumer_id,
        expected: vec![first_commit.event_id, first_insert.event_id],
        fail: true,
    };
    assert_eq!(
        store
            .project_ordered_scopes(tenant, spec.consumer_id, start, &projection)
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(projected(backend, spec.consumer_id).await?, 0);
    projection.fail = false;
    let committed = store
        .project_ordered_scopes(tenant, spec.consumer_id, start, &projection)
        .await?;
    assert_eq!(committed, Sequence(start.0 + 2));
    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    assert_eq!(
        reopened
            .ordered_scope_position(tenant, spec.consumer_id)
            .await?,
        Some(committed)
    );
    assert_eq!(
        reopened
            .ordered_scope_position(TenantId::new(), spec.consumer_id)
            .await?,
        None
    );
    assert_eq!(projected(backend, spec.consumer_id).await?, 2);
    assert_eq!(
        store
            .project_ordered_scopes(tenant, spec.consumer_id, start, &projection)
            .await,
        Err(FeedError::CheckpointConflict)
    );
    assert_eq!(
        store
            .project_ordered_scopes(tenant, spec.consumer_id, committed, &projection)
            .await?,
        committed
    );
    let history = verify_history(
        &store,
        authority,
        tenant,
        &scopes,
        start,
        [
            historical.event_id,
            first_commit.event_id,
            first_insert.event_id,
        ],
    )
    .await?;
    verify_compaction(
        backend,
        authority,
        tenant,
        &scopes,
        &history,
        committed,
        &projection,
    )
    .await
}

async fn verify_compaction(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scopes: &[SyncScopeId],
    history: &ConsumerRegistration,
    committed: Sequence,
    projection: &OrderedProjection,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    backend
        .commit_operation(commit(authority, tenant, scopes[0], 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(
            tenant,
            scopes[0],
            &[],
            authority.authority_id,
            authority.epoch,
        )
        .await?;
    assert_eq!(
        backend
            .compact_journal(tenant, scopes[0], Sequence(3))
            .await?,
        3
    );
    assert_eq!(
        store
            .project_ordered_scopes(tenant, projection.consumer, committed, projection)
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        store
            .ordered_scope_position(tenant, projection.consumer)
            .await?,
        Some(committed)
    );
    assert_eq!(
        store
            .register_ordered_scopes_from(history, tenant, scopes, boundary(authority, Sequence(0)))
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        store
            .ordered_scope_position(tenant, history.consumer_id)
            .await?,
        None
    );
    let saved: i64 = sqlx::query_scalar(
        "SELECT ordered_position FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(scopes[0].as_uuid())
    .fetch_one(backend.pool())
    .await?;
    let saved = Sequence(u64::try_from(saved)?);
    assert_eq!(
        backend
            .compact_journal(tenant, scopes[0], Sequence(3))
            .await?,
        0
    );
    let suffix = commit(authority, tenant, scopes[1], 2)?;
    backend.commit_operation(suffix.clone()).await?;
    assert_eq!(
        store
            .register_ordered_scopes_from(history, tenant, scopes, boundary(authority, saved))
            .await?,
        saved
    );
    let delivery = OrderedProjection {
        consumer: history.consumer_id,
        expected: vec![suffix.event_id],
        fail: false,
    };
    assert_eq!(
        store
            .project_ordered_scopes(tenant, history.consumer_id, saved, &delivery)
            .await?,
        Sequence(saved.0 + 1)
    );
    Ok(())
}

async fn verify_history(
    store: &PostgresFeedStore,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scopes: &[SyncScopeId],
    start: Sequence,
    events: [EventId; 3],
) -> TestResult<ConsumerRegistration> {
    let mut spec = registration(tenant)?;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    assert_eq!(
        store
            .register_ordered_scopes_from(&spec, tenant, scopes, boundary(authority, start))
            .await,
        Err(FeedError::ReplayDenied)
    );
    assert_eq!(
        store
            .register_ordered_scopes_from(&spec, tenant, scopes, boundary(authority, Sequence(0)))
            .await?,
        Sequence(0)
    );
    let projection = OrderedProjection {
        consumer: spec.consumer_id,
        expected: events.to_vec(),
        fail: false,
    };
    let end = store
        .project_ordered_scopes(tenant, spec.consumer_id, Sequence(0), &projection)
        .await?;
    assert_eq!(end, Sequence(start.0 + 2));
    spec.consumer_id = ConsumerId::new();
    spec.authorization.can_skip_history = true;
    assert_eq!(
        store
            .register_ordered_scopes_from(&spec, tenant, scopes, boundary(authority, start))
            .await?,
        start
    );
    let projection = OrderedProjection {
        consumer: spec.consumer_id,
        expected: events[1..].to_vec(),
        fail: false,
    };
    assert_eq!(
        store
            .project_ordered_scopes(tenant, spec.consumer_id, start, &projection)
            .await?,
        end
    );
    spec.consumer_id = ConsumerId::new();
    Ok(spec)
}

fn boundary(authority: AuthorityCommitContext, after: Sequence) -> OrderedHistoryBoundary {
    OrderedHistoryBoundary {
        authority_id: authority.authority_id,
        authority_epoch: authority.epoch,
        after,
    }
}
