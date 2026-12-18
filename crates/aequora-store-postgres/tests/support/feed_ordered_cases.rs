use super::*;
use aequora_store_postgres::feed_store::{OrderedScopeEvent, PostgresOrderedScopeProjection};

struct OrderedProjection {
    consumer: ConsumerId,
    expected: [EventId; 2],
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
    backend
        .commit_operation(commit(authority, tenant, scopes[0], 2)?)
        .await?;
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
        expected: [first_commit.event_id, first_insert.event_id],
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
        reopened
            .project_ordered_scopes(tenant, spec.consumer_id, committed, &projection)
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        reopened
            .ordered_scope_position(tenant, spec.consumer_id)
            .await?,
        Some(committed)
    );
    Ok(())
}
