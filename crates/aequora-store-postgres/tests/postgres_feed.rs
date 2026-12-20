#[path = "support/feed_admin_status_cases.rs"]
mod feed_admin_status_cases;
#[path = "support/feed_archive_cases.rs"]
mod feed_archive_cases;
#[path = "support/feed_broker_cases.rs"]
mod feed_broker_cases;
#[path = "support/feed_emergency_fence_cases.rs"]
mod feed_emergency_fence_cases;
#[path = "support/feed_host_integration_cases.rs"]
mod feed_host_integration_cases;
#[path = "support/feed_ordered_cases.rs"]
mod feed_ordered_cases;
#[path = "support/feed_partition_cases.rs"]
mod feed_partition_cases;
#[path = "support/feed_recovery_cases.rs"]
mod feed_recovery_cases;
#[path = "support/feed_repartition_cases.rs"]
mod feed_repartition_cases;
#[path = "support/feed_scope_group_cases.rs"]
mod feed_scope_group_cases;

use aequora_authority::{
    AuthorityCommitContext, AuthorityController, AuthorityPromotionPolicy, AuthorityRole,
    AuthorityRuntimeMode, AuthorityState,
};
use aequora_protocol::{
    ChangeKind,
    feed::{
        AckRequest, BatchLimits, ChangeFeedSource, ConsumerAuthorization, ConsumerBootstrapMode,
        ConsumerCursor, ConsumerEpochRecoveryPolicy, ConsumerFailurePolicy, ConsumerFilter,
        ConsumerFilterVersion, ConsumerGroupId, ConsumerId, ConsumerKind, ConsumerLease,
        ConsumerOrderingPolicy, ConsumerProjectionVersion, ConsumerReadPolicy,
        ConsumerRegistration, ConsumerResult, ConsumerRetentionPolicy, ConsumerRuleVersion,
        ConsumerStatus, ConsumerStore, ConsumerWorkerId, DeliveryMode, DurableEventReceipt,
        FeedBatch, FeedError, FeedVisibility, Rebuildability, TenantSelector,
    },
    metadata::Timestamp,
};
use aequora_store::CommitOperation;
use aequora_store_postgres::{
    PostgresBackend, SqlxPostgresBackend,
    feed_store::{PostgresFeedProjection, PostgresFeedStore},
};
use aequora_types::{
    ActorId, AuthorityId, AuthorityInstanceId, DeviceId, EntityId, EntityRef, EntityType,
    EntityVersion, EventId, HybridTimestamp, LineageContext, NodeId, OperationId, Sequence,
    SyncScopeId, TenantId,
};
use sqlx::{Postgres, Transaction};
use std::collections::BTreeSet;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Projection {
    fail: bool,
}

#[async_trait::async_trait]
impl PostgresFeedProjection for Projection {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        batch: &FeedBatch,
    ) -> Result<(), FeedError> {
        for event in &batch.events {
            sqlx::query("INSERT INTO feed_test_projection(consumer_id,event_id) VALUES ($1,$2)")
                .bind(batch.consumer_id.as_uuid())
                .bind(event.event_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(|_| FeedError::StoreUnavailable)?;
        }
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }
}

#[tokio::test]
async fn postgres_feed_commits_canonical_effect_and_offset_together() -> TestResult {
    let Ok(url) = std::env::var("AEQUORA_TEST_POSTGRES_FEED_URL") else {
        eprintln!("skipped: AEQUORA_TEST_POSTGRES_FEED_URL is unset");
        return Ok(());
    };
    let backend = SqlxPostgresBackend::connect(&url, 5).await?;
    let authority = initialize(&backend).await?;
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS feed_test_projection(
            consumer_id uuid NOT NULL,event_id uuid NOT NULL,PRIMARY KEY (consumer_id,event_id))",
    )
    .execute(backend.pool())
    .await?;
    let scope = SyncScopeId::new();
    let tenant = TenantId::new();
    let registration = registration(tenant)?;
    assert_eq!(
        store.register(&registration, TenantId::new(), scope).await,
        Err(FeedError::TenantDenied)
    );
    let cursor = store.register(&registration, tenant, scope).await?;
    let worker = ConsumerWorkerId::new();
    let lease = store.claim(cursor.consumer_id, worker, 0, 60_000).await?;
    assert_eq!(
        store.claim(cursor.consumer_id, worker, 0, 60_000).await,
        Err(FeedError::StaleWorker)
    );

    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    let matched = commit(authority, tenant, scope, 2)?;
    backend.commit_operation(matched.clone()).await?;
    backend
        .commit_operation(commit(authority, tenant, SyncScopeId::new(), 2)?)
        .await?;
    backend
        .commit_operation(commit(authority, TenantId::new(), scope, 2)?)
        .await?;

    let mut narrow = registration.batch;
    narrow.max_bytes = 2;
    assert_eq!(
        store.scan(&registration, cursor, narrow).await,
        Err(FeedError::LimitExceeded("journal scan prefix"))
    );
    narrow.max_bytes = registration.batch.max_bytes;
    narrow.max_events = 1;
    let filtered = store.scan(&registration, cursor, narrow).await?;
    assert_eq!(filtered.events, Vec::new());
    assert_eq!(filtered.through(), Sequence(1));
    let cursor = store
        .checkpoint(ack(cursor, &filtered, &lease), &filtered, &lease, 0)
        .await?;
    let batch = store
        .scan(&registration, cursor, registration.batch)
        .await?;
    assert_eq!(batch.through(), Sequence(2));
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].event_id, matched.event_id);
    assert_eq!(batch.events[0].operation_kind, Some(2));
    verify_atomic_checkpoint(&backend, &store, cursor, &batch, lease).await?;

    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    let saved = reopened
        .cursor(cursor.consumer_id)
        .await?
        .ok_or("missing cursor")?;
    assert_eq!(saved.sequence, Sequence(2));
    assert_eq!(
        reopened
            .scan(&registration, saved, registration.batch)
            .await?
            .events,
        Vec::new()
    );
    verify_status_transition(&reopened, &registration, saved).await?;
    verify_floor(&backend, &reopened, tenant, scope).await?;
    feed_recovery_cases::verify(&backend, authority).await?;
    Box::pin(feed_admin_status_cases::verify(&backend, authority)).await?;
    verify_retention_pin(&backend, &reopened, authority).await?;
    feed_archive_cases::verify(&backend, authority).await?;
    Box::pin(feed_archive_cases::verify_archive_quarantine(
        &backend, authority,
    ))
    .await?;
    Box::pin(feed_archive_cases::verify_ordered_archive_merge(
        &backend, authority,
    ))
    .await?;
    Box::pin(feed_partition_cases::verify(&backend, authority)).await?;
    Box::pin(feed_repartition_cases::verify(&backend, authority)).await?;
    Box::pin(feed_scope_group_cases::verify(&backend, authority)).await?;
    Box::pin(feed_ordered_cases::verify(&backend, authority)).await?;
    Box::pin(verify_admin_fences(&backend, authority)).await?;
    Box::pin(feed_host_integration_cases::verify(&backend, authority)).await?;
    Box::pin(feed_broker_cases::verify(&backend, authority)).await?;
    Ok(())
}

async fn verify_admin_fences(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    Box::pin(feed_emergency_fence_cases::verify(backend, authority)).await?;
    Box::pin(feed_emergency_fence_cases::verify_scope_generation(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_device_rebootstrap(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_device_revocation(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_tenant_access(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_snapshot_admin(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_snapshot_expiry(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_tenant_legal_hold(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_selector_holds(
        backend, authority,
    ))
    .await?;
    Box::pin(feed_emergency_fence_cases::verify_audit_metadata_export(
        backend, authority,
    ))
    .await?;
    Ok(())
}

async fn verify_retention_pin(
    backend: &SqlxPostgresBackend,
    store: &PostgresFeedStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut spec = registration(tenant)?;
    spec.rebuildability = Rebuildability::CannotRebuild;
    spec.retention = ConsumerRetentionPolicy::PinJournal;
    spec.max_retention_pin_age_ms = Some(60_000);
    let cursor = store.register(&spec, tenant, scope).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        0
    );

    let lease = store
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let limited = BatchLimits {
        max_events: 1,
        ..spec.batch
    };
    let batch = store.scan(&spec, cursor, limited).await?;
    let progress = store
        .checkpoint(ack(cursor, &batch, &lease), &batch, &lease, 0)
        .await?;
    assert_eq!(progress.sequence, Sequence(1));
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        1
    );
    assert_eq!(
        backend.minimum_retained_cursor(tenant, scope).await?,
        Sequence(1)
    );

    sqlx::query("UPDATE aequora_feed_retention_pins SET expires_ms=1 WHERE consumer_id=$1")
        .bind(cursor.consumer_id.as_uuid())
        .execute(backend.pool())
        .await?;
    feed_recovery_cases::verify_pin_renewal(backend, authority, progress, false).await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        0
    );
    sqlx::query("UPDATE aequora_feed_retention_pins SET expires_ms=1 WHERE consumer_id=$1")
        .bind(cursor.consumer_id.as_uuid())
        .execute(backend.pool())
        .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        1
    );
    assert_eq!(
        store.scan(&spec, progress, spec.batch).await,
        Err(FeedError::PinnedHistoryLost)
    );
    feed_recovery_cases::verify_pin_renewal(backend, authority, progress, true).await?;
    assert_eq!(store.cursor(cursor.consumer_id).await?, Some(progress));
    spec.consumer_id = ConsumerId::new();
    assert_eq!(
        store.register(&spec, tenant, scope).await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    Ok(())
}

async fn verify_status_transition(
    store: &PostgresFeedStore,
    registration: &ConsumerRegistration,
    cursor: ConsumerCursor,
) -> TestResult {
    let worker = ConsumerWorkerId::new();
    let id = cursor.consumer_id;
    let lease = store.claim(id, worker, 0, 60_000).await?;
    store
        .transition_status(id, ConsumerStatus::Active, ConsumerStatus::Paused)
        .await?;
    assert_eq!(
        store.scan(registration, cursor, registration.batch).await,
        Err(FeedError::InvalidStatusTransition)
    );
    assert_eq!(
        store.claim(id, worker, 0, 60_000).await,
        Err(FeedError::InvalidStatusTransition)
    );
    assert_eq!(store.release(&lease).await, Err(FeedError::StaleWorker));
    assert_eq!(store.cursor(id).await?, Some(cursor));
    store
        .transition_status(id, ConsumerStatus::Paused, ConsumerStatus::Active)
        .await?;
    let resumed = store.claim(id, worker, 0, 60_000).await?;
    assert!(resumed.fencing_token.get() > lease.fencing_token.get());
    store.release(&resumed).await?;
    Ok(())
}

async fn verify_floor(
    backend: &SqlxPostgresBackend,
    store: &PostgresFeedStore,
    tenant: TenantId,
    scope: SyncScopeId,
) -> TestResult {
    let other_registration = registration(tenant)?;
    let lagging = store.register(&other_registration, tenant, scope).await?;
    sqlx::query(
        "INSERT INTO aequora_journal_floors (tenant_id,scope_id,minimum_cursor) VALUES ($1,$2,1)",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .execute(backend.pool())
    .await?;
    assert_eq!(
        store
            .scan(&other_registration, lagging, other_registration.batch)
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(store.cursor(lagging.consumer_id).await?, Some(lagging));
    Ok(())
}

async fn verify_atomic_checkpoint(
    backend: &SqlxPostgresBackend,
    store: &PostgresFeedStore,
    cursor: ConsumerCursor,
    batch: &FeedBatch,
    lease: ConsumerLease,
) -> TestResult {
    let request = ack(cursor, batch, &lease);
    assert_eq!(
        store.checkpoint(request.clone(), batch, &lease, 0).await,
        Err(FeedError::EffectNotDurable)
    );
    let mut forged = batch.clone();
    forged.events[0].payload.push(5);
    assert_eq!(
        store
            .checkpoint_with(
                request.clone(),
                &forged,
                &lease,
                &Projection { fail: false }
            )
            .await,
        Err(FeedError::CheckpointConflict)
    );
    assert_eq!(
        store
            .checkpoint_with(request.clone(), batch, &lease, &Projection { fail: true })
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(projected(backend, cursor.consumer_id).await?, 0);
    assert_eq!(store.cursor(cursor.consumer_id).await?, Some(cursor));

    sqlx::query("UPDATE aequora_feed_consumers SET expires_ms=0 WHERE consumer_id=$1")
        .bind(cursor.consumer_id.as_uuid())
        .execute(backend.pool())
        .await?;
    let fresh = store
        .claim(cursor.consumer_id, lease.worker_id, 0, 60_000)
        .await?;
    assert!(fresh.fencing_token.get() > lease.fencing_token.get());
    assert_eq!(
        store
            .checkpoint_with(request, batch, &lease, &Projection { fail: false })
            .await,
        Err(FeedError::StaleWorker)
    );
    let request = ack(cursor, batch, &fresh);
    let committed = store
        .checkpoint_with(request.clone(), batch, &fresh, &Projection { fail: false })
        .await?;
    assert_eq!(committed.sequence, batch.through());
    assert_eq!(projected(backend, cursor.consumer_id).await?, 1);
    assert_eq!(
        store
            .checkpoint_with(request, batch, &fresh, &Projection { fail: false })
            .await,
        Err(FeedError::CheckpointConflict)
    );
    store.release(&fresh).await?;
    Ok(())
}

async fn projected(backend: &SqlxPostgresBackend, consumer: ConsumerId) -> TestResult<i64> {
    Ok(
        sqlx::query_scalar("SELECT count(*) FROM feed_test_projection WHERE consumer_id=$1")
            .bind(consumer.as_uuid())
            .fetch_one(backend.pool())
            .await?,
    )
}

fn ack(cursor: ConsumerCursor, batch: &FeedBatch, lease: &ConsumerLease) -> AckRequest {
    AckRequest {
        expected: cursor,
        ack_through: batch.through(),
        projection_applied_through: batch.through(),
        fencing_token: lease.fencing_token,
        receipts: batch
            .events
            .iter()
            .map(|event| DurableEventReceipt {
                event_id: event.event_id,
                sequence: event.sequence,
                result: ConsumerResult::Applied,
                effect_durable: true,
            })
            .collect(),
    }
}

async fn initialize(backend: &SqlxPostgresBackend) -> TestResult<AuthorityCommitContext> {
    let state = if let Some(state) = backend.load_authority_state().await? {
        state
    } else {
        let mut state = AuthorityState::new(
            AuthorityId::new(),
            AuthorityInstanceId::new(),
            AuthorityRole::Primary,
            1,
        );
        state.runtime_mode = AuthorityRuntimeMode::Serving;
        backend.initialize_authority_state(state).await?
    };
    Ok(AuthorityController::new(state, AuthorityPromotionPolicy::default()).authorize_write()?)
}

fn commit(
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
    kind: u16,
) -> TestResult<CommitOperation> {
    let payload = vec![1, 2, 3];
    Ok(CommitOperation {
        authority: Some(authority),
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        operation_lineage: LineageContext::root(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: kind,
        tenant_id: tenant,
        scope_id: scope,
        entity: EntityRef {
            entity_type: EntityType::new(1)?,
            entity_id: EntityId::new(),
        },
        expected_version: None,
        next_version: EntityVersion::INITIAL,
        change_kind: ChangeKind::Upsert,
        command_digest: *blake3::hash(&payload).as_bytes(),
        payload,
        timestamp: HybridTimestamp {
            physical_ms: 1,
            logical: 0,
            node: NodeId::new(),
        },
    })
}

fn registration(tenant: TenantId) -> TestResult<ConsumerRegistration> {
    Ok(ConsumerRegistration {
        consumer_id: ConsumerId::new(),
        group_id: ConsumerGroupId::new(),
        kind: ConsumerKind::new(1)?,
        name: "projection".to_owned(),
        status: ConsumerStatus::Active,
        filter: ConsumerFilter {
            tenants: TenantSelector::AllAuthorized,
            entity_types: BTreeSet::new(),
            event_kinds: BTreeSet::new(),
            operation_kinds: [2].into(),
        },
        filter_version: ConsumerFilterVersion::new(1)?,
        projection_version: ConsumerProjectionVersion::new(1)?,
        rule_version: ConsumerRuleVersion::new(1)?,
        ordering: ConsumerOrderingPolicy::Global,
        retention: ConsumerRetentionPolicy::RebuildIfBehind,
        failure: ConsumerFailurePolicy::Retry,
        read_policy: ConsumerReadPolicy::Authority,
        epoch_recovery: ConsumerEpochRecoveryPolicy::Manual,
        rebuildability: Rebuildability::CanRebuild,
        bootstrap: ConsumerBootstrapMode::FromBeginning,
        delivery_mode: DeliveryMode::OrderedPull,
        visibility: FeedVisibility::InternalOnly,
        authorization: ConsumerAuthorization {
            service_identity: "projection".to_owned(),
            tenants: [tenant].into(),
            allowed_visibility: [FeedVisibility::InternalOnly].into(),
            can_historical_replay: true,
            can_skip_history: false,
        },
        batch: BatchLimits {
            max_events: 10,
            max_bytes: 1024,
            max_processing_ms: 5000,
            max_concurrency: 1,
        },
        max_retention_pin_age_ms: None,
        created_at: Timestamp::default(),
    })
}
