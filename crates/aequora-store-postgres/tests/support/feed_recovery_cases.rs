#[path = "feed_quarantine_disposition_cases.rs"]
mod disposition_cases;
#[path = "feed_staged_cases.rs"]
mod staged_cases;

use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminResultCode, AdminService,
    AssuranceLevel, ConfigGeneration, ExecutionResult, PermissionId, PlanReference, SafetySnapshot,
};
use aequora_protocol::{
    SnapshotEntity,
    feed::{
        ConsumerCheckpoint, ConsumerCheckpointId, ConsumerQuarantineRecord, ConsumerResetMode,
        ConsumerResetPlan, ConsumerResetPlanId, QuarantineState,
    },
};
use aequora_store_postgres::{
    admin_store::{AdminBlockingRuntime, PostgresAdminStore},
    feed_store::{
        PostgresFeedReplayProjection, PostgresFeedSnapshotProjection, RetentionPinRenewal,
        replay_reset_target, skip_reset_target, snapshot_reset_target,
    },
};
use std::{
    future::Future,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

const DIGEST: [u8; 32] = [9; 32];
type RecoveryResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct SnapshotProjection {
    fail: bool,
}

#[async_trait::async_trait]
impl PostgresFeedSnapshotProjection for SnapshotProjection {
    async fn replace(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cursor: ConsumerCursor,
        entities: &[SnapshotEntity],
    ) -> Result<Option<[u8; 32]>, FeedError> {
        assert_eq!(entities.len(), 1);
        sqlx::query("INSERT INTO feed_test_snapshot (consumer_id,sequence) VALUES ($1,$2)")
            .bind(cursor.consumer_id.as_uuid())
            .bind(i64::try_from(cursor.sequence.0).map_err(|_| FeedError::ArithmeticOverflow)?)
            .execute(&mut **tx)
            .await
            .map_err(|_| FeedError::StoreUnavailable)?;
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(Some(DIGEST))
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    verify_recovery(backend, authority).await?;
    Box::pin(disposition_cases::verify(backend, authority)).await?;
    staged_cases::verify(backend, authority).await
}

async fn verify_recovery(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    sqlx::query("CREATE TABLE IF NOT EXISTS feed_test_snapshot (consumer_id uuid PRIMARY KEY, sequence bigint NOT NULL)")
        .execute(backend.pool()).await?;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;

    let pool = backend.pool().clone();
    let store = Arc::new(PostgresFeedStore::new(pool.clone(), authority));
    let mut spec = registration(tenant)?;
    spec.filter.operation_kinds.clear();
    spec.bootstrap = ConsumerBootstrapMode::SnapshotAndTail;
    let cursor =
        verify_snapshot_bootstrap(&store, &spec, tenant, scope, snapshot.snapshot_id).await?;

    spec.consumer_id = ConsumerId::new();
    spec.bootstrap = ConsumerBootstrapMode::FromBeginning;
    let before = store.register(&spec, tenant, scope).await?;
    let (quarantined, _) = seed_quarantine(&store, &spec, before).await?;
    store
        .transition_status(
            before.consumer_id,
            ConsumerStatus::Active,
            ConsumerStatus::Paused,
        )
        .await?;
    let task = ResetExecutor {
        feed: Arc::clone(&store),
        runtime: Handle::current(),
        plan: ConsumerResetPlan {
            plan_id: ConsumerResetPlanId::new(),
            consumer_id: before.consumer_id,
            expected_cursor: before,
            mode: ConsumerResetMode::RebuildFromSnapshot(snapshot.snapshot_id),
            reason: "replace the reviewed projection".to_owned(),
            authorized_by: "requester".to_owned(),
            approved: true,
            audit_event_id: Some(AdminOperationId::new().as_uuid()),
            expires_at_unix_ms: u64::try_from(
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
            )? + 60_000,
        },
    };
    assert_eq!(
        task.feed
            .reset_with_snapshot(
                &task.plan,
                Some(DIGEST),
                &SnapshotProjection { fail: false }
            )
            .await,
        Err(FeedError::ResetNotAuthorized)
    );
    let rebuild = task.plan.plan_id;
    tokio::task::spawn_blocking(move || verify_reviewed_reset(&pool, authority, tenant, task))
        .await?
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    verify_cursor_resets(backend, authority, store.clone(), tenant, scope, cursor).await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        1
    );
    verify_quarantine_rebuild(backend, &store, tenant, quarantined, rebuild).await
}

async fn verify_snapshot_bootstrap(
    store: &PostgresFeedStore,
    spec: &ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
    snapshot: aequora_types::SnapshotId,
) -> TestResult<ConsumerCursor> {
    assert_eq!(
        store
            .bootstrap_snapshot(
                spec,
                tenant,
                SyncScopeId::new(),
                snapshot,
                &SnapshotProjection { fail: false }
            )
            .await,
        Err(FeedError::MissingRecoveryBoundary),
    );
    assert_eq!(
        store
            .bootstrap_snapshot(
                spec,
                tenant,
                scope,
                snapshot,
                &SnapshotProjection { fail: true }
            )
            .await,
        Err(FeedError::EffectNotDurable),
    );
    assert_eq!(store.cursor(spec.consumer_id).await?, None);
    let cursor = store
        .bootstrap_snapshot(
            spec,
            tenant,
            scope,
            snapshot,
            &SnapshotProjection { fail: false },
        )
        .await?;
    assert_eq!(cursor.sequence, Sequence(1));
    let tail = store.scan(spec, cursor, spec.batch).await?;
    assert_eq!(tail.events.len(), 1);
    assert_eq!(tail.through(), Sequence(2));

    Ok(cursor)
}

async fn seed_quarantine(
    store: &PostgresFeedStore,
    registration: &ConsumerRegistration,
    cursor: ConsumerCursor,
) -> TestResult<(ConsumerQuarantineRecord, ConsumerLease)> {
    let lease = store
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = store.scan(registration, cursor, registration.batch).await?;
    let first = batch.events.first().ok_or("missing quarantined event")?;
    let record = ConsumerQuarantineRecord {
        consumer_id: cursor.consumer_id,
        event_id: first.event_id,
        sequence: first.sequence,
        error_code: "snapshot-test".to_owned(),
        payload_digest: first.payload_digest,
        state: QuarantineState::Pending,
        created_at: Timestamp::default(),
    };
    store
        .quarantine(record.clone(), lease.fencing_token)
        .await?;
    Ok((record, lease))
}

async fn verify_quarantine_rebuild(
    backend: &SqlxPostgresBackend,
    store: &PostgresFeedStore,
    tenant: TenantId,
    quarantined: ConsumerQuarantineRecord,
    rebuild: ConsumerResetPlanId,
) -> TestResult {
    let consumer = quarantined.consumer_id;
    let event = quarantined.event_id;
    let cursor = store.cursor(consumer).await?;
    assert_eq!(
        store
            .resolve_quarantine_from_rebuild(tenant, consumer, event, ConsumerResetPlanId::new())
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    for _ in 0..2 {
        store
            .resolve_quarantine_from_rebuild(tenant, consumer, event, rebuild)
            .await?;
    }
    let (bytes, saved): (Vec<u8>, uuid::Uuid) = sqlx::query_as(
        "SELECT record,rebuild_plan_id FROM aequora_feed_quarantine WHERE consumer_id=$1 AND event_id=$2",
    ).bind(consumer.as_uuid()).bind(event.as_uuid()).fetch_one(backend.pool()).await?;
    let resolved: ConsumerQuarantineRecord = postcard::from_bytes(&bytes)?;
    assert_eq!(
        resolved,
        ConsumerQuarantineRecord {
            state: QuarantineState::ResolvedByRebuild,
            ..quarantined
        }
    );
    assert_eq!(saved, rebuild.as_uuid());
    assert_eq!(store.cursor(consumer).await?, cursor);
    Ok(())
}

pub(super) struct Runtime(pub(super) Handle);
impl AdminBlockingRuntime for Runtime {
    fn wait<T>(
        &self,
        work: impl Future<Output = Result<T, AdminError>> + Send,
    ) -> Result<T, AdminError> {
        self.0.block_on(work)
    }
}

struct ResetExecutor {
    feed: Arc<PostgresFeedStore>,
    runtime: Handle,
    plan: ConsumerResetPlan,
}

impl AdminCommandExecutor for ResetExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.plan.expected_cursor.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime.block_on(async {
            let projection = SnapshotProjection { fail: false };
            assert_eq!(
                self.feed
                    .reset_with_snapshot(&self.plan, None, &projection)
                    .await,
                Err(FeedError::ResetNotAuthorized)
            );
            assert_eq!(
                self.feed
                    .reset_with_snapshot(
                        &self.plan,
                        Some(DIGEST),
                        &SnapshotProjection { fail: true }
                    )
                    .await,
                Err(FeedError::EffectNotDurable)
            );
            assert_eq!(
                self.feed.cursor(self.plan.consumer_id).await,
                Ok(Some(self.plan.expected_cursor))
            );
            self.feed
                .reset_with_snapshot(&self.plan, Some(DIGEST), &projection)
                .await
                .map_err(|_| AdminError::StoreContract)?;
            Ok(ExecutionResult {
                result_code: AdminResultCode::Applied,
                job_id: None,
                postcondition_verified: true,
            })
        })
    }
}

struct CompletionInterrupted;

struct InterruptAfterReset(ResetExecutor);

impl AdminCommandExecutor for InterruptAfterReset {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        self.0.safety_snapshot(command)
    }

    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.execute(action)?;
        std::panic::panic_any(CompletionInterrupted);
    }
}

fn verify_reviewed_reset(
    pool: &sqlx::PgPool,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    executor: ResetExecutor,
) -> RecoveryResult {
    let target = snapshot_reset_target(tenant, &executor.plan, Some(DIGEST))?;
    let admin = Arc::new(PostgresAdminStore::new(
        pool.clone(),
        authority,
        Runtime(executor.runtime.clone()),
    ));
    let interrupted = Arc::new(InterruptAfterReset(executor));
    let executor = &interrupted.0;
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        approve_review(
            Arc::clone(&admin),
            Arc::clone(&interrupted),
            &executor.plan,
            target,
        )
    }));
    match outcome {
        Err(panic) if panic.is::<CompletionInterrupted>() => {}
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(result) => {
            result?;
            panic!("expected interruption after committing the reset");
        }
    }
    let operation_id = AdminOperationId::from_uuid(
        executor
            .plan
            .audit_event_id
            .ok_or("missing admin operation")?,
    );
    let now = executor.plan.expires_at_unix_ms - 60_000;
    let reviewer = principal("reviewer", now);
    // A receipt without the reviewed projection digest cannot finalize the admin record.
    for digest in [None, Some(DIGEST.as_slice())] {
        executor.runtime.block_on(
            sqlx::query("UPDATE aequora_feed_recovery_receipts SET projection_digest=$2 WHERE admin_operation_id=$1")
                .bind(operation_id.as_uuid()).bind(digest).execute(pool),
        )?;
        if digest.is_none() {
            assert_eq!(
                admin.recover_postgres_completion(operation_id, &reviewer, now),
                Err(AdminError::PostconditionNotVerified)
            );
        }
    }
    let recovered = admin.recover_postgres_completion(operation_id, &reviewer, now)?;
    assert_eq!(recovered.status, AdminOperationStatus::Completed);
    assert_eq!(
        admin.recover_feed_completion(operation_id, &reviewer, now)?,
        recovered
    );
    executor.runtime.block_on(async {
        // Retry reuses the stored result and must not call the replacement hook again.
        let cursor = executor
            .feed
            .reset_with_snapshot(
                &executor.plan,
                Some(DIGEST),
                &SnapshotProjection { fail: true },
            )
            .await?;
        assert_eq!(cursor.sequence, Sequence(1));
        assert_eq!(
            executor.feed.cursor(cursor.consumer_id).await?,
            Some(cursor)
        );
        assert_eq!(
            executor
                .feed
                .registration(cursor.consumer_id)
                .await?
                .map(|record| record.status),
            Some(ConsumerStatus::Paused)
        );
        Ok(())
    })
}

fn approve_review(
    admin: Arc<PostgresAdminStore<Runtime>>,
    executor: Arc<impl AdminCommandExecutor>,
    plan: &ConsumerResetPlan,
    target: aequora_authority::admin::AdminTarget,
) -> RecoveryResult {
    let operation_id =
        AdminOperationId::from_uuid(plan.audit_event_id.ok_or("missing admin operation")?);
    approve_consumer_action(
        admin,
        executor,
        operation_id,
        target,
        plan.expires_at_unix_ms - 60_000,
    )
}

pub(super) fn approve_consumer_action(
    admin: Arc<PostgresAdminStore<Runtime>>,
    executor: Arc<impl AdminCommandExecutor>,
    operation_id: AdminOperationId,
    target: aequora_authority::admin::AdminTarget,
    now: u64,
) -> RecoveryResult {
    let requester = principal("requester", now);
    let reviewer = principal("reviewer", now);
    let command = AdminCommand::ResetConsumer { target };
    let service = AdminService::new(admin.clone(), executor, admin);
    let review = service.plan(&requester, &command, now)?;
    let pending = service.submit(
        AdminAction {
            admin_operation_id: operation_id,
            actor: requester,
            reason: AdminReasonCode::PlannedMaintenance,
            reason_note: Some("review the consumer maintenance action".to_owned()),
            command,
            plan: Some(PlanReference {
                plan_id: review.plan_id,
                action_digest: review.action_digest,
            }),
        },
        now,
    )?;
    assert_eq!(pending.status, AdminOperationStatus::AwaitingApproval);
    assert_eq!(
        service.approve(operation_id, &reviewer, now)?.status,
        AdminOperationStatus::Completed
    );
    Ok(())
}

pub(super) async fn verify_pin_renewal(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    cursor: ConsumerCursor,
    history_lost: bool,
) -> TestResult {
    let pool = backend.pool().clone();
    let feed = PostgresFeedStore::new(pool.clone(), authority);
    let expected = feed.retention_pin_boundary(cursor.consumer_id).await?;
    assert_eq!(expected.cursor, cursor);
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let review = RetentionPinRenewal {
        expected,
        new_expires_at_unix_ms: now + 30_000,
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    assert_eq!(
        feed.renew_retention_pin(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    let runtime = Handle::current();
    let approval = review.clone();
    let applied = tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool.clone(),
            authority,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(PinExecutor {
            feed: PostgresFeedStore::new(pool, authority),
            runtime,
            review: approval.clone(),
            history_lost,
        });
        approve_consumer_action(
            admin,
            executor,
            approval.admin_operation_id,
            approval.admin_target()?,
            now,
        )
    })
    .await?;
    if history_lost {
        let error = applied.err().ok_or("renewal unexpectedly succeeded")?;
        assert_eq!(
            error.downcast_ref::<AdminError>(),
            Some(&AdminError::PostconditionNotVerified)
        );
        assert_eq!(
            feed.retention_pin_boundary(cursor.consumer_id).await?,
            expected
        );
        return Ok(());
    }
    applied.map_err(|error| -> Box<dyn std::error::Error> { error })?;
    assert_eq!(
        feed.renew_retention_pin(&review).await?,
        review.new_expires_at_unix_ms
    );
    let renewed = feed.retention_pin_boundary(cursor.consumer_id).await?;
    assert_eq!(renewed.cursor, cursor);
    assert_eq!(renewed.expires_at_unix_ms, review.new_expires_at_unix_ms);
    let mut changed = review;
    changed.new_expires_at_unix_ms += 1;
    assert_eq!(
        feed.renew_retention_pin(&changed).await,
        Err(FeedError::ResetNotAuthorized)
    );
    Ok(())
}

struct PinExecutor {
    feed: PostgresFeedStore,
    runtime: Handle,
    review: RetentionPinRenewal,
    history_lost: bool,
}

impl AdminCommandExecutor for PinExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.review.expected.cursor.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        let result = self
            .runtime
            .block_on(self.feed.renew_retention_pin(&self.review));
        if self.history_lost {
            assert_eq!(result, Err(FeedError::PinnedHistoryLost));
        }
        result.map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}

async fn verify_cursor_resets(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: Arc<PostgresFeedStore>,
    tenant: TenantId,
    scope: SyncScopeId,
    replay: ConsumerCursor,
) -> TestResult {
    let mut spec = registration(tenant)?;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    spec.authorization.can_skip_history = true;
    let skip = store.register(&spec, tenant, scope).await?;
    for (cursor, mode) in [
        (replay, ConsumerResetMode::ReplayFrom(Sequence(0))),
        (skip, ConsumerResetMode::SkipToCurrent),
    ] {
        store
            .transition_status(
                cursor.consumer_id,
                ConsumerStatus::Active,
                ConsumerStatus::Paused,
            )
            .await?;
        let bounds = store.reset_bounds(cursor.consumer_id).await?;
        assert_eq!(bounds.cursor, cursor);
        assert_eq!(bounds.head, Sequence(2));
        let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        let plan = ConsumerResetPlan {
            plan_id: ConsumerResetPlanId::new(),
            consumer_id: cursor.consumer_id,
            expected_cursor: cursor,
            mode,
            reason: "reset to the exact reviewed position".to_owned(),
            authorized_by: "requester".to_owned(),
            approved: true,
            audit_event_id: Some(AdminOperationId::new().as_uuid()),
            expires_at_unix_ms: now + 60_000,
        };
        let executor = Arc::new(CursorExecutor {
            feed: Arc::clone(&store),
            runtime: Handle::current(),
            plan,
            head: bounds.head,
        });
        let pool = backend.pool().clone();
        tokio::task::spawn_blocking(move || {
            let target = match mode {
                ConsumerResetMode::ReplayFrom(_) => {
                    replay_reset_target(tenant, &executor.plan, Some(DIGEST))?
                }
                _ => skip_reset_target(tenant, &executor.plan, bounds.head)?,
            };
            let admin = Arc::new(PostgresAdminStore::new(
                pool,
                authority,
                Runtime(executor.runtime.clone()),
            ));
            approve_review(admin, Arc::clone(&executor), &executor.plan, target)?;
            executor.runtime.block_on(async {
                let cursor = if matches!(mode, ConsumerResetMode::ReplayFrom(_)) {
                    executor
                        .feed
                        .reset_for_replay(&executor.plan, Some(DIGEST), &Rewind { invalid: true })
                        .await?
                } else {
                    assert_eq!(
                        executor
                            .feed
                            .reset_skip_to_current(&executor.plan, Sequence(1))
                            .await,
                        Err(FeedError::ResetNotAuthorized)
                    );
                    executor
                        .feed
                        .reset_skip_to_current(&executor.plan, bounds.head)
                        .await?
                };
                assert_eq!(
                    cursor.sequence,
                    if matches!(mode, ConsumerResetMode::ReplayFrom(_)) {
                        Sequence(0)
                    } else {
                        Sequence(2)
                    }
                );
                assert_eq!(
                    executor.feed.cursor(cursor.consumer_id).await?,
                    Some(cursor)
                );
                Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
            })
        })
        .await?
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    }
    Ok(())
}

struct CursorExecutor {
    feed: Arc<PostgresFeedStore>,
    runtime: Handle,
    plan: ConsumerResetPlan,
    head: Sequence,
}

impl AdminCommandExecutor for CursorExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.plan.expected_cursor.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime
            .block_on(async {
                match self.plan.mode {
                    ConsumerResetMode::ReplayFrom(_) => {
                        assert_eq!(
                            self.feed
                                .reset_for_replay(
                                    &self.plan,
                                    Some(DIGEST),
                                    &Rewind { invalid: true }
                                )
                                .await,
                            Err(FeedError::RebuildVerificationFailed)
                        );
                        assert_eq!(
                            self.feed.cursor(self.plan.consumer_id).await?,
                            Some(self.plan.expected_cursor)
                        );
                        self.feed
                            .reset_for_replay(&self.plan, Some(DIGEST), &Rewind { invalid: false })
                            .await?;
                    }
                    ConsumerResetMode::SkipToCurrent => {
                        assert_eq!(
                            self.feed
                                .reset_skip_to_current(&self.plan, Sequence(1))
                                .await,
                            Err(FeedError::CheckpointConflict)
                        );
                        self.feed
                            .reset_skip_to_current(&self.plan, self.head)
                            .await?;
                    }
                    ConsumerResetMode::RebuildFromSnapshot(_) => {
                        return Err(FeedError::ResetNotAuthorized);
                    }
                }
                Ok(ExecutionResult {
                    result_code: AdminResultCode::Applied,
                    job_id: None,
                    postcondition_verified: true,
                })
            })
            .map_err(|_| AdminError::StoreContract)
    }
}

struct Rewind {
    invalid: bool,
}

#[async_trait::async_trait]
impl PostgresFeedReplayProjection for Rewind {
    async fn rewind(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cursor: ConsumerCursor,
    ) -> Result<ConsumerCheckpoint, FeedError> {
        // The old projection is deliberately changed before returning verification.
        let changed = sqlx::query(
            "UPDATE feed_test_snapshot SET sequence=0 WHERE consumer_id=$1 AND sequence=1",
        )
        .bind(cursor.consumer_id.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(|_| FeedError::StoreUnavailable)?;
        assert_eq!(changed.rows_affected(), 1);
        Ok(ConsumerCheckpoint {
            checkpoint_id: ConsumerCheckpointId::new(),
            cursor,
            projection_applied_sequence: if self.invalid {
                Sequence(1)
            } else {
                cursor.sequence
            },
            projection_digest: Some(DIGEST),
            updated_at: Timestamp::default(),
        })
    }
}

pub(super) fn principal(id: &str, now: u64) -> AdminPrincipal {
    AdminPrincipal {
        principal_id: id.to_owned(),
        tenant_scope: None,
        permissions: [PermissionId::ConsumersReset].into(),
        assurance: AssuranceLevel::Mfa,
        authenticated_at_unix_ms: now,
        expires_at_unix_ms: now + 60_000,
        break_glass_session_id: None,
    }
}
