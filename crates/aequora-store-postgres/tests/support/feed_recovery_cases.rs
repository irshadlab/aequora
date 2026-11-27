use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminResultCode, AdminService,
    AssuranceLevel, ConfigGeneration, ExecutionResult, PermissionId, PlanReference, SafetySnapshot,
};
use aequora_protocol::{
    SnapshotEntity,
    feed::{ConsumerResetMode, ConsumerResetPlan, ConsumerResetPlanId},
};
use aequora_store_postgres::{
    admin_store::{AdminBlockingRuntime, PostgresAdminStore},
    feed_store::{PostgresFeedSnapshotProjection, snapshot_reset_target},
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
    assert_eq!(
        store
            .bootstrap_snapshot(
                &spec,
                tenant,
                SyncScopeId::new(),
                snapshot.snapshot_id,
                &SnapshotProjection { fail: false }
            )
            .await,
        Err(FeedError::MissingRecoveryBoundary),
    );
    assert_eq!(
        store
            .bootstrap_snapshot(
                &spec,
                tenant,
                scope,
                snapshot.snapshot_id,
                &SnapshotProjection { fail: true }
            )
            .await,
        Err(FeedError::EffectNotDurable),
    );
    assert_eq!(store.cursor(spec.consumer_id).await?, None);
    let cursor = store
        .bootstrap_snapshot(
            &spec,
            tenant,
            scope,
            snapshot.snapshot_id,
            &SnapshotProjection { fail: false },
        )
        .await?;
    assert_eq!(cursor.sequence, Sequence(1));
    let tail = store.scan(&spec, cursor, spec.batch).await?;
    assert_eq!(tail.events.len(), 1);
    assert_eq!(tail.through(), Sequence(2));

    spec.consumer_id = ConsumerId::new();
    spec.bootstrap = ConsumerBootstrapMode::FromBeginning;
    let before = store.register(&spec, tenant, scope).await?;
    store
        .transition_status(
            before.consumer_id,
            ConsumerStatus::Active,
            ConsumerStatus::Paused,
        )
        .await?;
    let task = ResetExecutor {
        feed: store,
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
    tokio::task::spawn_blocking(move || verify_reviewed_reset(pool, authority, tenant, task))
        .await?
        .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    Ok(())
}

struct Runtime(Handle);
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

fn verify_reviewed_reset(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    executor: ResetExecutor,
) -> RecoveryResult {
    let now = executor.plan.expires_at_unix_ms - 60_000;
    let requester = principal("requester", now);
    let reviewer = principal("reviewer", now);
    let command = AdminCommand::ResetConsumer {
        target: snapshot_reset_target(tenant, &executor.plan, Some(DIGEST))?,
    };
    let operation_id = AdminOperationId::from_uuid(
        executor
            .plan
            .audit_event_id
            .ok_or("missing admin operation")?,
    );
    let admin = Arc::new(PostgresAdminStore::new(
        pool,
        authority,
        Runtime(executor.runtime.clone()),
    ));
    let executor = Arc::new(executor);
    let service = AdminService::new(admin.clone(), executor.clone(), admin);
    let review = service.plan(&requester, &command, now)?;
    let pending = service.submit(
        AdminAction {
            admin_operation_id: operation_id,
            actor: requester,
            reason: AdminReasonCode::PlannedMaintenance,
            reason_note: Some("review the projection reset".to_owned()),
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

fn principal(id: &str, now: u64) -> AdminPrincipal {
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
