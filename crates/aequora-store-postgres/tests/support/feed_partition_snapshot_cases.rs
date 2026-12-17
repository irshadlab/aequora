use super::super::feed_recovery_cases::{Runtime, approve_consumer_action};
use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId, AdminResultCode,
    ConfigGeneration, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::{
    SnapshotEntity,
    feed::{ConsumerResetMode, ConsumerResetPlan, ConsumerResetPlanId},
};
use aequora_store_postgres::{
    admin_store::PostgresAdminStore,
    feed_store::{PostgresFeedSnapshotProjection, snapshot_reset_target},
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
    consumer: ConsumerId,
    assigned: EntityRef,
) -> TestResult {
    let feed = PostgresFeedStore::new(backend.pool().clone(), authority);
    let cursor = feed
        .cursor(consumer)
        .await?
        .ok_or("missing member cursor")?;
    feed.transition_status(consumer, ConsumerStatus::Active, ConsumerStatus::Paused)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let operation = AdminOperationId::new();
    let plan = ConsumerResetPlan {
        plan_id: ConsumerResetPlanId::new(),
        consumer_id: consumer,
        expected_cursor: cursor,
        mode: ConsumerResetMode::RebuildFromSnapshot(snapshot.snapshot_id),
        reason: "verify reviewed partition rebuild".to_owned(),
        authorized_by: "requester".to_owned(),
        approved: true,
        audit_event_id: Some(operation.as_uuid()),
        expires_at_unix_ms: now + 60_000,
    };
    let target = snapshot_reset_target(tenant, &plan, None)?;
    let pool = backend.pool().clone();
    let runtime = Handle::current();
    let executor = Arc::new(Reset {
        feed,
        runtime: runtime.clone(),
        plan,
        entity: assigned,
    });
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(pool, authority, Runtime(runtime)));
        approve_consumer_action(admin, executor, operation, target, now)
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })
}

struct Reset {
    feed: PostgresFeedStore,
    runtime: Handle,
    plan: ConsumerResetPlan,
    entity: EntityRef,
}

impl AdminCommandExecutor for Reset {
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
            .block_on(self.feed.reset_with_snapshot(&self.plan, None, self))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}

#[async_trait::async_trait]
impl PostgresFeedSnapshotProjection for Reset {
    async fn replace(
        &self,
        _: &mut Transaction<'_, Postgres>,
        _: ConsumerCursor,
        entities: &[SnapshotEntity],
    ) -> Result<Option<[u8; 32]>, FeedError> {
        assert_eq!(entities.len(), 1);
        assert_eq!(entities[0].entity, self.entity);
        Ok(None)
    }
}
