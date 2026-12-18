use super::*;
use crate::feed_recovery_cases::{Runtime, principal};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminReasonCode, AdminService, ExecutionResult, SafetySnapshot,
};
use aequora_store_postgres::admin_store::PostgresAdminStore;
use std::{sync::Arc, time::SystemTime};
use tokio::runtime::Handle;

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let pool = backend.pool().clone();
    let feed = PostgresFeedStore::new(pool.clone(), authority);
    let registration = registration(tenant)?;
    let cursor = feed
        .register(&registration, tenant, SyncScopeId::new())
        .await?;
    let lease = feed
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let runtime = Handle::current();
    tokio::task::spawn_blocking(move || {
        verify_admin_actions(pool, authority, runtime, tenant, cursor)
    })
    .await?
    .map_err(|err| -> Box<dyn std::error::Error> { err })?;
    assert_eq!(feed.release(&lease).await, Err(FeedError::StaleWorker));
    assert_eq!(feed.cursor(cursor.consumer_id).await?, Some(cursor));
    assert_eq!(
        feed.registration(cursor.consumer_id)
            .await?
            .ok_or("consumer missing")?
            .status,
        ConsumerStatus::Active
    );
    Ok(())
}

fn verify_admin_actions(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    runtime: Handle,
    tenant: TenantId,
    cursor: ConsumerCursor,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let store = Arc::new(PostgresAdminStore::new(pool, authority, Runtime(runtime)));
    let target = store.feed_consumer_status_target(tenant, cursor.consumer_id)?;
    let command = AdminCommand::PauseConsumer {
        target: target.clone(),
    };
    let mut actor = principal("operator", now);
    actor.tenant_scope = Some(tenant);
    actor.permissions.insert(command.permission());
    let new_action = |command| AdminAction {
        admin_operation_id: AdminOperationId::new(),
        actor: actor.clone(),
        reason: AdminReasonCode::PlannedMaintenance,
        reason_note: None,
        command,
        plan: None,
    };
    let pause = new_action(command);
    assert_eq!(store.execute(&pause), Err(AdminError::OperationNotFound));
    let interrupted_service = AdminService::new(
        store.clone(),
        Arc::new(InterruptAfterPause(store.clone())),
        store.clone(),
    );
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        interrupted_service.submit(pause.clone(), now)
    }));
    match outcome {
        Err(error) if error.is::<Interrupted>() => {}
        Err(error) => std::panic::resume_unwind(error),
        Ok(result) => {
            result?;
            panic!("expected interruption after pause committed");
        }
    }

    let service = AdminService::new(store.clone(), store.clone(), store.clone());
    assert_eq!(
        service.submit(new_action(AdminCommand::ResumeConsumer { target }), now),
        Err(AdminError::PlanStale)
    );
    let target = store.feed_consumer_status_target(tenant, cursor.consumer_id)?;
    let resumed = service.submit(new_action(AdminCommand::ResumeConsumer { target }), now)?;
    assert_eq!(resumed.status, AdminOperationStatus::Completed);
    let completed = store.recover_feed_consumer_status(pause.admin_operation_id, &actor, now)?;
    assert_eq!(completed.status, AdminOperationStatus::Completed);
    assert_eq!(
        store.recover_feed_consumer_status(pause.admin_operation_id, &actor, now)?,
        completed
    );
    Ok(())
}

struct Interrupted;

struct InterruptAfterPause(Arc<PostgresAdminStore<Runtime>>);

impl AdminCommandExecutor for InterruptAfterPause {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        self.0.safety_snapshot(command)
    }

    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.execute(action)?;
        std::panic::panic_any(Interrupted)
    }
}
