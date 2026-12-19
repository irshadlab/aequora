use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminService, AssuranceLevel,
    ConfigGeneration, ExecutionResult, MaintenanceId, MaintenanceMode, MaintenanceState,
    MaintenanceStateStore, PermissionId, SafetySnapshot,
};
use aequora_store_postgres::admin_store::{AdminBlockingRuntime, PostgresAdminStore};
use std::{future::Future, time::SystemTime};
use tokio::runtime::Handle;

struct Runtime(Handle);

impl AdminBlockingRuntime for Runtime {
    fn wait<T>(
        &self,
        work: impl Future<Output = Result<T, AdminError>> + Send,
    ) -> Result<T, AdminError> {
        self.0.block_on(work)
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    let admin = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(job_registry(1)?),
    );
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let tenant = TenantId::new();
    let admitted = new_job(tenant, authority.epoch)?;
    jobs.insert(admitted.clone()).await?;
    let request = claim_request(WorkerId::new(), 1)?;
    let claim = jobs.claim_ready(request.clone()).await?;
    assert_eq!(claim[0].job.job_id, admitted.job.job_id);
    let pending = new_job(tenant, authority.epoch)?;
    jobs.insert(pending.clone()).await?;

    let handle = admin.clone();
    tokio::task::spawn_blocking(move || {
        let state = handle.initialize_maintenance(MaintenanceState {
            maintenance_id: MaintenanceId::new(),
            mode: MaintenanceMode::Normal,
            generation: ConfigGeneration::INITIAL,
            reason: AdminReasonCode::PlannedMaintenance,
            effective_at_unix_ms: now,
        })?;
        handle.compare_and_swap(
            state.generation,
            MaintenanceState {
                mode: MaintenanceMode::Drain,
                ..state
            },
        )
    })
    .await??;
    assert_eq!(jobs.claim_ready(request.clone()).await?, []);
    jobs.finish(update(&claim[0]), JobRunOutcome::Completed { result: None })
        .await?;
    let handle = admin.clone();
    tokio::task::spawn_blocking(move || {
        let state = handle.current()?;
        handle.compare_and_swap(
            state.generation,
            MaintenanceState {
                mode: MaintenanceMode::Normal,
                ..state
            },
        )
    })
    .await??;
    let claim = jobs.claim_ready(request.clone()).await?;
    assert_eq!(claim[0].job.job_id, pending.job.job_id);
    jobs.finish(
        update(&claim[0]),
        JobRunOutcome::TerminalFailure { error_code: 1 },
    )
    .await?;
    let without_registry = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let job = pending.job.job_id;
    tokio::task::spawn_blocking(move || {
        let actor = job_admin(tenant, now);
        let service = AdminService::new(
            without_registry.clone(),
            without_registry.clone(),
            without_registry.clone(),
        );
        let retry = action(
            &actor,
            AdminCommand::RetryJob {
                target: without_registry.job_admin_target(tenant, job)?,
                job_id: job,
            },
        );
        assert_eq!(
            service.submit(retry, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    verify_admin_actions(admin.clone(), tenant, pending.job.job_id, now).await?;
    assert_eq!(
        jobs.status(pending.job.job_id, tenant).await?.state,
        JobState::Canceled
    );
    verify_retry_guard_and_quarantine(jobs, authority, admin, tenant, now).await?;
    Ok(())
}

pub(super) async fn verify_tenant_claims(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let tenant = TenantId::new();
    let blocked = new_job(tenant, authority.epoch)?;
    let runnable = new_job(TenantId::new(), authority.epoch)?;
    jobs.insert(blocked.clone()).await?;
    jobs.insert(runnable.clone()).await?;
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let handle = store.clone();
    tokio::task::spawn_blocking(move || {
        let mut actor = job_admin(tenant, now);
        actor.permissions.insert(PermissionId::TenantManage);
        let service = AdminService::new(handle.clone(), handle.clone(), handle.clone());
        let request = action(
            &actor,
            AdminCommand::SetTenantReadOnly {
                target: handle.tenant_access_target(tenant)?,
                read_only: true,
            },
        );
        assert_eq!(
            service.submit(request, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    let claims = jobs.claim_ready(claim_request(WorkerId::new(), 2)?).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.job_id, runnable.job.job_id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::Completed { result: None },
    )
    .await?;
    let legacy = sqlx::query("UPDATE aequora_runtime_jobs SET state='running',fence=fence+1,worker_id=$2,lease_expires_ms=1 WHERE job_id=$1")
        .bind(blocked.job.job_id.as_uuid()).bind(WorkerId::new().as_uuid()).execute(backend.pool()).await;
    let Err(sqlx::Error::Database(error)) = legacy else {
        return Err("legacy job writer bypassed tenant admission".into());
    };
    assert_eq!(error.message(), "tenant admission policy blocks new work");
    tokio::task::spawn_blocking(move || {
        let mut actor = job_admin(tenant, now);
        actor.permissions.insert(PermissionId::TenantManage);
        let service = AdminService::new(store.clone(), store.clone(), store.clone());
        let request = action(
            &actor,
            AdminCommand::SetTenantReadOnly {
                target: store.tenant_access_target(tenant)?,
                read_only: false,
            },
        );
        assert_eq!(
            service.submit(request, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    let claims = jobs.claim_ready(claim_request(WorkerId::new(), 2)?).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.job_id, blocked.job.job_id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::Completed { result: None },
    )
    .await?;
    Ok(())
}

async fn verify_retry_guard_and_quarantine(
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
    admin: Arc<PostgresAdminStore<Runtime>>,
    tenant: TenantId,
    now: u64,
) -> TestResult {
    let mut external = new_job(tenant, authority.epoch)?;
    external.job.kind = JobKind::new(2)?;
    jobs.insert(external.clone()).await?;
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [external.job.kind].into();
    let claims = jobs.claim_ready(request).await?;
    assert_eq!(claims[0].job.job_id, external.job.job_id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::TerminalFailure { error_code: 1 },
    )
    .await?;
    assert_eq!(
        jobs.admin_transition(
            external.job.job_id,
            tenant,
            aequora_authority::jobs::AdminAction::Retry,
            1
        )
        .await,
        Err(JobStoreError::StateConflict)
    );
    let quarantined = new_job(tenant, authority.epoch)?;
    jobs.insert(quarantined.clone()).await?;
    let external_id = external.job.job_id;
    let quarantined_id = quarantined.job.job_id;
    tokio::task::spawn_blocking(move || {
        let actor = job_admin(tenant, now);
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let retry = action(
            &actor,
            AdminCommand::RetryJob {
                target: admin.job_admin_target(tenant, external_id)?,
                job_id: external_id,
            },
        );
        assert_eq!(
            service.submit(retry, now),
            Err(AdminError::PostconditionNotVerified)
        );
        let quarantine = action(
            &actor,
            AdminCommand::QuarantineJob {
                target: admin.job_admin_target(tenant, quarantined_id)?,
                job_id: quarantined_id,
            },
        );
        assert_eq!(
            service.submit(quarantine, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    assert_eq!(
        jobs.status(external_id, tenant).await?.state,
        JobState::Failed
    );
    assert_eq!(
        jobs.status(quarantined_id, tenant).await?.state,
        JobState::Quarantined
    );
    Ok(())
}

async fn verify_admin_actions(
    admin: Arc<PostgresAdminStore<Runtime>>,
    tenant: TenantId,
    job: JobId,
    now: u64,
) -> TestResult {
    tokio::task::spawn_blocking(move || {
        let actor = job_admin(tenant, now);
        let retry = action(
            &actor,
            AdminCommand::RetryJob {
                target: admin.job_admin_target(tenant, job)?,
                job_id: job,
            },
        );
        let service = AdminService::new(
            admin.clone(),
            Arc::new(InterruptAfterCommit(admin.clone())),
            admin.clone(),
        );
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            service.submit(retry.clone(), now)
        }));
        match interrupted {
            Err(error) if error.is::<Committed>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after committing job transition");
            }
        }
        let recovered = admin.recover_postgres_completion(retry.admin_operation_id, &actor, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let stale = action(
            &actor,
            AdminCommand::CancelJob {
                target: retry.command.target().clone(),
                job_id: job,
            },
        );
        assert!(service.submit(stale, now).is_err());
        let cancel = action(
            &actor,
            AdminCommand::CancelJob {
                target: admin.job_admin_target(tenant, job)?,
                job_id: job,
            },
        );
        assert_eq!(
            service.submit(cancel, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn request_reconciliation(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    job: JobId,
) -> TestResult {
    let admin = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    tokio::task::spawn_blocking(move || {
        let mut actor = job_admin(tenant, now);
        actor.permissions.insert(PermissionId::JobsReconcile);
        let reconcile = action(
            &actor,
            AdminCommand::ReconcileJob {
                target: admin.job_reconciliation_target(tenant, job)?,
                job_id: job,
            },
        );
        let service = AdminService::new(
            admin.clone(),
            Arc::new(InterruptAfterCommit(admin.clone())),
            admin.clone(),
        );
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            service.submit(reconcile.clone(), now)
        }));
        match interrupted {
            Err(error) if error.is::<Committed>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after committing reconciliation request");
            }
        }
        let recovered =
            admin.recover_postgres_completion(reconcile.admin_operation_id, &actor, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        assert_eq!(
            admin.recover_postgres_completion(reconcile.admin_operation_id, &actor, now)?,
            recovered
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

fn job_admin(tenant: TenantId, now: u64) -> AdminPrincipal {
    AdminPrincipal {
        principal_id: "job-admin".into(),
        tenant_scope: Some(tenant),
        permissions: [
            PermissionId::JobsRetry,
            PermissionId::JobsCancel,
            PermissionId::JobsQuarantine,
        ]
        .into(),
        assurance: AssuranceLevel::Mfa,
        authenticated_at_unix_ms: now,
        expires_at_unix_ms: now + 60_000,
        break_glass_session_id: None,
    }
}

fn action(actor: &AdminPrincipal, command: AdminCommand) -> AdminAction {
    AdminAction {
        admin_operation_id: AdminOperationId::new(),
        actor: actor.clone(),
        reason: AdminReasonCode::IncidentResponse,
        reason_note: Some("reviewed job operation".into()),
        command,
        plan: None,
    }
}

struct Committed;
struct InterruptAfterCommit(Arc<PostgresAdminStore<Runtime>>);

impl AdminCommandExecutor for InterruptAfterCommit {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        self.0.safety_snapshot(command)
    }

    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.execute(action)?;
        std::panic::panic_any(Committed)
    }
}
