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

pub(super) async fn verify_snapshot_build_job(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let kind = JobKind::new(3)?;
    let version = JobPayloadSchemaVersion::new(1)?;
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
    let mut actor = job_admin(tenant, now);
    actor.permissions.insert(PermissionId::SnapshotBuild);
    let executor = admin.clone();
    let requester = actor.clone();
    let (operation, job) = tokio::task::spawn_blocking(move || {
        let service = AdminService::new(executor.clone(), executor.clone(), executor.clone());
        let request = action(
            &requester,
            AdminCommand::BuildSnapshot {
                target: executor.snapshot_build_target(tenant, scope, kind, version, 1, &[])?,
            },
        );
        let id = request.admin_operation_id;
        let accepted = service.submit(request, now)?;
        assert_eq!(accepted.status, AdminOperationStatus::Executing);
        assert_eq!(
            executor.recover_postgres_completion(id, &requester, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>((id, accepted.job_id.ok_or(AdminError::StoreContract)?))
    })
    .await??;
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [kind].into();
    let claim = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    assert!(
        backend
            .run_scheduled_snapshot(
                authority,
                update(&claim),
                &[aequora_protocol::Partition {
                    kind: 1,
                    value: vec![1]
                }]
            )
            .await
            .is_err()
    );
    let snapshot = backend
        .run_scheduled_snapshot(authority, update(&claim), &[])
        .await?;
    assert_eq!(
        backend
            .run_scheduled_snapshot(authority, update(&claim), &[])
            .await?,
        snapshot
    );
    jobs.finish(update(&claim), JobRunOutcome::Completed { result: None })
        .await?;
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            admin
                .recover_postgres_completion(operation, &actor, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn verify_integrity_scan_job(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_protocol::integrity::{IntegrityGeneration, PartitionScheme};
    use aequora_store_postgres::admin_store::IntegrityScanRequest;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    seed_scan_scope(backend, authority, tenant, scope).await?;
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
    let mut actor = job_admin(tenant, now);
    actor.permissions.insert(PermissionId::IntegrityScan);
    let mut request = IntegrityScanRequest {
        tenant,
        scope,
        authority_id: authority.authority_id,
        authority_epoch: authority.epoch,
        kind: JobKind::new(3)?,
        version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
        generation: IntegrityGeneration(1),
        scheme: PartitionScheme::new(4)?,
        max_entities: 10,
        max_payload_bytes: 1,
    };
    let (failed, job) = schedule_scan(admin.clone(), actor.clone(), request.clone(), now).await?;
    let mut claim_request = claim_request(WorkerId::new(), 1)?;
    claim_request.supported_kinds = [request.kind].into();
    let claim = jobs.claim_ready(claim_request.clone()).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    assert!(
        backend
            .run_scheduled_integrity_scan(authority, update(&claim))
            .await
            .is_err()
    );
    jobs.finish(
        update(&claim),
        JobRunOutcome::TerminalFailure { error_code: 1 },
    )
    .await?;
    request.max_payload_bytes = 1024;
    let (operation, job) = schedule_scan(admin.clone(), actor.clone(), request, now).await?;
    let claim = jobs.claim_ready(claim_request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let result = backend
        .run_scheduled_integrity_scan(authority, update(&claim))
        .await?;
    assert_eq!(result.manifest.entity_count, 1);
    assert_eq!(
        result.manifest.boundary.sequence,
        aequora_types::Sequence(1)
    );
    assert_eq!(
        backend
            .run_scheduled_integrity_scan(authority, update(&claim))
            .await?,
        result
    );
    jobs.finish(update(&claim), JobRunOutcome::Completed { result: None })
        .await?;
    assert_eq!(
        backend.integrity_scan_result(tenant, operation).await?,
        Some(result)
    );
    assert_eq!(
        backend
            .integrity_scan_result(TenantId::new(), operation)
            .await?,
        None
    );
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            admin.recover_postgres_completion(failed, &actor, now),
            Err(AdminError::PostconditionNotVerified)
        );
        assert_eq!(
            admin
                .recover_postgres_completion(operation, &actor, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn seed_scan_scope(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
) -> TestResult {
    let payload = vec![1, 2, 3];
    backend
        .commit_operation(CommitOperation {
            authority: Some(authority),
            operation_id: OperationId::new(),
            event_id: EventId::new(),
            operation_lineage: LineageContext::root(),
            actor_id: ActorId::new(),
            device_id: DeviceId::new(),
            operation_kind: 1,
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
        .await?;
    Ok(())
}

async fn schedule_scan(
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    request: aequora_store_postgres::admin_store::IntegrityScanRequest,
    now: u64,
) -> TestResult<(AdminOperationId, JobId)> {
    Ok(tokio::task::spawn_blocking(move || {
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let request = action(
            &actor,
            AdminCommand::ScanIntegrity {
                target: admin.integrity_scan_target(&request)?,
            },
        );
        let id = request.admin_operation_id;
        let accepted = service.submit(request, now)?;
        assert_eq!(accepted.status, AdminOperationStatus::Executing);
        assert_eq!(
            admin.recover_postgres_completion(id, &actor, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>((id, accepted.job_id.ok_or(AdminError::StoreContract)?))
    })
    .await??)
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
