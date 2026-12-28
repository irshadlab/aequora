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
    verify_snapshot_handler(backend, authority, &claim).await?;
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

async fn verify_scan_partition_export(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    operation: AdminOperationId,
    result: &aequora_protocol::integrity::IntegritySnapshot,
) -> TestResult {
    let partitions = result
        .partitions
        .iter()
        .map(|leaf| leaf.partition)
        .collect::<Vec<_>>();
    let data = backend
        .integrity_scan_partition_data(authority, tenant, operation, &partitions)
        .await?;
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].payload.len(), 3);
    assert!(
        backend
            .integrity_scan_partition_data(authority, TenantId::new(), operation, &partitions)
            .await
            .is_err()
    );
    assert!(
        backend
            .integrity_scan_partition_data(
                authority,
                tenant,
                operation,
                &[partitions[0], partitions[0]]
            )
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_scan_result(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    operation: AdminOperationId,
    result: aequora_protocol::integrity::IntegritySnapshot,
) -> TestResult {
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
    Ok(())
}

pub(super) async fn verify_region_job_drain(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_authority::admin::PlanReference;
    use aequora_types::RegionId;
    let tenant = TenantId::new();
    let primary = RegionId::new(1);
    let blocked = RegionId::new(2);
    let allowed = RegionId::new(3);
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
        admin.observe_region_topology(primary, &[primary, blocked, allowed].into())?;
        let mut actor = job_admin(tenant, now);
        actor.tenant_scope = None;
        actor.permissions.insert(PermissionId::RegionDrain);
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let mut action = action(
            &actor,
            AdminCommand::DrainRegion {
                target: admin.region_drain_target(blocked)?,
            },
        );
        let plan = service.plan(&actor, &action.command, now)?;
        action.plan = Some(PlanReference {
            plan_id: plan.plan_id,
            action_digest: plan.action_digest,
        });
        assert_eq!(
            service.submit(action, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    let mut first = new_job(tenant, authority.epoch)?;
    first.job.kind = JobKind::new(3)?;
    first.job.region_policy = JobExecutionRegionPolicy::SpecificRegion(blocked);
    jobs.insert(first).await?;
    let mut second = new_job(tenant, authority.epoch)?;
    second.job.kind = JobKind::new(3)?;
    second.job.region_policy = JobExecutionRegionPolicy::SpecificRegion(allowed);
    jobs.insert(second.clone()).await?;
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [JobKind::new(3)?].into();
    request.allowed_regions = [blocked, allowed].into();
    let claims = jobs.claim_ready(request.clone()).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.job_id, second.job.job_id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::Completed { result: None },
    )
    .await?;
    assert_eq!(jobs.claim_ready(request).await?, []);
    let mut unpinned = new_job(tenant, authority.epoch)?;
    unpinned.job.kind = JobKind::new(3)?;
    jobs.insert(unpinned.clone()).await?;
    let drained_worker = PostgresJobStore::new(backend.pool().clone(), authority, job_registry(1)?)
        .with_worker_region(blocked);
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [JobKind::new(3)?].into();
    assert_eq!(drained_worker.claim_ready(request.clone()).await?, []);
    let claims = jobs.claim_ready(request).await?;
    assert_eq!(claims[0].job.job_id, unpinned.job.job_id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::Completed { result: None },
    )
    .await?;
    Ok(())
}

async fn verify_integrity_diagnostics(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    job: JobId,
) -> TestResult {
    use aequora_diagnostics::{
        DiagnosticPolicy, DiagnosticProvider, DiagnosticRequest, DiagnosticSectionId,
        DiagnosticSelector, DiagnosticValue, IncidentId,
    };
    let provider = aequora_store_postgres::diagnostics::PostgresDiagnosticProvider::new(
        backend.pool().clone(),
        tenant,
        10,
    )?;
    let request = DiagnosticRequest {
        incident_id: IncidentId::new(),
        tenant_id: tenant,
        selectors: vec![DiagnosticSelector::Job(job)],
        requested_sections: [DiagnosticSectionId::Integrity].into(),
        boundary: None,
        policy: DiagnosticPolicy::support_minimal(),
    };
    let evidence = provider
        .diagnostics(&request, DiagnosticSectionId::Integrity)
        .await?;
    assert_eq!(evidence.records.len(), 1);
    assert_eq!(
        evidence.records[0]
            .fields
            .get("receipt_present")
            .map(|value| &value.value),
        Some(&DiagnosticValue::Number(1))
    );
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
    verify_integrity_handler(backend, authority, &claim).await?;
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
    verify_integrity_diagnostics(backend, tenant, job).await?;
    verify_scan_partition_export(backend, authority, tenant, operation, &result).await?;
    jobs.finish(update(&claim), JobRunOutcome::Completed { result: None })
        .await?;
    verify_remote_repair_job(
        backend,
        jobs,
        admin.clone(),
        actor.clone(),
        operation,
        &result,
        authority,
    )
    .await?;
    verify_scan_result(backend, tenant, operation, result).await?;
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

async fn schedule_remote_repair(
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    request: aequora_store_postgres::admin_store::IntegrityRepairRequest,
    auth: aequora_authority::executor::AuthContext,
) -> TestResult<AdminOperationId> {
    use aequora_authority::admin::PlanReference;
    let now = actor.authenticated_at_unix_ms;
    let scope = request.plan.boundary.scope;
    let admin_copy = admin.clone();
    let actor_copy = actor.clone();
    Ok(tokio::task::spawn_blocking(move || {
        let service = AdminService::new(admin_copy.clone(), admin_copy.clone(), admin_copy.clone());
        let mut action = action(
            &actor_copy,
            AdminCommand::RepairIntegrity {
                target: admin_copy.integrity_repair_target(&request)?,
            },
        );
        let plan = service.plan(&actor_copy, &action.command, now)?;
        action.plan = Some(PlanReference {
            plan_id: plan.plan_id,
            action_digest: plan.action_digest,
        });
        let id = action.admin_operation_id;
        assert_eq!(
            service.submit(action, now)?.status,
            AdminOperationStatus::Executing
        );
        assert_eq!(
            admin_copy.recover_postgres_completion(id, &actor_copy, now),
            Err(AdminError::PostconditionNotVerified)
        );
        assert!(
            admin_copy
                .remote_integrity_repair_dispatch(id, &auth, 1, scope)
                .is_err()
        );
        Ok::<_, AdminError>(id)
    })
    .await??)
}

async fn verify_remote_repair_job(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    admin: Arc<PostgresAdminStore<Runtime>>,
    mut actor: AdminPrincipal,
    scan: AdminOperationId,
    evidence: &aequora_protocol::integrity::IntegritySnapshot,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_authority::executor::AuthContext;
    use aequora_protocol::integrity::{RepairPlan, RepairStrategy};
    use aequora_store_postgres::{
        PostgresDeviceRecord, PostgresDeviceStatus, admin_store::IntegrityRepairRequest,
    };
    let tenant = actor.tenant_scope.ok_or(AdminError::InvalidTarget)?;
    let auth = AuthContext {
        actor_id: ActorId::new(),
        tenant_id: tenant,
        device_id: DeviceId::new(),
    };
    backend
        .upsert_device(&PostgresDeviceRecord {
            tenant_id: tenant,
            actor_id: auth.actor_id,
            device_id: auth.device_id,
            public_key: vec![1; 32],
            binding_generation: 1,
            status: PostgresDeviceStatus::Active,
            last_seen_unix_ms: 1,
            last_ack_sequence: evidence.manifest.boundary.sequence,
        })
        .await?;
    let entity = backend
        .integrity_scan_partition_data(
            authority,
            tenant,
            scan,
            &evidence
                .partitions
                .iter()
                .map(|leaf| leaf.partition)
                .collect::<Vec<_>>(),
        )
        .await?[0]
        .entity;
    actor.permissions.insert(PermissionId::IntegrityRepair);
    let request = IntegrityRepairRequest {
        tenant,
        actor: auth.actor_id,
        device: auth.device_id,
        binding_generation: 1,
        scan,
        plan: RepairPlan {
            repair_id: aequora_types::RepairId::new(),
            boundary: evidence.manifest.boundary,
            affected_entities: vec![entity],
            strategy: RepairStrategy::ReplaceEntities,
        },
        kind: JobKind::new(3)?,
        version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    let repair_id = request.plan.repair_id;
    let operation = schedule_remote_repair(admin.clone(), actor.clone(), request, auth).await?;
    let mut claim_request = claim_request(WorkerId::new(), 1)?;
    claim_request.supported_kinds = [JobKind::new(3)?].into();
    let claim = jobs.claim_ready(claim_request).await?.remove(0);
    assert_eq!(claim.job.job_id, JobId::from_uuid(operation.as_uuid()));
    let evidence = evidence.clone();
    tokio::task::spawn_blocking(move || {
        verify_remote_repair_receipt(
            &admin, &actor, auth, operation, repair_id, &evidence, entity,
        )
    })
    .await??;
    jobs.finish(update(&claim), JobRunOutcome::Completed { result: None })
        .await?;
    Ok(())
}

fn verify_remote_repair_receipt(
    admin: &PostgresAdminStore<Runtime>,
    actor: &AdminPrincipal,
    auth: aequora_authority::executor::AuthContext,
    operation: AdminOperationId,
    repair_id: aequora_types::RepairId,
    evidence: &aequora_protocol::integrity::IntegritySnapshot,
    entity: EntityRef,
) -> Result<(), AdminError> {
    use aequora_authority::executor::AuthContext;
    use aequora_store_postgres::admin_store::IntegrityRepairReceipt;
    let scope = evidence.manifest.scope;
    let now = actor.authenticated_at_unix_ms;
    let wrong = AuthContext {
        device_id: DeviceId::new(),
        ..auth
    };
    assert!(
        admin
            .remote_integrity_repair_dispatch(operation, &wrong, 1, scope)
            .is_err()
    );
    assert!(
        admin
            .remote_integrity_repair_dispatch(operation, &auth, 2, scope)
            .is_err()
    );
    assert!(
        admin
            .remote_integrity_repair_dispatch(operation, &auth, 1, SyncScopeId::new())
            .is_err()
    );
    let (dispatch, data) = admin.remote_integrity_repair_dispatch(operation, &auth, 1, scope)?;
    assert_eq!(
        admin.remote_integrity_repair_manifest(operation, &auth, 1, scope)?,
        dispatch
    );
    assert_eq!(data.len(), 1);
    assert_eq!(data[0].entity, entity);
    let mut receipt = IntegrityRepairReceipt {
        action_digest: dispatch.action_digest,
        repair_id,
        after: evidence.clone(),
    };
    receipt.action_digest[0] ^= 1;
    assert!(
        admin
            .record_remote_integrity_repair(operation, &auth, 1, scope, &receipt)
            .is_err()
    );
    receipt.action_digest = dispatch.action_digest;
    assert!(
        admin
            .record_remote_integrity_repair(operation, &wrong, 1, scope, &receipt)
            .is_err()
    );
    let mut corrupt = receipt.clone();
    corrupt.after.manifest.entity_count += 1;
    assert_eq!(
        admin.record_remote_integrity_repair(operation, &auth, 1, scope, &corrupt),
        Err(AdminError::PostconditionNotVerified)
    );
    admin.record_remote_integrity_repair(operation, &auth, 1, scope, &receipt)?;
    admin.record_remote_integrity_repair(operation, &auth, 1, scope, &receipt)?;
    assert_eq!(
        admin
            .recover_postgres_completion(operation, actor, now)?
            .status,
        AdminOperationStatus::Completed
    );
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

struct EmptyPartitions;

#[async_trait::async_trait]
impl aequora_store_postgres::maintenance_workers::SnapshotPartitionResolver for EmptyPartitions {
    async fn partitions(
        &self,
        _: &aequora_store_postgres::admin_store::SnapshotBuildRequest,
    ) -> Result<Vec<aequora_protocol::Partition>, aequora_store::StoreError> {
        Ok(vec![])
    }
}

fn handler_context(
    claim: &aequora_authority::jobs::ClaimedJob,
) -> aequora_authority::jobs::JobHandlerContext {
    aequora_authority::jobs::JobHandlerContext {
        job_id: claim.job.job_id,
        tenant_id: claim.job.tenant_id,
        attempt: claim.job.attempt_count,
        fence: claim.lease.fencing_token,
        correlation_id: claim.job.lineage.correlation_id,
        caused_by: claim.job.lineage.caused_by,
        cancellation_requested: false,
    }
}

async fn verify_snapshot_handler(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    claim: &aequora_authority::jobs::ClaimedJob,
) -> TestResult {
    use aequora_authority::jobs::JobHandler;
    let handler = aequora_store_postgres::maintenance_workers::SnapshotBuildHandler {
        backend: Arc::new(backend.clone()),
        authority,
        worker_id: claim.lease.worker_id,
        partitions: Arc::new(EmptyPartitions),
    };
    assert_eq!(
        handler
            .run(&handler_context(claim), &claim.job.payload, None)
            .await?,
        JobRunOutcome::Completed { result: None }
    );
    Ok(())
}
async fn verify_integrity_handler(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    claim: &aequora_authority::jobs::ClaimedJob,
) -> TestResult {
    use aequora_authority::jobs::JobHandler;
    let handler = aequora_store_postgres::maintenance_workers::IntegrityScanHandler {
        backend: Arc::new(backend.clone()),
        authority,
        worker_id: claim.lease.worker_id,
    };
    assert_eq!(
        handler
            .run(&handler_context(claim), &claim.job.payload, None)
            .await?,
        JobRunOutcome::Completed { result: None }
    );
    Ok(())
}

pub(super) async fn verify_reviewed_governance_work(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    verify_domain_erasure(backend, jobs, authority).await?;
    verify_external_governance(backend, jobs, authority).await?;
    verify_fenced_incident_custody(backend, jobs, authority, 10_000).await?;
    verify_custody_revision_race(backend, jobs, authority).await
}

struct CustodyVerificationFixture {
    allow: std::sync::atomic::AtomicBool,
    calls: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl aequora_authority::governance::IncidentArtifactVerifier for CustodyVerificationFixture {
    async fn verify(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
        artifact: &aequora_authority::governance::PreparedIncidentArtifact,
    ) -> Result<(), aequora_authority::governance::GovernanceError> {
        use aequora_authority::governance::{ExternalGovernanceWork, GovernanceError};
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        if !self.allow.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(GovernanceError::ExternalEffectUnverified);
        }
        artifact.custody_evidence(request, request.requested_at_unix_ms)?;
        Ok(())
    }
}

struct CustodyPreparer {
    calls: std::sync::atomic::AtomicUsize,
    bytes: Vec<u8>,
}

#[async_trait::async_trait]
impl aequora_authority::governance::IncidentArtifactPreparer for CustodyPreparer {
    async fn prepare(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
    ) -> Result<
        aequora_authority::governance::PreparedIncidentArtifact,
        aequora_authority::governance::GovernanceError,
    > {
        use aequora_authority::governance::{
            ExternalGovernanceWork, GovernanceError, PreparedIncidentArtifact,
        };
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        Ok(PreparedIncidentArtifact {
            request: (**request).clone(),
            bytes: self.bytes.clone(),
            manifest_digest: [23; 32],
            sanitization_digest: [24; 32],
        })
    }
}

#[allow(clippy::too_many_lines)]
pub(super) async fn verify_fenced_incident_custody(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
    expiry_ms: u64,
) -> TestResult {
    use aequora_authority::governance::{ExternalGovernanceProvider, ExternalGovernanceResult};
    use aequora_authority::{
        governance::{ExternalGovernanceKind, ExternalGovernanceRouter},
        jobs::JobHandler,
    };
    use aequora_store_postgres::admin_store::{
        GovernanceWork, GovernanceWorkReceipt, GovernanceWorkSpec, PostgresFencedIncidentPreparer,
        PostgresIncidentCustodyProvider,
    };
    let tenant = TenantId::new();
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let (mut work, _) = incident_governance_fixture(tenant, now)?;
    let GovernanceWork::CreateIncidentBundle(request) = &mut work else {
        return Err("expected custody".into());
    };
    request.expires_at_unix_ms = now + expiry_ms;
    let admin = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(job_registry(1)?),
    );
    let spec = GovernanceWorkSpec {
        work,
        job_kind: JobKind::new(5)?,
        job_version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    let kind = spec.job_kind;
    let auth_lifetime = expiry_ms.max(60_000) * 3;
    let (operation, job, actor) =
        approve_governance_with_lifetime(admin.clone(), spec, tenant, now, auth_lifetime).await?;
    let mut claim = claim_request(WorkerId::new(), 1)?;
    claim.supported_kinds = [kind].into();
    claim.lease_duration_ms = expiry_ms.max(60_000);
    let claim = jobs.claim_ready(claim).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let lease = update(&claim);
    let dispatch_admin = admin.clone();
    let dispatch = tokio::task::spawn_blocking(move || {
        dispatch_admin.reviewed_external_governance_dispatch(lease)
    })
    .await??;
    let protected_bytes = postcard::to_allocvec(&(
        1_u16,
        b"fixture ciphertext".to_vec(),
        [8_u8; 32],
        "fixture-key",
        Option::<String>::None,
        Option::<Vec<u8>>::None,
    ))?;
    let source = Arc::new(CustodyPreparer {
        calls: std::sync::atomic::AtomicUsize::new(0),
        bytes: protected_bytes.clone(),
    });
    let preparer = Arc::new(PostgresFencedIncidentPreparer::new(
        admin.clone(),
        source.clone(),
    ));
    let verifier = Arc::new(CustodyVerificationFixture {
        allow: false.into(),
        calls: 0.into(),
    });
    let provider = Arc::new(
        PostgresIncidentCustodyProvider::new(admin.clone(), preparer)
            .with_artifact_verifier(verifier.clone()),
    );
    assert!(provider.lookup_fenced(&dispatch).await?.is_none());
    let mut altered = dispatch.clone();
    altered.stage_digest = [9; 32];
    assert!(provider.execute_fenced(&altered).await.is_err());
    assert_eq!(source.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(provider.execute_fenced(&dispatch).await.is_err());
    assert!(provider.lookup_fenced(&dispatch).await?.is_none());
    verifier
        .allow
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let receipt = provider.execute_fenced(&dispatch).await?;
    assert_eq!(provider.execute_fenced(&dispatch).await?, receipt);
    assert_eq!(verifier.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(
        provider.lookup_fenced(&dispatch).await?,
        Some(receipt.clone())
    );
    assert_eq!(source.calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    let mut forged = receipt.clone();
    let ExternalGovernanceResult::CreateIncidentBundle(custody) = &mut forged.result else {
        return Err("expected custody receipt".into());
    };
    custody.manifest_digest = [91; 32];
    let confirm = admin.clone();
    assert!(
        tokio::task::spawn_blocking(move || confirm
            .confirm_reviewed_governance(lease, &GovernanceWorkReceipt::External(forged)))
        .await?
        .is_err()
    );
    // Simulated lost response: the normal runtime handler recovers the
    // committed effect through the registered provider's lookup.
    let mut router = ExternalGovernanceRouter::default();
    router.register(
        ExternalGovernanceKind::CreateIncidentBundle,
        provider.clone(),
    )?;
    assert!(
        router
            .register(
                ExternalGovernanceKind::CreateIncidentBundle,
                provider.clone()
            )
            .is_err()
    );
    let worker = aequora_store_postgres::admin_store::ReviewedExternalGovernanceHandler {
        admin: admin.clone(),
        worker_id: claim.lease.worker_id,
        provider: Arc::new(router),
    };
    let mut wrong = handler_context(&claim);
    wrong.tenant_id = TenantId::new();
    assert!(worker.run(&wrong, &claim.job.payload, None).await.is_err());
    let outcome = worker
        .run(&handler_context(&claim), &claim.job.payload, None)
        .await?;
    assert_eq!(outcome, JobRunOutcome::Completed { result: None });
    jobs.finish(lease, outcome).await?;
    verify_fenced_custody_access(
        admin.clone(),
        operation,
        actor.clone(),
        &protected_bytes,
        now,
    )
    .await?;
    assert_eq!(
        provider.lookup_fenced(&dispatch).await?,
        Some(receipt.clone())
    );
    let ExternalGovernanceResult::CreateIncidentBundle(custody) = receipt.result else {
        return Err("expected local custody".into());
    };
    verify_fenced_custody_purge(
        &admin,
        jobs,
        &source,
        operation,
        &actor,
        &custody,
        auth_lifetime,
    )
    .await?;
    Ok(())
}

struct RevisingCustodyPreparer {
    pool: sqlx::PgPool,
}

#[async_trait::async_trait]
impl aequora_authority::governance::IncidentArtifactPreparer for RevisingCustodyPreparer {
    async fn prepare(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
    ) -> Result<
        aequora_authority::governance::PreparedIncidentArtifact,
        aequora_authority::governance::GovernanceError,
    > {
        use aequora_authority::governance::{
            ExternalGovernanceWork, GovernanceError, PreparedIncidentArtifact,
        };
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        // Fixture simulates a concurrent durable governance change after preflight.
        sqlx::query(
            "UPDATE aequora_governance_tenant_fences SET revision=revision+1 WHERE tenant_id=$1",
        )
        .bind(dispatch.tenant.as_uuid())
        .execute(&self.pool)
        .await
        .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        Ok(PreparedIncidentArtifact {
            request: (**request).clone(),
            bytes: postcard::to_allocvec(&(
                1_u16,
                b"ciphertext".to_vec(),
                [8_u8; 32],
                "fixture-key",
                Option::<String>::None,
                Option::<Vec<u8>>::None,
            ))?,
            manifest_digest: [23; 32],
            sanitization_digest: [24; 32],
        })
    }
}

async fn verify_custody_revision_race(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_authority::governance::ExternalGovernanceProvider;
    use aequora_store_postgres::admin_store::{
        GovernanceWorkSpec, PostgresIncidentCustodyProvider,
    };
    let tenant = TenantId::new();
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let (work, _) = incident_governance_fixture(tenant, now)?;
    let admin = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(job_registry(1)?),
    );
    let kind = JobKind::new(5)?;
    let spec = GovernanceWorkSpec {
        work,
        job_kind: kind,
        job_version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    let (operation, job, _) = approve_governance(admin.clone(), spec, tenant, now).await?;
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [kind].into();
    let claim = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let lease = update(&claim);
    let dispatch_admin = admin.clone();
    let dispatch = tokio::task::spawn_blocking(move || {
        dispatch_admin.reviewed_external_governance_dispatch(lease)
    })
    .await??;
    let preparer = Arc::new(
        aequora_store_postgres::admin_store::PostgresFencedIncidentPreparer::new(
            admin.clone(),
            Arc::new(RevisingCustodyPreparer {
                pool: backend.pool().clone(),
            }),
        ),
    );
    let provider = PostgresIncidentCustodyProvider::new(admin, preparer);
    assert!(provider.execute_fenced(&dispatch).await.is_err());
    assert!(provider.lookup_fenced(&dispatch).await?.is_none());
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM aequora_incident_custody_artifacts WHERE operation_id=$1",
    )
    .bind(operation.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    assert_eq!(count, 0);
    jobs.finish(lease, JobRunOutcome::Quarantined { reason_code: 1 })
        .await?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[path = "file_custody.rs"]
mod file_custody;
#[cfg(target_os = "linux")]
use file_custody::FileCopies;

struct RetentionProof(u32);
#[async_trait::async_trait]
impl aequora_authority::governance::IncidentOtherCopiesVerifier for RetentionProof {
    async fn verify_removed(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
    ) -> Result<
        aequora_authority::governance::IncidentOtherCopiesEvidence,
        aequora_authority::governance::GovernanceError,
    > {
        use aequora_authority::governance::{
            ExternalGovernanceWork, GovernanceError, IncidentOtherCopiesEvidence,
        };
        let ExternalGovernanceWork::PurgeIncidentBundle(request) = dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        Ok(IncidentOtherCopiesEvidence {
            request,
            dispatch_digest: dispatch.digest()?,
            remaining_other_registered_copies: self.0,
            verification_digest: [42; 32],
        })
    }
}

async fn verify_fenced_custody_purge(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    jobs: &PostgresJobStore,
    source: &Arc<CustodyPreparer>,
    custody_operation: AdminOperationId,
    actor: &AdminPrincipal,
    custody: &aequora_authority::governance::IncidentBundleCustodyReceipt,
    authentication_lifetime_ms: u64,
) -> TestResult {
    use aequora_authority::governance::ExternalGovernanceProvider;
    use aequora_store_postgres::admin_store::{
        ExternalGovernanceProgress, GovernanceWorkSpec, PostgresIncidentCustodyProvider,
        incident_bundle_purge_work,
    };
    #[cfg(target_os = "linux")]
    let copies = FileCopies::register(
        admin.clone(),
        custody_operation,
        actor.clone(),
        custody.object_digest,
    )
    .await?;
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    tokio::time::sleep(std::time::Duration::from_millis(
        custody.expires_at_unix_ms.saturating_sub(now) + 50,
    ))
    .await;
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let spec = GovernanceWorkSpec {
        work: incident_bundle_purge_work(custody_operation, custody)?,
        job_kind: JobKind::new(5)?,
        job_version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    let kind = spec.job_kind;
    let (operation, job, purge_actor) = approve_governance_with_lifetime(
        admin.clone(),
        spec,
        custody.tenant_id,
        now,
        authentication_lifetime_ms,
    )
    .await?;
    let mut claim_request = claim_request(WorkerId::new(), 1)?;
    claim_request.supported_kinds = [kind].into();
    claim_request.lease_duration_ms = authentication_lifetime_ms.min(180_000);
    let claim = jobs.claim_ready(claim_request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let lease = update(&claim);
    let dispatch_admin = admin.clone();
    let dispatch = tokio::task::spawn_blocking(move || {
        dispatch_admin.reviewed_external_governance_dispatch(lease)
    })
    .await??;
    let unqualified = PostgresIncidentCustodyProvider::new(admin.clone(), source.clone());
    assert!(unqualified.execute_fenced(&dispatch).await.is_err());
    let missing = RetentionProof(1);
    assert!(
        PostgresIncidentCustodyProvider::new(admin.clone(), source.clone())
            .with_other_copies_verifier(Arc::new(missing))
            .execute_fenced(&dispatch)
            .await
            .is_err()
    );
    #[cfg(target_os = "linux")]
    let qualified = copies.remove(admin.clone(), &dispatch).await?;
    #[cfg(not(target_os = "linux"))]
    let qualified = RetentionProof(0);
    let provider = PostgresIncidentCustodyProvider::new(admin.clone(), source.clone())
        .with_other_copies_verifier(Arc::new(qualified));
    let receipt = provider.execute_fenced(&dispatch).await?;
    assert_eq!(
        provider.lookup_fenced(&dispatch).await?,
        Some(receipt.clone())
    );
    assert_eq!(provider.execute_fenced(&dispatch).await?, receipt);
    assert_eq!(
        admin
            .run_reviewed_external_governance(lease, &provider)
            .await?,
        ExternalGovernanceProgress::Verified
    );
    jobs.finish(lease, JobRunOutcome::Completed { result: None })
        .await?;
    let completed = admin.clone();
    let actor = actor.clone();
    tokio::task::spawn_blocking(move || -> Result<(), AdminError> {
        completed.recover_postgres_completion(operation, &purge_actor, now)?;
        assert!(
            completed
                .read_fenced_incident_artifact(custody_operation, &actor, 1024)
                .is_err()
        );
        Ok(())
    })
    .await??;
    Ok(())
}

async fn verify_fenced_custody_access(
    admin: Arc<PostgresAdminStore<Runtime>>,
    operation: AdminOperationId,
    actor: AdminPrincipal,
    expected: &[u8],
    now: u64,
) -> TestResult {
    let expected = expected.to_vec();
    tokio::task::spawn_blocking(move || -> Result<(), AdminError> {
        admin.recover_postgres_completion(operation, &actor, now)?;
        let mut wrong = actor.clone();
        wrong.principal_id = "other-principal".into();
        assert!(
            admin
                .read_fenced_incident_artifact(operation, &wrong, 1024)
                .is_err()
        );
        assert!(
            admin
                .read_fenced_incident_artifact(operation, &actor, 1)
                .is_err()
        );
        assert_eq!(
            admin.read_fenced_incident_artifact(operation, &actor, 1024)?,
            expected
        );
        Ok(())
    })
    .await??;
    Ok(())
}

async fn approve_governance(
    admin: Arc<PostgresAdminStore<Runtime>>,
    spec: aequora_store_postgres::admin_store::GovernanceWorkSpec,
    tenant: TenantId,
    now: u64,
) -> TestResult<(AdminOperationId, JobId, AdminPrincipal)> {
    approve_governance_with_lifetime(admin, spec, tenant, now, 60_000).await
}

async fn approve_governance_with_lifetime(
    admin: Arc<PostgresAdminStore<Runtime>>,
    spec: aequora_store_postgres::admin_store::GovernanceWorkSpec,
    tenant: TenantId,
    now: u64,
    authentication_lifetime_ms: u64,
) -> TestResult<(AdminOperationId, JobId, AdminPrincipal)> {
    use aequora_authority::admin::PlanReference;
    use aequora_store_postgres::admin_store::GovernanceWork;
    Ok(tokio::task::spawn_blocking(move || {
        let mut actor = job_admin(tenant, now);
        actor.expires_at_unix_ms = now + authentication_lifetime_ms;
        actor.permissions.extend([
            PermissionId::GovernanceExecute,
            PermissionId::CryptoDestroy,
            PermissionId::CryptoRotate,
            PermissionId::CryptoRevoke,
            PermissionId::DiagnosticsExport,
            PermissionId::DiagnosticsView,
            PermissionId::JobsReconcile,
        ]);
        let mut reviewer = actor.clone();
        reviewer.principal_id = "governance-reviewer".into();
        let target = admin.reviewed_governance_target(&spec)?;
        let command = match &spec.work {
            GovernanceWork::DestroyKey(_) => AdminCommand::DestroyKey { target },
            GovernanceWork::RotateSigningKey(_) | GovernanceWork::RotateEncryptionKey(_) => {
                AdminCommand::RotateKey { target }
            }
            GovernanceWork::RevokeSigningKey(_) => AdminCommand::RevokeKey { target },
            GovernanceWork::CreateIncidentBundle(_) => {
                AdminCommand::CreateIncidentBundle { target }
            }
            _ => AdminCommand::ExecuteGovernancePlan { target },
        };
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let mut request = action(&actor, command);
        let plan = service.plan(&actor, &request.command, now)?;
        request.plan = Some(PlanReference {
            plan_id: plan.plan_id,
            action_digest: plan.action_digest,
        });
        let id = request.admin_operation_id;
        assert_eq!(
            service.submit(request, now)?.status,
            AdminOperationStatus::AwaitingApproval
        );
        let accepted = service.approve(id, &reviewer, now)?;
        assert_eq!(accepted.status, AdminOperationStatus::Executing);
        Ok::<_, AdminError>((id, accepted.job_id.ok_or(AdminError::StoreContract)?, actor))
    })
    .await??)
}

struct ErasureApplicationFixture {
    backend: SqlxPostgresBackend,
    commit: CommitOperation,
}
#[async_trait::async_trait]
impl aequora_store_postgres::admin_store::DomainErasureApplication for ErasureApplicationFixture {
    async fn map_command(
        &self,
        _: &aequora_store_postgres::admin_store::DomainErasureBinding,
    ) -> Result<aequora_store_postgres::admin_store::MappedDomainErasureCommand, AdminError> {
        Ok(
            aequora_store_postgres::admin_store::MappedDomainErasureCommand {
                payload: b"delete".to_vec(),
                protocol: aequora_types::ProtocolVersion(1),
                schema: aequora_types::SchemaVersion(1),
                created_at: self.commit.timestamp,
            },
        )
    }
    async fn execute_authorized(
        &self,
        scope: SyncScopeId,
        operation: aequora_protocol::OperationEnvelope,
    ) -> Result<(), AdminError> {
        assert_eq!(scope, self.commit.scope_id);
        assert_eq!(operation.operation_id, self.commit.operation_id);
        assert_eq!(operation.metadata.lineage, self.commit.operation_lineage);
        assert_eq!(
            *blake3::hash(&operation.payload).as_bytes(),
            self.commit.command_digest
        );
        assert!(matches!(
            self.backend
                .commit_operation(self.commit.clone())
                .await
                .map_err(|_| AdminError::StoreContract)?,
            CommitOutcome::Applied(_)
        ));
        Err(AdminError::StoreUnavailable) // committed Tx B with a lost response
    }
}

async fn verify_domain_erasure(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store_postgres::admin_store::GovernanceWorkReceipt;
    let (mut commit, spec) = domain_erasure_fixture(backend, authority).await?;
    let tenant = commit.tenant_id;
    let admin = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(job_registry(1)?),
    );
    let stage_admin = admin.clone();
    let stage_spec = spec.clone();
    tokio::task::spawn_blocking(move || stage_admin.reviewed_governance_target(&stage_spec))
        .await??;
    assert!(backend.commit_operation(commit.clone()).await.is_err());
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let (operation, job, actor) =
        approve_governance(admin.clone(), spec.clone(), tenant, now).await?;
    commit.operation_lineage.caused_by = Some(LineageRef::Job(job));
    assert!(backend.commit_operation(commit.clone()).await.is_err());
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [spec.job_kind].into();
    let claim = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let lease = update(&claim);
    let dispatch = admin.clone();
    let checked =
        tokio::task::spawn_blocking(move || dispatch.reviewed_governance_dispatch(lease)).await??;
    assert_eq!(checked, spec);
    let aequora_store_postgres::admin_store::GovernanceWork::DomainErasure(binding) = &spec.work
    else {
        return Err("expected domain binding".into());
    };
    let mapped = binding.mapped_operation(
        job,
        b"delete".to_vec(),
        aequora_types::ProtocolVersion(1),
        aequora_types::SchemaVersion(1),
        commit.timestamp,
    )?;
    assert_eq!(mapped.operation_id, commit.operation_id);
    assert_eq!(mapped.metadata.lineage, commit.operation_lineage);
    assert_eq!(mapped.base_version, commit.expected_version);
    assert!(
        binding
            .mapped_operation(
                job,
                b"other".to_vec(),
                aequora_types::ProtocolVersion(1),
                aequora_types::SchemaVersion(1),
                commit.timestamp
            )
            .is_err()
    );
    assert!(!admin.recover_reviewed_domain_erasure(lease).await?);
    let mut wrong = commit.clone();
    wrong.command_digest = [7; 32];
    assert!(backend.commit_operation(wrong).await.is_err());
    let application = ErasureApplicationFixture {
        backend: backend.clone(),
        commit: commit.clone(),
    };
    admin
        .run_reviewed_domain_erasure(lease, &application)
        .await?;
    admin
        .run_reviewed_domain_erasure(lease, &application)
        .await?;
    assert!(matches!(
        backend.commit_operation(commit).await?,
        CommitOutcome::Duplicate(_)
    ));
    assert!(admin.recover_reviewed_domain_erasure(lease).await?);
    let confirm = admin.clone();
    tokio::task::spawn_blocking(move || {
        confirm.confirm_reviewed_governance(lease, &GovernanceWorkReceipt::DomainErasure)
    })
    .await??;
    jobs.finish(lease, JobRunOutcome::Completed { result: None })
        .await?;
    tokio::task::spawn_blocking(move || admin.recover_postgres_completion(operation, &actor, now))
        .await??;
    verify_domain_erasure_polling(backend, jobs, authority, now).await?;
    Ok(())
}

async fn verify_domain_erasure_polling(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
    now: u64,
) -> TestResult {
    use aequora_authority::jobs::JobHandler;
    use aequora_diagnostics::{
        DiagnosticPolicy, DiagnosticProvider, DiagnosticRequest, DiagnosticSectionId,
        DiagnosticSelector, IncidentId,
    };
    let (mut commit, spec) = domain_erasure_fixture(backend, authority).await?;
    let tenant = commit.tenant_id;
    let admin = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(job_registry(1)?),
    );
    let kind = spec.job_kind;
    let (operation, job, actor) = approve_governance(admin.clone(), spec, tenant, now).await?;
    commit.operation_lineage.caused_by = Some(LineageRef::Job(job));
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [kind].into();
    let route = aequora_store_postgres::admin_store::DomainErasureRoute {
        tenant,
        scope: commit.scope_id,
        entity_type: commit.entity.entity_type,
        operation_kind: commit.operation_kind,
    };
    let application = Arc::new(ErasureApplicationFixture {
        backend: backend.clone(),
        commit,
    });
    let mut router = aequora_store_postgres::admin_store::DomainErasureRouter::default();
    router.register_owned(route, application.clone())?;
    assert!(router.register_owned(route, application).is_err());
    let claim = jobs.claim_ready(request.clone()).await?.remove(0);
    let worker = aequora_store_postgres::admin_store::ReviewedDomainErasureHandler {
        admin: admin.clone(),
        worker_id: claim.lease.worker_id,
        application: Arc::new(router),
    };
    let mut wrong = handler_context(&claim);
    wrong.tenant_id = TenantId::new();
    assert!(worker.run(&wrong, &claim.job.payload, None).await.is_err());
    let outcome = worker
        .run(&handler_context(&claim), &claim.job.payload, None)
        .await?;
    assert_eq!(outcome, JobRunOutcome::Completed { result: None });
    jobs.finish(update(&claim), outcome).await?;
    assert_eq!(jobs.claim_ready(request).await?.len(), 0);
    let provider = aequora_store_postgres::diagnostics::PostgresDiagnosticProvider::new(
        backend.pool().clone(),
        tenant,
        10,
    )?;
    let evidence = DiagnosticRequest {
        incident_id: IncidentId::new(),
        tenant_id: tenant,
        selectors: vec![DiagnosticSelector::Job(job)],
        requested_sections: [DiagnosticSectionId::Job].into(),
        boundary: None,
        policy: DiagnosticPolicy::support_minimal(),
    };
    assert_eq!(
        provider
            .diagnostics(&evidence, DiagnosticSectionId::Job)
            .await?
            .records
            .len(),
        1
    );
    tokio::task::spawn_blocking(move || admin.recover_postgres_completion(operation, &actor, now))
        .await??;
    Ok(())
}

async fn domain_erasure_fixture(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult<(
    CommitOperation,
    aequora_store_postgres::admin_store::GovernanceWorkSpec,
)> {
    use aequora_authority::governance::*;
    use aequora_store_postgres::{
        admin_store::{DomainErasureBinding, GovernanceWork, GovernanceWorkSpec},
        governance::SubjectClassification,
    };
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let entity = EntityRef {
        entity_type: EntityType::new(1)?,
        entity_id: EntityId::new(),
    };
    let payload = vec![1, 2, 3];
    let mut commit = CommitOperation {
        authority: Some(authority),
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        operation_lineage: LineageContext::root(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: 1,
        tenant_id: tenant,
        scope_id: scope,
        entity,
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
    };
    backend.commit_operation(commit.clone()).await?;
    let graph = DataSubjectGraph {
        subject: DataSubjectRef::Principal(commit.actor_id),
        nodes: vec![SubjectGraphNode {
            object: GovernedObjectRef::Entity(entity),
            relation: GovernanceRelation::Owned,
            retention_class: RetentionClassId::new(1)?,
            fields: vec![],
        }],
    };
    backend
        .publish_subject_classification(
            tenant,
            &SubjectClassification {
                generation: 1,
                graph: graph.clone(),
            },
        )
        .await?;
    let plan = ErasurePlan::from_subject_graph(
        SubjectErasureRequest {
            request_id: ErasureRequestId::new(),
            tenant_id: tenant,
            policy_version: RetentionPolicyVersion::new(1)?,
            correlation_id: commit.operation_lineage.correlation_id,
            classification_generation: GovernancePolicyGeneration::new(1)?,
        },
        &graph,
        vec![SubjectErasureDecision {
            object: GovernedObjectRef::Entity(entity),
            action: ErasureActionKind::DeleteEntity(entity),
        }],
        vec![],
    )?;
    let binding = DomainErasureBinding {
        action_id: plan.actions[0].action_id,
        plan,
        classification_generation: 1,
        entity,
        expected_version: EntityVersion::INITIAL,
        actor: commit.actor_id,
        device: commit.device_id,
        scope,
        operation_kind: 1,
        command_digest: *blake3::hash(b"delete").as_bytes(),
    };
    commit.operation_id = binding.operation_id();
    commit.event_id = EventId::new();
    commit.expected_version = Some(EntityVersion::INITIAL);
    commit.next_version = EntityVersion::INITIAL.checked_next().ok_or("version")?;
    commit.change_kind = ChangeKind::Tombstone;
    commit.command_digest = binding.command_digest;
    commit.payload = vec![];
    let spec = GovernanceWorkSpec {
        work: GovernanceWork::DomainErasure(binding),
        job_kind: JobKind::new(4)?,
        job_version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    Ok((commit, spec))
}

struct LostGovernanceReply {
    result: aequora_authority::governance::ExternalGovernanceResult,
    executions: std::sync::atomic::AtomicUsize,
    lookups: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl aequora_authority::governance::ExternalGovernanceProvider for LostGovernanceReply {
    async fn execute_fenced(
        &self,
        _: &aequora_authority::governance::ExternalGovernanceDispatch,
    ) -> Result<
        aequora_authority::governance::ExternalGovernanceReceipt,
        aequora_authority::governance::GovernanceError,
    > {
        self.executions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(aequora_authority::governance::GovernanceError::ExternalEffectUnverified)
    }
    async fn lookup_fenced(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
    ) -> Result<
        Option<aequora_authority::governance::ExternalGovernanceReceipt>,
        aequora_authority::governance::GovernanceError,
    > {
        use aequora_authority::governance::ExternalGovernanceReceipt;
        self.lookups
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Some(ExternalGovernanceReceipt {
            dispatch_digest: dispatch.digest()?,
            evidence_digest: [9; 32],
            result: self.result.clone(),
        }))
    }
}

#[allow(clippy::too_many_lines)]
async fn verify_external_governance(
    backend: &SqlxPostgresBackend,
    jobs: &PostgresJobStore,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_diagnostics::{BundleState, IncidentBundleId, IncidentId, IncidentRegistry};
    use aequora_store_postgres::admin_store::GovernanceWorkSpec;
    let tenant = TenantId::new();
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    for (index, (work, receipt)) in external_governance_fixture(tenant, now)?
        .into_iter()
        .enumerate()
    {
        let admin = Arc::new(
            PostgresAdminStore::new(
                backend.pool().clone(),
                authority,
                Runtime(Handle::current()),
            )
            .with_job_registry(job_registry(1)?),
        );
        let incident = matches!(
            &work,
            aequora_store_postgres::admin_store::GovernanceWork::CreateIncidentBundle(_)
        );
        let spec = GovernanceWorkSpec {
            work,
            job_kind: JobKind::new(5)?,
            job_version: JobPayloadSchemaVersion::new(1)?,
            retention_class: 1,
        };
        let (operation, job, actor) =
            approve_governance(admin.clone(), spec.clone(), tenant, now).await?;
        let mut request = claim_request(WorkerId::new(), 1)?;
        request.supported_kinds = [spec.job_kind].into();
        let provider = LostGovernanceReply {
            result: receipt,
            executions: std::sync::atomic::AtomicUsize::new(0),
            lookups: std::sync::atomic::AtomicUsize::new(0),
        };
        if index == 0 {
            verify_governance_polling(&admin, jobs, request, &provider).await?;
        } else if index == 1 {
            verify_governance_reconciliation(&admin, jobs, request, &actor, &provider).await?;
        } else {
            verify_governance_attempt(&admin, jobs, request, job, spec, provider).await?;
        }
        let completed_admin = admin.clone();
        let original_actor = actor.clone();
        let incident_receipt = tokio::task::spawn_blocking(move || {
            completed_admin.recover_postgres_completion(operation, &actor, now)?;
            if incident {
                let receipt = completed_admin.read_incident_bundle_custody(operation, &actor)?;
                assert_eq!(receipt.ciphertext_digest, [21; 32]);
                let mut wrong = actor.clone();
                wrong.principal_id = "other-diagnostics-principal".into();
                assert!(
                    completed_admin
                        .read_incident_bundle_custody(operation, &wrong)
                        .is_err()
                );
                return Ok::<_, AdminError>(Some(receipt));
            }
            Ok(None)
        })
        .await??;
        if incident {
            let count: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM aequora_incident_bundle_access WHERE operation_id=$1",
            )
            .bind(operation.as_uuid())
            .fetch_one(backend.pool())
            .await?;
            assert_eq!(count, 1);
            let receipt = incident_receipt
                .as_ref()
                .ok_or("missing incident receipt")?;
            let bundle_id = IncidentBundleId::from_uuid(receipt.bundle_id);
            let incident_id = IncidentId::from_uuid(receipt.incident_id);
            let registry = Arc::new(
                aequora_store_postgres::admin_store::PostgresIncidentRegistry::new(
                    backend.pool().clone(),
                    authority,
                    tenant,
                    original_actor.clone(),
                    Runtime(Handle::current()),
                ),
            );
            let read_registry = registry.clone();
            tokio::task::spawn_blocking(
                move || -> Result<(), aequora_diagnostics::DiagnosticError> {
                    let mut incident = read_registry
                        .incident(incident_id)?
                        .ok_or(aequora_diagnostics::DiagnosticError::RegistryUnavailable)?;
                    incident.incident_id = IncidentId::new();
                    read_registry.put_incident(incident.clone())?;
                    read_registry.put_incident(incident.clone())?;
                    let original = incident.clone();
                    incident.state = aequora_diagnostics::IncidentState::Investigating;
                    read_registry.put_incident(incident.clone())?;
                    assert_eq!(
                        read_registry.incident(incident.incident_id)?,
                        Some(incident)
                    );
                    assert!(read_registry.put_incident(original).is_err());
                    let bundle = read_registry
                        .bundle(bundle_id)?
                        .ok_or(aequora_diagnostics::DiagnosticError::RegistryUnavailable)?;
                    assert_eq!(bundle.state, BundleState::Ready);
                    assert_eq!(bundle.digest, Some([21; 32]));
                    assert!(read_registry.put_bundle(bundle).is_err());
                    Ok(())
                },
            )
            .await??;
            verify_incident_expiry_purge(
                &admin,
                jobs,
                operation,
                &original_actor,
                incident_receipt.ok_or("missing incident receipt")?,
            )
            .await?;
            let reconcile = admin.clone();
            tokio::task::spawn_blocking(move || {
                reconcile.reconcile_incident_registry(operation, &original_actor)
            })
            .await??;
            tokio::task::spawn_blocking(
                move || -> Result<(), aequora_diagnostics::DiagnosticError> {
                    let bundle = registry
                        .bundle(bundle_id)?
                        .ok_or(aequora_diagnostics::DiagnosticError::RegistryUnavailable)?;
                    assert_eq!(bundle.state, BundleState::Expired);
                    Ok(())
                },
            )
            .await??;
        }
    }
    Ok(())
}

async fn verify_incident_expiry_purge(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    jobs: &PostgresJobStore,
    operation: AdminOperationId,
    actor: &AdminPrincipal,
    receipt: aequora_authority::governance::IncidentBundleCustodyReceipt,
) -> TestResult {
    use aequora_authority::governance::{ExternalGovernanceResult, IncidentBundlePurgeReceipt};
    use aequora_store_postgres::admin_store::{
        GovernanceWork, GovernanceWorkSpec, incident_bundle_purge_work,
    };
    let work = incident_bundle_purge_work(operation, &receipt)?;
    let GovernanceWork::PurgeIncidentBundle(request) = work else {
        return Err("expected incident purge".into());
    };
    let spec = GovernanceWorkSpec {
        work: GovernanceWork::PurgeIncidentBundle(request),
        job_kind: JobKind::new(5)?,
        job_version: JobPayloadSchemaVersion::new(1)?,
        retention_class: 1,
    };
    let early = admin.clone();
    let early_spec = spec.clone();
    assert!(
        tokio::task::spawn_blocking(move || early.reviewed_governance_target(&early_spec))
            .await?
            .is_err()
    );
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    tokio::time::sleep(std::time::Duration::from_millis(
        receipt.expires_at_unix_ms.saturating_sub(now) + 50,
    ))
    .await;
    let expired = admin.clone();
    let actor = actor.clone();
    assert!(tokio::task::spawn_blocking(move||expired.read_incident_bundle_custody(operation,&actor)).await?.is_err());
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let (purge, job, actor) =
        approve_governance(admin.clone(), spec.clone(), request.tenant_id, now).await?;
    let mut claim = claim_request(WorkerId::new(), 1)?;
    claim.supported_kinds = [spec.job_kind].into();
    let provider = LostGovernanceReply {
        result: ExternalGovernanceResult::PurgeIncidentBundle(Box::new(
            IncidentBundlePurgeReceipt {
                request,
                removed_at_unix_ms: now,
                remaining_registered_copies: 0,
                deletion_evidence_digest: [25; 32],
            },
        )),
        executions: std::sync::atomic::AtomicUsize::new(0),
        lookups: std::sync::atomic::AtomicUsize::new(0),
    };
    verify_governance_attempt(admin, jobs, claim, job, spec, provider).await?;
    let recover = admin.clone();
    tokio::task::spawn_blocking(move || recover.recover_postgres_completion(purge, &actor, now))
        .await??;
    Ok(())
}

async fn verify_governance_reconciliation(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    jobs: &PostgresJobStore,
    request: ClaimRequest,
    actor: &AdminPrincipal,
    provider: &LostGovernanceReply,
) -> TestResult {
    use aequora_store_postgres::admin_store::ExternalGovernanceProgress;
    let claim = jobs.claim_ready(request.clone()).await?.remove(0);
    let job = claim.job.job_id;
    let tenant = claim.job.tenant_id;
    assert_eq!(
        admin
            .run_reviewed_external_governance(update(&claim), provider)
            .await?,
        ExternalGovernanceProgress::AwaitingReceipt
    );
    let reconcile = admin.clone();
    let principal = actor.clone();
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(reconcile.clone(), reconcile.clone(), reconcile.clone());
        let quarantine = action(
            &principal,
            AdminCommand::QuarantineJob {
                target: reconcile.job_admin_target(tenant, job)?,
                job_id: job,
            },
        );
        assert_eq!(
            service
                .submit(quarantine, principal.authenticated_at_unix_ms)?
                .status,
            AdminOperationStatus::Completed
        );
        let command = action(
            &principal,
            AdminCommand::ReconcileJob {
                target: reconcile.job_reconciliation_target(tenant, job)?,
                job_id: job,
            },
        );
        assert_eq!(
            service
                .submit(command, principal.authenticated_at_unix_ms)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    let recovered = jobs.claim_ready(request).await?.remove(0);
    let lease = update(&recovered);
    let check = admin.clone();
    assert!(
        tokio::task::spawn_blocking(move || check.reviewed_external_governance_dispatch(lease))
            .await?
            .is_err()
    );
    assert_eq!(
        admin
            .run_reviewed_external_governance(lease, provider)
            .await?,
        ExternalGovernanceProgress::Verified
    );
    jobs.finish(lease, JobRunOutcome::Completed { result: None })
        .await?;
    assert_eq!(
        provider
            .executions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        provider.lookups.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    Ok(())
}

async fn verify_governance_polling(
    admin: &PostgresAdminStore<Runtime>,
    jobs: &PostgresJobStore,
    request: ClaimRequest,
    provider: &LostGovernanceReply,
) -> TestResult {
    use aequora_store_postgres::admin_store::ExternalGovernanceProgress;
    assert_eq!(
        admin
            .poll_reviewed_external_governance_once(jobs, request.clone(), provider)
            .await?,
        Some(ExternalGovernanceProgress::AwaitingReceipt)
    );
    // Wait for the registered bounded retry delay, then only lookup the old attempt.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert_eq!(
        admin
            .poll_reviewed_external_governance_once(jobs, request, provider)
            .await?,
        Some(ExternalGovernanceProgress::Verified)
    );
    assert_eq!(
        provider
            .executions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        provider.lookups.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    Ok(())
}

async fn verify_governance_attempt(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    jobs: &PostgresJobStore,
    request: ClaimRequest,
    job: JobId,
    spec: aequora_store_postgres::admin_store::GovernanceWorkSpec,
    provider: LostGovernanceReply,
) -> TestResult {
    use aequora_authority::governance::ExternalGovernanceReceipt;
    use aequora_store_postgres::admin_store::{ExternalGovernanceProgress, GovernanceWorkReceipt};
    let claim = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    let lease = update(&claim);
    let confirm = admin.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(confirm.reviewed_governance_dispatch(lease)?, spec);
        assert!(
            confirm
                .confirm_reviewed_governance(lease, &GovernanceWorkReceipt::DomainErasure)
                .is_err()
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    assert_eq!(
        admin
            .run_reviewed_external_governance(lease, &provider)
            .await?,
        ExternalGovernanceProgress::AwaitingReceipt
    );
    assert_eq!(
        admin
            .run_reviewed_external_governance(lease, &provider)
            .await?,
        ExternalGovernanceProgress::Verified
    );
    assert_eq!(
        admin
            .run_reviewed_external_governance(lease, &provider)
            .await?,
        ExternalGovernanceProgress::Verified
    );
    assert_eq!(
        provider
            .executions
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        provider.lookups.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    let confirm = admin.clone();
    tokio::task::spawn_blocking(move || {
        let dispatch = confirm
            .reviewed_external_governance_attempts(lease, None, 10)?
            .remove(0);
        let original = ExternalGovernanceReceipt {
            dispatch_digest: dispatch.digest().map_err(|_| AdminError::StoreContract)?,
            evidence_digest: [9; 32],
            result: provider.result,
        };
        let wrong = GovernanceWorkReceipt::External(ExternalGovernanceReceipt {
            dispatch_digest: [0; 32],
            ..original.clone()
        });
        assert!(confirm.confirm_reviewed_governance(lease, &wrong).is_err());
        confirm.confirm_reviewed_governance(lease, &GovernanceWorkReceipt::External(original))
    })
    .await??;
    jobs.finish(lease, JobRunOutcome::Completed { result: None })
        .await?;
    Ok(())
}

type GovernanceFixture = (
    aequora_store_postgres::admin_store::GovernanceWork,
    aequora_authority::governance::ExternalGovernanceResult,
);
fn external_governance_fixture(tenant: TenantId, now: u64) -> TestResult<Vec<GovernanceFixture>> {
    use aequora_authority::governance::*;
    use aequora_store_postgres::admin_store::GovernanceWork;
    let key = KeyDestructionRequest {
        tenant_id: tenant,
        key_id: TenantKeyId::new(),
        requested_at: CryptoTimestamp(i64::try_from(now)?),
        authorization_digest: CanonicalDigest([1; 32]),
        evidence: KeyDestructionEvidence {
            required_ciphertext_references: 0,
            usable_backup_copies: 0,
            usable_recovery_wraps: 0,
            plaintext_caches: 0,
            intentional_erasure_authorized: false,
        },
    };
    let surface = StorageSurfaceId::new(1)?;
    let purge = PurgePlan {
        purge_id: PurgeId::new(),
        tenant_id: tenant,
        policy_version: RetentionPolicyVersion::new(1)?,
        correlation_id: CorrelationId::new(),
        administrative_audit_event_id: uuid::Uuid::now_v7(),
        dry_run: false,
        requested_by: ActorId::new(),
        approved_by: Some(ActorId::new()),
        approval: ApprovalState::Approved,
        required_surfaces: [surface].into(),
        actions_digest: [2; 32],
    };
    let report = PurgeVerificationReport {
        purge_id: purge.purge_id,
        completed_at_unix_ms: now,
        stores: vec![StoreVerification {
            surface,
            outcome: SurfaceOutcome::Verified,
            remaining_items: 0,
            digest: [3; 32],
        }],
        retained_exceptions: 0,
    };
    let key_receipt = KeyDestructionReceipt {
        tenant_id: tenant,
        key_id: key.key_id,
        destroyed_at: key.requested_at,
        authorization_digest: key.authorization_digest,
        decision: key.verify()?,
    };
    let rotation = SigningKeyTransition {
        tenant_id: tenant,
        previous_key: uuid::Uuid::now_v7(),
        successor_key: uuid::Uuid::now_v7(),
        expected_registry_digest: [4; 32],
        requested_at_unix_ms: now,
        revocation: None,
    };
    let revocation = SigningKeyTransition {
        previous_key: rotation.successor_key,
        successor_key: uuid::Uuid::now_v7(),
        expected_registry_digest: [5; 32],
        revocation: Some(SigningKeyRevocation {
            reason_code: 1,
            compromise_time_unix_ms: Some(now),
        }),
        ..rotation
    };
    let rotation_receipt = SigningKeyTransitionReceipt {
        transition: rotation,
        published_registry_digest: [5; 32],
        predecessor_metadata_digest: [6; 32],
        successor_public_key_digest: [7; 32],
        completed_at_unix_ms: now,
    };
    let revocation_receipt = SigningKeyTransitionReceipt {
        transition: revocation,
        published_registry_digest: [8; 32],
        ..rotation_receipt
    };
    let mut fixtures = vec![
        (
            GovernanceWork::RotateSigningKey(rotation),
            ExternalGovernanceResult::RotateSigningKey(Box::new(rotation_receipt)),
        ),
        (
            GovernanceWork::RevokeSigningKey(revocation),
            ExternalGovernanceResult::RevokeSigningKey(Box::new(revocation_receipt)),
        ),
        (
            GovernanceWork::DestroyKey(key),
            ExternalGovernanceResult::DestroyKey(key_receipt),
        ),
        (
            GovernanceWork::ExternalRetention(purge),
            ExternalGovernanceResult::Retention(report),
        ),
    ];
    fixtures.extend(encryption_governance_fixture(tenant, now));
    fixtures.push(incident_governance_fixture(tenant, now)?);
    Ok(fixtures)
}

fn encryption_governance_fixture(tenant: TenantId, now: u64) -> [GovernanceFixture; 2] {
    use aequora_authority::governance::*;
    use aequora_store_postgres::admin_store::GovernanceWork;
    let encryption = EncryptionKeyTransition {
        tenant_id: tenant,
        previous_key: TenantKeyId::new(),
        successor_key: TenantKeyId::new(),
        expected_registry_digest: [11; 32],
        requested_at_unix_ms: now,
        kind: EncryptionKeyTransitionKind::RotateDataKey,
    };
    let rewrap = EncryptionKeyTransition {
        kind: EncryptionKeyTransitionKind::Rewrap {
            inventory_digest: [12; 32],
            wrap_count: 2,
        },
        ..encryption
    };
    let encryption_receipt = EncryptionKeyTransitionReceipt {
        transition: encryption,
        published_registry_digest: [13; 32],
        predecessor_custody_digest: [14; 32],
        successor_metadata_digest: [15; 32],
        resulting_wrap_inventory_digest: None,
        verified_wrap_count: 0,
        completed_at_unix_ms: now,
    };
    let rewrap_receipt = EncryptionKeyTransitionReceipt {
        transition: rewrap,
        resulting_wrap_inventory_digest: Some([16; 32]),
        verified_wrap_count: 2,
        ..encryption_receipt
    };
    [
        (
            GovernanceWork::RotateEncryptionKey(encryption),
            ExternalGovernanceResult::RotateEncryptionKey(Box::new(encryption_receipt)),
        ),
        (
            GovernanceWork::RotateEncryptionKey(rewrap),
            ExternalGovernanceResult::RotateEncryptionKey(Box::new(rewrap_receipt)),
        ),
    ]
}

fn incident_governance_fixture(tenant: TenantId, now: u64) -> TestResult<GovernanceFixture> {
    use aequora_authority::governance::{ExternalGovernanceResult, IncidentBundleCustodyReceipt};
    use aequora_diagnostics::{
        BundlePlan, DiagnosticPolicy, DiagnosticRequest, DiagnosticSectionId, DiagnosticSelector,
        IncidentBundleId, IncidentId,
    };
    use aequora_store_postgres::admin_store::{GovernanceWork, incident_bundle_work};
    let request = DiagnosticRequest {
        incident_id: IncidentId::new(),
        tenant_id: tenant,
        selectors: vec![DiagnosticSelector::Scope(SyncScopeId::new())],
        requested_sections: [DiagnosticSectionId::Journal].into(),
        boundary: None,
        policy: DiagnosticPolicy::support_minimal(),
    };
    let plan = BundlePlan::new(request, 128, BTreeSet::new(), true)?;
    let work = incident_bundle_work(&plan, IncidentBundleId::new(), [20; 32], now, now + 10_000)?;
    let GovernanceWork::CreateIncidentBundle(request) = &work else {
        return Err("incident work".into());
    };
    let receipt = IncidentBundleCustodyReceipt {
        tenant_id: tenant,
        incident_id: request.incident_id,
        bundle_id: request.bundle_id,
        plan_digest: request.plan_digest,
        object_digest: [22; 32],
        ciphertext_digest: [21; 32],
        manifest_digest: [23; 32],
        recipient_key_digest: request.recipient_key_digest,
        sanitization_digest: [24; 32],
        signature_digest: None,
        ciphertext_bytes: 128,
        completed_at_unix_ms: now,
        expires_at_unix_ms: request.expires_at_unix_ms,
    };
    Ok((
        work,
        ExternalGovernanceResult::CreateIncidentBundle(Box::new(receipt)),
    ))
}
