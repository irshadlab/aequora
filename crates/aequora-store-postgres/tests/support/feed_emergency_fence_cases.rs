use super::*;
use crate::feed_recovery_cases::{Runtime, principal};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminService, AssuranceLevel,
    ConfigGeneration, ExecutionResult, MaintenanceId, MaintenanceMode, MaintenanceState,
    MaintenanceStateStore, PermissionId, PlanReference, SafetySnapshot,
};
use aequora_store::CommitOutcome;
use aequora_store_postgres::admin_store::PostgresAdminStore;
use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::runtime::Handle;

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let pool = backend.pool().clone();
    let runtime = Handle::current();
    let store = Arc::new(PostgresAdminStore::new(
        pool.clone(),
        authority,
        Runtime(runtime),
    ));
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("emergency-requester", now);
    actor.permissions.insert(PermissionId::MaintenanceManage);
    actor.assurance = AssuranceLevel::HardwareBacked;
    let mut reviewer = actor.clone();
    reviewer.principal_id = "emergency-reviewer".into();

    verify_configured_modes(backend, authority, store.clone(), now).await?;

    let in_flight = commit(authority, TenantId::new(), SyncScopeId::new(), 2)?;
    let mut admitted = pool.begin().await?;
    assert!(matches!(
        SqlxPostgresBackend::publish_in_transaction(&mut admitted, &in_flight, &in_flight.payload)
            .await?,
        CommitOutcome::Applied(_)
    ));
    let running = tokio::task::spawn_blocking({
        let store = store.clone();
        let actor = actor.clone();
        let reviewer = reviewer.clone();
        move || stop_writes(&store, actor, &reviewer, now)
    });
    // The emergency transaction cannot commit while an admitted Tx B holds its shared lock.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                 WHERE wait_event_type='Lock' AND query LIKE 'UPDATE aequora_authority_write_fence%')",
            ).fetch_one(&pool).await?;
            if waiting {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await??;
    assert!(!running.is_finished());
    admitted.commit().await?;
    let operation = running.await??;
    let durable = backend
        .runtime_maintenance_state()
        .await?
        .ok_or("missing maintenance state")?;
    assert!(durable.emergency_writes_stopped);
    assert_eq!(durable.state.mode, MaintenanceMode::ReadOnly);

    assert!(matches!(
        backend.commit_operation(in_flight.clone()).await?,
        CommitOutcome::Duplicate(_)
    ));
    let blocked = commit(authority, in_flight.tenant_id, in_flight.scope_id, 2)?;
    assert_blocked(backend, &blocked).await?;
    let restore = tokio::task::spawn_blocking(move || {
        let service = AdminService::new(store.clone(), store.clone(), store.clone());
        let change = prepare(
            &service,
            new_action(
                actor,
                AdminCommand::SetMaintenanceMode {
                    target: store.maintenance_target()?,
                    mode: MaintenanceMode::Normal,
                },
            ),
            now,
        )?;
        assert_eq!(
            service.submit(change, now)?.status,
            AdminOperationStatus::Completed
        );
        let recovered = store.recover_postgres_completion(operation, &reviewer, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        Ok::<_, AdminError>(())
    });
    restore.await??;
    let restored = backend
        .runtime_maintenance_state()
        .await?
        .ok_or("missing maintenance state")?;
    assert!(!restored.emergency_writes_stopped);
    assert_eq!(restored.state.mode, MaintenanceMode::Normal);
    assert!(restored.state.generation.get() > durable.state.generation.get());
    assert!(matches!(
        backend.commit_operation(blocked).await?,
        CommitOutcome::Applied(_)
    ));
    Ok(())
}

pub(super) async fn verify_device_revocation(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store_postgres::{PostgresDeviceRecord, PostgresDeviceStatus};

    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let admitted = commit(authority, tenant, scope, 2)?;
    let mut device = PostgresDeviceRecord {
        tenant_id: tenant,
        device_id: admitted.device_id,
        actor_id: admitted.actor_id,
        public_key: vec![1, 2, 3],
        binding_generation: 1,
        status: PostgresDeviceStatus::Active,
        last_seen_unix_ms: 0,
        last_ack_sequence: Sequence(0),
    };
    backend.upsert_device(&device).await?;
    assert!(
        backend
            .device_binding_is_active(tenant, device.device_id, device.actor_id, 1)
            .await?
    );
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("device-operator", now);
    actor.permissions.insert(PermissionId::DeviceManage);
    actor.tenant_scope = Some(tenant);
    let store = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let planner = store.clone();
    let requester = actor.clone();
    let device_id = admitted.device_id;
    let action = tokio::task::spawn_blocking(move || {
        let service = AdminService::new(planner.clone(), planner.clone(), planner.clone());
        prepare(
            &service,
            new_action(
                requester,
                AdminCommand::RevokeDevice {
                    target: planner.device_revocation_target(tenant, device_id)?,
                },
            ),
            now,
        )
    })
    .await??;
    let mut tx = backend.pool().begin().await?;
    assert!(matches!(
        SqlxPostgresBackend::publish_in_transaction(&mut tx, &admitted, &admitted.payload).await?,
        CommitOutcome::Applied(_)
    ));
    let executor = store.clone();
    let running =
        tokio::task::spawn_blocking(move || submit_with_interruption(executor, action, now));
    wait_for_device_lock(backend).await?;
    assert!(!running.is_finished());
    tx.commit().await?;
    let operation = running.await??;
    assert!(matches!(
        backend.commit_operation(admitted.clone()).await?,
        CommitOutcome::Duplicate(_)
    ));
    let mut pending = commit(authority, tenant, scope, 2)?;
    pending.device_id = device.device_id;
    pending.actor_id = device.actor_id;
    assert!(backend.commit_operation(pending.clone()).await.is_err());
    assert_eq!(
        backend
            .operation_result(tenant, pending.operation_id)
            .await?,
        None
    );
    verify_device_rebind(backend, &mut device).await?;
    assert!(matches!(
        backend.commit_operation(pending).await?,
        CommitOutcome::Applied(_)
    ));
    tokio::task::spawn_blocking(move || {
        let recovered = store.recover_postgres_completion(operation, &actor, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn verify_tenant_access(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store_postgres::admin_store::TenantAccessMode;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let admitted = commit(authority, tenant, scope, 2)?;
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("tenant-operator", now);
    actor.permissions.insert(PermissionId::TenantManage);
    actor.tenant_scope = Some(tenant);
    let store = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let planner = store.clone();
    let requester = actor.clone();
    let action = tokio::task::spawn_blocking(move || {
        Ok::<_, AdminError>(new_action(
            requester,
            AdminCommand::SetTenantReadOnly {
                target: planner.tenant_access_target(tenant)?,
                read_only: true,
            },
        ))
    })
    .await??;
    let mut tx = backend.pool().begin().await?;
    assert!(matches!(
        SqlxPostgresBackend::publish_in_transaction(&mut tx, &admitted, &admitted.payload).await?,
        CommitOutcome::Applied(_)
    ));
    let executor = store.clone();
    let running =
        tokio::task::spawn_blocking(move || submit_with_interruption(executor, action, now));
    wait_for_tenant_lock(backend).await?;
    assert!(!running.is_finished());
    tx.commit().await?;
    let operation = running.await??;
    assert_eq!(
        backend.tenant_access_mode(tenant).await?,
        TenantAccessMode::ReadOnly
    );
    assert!(matches!(
        backend.commit_operation(admitted.clone()).await?,
        CommitOutcome::Duplicate(_)
    ));
    let pending = commit(authority, tenant, scope, 2)?;
    assert!(backend.commit_operation(pending.clone()).await.is_err());
    assert_eq!(
        backend
            .operation_result(tenant, pending.operation_id)
            .await?,
        None
    );
    assert!(matches!(
        backend
            .commit_operation(commit(authority, TenantId::new(), scope, 2)?)
            .await?,
        CommitOutcome::Applied(_)
    ));
    verify_legacy_tenant_write(backend, tenant, scope, pending.operation_id).await?;
    release_tenant(store.clone(), actor.clone(), tenant, operation, now).await?;
    assert!(matches!(
        backend.commit_operation(pending).await?,
        CommitOutcome::Applied(_)
    ));
    verify_suspension(store, actor, tenant, now).await?;
    assert_eq!(
        backend.tenant_access_mode(tenant).await?,
        TenantAccessMode::Suspended
    );
    assert!(
        backend
            .commit_operation(commit(authority, tenant, scope, 2)?)
            .await
            .is_err()
    );
    Ok(())
}

pub(super) async fn verify_snapshot_admin(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let descriptor = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let snapshot = descriptor.snapshot_id;
    let store = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("snapshot-verifier", now);
    actor.permissions.insert(PermissionId::SnapshotVerify);
    actor.tenant_scope = Some(tenant);
    let executor = store.clone();
    let requester = actor.clone();
    let operation = tokio::task::spawn_blocking(move || {
        let target = executor.snapshot_verification_target(tenant, snapshot)?;
        submit_with_interruption(
            executor,
            new_action(requester, AdminCommand::VerifySnapshot { target }),
            now,
        )
    })
    .await??;
    sqlx::query(
        "UPDATE aequora_snapshot_entities SET payload=$3 WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.as_uuid())
    .bind(vec![9_u8])
    .execute(backend.pool())
    .await?;
    let recover = store.clone();
    tokio::task::spawn_blocking(move || {
        let completed = recover.recover_postgres_completion(operation, &actor, now)?;
        assert_eq!(completed.status, AdminOperationStatus::Completed);
        let service = AdminService::new(recover.clone(), recover.clone(), recover.clone());
        let target = recover.snapshot_verification_target(tenant, snapshot)?;
        let action = new_action(actor, AdminCommand::VerifySnapshot { target });
        assert_eq!(
            service.submit(action, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn verify_snapshot_expiry(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let first = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        1
    );
    let store = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(Handle::current()),
    ));
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("snapshot-expiry", now);
    actor.permissions.insert(PermissionId::SnapshotExpire);
    actor.assurance = AssuranceLevel::HardwareBacked;
    let mut reviewer = actor.clone();
    reviewer.principal_id = "expiry-reviewer".into();
    reject_last_snapshot(
        store.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        first.snapshot_id,
        now,
    )
    .await?;
    let replacement = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let admin = store.clone();
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(
            admin.clone(),
            Arc::new(InterruptAfterFence(admin.clone())),
            admin.clone(),
        );
        let action = prepare(
            &service,
            new_action(
                actor,
                AdminCommand::ExpireSnapshot {
                    target: admin.snapshot_expiry_target(tenant, first.snapshot_id)?,
                },
            ),
            now,
        )?;
        let id = action.admin_operation_id;
        assert_eq!(
            service.submit(action, now)?.status,
            AdminOperationStatus::AwaitingApproval
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            service.approve(id, &reviewer, now)
        }));
        match result {
            Err(error) if error.is::<FenceCommitted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after expiry");
            }
        }
        assert_eq!(
            admin
                .recover_postgres_completion(id, &reviewer, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(id)
    })
    .await??;
    assert!(
        backend
            .read_snapshot(tenant, first.snapshot_id, 0, 10, 1024)
            .await
            .is_err()
    );
    assert!(
        backend
            .read_snapshot(tenant, replacement.snapshot_id, 0, 10, 1024)
            .await
            .is_ok()
    );
    Ok(())
}

async fn reject_last_snapshot(
    store: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    reviewer: AdminPrincipal,
    tenant: TenantId,
    snapshot: aequora_types::SnapshotId,
    now: u64,
) -> TestResult {
    let admin = store.clone();
    let requester = actor.clone();
    let approver = reviewer.clone();
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let action = prepare(
            &service,
            new_action(
                requester,
                AdminCommand::ExpireSnapshot {
                    target: admin.snapshot_expiry_target(tenant, snapshot)?,
                },
            ),
            now,
        )?;
        let pending = service.submit(action, now)?;
        assert_eq!(pending.status, AdminOperationStatus::AwaitingApproval);
        assert_eq!(
            service.approve(pending.action.admin_operation_id, &approver, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn verify_legacy_tenant_write(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    scope: SyncScopeId,
    operation: OperationId,
) -> TestResult {
    let legacy = sqlx::query("INSERT INTO aequora_applied_operations(tenant_id,operation_id,entity_version,scope_id,server_sequence) VALUES ($1,$2,1,$3,1)")
        .bind(tenant.as_uuid()).bind(operation.as_uuid()).bind(scope.as_uuid())
        .execute(backend.pool()).await;
    let Err(sqlx::Error::Database(error)) = legacy else {
        return Err("legacy ledger writer bypassed tenant admission".into());
    };
    assert_eq!(error.message(), "tenant admission policy blocks new work");
    Ok(())
}

async fn release_tenant(
    store: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    tenant: TenantId,
    operation: AdminOperationId,
    now: u64,
) -> TestResult {
    let release = store.clone();
    let operator = actor.clone();
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(release.clone(), release.clone(), release.clone());
        let command = new_action(
            operator.clone(),
            AdminCommand::SetTenantReadOnly {
                target: release.tenant_access_target(tenant)?,
                read_only: false,
            },
        );
        assert_eq!(
            service.submit(command, now)?.status,
            AdminOperationStatus::Completed
        );
        assert_eq!(
            release
                .recover_postgres_completion(operation, &operator, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn wait_for_tenant_lock(backend: &SqlxPostgresBackend) -> TestResult {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE wait_event_type='Lock' AND query LIKE 'UPDATE aequora_authority_write_fence%tenant_policy_revision%')")
                .fetch_one(backend.pool()).await?;
            if waiting { return Ok::<_, sqlx::Error>(()); }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await??;
    Ok(())
}

async fn verify_suspension(
    store: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    tenant: TenantId,
    now: u64,
) -> TestResult {
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(store.clone(), store.clone(), store.clone());
        let suspend = prepare(
            &service,
            new_action(
                actor.clone(),
                AdminCommand::SuspendTenant {
                    target: store.tenant_access_target(tenant)?,
                },
            ),
            now,
        )?;
        assert_eq!(
            service.submit(suspend, now)?.status,
            AdminOperationStatus::Completed
        );
        let release = new_action(
            actor,
            AdminCommand::SetTenantReadOnly {
                target: store.tenant_access_target(tenant)?,
                read_only: false,
            },
        );
        assert_eq!(
            service.submit(release, now),
            Err(AdminError::PostconditionNotVerified)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn verify_device_rebind(
    backend: &SqlxPostgresBackend,
    device: &mut aequora_store_postgres::PostgresDeviceRecord,
) -> TestResult {
    let tenant = device.tenant_id;
    assert!(
        !backend
            .device_binding_is_active(tenant, device.device_id, device.actor_id, 1)
            .await?
    );
    device.binding_generation = 2;
    assert!(backend.upsert_device(device).await.is_err());
    device.binding_generation = 3;
    backend.upsert_device(device).await?;
    assert!(
        backend
            .device_binding_is_active(tenant, device.device_id, device.actor_id, 3)
            .await?
    );
    assert!(
        !backend
            .device_binding_is_active(tenant, device.device_id, device.actor_id, 1)
            .await?
    );
    assert!(
        backend
            .registered_sync_identity_is_allowed(tenant, device.device_id, device.actor_id, 3)
            .await?
    );
    assert!(
        !backend
            .registered_sync_identity_is_allowed(tenant, device.device_id, device.actor_id, 1)
            .await?
    );
    Ok(())
}

fn submit_with_interruption(
    executor: Arc<PostgresAdminStore<Runtime>>,
    action: AdminAction,
    now: u64,
) -> Result<AdminOperationId, AdminError> {
    let service = AdminService::new(
        executor.clone(),
        Arc::new(InterruptAfterFence(executor.clone())),
        executor,
    );
    let id = action.admin_operation_id;
    let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| service.submit(action, now)));
    match result {
        Err(error) if error.is::<FenceCommitted>() => Ok::<_, AdminError>(id),
        Err(error) => std::panic::resume_unwind(error),
        Ok(result) => {
            result?;
            panic!("expected interruption after admin commit");
        }
    }
}

async fn wait_for_device_lock(backend: &SqlxPostgresBackend) -> TestResult {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let waiting: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE wait_event_type='Lock' AND query LIKE 'SELECT actor_id,public_key,binding_generation,status FROM aequora_devices%')")
                .fetch_one(backend.pool()).await?;
            if waiting { return Ok::<_, sqlx::Error>(()); }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await??;
    Ok(())
}

async fn verify_configured_modes(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: Arc<PostgresAdminStore<Runtime>>,
    now: u64,
) -> TestResult {
    let (send, receive) = tokio::sync::oneshot::channel();
    let (resume, wait) = tokio::sync::oneshot::channel();
    let worker = tokio::task::spawn_blocking(move || {
        let mut state = store.initialize_maintenance(MaintenanceState {
            maintenance_id: MaintenanceId::new(),
            mode: MaintenanceMode::ReadOnly,
            generation: ConfigGeneration::INITIAL,
            reason: AdminReasonCode::PlannedMaintenance,
            effective_at_unix_ms: now,
        })?;
        if send.send(()).is_err() || wait.blocking_recv().is_err() {
            return Ok::<_, AdminError>(());
        }
        state.mode = MaintenanceMode::Normal;
        store.compare_and_swap(state.generation, state)?;
        Ok(())
    });
    receive.await?;
    let pending = commit(authority, TenantId::new(), SyncScopeId::new(), 2)?;
    let blocked = backend.commit_operation(pending.clone()).await;
    resume
        .send(())
        .map_err(|()| "maintenance worker ended before release")?;
    worker.await??;
    let Err(error) = blocked else {
        return Err("configured read-only mode must block canonical writes".into());
    };
    assert!(error.message.contains("maintenance policy"));
    assert!(matches!(
        backend.commit_operation(pending).await?,
        CommitOutcome::Applied(_)
    ));
    Ok(())
}

async fn assert_blocked(backend: &SqlxPostgresBackend, blocked: &CommitOperation) -> TestResult {
    let Err(error) = backend.commit_operation(blocked.clone()).await else {
        return Err("emergency stop must block fresh writes".into());
    };
    assert_eq!(error.kind, aequora_store::StoreErrorKind::Transient);
    assert!(error.message.contains("emergency maintenance"));
    let mut caller = backend.pool().begin().await?;
    let Err(failure) =
        SqlxPostgresBackend::publish_in_transaction(&mut caller, blocked, &blocked.payload).await
    else {
        return Err("caller-owned Tx B must honor the same fence".into());
    };
    assert_eq!(failure.kind, error.kind);
    caller.rollback().await?;
    assert_eq!(
        backend
            .operation_result(blocked.tenant_id, blocked.operation_id)
            .await?,
        None
    );
    Ok(())
}

fn stop_writes(
    store: &Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    reviewer: &AdminPrincipal,
    now: u64,
) -> Result<AdminOperationId, AdminError> {
    let service = AdminService::new(
        store.clone(),
        Arc::new(InterruptAfterFence(store.clone())),
        store.clone(),
    );
    let request = prepare(
        &service,
        new_action(
            actor,
            AdminCommand::EmergencyStopWrites {
                target: store.maintenance_target()?,
            },
        ),
        now,
    )?;
    let id = request.admin_operation_id;
    assert_eq!(
        service.submit(request, now)?.status,
        AdminOperationStatus::AwaitingApproval
    );
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        service.approve(id, reviewer, now)
    }));
    match result {
        Err(error) if error.is::<FenceCommitted>() => {}
        Err(error) => std::panic::resume_unwind(error),
        Ok(result) => {
            result?;
            panic!("expected interruption after committing emergency fence");
        }
    }
    Ok(id)
}

fn new_action(actor: AdminPrincipal, command: AdminCommand) -> AdminAction {
    AdminAction {
        admin_operation_id: AdminOperationId::new(),
        actor,
        command,
        reason: AdminReasonCode::IncidentResponse,
        reason_note: Some("emergency fence test".into()),
        plan: None,
    }
}

fn prepare<E: AdminCommandExecutor>(
    service: &AdminService<PostgresAdminStore<Runtime>, E, PostgresAdminStore<Runtime>>,
    mut action: AdminAction,
    now: u64,
) -> Result<AdminAction, AdminError> {
    let plan = service.plan(&action.actor, &action.command, now)?;
    action.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    Ok(action)
}

struct FenceCommitted;
struct InterruptAfterFence(Arc<PostgresAdminStore<Runtime>>);

impl AdminCommandExecutor for InterruptAfterFence {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        self.0.safety_snapshot(command)
    }
    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.execute(action)?;
        std::panic::panic_any(FenceCommitted)
    }
}
