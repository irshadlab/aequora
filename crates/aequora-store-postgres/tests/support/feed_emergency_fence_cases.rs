use super::*;
use crate::feed_recovery_cases::{Runtime, principal};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminService, AssuranceLevel,
    ConfigGeneration, ExecutionResult, MaintenanceId, MaintenanceMode, MaintenanceState,
    MaintenanceStateStore, PermissionId, PlanReference, SafetySnapshot,
};
use aequora_authority::governance::{HoldSelector, LegalHoldId};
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

pub(super) async fn verify_scope_generation(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store_postgres::admin_store::DeviceRebootstrapRequest;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let admitted = commit(authority, tenant, scope, 2)?;
    let request = DeviceRebootstrapRequest {
        tenant,
        scope,
        actor: admitted.actor_id,
        device: admitted.device_id,
        binding_generation: 1,
    };
    let second_device = DeviceId::new();
    register_scope_devices(backend, request, second_device).await?;
    backend.commit_operation(admitted.clone()).await?;
    let old = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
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
    let mut actor = principal("scope-generation-admin", now);
    actor.permissions.insert(PermissionId::ScopeManage);
    actor.assurance = AssuranceLevel::HardwareBacked;
    actor.tenant_scope = Some(tenant);
    let generation = submit_scope_bump(admin.clone(), actor.clone(), tenant, scope, now).await?;
    let store = aequora_store_postgres::PostgresStore::new(backend.clone());
    assert_scope_pending(&store, tenant, request.device, scope, true).await?;
    assert_scope_pending(&store, tenant, DeviceId::new(), scope, true).await?;
    let mut blocked = commit(authority, tenant, scope, 2)?;
    blocked.device_id = request.device;
    blocked.actor_id = request.actor;
    assert!(backend.commit_operation(blocked.clone()).await.is_err());
    assert!(matches!(
        backend.commit_operation(admitted).await?,
        CommitOutcome::Duplicate(_)
    ));
    let fresh = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    confirm_scope_snapshot(admin.clone(), request, generation, old, fresh).await?;
    assert_scope_pending(&store, tenant, request.device, scope, false).await?;
    assert_scope_pending(&store, tenant, second_device, scope, true).await?;
    assert_eq!(
        aequora_store::ChangeJournal::scope_recovery_floor(&store, tenant, request.device, scope)
            .await?,
        Some(fresh.cursor)
    );
    verify_scope_receipt_corruption(backend, &store, request).await?;
    assert!(backend.commit_operation(blocked).await.is_ok());
    submit_scope_bump(admin, actor, tenant, scope, now).await?;
    assert_scope_pending(&store, tenant, request.device, scope, true).await?;
    assert_scope_pending(&store, tenant, request.device, SyncScopeId::new(), false).await?;
    Ok(())
}

async fn verify_scope_receipt_corruption(
    backend: &SqlxPostgresBackend,
    store: &aequora_store_postgres::PostgresStore<SqlxPostgresBackend>,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
) -> TestResult {
    let digest:Vec<u8>=sqlx::query_scalar("SELECT receipt_digest FROM aequora_scope_generation_installations WHERE tenant_id=$1 AND scope_id=$2 AND device_id=$3")
        .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).bind(request.device.as_uuid()).fetch_one(backend.pool()).await?;
    sqlx::query("UPDATE aequora_scope_generation_installations SET receipt_digest=$4 WHERE tenant_id=$1 AND scope_id=$2 AND device_id=$3")
        .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).bind(request.device.as_uuid()).bind(vec![0u8;32]).execute(backend.pool()).await?;
    assert!(
        aequora_store::ChangeJournal::device_rebootstrap_pending(
            store,
            request.tenant,
            request.device,
            request.scope
        )
        .await
        .is_err()
    );
    sqlx::query("UPDATE aequora_scope_generation_installations SET receipt_digest=$4 WHERE tenant_id=$1 AND scope_id=$2 AND device_id=$3")
        .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).bind(request.device.as_uuid()).bind(digest).execute(backend.pool()).await?;
    Ok(())
}

async fn register_scope_devices(
    backend: &SqlxPostgresBackend,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
    second_device: DeviceId,
) -> TestResult {
    use aequora_store_postgres::{PostgresDeviceRecord, PostgresDeviceStatus};
    let tenant = request.tenant;
    for (actor, device) in [
        (request.actor, request.device),
        (ActorId::new(), second_device),
    ] {
        backend
            .upsert_device(&PostgresDeviceRecord {
                tenant_id: tenant,
                device_id: device,
                actor_id: actor,
                public_key: vec![1, 2, 3],
                binding_generation: 1,
                status: PostgresDeviceStatus::Active,
                last_seen_unix_ms: 0,
                last_ack_sequence: Sequence(0),
            })
            .await?;
    }
    Ok(())
}

async fn assert_scope_pending(
    store: &aequora_store_postgres::PostgresStore<SqlxPostgresBackend>,
    tenant: TenantId,
    device: DeviceId,
    scope: SyncScopeId,
    expected: bool,
) -> TestResult {
    assert_eq!(
        aequora_store::ChangeJournal::device_rebootstrap_pending(store, tenant, device, scope)
            .await?,
        expected
    );
    Ok(())
}

async fn submit_scope_bump(
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    tenant: TenantId,
    scope: SyncScopeId,
    now: u64,
) -> TestResult<AdminOperationId> {
    Ok(tokio::task::spawn_blocking(move || {
        let mut reviewer = actor.clone();
        reviewer.principal_id = "scope-generation-reviewer".into();
        let service = AdminService::new(
            admin.clone(),
            Arc::new(InterruptAfterFence(admin.clone())),
            admin.clone(),
        );
        let action = prepare(
            &service,
            new_action(
                actor,
                AdminCommand::BumpScopeGeneration {
                    target: admin.scope_generation_target(tenant, scope)?,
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
                panic!("expected interruption after scope bump");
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
    .await??)
}

async fn confirm_scope_snapshot(
    admin: Arc<PostgresAdminStore<Runtime>>,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
    operation: AdminOperationId,
    old: aequora_store::SnapshotDescriptor,
    fresh: aequora_store::SnapshotDescriptor,
) -> TestResult {
    use aequora_authority::executor::AuthContext;
    tokio::task::spawn_blocking(move || {
        let auth = AuthContext {
            actor_id: request.actor,
            tenant_id: request.tenant,
            device_id: request.device,
        };
        let requirement = admin
            .scope_generation_requirement(request)?
            .ok_or(AdminError::StoreContract)?;
        assert_eq!(requirement.generation.get(), 2);
        assert_eq!(requirement.operation, operation);
        let old = aequora_protocol::SnapshotInstallationReceipt {
            snapshot_id: old.snapshot_id,
            cursor: old.cursor,
        };
        assert!(
            admin
                .confirm_scope_generation(operation, request, &auth, &old)
                .is_err()
        );
        let fresh = aequora_protocol::SnapshotInstallationReceipt {
            snapshot_id: fresh.snapshot_id,
            cursor: fresh.cursor,
        };
        assert!(
            admin
                .confirm_scope_generation(
                    operation,
                    request,
                    &AuthContext {
                        device_id: DeviceId::new(),
                        ..auth
                    },
                    &fresh
                )
                .is_err()
        );
        confirm_through_transport_sink(&admin, request, auth, fresh)?;
        admin.confirm_scope_generation(operation, request, &auth, &fresh)?;
        assert!(admin.scope_generation_requirement(request)?.is_none());
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

pub(super) async fn verify_device_rebootstrap(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store_postgres::{
        PostgresDeviceRecord, PostgresDeviceStatus, admin_store::DeviceRebootstrapRequest,
    };
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let admitted = commit(authority, tenant, scope, 2)?;
    let request = DeviceRebootstrapRequest {
        tenant,
        scope,
        actor: admitted.actor_id,
        device: admitted.device_id,
        binding_generation: 1,
    };
    backend
        .upsert_device(&PostgresDeviceRecord {
            tenant_id: tenant,
            device_id: request.device,
            actor_id: request.actor,
            public_key: vec![1, 2, 3],
            binding_generation: 1,
            status: PostgresDeviceStatus::Active,
            last_seen_unix_ms: 0,
            last_ack_sequence: Sequence(0),
        })
        .await?;
    backend.commit_operation(admitted.clone()).await?;
    let old = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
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
    let mut actor = principal("rebootstrap-admin", now);
    actor.permissions.insert(PermissionId::DeviceManage);
    actor.tenant_scope = Some(tenant);
    let operation = submit_rebootstrap(admin.clone(), actor, request, now).await?;
    let store = aequora_store_postgres::PostgresStore::new(backend.clone());
    assert!(
        aequora_store::ChangeJournal::device_rebootstrap_pending(
            &store,
            tenant,
            request.device,
            scope
        )
        .await?
    );
    let mut blocked = commit(authority, tenant, scope, 2)?;
    blocked.device_id = request.device;
    blocked.actor_id = request.actor;
    assert!(backend.commit_operation(blocked.clone()).await.is_err());
    assert!(matches!(
        backend.commit_operation(admitted).await?,
        CommitOutcome::Duplicate(_)
    ));
    let fresh = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    confirm_rebootstrap(admin, operation, request, old, fresh).await?;
    assert!(backend.commit_operation(blocked).await.is_ok());
    Ok(())
}

async fn submit_rebootstrap(
    copy: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
    now: u64,
) -> TestResult<AdminOperationId> {
    Ok(tokio::task::spawn_blocking(move || {
        let service = AdminService::new(
            copy.clone(),
            Arc::new(InterruptAfterFence(copy.clone())),
            copy.clone(),
        );
        let action = prepare(
            &service,
            new_action(
                actor.clone(),
                AdminCommand::ForceRebootstrap {
                    target: copy.device_rebootstrap_target(request)?,
                },
            ),
            now,
        )?;
        let id = action.admin_operation_id;
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| service.submit(action, now)));
        match result {
            Err(error) if error.is::<FenceCommitted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after recovery fence");
            }
        }
        assert_eq!(
            copy.recover_postgres_completion(id, &actor, now)?.status,
            AdminOperationStatus::Completed
        );
        assert_eq!(
            copy.device_rebootstrap_requirement(request)?
                .ok_or(AdminError::StoreContract)?
                .operation,
            id
        );
        Ok::<_, AdminError>(id)
    })
    .await??)
}
async fn confirm_rebootstrap(
    admin: Arc<PostgresAdminStore<Runtime>>,
    operation: AdminOperationId,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
    old: aequora_store::SnapshotDescriptor,
    fresh: aequora_store::SnapshotDescriptor,
) -> TestResult {
    use aequora_authority::executor::AuthContext;
    let auth = AuthContext {
        actor_id: request.actor,
        tenant_id: request.tenant,
        device_id: request.device,
    };
    tokio::task::spawn_blocking(move || {
        let old = aequora_protocol::SnapshotInstallationReceipt {
            snapshot_id: old.snapshot_id,
            cursor: old.cursor,
        };
        assert!(
            admin
                .confirm_device_rebootstrap(operation, request, &auth, &old)
                .is_err()
        );
        let receipt = aequora_protocol::SnapshotInstallationReceipt {
            snapshot_id: fresh.snapshot_id,
            cursor: fresh.cursor,
        };
        assert!(
            admin
                .confirm_device_rebootstrap(
                    operation,
                    request,
                    &AuthContext {
                        device_id: DeviceId::new(),
                        ..auth
                    },
                    &receipt
                )
                .is_err()
        );
        confirm_through_transport_sink(&admin, request, auth, receipt)?;
        admin.confirm_device_rebootstrap(operation, request, &auth, &receipt)?;
        assert!(admin.device_rebootstrap_requirement(request)?.is_none());
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

fn confirm_through_transport_sink(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    request: aequora_store_postgres::admin_store::DeviceRebootstrapRequest,
    auth: aequora_authority::executor::AuthContext,
    receipt: aequora_protocol::SnapshotInstallationReceipt,
) -> Result<(), AdminError> {
    use aequora_authority::executor::{BoundSyncIdentity, SnapshotInstallationSink};
    let sink = aequora_store_postgres::admin_store::PostgresInstallationSink::new(admin.clone());
    let session = aequora_protocol::SessionMetadata {
        session_id: aequora_types::SessionId::new(),
        actor_id: auth.actor_id,
        tenant_id: auth.tenant_id,
        device_id: auth.device_id,
        scope_id: request.scope,
        partitions: Vec::new(),
    };
    let identity = BoundSyncIdentity {
        auth,
        binding_generation: request.binding_generation,
    };
    assert!(
        sink.report_installation(
            BoundSyncIdentity {
                binding_generation: 0,
                ..identity
            },
            &session,
            receipt
        )
        .is_err()
    );
    sink.report_installation(identity, &session, receipt)?;
    sink.report_installation(identity, &session, receipt)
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

fn hold_admin_fixture(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult<(
    Arc<PostgresAdminStore<Runtime>>,
    AdminPrincipal,
    AdminPrincipal,
    u64,
)> {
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
    let mut actor = principal("legal-hold", now);
    actor
        .permissions
        .extend([PermissionId::LegalHoldManage, PermissionId::SnapshotExpire]);
    actor.assurance = AssuranceLevel::HardwareBacked;
    let mut reviewer = actor.clone();
    reviewer.principal_id = "legal-hold-reviewer".into();
    Ok((store, actor, reviewer, now))
}

pub(super) async fn verify_tenant_legal_hold(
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
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let (store, actor, reviewer, now) = hold_admin_fixture(backend, authority)?;
    let one = LegalHoldId::new();
    let two = LegalHoldId::new();
    let first_op = create_hold(
        store.clone(),
        actor.clone(),
        tenant,
        one,
        HoldSelector::Tenant,
        now,
    )
    .await?;
    create_hold(
        store.clone(),
        actor.clone(),
        tenant,
        two,
        HoldSelector::Tenant,
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        0
    );
    reject_held_snapshot(
        store.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        first.snapshot_id,
        now,
    )
    .await?;
    verify_unheld_tenant(backend, authority).await?;
    release_hold(
        store.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        one,
        HoldSelector::Tenant,
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        0
    );
    release_hold(
        store.clone(),
        actor.clone(),
        reviewer,
        tenant,
        two,
        HoldSelector::Tenant,
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        1
    );
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            store
                .recover_postgres_completion(first_op, &actor, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn verify_unheld_tenant(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    // A different tenant is unaffected by the holds.
    let other_tenant = TenantId::new();
    let other_scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, other_tenant, other_scope, 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(
            other_tenant,
            other_scope,
            &[],
            authority.authority_id,
            authority.epoch,
        )
        .await?;
    assert_eq!(
        backend
            .compact_journal(other_tenant, other_scope, Sequence(1))
            .await?,
        1
    );
    Ok(())
}

pub(super) async fn verify_selector_holds(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let other_scope = SyncScopeId::new();
    let first = commit(authority, tenant, scope, 2)?;
    let selected_commit = commit(authority, tenant, scope, 2)?;
    let entity = selected_commit.entity;
    backend.commit_operation(first).await?;
    backend.commit_operation(selected_commit).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, other_scope, 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(
            tenant,
            other_scope,
            &[],
            authority.authority_id,
            authority.epoch,
        )
        .await?;
    let (admin, actor, reviewer, now) = hold_admin_fixture(backend, authority)?;
    let hold = LegalHoldId::new();
    let selector = HoldSelector::Entity(entity);
    create_hold(
        admin.clone(),
        actor.clone(),
        tenant,
        hold,
        selector.clone(),
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        1
    );
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        0
    );
    assert_eq!(
        backend
            .compact_journal(tenant, other_scope, Sequence(1))
            .await?,
        1
    );
    reject_held_snapshot(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        snapshot.snapshot_id,
        now,
    )
    .await?;
    let copy = admin.clone();
    tokio::task::spawn_blocking(move || {
        assert!(copy.legal_hold_target(tenant, hold, true).is_err());
        Ok::<_, AdminError>(())
    })
    .await??;
    release_hold(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        hold,
        selector,
        now,
    )
    .await?;
    verify_time_range_hold(backend, admin, actor, reviewer, tenant, scope, now).await?;
    verify_unclassified_holds(backend, authority).await?;
    verify_historical_subject_coverage(backend, authority).await?;
    Ok(())
}

struct RoutedClassificationFixture {
    entity_type: aequora_types::EntityType,
    operation: Option<OperationId>,
    subjects: Vec<aequora_authority::governance::DataSubjectRef>,
}

impl aequora_store_postgres::historical_classification::HistoricalEntityClassifier
    for RoutedClassificationFixture
{
    fn journal(
        &self,
        event: aequora_store_postgres::historical_classification::HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, aequora_store::StoreError> {
        assert_eq!(event.entity.entity_type, self.entity_type);
        assert_eq!(Some(event.operation_id), self.operation);
        if payload.is_empty() {
            return Err(aequora_store::StoreError::permanent(
                "empty classification payload",
            ));
        }
        Ok(self.subjects.clone())
    }
    fn snapshot(
        &self,
        _: aequora_store_postgres::historical_classification::SnapshotClassificationBoundary,
        _: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, aequora_store::StoreError> {
        assert_eq!(entity.entity.entity_type, self.entity_type);
        Ok(self.subjects.clone())
    }
}

async fn verify_snapshot_classifier(
    backend: &SqlxPostgresBackend,
    boundary: aequora_store_postgres::historical_classification::SnapshotClassificationBoundary,
    scope: SyncScopeId,
    entity_type: aequora_types::EntityType,
    subject: &aequora_authority::governance::DataSubjectRef,
) -> TestResult {
    use aequora_store_postgres::historical_classification::{
        HistoricalClassificationRoute, HistoricalClassificationRouter,
        SnapshotClassificationBoundary,
    };
    let mut router = HistoricalClassificationRouter::default();
    assert!(
        backend
            .classify_retained_snapshot(boundary, 10, 1024 * 1024, &router)
            .await
            .is_err()
    );
    let route = HistoricalClassificationRoute {
        tenant: boundary.tenant,
        scope,
        entity_type,
    };
    let classifier = std::sync::Arc::new(RoutedClassificationFixture {
        entity_type,
        operation: None,
        subjects: vec![subject.clone()],
    });
    router.register(route, classifier.clone())?;
    assert!(router.register(route, classifier).is_err());
    assert!(
        backend
            .classify_retained_snapshot(boundary, 0, 1024, &router)
            .await
            .is_err()
    );
    assert!(
        backend
            .classify_retained_snapshot(
                SnapshotClassificationBoundary {
                    publication_root: [0; 32],
                    ..boundary
                },
                10,
                1024,
                &router
            )
            .await
            .is_err()
    );
    backend
        .classify_retained_snapshot(boundary, 10, 1024 * 1024, &router)
        .await?;
    backend
        .classify_retained_snapshot(boundary, 10, 1024 * 1024, &router)
        .await?;
    Ok(())
}

async fn verify_historical_subject_coverage(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_authority::governance::DataSubjectRef;
    use aequora_store_postgres::historical_classification::SnapshotClassificationBoundary;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let subject = DataSubjectRef::Principal(ActorId::new());
    let first = commit(authority, tenant, scope, 2)?;
    let second = commit(authority, tenant, scope, 2)?;
    backend.commit_operation(first.clone()).await?;
    backend.commit_operation(second.clone()).await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let (admin, actor, reviewer, now) = hold_admin_fixture(backend, authority)?;
    let hold = LegalHoldId::new();
    create_hold(
        admin.clone(),
        actor.clone(),
        tenant,
        hold,
        HoldSelector::Subject(subject.clone()),
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        0
    );
    verify_journal_subject_classification(backend, &first, &second, &subject).await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        1
    );
    let root: Vec<u8> = sqlx::query_scalar(
        "SELECT root FROM aequora_snapshot_publication_roots WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.snapshot_id.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    let gaps = backend
        .scan_snapshot_classification_gaps(tenant, None, 128)
        .await?;
    assert!(
        gaps.uncovered
            .iter()
            .any(|gap| gap.snapshot == snapshot.snapshot_id)
    );
    let boundary = SnapshotClassificationBoundary {
        tenant,
        snapshot: snapshot.snapshot_id,
        publication_root: root.try_into().map_err(|_| "root")?,
    };
    verify_snapshot_classifier(backend, boundary, scope, first.entity.entity_type, &subject)
        .await?;
    let gaps = backend
        .scan_snapshot_classification_gaps(tenant, None, 128)
        .await?;
    assert!(
        !gaps
            .uncovered
            .iter()
            .any(|gap| gap.snapshot == snapshot.snapshot_id)
    );
    reject_held_snapshot(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        snapshot.snapshot_id,
        now,
    )
    .await?;
    verify_nonmatching_snapshot_coverage(
        backend,
        authority,
        tenant,
        (&admin, &actor, &reviewer, now),
    )
    .await?;
    release_hold(
        admin,
        actor,
        reviewer,
        tenant,
        hold,
        HoldSelector::Subject(subject),
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        1
    );
    Ok(())
}

async fn verify_nonmatching_snapshot_coverage(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    (admin, actor, reviewer, now): (
        &Arc<PostgresAdminStore<Runtime>>,
        &AdminPrincipal,
        &AdminPrincipal,
        u64,
    ),
) -> TestResult {
    use aequora_store_postgres::historical_classification::SnapshotClassificationBoundary;
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let root: Vec<u8> = sqlx::query_scalar(
        "SELECT root FROM aequora_snapshot_publication_roots WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.snapshot_id.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    backend
        .publish_snapshot_subject_coverage(
            SnapshotClassificationBoundary {
                tenant,
                snapshot: snapshot.snapshot_id,
                publication_root: root.try_into().map_err(|_| "root")?,
            },
            &[],
        )
        .await?;
    sqlx::query(
        "UPDATE aequora_snapshot_entities SET payload=$3 WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.snapshot_id.as_uuid())
    .bind(vec![9_u8])
    .execute(backend.pool())
    .await?;
    reject_held_snapshot(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        snapshot.snapshot_id,
        now,
    )
    .await?;
    sqlx::query(
        "UPDATE aequora_snapshot_entities SET payload=$3 WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.snapshot_id.as_uuid())
    .bind(vec![1_u8, 2, 3])
    .execute(backend.pool())
    .await?;
    let admin = admin.clone();
    let actor = actor.clone();
    let reviewer = reviewer.clone();
    tokio::task::spawn_blocking(move || {
        let service = AdminService::new(admin.clone(), admin.clone(), admin.clone());
        let action = prepare(
            &service,
            new_action(
                actor,
                AdminCommand::ExpireSnapshot {
                    target: admin.snapshot_expiry_target(tenant, snapshot.snapshot_id)?,
                },
            ),
            now,
        )?;
        let pending = service.submit(action, now)?;
        assert_eq!(
            service
                .approve(pending.action.admin_operation_id, &reviewer, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

#[allow(clippy::too_many_lines)]
async fn verify_journal_subject_classification(
    backend: &SqlxPostgresBackend,
    first: &CommitOperation,
    second: &CommitOperation,
    subject: &aequora_authority::governance::DataSubjectRef,
) -> TestResult {
    use aequora_store_postgres::historical_classification::JournalClassificationBoundary;
    struct EmptyClassifier;
    impl aequora_store_postgres::historical_classification::HistoricalJournalClassifier
        for EmptyClassifier
    {
        fn classify(
            &self,
            _boundary: JournalClassificationBoundary,
            payload: &[u8],
        ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, aequora_store::StoreError>
        {
            if payload.is_empty() {
                return Err(aequora_store::StoreError::permanent(
                    "empty classification payload",
                ));
            }
            Ok(Vec::new())
        }
    }
    let tenant = first.tenant_id;
    let scope = first.scope_id;
    let digest:Vec<u8>=sqlx::query_scalar("SELECT sha256(payload) FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=1")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_one(backend.pool()).await?;
    let boundary = JournalClassificationBoundary {
        tenant,
        scope,
        sequence: Sequence(1),
        event: first.event_id,
        payload_sha256: digest.try_into().map_err(|_| "digest")?,
    };
    let gaps = backend
        .scan_journal_classification_gaps(tenant, scope, Sequence(0), 1)
        .await?;
    assert_eq!(gaps.uncovered, vec![boundary]);
    assert_eq!(gaps.last_scanned, Some(Sequence(1)));
    let mut router =
        aequora_store_postgres::historical_classification::HistoricalClassificationRouter::default(
        );
    assert!(
        backend
            .classify_retained_journal_event(boundary, 1024 * 1024, &router)
            .await
            .is_err()
    );
    let route = aequora_store_postgres::historical_classification::HistoricalClassificationRoute {
        tenant,
        scope,
        entity_type: first.entity.entity_type,
    };
    router.register(
        route,
        std::sync::Arc::new(RoutedClassificationFixture {
            entity_type: first.entity.entity_type,
            operation: Some(first.operation_id),
            subjects: Vec::new(),
        }),
    )?;
    backend
        .classify_retained_journal_event(boundary, 1024 * 1024, &router)
        .await?;

    assert!(
        backend
            .publish_journal_subject_coverage(
                JournalClassificationBoundary {
                    payload_sha256: [0; 32],
                    ..boundary
                },
                &[]
            )
            .await
            .is_err()
    );
    assert!(
        backend
            .classify_retained_journal_event(boundary, 0, &EmptyClassifier)
            .await
            .is_err()
    );
    assert_eq!(
        backend
            .classify_retained_journal_page(
                tenant,
                scope,
                Sequence(0),
                1,
                1024 * 1024,
                &EmptyClassifier
            )
            .await?,
        Some(Sequence(1))
    );
    assert_eq!(
        backend
            .classify_retained_journal_page(
                tenant,
                scope,
                Sequence(0),
                1,
                1024 * 1024,
                &EmptyClassifier
            )
            .await?,
        Some(Sequence(1))
    );
    backend
        .publish_journal_subject_coverage(boundary, &[])
        .await?;
    backend
        .publish_journal_subject_coverage(boundary, &[])
        .await?;
    assert!(
        backend
            .publish_journal_subject_coverage(boundary, std::slice::from_ref(subject))
            .await
            .is_err()
    );
    verify_diagnostic_metadata(backend, first).await?;
    let covered = backend
        .scan_journal_classification_gaps(tenant, scope, Sequence(0), 1)
        .await?;
    assert_eq!(covered.uncovered, []);
    assert_eq!(covered.last_scanned, Some(Sequence(1)));
    let next = backend
        .scan_journal_classification_gaps(
            tenant,
            scope,
            covered.last_scanned.ok_or("missing cursor")?,
            1,
        )
        .await?;
    assert_eq!(next.uncovered.len(), 1);
    assert_eq!(next.uncovered[0].event, second.event_id);
    let digest:Vec<u8>=sqlx::query_scalar("SELECT sha256(payload) FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=2").bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_one(backend.pool()).await?;
    backend
        .publish_journal_subject_coverage(
            JournalClassificationBoundary {
                tenant,
                scope,
                sequence: Sequence(2),
                event: second.event_id,
                payload_sha256: digest.try_into().map_err(|_| "digest")?,
            },
            std::slice::from_ref(subject),
        )
        .await?;
    Ok(())
}

async fn verify_diagnostic_metadata(
    backend: &SqlxPostgresBackend,
    first: &CommitOperation,
) -> TestResult {
    use aequora_diagnostics::{
        BundleBoundary, DiagnosticPolicy, DiagnosticProvider, DiagnosticRequest,
        DiagnosticSectionId, DiagnosticSelector, IncidentId,
    };
    let tenant = first.tenant_id;
    let diagnostics = aequora_store_postgres::diagnostics::PostgresDiagnosticProvider::new(
        backend.pool().clone(),
        tenant,
        10,
    )?;
    let mut evidence = DiagnosticRequest {
        incident_id: IncidentId::new(),
        tenant_id: tenant,
        selectors: vec![DiagnosticSelector::Operation(first.operation_id)],
        requested_sections: [
            DiagnosticSectionId::Ledger,
            DiagnosticSectionId::Journal,
            DiagnosticSectionId::Audit,
        ]
        .into(),
        boundary: None,
        policy: DiagnosticPolicy::support_minimal(),
    };
    for section in [
        DiagnosticSectionId::Ledger,
        DiagnosticSectionId::Journal,
        DiagnosticSectionId::Audit,
    ] {
        assert_eq!(
            diagnostics
                .diagnostics(&evidence, section)
                .await?
                .records
                .len(),
            1
        );
    }
    evidence.boundary = Some(BundleBoundary {
        authority_epoch: first.authority.ok_or("missing authority")?.epoch,
        journal_sequence: Sequence(0),
    });
    for section in [
        DiagnosticSectionId::Ledger,
        DiagnosticSectionId::Journal,
        DiagnosticSectionId::Audit,
    ] {
        assert_eq!(
            diagnostics
                .diagnostics(&evidence, section)
                .await?
                .records
                .len(),
            0
        );
    }
    evidence.selectors = vec![DiagnosticSelector::Scope(first.scope_id)];
    evidence.requested_sections =
        [DiagnosticSectionId::Scope, DiagnosticSectionId::Authority].into();
    for section in [DiagnosticSectionId::Scope, DiagnosticSectionId::Authority] {
        assert!(diagnostics.diagnostics(&evidence, section).await.is_err());
    }
    evidence.boundary = None;
    for section in [DiagnosticSectionId::Scope, DiagnosticSectionId::Authority] {
        assert_eq!(
            diagnostics
                .diagnostics(&evidence, section)
                .await?
                .records
                .len(),
            1
        );
    }
    evidence.tenant_id = TenantId::new();
    assert!(
        diagnostics
            .diagnostics(&evidence, DiagnosticSectionId::Scope)
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_unclassified_holds(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_authority::governance::{DataSubjectRef, GovernedDataClass};
    let (admin, actor, reviewer, now) = hold_admin_fixture(backend, authority)?;
    for selector in [
        HoldSelector::Subject(DataSubjectRef::Pseudonymous([19; 32])),
        HoldSelector::DataClass(GovernedDataClass::AuthoritativeBusinessData),
        HoldSelector::LegalMatter("case:".to_owned() + &"x".repeat(507)),
        HoldSelector::Subject(DataSubjectRef::Custom(
            "subject:".to_owned() + &"y".repeat(504),
        )),
    ] {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        backend
            .commit_operation(commit(authority, tenant, scope, 2)?)
            .await?;
        let snapshot = backend
            .create_snapshot_in_timeline(
                tenant,
                scope,
                &[],
                authority.authority_id,
                authority.epoch,
            )
            .await?;
        let hold = LegalHoldId::new();
        create_hold(
            admin.clone(),
            actor.clone(),
            tenant,
            hold,
            selector.clone(),
            now,
        )
        .await?;
        assert_eq!(
            backend.compact_journal(tenant, scope, Sequence(1)).await?,
            0
        );
        reject_held_snapshot(
            admin.clone(),
            actor.clone(),
            reviewer.clone(),
            tenant,
            snapshot.snapshot_id,
            now,
        )
        .await?;
        let copy = admin.clone();
        tokio::task::spawn_blocking(move || {
            assert!(
                copy.legal_hold_selector_target(tenant, hold, &HoldSelector::Tenant, true)
                    .is_err()
            );
        })
        .await?;
        release_hold(
            admin.clone(),
            actor.clone(),
            reviewer.clone(),
            tenant,
            hold,
            selector,
            now,
        )
        .await?;
        assert_eq!(
            backend.compact_journal(tenant, scope, Sequence(1)).await?,
            1
        );
    }
    Ok(())
}

async fn verify_time_range_hold(
    backend: &SqlxPostgresBackend,
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    reviewer: AdminPrincipal,
    tenant: TenantId,
    scope: SyncScopeId,
    now: u64,
) -> TestResult {
    let ingestion: i64 = sqlx::query_scalar("SELECT received_at_unix_ms FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=2")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_one(backend.pool()).await?;
    let ingestion = u64::try_from(ingestion)?;
    let exact = HoldSelector::TimeRange {
        from_unix_ms: ingestion,
        through_unix_ms: ingestion,
    };
    let matching = LegalHoldId::new();
    create_hold(
        admin.clone(),
        actor.clone(),
        tenant,
        matching,
        exact.clone(),
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        0
    );
    release_hold(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        matching,
        exact,
        now,
    )
    .await?;
    // Simulate an event created before ingestion timestamps were introduced.
    sqlx::query("UPDATE aequora_sync_events SET received_at_unix_ms=NULL WHERE tenant_id=$1 AND scope_id=$2 AND sequence=3")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).execute(backend.pool()).await?;
    let hold = LegalHoldId::new();
    let selector = HoldSelector::TimeRange {
        from_unix_ms: 0,
        through_unix_ms: 0,
    };
    create_hold(
        admin.clone(),
        actor.clone(),
        tenant,
        hold,
        selector.clone(),
        now,
    )
    .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        1
    );
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        0
    );
    release_hold(admin, actor, reviewer, tenant, hold, selector, now).await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(3)).await?,
        1
    );
    Ok(())
}

pub(super) async fn verify_audit_metadata_export(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    use aequora_store::AuditOffset;
    use aequora_store_postgres::admin_store::AuditExportRequest;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    backend
        .commit_operation(commit(authority, TenantId::new(), SyncScopeId::new(), 2)?)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let page = backend.read_audit_after(tenant, AuditOffset(0), 10).await?;
    let (admin, mut actor, mut reviewer, now) = hold_admin_fixture(backend, authority)?;
    actor.permissions.insert(PermissionId::GovernanceExecute);
    reviewer.permissions.insert(PermissionId::GovernanceExecute);
    actor.permissions.insert(PermissionId::GovernancePlan);
    let request = AuditExportRequest {
        tenant,
        after: AuditOffset(0),
        through: page.next_offset,
        max_records: 2,
        ttl_ms: 60_000,
    };
    let entity = page.records[0].entity;
    let operation =
        verify_export_capture(admin.clone(), actor.clone(), request, page.records, now).await?;
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM aequora_admin_audit_export_access WHERE operation_id=$1",
    )
    .bind(operation.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    assert_eq!(count, 1);
    verify_expired_export_purge(backend, admin, actor, reviewer, request, entity, now).await?;
    Ok(())
}

async fn verify_export_capture(
    admin_copy: Arc<PostgresAdminStore<Runtime>>,
    actor_copy: AdminPrincipal,
    request: aequora_store_postgres::admin_store::AuditExportRequest,
    records: Vec<aequora_store::AuditRecord>,
    now: u64,
) -> TestResult<AdminOperationId> {
    use aequora_store_postgres::admin_store::AuditExportRequest;
    Ok(tokio::task::spawn_blocking(move || {
        let service = AdminService::new(admin_copy.clone(), admin_copy.clone(), admin_copy.clone());
        let interrupt = AdminService::new(
            admin_copy.clone(),
            Arc::new(InterruptAfterFence(admin_copy.clone())),
            admin_copy.clone(),
        );
        let too_small = AuditExportRequest {
            max_records: 1,
            ..request
        };
        let action = new_action(
            actor_copy.clone(),
            AdminCommand::CreateExport {
                target: admin_copy.audit_export_target(too_small)?,
            },
        );
        assert_eq!(
            service.submit(action, now),
            Err(AdminError::PostconditionNotVerified)
        );
        let action = new_action(
            actor_copy.clone(),
            AdminCommand::CreateExport {
                target: admin_copy.audit_export_target(request)?,
            },
        );
        let id = action.admin_operation_id;
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            interrupt.submit(action, now)
        }));
        match interrupted {
            Err(error) if error.is::<FenceCommitted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after audit export");
            }
        }
        assert_eq!(
            admin_copy
                .recover_postgres_completion(id, &actor_copy, now)?
                .status,
            AdminOperationStatus::Completed
        );
        let artifact = admin_copy.read_audit_export(id, &actor_copy)?;
        assert_eq!(artifact.records, records);
        let mut other = actor_copy.clone();
        other.principal_id = "different-exporter".into();
        assert!(admin_copy.read_audit_export(id, &other).is_err());
        other = actor_copy.clone();
        other.tenant_scope = Some(TenantId::new());
        assert!(admin_copy.read_audit_export(id, &other).is_err());
        Ok::<_, AdminError>(id)
    })
    .await??)
}

async fn verify_expired_export_purge(
    backend: &SqlxPostgresBackend,
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    reviewer: AdminPrincipal,
    request: aequora_store_postgres::admin_store::AuditExportRequest,
    entity: EntityRef,
    now: u64,
) -> TestResult {
    use aequora_store_postgres::admin_store::AuditExportRequest;
    let tenant = request.tenant;
    let (copy, requester) = (admin.clone(), actor.clone());
    let export = tokio::task::spawn_blocking(move || {
        let service = AdminService::new(copy.clone(), copy.clone(), copy.clone());
        let action = new_action(
            requester.clone(),
            AdminCommand::CreateExport {
                target: copy.audit_export_target(AuditExportRequest {
                    ttl_ms: 1,
                    ..request
                })?,
            },
        );
        let id = action.admin_operation_id;
        assert_eq!(
            service.submit(action, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(id)
    })
    .await??;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let hold = LegalHoldId::new();
    let selector = HoldSelector::Entity(entity);
    create_hold(
        admin.clone(),
        actor.clone(),
        tenant,
        hold,
        selector.clone(),
        now,
    )
    .await?;
    let (copy, requester) = (admin.clone(), actor.clone());
    tokio::task::spawn_blocking(move || {
        assert!(copy.read_audit_export(export, &requester).is_err());
        assert_eq!(
            copy.audit_export_purge_target(tenant, export),
            Err(AdminError::LegalHoldBlocks)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    release_hold(
        admin.clone(),
        actor.clone(),
        reviewer.clone(),
        tenant,
        hold,
        selector,
        now,
    )
    .await?;
    approve_export_purge(admin, actor, reviewer, tenant, export, now).await?;
    let erased:bool=sqlx::query_scalar("SELECT artifact IS NULL AND purge_operation IS NOT NULL FROM aequora_admin_audit_exports WHERE operation_id=$1")
        .bind(export.as_uuid()).fetch_one(backend.pool()).await?;
    assert!(erased);
    assert_eq!(
        backend
            .read_audit_after(tenant, request.after, 10)
            .await?
            .records
            .len(),
        2
    );
    Ok(())
}

async fn approve_export_purge(
    copy: Arc<PostgresAdminStore<Runtime>>,
    requester: AdminPrincipal,
    reviewer: AdminPrincipal,
    tenant: TenantId,
    export: AdminOperationId,
    now: u64,
) -> TestResult {
    tokio::task::spawn_blocking(move || {
        let interrupt = AdminService::new(
            copy.clone(),
            Arc::new(InterruptAfterFence(copy.clone())),
            copy.clone(),
        );
        let purge = prepare(
            &interrupt,
            new_action(
                requester.clone(),
                AdminCommand::ExecuteGovernancePlan {
                    target: copy.audit_export_purge_target(tenant, export)?,
                },
            ),
            now,
        )?;
        let id = purge.admin_operation_id;
        assert_eq!(
            interrupt.submit(purge.clone(), now)?.status,
            AdminOperationStatus::AwaitingApproval
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            interrupt.approve(id, &reviewer, now)
        }));
        match result {
            Err(error) if error.is::<FenceCommitted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after export copy purge");
            }
        }
        assert_eq!(
            copy.recover_postgres_completion(id, &reviewer, now)?.status,
            AdminOperationStatus::Completed
        );
        assert_eq!(
            copy.execute(&purge)?.result_code,
            aequora_authority::admin::AdminResultCode::IdempotentReplay
        );
        assert_eq!(
            copy.recover_postgres_completion(export, &requester, now)?
                .status,
            AdminOperationStatus::Completed
        );
        let original = aequora_authority::admin::AdminStore::operation(&*copy, export)?
            .ok_or(AdminError::StoreContract)?;
        assert_eq!(
            copy.execute(&original.action)?.result_code,
            aequora_authority::admin::AdminResultCode::IdempotentReplay
        );
        assert!(copy.read_audit_export(export, &requester).is_err());
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn reject_held_snapshot(
    admin: Arc<PostgresAdminStore<Runtime>>,
    requester: AdminPrincipal,
    approver: AdminPrincipal,
    tenant: TenantId,
    snapshot: aequora_types::SnapshotId,
    now: u64,
) -> TestResult {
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
        assert_eq!(
            service.approve(pending.action.admin_operation_id, &approver, now),
            Err(AdminError::LegalHoldBlocks)
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn create_hold(
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    tenant: TenantId,
    hold: LegalHoldId,
    selector: HoldSelector,
    now: u64,
) -> TestResult<AdminOperationId> {
    Ok(tokio::task::spawn_blocking(move || {
        let service = AdminService::new(
            admin.clone(),
            Arc::new(InterruptAfterFence(admin.clone())),
            admin.clone(),
        );
        let action = new_action(
            actor.clone(),
            AdminCommand::CreateLegalHold {
                target: admin.legal_hold_selector_target(tenant, hold, &selector, false)?,
            },
        );
        let id = action.admin_operation_id;
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| service.submit(action, now)));
        match result {
            Err(error) if error.is::<FenceCommitted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after legal hold creation");
            }
        }
        assert_eq!(
            admin.recover_postgres_completion(id, &actor, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(id)
    })
    .await??)
}

async fn release_hold(
    admin: Arc<PostgresAdminStore<Runtime>>,
    actor: AdminPrincipal,
    reviewer: AdminPrincipal,
    tenant: TenantId,
    hold: LegalHoldId,
    selector: HoldSelector,
    now: u64,
) -> TestResult {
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
                AdminCommand::ReleaseLegalHold {
                    target: admin.legal_hold_selector_target(tenant, hold, &selector, true)?,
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
                panic!("expected interruption after legal hold release");
            }
        }
        assert_eq!(
            admin
                .recover_postgres_completion(id, &reviewer, now)?
                .status,
            AdminOperationStatus::Completed
        );
        assert!(
            admin
                .legal_hold_selector_target(tenant, hold, &selector, true)
                .is_err()
        );
        Ok::<_, AdminError>(())
    })
    .await??;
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
