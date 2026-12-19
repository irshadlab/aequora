use aequora_authority::{
    AuthorityCommitContext, AuthorityController, AuthorityPromotionPolicy, AuthorityRole,
    AuthorityRuntimeMode, AuthorityState,
    admin::{
        AdminAction, AdminAuditEvent, AdminAuditEventKind, AdminAuditSink, AdminCommand,
        AdminCommandExecutor, AdminError, AdminOperationId, AdminOperationRecord,
        AdminOperationStatus, AdminPrincipal, AdminReasonCode, AdminResultCode, AdminService,
        AdminStore, AdminTarget, ApprovalStatus, AssuranceLevel, BeginOperation, ConfigGeneration,
        DynamicPolicy, ExecutionResult, MaintenanceId, MaintenanceMode, MaintenanceState,
        MaintenanceStateStore, PermissionId, PlanReference, SafetySnapshot,
    },
};
use aequora_store_postgres::{
    SqlxPostgresBackend,
    admin_store::{AdminBlockingRuntime, PostgresAdminStore},
};
use aequora_types::{AuthorityEpoch, AuthorityId, AuthorityInstanceId, JobId};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

struct Blocking(Handle);

impl AdminBlockingRuntime for Blocking {
    fn wait<T>(
        &self,
        work: impl Future<Output = Result<T, AdminError>> + Send,
    ) -> Result<T, AdminError> {
        self.0.block_on(work)
    }
}

#[derive(Default)]
struct Executor(AtomicUsize);

impl AdminCommandExecutor for Executor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: AuthorityEpoch::INITIAL,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}

struct FailingAudit;

impl AdminAuditSink for FailingAudit {
    fn record(&self, _: AdminAuditEvent) -> Result<(), AdminError> {
        Err(AdminError::StoreUnavailable)
    }
}

#[tokio::test]
async fn postgres_admin_persists_approval_audit_and_fences_execution() -> TestResult {
    let Ok(url) = std::env::var("AEQUORA_TEST_POSTGRES_ADMIN_URL") else {
        eprintln!("skipped: AEQUORA_TEST_POSTGRES_ADMIN_URL is unset");
        return Ok(());
    };
    let backend = SqlxPostgresBackend::connect(&url, 5).await?;
    let authority = initialize(&backend).await?;
    let pool = backend.pool().clone();
    let runtime = Handle::current();
    tokio::task::spawn_blocking(move || {
        let store = Arc::new(PostgresAdminStore::new(
            pool.clone(),
            authority,
            Blocking(runtime.clone()),
        ));
        let executor = Arc::new(Executor::default());
        let service = AdminService::new(store.clone(), executor.clone(), store.clone());
        let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        let (operation, approval) = verify_approval(&service, &executor, now)?;

        let reopened = PostgresAdminStore::new(pool.clone(), authority, Blocking(runtime.clone()));
        let record = reopened
            .operation(operation)?
            .ok_or("operation missing after reopen")?;
        assert_eq!(record.status, AdminOperationStatus::Completed);
        let approval = reopened
            .approval(approval)?
            .ok_or("approval missing after reopen")?;
        assert_eq!(approval.status, ApprovalStatus::Approved);
        assert_eq!(approval.approver.as_deref(), Some("reviewer"));
        let page = reopened.audit_events(operation, 0, 1)?;
        assert_eq!(page[0].1.event_kind, AdminAuditEventKind::Requested);
        let remaining = reopened.audit_events(operation, page[0].0, 16)?;
        assert_eq!(
            remaining
                .iter()
                .filter(
                    |(_, event)| event.event_kind == AdminAuditEventKind::Approved
                        && event.actor_id == "reviewer"
                )
                .count(),
            1
        );
        assert_eq!(
            remaining.last().map(|(_, event)| event.event_kind),
            Some(AdminAuditEventKind::Completed)
        );

        let stale = PostgresAdminStore::new(
            pool,
            AuthorityCommitContext {
                authority_id: AuthorityId::new(),
                ..authority
            },
            Blocking(runtime),
        );
        assert_eq!(
            stale.record(page[0].1.clone()),
            Err(AdminError::AuthorityNotPrimary)
        );
        verify_maintenance(&store, &reopened, now)?;
        verify_maintenance_admin(&store, now)?;
        verify_dynamic_policy(&store, &reopened, now)?;
        verify_policy_admin(&store, now)?;
        verify_compatibility_admin(&store, now)?;
        verify_region_drain(&store, now)?;
        verify_missing_audit(&store, &executor, now)?;
        verify_interrupted_completion(&reopened, now)?;
        assert_eq!(executor.0.load(Ordering::SeqCst), 1);
        Ok(())
    })
    .await?
}

fn verify_interrupted_completion(store: &PostgresAdminStore<Blocking>, now: u64) -> TestResult {
    let request = action(
        principal("requester", PermissionId::JobsRetry, now),
        AdminCommand::RetryJob {
            target: target(),
            job_id: JobId::new(),
        },
    );
    let id = request.admin_operation_id;
    let mut interrupted = AdminOperationRecord {
        payload_digest: request.digest()?,
        action: request.clone(),
        status: AdminOperationStatus::Pending,
        created_at_unix_ms: now,
        completed_at_unix_ms: None,
        result_code: None,
        job_id: None,
        approval_id: None,
    };
    assert_eq!(
        store.begin_operation(interrupted.clone())?,
        BeginOperation::Inserted
    );
    let mut event = AdminAuditEvent {
        admin_operation_id: id,
        actor_id: request.actor.principal_id,
        action_kind: request.command.kind(),
        event_kind: AdminAuditEventKind::Requested,
        at_unix_ms: now,
    };
    store.record(event.clone())?;
    interrupted.status = AdminOperationStatus::Executing;
    store.update_operation(interrupted.clone())?;
    let operator = principal("recovery-operator", PermissionId::JobsRetry, now);
    assert_eq!(
        store.recover_verified_completion(id, &operator, now, |_| Ok(true)),
        Err(AdminError::StoreContract)
    );
    event.event_kind = AdminAuditEventKind::Executing;
    store.record(event)?;
    let unauthorized = principal("other", PermissionId::CryptoDestroy, now);
    assert_eq!(
        store.recover_verified_completion(id, &unauthorized, now, |_| panic!(
            "unauthorized verifier"
        )),
        Err(AdminError::Forbidden)
    );
    assert_eq!(
        store.recover_verified_completion(id, &operator, now, |_| Ok(false)),
        Err(AdminError::PostconditionNotVerified)
    );
    assert_eq!(store.operation(id)?, Some(interrupted.clone()));
    let complete = store.recover_verified_completion(id, &operator, now, |record| {
        assert_eq!(record, &interrupted);
        Ok(true)
    })?;
    assert_eq!(complete.status, AdminOperationStatus::Completed);
    assert_eq!(
        store.recover_verified_completion(id, &operator, now, |_| panic!("replayed verifier"))?,
        complete
    );
    let audit = store.audit_events(id, 0, 8)?;
    assert_eq!(audit.len(), 3);
    assert_eq!(audit[2].1.event_kind, AdminAuditEventKind::Completed);
    assert_eq!(audit[2].1.actor_id, "recovery-operator");
    Ok(())
}

fn verify_dynamic_policy(
    store: &PostgresAdminStore<Blocking>,
    reopened: &PostgresAdminStore<Blocking>,
    now: u64,
) -> TestResult {
    let initial = DynamicPolicy::Admission {
        max_in_flight: 4,
        max_queue_depth: 10,
    };
    let base = store.initialize_dynamic_policy(initial, "bootstrap".to_owned(), now)?;
    let results = std::thread::scope(|scope| {
        [8, 16]
            .map(|max_in_flight| {
                let generation = base.generation;
                scope.spawn(move || {
                    store.update_dynamic_policy(
                        generation,
                        DynamicPolicy::Admission {
                            max_in_flight,
                            max_queue_depth: 20,
                        },
                        "operator".to_owned(),
                        now,
                    )
                })
            })
            .map(|actor| {
                actor
                    .join()
                    .unwrap_or_else(|_| panic!("policy writer panicked"))
            })
    });
    let committed = match results {
        [Ok(record), Err(AdminError::ConfigGenerationConflict)]
        | [Err(AdminError::ConfigGenerationConflict), Ok(record)] => record,
        other => return Err(format!("unexpected policy race result {other:?}").into()),
    };
    assert_eq!(reopened.current_dynamic_policy()?, committed);
    let restored = reopened.rollback_dynamic_policy(
        committed.generation,
        base.generation,
        "rollback".to_owned(),
        now,
    )?;
    assert_eq!(restored.generation.get(), committed.generation.get() + 1);
    assert_eq!(restored.policy, base.policy);
    assert_eq!(restored.digest, base.digest);
    assert_eq!(restored.created_by, "rollback");
    Ok(())
}

fn verify_policy_admin(store: &Arc<PostgresAdminStore<Blocking>>, now: u64) -> TestResult {
    let actor = principal("policy-admin", PermissionId::ConfigUpdate, now);
    let service = AdminService::new(store.clone(), store.clone(), store.clone());
    let interrupt = AdminService::new(
        store.clone(),
        Arc::new(InterruptedAdminExecutor(store.clone())),
        store.clone(),
    );
    let base = store.current_dynamic_policy()?;
    let mut update = action(
        actor.clone(),
        AdminCommand::UpdateDynamicConfig {
            target: store.dynamic_policy_target()?,
            expected_generation: base.generation,
            policy: DynamicPolicy::Admission {
                max_in_flight: 32,
                max_queue_depth: 64,
            },
        },
    );
    let plan = interrupt.plan(&actor, &update.command, now)?;
    update.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        interrupt.submit(update.clone(), now)
    }));
    match interrupted {
        Err(panic) if panic.is::<AdminExecutionInterrupted>() => {}
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(result) => {
            result?;
            panic!("expected interruption after policy commit");
        }
    }
    let current = store.current_dynamic_policy()?;
    assert_eq!(Some(current.generation), base.generation.next());
    assert_eq!(
        store.execute(&update)?.result_code,
        AdminResultCode::IdempotentReplay
    );
    assert_eq!(
        service.plan(&actor, &update.command, now),
        Err(AdminError::PlanStale)
    );
    let mut restore = action(
        actor.clone(),
        AdminCommand::RollbackDynamicConfig {
            target: store.dynamic_policy_target()?,
            expected_generation: current.generation,
            restore_generation: base.generation,
        },
    );
    let plan = service.plan(&actor, &restore.command, now)?;
    restore.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    assert_eq!(
        service.submit(restore, now)?.status,
        AdminOperationStatus::Completed
    );
    assert_eq!(store.current_dynamic_policy()?.policy, base.policy);
    let recovered = store.recover_postgres_completion(update.admin_operation_id, &actor, now)?;
    assert_eq!(recovered.status, AdminOperationStatus::Completed);
    Ok(())
}

fn compatibility_fixture() -> (
    aequora_protocol::compat::CompatibilityPolicy,
    aequora_protocol::compat::FleetCapabilities,
) {
    use aequora_protocol::compat::{
        CapabilityRequirementKind, ClientBuildPolicy, CompatibilityPolicy,
        CompatibilityPolicyGeneration, FleetCapabilities, NodeCapabilities, ProtocolPolicy,
        SnapshotSchemaVersion, ids,
    };
    use aequora_types::{NodeId, ProtocolVersion};
    let policy = CompatibilityPolicy {
        generation: CompatibilityPolicyGeneration(1),
        protocols: ProtocolPolicy {
            preferred: ProtocolVersion::V1,
            supported: vec![ProtocolVersion::V1],
            deprecated: std::collections::BTreeSet::new(),
            forbidden: std::collections::BTreeSet::new(),
            minimum_allowed: ProtocolVersion::V1,
        },
        builds: ClientBuildPolicy::default(),
        enabled_capabilities: [ids::POSTCARD_V1].into(),
        capability_requirements: [(
            ids::POSTCARD_V1,
            CapabilityRequirementKind::RequiredForSemantics,
        )]
        .into(),
        supported_snapshots: [SnapshotSchemaVersion::V1].into(),
        preferred_snapshot: SnapshotSchemaVersion::V1,
        change_id: 1,
    };
    let fleet = FleetCapabilities {
        nodes: vec![NodeCapabilities {
            node_id: NodeId::new(),
            build_number: 1,
            serving: true,
            capabilities: [ids::POSTCARD_V1].into(),
        }],
    };
    (policy, fleet)
}

fn verify_region_drain(store: &Arc<PostgresAdminStore<Blocking>>, now: u64) -> TestResult {
    use aequora_types::RegionId;
    let primary = RegionId::new(1);
    let replica = RegionId::new(2);
    store.observe_region_topology(primary, &[primary, replica].into())?;
    assert!(store.region_drain_target(primary).is_err());
    let actor = principal("region-admin", PermissionId::RegionDrain, now);
    let service = AdminService::new(
        store.clone(),
        Arc::new(InterruptedAdminExecutor(store.clone())),
        store.clone(),
    );
    let mut action = action(
        actor.clone(),
        AdminCommand::DrainRegion {
            target: store.region_drain_target(replica)?,
        },
    );
    let plan = service.plan(&actor, &action.command, now)?;
    action.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        service.submit(action.clone(), now)
    }));
    match result {
        Err(error) if error.is::<AdminExecutionInterrupted>() => {}
        Err(error) => std::panic::resume_unwind(error),
        Ok(result) => {
            result?;
            panic!("expected interruption after drain");
        }
    }
    assert_eq!(store.regional_drain_policy()?.regions, [replica].into());
    assert!(
        store
            .observe_region_topology(replica, &[primary, replica].into())
            .is_err()
    );
    store.observe_region_topology(primary, &[primary, replica, RegionId::new(3)].into())?;
    assert_eq!(store.regional_drain_policy()?.regions, [replica].into());
    assert_eq!(
        store
            .recover_postgres_completion(action.admin_operation_id, &actor, now)?
            .status,
        AdminOperationStatus::Completed
    );
    assert_eq!(
        store.execute(&action)?.result_code,
        AdminResultCode::IdempotentReplay
    );
    Ok(())
}

fn verify_compatibility_admin(store: &Arc<PostgresAdminStore<Blocking>>, now: u64) -> TestResult {
    use aequora_protocol::compat::{CompatibilityPolicyGeneration, FleetCapabilities};
    use aequora_types::NodeId;
    let actor = principal(
        "compatibility-admin",
        PermissionId::CompatibilityUpdate,
        now,
    );
    let service = AdminService::new(store.clone(), store.clone(), store.clone());
    let interrupt = AdminService::new(
        store.clone(),
        Arc::new(InterruptedAdminExecutor(store.clone())),
        store.clone(),
    );
    let (mut policy, mut fleet) = compatibility_fixture();
    assert!(
        store
            .stage_compatibility_policy(policy.clone(), fleet.clone())
            .is_err()
    );
    store.observe_compatibility_fleet(&fleet)?;
    let stale = compatibility_action(store, &actor, policy.clone(), fleet.clone(), now)?;
    fleet.nodes[0].node_id = NodeId::new();
    store.observe_compatibility_fleet(&fleet)?;
    assert_eq!(service.submit(stale, now), Err(AdminError::PlanStale));
    let action = compatibility_action(store, &actor, policy.clone(), fleet.clone(), now)?;
    let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        interrupt.submit(action.clone(), now)
    }));
    match interrupted {
        Err(panic) if panic.is::<AdminExecutionInterrupted>() => {}
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(result) => {
            result?;
            panic!("expected interruption after compatibility publication");
        }
    }
    assert_eq!(
        store
            .current_compatibility_policy()?
            .ok_or(AdminError::StoreContract)?
            .policy,
        policy
    );
    assert_eq!(
        store.execute(&action)?.result_code,
        AdminResultCode::IdempotentReplay
    );
    let incomplete = FleetCapabilities::default();
    store.observe_compatibility_fleet(&incomplete)?;
    assert!(store.current_compatibility_policy().is_err());
    policy.generation = CompatibilityPolicyGeneration(2);
    policy.change_id = 2;
    assert!(
        store
            .stage_compatibility_policy(policy.clone(), incomplete)
            .is_err()
    );
    store.observe_compatibility_fleet(&fleet)?;
    let next = compatibility_action(store, &actor, policy.clone(), fleet, now)?;
    assert_eq!(
        service.submit(next, now)?.status,
        AdminOperationStatus::Completed
    );
    assert_eq!(
        store
            .current_compatibility_policy()?
            .ok_or(AdminError::StoreContract)?
            .policy,
        policy
    );
    assert_eq!(
        store
            .recover_postgres_completion(action.admin_operation_id, &actor, now)?
            .status,
        AdminOperationStatus::Completed
    );
    Ok(())
}

fn compatibility_action(
    store: &Arc<PostgresAdminStore<Blocking>>,
    actor: &AdminPrincipal,
    policy: aequora_protocol::compat::CompatibilityPolicy,
    fleet: aequora_protocol::compat::FleetCapabilities,
    now: u64,
) -> TestResult<AdminAction> {
    let service = AdminService::new(store.clone(), store.clone(), store.clone());
    let mut action = action(
        actor.clone(),
        store.stage_compatibility_policy(policy, fleet)?,
    );
    let plan = service.plan(actor, &action.command, now)?;
    action.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    Ok(action)
}

fn verify_maintenance(
    store: &PostgresAdminStore<Blocking>,
    reopened: &PostgresAdminStore<Blocking>,
    now: u64,
) -> TestResult {
    let initial = MaintenanceState {
        maintenance_id: MaintenanceId::new(),
        mode: MaintenanceMode::Normal,
        generation: ConfigGeneration::INITIAL,
        reason: AdminReasonCode::PlannedMaintenance,
        effective_at_unix_ms: now,
    };
    let current = store.initialize_maintenance(initial)?;
    let next = MaintenanceState {
        mode: MaintenanceMode::Drain,
        ..current
    };
    let committed = store.compare_and_swap(current.generation, next)?;
    assert_eq!(reopened.current()?, committed);
    assert_eq!(reopened.initialize_maintenance(initial)?, committed);
    assert_eq!(
        reopened.compare_and_swap(current.generation, next),
        Err(AdminError::ConfigGenerationConflict)
    );
    Ok(())
}

fn verify_maintenance_admin(store: &Arc<PostgresAdminStore<Blocking>>, now: u64) -> TestResult {
    let actor = principal("maintenance-operator", PermissionId::MaintenanceManage, now);
    let service = AdminService::new(store.clone(), store.clone(), store.clone());
    let interrupt = AdminService::new(
        store.clone(),
        Arc::new(InterruptedAdminExecutor(store.clone())),
        store.clone(),
    );
    let mut change = action(
        actor.clone(),
        AdminCommand::SetMaintenanceMode {
            target: store.maintenance_target()?,
            mode: MaintenanceMode::ReadOnly,
        },
    );
    let planned = interrupt.plan(&actor, &change.command, now)?;
    change.plan = Some(PlanReference {
        plan_id: planned.plan_id,
        action_digest: planned.action_digest,
    });
    let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        interrupt.submit(change.clone(), now)
    }));
    match interrupted {
        Err(panic) if panic.is::<AdminExecutionInterrupted>() => {}
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(result) => {
            result?;
            panic!("expected interruption after committing maintenance state");
        }
    }
    let committed = store.current()?;
    assert_eq!(committed.mode, MaintenanceMode::ReadOnly);
    assert_eq!(
        store.execute(&change)?.result_code,
        AdminResultCode::IdempotentReplay
    );
    assert_eq!(store.current()?, committed);
    assert_eq!(
        service.plan(&actor, &change.command, now),
        Err(AdminError::PlanStale)
    );

    let mut restore = action(
        actor.clone(),
        AdminCommand::SetMaintenanceMode {
            target: store.maintenance_target()?,
            mode: MaintenanceMode::Normal,
        },
    );
    let planned = service.plan(&actor, &restore.command, now)?;
    restore.plan = Some(PlanReference {
        plan_id: planned.plan_id,
        action_digest: planned.action_digest,
    });
    assert_eq!(
        service.submit(restore, now)?.status,
        AdminOperationStatus::Completed
    );
    let latest = store.current()?;
    assert_eq!(latest.mode, MaintenanceMode::Normal);
    assert_eq!(Some(latest.generation), committed.generation.next());
    let recovered = store.recover_maintenance_completion(change.admin_operation_id, &actor, now)?;
    assert_eq!(recovered.status, AdminOperationStatus::Completed);
    assert_eq!(
        store.recover_maintenance_completion(change.admin_operation_id, &actor, now)?,
        recovered
    );
    assert_eq!(store.current()?, latest);
    Ok(())
}

struct AdminExecutionInterrupted;
struct InterruptedAdminExecutor(Arc<PostgresAdminStore<Blocking>>);

impl AdminCommandExecutor for InterruptedAdminExecutor {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        self.0.safety_snapshot(command)
    }

    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.0.execute(action)?;
        std::panic::panic_any(AdminExecutionInterrupted)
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

fn verify_approval(
    service: &AdminService<PostgresAdminStore<Blocking>, Executor, PostgresAdminStore<Blocking>>,
    executor: &Executor,
    now: u64,
) -> TestResult<(AdminOperationId, aequora_authority::admin::ApprovalId)> {
    let requester = principal("requester", PermissionId::CryptoDestroy, now);
    let reviewer = principal("reviewer", PermissionId::CryptoDestroy, now);
    let mut request = action(requester, AdminCommand::DestroyKey { target: target() });
    let plan = service.plan(&request.actor, &request.command, now)?;
    request.plan = Some(PlanReference {
        plan_id: plan.plan_id,
        action_digest: plan.action_digest,
    });
    let waiting = service.submit(request.clone(), now)?;
    let operation = request.admin_operation_id;
    assert_eq!(waiting.status, AdminOperationStatus::AwaitingApproval);
    let results = std::thread::scope(|scope| {
        let one = scope.spawn(|| service.approve(operation, &reviewer, now));
        let two = scope.spawn(|| service.approve(operation, &reviewer, now));
        [one, two].map(|worker| {
            worker
                .join()
                .unwrap_or_else(|_| panic!("reviewer thread failed"))
        })
    });
    for result in results {
        result?;
    }
    assert_eq!(
        service.submit(request, now)?.status,
        AdminOperationStatus::Completed
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 1);
    Ok((
        operation,
        waiting.approval_id.ok_or("approval not created")?,
    ))
}

fn verify_missing_audit(
    store: &Arc<PostgresAdminStore<Blocking>>,
    executor: &Arc<Executor>,
    now: u64,
) -> TestResult {
    let service = AdminService::new(
        Arc::clone(store),
        Arc::clone(executor),
        Arc::new(FailingAudit),
    );
    let request = action(
        principal("sre", PermissionId::JobsRetry, now),
        AdminCommand::RetryJob {
            target: target(),
            job_id: JobId::new(),
        },
    );
    let id = request.admin_operation_id;
    assert_eq!(
        service.submit(request, now),
        Err(AdminError::StoreUnavailable)
    );
    let mut pending = store.operation(id)?.ok_or("pending record missing")?;
    assert_eq!(pending.status, AdminOperationStatus::Pending);
    pending.status = AdminOperationStatus::Executing;
    assert_eq!(
        store.update_operation(pending),
        Err(AdminError::StoreContract)
    );
    assert_eq!(executor.0.load(Ordering::SeqCst), 1);
    Ok(())
}

fn principal(id: &str, permission: PermissionId, now: u64) -> AdminPrincipal {
    AdminPrincipal {
        principal_id: id.to_owned(),
        tenant_scope: None,
        permissions: [permission].into(),
        assurance: AssuranceLevel::Mfa,
        authenticated_at_unix_ms: now,
        expires_at_unix_ms: now + 60_000,
        break_glass_session_id: None,
    }
}

fn target() -> AdminTarget {
    AdminTarget {
        kind: "cluster".to_owned(),
        id: "test".to_owned(),
        tenant_id: None,
    }
}

fn action(actor: AdminPrincipal, command: AdminCommand) -> AdminAction {
    AdminAction {
        admin_operation_id: AdminOperationId::new(),
        actor,
        reason: AdminReasonCode::PlannedMaintenance,
        reason_note: Some("approved test operation".to_owned()),
        command,
        plan: None,
    }
}
