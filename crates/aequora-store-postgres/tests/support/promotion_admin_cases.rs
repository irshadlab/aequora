use super::*;
use aequora_authority::{
    admin::{
        AdminAction, AdminCommand, AdminError, AdminOperationId, AdminOperationStatus,
        AdminPrincipal, AdminReasonCode, AdminService, AssuranceLevel, PermissionId, PlanReference,
    },
    jobs::{
        ClaimRequest, ConcurrencyClass, FencedUpdate, JitterPolicy, JobDescriptor, JobKind,
        JobPayloadSchemaVersion, JobRegistry, JobState, JobStore, RetryPolicy, WorkerId,
    },
};
use aequora_store_postgres::{
    admin_store::{AdminBlockingRuntime, PostgresAdminStore, PromotionAdminRequest},
    epoch_witness::ProviderPromotionHost,
    job_store::PostgresJobStore,
};
use std::{
    future::Future,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
struct Runtime(Handle);
impl AdminBlockingRuntime for Runtime {
    fn wait<T>(
        &self,
        work: impl Future<Output = Result<T, AdminError>> + Send,
    ) -> Result<T, AdminError> {
        self.0.block_on(work)
    }
}

pub(super) async fn verify_admin_promotions(
    backend: &SqlxPostgresBackend,
    witness: &sqlx::PgPool,
) -> TestResult {
    let mut registry = JobRegistry::new();
    let kind = JobKind::new(110)?;
    let version = JobPayloadSchemaVersion::new(1)?;
    registry.register(JobDescriptor {
        kind,
        payload_versions: [version].into(),
        retry_policy: RetryPolicy {
            max_attempts: Some(3),
            base_delay_ms: 10,
            max_delay_ms: 100,
            jitter: JitterPolicy::Full,
            retryable_errors: [aequora_authority::jobs::ErrorClass::ProviderTransient].into(),
        },
        attempt_timeout_ms: 60_000,
        concurrency_class: ConcurrencyClass::DatabaseLight,
        required_capabilities: std::collections::BTreeSet::new(),
        requires_external_idempotency: true,
    })?;
    let registry = Arc::new(registry);
    for class in [
        PromotionClass::LosslessContinuation,
        PromotionClass::PotentialDataLoss,
    ] {
        let current = backend
            .load_authority_state()
            .await?
            .ok_or("missing current authority")?;
        let approval = approval_for(
            current,
            class,
            class == PromotionClass::LosslessContinuation,
        );
        let request = PromotionAdminRequest {
            approval,
            activated_at_unix_ms: approval.plan.request.created_at_unix_ms + 1,
            control_tenant: TenantId::new(),
            job_kind: kind,
            job_version: version,
            retention_class: 1,
        };
        verify_admin_promotion(backend, witness, request, registry.clone()).await?;
    }
    Ok(())
}

async fn verify_admin_promotion(
    backend: &SqlxPostgresBackend,
    witness: &sqlx::PgPool,
    request: PromotionAdminRequest,
    registry: Arc<JobRegistry>,
) -> TestResult {
    let authority = AuthorityController::new(
        request.approval.plan.current,
        AuthorityPromotionPolicy::default(),
    )
    .authorize_write()?;
    let store = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(Handle::current()),
        )
        .with_job_registry(registry.clone()),
    );
    let jobs = PostgresJobStore::new(backend.pool().clone(), authority, registry.clone());
    let id = AdminOperationId::from_uuid(request.approval.operation_id.as_uuid());
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let actor = promotion_actor(now);
    let job = submit_reviewed_promotion(&store, request, &actor, now).await?;
    let host = ProviderPromotionHost(SimulatedPromotionHost {
        invalid_fence: false,
        invalid_candidate: false,
        invalid_switch: false,
    });
    assert!(
        store
            .resume_reviewed_promotion(id, witness, &host)
            .await
            .is_err()
    );
    let claim = jobs
        .claim_ready(ClaimRequest {
            worker_id: WorkerId::new(),
            supported_kinds: [request.job_kind].into(),
            capabilities: std::collections::BTreeSet::new(),
            allowed_regions: std::collections::BTreeSet::new(),
            now_unix_ms: 0,
            lease_duration_ms: if request.approval.plan.request.class
                == PromotionClass::PotentialDataLoss
            {
                2_000
            } else {
                60_000
            },
            limit: 1,
        })
        .await?
        .remove(0);
    assert_eq!(claim.job.job_id, job);
    let update = FencedUpdate {
        job_id: job,
        worker_id: claim.lease.worker_id,
        fencing_token: claim.lease.fencing_token,
        expected_state: JobState::Running,
        now_unix_ms: 0,
    };
    store.start_reviewed_promotion(update).await?;
    let serving = store.resume_reviewed_promotion(id, witness, &host).await?;
    assert_eq!(
        store.resume_reviewed_promotion(id, witness, &host).await?,
        serving
    );
    let new_context =
        AuthorityController::new(serving, AuthorityPromotionPolicy::default()).authorize_write()?;
    let new_store = Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            new_context,
            Runtime(Handle::current()),
        )
        .with_job_registry(registry.clone()),
    );
    let new_jobs = PostgresJobStore::new(backend.pool().clone(), new_context, registry);
    if request.approval.plan.request.class == PromotionClass::PotentialDataLoss {
        let recover = new_store.clone();
        let principal = actor.clone();
        tokio::task::spawn_blocking(move || {
            recover.recover_postgres_completion(id, &principal, now)
        })
        .await??;
        recover_promotion_job(&new_store, &new_jobs, request, job, &actor, now).await?;
    } else {
        new_store.finish_reviewed_promotion_job(update).await?;
    }
    assert_eq!(
        new_jobs.status(job, request.control_tenant).await?.state,
        JobState::Completed
    );
    verify_admin_completion_replay(new_store, id, actor, now).await
}

async fn verify_admin_completion_replay(
    new_store: Arc<PostgresAdminStore<Runtime>>,
    id: AdminOperationId,
    actor: AdminPrincipal,
    now: u64,
) -> TestResult {
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            new_store
                .recover_postgres_completion(id, &actor, now)?
                .status,
            AdminOperationStatus::Completed
        );
        assert_eq!(
            new_store
                .recover_postgres_completion(id, &actor, now)?
                .status,
            AdminOperationStatus::Completed
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

fn promotion_actor(now: u64) -> AdminPrincipal {
    AdminPrincipal {
        principal_id: "global-promotion-admin".into(),
        tenant_scope: None,
        permissions: [
            PermissionId::AuthorityPromote,
            PermissionId::AuthorityForcePromote,
            PermissionId::JobsReconcile,
        ]
        .into(),
        assurance: AssuranceLevel::HardwareBacked,
        authenticated_at_unix_ms: now,
        expires_at_unix_ms: now + 60_000,
        break_glass_session_id: None,
    }
}

async fn submit_reviewed_promotion(
    store: &Arc<PostgresAdminStore<Runtime>>,
    request: PromotionAdminRequest,
    actor: &AdminPrincipal,
    now: u64,
) -> TestResult<aequora_types::JobId> {
    let submit = store.clone();
    let principal = actor.clone();
    let id = AdminOperationId::from_uuid(request.approval.operation_id.as_uuid());
    Ok(tokio::task::spawn_blocking(move || {
        let mut reviewer = principal.clone();
        reviewer.principal_id = "independent-promotion-reviewer".into();
        let target = submit.reviewed_promotion_target(request)?;
        let command = if request.approval.plan.request.class == PromotionClass::LosslessContinuation
        {
            AdminCommand::PromoteAuthority { target }
        } else {
            AdminCommand::ForcePromoteAuthority { target }
        };
        let service = AdminService::new(submit.clone(), submit.clone(), submit.clone());
        let plan = service.plan(&principal, &command, now)?;
        let action = AdminAction {
            admin_operation_id: id,
            actor: principal,
            reason: AdminReasonCode::IncidentResponse,
            reason_note: Some("reviewed authority promotion".into()),
            command,
            plan: Some(PlanReference {
                plan_id: plan.plan_id,
                action_digest: plan.action_digest,
            }),
        };
        assert_eq!(
            service.submit(action, now)?.status,
            AdminOperationStatus::AwaitingApproval
        );
        let accepted = service.approve(id, &reviewer, now)?;
        assert_eq!(accepted.status, AdminOperationStatus::Executing);
        accepted.job_id.ok_or(AdminError::StoreContract)
    })
    .await??)
}

async fn recover_promotion_job(
    admin: &Arc<PostgresAdminStore<Runtime>>,
    jobs: &PostgresJobStore,
    request: PromotionAdminRequest,
    job: aequora_types::JobId,
    actor: &AdminPrincipal,
    now: u64,
) -> TestResult {
    tokio::time::sleep(Duration::from_millis(2_100)).await;
    let claim_request = ClaimRequest {
        worker_id: WorkerId::new(),
        supported_kinds: [request.job_kind].into(),
        capabilities: std::collections::BTreeSet::new(),
        allowed_regions: std::collections::BTreeSet::new(),
        now_unix_ms: 0,
        lease_duration_ms: 60_000,
        limit: 1,
    };
    assert_eq!(jobs.claim_ready(claim_request.clone()).await?, []);
    assert_eq!(
        jobs.status(job, request.control_tenant).await?.state,
        JobState::Quarantined
    );
    let admin = admin.clone();
    let actor = actor.clone();
    let recover = admin.clone();
    tokio::task::spawn_blocking(move || {
        let target = recover.job_reconciliation_target(request.control_tenant, job)?;
        let service = AdminService::new(recover.clone(), recover.clone(), recover);
        let result = service.submit(
            AdminAction {
                admin_operation_id: AdminOperationId::new(),
                actor,
                reason: AdminReasonCode::IncidentResponse,
                reason_note: Some("verified promotion receipt recovery".into()),
                command: AdminCommand::ReconcileJob {
                    target,
                    job_id: job,
                },
                plan: None,
            },
            now,
        )?;
        assert_eq!(result.status, AdminOperationStatus::Completed);
        Ok::<_, AdminError>(())
    })
    .await??;
    let claim = jobs.claim_ready(claim_request).await?.remove(0);
    assert_eq!(claim.job.job_id, job);
    admin
        .finish_reviewed_promotion_job(FencedUpdate {
            job_id: job,
            worker_id: claim.lease.worker_id,
            fencing_token: claim.lease.fencing_token,
            expected_state: JobState::Running,
            now_unix_ms: 0,
        })
        .await?;
    Ok(())
}
