#[path = "support/job_admin_cases.rs"]
mod job_admin_cases;
#[path = "support/provider_cases.rs"]
mod provider_cases;

use aequora_authority::{
    AuthorityCommitContext, AuthorityController, AuthorityPromotionPolicy, AuthorityRole,
    AuthorityRuntimeMode, AuthorityState,
    jobs::{
        ClaimRequest, ClaimedJob, ConcurrencyClass, DependencyCondition, ErrorClass, FencedUpdate,
        JitterPolicy, JobCheckpoint, JobDependency, JobDescriptor, JobEpochPolicy,
        JobExecutionRegionPolicy, JobGovernanceMetadata, JobKind, JobPayloadRef,
        JobPayloadSchemaVersion, JobRecord, JobRegistry, JobRunOutcome, JobState, JobStore,
        JobStoreError, MissedOccurrencePolicy, NewJob, RecurringSchedule, RetryPolicy, ScheduleId,
        ScheduleRule, WorkerId, WorkflowId,
    },
    side_effects::{
        AmbiguousRecoveryPolicy, ExternalIdempotencyKey, ExternalOutcome, ExternalOutcomeKind,
        SideEffectExecution, SideEffectExecutionState, SideEffectIntent, SideEffectIntentId,
        SideEffectIntentWrite, SideEffectKind, SideEffectPayload, SideEffectStore,
        SideEffectStoreError,
    },
    workflow::{
        WorkflowAction, WorkflowCheckpoint, WorkflowError, WorkflowEvent, WorkflowKind,
        WorkflowRecord, WorkflowState, WorkflowStore, WorkflowStoreError, WorkflowTransition,
        WorkflowVersion,
    },
};
use aequora_protocol::ChangeKind;
use aequora_store::{CommitOperation, CommitOutcome};
use aequora_store_postgres::{
    PostgresBackend, PostgresCommitHook, PostgresCommitHookError, PostgresCommitHookOutcome,
    SqlxPostgresBackend,
    job_store::PostgresJobStore,
    schedule_store::PostgresScheduleStore,
    side_effect_store::{PostgresSideEffectStore, PostgresSideEffectWriter},
    workflow_store::PostgresWorkflowStore,
};
use aequora_types::{
    ActorId, AuthorityEpoch, AuthorityId, AuthorityInstanceId, CorrelationId, DeviceId, EntityId,
    EntityRef, EntityType, EntityVersion, EventId, HybridTimestamp, JobId, LineageContext,
    LineageRef, NodeId, OperationId, SyncScopeId, TenantId, scheduler::WorkClass,
};
use std::{collections::BTreeSet, sync::Arc};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

#[tokio::test]
async fn native_job_store_preserves_atomicity_dependencies_and_leases() -> TestResult {
    let Ok(url) = std::env::var("AEQUORA_TEST_POSTGRES_RUNTIME_URL") else {
        eprintln!("skipped: AEQUORA_TEST_POSTGRES_RUNTIME_URL is unset");
        return Ok(());
    };
    let backend = SqlxPostgresBackend::connect(&url, 5).await?;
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
    let context =
        AuthorityController::new(state, AuthorityPromotionPolicy::default()).authorize_write()?;
    let registry = job_registry(1)?;
    let store = Arc::new(PostgresJobStore::new(
        backend.pool().clone(),
        context,
        registry,
    ));
    verify_artifact_store(&backend).await?;
    job_admin_cases::verify(&backend, &store, context).await?;
    job_admin_cases::verify_tenant_claims(&backend, &store, context).await?;
    job_admin_cases::verify_snapshot_build_job(&backend, &store, context).await?;
    job_admin_cases::verify_integrity_scan_job(&backend, &store, context).await?;
    Box::pin(job_admin_cases::verify_reviewed_governance_work(
        &backend, &store, context,
    ))
    .await?;
    job_admin_cases::verify_region_job_drain(&backend, &store, context).await?;
    verify_transactions_and_dependencies(&backend, &store, context.epoch).await?;
    verify_claim_and_reclaim(&backend, &store, context.epoch).await?;
    verify_mixed_version_claims(&backend, &store, context).await?;
    verify_recurring_schedules(&backend, &store, context.epoch).await?;
    verify_atomic_workflow(&store, context.epoch).await?;
    verify_side_effect_intent(&backend, &store, context).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable Neon pooled and direct endpoints"]
async fn neon_fenced_incident_custody_and_purge_are_real() -> TestResult {
    let pooled = std::env::var("AEQUORA_TEST_NEON_POOLED_URL")?;
    let direct = std::env::var("AEQUORA_TEST_NEON_DIRECT_URL")?;
    let backend = SqlxPostgresBackend::connect_neon(&pooled, &direct, 5).await?;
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
    let context =
        AuthorityController::new(state, AuthorityPromotionPolicy::default()).authorize_write()?;
    let store = PostgresJobStore::new(backend.pool().clone(), context, job_registry(1)?);
    // A remote drill can require several minutes of reviewed work before both
    // replicas are registered. Choose the artifact's lifetime before staging.
    // The provider still enforces expiry and the purge waits for database time.
    let retention_ms = match std::env::var("AEQUORA_TEST_NEON_RETENTION_MS") {
        Err(std::env::VarError::NotPresent) => 180_000,
        value => value?.parse::<u64>()?,
    };
    if !(180_000..=600_000).contains(&retention_ms) {
        return Err("expected a Neon test retention period of 180000 to 600000 ms".into());
    }
    job_admin_cases::verify_fenced_incident_custody(&backend, &store, context, retention_ms).await
}

async fn verify_artifact_store(backend: &SqlxPostgresBackend) -> TestResult {
    use aequora_adapter_sdk::object::ObjectStore;
    use aequora_store_postgres::object_store::PostgresObjectStore;
    let pool = backend.pool();
    PostgresObjectStore::install(pool).await?;
    let objects = PostgresObjectStore::new(pool.clone(), TenantId::new().to_string(), 32, 8)?;
    let other = PostgresObjectStore::new(pool.clone(), TenantId::new().to_string(), 32, 8)?;
    let bytes = b"protected artifact";
    let digest = *blake3::hash(bytes).as_bytes();
    objects.put_immutable("archive/one", bytes, digest).await?;
    objects.put_immutable("archive/one", bytes, digest).await?;
    assert!(
        objects
            .put_immutable("archive/one", b"other", *blake3::hash(b"other").as_bytes())
            .await
            .is_err()
    );
    assert!(
        objects
            .put_immutable("archive/two", bytes, [0; 32])
            .await
            .is_err()
    );
    assert_eq!(objects.get_range("archive/one", 10, 8).await?, b"artifact");
    assert!(objects.get_range("archive/one", 15, 8).await.is_err());
    assert_eq!(
        objects
            .head("archive/one")
            .await?
            .ok_or("missing artifact")?
            .digest,
        digest
    );
    assert_eq!(
        objects.list_prefix("archive/", 1).await?,
        vec!["archive/one"]
    );
    assert!(other.head("archive/one").await?.is_none());
    other.delete("archive/one").await?;
    assert!(objects.head("archive/one").await?.is_some());
    objects.delete("archive/one").await?;
    assert!(objects.head("archive/one").await?.is_none());
    Ok(())
}

async fn verify_recurring_schedules(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    epoch: AuthorityEpoch,
) -> TestResult {
    let store = PostgresScheduleStore::new(jobs.clone());
    let tenant = TenantId::new();
    let schedule = RecurringSchedule {
        tenant_id: tenant,
        schedule_id: ScheduleId::new(),
        kind: JobKind::new(1)?,
        payload_schema_version: JobPayloadSchemaVersion::new(1)?,
        rule: ScheduleRule {
            interval_ms: 600_000,
            timezone_id: "UTC".to_owned(),
            missed: MissedOccurrencePolicy::RunAll { maximum: 2 },
        },
        enabled: true,
    };
    let now: i64 =
        sqlx::query_scalar("SELECT floor(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(backend.pool())
            .await?;
    let first = u64::try_from(now)? - 900_000;
    store.register(schedule.clone(), first).await?;
    let first_observation = store.due(1).await?.remove(0);
    assert_eq!(
        first_observation.scheduled_instants(),
        &[first, first + 600_000]
    );
    assert_eq!(
        store
            .set_enabled(TenantId::new(), schedule.schedule_id, false)
            .await,
        Err(JobStoreError::NotFound)
    );
    store
        .set_enabled(tenant, schedule.schedule_id, false)
        .await?;
    store.register(schedule.clone(), first).await?;
    assert!(store.due(1).await?.is_empty());
    store
        .set_enabled(tenant, schedule.schedule_id, true)
        .await?;
    assert_eq!(
        store
            .materialize_due(1, |_, _| Err(JobStoreError::Unavailable))
            .await,
        Err(JobStoreError::Unavailable)
    );

    let a = new_job(tenant, epoch)?;
    let b = new_job(tenant, epoch)?;
    assert!(
        !store
            .materialize(&first_observation, vec![a.clone(), b.clone()])
            .await?
    );
    let due = store.due(1).await?.remove(0);
    assert_eq!(
        store.materialize(&due, vec![a.clone(), a.clone()]).await,
        Err(JobStoreError::Duplicate)
    );
    assert_eq!(
        jobs.status(a.job.job_id, tenant).await,
        Err(JobStoreError::NotFound)
    );
    let (left, right) = tokio::join!(
        store.materialize_due(1, |_, instant| {
            Ok(if instant == first {
                a.clone()
            } else {
                b.clone()
            })
        }),
        store.materialize(&due, vec![a.clone(), b.clone()]),
    );
    assert_eq!(left? + usize::from(right?), 1);
    assert!(store.due(1).await?.is_empty());
    let ids: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT occurrence_id FROM aequora_runtime_schedule_occurrences
         WHERE schedule_id=$1 ORDER BY scheduled_ms",
    )
    .bind(schedule.schedule_id.as_uuid())
    .fetch_all(backend.pool())
    .await?;
    assert_eq!(
        ids,
        due.scheduled_instants()
            .iter()
            .map(|&instant| {
                aequora_authority::jobs::OccurrenceId::derive(schedule.schedule_id, instant)
                    .as_bytes()
                    .to_vec()
            })
            .collect::<Vec<_>>()
    );
    jobs.request_cancel(a.job.job_id, tenant).await?;
    jobs.request_cancel(b.job.job_id, tenant).await?;
    Ok(())
}

async fn verify_transactions_and_dependencies(
    backend: &SqlxPostgresBackend,
    store: &PostgresJobStore,
    epoch: AuthorityEpoch,
) -> TestResult {
    let tenant = TenantId::new();
    let rolled_back = new_job(tenant, epoch)?;
    let mut tx = backend.pool().begin().await?;
    store
        .insert_in_transaction(&mut tx, rolled_back.clone())
        .await?;
    tx.rollback().await?;
    assert_eq!(
        store.status(rolled_back.job.job_id, tenant).await,
        Err(JobStoreError::NotFound)
    );

    let parent = new_job(tenant, epoch)?;
    store.insert(parent.clone()).await?;
    let mut invalid = new_job(TenantId::new(), epoch)?;
    invalid.dependencies.push(JobDependency {
        job_id: invalid.job.job_id,
        depends_on_job_id: parent.job.job_id,
        condition: DependencyCondition::Completed,
    });
    let mut tx = backend.pool().begin().await?;
    assert!(
        store
            .insert_in_transaction(&mut tx, invalid.clone())
            .await
            .is_err()
    );
    tx.commit().await?;
    assert_eq!(
        store
            .status(invalid.job.job_id, invalid.job.tenant_id)
            .await,
        Err(JobStoreError::NotFound)
    );

    let mut child = new_job(tenant, epoch)?;
    child.dependencies.push(JobDependency {
        job_id: child.job.job_id,
        depends_on_job_id: parent.job.job_id,
        condition: DependencyCondition::Completed,
    });
    store.insert(child.clone()).await?;
    let worker = WorkerId::new();
    let first = store.claim_ready(claim_request(worker, 2)?).await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].job.job_id, parent.job.job_id);
    store
        .finish(update(&first[0]), JobRunOutcome::Completed { result: None })
        .await?;
    let second = store.claim_ready(claim_request(worker, 2)?).await?;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].job.job_id, child.job.job_id);
    store
        .finish(
            update(&second[0]),
            JobRunOutcome::Completed { result: None },
        )
        .await?;
    Ok(())
}

async fn verify_claim_and_reclaim(
    backend: &SqlxPostgresBackend,
    store: &PostgresJobStore,
    epoch: AuthorityEpoch,
) -> TestResult {
    let tenant = TenantId::new();
    let job = new_job(tenant, epoch)?;
    store.insert(job.clone()).await?;
    assert_eq!(
        store.insert(job.clone()).await,
        Err(JobStoreError::Duplicate)
    );
    assert_eq!(
        store.status(job.job.job_id, TenantId::new()).await,
        Err(JobStoreError::NotFound)
    );

    let (left, right) = tokio::join!(
        store.claim_ready(claim_request(WorkerId::new(), 1)?),
        store.claim_ready(claim_request(WorkerId::new(), 1)?),
    );
    let mut claims = left?;
    claims.extend(right?);
    assert_eq!(claims.len(), 1);
    let first = &claims[0];
    assert_eq!(first.job.job_id, job.job.job_id);
    let checkpoint = JobCheckpoint {
        bytes: vec![1, 2],
        completed_units: 1,
        total_units: Some(2),
    };
    store.checkpoint(update(first), checkpoint.clone()).await?;
    sqlx::query("UPDATE aequora_runtime_jobs SET lease_expires_ms=0 WHERE job_id=$1")
        .bind(job.job.job_id.as_uuid())
        .execute(backend.pool())
        .await?;
    assert_eq!(
        store.checkpoint(update(first), checkpoint.clone()).await,
        Err(JobStoreError::LeaseLost)
    );
    await_job_unlock(backend, job.job.job_id).await?;

    let second = store
        .claim_ready(claim_request(first.lease.worker_id, 1)?)
        .await?;
    assert_eq!(second.len(), 1);
    assert!(second[0].lease.fencing_token > first.lease.fencing_token);
    assert_eq!(second[0].job.checkpoint, Some(checkpoint));
    assert_eq!(
        store
            .finish(update(first), JobRunOutcome::Completed { result: None })
            .await,
        Err(JobStoreError::StaleFence),
    );
    let result = JobPayloadRef::Inline(vec![4]);
    store
        .finish(
            update(&second[0]),
            JobRunOutcome::Completed {
                result: Some(result.clone()),
            },
        )
        .await?;
    let status = store.status(job.job.job_id, tenant).await?;
    assert_eq!(status.attempt_count, 2);
    assert_eq!(status.result, Some(result));
    Ok(())
}

async fn verify_mixed_version_claims(
    backend: &SqlxPostgresBackend,
    old_store: &PostgresJobStore,
    context: AuthorityCommitContext,
) -> TestResult {
    let new_store = PostgresJobStore::new(backend.pool().clone(), context, job_registry(2)?);
    let tenant = TenantId::new();
    let mut newer = new_job(tenant, context.epoch)?;
    newer.job.payload_schema_version = JobPayloadSchemaVersion::new(2)?;
    new_store.insert(newer.clone()).await?;
    let older = new_job(tenant, context.epoch)?;
    old_store.insert(older.clone()).await?;

    for (store, expected) in [
        (old_store, older.job.job_id),
        (&new_store, newer.job.job_id),
    ] {
        let claims = store
            .claim_ready(claim_request(WorkerId::new(), 2)?)
            .await?;
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].job.job_id, expected);
        store
            .finish(
                update(&claims[0]),
                JobRunOutcome::Completed { result: None },
            )
            .await?;
    }
    Ok(())
}

fn job_registry(version: u16) -> TestResult<Arc<JobRegistry>> {
    let mut registry = JobRegistry::new();
    let descriptor = JobDescriptor {
        kind: JobKind::new(1)?,
        payload_versions: [JobPayloadSchemaVersion::new(version)?].into(),
        retry_policy: RetryPolicy {
            max_attempts: Some(3),
            base_delay_ms: 5,
            max_delay_ms: 1_000,
            jitter: JitterPolicy::Full,
            retryable_errors: [ErrorClass::InfrastructureTransient].into(),
        },
        attempt_timeout_ms: 30_000,
        concurrency_class: ConcurrencyClass::DatabaseLight,
        required_capabilities: BTreeSet::new(),
        requires_external_idempotency: false,
    };
    aequora_store_postgres::maintenance_workers::register_maintenance_jobs(
        &mut registry,
        descriptor.clone(),
        JobDescriptor {
            kind: JobKind::new(3)?,
            ..descriptor.clone()
        },
    )?;
    registry.register(JobDescriptor {
        kind: JobKind::new(2)?,
        requires_external_idempotency: true,
        ..descriptor.clone()
    })?;
    aequora_store_postgres::admin_store::register_reviewed_governance_jobs(
        &mut registry,
        JobDescriptor {
            kind: JobKind::new(4)?,
            ..descriptor.clone()
        },
        JobDescriptor {
            kind: JobKind::new(5)?,
            requires_external_idempotency: true,
            retry_policy: RetryPolicy {
                retryable_errors: [ErrorClass::ProviderTransient].into(),
                ..descriptor.retry_policy.clone()
            },
            ..descriptor
        },
    )?;
    Ok(Arc::new(registry))
}

fn new_job(tenant: TenantId, epoch: AuthorityEpoch) -> TestResult<NewJob> {
    let payload = JobPayloadRef::Inline(vec![1]);
    Ok(NewJob {
        job: JobRecord {
            job_id: JobId::new(),
            tenant_id: tenant,
            kind: JobKind::new(1)?,
            state: JobState::Ready,
            priority: WorkClass::Normal,
            payload_schema_version: JobPayloadSchemaVersion::new(1)?,
            payload_digest: payload.digest(),
            payload,
            checkpoint: None,
            workflow_id: None,
            lineage: LineageContext::root(),
            attempt_count: 0,
            next_run_at_unix_ms: None,
            deadline_unix_ms: None,
            created_at_unix_ms: 1,
            updated_at_unix_ms: 1,
            created_under_epoch: Some(epoch),
            epoch_policy: JobEpochPolicy::Reconcile,
            region_policy: JobExecutionRegionPolicy::AuthorityOnly,
            governance: JobGovernanceMetadata {
                retention_class: 1,
                contains_personal_data: false,
                legal_hold_eligible: true,
                subject_references: Vec::new(),
                artifact_references: Vec::new(),
            },
        },
        dependencies: Vec::new(),
        required_capabilities: BTreeSet::new(),
    })
}

fn claim_request(worker_id: WorkerId, limit: usize) -> TestResult<ClaimRequest> {
    Ok(ClaimRequest {
        worker_id,
        supported_kinds: [JobKind::new(1)?].into(),
        capabilities: BTreeSet::new(),
        allowed_regions: BTreeSet::new(),
        now_unix_ms: 0,
        lease_duration_ms: 60_000,
        limit,
    })
}

fn update(claim: &ClaimedJob) -> FencedUpdate {
    FencedUpdate {
        job_id: claim.job.job_id,
        worker_id: claim.lease.worker_id,
        fencing_token: claim.lease.fencing_token,
        expected_state: JobState::Running,
        now_unix_ms: 0,
    }
}

async fn await_job_unlock(backend: &SqlxPostgresBackend, job: JobId) -> TestResult {
    // SQLx defers rollback of rejected updates. Wait for the row lock before a SKIP LOCKED poll.
    sqlx::query("SELECT job_id FROM aequora_runtime_jobs WHERE job_id=$1 FOR NO KEY UPDATE")
        .bind(job.as_uuid())
        .fetch_one(backend.pool())
        .await?;
    Ok(())
}

async fn verify_atomic_workflow(jobs: &Arc<PostgresJobStore>, epoch: AuthorityEpoch) -> TestResult {
    let store = PostgresWorkflowStore::new(jobs.clone());
    let tenant = TenantId::new();
    let workflow = WorkflowRecord {
        workflow_id: WorkflowId::new(),
        tenant_id: tenant,
        kind: WorkflowKind::new(1)?,
        version: WorkflowVersion::new(1)?,
        state: WorkflowState::Running,
        checkpoint: WorkflowCheckpoint {
            phase: 0,
            state_bytes: Vec::new(),
            completed_steps: BTreeSet::new(),
            scheduled_compensations: BTreeSet::new(),
        },
        correlation_id: CorrelationId::new(),
        row_version: 1,
        child_count: 0,
        created_at_unix_ms: 1,
        updated_at_unix_ms: 1,
    };
    store.create(workflow.clone()).await?;
    let mut child = new_job(tenant, epoch)?;
    child.job.workflow_id = Some(workflow.workflow_id);
    child.job.lineage.correlation_id = workflow.correlation_id;
    let transition = WorkflowTransition {
        expected_row_version: 1,
        next_state: WorkflowState::Waiting,
        checkpoint: workflow.checkpoint.clone(),
        actions: [1, 2]
            .into_iter()
            .map(|step| WorkflowAction::ScheduleJob {
                step,
                kind: child.job.kind,
                payload: vec![1],
            })
            .collect(),
    };
    assert!(
        store
            .apply_with_jobs(
                workflow.workflow_id,
                tenant,
                WorkflowEvent::Started,
                transition.clone(),
                vec![child.clone(), child.clone()]
            )
            .await
            .is_err()
    );
    assert_eq!(store.load(workflow.workflow_id, tenant).await?, workflow);
    assert_eq!(
        jobs.status(child.job.job_id, tenant).await,
        Err(JobStoreError::NotFound)
    );
    let mut second = child.clone();
    second.job.job_id = JobId::new();
    let updated = store
        .apply_with_jobs(
            workflow.workflow_id,
            tenant,
            WorkflowEvent::Started,
            transition.clone(),
            vec![child.clone(), second.clone()],
        )
        .await?;
    assert_eq!(updated.row_version, 2);
    assert_eq!(updated.child_count, 2);
    assert_eq!(
        jobs.status(child.job.job_id, tenant).await?.state,
        JobState::Ready
    );
    assert_eq!(
        jobs.status(second.job.job_id, tenant).await?.state,
        JobState::Ready
    );
    assert_eq!(
        store
            .apply_with_jobs(
                workflow.workflow_id,
                tenant,
                WorkflowEvent::Started,
                transition,
                vec![child.clone(), second.clone()]
            )
            .await,
        Err(WorkflowStoreError::StaleVersion)
    );
    jobs.request_cancel(child.job.job_id, tenant).await?;
    jobs.request_cancel(second.job.job_id, tenant).await?;
    verify_timer_delivery(&store, jobs, updated, child).await?;
    Ok(())
}

async fn verify_timer_delivery(
    store: &PostgresWorkflowStore,
    jobs: &PostgresJobStore,
    workflow: WorkflowRecord,
    mut timer: NewJob,
) -> TestResult {
    let id = workflow.workflow_id;
    let tenant = workflow.tenant_id;
    let event = WorkflowEvent::ExternalResult {
        kind: 1,
        payload: vec![3],
    };
    let delivery = OperationId::new();
    let due_at = workflow.updated_at_unix_ms;
    timer.job.job_id = JobId::new();
    timer.job.kind = JobKind::new(3)?;
    timer.job.state = JobState::Pending;
    timer.job.next_run_at_unix_ms = Some(due_at);
    let transition = WorkflowTransition {
        expected_row_version: workflow.row_version,
        next_state: WorkflowState::Waiting,
        checkpoint: workflow.checkpoint.clone(),
        actions: vec![WorkflowAction::WaitUntil { unix_ms: due_at }],
    };
    let mut early = timer.clone();
    early.job.next_run_at_unix_ms = Some(due_at - 1);
    assert!(
        store
            .apply_event_once(id, tenant, delivery, event.clone(), |_, _| {
                Ok((transition.clone(), vec![early]))
            })
            .await
            .is_err()
    );
    assert_eq!(store.load(id, tenant).await?, workflow);
    assert_eq!(
        jobs.status(timer.job.job_id, tenant).await,
        Err(JobStoreError::NotFound)
    );
    let prepare = |current: &WorkflowRecord, _: &WorkflowEvent| {
        assert_eq!(current, &workflow);
        Ok((transition.clone(), vec![timer.clone()]))
    };
    let (left, right) = tokio::join!(
        store.apply_event_once(id, tenant, delivery, event.clone(), prepare),
        store.apply_event_once(id, tenant, delivery, event.clone(), prepare)
    );
    let updated = left?;
    assert_eq!(updated, right?);
    assert_eq!(updated.child_count, workflow.child_count + 1);
    assert_eq!(
        jobs.status(timer.job.job_id, tenant).await?.state,
        JobState::Pending
    );
    verify_completed_timer(store, jobs, &updated, &timer).await?;
    assert_eq!(
        store
            .apply_event_once(id, tenant, delivery, event, |_, _| panic!(
                "replanned committed delivery"
            ))
            .await?,
        updated
    );
    assert!(
        store
            .apply_event_once(id, tenant, delivery, WorkflowEvent::Started, |_, _| {
                panic!("replanned a mismatched event")
            })
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_completed_timer(
    store: &PostgresWorkflowStore,
    jobs: &PostgresJobStore,
    armed: &WorkflowRecord,
    timer: &NewJob,
) -> TestResult {
    let tenant = armed.tenant_id;
    let id = timer.job.job_id;
    assert_eq!(store.ready_timer_jobs(tenant, None, 1).await?, Vec::new());
    assert!(
        store
            .apply_event_once(
                armed.workflow_id,
                tenant,
                OperationId::new(),
                WorkflowEvent::TimerFired { timer_id: 1 },
                |_, _| panic!("timer event without durable proof"),
            )
            .await
            .is_err()
    );
    assert!(
        store
            .deliver_completed_timer(tenant, id, |_, _, _| panic!("incomplete timer"))
            .await
            .is_err()
    );
    assert_eq!(
        store
            .deliver_completed_timer(TenantId::new(), id, |_, _, _| panic!("foreign timer"))
            .await,
        Err(WorkflowStoreError::NotFound)
    );
    let mut claim = claim_request(WorkerId::new(), 1)?;
    claim.supported_kinds = [timer.job.kind].into();
    let claims = jobs.claim_ready(claim).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.job_id, id);
    jobs.finish(
        update(&claims[0]),
        JobRunOutcome::Completed { result: None },
    )
    .await?;
    let page = store.ready_timer_jobs(tenant, None, 1).await?;
    let [ready] = page.as_slice() else {
        panic!("expected exactly one completed timer, got {page:?}");
    };
    assert_eq!(ready.job_id, id);
    assert_eq!(
        store.ready_timer_jobs(tenant, Some(*ready), 1).await?,
        Vec::new()
    );
    assert_eq!(
        store.ready_timer_jobs(TenantId::new(), None, 1).await?,
        Vec::new()
    );
    assert!(
        store
            .ready_timer_jobs(TenantId::new(), Some(*ready), 1)
            .await
            .is_err()
    );
    assert!(store.ready_timer_jobs(tenant, None, 65).await.is_err());
    verify_timer_page_retry(store, tenant, id).await?;
    let plan = |current: &WorkflowRecord, armed_version, event: &WorkflowEvent| {
        assert_eq!(current, armed);
        assert_eq!(armed_version, armed.row_version);
        assert_eq!(*event, WorkflowEvent::TimerFired { timer_id: 1 });
        Ok((
            WorkflowTransition {
                expected_row_version: current.row_version,
                next_state: WorkflowState::Running,
                checkpoint: current.checkpoint.clone(),
                actions: Vec::new(),
            },
            Vec::new(),
        ))
    };
    let (left, right) = tokio::join!(
        store.deliver_completed_timer(tenant, id, plan),
        store.deliver_completed_timer(tenant, id, plan)
    );
    let delivered = left?;
    assert_eq!(delivered, right?);
    assert_eq!(delivered.row_version, armed.row_version + 1);
    assert_eq!(store.ready_timer_jobs(tenant, None, 1).await?, Vec::new());
    assert_eq!(
        store
            .deliver_completed_timer(tenant, id, |_, _, _| panic!("replayed timer"))
            .await?,
        delivered
    );
    Ok(())
}

async fn verify_timer_page_retry(
    store: &PostgresWorkflowStore,
    tenant: TenantId,
    id: JobId,
) -> TestResult {
    let delivery = store
        .deliver_ready_timer_page(tenant, None, 1, |_, _, _, _| {
            Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent))
        })
        .await?;
    let [attempt] = delivery.as_slice() else {
        panic!("expected one attempted timer");
    };
    assert_eq!(attempt.timer.job_id, id);
    assert_eq!(
        attempt.result,
        Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent))
    );
    assert_eq!(
        store.ready_timer_jobs(tenant, None, 1).await?,
        [attempt.timer]
    );
    Ok(())
}

async fn verify_side_effect_intent(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = PostgresSideEffectStore::new(jobs.clone());
    let tenant = TenantId::new();
    let op = OperationId::new();
    let payload = SideEffectPayload {
        schema_version: 1,
        bytes: b"notice".to_vec(),
        secret_references: Vec::new(),
    };
    let id = SideEffectIntentId::derive(op, b"notice");
    let intent = SideEffectIntent {
        intent_id: id,
        operation_id: op,
        tenant_id: tenant,
        kind: SideEffectKind::new(1)?,
        idempotency_key: ExternalIdempotencyKey::from_intent(id),
        payload_digest: payload.digest(),
        payload,
        ambiguity_policy: AmbiguousRecoveryPolicy::ManualReview,
        correlation_id: CorrelationId::new(),
        workflow_id: None,
        created_at_unix_ms: 1,
        retention_class: 1,
        contains_personal_data: false,
    };
    let mut tx = backend.pool().begin().await?;
    PostgresSideEffectWriter::new(jobs, &mut tx)
        .write_intent(intent.clone())
        .await?;
    assert!(tx.commit().await.is_err());
    assert_eq!(
        store.load_intent(id, tenant).await,
        Err(SideEffectStoreError::NotFound)
    );

    let mut tx = backend.pool().begin().await?;
    let mut writer = PostgresSideEffectWriter::new(jobs, &mut tx);
    writer.write_intent(intent.clone()).await?;
    writer.write_intent(intent.clone()).await?;
    let commit = effect_commit(authority, &intent)?;
    SqlxPostgresBackend::publish_in_transaction(&mut tx, &commit, &commit.payload).await?;
    tx.commit().await?;
    assert_eq!(store.load_intent(id, tenant).await?, intent);
    assert_eq!(
        store.load_intent(id, TenantId::new()).await,
        Err(SideEffectStoreError::NotFound)
    );
    let late_id = SideEffectIntentId::derive(op, b"late");
    let late = SideEffectIntent {
        intent_id: late_id,
        idempotency_key: ExternalIdempotencyKey::from_intent(late_id),
        ..intent.clone()
    };
    let mut later = backend.pool().begin().await?;
    PostgresSideEffectWriter::new(jobs, &mut later)
        .write_intent(late)
        .await?;
    assert!(later.commit().await.is_err());
    assert_eq!(
        store.load_intent(late_id, tenant).await,
        Err(SideEffectStoreError::NotFound)
    );
    verify_typed_commit_hook(backend, &store, authority, &intent).await?;

    let mut job = new_job(tenant, authority.epoch)?;
    job.job.kind = JobKind::new(2)?;
    job.job.lineage = LineageContext {
        correlation_id: intent.correlation_id,
        caused_by: Some(LineageRef::Operation(op)),
    };
    assert!(store.materialize_job(id, tenant, job.clone()).await?);
    assert!(!store.materialize_job(id, tenant, job.clone()).await?);
    verify_side_effect_execution(backend, jobs, &intent, job).await?;
    provider_cases::verify(backend, jobs, authority, &intent).await
}

struct TypedIntentHook(Vec<SideEffectIntent>);

#[async_trait::async_trait]
impl PostgresCommitHook for TypedIntentHook {
    async fn apply(
        &self,
        _tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        commit: &CommitOperation,
    ) -> Result<PostgresCommitHookOutcome, PostgresCommitHookError> {
        Ok(PostgresCommitHookOutcome::new(commit.payload.clone())
            .with_typed_side_effect_intents(self.0.clone()))
    }
}

async fn verify_typed_commit_hook(
    backend: &SqlxPostgresBackend,
    store: &PostgresSideEffectStore,
    authority: AuthorityCommitContext,
    template: &SideEffectIntent,
) -> TestResult {
    let operation_id = OperationId::new();
    let intent_id = SideEffectIntentId::derive(operation_id, b"normal-commit");
    let intent = SideEffectIntent {
        intent_id,
        operation_id,
        idempotency_key: ExternalIdempotencyKey::from_intent(intent_id),
        ..template.clone()
    };
    let commit = effect_commit(authority, &intent)?;
    let wrong = SideEffectIntent {
        correlation_id: CorrelationId::new(),
        ..intent.clone()
    };
    let rejecting = backend
        .clone()
        .with_commit_hook(TypedIntentHook(vec![intent.clone(), wrong]));
    assert!(rejecting.commit_operation(commit.clone()).await.is_err());
    assert!(
        backend
            .read_entity(intent.tenant_id, commit.entity)
            .await?
            .is_none()
    );
    assert_eq!(
        store.load_intent(intent_id, intent.tenant_id).await,
        Err(SideEffectStoreError::NotFound)
    );
    let accepting = backend
        .clone()
        .with_commit_hook(TypedIntentHook(vec![intent.clone()]));
    assert!(matches!(
        accepting.commit_operation(commit.clone()).await?,
        CommitOutcome::Applied(_)
    ));
    assert!(matches!(
        rejecting.commit_operation(commit).await?,
        CommitOutcome::Duplicate(_)
    ));
    assert_eq!(
        store.load_intent(intent_id, intent.tenant_id).await?,
        intent
    );
    Ok(())
}

fn effect_commit(
    authority: AuthorityCommitContext,
    intent: &SideEffectIntent,
) -> TestResult<CommitOperation> {
    let payload = b"domain state".to_vec();
    Ok(CommitOperation {
        authority: Some(authority),
        operation_id: intent.operation_id,
        event_id: EventId::new(),
        operation_lineage: LineageContext {
            correlation_id: intent.correlation_id,
            caused_by: None,
        },
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: 1,
        tenant_id: intent.tenant_id,
        scope_id: SyncScopeId::new(),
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
}

async fn verify_side_effect_execution(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    intent: &SideEffectIntent,
    job: NewJob,
) -> TestResult {
    let mut request = claim_request(WorkerId::new(), 1)?;
    request.supported_kinds = [job.job.kind].into();
    let claims = jobs.claim_ready(request.clone()).await?;
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job.job_id, job.job.job_id);
    let store = PostgresSideEffectStore::new(jobs.clone());
    let tenant = intent.tenant_id;
    let id = intent.intent_id;
    let executing = SideEffectExecution {
        intent_id: id,
        job_id: job.job.job_id,
        provider: "test-provider".to_owned(),
        state: SideEffectExecutionState::Executing,
        provider_reference: None,
        last_outcome: None,
        updated_at_unix_ms: 0,
    };
    assert_eq!(
        store
            .compare_and_set_execution(tenant, SideEffectExecutionState::Pending, executing.clone())
            .await,
        Err(SideEffectStoreError::StateConflict)
    );
    let store = store.with_worker_lease(update(&claims[0]));
    store
        .compare_and_set_execution(tenant, SideEffectExecutionState::Pending, executing.clone())
        .await?;
    sqlx::query("UPDATE aequora_runtime_jobs SET lease_expires_ms=0 WHERE job_id=$1")
        .bind(job.job.job_id.as_uuid())
        .execute(backend.pool())
        .await?;
    let finished = SideEffectExecution {
        state: SideEffectExecutionState::Confirmed,
        last_outcome: Some(ExternalOutcome {
            kind: ExternalOutcomeKind::ConfirmedSuccess,
            provider_reference: None,
            retry_after_ms: None,
            result_code: 1,
        }),
        ..executing
    };
    assert_eq!(
        store
            .compare_and_set_execution(tenant, SideEffectExecutionState::Executing, finished)
            .await,
        Err(SideEffectStoreError::StateConflict)
    );
    await_job_unlock(backend, job.job.job_id).await?;
    assert_eq!(jobs.claim_ready(request).await?, Vec::new());
    assert_eq!(
        jobs.status(job.job.job_id, tenant).await?.state,
        JobState::Quarantined
    );
    assert_eq!(
        store
            .execution(tenant, id)
            .await?
            .ok_or("execution missing")?
            .state,
        SideEffectExecutionState::Executing
    );
    Ok(())
}
