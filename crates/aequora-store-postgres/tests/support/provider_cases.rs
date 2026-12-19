use super::*;
use aequora_authority::{
    jobs::AdminAction,
    side_effects::{
        AuthoritativeOperationSink, AuthoritativeResultOperation, ProviderCapabilities,
        ProviderError, ReconciliationResult, SideEffectProvider,
    },
};
use aequora_store_postgres::side_effect_store::ProviderAttempt;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

struct Provider {
    key: ExternalIdempotencyKey,
    calls: AtomicUsize,
    lookups: AtomicUsize,
    lookup_policy: bool,
}

#[async_trait::async_trait]
impl SideEffectProvider for Provider {
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            supports_idempotency: !self.lookup_policy,
            supports_lookup: self.lookup_policy,
            supports_cancel: false,
        }
    }

    async fn execute(
        &self,
        intent: &SideEffectIntent,
        timeout: u64,
    ) -> Result<ExternalOutcome, ProviderError> {
        assert_eq!(intent.idempotency_key, self.key);
        assert!((1..=2_000).contains(&timeout));
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(ExternalOutcome {
                kind: ExternalOutcomeKind::Ambiguous,
                provider_reference: Some("receipt".to_owned()),
                retry_after_ms: None,
                result_code: 0,
            });
        }
        Ok(confirmed())
    }

    async fn reconcile(
        &self,
        key: &ExternalIdempotencyKey,
        reference: Option<&str>,
        _: u64,
    ) -> Result<ReconciliationResult, ProviderError> {
        assert_eq!(*key, self.key);
        assert_eq!(reference, Some("receipt"));
        if self.lookups.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(ReconciliationResult::NotFound);
        }
        Ok(ReconciliationResult::Confirmed(confirmed()))
    }
}

fn confirmed() -> ExternalOutcome {
    ExternalOutcome {
        kind: ExternalOutcomeKind::ConfirmedSuccess,
        provider_reference: Some("receipt".to_owned()),
        retry_after_ms: None,
        result_code: 1,
    }
}

#[derive(Default)]
struct Sink(Mutex<Vec<AuthoritativeResultOperation>>);

struct LostResultReply<'a>(&'a Sink);

#[async_trait::async_trait]
impl AuthoritativeOperationSink for LostResultReply<'_> {
    async fn submit_result(
        &self,
        operation: AuthoritativeResultOperation,
    ) -> Result<(), SideEffectStoreError> {
        self.0.submit_result(operation).await?;
        Err(SideEffectStoreError::Unavailable)
    }
}

#[async_trait::async_trait]
impl AuthoritativeOperationSink for Sink {
    async fn submit_result(
        &self,
        operation: AuthoritativeResultOperation,
    ) -> Result<(), SideEffectStoreError> {
        self.0
            .lock()
            .map_err(|_| SideEffectStoreError::Unavailable)?
            .push(operation);
        Ok(())
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    authority: AuthorityCommitContext,
    template: &SideEffectIntent,
) -> TestResult {
    for policy in [
        AmbiguousRecoveryPolicy::QueryProvider,
        AmbiguousRecoveryPolicy::RetryWithIdempotencyKey,
        AmbiguousRecoveryPolicy::ManualReview,
    ] {
        verify_policy(backend, jobs, authority, template, policy).await?;
    }
    Ok(())
}

async fn verify_policy(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    authority: AuthorityCommitContext,
    template: &SideEffectIntent,
    policy: AmbiguousRecoveryPolicy,
) -> TestResult {
    let (intent, request) =
        prepare_provider_job(backend, jobs, authority, template, policy).await?;
    let tenant = intent.tenant_id;
    let id = intent.intent_id;
    let store = PostgresSideEffectStore::new(jobs.clone());
    let explicit_reconcile = policy == AmbiguousRecoveryPolicy::ManualReview;
    let lookup_policy = policy == AmbiguousRecoveryPolicy::QueryProvider || explicit_reconcile;
    let provider = Provider {
        key: intent.idempotency_key.clone(),
        calls: AtomicUsize::new(0),
        lookups: AtomicUsize::new(0),
        lookup_policy,
    };
    let attempt = || ProviderAttempt {
        tenant,
        intent: id,
        provider_name: "test-provider",
        timeout_ms: 2_000,
        high_risk: true,
    };
    let claim = jobs.claim_ready(request.clone()).await?.remove(0);
    let leased = PostgresSideEffectStore::new(jobs.clone()).with_worker_lease(update(&claim));
    let (one, two) = tokio::join!(
        leased.run_provider(attempt(), &provider, tokio::time::sleep),
        leased.run_provider(attempt(), &provider, tokio::time::sleep)
    );
    let execution = match (one, two) {
        (Ok(execution), Err(SideEffectStoreError::StateConflict))
        | (Err(SideEffectStoreError::StateConflict), Ok(execution)) => execution,
        other => return Err(format!("unexpected provider race result {other:?}").into()),
    };
    assert_eq!(execution.state, SideEffectExecutionState::Ambiguous);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

    let sink = Sink::default();
    assert_eq!(
        store
            .publish_provider_result(tenant, id, &sink, |_| (1, vec![]))
            .await,
        Err(SideEffectStoreError::StateConflict),
    );
    let mut claim = if explicit_reconcile {
        reconciliation_lease(
            backend,
            jobs,
            authority,
            &claim,
            request.clone(),
            attempt(),
            &provider.key,
        )
        .await?
    } else {
        reviewed_lease(jobs, claim, request.clone()).await?
    };
    let leased = PostgresSideEffectStore::new(jobs.clone()).with_worker_lease(update(&claim));
    let mut result = leased
        .run_provider(attempt(), &provider, tokio::time::sleep)
        .await?;
    if lookup_policy {
        assert_eq!(result.state, SideEffectExecutionState::Ambiguous);
        claim = if explicit_reconcile {
            let job_id = claim.job.job_id;
            jobs.finish(
                update(&claim),
                JobRunOutcome::Quarantined { reason_code: 1 },
            )
            .await?;
            crate::job_admin_cases::request_reconciliation(backend, authority, tenant, job_id)
                .await?;
            jobs.claim_ready(request).await?.remove(0)
        } else {
            reviewed_lease(jobs, claim, request).await?
        };
        let leased = PostgresSideEffectStore::new(jobs.clone()).with_worker_lease(update(&claim));
        result = leased
            .run_provider(attempt(), &provider, tokio::time::sleep)
            .await?;
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(provider.lookups.load(Ordering::SeqCst), 2);
    } else {
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
    }
    assert_eq!(result.state, SideEffectExecutionState::Confirmed);
    verify_result_replay(&store, &intent, sink).await?;
    jobs.finish(update(&claim), JobRunOutcome::Completed { result: None })
        .await?;
    Ok(())
}

async fn prepare_provider_job(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    authority: AuthorityCommitContext,
    template: &SideEffectIntent,
    policy: AmbiguousRecoveryPolicy,
) -> TestResult<(SideEffectIntent, ClaimRequest)> {
    let op = OperationId::new();
    let id = SideEffectIntentId::derive(op, b"provider-runner");
    let tenant = TenantId::new();
    let intent = SideEffectIntent {
        intent_id: id,
        operation_id: op,
        tenant_id: tenant,
        idempotency_key: ExternalIdempotencyKey::from_intent(id),
        ambiguity_policy: policy,
        ..template.clone()
    };
    let commit = effect_commit(authority, &intent)?;
    backend
        .clone()
        .with_commit_hook(TypedIntentHook(vec![intent.clone()]))
        .commit_operation(commit)
        .await?;
    let store = PostgresSideEffectStore::new(jobs.clone());
    assert_eq!(
        store.pending_intents(tenant, None, 1).await?,
        vec![intent.clone()]
    );
    assert_eq!(
        store.pending_intents(tenant, Some(id), 1).await?,
        Vec::new()
    );
    let mut job = new_job(tenant, authority.epoch)?;
    job.job.kind = JobKind::new(2)?;
    if policy == AmbiguousRecoveryPolicy::ManualReview {
        job.job.deadline_unix_ms = Some(database_clock(backend).await? + 3_000);
    }
    job.job.lineage = LineageContext {
        correlation_id: intent.correlation_id,
        caused_by: Some(LineageRef::Operation(op)),
    };
    let worker = WorkerId::new();
    let mut request = claim_request(worker, 1)?;
    request.supported_kinds = [job.job.kind].into();
    let projected = store
        .project_pending_jobs(tenant, 1, |_| Ok(job.clone()))
        .await?;
    assert_eq!(projected, 1);
    assert_eq!(store.pending_intents(tenant, None, 1).await?, Vec::new());

    Ok((intent, request))
}

async fn database_clock(backend: &SqlxPostgresBackend) -> TestResult<u64> {
    let now: i64 =
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint")
            .fetch_one(backend.pool())
            .await?;
    Ok(u64::try_from(now)?)
}

async fn reconciliation_lease(
    backend: &SqlxPostgresBackend,
    jobs: &Arc<PostgresJobStore>,
    authority: AuthorityCommitContext,
    claim: &ClaimedJob,
    request: ClaimRequest,
    attempt: ProviderAttempt<'_>,
    key: &ExternalIdempotencyKey,
) -> TestResult<ClaimedJob> {
    let job_id = claim.job.job_id;
    jobs.finish(
        update(claim),
        JobRunOutcome::TerminalFailure { error_code: 1 },
    )
    .await?;
    let deadline = claim.job.deadline_unix_ms.ok_or("missing test deadline")?;
    let delay = deadline.saturating_sub(database_clock(backend).await?) + 20;
    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
    assert!(database_clock(backend).await? >= deadline);
    crate::job_admin_cases::request_reconciliation(backend, authority, attempt.tenant, job_id)
        .await?;
    // Earlier provider writers do not advance the lookup revision, so the database rejects them.
    let legacy = sqlx::query("UPDATE aequora_runtime_side_effect_intents SET execution=execution WHERE tenant_id=$1 AND intent_id=$2")
        .bind(attempt.tenant.as_uuid()).bind(attempt.intent.as_uuid()).execute(backend.pool()).await;
    let Err(sqlx::Error::Database(error)) = legacy else {
        return Err("legacy provider writer bypassed lookup-only intent".into());
    };
    assert_eq!(error.code().as_deref(), Some("23514"));
    let next = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(next.job.deadline_unix_ms, Some(deadline));
    assert!(next.lease.fencing_token > claim.lease.fencing_token);
    // A provider without lookup must never receive another dispatch.
    let unsupported = Provider {
        lookup_policy: false,
        key: key.clone(),
        calls: AtomicUsize::new(0),
        lookups: AtomicUsize::new(0),
    };
    let leased = PostgresSideEffectStore::new(jobs.clone()).with_worker_lease(update(&next));
    assert!(matches!(
        leased
            .run_provider(attempt, &unsupported, tokio::time::sleep)
            .await,
        Err(SideEffectStoreError::Invalid(_))
    ));
    assert_eq!(unsupported.calls.load(Ordering::SeqCst), 0);
    Ok(next)
}

async fn verify_result_replay(
    store: &PostgresSideEffectStore,
    intent: &SideEffectIntent,
    sink: Sink,
) -> TestResult {
    for _ in 0..2 {
        store
            .publish_provider_result(intent.tenant_id, intent.intent_id, &sink, |outcome| {
                assert_eq!(outcome, &confirmed());
                (1, vec![1])
            })
            .await?;
    }
    let operations = sink.0.into_inner()?;
    assert_eq!(operations.len(), 2);
    assert_eq!(operations[0].operation_id(), operations[1].operation_id());
    assert_ne!(operations[0].operation_id(), intent.operation_id);
    assert_eq!(operations[0].caused_by_operation_id, intent.operation_id);
    assert_eq!(operations[0].correlation_id, intent.correlation_id);
    verify_queued_result_retry(store, intent, &operations[0]).await?;
    Ok(())
}

async fn verify_queued_result_retry(
    store: &PostgresSideEffectStore,
    intent: &SideEffectIntent,
    expected: &AuthoritativeResultOperation,
) -> TestResult {
    let tenant = intent.tenant_id;
    let id = intent.intent_id;
    assert!(
        store
            .queue_provider_result(tenant, id, |_| (1, vec![1]))
            .await?
    );
    assert!(
        !store
            .queue_provider_result(tenant, id, |_| (1, vec![1]))
            .await?
    );
    assert_eq!(
        store
            .queue_provider_result(tenant, id, |_| (1, vec![2]))
            .await,
        Err(SideEffectStoreError::IntentConflict)
    );
    let sink = Sink::default();
    let first = store
        .deliver_provider_result_page(tenant, None, 1, &LostResultReply(&sink))
        .await?;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].intent_id, id);
    assert_eq!(first[0].result, Err(SideEffectStoreError::Unavailable));
    assert_eq!(
        store
            .deliver_provider_result_page(tenant, Some(id), 1, &sink)
            .await?
            .len(),
        0
    );
    assert_eq!(
        store
            .deliver_provider_result_page(TenantId::new(), None, 1, &sink)
            .await?
            .len(),
        0
    );
    let retry = store
        .deliver_provider_result_page(tenant, None, 1, &sink)
        .await?;
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].intent_id, id);
    assert_eq!(retry[0].result, Ok(()));
    assert_eq!(
        store
            .deliver_provider_result_page(tenant, None, 1, &sink)
            .await?
            .len(),
        0
    );
    assert_eq!(sink.0.into_inner()?, [expected.clone(), expected.clone()]);
    Ok(())
}

async fn reviewed_lease(
    jobs: &PostgresJobStore,
    claim: ClaimedJob,
    request: ClaimRequest,
) -> TestResult<ClaimedJob> {
    let id = claim.job.job_id;
    jobs.finish(
        update(&claim),
        JobRunOutcome::Quarantined { reason_code: 1 },
    )
    .await?;
    jobs.admin_transition(id, claim.job.tenant_id, AdminAction::Release, 1)
        .await?;
    let next = jobs.claim_ready(request).await?.remove(0);
    assert_eq!(next.job.job_id, id);
    assert!(next.lease.fencing_token > claim.lease.fencing_token);
    Ok(next)
}
