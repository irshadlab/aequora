use super::retry_cases::{FencedBroker, approve_retry};
use super::*;
use aequora_protocol::feed::{BrokerNonDeliveryProof, FencedBrokerAdapter};
use aequora_store_postgres::feed_store::{
    BrokerOutboxDisposition, BrokerRetryReview, BrokerSkipEvidence, PendingBrokerPublication,
};

pub(super) struct HistoricalPublications {
    proof: BrokerNonDeliveryProof,
    protected: ConsumerId,
}

pub(super) async fn stage_historical_publications(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    mut spec: ConsumerRegistration,
    mut policy: ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
) -> TestResult<HistoricalPublications> {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    spec.consumer_id = ConsumerId::new();
    let fenced = enqueue_one(&store, &spec, &mut policy, tenant, scope).await?;
    let broker = FencedBroker::default();
    assert_eq!(
        store
            .publish_next_fenced_broker_outbox(fenced.consumer_id, DESTINATION, &broker)
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let attempt = store
        .pending_fenced_broker_attempt(fenced.consumer_id)
        .await?
        .ok_or("missing historical fenced attempt")?;
    let proof = broker.fence_non_delivery(&attempt).await?;
    approve_retry(
        backend.pool().clone(),
        authority,
        BrokerRetryReview {
            tenant,
            proof: proof.clone(),
            admin_operation_id: AdminOperationId::new(),
            authorized_by: "requester".to_owned(),
        },
        false,
    )
    .await?;
    assert_eq!(
        store
            .pending_fenced_broker_attempt(fenced.consumer_id)
            .await?,
        None
    );

    spec.consumer_id = ConsumerId::new();
    spec.retention = ConsumerRetentionPolicy::RebuildIfBehind;
    spec.failure = ConsumerFailurePolicy::Retry;
    let protected = enqueue_one(&store, &spec, &mut policy, tenant, scope).await?;
    Ok(HistoricalPublications {
        proof,
        protected: protected.consumer_id,
    })
}

async fn enqueue_one(
    store: &PostgresFeedStore,
    spec: &ConsumerRegistration,
    policy: &mut ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
) -> TestResult<ConsumerCursor> {
    policy.consumer_id = spec.consumer_id;
    let start = store.register(spec, tenant, scope).await?;
    let lease = store
        .claim(start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    enqueue(store, start, &lease, spec, policy).await
}

pub(super) async fn reject_unsafe_skip(
    feed: &PostgresFeedStore,
    tenant: TenantId,
    pending: &PendingBrokerPublication,
) -> TestResult {
    let review = propose(tenant, pending, BrokerSkipEvidence::NeverAttempted);
    assert_eq!(
        feed.dispose_prior_broker_outbox(&review).await,
        Err(FeedError::UnsafeSkip)
    );
    Ok(())
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tail: ConsumerCursor,
    tenant: TenantId,
    fenced: HistoricalPublications,
) -> TestResult {
    let feed = PostgresFeedStore::new(backend.pool().clone(), authority);
    let protected = feed
        .pending_broker_outbox(fenced.protected)
        .await?
        .ok_or("missing protected row")?;
    reject_unsafe_skip(&feed, tenant, &protected).await?;
    let pending = feed
        .pending_broker_outbox(tail.consumer_id)
        .await?
        .ok_or("missing historical queued row")?;
    assert_eq!(pending.cursor, tail);
    assert!(!pending.attempting);
    let review = propose(tenant, &pending, BrokerSkipEvidence::NeverAttempted);
    verify_review(backend, authority, &feed, review).await?;

    let pending = feed
        .pending_broker_outbox(fenced.proof.attempt.boundary.consumer_id)
        .await?
        .ok_or("missing historical attempted row")?;
    assert_eq!(
        feed.pending_fenced_broker_attempt(pending.cursor.consumer_id)
            .await?,
        Some(fenced.proof.attempt.clone())
    );
    let review = propose(
        tenant,
        &pending,
        BrokerSkipEvidence::ProviderFenced(fenced.proof),
    );
    verify_review(backend, authority, &feed, review).await
}

fn propose(
    tenant: TenantId,
    pending: &PendingBrokerPublication,
    evidence: BrokerSkipEvidence,
) -> BrokerOutboxDisposition {
    BrokerOutboxDisposition {
        boundary: pending.cursor,
        tenant,
        destination: pending.destination.clone(),
        manifest: pending.manifest.clone(),
        evidence,
        reason: "The publication belongs to the restored-away timeline".to_owned(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    }
}

async fn verify_review(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    feed: &PostgresFeedStore,
    review: BrokerOutboxDisposition,
) -> TestResult {
    let consumer = review.boundary.consumer_id;
    let cursor = feed.cursor(consumer).await?;
    assert_eq!(
        feed.dispose_prior_broker_outbox(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let pool = backend.pool().clone();
    let approved = review.clone();
    let runtime = Handle::current();
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool.clone(),
            authority,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(DispositionExecutor {
            feed: PostgresFeedStore::new(pool, authority),
            authority,
            runtime,
            review: approved.clone(),
        });
        approve_consumer_action(
            admin,
            executor,
            approved.admin_operation_id,
            approved.admin_target()?,
            now,
        )
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    feed.dispose_prior_broker_outbox(&review).await?;
    assert_eq!(feed.pending_broker_outbox(consumer).await?, None);
    assert_eq!(feed.cursor(consumer).await?, cursor);
    let retained: (bool, bool, bool) = sqlx::query_as(
        "SELECT octet_length(payload)>0,octet_length(disposition_review)>0,receipt IS NULL
         FROM aequora_feed_broker_outbox WHERE disposition_operation_id=$1",
    )
    .bind(review.admin_operation_id.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    assert_eq!(retained, (true, true, true));
    let mut altered = review;
    altered.reason.push_str(" (changed)");
    assert_eq!(
        feed.dispose_prior_broker_outbox(&altered).await,
        Err(FeedError::ResetNotAuthorized)
    );
    Ok(())
}

struct DispositionExecutor {
    feed: PostgresFeedStore,
    authority: AuthorityCommitContext,
    runtime: Handle,
    review: BrokerOutboxDisposition,
}

impl AdminCommandExecutor for DispositionExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        let mut altered = self.review.clone();
        altered.reason.push_str(" (changed)");
        assert_eq!(
            self.runtime
                .block_on(self.feed.dispose_prior_broker_outbox(&altered)),
            Err(FeedError::ResetNotAuthorized)
        );
        self.runtime
            .block_on(self.feed.dispose_prior_broker_outbox(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}
