use super::*;
use aequora_protocol::feed::{BrokerNonDeliveryProof, FencedBrokerAdapter, FencedBrokerAttempt};
use aequora_store_postgres::feed_store::BrokerRetryReview;
use std::{collections::BTreeMap, sync::Mutex};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProviderState {
    Fenced,
    Accepted,
}

#[derive(Default)]
pub(crate) struct FencedBroker {
    attempts: Mutex<BTreeMap<Uuid, ProviderState>>,
}

#[async_trait::async_trait]
impl FencedBrokerAdapter for FencedBroker {
    async fn publish_fenced(
        &self,
        attempt: &FencedBrokerAttempt,
        _events: &[IntegrationEvent],
    ) -> Result<BrokerReceipt, FeedError> {
        let mut attempts = self
            .attempts
            .lock()
            .map_err(|_| FeedError::StoreUnavailable)?;
        if attempts.get(&attempt.id) == Some(&ProviderState::Fenced) {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        if !attempts.is_empty() {
            attempts.insert(attempt.id, ProviderState::Accepted);
        }
        Err(FeedError::StoreUnavailable)
    }

    async fn fence_non_delivery(
        &self,
        attempt: &FencedBrokerAttempt,
    ) -> Result<BrokerNonDeliveryProof, FeedError> {
        let mut attempts = self
            .attempts
            .lock()
            .map_err(|_| FeedError::StoreUnavailable)?;
        if attempts.get(&attempt.id) == Some(&ProviderState::Accepted) {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        attempts.insert(attempt.id, ProviderState::Fenced);
        Ok(BrokerNonDeliveryProof {
            attempt: attempt.clone(),
            evidence_id: format!("fence-{}", attempt.id),
        })
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    boundary: ConsumerCursor,
    tenant: TenantId,
) -> TestResult {
    let pool = backend.pool().clone();
    let feed = PostgresFeedStore::new(pool.clone(), authority);
    let broker = FencedBroker::default();
    let consumer = boundary.consumer_id;
    let failed = feed
        .publish_next_fenced_broker_outbox(consumer, DESTINATION, &broker)
        .await;
    assert_eq!(failed, Err(FeedError::StoreUnavailable));
    let first = feed
        .pending_fenced_broker_attempt(consumer)
        .await?
        .ok_or("missing attempt")?;
    let pending = feed
        .pending_broker_outbox(consumer)
        .await?
        .ok_or("missing publication")?;
    assert_eq!(first.boundary, boundary);
    assert_eq!(first.manifest, pending.manifest);
    assert_eq!(
        feed.publish_next_fenced_broker_outbox(consumer, DESTINATION, &broker)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    let proof = broker.fence_non_delivery(&first).await?;
    assert_eq!(
        broker.publish_fenced(&first, &[]).await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    let review = BrokerRetryReview {
        tenant,
        proof,
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    assert_eq!(
        feed.authorize_fenced_broker_retry(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    approve_retry(pool, authority, review.clone(), false).await?;
    let legacy = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: false,
    };
    assert_eq!(
        feed.publish_next_broker_outbox(consumer, DESTINATION, &legacy)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    assert_eq!(legacy.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        feed.publish_next_fenced_broker_outbox(consumer, DESTINATION, &broker)
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let second = feed
        .pending_fenced_broker_attempt(consumer)
        .await?
        .ok_or("missing replacement")?;
    assert_ne!(first.id, second.id);
    assert_eq!(first.boundary, second.boundary);
    assert_eq!(first.manifest, second.manifest);
    assert_eq!(
        broker.fence_non_delivery(&second).await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    let receipt = BrokerReceipt {
        publication_id: format!("receipt-{}", second.id),
        accepted_event_ids: pending.event_ids.into_iter().collect(),
        durable: true,
    };
    assert_eq!(
        feed.confirm_fenced_broker_outbox(&first, receipt.clone())
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    feed.authorize_fenced_broker_retry(&review).await?;
    assert_eq!(
        feed.publish_next_fenced_broker_outbox(consumer, DESTINATION, &broker)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    confirm_replacement(&feed, &second, receipt).await?;
    assert_eq!(feed.cursor(consumer).await?, Some(boundary));
    assert_eq!(feed.pending_broker_outbox(consumer).await?, None);
    Ok(())
}

async fn confirm_replacement(
    feed: &PostgresFeedStore,
    attempt: &FencedBrokerAttempt,
    receipt: BrokerReceipt,
) -> TestResult {
    let mut altered = attempt.clone();
    altered.manifest.root_digest[0] ^= 1;
    assert_eq!(
        feed.confirm_fenced_broker_outbox(&altered, receipt.clone())
            .await,
        Err(FeedError::CheckpointConflict)
    );
    assert_eq!(
        feed.confirm_broker_outbox(attempt.boundary, DESTINATION, receipt.clone())
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    feed.confirm_fenced_broker_outbox(attempt, receipt).await?;
    Ok(())
}

pub(crate) async fn approve_retry(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    review: BrokerRetryReview,
    ordered: bool,
) -> TestResult {
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let runtime = Handle::current();
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool.clone(),
            authority,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(RetryExecutor {
            feed: PostgresFeedStore::new(pool, authority),
            runtime,
            review: review.clone(),
            ordered,
        });
        approve_consumer_action(
            admin,
            executor,
            review.admin_operation_id,
            if ordered {
                review.ordered_admin_target()?
            } else {
                review.admin_target()?
            },
            now,
        )
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })
}

struct RetryExecutor {
    feed: PostgresFeedStore,
    runtime: Handle,
    review: BrokerRetryReview,
    ordered: bool,
}

impl RetryExecutor {
    fn authorize(&self, review: &BrokerRetryReview) -> Result<(), FeedError> {
        self.runtime.block_on(async {
            if self.ordered {
                self.feed
                    .authorize_fenced_ordered_broker_retry(review)
                    .await
            } else {
                self.feed.authorize_fenced_broker_retry(review).await
            }
        })
    }
}

impl AdminCommandExecutor for RetryExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.review.proof.attempt.boundary.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        let mut altered = self.review.clone();
        altered.proof.evidence_id.push_str("-altered");
        assert_eq!(self.authorize(&altered), Err(FeedError::ResetNotAuthorized));
        self.authorize(&self.review)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}
