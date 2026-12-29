use super::feed_recovery_cases::{Runtime, approve_consumer_action, principal};
use super::*;
use aequora_authority::{
    ExternalEpochRegistry, InMemoryEpochRegistry, PromotionClass, PromotionEvidence,
    PromotionRequest, RecoveryVerification, TransitionReason,
    admin::{
        AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
        AdminOperationStatus, AdminResultCode, ConfigGeneration, ExecutionResult, SafetySnapshot,
    },
};
use aequora_protocol::feed::{BrokerAdapter, BrokerReceipt, FeedBatchManifest, IntegrationEvent};
use aequora_store_postgres::{admin_store::PostgresAdminStore, feed_store::BrokerOutboxRecovery};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::runtime::Handle;

#[path = "feed_broker_disposition_cases.rs"]
mod disposition_cases;
#[path = "feed_epoch_mapping_cases.rs"]
mod epoch_mapping_cases;
#[path = "feed_broker_retry_cases.rs"]
pub(super) mod retry_cases;

#[path = "feed_broker_rollover_cases.rs"]
mod rollover_cases;

const DESTINATION: &str = "test-broker/topic";

struct Broker {
    calls: AtomicUsize,
    ambiguous: bool,
}

#[async_trait::async_trait]
impl BrokerAdapter for Broker {
    async fn publish(
        &self,
        manifest: &FeedBatchManifest,
        events: &[IntegrationEvent],
    ) -> Result<BrokerReceipt, FeedError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].minimized_payload, b"minimized");
        if self.ambiguous {
            return Err(FeedError::StoreUnavailable);
        }
        Ok(BrokerReceipt {
            publication_id: format!("receipt-{}", manifest.end_sequence.0),
            accepted_event_ids: events.iter().map(|event| event.event_id).collect(),
            durable: true,
        })
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut spec = registration(tenant)?;
    spec.filter.operation_kinds.clear();
    spec.batch.max_events = 1;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    spec.failure = ConsumerFailurePolicy::SkipWithAudit;
    spec.authorization.can_skip_history = true;
    let start = store.register(&spec, tenant, scope).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let lease = store
        .claim(start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let mut policy = spec.clone();
    policy.visibility = FeedVisibility::PublicIntegration;
    policy.authorization.allowed_visibility = [policy.visibility].into();
    policy.delivery_mode = DeliveryMode::BrokerPublication;
    let first = enqueue(&store, start, &lease, &spec, &policy).await?;
    let second = enqueue(&store, first, &lease, &spec, &policy).await?;
    assert_eq!(store.cursor(start.consumer_id).await?, Some(second));
    verify_delivery(backend, authority, first, second).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 3)?)
        .await?;
    let third = enqueue(&store, second, &lease, &spec, &policy).await?;
    retry_cases::verify(backend, authority, third, tenant).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 4)?)
        .await?;
    let fourth = enqueue(&store, third, &lease, &spec, &policy).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 5)?)
        .await?;
    let fifth = enqueue(&store, fourth, &lease, &spec, &policy).await?;
    let fenced = disposition_cases::stage_historical_publications(
        backend, authority, spec, policy, tenant, scope,
    )
    .await?;
    Box::pin(verify_prior_epoch_recovery(
        backend, authority, fourth, fifth, tenant, fenced,
    ))
    .await
}

async fn enqueue(
    store: &PostgresFeedStore,
    start: ConsumerCursor,
    lease: &ConsumerLease,
    spec: &ConsumerRegistration,
    policy: &ConsumerRegistration,
) -> TestResult<ConsumerCursor> {
    let batch = store.scan(spec, start, spec.batch).await?;
    let source = batch.events.first().ok_or("missing source event")?;
    let event = IntegrationEvent {
        kind: "record.updated".to_owned(),
        schema_version: 1,
        visibility: policy.visibility,
        tenant_id: source.tenant_id,
        event_id: source.event_id,
        minimized_payload: b"minimized".to_vec(),
    };
    let mut wrong = event.clone();
    wrong.tenant_id = TenantId::new();
    assert_eq!(
        store
            .checkpoint_broker_outbox(
                ack(start, &batch, lease),
                &batch,
                lease,
                policy,
                DESTINATION,
                vec![wrong]
            )
            .await,
        Err(FeedError::VisibilityDenied)
    );
    assert_eq!(store.cursor(start.consumer_id).await?, Some(start));
    if start.sequence > Sequence(0) {
        assert_eq!(
            store
                .checkpoint_with(
                    ack(start, &batch, lease),
                    &batch,
                    lease,
                    &Projection { fail: false }
                )
                .await,
            Err(FeedError::BrokerPublicationNotDurable)
        );
        assert_eq!(store.cursor(start.consumer_id).await?, Some(start));
    }
    Ok(store
        .checkpoint_broker_outbox(
            ack(start, &batch, lease),
            &batch,
            lease,
            policy,
            DESTINATION,
            vec![event],
        )
        .await?)
}

async fn verify_delivery(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    first: ConsumerCursor,
    second: ConsumerCursor,
) -> TestResult {
    let consumer = first.consumer_id;
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let ambiguous = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: true,
    };
    let pending = store
        .pending_broker_outbox(consumer)
        .await?
        .ok_or("outbox head missing")?;
    assert_eq!(pending.cursor, first);
    assert_eq!(pending.destination, DESTINATION);
    assert!(!pending.attempting);
    let receipt = BrokerReceipt {
        publication_id: "reconciled".to_owned(),
        accepted_event_ids: pending.event_ids.into_iter().collect(),
        durable: true,
    };
    assert_eq!(
        store
            .confirm_broker_outbox(first, DESTINATION, receipt.clone())
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    assert_eq!(
        store
            .publish_next_broker_outbox(consumer, "other-topic", &ambiguous)
            .await,
        Err(FeedError::VisibilityDenied)
    );
    assert_eq!(ambiguous.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .publish_next_broker_outbox(consumer, DESTINATION, &ambiguous)
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    let pending = reopened
        .pending_broker_outbox(consumer)
        .await?
        .ok_or("attempt disappeared")?;
    assert_eq!(pending.cursor, first);
    assert!(pending.attempting);
    assert_eq!(
        reopened
            .publish_next_broker_outbox(consumer, DESTINATION, &ambiguous)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    assert_eq!(ambiguous.calls.load(Ordering::SeqCst), 1);
    let mut invalid = receipt.clone();
    invalid.accepted_event_ids.clear();
    assert_eq!(
        reopened
            .confirm_broker_outbox(first, DESTINATION, invalid)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    reopened
        .confirm_broker_outbox(first, DESTINATION, receipt.clone())
        .await?;
    reopened
        .confirm_broker_outbox(first, DESTINATION, receipt)
        .await?;
    let broker = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: false,
    };
    assert_eq!(
        reopened
            .publish_next_broker_outbox(consumer, DESTINATION, &broker)
            .await?,
        Some(second)
    );
    assert_eq!(broker.calls.load(Ordering::SeqCst), 1);
    assert_eq!(reopened.pending_broker_outbox(consumer).await?, None);
    Ok(())
}

async fn verify_prior_epoch_recovery(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    boundary: ConsumerCursor,
    tail: ConsumerCursor,
    tenant: TenantId,
    fenced: disposition_cases::HistoricalPublications,
) -> TestResult {
    let pool = backend.pool().clone();
    let old = PostgresFeedStore::new(pool.clone(), authority);
    let broker = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: true,
    };
    assert_eq!(
        old.publish_next_broker_outbox(boundary.consumer_id, DESTINATION, &broker)
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let mapping = epoch_mapping_cases::stage(backend, authority).await?;
    let current = restore_with_rollover(backend, authority, tail.sequence, now).await?;
    let feed = PostgresFeedStore::new(pool.clone(), current);
    let pending = feed
        .pending_broker_outbox(boundary.consumer_id)
        .await?
        .ok_or("missing restored outbox head")?;
    assert_eq!(pending.cursor, boundary);
    assert!(pending.attempting);
    disposition_cases::reject_unsafe_skip(&feed, tenant, &pending).await?;
    let review = BrokerOutboxRecovery {
        boundary,
        tenant,
        destination: pending.destination,
        manifest: pending.manifest,
        receipt: BrokerReceipt {
            publication_id: "prior-epoch-broker-receipt".to_owned(),
            accepted_event_ids: pending.event_ids.into_iter().collect(),
            durable: true,
        },
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    assert_eq!(
        feed.publish_next_broker_outbox(boundary.consumer_id, DESTINATION, &broker)
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(broker.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        feed.confirm_broker_outbox(boundary, DESTINATION, review.receipt.clone())
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        feed.recover_broker_outbox(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    let approved = review.clone();
    let runtime = Handle::current();
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool.clone(),
            current,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(BrokerRecoveryExecutor {
            feed: PostgresFeedStore::new(pool, current),
            authority: current,
            runtime,
            review: approved.clone(),
        });
        let target = approved.admin_target()?;
        let id = approved.admin_operation_id;
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            approve_consumer_action(admin.clone(), executor, id, target, now)
        }));
        match interrupted {
            Err(panic) if panic.is::<BrokerCompletionInterrupted>() => {}
            Err(panic) => std::panic::resume_unwind(panic),
            Ok(result) => {
                result?;
                panic!("expected interruption after committing the broker receipt");
            }
        }
        let reviewer = principal("reviewer", now);
        let recovered = admin.recover_feed_completion(id, &reviewer, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        assert_eq!(
            admin.recover_feed_completion(id, &reviewer, now)?,
            recovered
        );
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    feed.recover_broker_outbox(&review).await?;
    assert_eq!(feed.cursor(boundary.consumer_id).await?, Some(tail));
    let mut altered = review;
    altered.receipt.publication_id.push_str("-altered");
    assert_eq!(
        feed.recover_broker_outbox(&altered).await,
        Err(FeedError::ResetNotAuthorized)
    );
    disposition_cases::verify(backend, current, tail, tenant, fenced).await?;
    epoch_mapping_cases::verify(backend, current, mapping).await
}

struct BrokerRecoveryExecutor {
    feed: PostgresFeedStore,
    authority: AuthorityCommitContext,
    runtime: Handle,
    review: BrokerOutboxRecovery,
}

struct BrokerCompletionInterrupted;

impl AdminCommandExecutor for BrokerRecoveryExecutor {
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
        altered.receipt.publication_id.push_str("-altered");
        assert_eq!(
            self.runtime
                .block_on(self.feed.recover_broker_outbox(&altered)),
            Err(FeedError::ResetNotAuthorized)
        );
        self.runtime
            .block_on(self.feed.recover_broker_outbox(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        std::panic::panic_any(BrokerCompletionInterrupted)
    }
}

async fn restore_with_rollover(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    sequence: Sequence,
    now: u64,
) -> TestResult<AuthorityCommitContext> {
    let rollover = rollover_cases::stage(backend, authority).await?;
    let current = restore_test_authority(backend, sequence, now).await?;
    Box::pin(rollover.verify(backend, current, now)).await?;
    Ok(current)
}

async fn restore_test_authority(
    backend: &SqlxPostgresBackend,
    sequence: Sequence,
    now: u64,
) -> TestResult<AuthorityCommitContext> {
    let prior = backend
        .load_authority_state()
        .await?
        .ok_or("missing prior authority")?;
    let registry = Arc::new(InMemoryEpochRegistry::default());
    let epoch = prior.epoch.checked_next().ok_or("test epoch exhausted")?;
    registry.record_epoch(prior.authority_id, epoch)?;
    let controller = AuthorityController::new(prior, AuthorityPromotionPolicy::default())
        .with_epoch_registry(registry.clone());
    let transition = controller.promote_to_recorded_epoch(
        PromotionRequest {
            class: PromotionClass::RestoredTimeline,
            reason: TransitionReason::PointInTimeRestore,
            evidence: PromotionEvidence {
                old_primary_externally_fenced: true,
                replication_lag: None,
                journal_continuity: false,
                operation_ledger_continuity: false,
                audit_continuity: false,
                authority_metadata_continuity: false,
                scope_metadata_continuity: false,
                snapshot_catalog_consistent: false,
                governance_reconciled: true,
                side_effect_status_known: true,
            },
            allow_data_loss: true,
            manually_approved: true,
            new_instance_id: AuthorityInstanceId::new(),
            created_at_unix_ms: now,
        },
        Some(sequence),
        sequence,
        epoch,
    )?;
    backend
        .record_restore_epoch_transition(prior, transition.state, transition.transition)
        .await?;
    let serving = backend
        .complete_restore_recovery(
            transition.state,
            RecoveryVerification {
                authority_metadata_valid: true,
                journal_consistent: true,
                operation_ledger_consistent: true,
                audit_chain_valid: true,
                governance_reconciled: true,
                scope_metadata_valid: true,
                snapshot_strategy_ready: true,
                side_effect_status_known: true,
                external_epoch_valid: true,
            },
            registry.clone(),
            now + 1,
        )
        .await?;
    Ok(
        AuthorityController::new(serving, AuthorityPromotionPolicy::default())
            .with_epoch_registry(registry)
            .authorize_write()?,
    )
}
