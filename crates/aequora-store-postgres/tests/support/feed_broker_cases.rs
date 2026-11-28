use super::*;
use aequora_protocol::feed::{BrokerAdapter, BrokerReceipt, FeedBatchManifest, IntegrationEvent};
use std::sync::atomic::{AtomicUsize, Ordering};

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
    verify_delivery(backend, authority, first, second).await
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
