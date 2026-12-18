//! Minimized broker publication through a durable feed checkpoint outbox.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    AckRequest, BrokerAdapter, BrokerReceipt, ConsumerCursor, ConsumerId, ConsumerLease,
    ConsumerRegistration, DeliveryMode, FeedBatch, FeedBatchManifest, FeedError, FeedVisibility,
    FencedBrokerAttempt, IntegrationEvent,
};
use aequora_types::{AuthorityEpoch, EventId, Sequence, TenantId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

mod disposition;
mod retry;
pub(crate) use disposition::MIGRATION_0024;
pub use disposition::{BrokerOutboxDisposition, BrokerSkipEvidence};
pub use retry::BrokerRetryReview;
pub(crate) use retry::MIGRATION_0023;

use super::{
    PostgresFeedProjection, PostgresFeedStore, db_error, encode, lock_consumer, number, recovery,
    require_active, unsigned,
};

pub(crate) const MIGRATION_0021: &str = r"
CREATE TABLE aequora_feed_broker_routes (
    consumer_id uuid PRIMARY KEY REFERENCES aequora_feed_consumers(consumer_id),
    destination text NOT NULL CHECK (octet_length(destination) BETWEEN 1 AND 256)
);
CREATE TABLE aequora_feed_broker_outbox (
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    authority_epoch bigint NOT NULL CHECK (authority_epoch > 0),
    after_sequence bigint NOT NULL CHECK (after_sequence >= 0),
    through_sequence bigint NOT NULL CHECK (through_sequence > 0),
    source_digest bytea NOT NULL CHECK (octet_length(source_digest)=32),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 1048576),
    digest bytea NOT NULL CHECK (octet_length(digest)=32),
    attempting boolean NOT NULL DEFAULT false,
    receipt bytea CHECK (octet_length(receipt) <= 65536),
    PRIMARY KEY (consumer_id,authority_epoch,through_sequence),
    CHECK (after_sequence < through_sequence),
    CHECK (receipt IS NULL OR attempting)
);
CREATE INDEX aequora_feed_broker_pending
    ON aequora_feed_broker_outbox (consumer_id,authority_epoch,through_sequence)
    WHERE receipt IS NULL;
";

pub(super) const MAX_PUBLICATION_BYTES: usize = 1024 * 1024;
pub(super) const MAX_PUBLICATION_ID_BYTES: usize = 1_024;

pub(crate) const MIGRATION_0022: &str = r"
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN recovery_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN recovery_digest bytea;
CREATE UNIQUE INDEX aequora_feed_broker_recovery_operation
    ON aequora_feed_broker_outbox (recovery_operation_id) WHERE recovery_operation_id IS NOT NULL;
ALTER TABLE aequora_feed_broker_outbox ADD CONSTRAINT aequora_feed_broker_recovery_evidence
    CHECK ((recovery_operation_id IS NULL AND recovery_digest IS NULL) OR
           (recovery_operation_id IS NOT NULL AND recovery_digest IS NOT NULL
            AND octet_length(recovery_digest)=32 AND receipt IS NOT NULL));
";

/// Exact broker receipt proposed for review against a prior-epoch outbox head.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BrokerOutboxRecovery {
    pub boundary: ConsumerCursor,
    pub tenant: TenantId,
    pub destination: String,
    pub manifest: FeedBatchManifest,
    pub receipt: BrokerReceipt,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl BrokerOutboxRecovery {
    /// The target for a reviewed `AdminCommand::ResetConsumer` action.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        self.digest().map(|digest| self.target(digest))
    }

    fn target(&self, digest: [u8; 32]) -> AdminTarget {
        broker_review_target(
            "consumer-broker-receipt-recovery",
            self.tenant,
            self.boundary.consumer_id,
            &digest,
        )
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.destination.len() > 256
            || self.receipt.publication_id.len() > MAX_PUBLICATION_ID_BYTES
            || self.receipt.accepted_event_ids.len() > super::journal::MAX_SCAN_EVENTS
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        Ok(blake3::derive_key(
            "aequora/feed-broker-receipt-recovery/v1",
            &encode(self)?,
        ))
    }
}

pub(super) fn broker_review_target(
    kind: &str,
    tenant: TenantId,
    consumer: ConsumerId,
    digest: &[u8],
) -> AdminTarget {
    AdminTarget {
        kind: kind.to_owned(),
        id: format!("{}:{}", consumer.as_uuid(), hex::encode(digest)),
        tenant_id: Some(tenant),
    }
}

#[derive(Serialize, Deserialize)]
struct Publication {
    cursor: ConsumerCursor,
    destination: String,
    manifest: FeedBatchManifest,
    events: Vec<IntegrationEvent>,
}

struct BrokerHead {
    publication: Publication,
    attempting: bool,
    attempt_id: Option<Uuid>,
    retry_authorized: bool,
}

impl Publication {
    fn attempt(&self, id: Uuid) -> FencedBrokerAttempt {
        FencedBrokerAttempt {
            id,
            boundary: self.cursor,
            destination: self.destination.clone(),
            manifest: self.manifest.clone(),
        }
    }
}

struct BrokerOutbox<'a> {
    policy: &'a ConsumerRegistration,
    destination: &'a str,
    events: Vec<IntegrationEvent>,
}

/// Evidence for reconciling the unresolved head without dispatching it again.
#[derive(Debug, Eq, PartialEq)]
pub struct PendingBrokerPublication {
    pub cursor: ConsumerCursor,
    pub destination: String,
    pub manifest: FeedBatchManifest,
    pub event_ids: Vec<EventId>,
    pub attempting: bool,
}

#[async_trait]
impl PostgresFeedProjection for BrokerOutbox<'_> {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        batch: &FeedBatch,
    ) -> Result<(), FeedError> {
        verify_publication(self.policy, batch, &self.events)?;
        let mut manifest = FeedBatchManifest::from_batch(batch);
        let source_digest = manifest.root_digest;
        let events =
            postcard::to_allocvec(&self.events).map_err(|_| FeedError::EffectNotDurable)?;
        manifest.root_digest = blake3::derive_key("aequora/feed-broker-minimized/v1", &events);
        let cursor = ConsumerCursor {
            consumer_id: batch.consumer_id,
            authority_id: batch.authority_id,
            authority_epoch: batch.authority_epoch,
            sequence: batch.through(),
        };
        let mut buffer = vec![0; MAX_PUBLICATION_BYTES];
        let payload: &[u8] = postcard::to_slice(
            &(&cursor, self.destination, &manifest, &self.events),
            &mut buffer,
        )
        .map_err(|_| FeedError::LimitExceeded("broker outbox bytes"))?;
        sqlx::query(
            "INSERT INTO aequora_feed_broker_routes (consumer_id,destination) VALUES($1,$2)
             ON CONFLICT DO NOTHING",
        )
        .bind(cursor.consumer_id.as_uuid())
        .bind(self.destination)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        let bound: String = sqlx::query_scalar(
            "SELECT destination FROM aequora_feed_broker_routes WHERE consumer_id=$1",
        )
        .bind(cursor.consumer_id.as_uuid())
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if bound != self.destination {
            return Err(FeedError::VisibilityDenied);
        }
        sqlx::query(
            "INSERT INTO aequora_feed_broker_outbox
             (consumer_id,authority_epoch,after_sequence,through_sequence,source_digest,payload,digest)
             VALUES ($1,$2,$3,$4,$5,$6,$7)",
        )
        .bind(cursor.consumer_id.as_uuid())
        .bind(number(cursor.authority_epoch.get())?)
        .bind(number(batch.after.0)?)
        .bind(number(cursor.sequence.0)?)
        .bind(source_digest.as_slice())
        .bind(payload)
        .bind(blake3::hash(payload).as_bytes().as_slice())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }
}

pub(super) async fn verify_checkpoint_handoff(
    tx: &mut Transaction<'_, Postgres>,
    target: ConsumerCursor,
    batch: &FeedBatch,
) -> Result<(), FeedError> {
    let permitted: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT 1 FROM aequora_feed_broker_routes WHERE consumer_id=$1)
             OR EXISTS(SELECT 1 FROM aequora_feed_broker_outbox
                 WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3
                   AND after_sequence=$4 AND source_digest=$5)",
    )
    .bind(target.consumer_id.as_uuid())
    .bind(number(target.authority_epoch.get())?)
    .bind(number(target.sequence.0)?)
    .bind(number(batch.after.0)?)
    .bind(FeedBatchManifest::from_batch(batch).root_digest.as_slice())
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if !permitted {
        return Err(FeedError::BrokerPublicationNotDurable);
    }
    Ok(())
}

impl PostgresFeedStore {
    /// Atomically checkpoints a canonical internal prefix and queues its minimized publication.
    /// The host supplies the authorized external policy for the same consumer identity and a
    /// minimized event for each selected event. Use a dedicated internal cursor for this path.
    pub async fn checkpoint_broker_outbox(
        &self,
        request: AckRequest,
        batch: &FeedBatch,
        lease: &ConsumerLease,
        external_policy: &ConsumerRegistration,
        destination: &str,
        events: Vec<IntegrationEvent>,
    ) -> Result<ConsumerCursor, FeedError> {
        verify_publication(external_policy, batch, &events)?;
        if destination.trim().is_empty() || destination.len() > 256 {
            return Err(FeedError::InvalidRegistration("broker destination"));
        }
        self.checkpoint_with(
            request,
            batch,
            lease,
            &BrokerOutbox {
                policy: external_policy,
                destination,
                events,
            },
        )
        .await
    }

    /// Attempts the oldest unresolved publication once. An attempted row remains blocked
    /// until a trusted broker receipt confirms it. There is no implicit resend.
    pub async fn publish_next_broker_outbox(
        &self,
        consumer: ConsumerId,
        destination: &str,
        broker: &dyn BrokerAdapter,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let Some(publication) = self
            .begin_broker_attempt(consumer, destination, None)
            .await?
        else {
            return Ok(None);
        };
        let receipt = broker
            .publish(&publication.manifest, &publication.events)
            .await?;
        self.confirm_broker_outbox(publication.cursor, destination, receipt)
            .await?;
        Ok(Some(publication.cursor))
    }

    /// Records exact receipt evidence returned by the broker or reconciled by a trusted host.
    /// This method performs no delivery. Exact retries preserve the original receipt.
    pub async fn confirm_broker_outbox(
        &self,
        boundary: ConsumerCursor,
        destination: &str,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        self.confirm_broker_attempt(boundary, destination, None, receipt)
            .await
    }

    async fn confirm_broker_attempt(
        &self,
        boundary: ConsumerCursor,
        destination: &str,
        attempt: Option<&FencedBrokerAttempt>,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        self.verify_timeline(&boundary)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, boundary.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        let row = sqlx::query(
            "SELECT payload,digest,attempting,attempt_id,retry_authorized,receipt,disposition_operation_id
             FROM aequora_feed_broker_outbox
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3 FOR UPDATE",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let publication = decode_publication(&row, boundary)?;
        if publication.destination != destination {
            return Err(FeedError::VisibilityDenied);
        }
        if !row.try_get::<bool, _>("attempting").map_err(db_error)?
            || row
                .try_get::<Option<Uuid>, _>("disposition_operation_id")
                .map_err(db_error)?
                .is_some()
            || row
                .try_get::<Option<Uuid>, _>("attempt_id")
                .map_err(db_error)?
                != attempt.map(|attempt| attempt.id)
            || row
                .try_get::<bool, _>("retry_authorized")
                .map_err(db_error)?
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        if attempt.is_some_and(|attempt| attempt.manifest != publication.manifest) {
            return Err(FeedError::CheckpointConflict);
        }
        let bytes = publication.receipt_bytes(&receipt)?;
        if let Some(saved) = row
            .try_get::<Option<Vec<u8>>, _>("receipt")
            .map_err(db_error)?
        {
            if saved != bytes {
                return Err(FeedError::CheckpointConflict);
            }
        } else {
            sqlx::query(
                "UPDATE aequora_feed_broker_outbox SET receipt=$4
                 WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
            )
            .bind(boundary.consumer_id.as_uuid())
            .bind(number(boundary.authority_epoch.get())?)
            .bind(number(boundary.sequence.0)?)
            .bind(bytes)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)
    }

    /// Resolves an attempted prior-epoch head with an independently approved exact broker
    /// receipt. This preserves the cursor, performs no delivery, and supports exact replay.
    pub async fn recover_broker_outbox(
        &self,
        review: &BrokerOutboxRecovery,
    ) -> Result<(), FeedError> {
        let boundary = review.boundary;
        self.verify_broker_lineage(boundary)?;
        if boundary.authority_epoch == self.authority.epoch {
            return Err(FeedError::ResetNotAuthorized);
        }
        let digest = review.digest()?;
        let admin = review.admin_operation_id.as_uuid();
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, boundary.consumer_id).await?;
        self.verify_broker_lineage(current.cursor)?;
        if current.tenant != review.tenant {
            return Err(FeedError::TenantDenied);
        }
        let row = sqlx::query(
            "SELECT payload,digest,receipt,recovery_operation_id,recovery_digest,disposition_operation_id
             FROM aequora_feed_broker_outbox
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3 FOR UPDATE",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        if row
            .try_get::<Option<Uuid>, _>("disposition_operation_id")
            .map_err(db_error)?
            .is_some()
        {
            return Err(FeedError::UnsafeSkip);
        }
        let publication = decode_publication(&row, boundary)?;
        if publication.destination != review.destination || publication.manifest != review.manifest
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        let receipt = publication.receipt_bytes(&review.receipt)?;
        if let Some(saved) = row
            .try_get::<Option<Vec<u8>>, _>("receipt")
            .map_err(db_error)?
        {
            let saved_admin: Option<uuid::Uuid> =
                row.try_get("recovery_operation_id").map_err(db_error)?;
            let saved_digest: Option<Vec<u8>> = row.try_get("recovery_digest").map_err(db_error)?;
            if saved == receipt
                && saved_admin == Some(admin)
                && saved_digest.as_deref() == Some(digest.as_slice())
            {
                return Ok(());
            }
            return Err(FeedError::ResetNotAuthorized);
        }
        let Some(BrokerHead {
            publication: head,
            attempting: true,
            retry_authorized: false,
            ..
        }) = load_head(&mut tx, current.cursor).await?
        else {
            return Err(FeedError::BrokerPublicationNotDurable);
        };
        if head.cursor != boundary {
            return Err(FeedError::CheckpointConflict);
        }
        recovery::verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.target(digest),
        )
        .await?;
        sqlx::query(
            "UPDATE aequora_feed_broker_outbox SET receipt=$4,recovery_operation_id=$5,recovery_digest=$6
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .bind(receipt)
        .bind(admin)
        .bind(digest.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    /// Reads the unresolved head for a trusted host's reconciliation workflow.
    pub async fn pending_broker_outbox(
        &self,
        consumer: ConsumerId,
    ) -> Result<Option<PendingBrokerPublication>, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_broker_lineage(current.cursor)?;
        let status = load_head(&mut tx, current.cursor).await?.map(
            |BrokerHead {
                 publication,
                 attempting,
                 ..
             }| PendingBrokerPublication {
                cursor: publication.cursor,
                destination: publication.destination,
                manifest: publication.manifest,
                event_ids: publication
                    .events
                    .into_iter()
                    .map(|event| event.event_id)
                    .collect(),
                attempting,
            },
        );
        tx.commit().await.map_err(db_error)?;
        Ok(status)
    }

    fn verify_broker_lineage(&self, cursor: ConsumerCursor) -> Result<(), FeedError> {
        if cursor.authority_id != self.authority.authority_id
            || cursor.authority_epoch > self.authority.epoch
        {
            return Err(FeedError::AuthorityRollback);
        }
        Ok(())
    }

    async fn begin_broker_attempt(
        &self,
        consumer: ConsumerId,
        destination: &str,
        attempt_id: Option<Uuid>,
    ) -> Result<Option<Publication>, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        let Some(head) = load_head(&mut tx, current.cursor).await? else {
            tx.commit().await.map_err(db_error)?;
            return Ok(None);
        };
        let cursor = head.publication.cursor;
        self.verify_timeline(&cursor)?;
        if (head.attempting && !head.retry_authorized)
            || cursor.sequence > current.cursor.sequence
            || (head.attempt_id.is_some() && attempt_id.is_none())
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        if head.publication.destination != destination {
            return Err(FeedError::VisibilityDenied);
        }
        sqlx::query(
            "UPDATE aequora_feed_broker_outbox SET attempting=TRUE,attempt_id=$4,retry_authorized=FALSE
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
        )
        .bind(consumer.as_uuid())
        .bind(number(cursor.authority_epoch.get())?)
        .bind(number(cursor.sequence.0)?)
        .bind(attempt_id)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(Some(head.publication))
    }
}

async fn load_head(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
) -> Result<Option<BrokerHead>, FeedError> {
    let row = sqlx::query(
        "SELECT authority_epoch,through_sequence,payload,digest,attempting,attempt_id,retry_authorized FROM aequora_feed_broker_outbox
         WHERE consumer_id=$1 AND receipt IS NULL AND disposition_operation_id IS NULL
         ORDER BY authority_epoch,through_sequence LIMIT 1 FOR UPDATE",
    ).bind(cursor.consumer_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some(row) = row else { return Ok(None) };
    let epoch = AuthorityEpoch::new(unsigned(row.try_get("authority_epoch").map_err(db_error)?)?)
        .map_err(|_| FeedError::WrongEpochOrOrder)?;
    if epoch > cursor.authority_epoch {
        return Err(FeedError::AuthorityRollback);
    }
    let cursor = ConsumerCursor {
        authority_epoch: epoch,
        sequence: Sequence(unsigned(
            row.try_get("through_sequence").map_err(db_error)?,
        )?),
        ..cursor
    };
    let publication = decode_publication(&row, cursor)?;
    Ok(Some(BrokerHead {
        publication,
        attempting: row.try_get("attempting").map_err(db_error)?,
        attempt_id: row.try_get("attempt_id").map_err(db_error)?,
        retry_authorized: row.try_get("retry_authorized").map_err(db_error)?,
    }))
}

impl Publication {
    fn receipt_bytes(&self, receipt: &BrokerReceipt) -> Result<Vec<u8>, FeedError> {
        if receipt.publication_id.len() > MAX_PUBLICATION_ID_BYTES {
            return Err(FeedError::LimitExceeded("broker publication ID"));
        }
        receipt.validate(&self.events)?;
        postcard::to_allocvec(receipt).map_err(|_| FeedError::BrokerPublicationNotDurable)
    }
}

fn verify_publication(
    policy: &ConsumerRegistration,
    batch: &FeedBatch,
    events: &[IntegrationEvent],
) -> Result<(), FeedError> {
    policy.validate()?;
    if policy.delivery_mode != DeliveryMode::BrokerPublication
        || policy.visibility == FeedVisibility::InternalOnly
        || policy.consumer_id != batch.consumer_id
        || events.len() != batch.events.len()
    {
        return Err(FeedError::VisibilityDenied);
    }
    let mut bytes = 0usize;
    for (event, source) in events.iter().zip(&batch.events) {
        event.validate(policy)?;
        if !policy.filter.matches(source, &policy.authorization)
            || event.visibility != policy.visibility
            || event.event_id != source.event_id
            || event.tenant_id != source.tenant_id
        {
            return Err(FeedError::VisibilityDenied);
        }
        bytes = bytes
            .checked_add(event.minimized_payload.len())
            .ok_or(FeedError::ArithmeticOverflow)?;
        if bytes > MAX_PUBLICATION_BYTES
            || bytes > policy.batch.max_bytes
            || events.len() > policy.batch.max_events
        {
            return Err(FeedError::LimitExceeded("broker payload"));
        }
    }
    Ok(())
}

fn decode_publication(
    row: &sqlx::postgres::PgRow,
    cursor: ConsumerCursor,
) -> Result<Publication, FeedError> {
    let bytes: &[u8] = row.try_get("payload").map_err(db_error)?;
    let digest: &[u8] = row.try_get("digest").map_err(db_error)?;
    if digest != blake3::hash(bytes).as_bytes() {
        return Err(FeedError::BrokerPublicationNotDurable);
    }
    let (publication, rest): (Publication, _) =
        postcard::take_from_bytes(bytes).map_err(|_| FeedError::BrokerPublicationNotDurable)?;
    if publication.cursor != cursor || !rest.is_empty() || publication.events.is_empty() {
        return Err(FeedError::BrokerPublicationNotDurable);
    }
    Ok(publication)
}
