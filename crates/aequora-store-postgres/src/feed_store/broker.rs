//! Minimized broker publication through a durable feed checkpoint outbox.

use aequora_protocol::feed::{
    AckRequest, BrokerAdapter, BrokerReceipt, ConsumerCursor, ConsumerId, ConsumerLease,
    ConsumerRegistration, DeliveryMode, FeedBatch, FeedBatchManifest, FeedError, FeedVisibility,
    IntegrationEvent,
};
use aequora_types::{EventId, Sequence};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};

use super::{
    PostgresFeedProjection, PostgresFeedStore, db_error, lock_consumer, number, require_active,
    unsigned,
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

const MAX_PUBLICATION_BYTES: usize = 1024 * 1024;
const MAX_PUBLICATION_ID_BYTES: usize = 1_024;

#[derive(Serialize, Deserialize)]
struct Publication {
    cursor: ConsumerCursor,
    destination: String,
    manifest: FeedBatchManifest,
    events: Vec<IntegrationEvent>,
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
        let Some(publication) = self.begin_broker_attempt(consumer, destination).await? else {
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
        self.verify_timeline(&boundary)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, boundary.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        let row = sqlx::query(
            "SELECT payload,digest,attempting,receipt FROM aequora_feed_broker_outbox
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
        if !row.try_get::<bool, _>("attempting").map_err(db_error)? {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        receipt.validate(&publication.events)?;
        if receipt.publication_id.len() > MAX_PUBLICATION_ID_BYTES {
            return Err(FeedError::LimitExceeded("broker publication ID"));
        }
        let bytes =
            postcard::to_allocvec(&receipt).map_err(|_| FeedError::BrokerPublicationNotDurable)?;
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

    /// Reads the unresolved head for a trusted host's reconciliation workflow.
    pub async fn pending_broker_outbox(
        &self,
        consumer: ConsumerId,
    ) -> Result<Option<PendingBrokerPublication>, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        let status = load_head(&mut tx, current.cursor)
            .await?
            .map(|(publication, attempting)| PendingBrokerPublication {
                cursor: publication.cursor,
                destination: publication.destination,
                manifest: publication.manifest,
                event_ids: publication
                    .events
                    .into_iter()
                    .map(|event| event.event_id)
                    .collect(),
                attempting,
            });
        tx.commit().await.map_err(db_error)?;
        Ok(status)
    }

    async fn begin_broker_attempt(
        &self,
        consumer: ConsumerId,
        destination: &str,
    ) -> Result<Option<Publication>, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        let Some((publication, attempting)) = load_head(&mut tx, current.cursor).await? else {
            tx.commit().await.map_err(db_error)?;
            return Ok(None);
        };
        let cursor = publication.cursor;
        if attempting || cursor.sequence > current.cursor.sequence {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        if publication.destination != destination {
            return Err(FeedError::VisibilityDenied);
        }
        sqlx::query(
            "UPDATE aequora_feed_broker_outbox SET attempting=TRUE
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
        )
        .bind(consumer.as_uuid())
        .bind(number(cursor.authority_epoch.get())?)
        .bind(number(cursor.sequence.0)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(Some(publication))
    }
}

async fn load_head(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
) -> Result<Option<(Publication, bool)>, FeedError> {
    let row = sqlx::query(
        "SELECT authority_epoch,through_sequence,payload,digest,attempting FROM aequora_feed_broker_outbox
         WHERE consumer_id=$1 AND receipt IS NULL ORDER BY authority_epoch,through_sequence LIMIT 1 FOR UPDATE",
    ).bind(cursor.consumer_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some(row) = row else { return Ok(None) };
    if row.try_get::<i64, _>("authority_epoch").map_err(db_error)?
        != number(cursor.authority_epoch.get())?
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    let cursor = ConsumerCursor {
        sequence: Sequence(unsigned(
            row.try_get("through_sequence").map_err(db_error)?,
        )?),
        ..cursor
    };
    let publication = decode_publication(&row, cursor)?;
    Ok(Some((
        publication,
        row.try_get("attempting").map_err(db_error)?,
    )))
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
