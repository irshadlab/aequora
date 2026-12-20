//! Durable broker handoff for a tenant's ordered cross-scope cursor.

use aequora_protocol::feed::{
    BrokerAdapter, BrokerReceipt, ConsumerCursor, ConsumerId, ConsumerRegistration,
    FeedBatchManifest, FeedError, FencedBrokerAdapter, FencedBrokerAttempt, IntegrationEvent,
};
use aequora_types::{AuthorityEpoch, Sequence, SyncScopeId, TenantId};
use sqlx::{Postgres, Row, Transaction, postgres::PgRow, types::Uuid};

use super::ordered::OrderedEffect;
use super::{
    OrderedArchiveLookup, OrderedHistoryBoundary, OrderedScopeEvent, PendingBrokerPublication,
    PostgresFeedStore, db_error, number, unsigned,
};

pub(crate) const MIGRATION_0036: &str = r"
CREATE TABLE aequora_ordered_broker_routes (
    consumer_id uuid PRIMARY KEY REFERENCES aequora_ordered_feed_consumers,
    destination text NOT NULL CHECK (octet_length(destination) BETWEEN 1 AND 256)
);
CREATE TABLE aequora_ordered_broker_outbox (
    consumer_id uuid NOT NULL REFERENCES aequora_ordered_broker_routes,
    position bigint NOT NULL CHECK (position > 0),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 1048576),
    digest bytea NOT NULL CHECK (octet_length(digest)=32),
    attempting boolean NOT NULL DEFAULT false,
    receipt bytea CHECK (octet_length(receipt) <= 65536),
    PRIMARY KEY (consumer_id,position),
    CHECK (receipt IS NULL OR attempting)
);
CREATE INDEX aequora_ordered_broker_pending
    ON aequora_ordered_broker_outbox (consumer_id,position) WHERE receipt IS NULL;
";

pub(crate) const MIGRATION_0037: &str = r"
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN attempt_id uuid;
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN retry_authorized boolean NOT NULL DEFAULT false;
ALTER TABLE aequora_ordered_broker_outbox ADD CHECK (attempt_id IS NULL OR attempting);
ALTER TABLE aequora_ordered_broker_outbox ADD CHECK (
    NOT retry_authorized OR (attempt_id IS NOT NULL AND receipt IS NULL)
);
CREATE UNIQUE INDEX aequora_ordered_broker_attempt_id
    ON aequora_ordered_broker_outbox (attempt_id) WHERE attempt_id IS NOT NULL;
CREATE TABLE aequora_ordered_broker_retry_reviews (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    consumer_id uuid NOT NULL REFERENCES aequora_ordered_broker_routes,
    attempt_id uuid NOT NULL UNIQUE,
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32),
    proof bytea NOT NULL CHECK (octet_length(proof) BETWEEN 1 AND 4096)
);
";

pub(crate) const MIGRATION_0038: &str = r"
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN authority_epoch bigint;
UPDATE aequora_ordered_broker_outbox o SET authority_epoch=c.authority_epoch
    FROM aequora_ordered_feed_consumers c WHERE o.consumer_id=c.consumer_id;
ALTER TABLE aequora_ordered_broker_outbox ALTER COLUMN authority_epoch SET NOT NULL;
ALTER TABLE aequora_ordered_broker_outbox ADD CHECK (authority_epoch > 0);
ALTER TABLE aequora_ordered_broker_outbox DROP CONSTRAINT aequora_ordered_broker_outbox_pkey;
ALTER TABLE aequora_ordered_broker_outbox ADD PRIMARY KEY (consumer_id,authority_epoch,position);
DROP INDEX aequora_ordered_broker_pending;
CREATE INDEX aequora_ordered_broker_pending
    ON aequora_ordered_broker_outbox (consumer_id,authority_epoch,position) WHERE receipt IS NULL;
CREATE TABLE aequora_ordered_broker_rollovers (
    consumer_id uuid NOT NULL REFERENCES aequora_ordered_broker_routes,
    source_epoch bigint NOT NULL CHECK (source_epoch > 0),
    source_position bigint NOT NULL CHECK (source_position >= 0),
    target_epoch bigint NOT NULL CHECK (target_epoch > source_epoch),
    admin_operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations(operation_id),
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32),
    PRIMARY KEY (consumer_id,source_epoch),
    UNIQUE (consumer_id,target_epoch)
);
";

pub(crate) const MIGRATION_0039: &str = r"
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN recovery_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN recovery_digest bytea;
ALTER TABLE aequora_ordered_broker_outbox ADD CHECK (
    (recovery_operation_id IS NULL AND recovery_digest IS NULL) OR
    (recovery_operation_id IS NOT NULL AND recovery_digest IS NOT NULL
        AND octet_length(recovery_digest)=32 AND receipt IS NOT NULL)
);
CREATE UNIQUE INDEX aequora_ordered_broker_recovery_operation
    ON aequora_ordered_broker_outbox(recovery_operation_id) WHERE recovery_operation_id IS NOT NULL;
";

pub(crate) const MIGRATION_0041: &str = r"
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN disposition_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN disposition_digest bytea;
ALTER TABLE aequora_ordered_broker_outbox ADD COLUMN disposition_review bytea;
ALTER TABLE aequora_ordered_broker_outbox ADD CHECK (
    num_nonnulls(disposition_operation_id,disposition_digest,disposition_review)=0 OR
    (num_nonnulls(disposition_operation_id,disposition_digest,disposition_review)=3
        AND octet_length(disposition_digest)=32 AND octet_length(disposition_review) BETWEEN 1 AND 4096
        AND receipt IS NULL AND NOT retry_authorized)
);
CREATE UNIQUE INDEX aequora_ordered_broker_disposition_operation
    ON aequora_ordered_broker_outbox(disposition_operation_id) WHERE disposition_operation_id IS NOT NULL;
DROP INDEX aequora_ordered_broker_pending;
CREATE INDEX aequora_ordered_broker_pending
    ON aequora_ordered_broker_outbox (consumer_id,authority_epoch,position)
    WHERE receipt IS NULL AND disposition_operation_id IS NULL;
";

mod disposition;
pub use disposition::OrderedBrokerDisposition;
mod prior_receipt;
pub use prior_receipt::OrderedBrokerReceiptRecovery;
mod retry;
mod rollover;
pub use rollover::OrderedBrokerRollover;

/// Maps one selected source event to an authorized minimized payload.
/// The mapper runs inside the ordered checkpoint transaction and must never perform I/O.
pub type OrderedBrokerMapper<'a> =
    dyn Fn(&OrderedScopeEvent) -> Result<IntegrationEvent, FeedError> + Send + Sync + 'a;

pub(super) async fn stage_ordered_publications(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
    policy: &ConsumerRegistration,
    entries: &[OrderedScopeEvent],
    mapper: &OrderedBrokerMapper<'_>,
) -> Result<(), FeedError> {
    let mut total = 0usize;
    for entry in entries {
        let event = mapper(entry)?;
        event.validate(policy)?;
        if event.event_id != entry.event.event_id
            || event.tenant_id != entry.event.tenant_id
            || event.visibility != policy.visibility
        {
            return Err(FeedError::VisibilityDenied);
        }
        if event.minimized_payload.len() > super::broker::MAX_PUBLICATION_BYTES {
            return Err(FeedError::LimitExceeded("ordered broker payload"));
        }
        let source = postcard::to_allocvec(&(
            cursor.authority_id,
            entry.scope,
            entry.event.sequence,
            entry.event.payload_digest,
            &event,
        ))
        .map_err(|_| FeedError::EffectNotDurable)?;
        let manifest = FeedBatchManifest {
            consumer_id: cursor.consumer_id,
            authority_epoch: cursor.authority_epoch,
            start_sequence: entry.position,
            end_sequence: entry.position,
            root_digest: blake3::derive_key("aequora/feed-ordered-broker/v1", &source),
        };
        let payload =
            postcard::to_allocvec(&(&manifest, &event)).map_err(|_| FeedError::EffectNotDurable)?;
        total = total
            .checked_add(payload.len())
            .ok_or(FeedError::ArithmeticOverflow)?;
        if payload.len() > super::broker::MAX_PUBLICATION_BYTES || total > policy.batch.max_bytes {
            return Err(FeedError::LimitExceeded("ordered broker payload"));
        }
        sqlx::query(
            "INSERT INTO aequora_ordered_broker_outbox
                     (consumer_id,authority_epoch,position,payload,digest) VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(cursor.consumer_id.as_uuid())
        .bind(number(cursor.authority_epoch.get())?)
        .bind(number(entry.position.0)?)
        .bind(&payload)
        .bind(blake3::hash(&payload).as_bytes().as_slice())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    }
    Ok(())
}

impl PostgresFeedStore {
    /// Binds a new cross-scope consumer to one broker route and authority epoch.
    /// Historical registration requires the same explicit permissions as internal replay.
    pub async fn register_ordered_broker_scopes(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scopes: &[SyncScopeId],
        boundary: Option<OrderedHistoryBoundary>,
        destination: &str,
    ) -> Result<Sequence, FeedError> {
        if destination.trim().is_empty() || destination.len() > 256 || destination.contains('\0') {
            return Err(FeedError::InvalidRegistration("broker destination"));
        }
        if boundary.is_some_and(|boundary| {
            boundary.authority_id != self.authority.authority_id
                || boundary.authority_epoch != self.authority.epoch
        }) {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        self.register_ordered_at(
            registration,
            tenant,
            scopes,
            boundary.map(|boundary| boundary.after),
            Some(destination),
        )
        .await
    }

    /// Queues minimized events and moves the cross-scope checkpoint atomically.
    /// An optional bounded archive lookup supplies compacted positions.
    pub async fn checkpoint_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        lookup: Option<OrderedArchiveLookup<'_>>,
        mapper: &OrderedBrokerMapper<'_>,
    ) -> Result<Sequence, FeedError> {
        let archives = if let Some(lookup) = lookup {
            self.load_ordered_archives(tenant, consumer, expected, lookup)
                .await?
        } else {
            Vec::new()
        };
        self.checkpoint_ordered_scopes(
            tenant,
            consumer,
            expected,
            &archives,
            OrderedEffect::Broker(mapper),
        )
        .await
    }

    /// Reads the oldest unresolved publication for trusted receipt reconciliation.
    pub async fn pending_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
    ) -> Result<Option<PendingBrokerPublication>, FeedError> {
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_ordered_broker(&mut tx, tenant, consumer, destination)
            .await?;
        let pending = load_head(&mut tx, cursor)
            .await?
            .map(|head| PendingBrokerPublication {
                cursor: head.cursor,
                destination: destination.to_owned(),
                manifest: head.manifest,
                event_ids: vec![head.event.event_id],
                attempting: head.attempting,
            });
        tx.commit().await.map_err(db_error)?;
        Ok(pending)
    }

    /// Starts only the oldest unresolved position. An ambiguous send blocks all later
    /// publications until a trusted host reconciles its receipt. No implicit retry occurs.
    pub async fn publish_next_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        broker: &dyn BrokerAdapter,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let Some(head) = self
            .begin_ordered_attempt(tenant, consumer, destination, None)
            .await?
        else {
            return Ok(None);
        };
        let receipt = broker
            .publish(&head.manifest, std::slice::from_ref(&head.event))
            .await?;
        self.confirm_ordered_broker_outbox(tenant, head.cursor, destination, receipt)
            .await?;
        Ok(Some(head.cursor))
    }

    /// Dispatches the unresolved head with a fresh attempt ID committed before provider I/O.
    pub async fn publish_next_fenced_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        broker: &dyn FencedBrokerAdapter,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let id = Uuid::now_v7();
        let Some(head) = self
            .begin_ordered_attempt(tenant, consumer, destination, Some(id))
            .await?
        else {
            return Ok(None);
        };
        let attempt = head.attempt(id, destination);
        let receipt = broker
            .publish_fenced(&attempt, std::slice::from_ref(&head.event))
            .await?;
        self.confirm_fenced_ordered_broker_outbox(tenant, &attempt, receipt)
            .await?;
        Ok(Some(head.cursor))
    }

    /// Runs an ordered broker worker until the host's cancellation-aware cadence stops.
    /// Ambiguous publication exits the worker immediately; only reviewed reconciliation
    /// may unblock that attempt. No implicit retry or later-position dispatch occurs.
    ///
    /// # Errors
    /// Returns the first store, authority or provider failure.
    pub async fn run_fenced_ordered_broker_worker<Wait>(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        broker: &dyn FencedBrokerAdapter,
        mut wait_to_poll: impl FnMut() -> Wait + Send,
        mut observe: impl FnMut(ConsumerCursor) + Send,
    ) -> Result<(), FeedError>
    where
        Wait: std::future::Future<Output = bool> + Send,
    {
        while wait_to_poll().await {
            if let Some(cursor) = self
                .publish_next_fenced_ordered_broker_outbox(tenant, consumer, destination, broker)
                .await?
            {
                observe(cursor);
            }
        }
        Ok(())
    }

    /// Confirms a fenced publication only for the exact current attempt.
    pub async fn confirm_fenced_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        attempt: &FencedBrokerAttempt,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        self.confirm_ordered_attempt(
            tenant,
            attempt.boundary,
            &attempt.destination,
            Some(attempt),
            receipt,
        )
        .await
    }

    async fn begin_ordered_attempt(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        attempt_id: Option<Uuid>,
    ) -> Result<Option<OrderedPublication>, FeedError> {
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_ordered_broker(&mut tx, tenant, consumer, destination)
            .await?;
        let Some(head) = load_head(&mut tx, cursor).await? else {
            return Ok(None);
        };
        if head.cursor.authority_epoch != cursor.authority_epoch
            || (head.attempting && !head.retry_authorized)
            || (head.attempt_id.is_some() && attempt_id.is_none())
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        sqlx::query(
            "UPDATE aequora_ordered_broker_outbox SET attempting=true,attempt_id=$4,retry_authorized=false
                     WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3",
        )
        .bind(consumer.as_uuid())
        .bind(number(head.cursor.authority_epoch.get())?)
        .bind(number(head.cursor.sequence.0)?)
        .bind(attempt_id)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(Some(head))
    }

    /// Stores exact durable receipt evidence for a previously attempted position.
    /// A trusted host may use this after an ambiguous return from the broker.
    pub async fn confirm_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        boundary: ConsumerCursor,
        destination: &str,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        self.confirm_ordered_attempt(tenant, boundary, destination, None, receipt)
            .await
    }

    async fn confirm_ordered_attempt(
        &self,
        tenant: TenantId,
        boundary: ConsumerCursor,
        destination: &str,
        attempt: Option<&FencedBrokerAttempt>,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_ordered_broker(&mut tx, tenant, boundary.consumer_id, destination)
            .await?;
        let limit = publication_limit(&mut tx, cursor, boundary.authority_epoch).await?;
        if boundary.authority_id != cursor.authority_id || boundary.sequence > limit.sequence {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let row = sqlx::query(
            "SELECT position,payload,digest,attempting,attempt_id,retry_authorized,receipt,disposition_operation_id
             FROM aequora_ordered_broker_outbox WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3 FOR UPDATE",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let publication = decode_publication(&row, limit)?;
        if row
            .try_get::<Option<Uuid>, _>("disposition_operation_id")
            .map_err(db_error)?
            .is_some()
            || !publication.attempting
            || publication.retry_authorized
            || publication.attempt_id != attempt.map(|attempt| attempt.id)
            || attempt
                .is_some_and(|attempt| publication.attempt(attempt.id, destination) != *attempt)
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        if receipt.publication_id.len() > super::broker::MAX_PUBLICATION_ID_BYTES {
            return Err(FeedError::LimitExceeded("broker publication ID"));
        }
        receipt.validate(std::slice::from_ref(&publication.event))?;
        let bytes = super::encode(&receipt)?;
        if let Some(saved) = row
            .try_get::<Option<Vec<u8>>, _>("receipt")
            .map_err(db_error)?
        {
            if saved != bytes {
                return Err(FeedError::CheckpointConflict);
            }
        } else {
            if boundary.authority_epoch != cursor.authority_epoch {
                return Err(FeedError::MissingRecoveryBoundary);
            }
            sqlx::query(
                "UPDATE aequora_ordered_broker_outbox SET receipt=$4
                         WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3",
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

    async fn lock_ordered_broker(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
    ) -> Result<ConsumerCursor, FeedError> {
        let cursor = self
            .lock_ordered_broker_route(tx, tenant, consumer, destination)
            .await?;
        self.verify_timeline(&cursor)?;
        Ok(cursor)
    }

    async fn lock_ordered_broker_route(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
    ) -> Result<ConsumerCursor, FeedError> {
        let (bound, epoch, position): (String, i64, i64) = sqlx::query_as(
            "SELECT r.destination,c.authority_epoch,c.offset_order
             FROM aequora_ordered_feed_consumers c JOIN aequora_ordered_broker_routes r USING (consumer_id)
             WHERE c.tenant_id=$1 AND c.consumer_id=$2 AND c.authority_id=$3
             FOR UPDATE OF c",
        ).bind(tenant.as_uuid()).bind(consumer.as_uuid())
            .bind(self.authority.authority_id.as_uuid())
            .fetch_optional(&mut **tx).await.map_err(db_error)?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if bound != destination {
            return Err(FeedError::VisibilityDenied);
        }
        Ok(ConsumerCursor {
            consumer_id: consumer,
            authority_id: self.authority.authority_id,
            authority_epoch: AuthorityEpoch::new(unsigned(epoch)?)
                .map_err(|_| FeedError::WrongEpochOrOrder)?,
            sequence: Sequence(unsigned(position)?),
        })
    }
}

struct OrderedPublication {
    cursor: ConsumerCursor,
    manifest: FeedBatchManifest,
    event: IntegrationEvent,
    attempting: bool,
    attempt_id: Option<Uuid>,
    retry_authorized: bool,
}

impl OrderedPublication {
    fn attempt(&self, id: Uuid, destination: &str) -> FencedBrokerAttempt {
        FencedBrokerAttempt {
            id,
            boundary: self.cursor,
            destination: destination.to_owned(),
            manifest: self.manifest.clone(),
        }
    }
}

async fn load_head(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
) -> Result<Option<OrderedPublication>, FeedError> {
    let row = sqlx::query(
        "SELECT authority_epoch,position,payload,digest,attempting,attempt_id,retry_authorized FROM aequora_ordered_broker_outbox
         WHERE consumer_id=$1 AND receipt IS NULL AND disposition_operation_id IS NULL ORDER BY authority_epoch,position LIMIT 1 FOR UPDATE",
    )
    .bind(cursor.consumer_id.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    let Some(row) = row else { return Ok(None) };
    let epoch = AuthorityEpoch::new(unsigned(row.try_get("authority_epoch").map_err(db_error)?)?)
        .map_err(|_| FeedError::WrongEpochOrOrder)?;
    let limit = publication_limit(tx, cursor, epoch).await?;
    decode_publication(&row, limit).map(Some)
}

async fn publication_limit(
    tx: &mut Transaction<'_, Postgres>,
    current: ConsumerCursor,
    epoch: AuthorityEpoch,
) -> Result<ConsumerCursor, FeedError> {
    if epoch == current.authority_epoch {
        return Ok(current);
    }
    let position: i64 = sqlx::query_scalar(
        "SELECT source_position FROM aequora_ordered_broker_rollovers
         WHERE consumer_id=$1 AND source_epoch=$2 AND target_epoch<=$3",
    )
    .bind(current.consumer_id.as_uuid())
    .bind(number(epoch.get())?)
    .bind(number(current.authority_epoch.get())?)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(FeedError::MissingRecoveryBoundary)?;
    Ok(ConsumerCursor {
        authority_epoch: epoch,
        sequence: Sequence(unsigned(position)?),
        ..current
    })
}

fn decode_publication(
    row: &PgRow,
    cursor: ConsumerCursor,
) -> Result<OrderedPublication, FeedError> {
    let payload: &[u8] = row.try_get("payload").map_err(db_error)?;
    let digest: &[u8] = row.try_get("digest").map_err(db_error)?;
    let sequence = Sequence(unsigned(row.try_get("position").map_err(db_error)?)?);
    if digest != blake3::hash(payload).as_bytes() || sequence > cursor.sequence {
        return Err(FeedError::BrokerPublicationNotDurable);
    }
    let ((manifest, event), rest): ((FeedBatchManifest, IntegrationEvent), _) =
        postcard::take_from_bytes(payload).map_err(|_| FeedError::BrokerPublicationNotDurable)?;
    if !rest.is_empty()
        || manifest.consumer_id != cursor.consumer_id
        || manifest.authority_epoch != cursor.authority_epoch
        || manifest.start_sequence != sequence
        || manifest.end_sequence != sequence
    {
        return Err(FeedError::BrokerPublicationNotDurable);
    }
    Ok(OrderedPublication {
        cursor: ConsumerCursor { sequence, ..cursor },
        manifest,
        event,
        attempting: row.try_get("attempting").map_err(db_error)?,
        attempt_id: row.try_get("attempt_id").map_err(db_error)?,
        retry_authorized: row.try_get("retry_authorized").map_err(db_error)?,
    })
}
