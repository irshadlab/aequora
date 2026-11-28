//! Reviewed retry for broker attempts that the destination has irrevocably fenced.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    BrokerNonDeliveryProof, BrokerReceipt, ConsumerCursor, ConsumerId, FeedError,
    FencedBrokerAdapter, FencedBrokerAttempt,
};
use aequora_types::TenantId;
use serde::Serialize;
use uuid::Uuid;

use super::{
    BrokerHead, MAX_PUBLICATION_ID_BYTES, PostgresFeedStore, db_error, encode, load_head,
    lock_consumer, recovery,
};

pub(crate) const MIGRATION_0023: &str = r"
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN attempt_id uuid;
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN retry_authorized boolean NOT NULL DEFAULT FALSE;
ALTER TABLE aequora_feed_broker_outbox ADD CONSTRAINT aequora_feed_broker_retry_pending
    CHECK (NOT retry_authorized OR (attempting AND attempt_id IS NOT NULL AND receipt IS NULL));
CREATE UNIQUE INDEX aequora_feed_broker_attempt_id
    ON aequora_feed_broker_outbox(attempt_id) WHERE attempt_id IS NOT NULL;
CREATE TABLE aequora_feed_broker_retry_reviews (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    attempt_id uuid NOT NULL UNIQUE,
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32),
    proof bytea NOT NULL CHECK (octet_length(proof) BETWEEN 1 AND 4096)
);
";

/// Exact provider proof submitted to an independently approved consumer maintenance action.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BrokerRetryReview {
    pub tenant: TenantId,
    pub proof: BrokerNonDeliveryProof,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl BrokerRetryReview {
    /// Builds the target for a reviewed consumer maintenance command.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        self.digest().map(|digest| self.target(digest))
    }

    fn target(&self, digest: [u8; 32]) -> AdminTarget {
        AdminTarget {
            kind: "consumer-broker-retry".to_owned(),
            id: format!(
                "{}:{}",
                self.proof.attempt.boundary.consumer_id.as_uuid(),
                hex::encode(digest)
            ),
            tenant_id: Some(self.tenant),
        }
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.proof.attempt.id.is_nil()
            || self.proof.attempt.destination.len() > 256
            || self.proof.evidence_id.trim().is_empty()
            || self.proof.evidence_id.len() > MAX_PUBLICATION_ID_BYTES
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        Ok(blake3::derive_key(
            "aequora/feed-broker-retry/v1",
            &encode(self)?,
        ))
    }
}

impl PostgresFeedStore {
    /// Dispatches the head using a fresh, durable provider fencing ID.
    pub async fn publish_next_fenced_broker_outbox(
        &self,
        consumer: ConsumerId,
        destination: &str,
        broker: &dyn FencedBrokerAdapter,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let id = Uuid::now_v7();
        let Some(publication) = self
            .begin_broker_attempt(consumer, destination, Some(id))
            .await?
        else {
            return Ok(None);
        };
        let attempt = publication.attempt(id);
        let receipt = broker.publish_fenced(&attempt, &publication.events).await?;
        self.confirm_fenced_broker_outbox(&attempt, receipt).await?;
        Ok(Some(publication.cursor))
    }

    /// Records an exact positive receipt for the supplied current attempt ID.
    pub async fn confirm_fenced_broker_outbox(
        &self,
        attempt: &FencedBrokerAttempt,
        receipt: BrokerReceipt,
    ) -> Result<(), FeedError> {
        self.confirm_broker_attempt(
            attempt.boundary,
            &attempt.destination,
            Some(attempt),
            receipt,
        )
        .await
    }

    /// Reads the attempted head for provider reconciliation, without exposing the payload.
    /// A retry approved in an earlier epoch remains inspectable for historical disposition.
    pub async fn pending_fenced_broker_attempt(
        &self,
        consumer: ConsumerId,
    ) -> Result<Option<FencedBrokerAttempt>, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_broker_lineage(current.cursor)?;
        let attempt = match load_head(&mut tx, current.cursor).await? {
            Some(BrokerHead {
                publication,
                attempt_id: Some(id),
                attempting: true,
                retry_authorized,
            }) if !retry_authorized
                || publication.cursor.authority_epoch < self.authority.epoch =>
            {
                Some(publication.attempt(id))
            }
            _ => None,
        };
        tx.commit().await.map_err(db_error)?;
        Ok(attempt)
    }

    /// Arms one retry after the destination permanently fenced the attempt before accepting
    /// any events. Exact replay cannot arm another retry.
    pub async fn authorize_fenced_broker_retry(
        &self,
        review: &BrokerRetryReview,
    ) -> Result<(), FeedError> {
        let attempt = &review.proof.attempt;
        let boundary = attempt.boundary;
        self.verify_broker_lineage(boundary)?;
        let digest = review.digest()?;
        let admin = review.admin_operation_id.as_uuid();
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, boundary.consumer_id).await?;
        self.verify_broker_lineage(current.cursor)?;
        if current.tenant != review.tenant {
            return Err(FeedError::TenantDenied);
        }
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT review_digest FROM aequora_feed_broker_retry_reviews WHERE admin_operation_id=$1",
        )
        .bind(admin)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some(saved) = saved {
            return if saved == digest {
                Ok(())
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        self.verify_timeline(&boundary)?;
        self.verify_timeline(&current.cursor)?;
        let Some(BrokerHead {
            publication,
            attempting: true,
            attempt_id: Some(id),
            retry_authorized: false,
        }) = load_head(&mut tx, current.cursor).await?
        else {
            return Err(FeedError::BrokerPublicationNotDurable);
        };
        if publication.attempt(id) != *attempt || boundary.sequence > current.cursor.sequence {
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
            "INSERT INTO aequora_feed_broker_retry_reviews
             (admin_operation_id,consumer_id,attempt_id,review_digest,proof) VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(admin)
        .bind(boundary.consumer_id.as_uuid())
        .bind(id)
        .bind(digest.as_slice())
        .bind(encode(&review.proof)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        sqlx::query(
            "UPDATE aequora_feed_broker_outbox SET retry_authorized=TRUE WHERE attempt_id=$1",
        )
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
