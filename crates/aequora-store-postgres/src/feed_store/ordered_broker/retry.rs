//! Reviewed non-delivery recovery for the oldest unresolved ordered publication.

use aequora_authority::admin::AdminTarget;
use aequora_protocol::feed::{ConsumerId, FeedError, FencedBrokerAttempt};
use aequora_types::TenantId;

use super::{PostgresFeedStore, db_error, load_head, number};
use crate::feed_store::{BrokerRetryReview, broker::broker_review_target, encode, recovery};

impl BrokerRetryReview {
    /// Builds the target for reviewing a fenced retry of an ordered publication.
    pub fn ordered_admin_target(&self) -> Result<AdminTarget, FeedError> {
        Ok(broker_review_target(
            "consumer-ordered-broker-retry",
            self.tenant,
            self.proof.attempt.boundary.consumer_id,
            &self.digest()?,
        ))
    }
}

impl PostgresFeedStore {
    /// Reads the exact unresolved fenced attempt without exposing its payload.
    pub async fn pending_fenced_ordered_broker_attempt(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
    ) -> Result<Option<FencedBrokerAttempt>, FeedError> {
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_ordered_broker(&mut tx, tenant, consumer, destination)
            .await?;
        let pending = load_head(&mut tx, cursor).await?.and_then(|head| {
            head.attempt_id
                .filter(|_| !head.retry_authorized)
                .map(|id| head.attempt(id, destination))
        });
        tx.commit().await.map_err(db_error)?;
        Ok(pending)
    }

    /// Arms exactly one retry following independently reviewed durable provider fencing.
    /// Exact replay never arms a second retry, even after the head is delivered.
    pub async fn authorize_fenced_ordered_broker_retry(
        &self,
        review: &BrokerRetryReview,
    ) -> Result<(), FeedError> {
        let attempt = &review.proof.attempt;
        let boundary = attempt.boundary;
        self.verify_timeline(&boundary)?;
        let admin = review.admin_operation_id.as_uuid();
        let digest = review.digest()?;
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_ordered_broker(
                &mut tx,
                review.tenant,
                boundary.consumer_id,
                &attempt.destination,
            )
            .await?;
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT review_digest FROM aequora_ordered_broker_retry_reviews WHERE admin_operation_id=$1",
        ).bind(admin).fetch_optional(&mut *tx).await.map_err(db_error)?;
        if let Some(saved) = saved {
            return if saved == digest {
                Ok(())
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        let head = load_head(&mut tx, cursor)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if head.retry_authorized
            || head.attempt_id != Some(attempt.id)
            || head.attempt(attempt.id, &attempt.destination) != *attempt
        {
            return Err(FeedError::CheckpointConflict);
        }
        recovery::verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.ordered_admin_target()?,
        )
        .await?;
        sqlx::query(
            "INSERT INTO aequora_ordered_broker_retry_reviews
             (admin_operation_id,consumer_id,attempt_id,review_digest,proof) VALUES ($1,$2,$3,$4,$5)",
        ).bind(admin).bind(boundary.consumer_id.as_uuid()).bind(attempt.id)
            .bind(digest.as_slice()).bind(encode(&review.proof)?)
            .execute(&mut *tx).await.map_err(db_error)?;
        sqlx::query(
            "UPDATE aequora_ordered_broker_outbox SET retry_authorized=true
             WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
