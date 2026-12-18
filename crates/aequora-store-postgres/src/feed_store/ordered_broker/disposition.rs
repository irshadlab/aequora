//! Audited disposition for a prior-epoch ordered publication proven never accepted.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ConsumerCursor, ConsumerFailurePolicy, ConsumerRegistration, ConsumerRetentionPolicy,
    FeedBatchManifest, FeedError,
};
use aequora_types::{AuthorityEpoch, TenantId};
use serde::Serialize;
use uuid::Uuid;

use super::{PostgresFeedStore, db_error, number, prior_receipt::load_prior_head};
use crate::feed_store::{
    broker::broker_review_target, encode, recovery::verify_consumer_admin_review,
};

/// Reviewed decision to skip a historical best-effort publication.
///
/// The reviewer must verify that the destination's immutable evidence proves zero acceptance
/// for the whole publication and permanently bars it, including all attempts absent from a
/// restored database. Evidence fencing only the stored attempt does not meet this contract.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OrderedBrokerDisposition {
    pub tenant: TenantId,
    pub boundary: ConsumerCursor,
    pub target_epoch: AuthorityEpoch,
    pub destination: String,
    pub manifest: FeedBatchManifest,
    pub observed_attempt_id: Option<Uuid>,
    pub provider_evidence_id: String,
    pub reason: String,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl OrderedBrokerDisposition {
    /// Binds independent review to the exact loss decision and destination evidence.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        let (_, digest) = self.review_bytes()?;
        Ok(broker_review_target(
            "consumer-ordered-broker-prior-disposition",
            self.tenant,
            self.boundary.consumer_id,
            &digest,
        ))
    }

    fn review_bytes(&self) -> Result<(Vec<u8>, [u8; 32]), FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.destination.len() > 256
            || self.provider_evidence_id.trim().is_empty()
            || self.provider_evidence_id.len() > 1024
            || self.reason.trim().is_empty()
            || self.reason.len() > 1024
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        let bytes = encode(self)?;
        if bytes.len() > 4096 {
            return Err(FeedError::LimitExceeded(
                "ordered broker disposition review",
            ));
        }
        let digest = blake3::derive_key("aequora/ordered-broker-disposition/v1", &bytes);
        Ok((bytes, digest))
    }
}

impl PostgresFeedStore {
    /// Records a reviewed terminal disposition without sending or moving the cursor.
    pub async fn dispose_prior_ordered_broker_outbox(
        &self,
        review: &OrderedBrokerDisposition,
    ) -> Result<(), FeedError> {
        let boundary = review.boundary;
        if boundary.authority_id != self.authority.authority_id
            || review.target_epoch != self.authority.epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let (bytes, digest) = review.review_bytes()?;
        let admin = review.admin_operation_id.as_uuid();
        let id = boundary.consumer_id.as_uuid();
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_prior_ordered_route(
                &mut tx,
                review.tenant,
                boundary.consumer_id,
                &review.destination,
                boundary.authority_epoch,
            )
            .await?;
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT disposition_digest FROM aequora_ordered_broker_outbox WHERE disposition_operation_id=$1",
        ).bind(admin).fetch_optional(&mut *tx).await.map_err(db_error)?;
        if let Some(saved) = saved {
            return if saved == digest {
                Ok(())
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        let registration: Vec<u8> = sqlx::query_scalar(
            "SELECT registration FROM aequora_ordered_feed_consumers WHERE consumer_id=$1",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        let registration: ConsumerRegistration =
            postcard::from_bytes(&registration).map_err(|_| FeedError::CorruptJournalEvent)?;
        if registration.retention != ConsumerRetentionPolicy::BestEffort
            || registration.failure != ConsumerFailurePolicy::SkipWithAudit
            || !registration.authorization.can_skip_history
        {
            return Err(FeedError::UnsafeSkip);
        }
        let head = load_prior_head(&mut tx, cursor)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if head.cursor != boundary
            || head.manifest != review.manifest
            || head.attempt_id != review.observed_attempt_id
        {
            return Err(FeedError::CheckpointConflict);
        }
        verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        sqlx::query(
            "UPDATE aequora_ordered_broker_outbox SET disposition_operation_id=$4,
                    disposition_digest=$5,disposition_review=$6,retry_authorized=false
             WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3",
        )
        .bind(id)
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .bind(admin)
        .bind(digest.as_slice())
        .bind(bytes)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
