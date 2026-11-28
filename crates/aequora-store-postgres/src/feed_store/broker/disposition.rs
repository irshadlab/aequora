//! Audited disposition of prior-epoch best-effort broker batches.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    BrokerNonDeliveryProof, ConsumerCursor, ConsumerFailurePolicy, ConsumerRetentionPolicy,
    FeedBatchManifest, FeedError,
};
use aequora_types::TenantId;
use serde::Serialize;

use super::{
    BrokerHead, MAX_PUBLICATION_ID_BYTES, PostgresFeedStore, db_error, encode, load_head,
    lock_consumer, number, recovery,
};

pub(crate) const MIGRATION_0024: &str = r"
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN disposition_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN disposition_digest bytea;
ALTER TABLE aequora_feed_broker_outbox ADD COLUMN disposition_review bytea;
ALTER TABLE aequora_feed_broker_outbox ADD CONSTRAINT aequora_feed_broker_disposition_evidence
    CHECK ((disposition_operation_id IS NULL AND disposition_digest IS NULL AND disposition_review IS NULL) OR
           (disposition_operation_id IS NOT NULL AND disposition_digest IS NOT NULL
            AND octet_length(disposition_digest)=32 AND disposition_review IS NOT NULL
            AND octet_length(disposition_review) BETWEEN 1 AND 4096
            AND receipt IS NULL AND NOT retry_authorized));
CREATE UNIQUE INDEX aequora_feed_broker_disposition_operation
    ON aequora_feed_broker_outbox (disposition_operation_id) WHERE disposition_operation_id IS NOT NULL;
DROP INDEX aequora_feed_broker_pending;
CREATE INDEX aequora_feed_broker_pending
    ON aequora_feed_broker_outbox (consumer_id,authority_epoch,through_sequence)
    WHERE receipt IS NULL AND disposition_operation_id IS NULL;
";

/// Evidence that a historical publication had no external effect.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum BrokerSkipEvidence {
    NeverAttempted,
    ProviderFenced(BrokerNonDeliveryProof),
}

/// Exact, independently reviewed decision to skip one historical best-effort publication.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BrokerOutboxDisposition {
    pub boundary: ConsumerCursor,
    pub tenant: TenantId,
    pub destination: String,
    pub manifest: FeedBatchManifest,
    pub evidence: BrokerSkipEvidence,
    pub reason: String,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl BrokerOutboxDisposition {
    /// Builds a consumer maintenance target binding the exact loss decision.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        let (_, digest) = self.review_bytes()?;
        Ok(self.target(digest))
    }

    fn target(&self, digest: [u8; 32]) -> AdminTarget {
        AdminTarget {
            kind: "consumer-broker-prior-epoch-skip".to_owned(),
            id: format!(
                "{}:{}",
                self.boundary.consumer_id.as_uuid(),
                hex::encode(digest)
            ),
            tenant_id: Some(self.tenant),
        }
    }

    fn review_bytes(&self) -> Result<(Vec<u8>, [u8; 32]), FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.destination.len() > 256
            || self.reason.trim().is_empty()
            || self.reason.len() > 1024
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        if let BrokerSkipEvidence::ProviderFenced(proof) = &self.evidence
            && (proof.attempt.id.is_nil()
                || proof.attempt.boundary != self.boundary
                || proof.attempt.destination != self.destination
                || proof.attempt.manifest != self.manifest
                || proof.evidence_id.trim().is_empty()
                || proof.evidence_id.len() > MAX_PUBLICATION_ID_BYTES)
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        let bytes = encode(self)?;
        if bytes.len() > 4096 {
            return Err(FeedError::LimitExceeded("broker disposition review"));
        }
        let digest = blake3::derive_key("aequora/feed-broker-disposition/v1", &bytes);
        Ok((bytes, digest))
    }
}

impl BrokerHead {
    fn verifies_skip(&self, evidence: &BrokerSkipEvidence) -> bool {
        match evidence {
            BrokerSkipEvidence::NeverAttempted => !self.attempting && self.attempt_id.is_none(),
            BrokerSkipEvidence::ProviderFenced(proof) => {
                self.attempting
                    && self
                        .attempt_id
                        .is_some_and(|id| self.publication.attempt(id) == proof.attempt)
            }
        }
    }
}

impl PostgresFeedStore {
    /// Records a reviewed skip of a prior-epoch best-effort head with no external effect.
    /// The publication, payload and exact review remain durable. The cursor does not move.
    pub async fn dispose_prior_broker_outbox(
        &self,
        review: &BrokerOutboxDisposition,
    ) -> Result<(), FeedError> {
        let boundary = review.boundary;
        self.verify_broker_lineage(boundary)?;
        if boundary.authority_epoch == self.authority.epoch {
            return Err(FeedError::ResetNotAuthorized);
        }
        let (bytes, digest) = review.review_bytes()?;
        let admin = review.admin_operation_id.as_uuid();
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, boundary.consumer_id).await?;
        self.verify_broker_lineage(current.cursor)?;
        if current.tenant != review.tenant {
            return Err(FeedError::TenantDenied);
        }
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT disposition_digest FROM aequora_feed_broker_outbox WHERE disposition_operation_id=$1",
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
        if current.registration.retention != ConsumerRetentionPolicy::BestEffort
            || current.registration.failure != ConsumerFailurePolicy::SkipWithAudit
            || !current.registration.authorization.can_skip_history
        {
            return Err(FeedError::UnsafeSkip);
        }
        let head = load_head(&mut tx, current.cursor)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if head.publication.cursor != boundary
            || head.publication.destination != review.destination
            || head.publication.manifest != review.manifest
        {
            return Err(FeedError::CheckpointConflict);
        }
        if !head.verifies_skip(&review.evidence) {
            return Err(FeedError::UnsafeSkip);
        }
        recovery::verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.target(digest),
        )
        .await?;
        sqlx::query(
            "UPDATE aequora_feed_broker_outbox SET disposition_operation_id=$4,
                    disposition_digest=$5,disposition_review=$6,retry_authorized=FALSE
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
        )
        .bind(boundary.consumer_id.as_uuid())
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
