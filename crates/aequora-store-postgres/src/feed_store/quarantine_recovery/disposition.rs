//! Independently reviewed terminal disposition of one compacted quarantine record.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ConsumerFailurePolicy, ConsumerQuarantineRecord, ConsumerRetentionPolicy, FeedError,
    QuarantineState,
};
use aequora_types::{AuthorityEpoch, AuthorityId, SyncScopeId, TenantId};
use serde::Serialize;
use sqlx::Row;
use uuid::Uuid;

use super::{PostgresFeedStore, db_error, encode, lock_consumer, number};
use crate::feed_store::{
    broker::broker_review_target, journal, recovery::verify_consumer_admin_review,
};

pub(crate) const MIGRATION_0042: &str = r"
ALTER TABLE aequora_feed_quarantine ADD COLUMN disposition_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_feed_quarantine ADD COLUMN disposition_digest bytea;
ALTER TABLE aequora_feed_quarantine ADD COLUMN disposition_review bytea;
ALTER TABLE aequora_feed_quarantine ADD CHECK (
    num_nonnulls(disposition_operation_id,disposition_digest,disposition_review)=0 OR
    (num_nonnulls(disposition_operation_id,disposition_digest,disposition_review)=3
        AND octet_length(disposition_digest)=32 AND octet_length(disposition_review) BETWEEN 1 AND 4096
        AND rebuild_plan_id IS NULL AND source_epoch IS NOT NULL)
);
CREATE UNIQUE INDEX aequora_feed_quarantine_disposition_operation
    ON aequora_feed_quarantine(disposition_operation_id) WHERE disposition_operation_id IS NOT NULL;
";

/// Exact loss decision for a compacted quarantine belonging to a best-effort consumer.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QuarantineDisposition {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub record: ConsumerQuarantineRecord,
    pub reason: String,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl QuarantineDisposition {
    /// Binds the review to the exact quarantine record and authority scope.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        let (_, digest) = self.review_bytes()?;
        Ok(broker_review_target(
            "consumer-quarantine-disposition",
            self.tenant,
            self.record.consumer_id,
            &digest,
        ))
    }

    fn review_bytes(&self) -> Result<(Vec<u8>, [u8; 32]), FeedError> {
        self.record.validate()?;
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.reason.trim().is_empty()
            || self.reason.len() > 1024
            || !matches!(
                self.record.state,
                QuarantineState::Pending | QuarantineState::RetryApproved
            )
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        let bytes = encode(self)?;
        if bytes.len() > 4096 {
            return Err(FeedError::LimitExceeded("quarantine disposition review"));
        }
        let digest = blake3::derive_key("aequora/feed-quarantine-disposition/v1", &bytes);
        Ok((bytes, digest))
    }
}

impl PostgresFeedStore {
    /// Marks one already-checkpointed, compacted quarantine as ignored under a reviewed policy.
    /// It preserves the original record in the review and does not advance any cursor.
    pub async fn dispose_compacted_quarantine(
        &self,
        review: &QuarantineDisposition,
    ) -> Result<(), FeedError> {
        let (bytes, digest) = review.review_bytes()?;
        let admin = review.admin_operation_id.as_uuid();
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, review.record.consumer_id).await?;
        if current.tenant != review.tenant || current.scope != review.scope {
            return Err(FeedError::TenantDenied);
        }

        let id = review.record.consumer_id.as_uuid();
        let event = review.record.event_id.as_uuid();
        let row = sqlx::query(
            "SELECT record,source_epoch,disposition_operation_id,disposition_digest,repair_operation_id
             FROM aequora_feed_quarantine WHERE consumer_id=$1 AND event_id=$2 FOR UPDATE",
        )
        .bind(id)
        .bind(event)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let record: ConsumerQuarantineRecord =
            postcard::from_bytes(row.try_get("record").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        let mut expected = review.record.clone();
        expected.state = QuarantineState::IgnoredWithAudit;
        if let Some(saved) = row
            .try_get::<Option<Uuid>, _>("disposition_operation_id")
            .map_err(db_error)?
        {
            let saved_digest: &[u8] = row.try_get("disposition_digest").map_err(db_error)?;
            return if saved == admin && saved_digest == digest && record == expected {
                Ok(())
            } else {
                Err(FeedError::CheckpointConflict)
            };
        }
        if row
            .try_get::<Option<Uuid>, _>("repair_operation_id")
            .map_err(db_error)?
            .is_some()
        {
            return Err(FeedError::CheckpointConflict);
        }
        self.verify_timeline(&current.cursor)?;
        if current.registration.retention != ConsumerRetentionPolicy::BestEffort
            || current.registration.failure != ConsumerFailurePolicy::SkipWithAudit
            || !current.registration.authorization.can_skip_history
        {
            return Err(FeedError::UnsafeSkip);
        }
        if record != review.record {
            return Err(FeedError::CheckpointConflict);
        }
        let (floor, _) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        if current.cursor.authority_id != review.authority_id
            || current.cursor.authority_epoch != review.authority_epoch
            || row
                .try_get::<Option<i64>, _>("source_epoch")
                .map_err(db_error)?
                != Some(number(review.authority_epoch.get())?)
            || record.sequence > current.cursor.sequence
            || record.sequence > floor
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        sqlx::query(
            "UPDATE aequora_feed_quarantine SET record=$3,disposition_operation_id=$4,
                    disposition_digest=$5,disposition_review=$6 WHERE consumer_id=$1 AND event_id=$2",
        ).bind(id).bind(event).bind(encode(&expected)?).bind(admin).bind(digest.as_slice()).bind(bytes)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
