//! Reviewed local projection repair using an exact compacted quarantine event.

use aequora_adapter_sdk::object::ObjectStore;
use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ChangeFeedEvent, ConsumerCursor, ConsumerQuarantineRecord, ConsumerStatus,
    ConsumerStorageSurface, FeedError, QuarantineState,
};
use aequora_types::{SyncScopeId, TenantId};
use async_trait::async_trait;
use serde::Serialize;
use sqlx::{Postgres, Row, Transaction, types::Uuid};

use super::{PostgresFeedStore, db_error, encode, lock_consumer, number};
use crate::feed_store::{
    broker::broker_review_target, database_now, journal, partitions,
    recovery::verify_consumer_admin_review,
};

pub(crate) const MIGRATION_0043: &str = r"
ALTER TABLE aequora_feed_quarantine ADD COLUMN repair_operation_id uuid
    REFERENCES aequora_admin_operations(operation_id);
ALTER TABLE aequora_feed_quarantine ADD COLUMN repair_digest bytea;
ALTER TABLE aequora_feed_quarantine ADD COLUMN repair_review bytea;
ALTER TABLE aequora_feed_quarantine ADD CHECK (
    num_nonnulls(repair_operation_id,repair_digest,repair_review)=0 OR
    (num_nonnulls(repair_operation_id,repair_digest,repair_review)=3
        AND octet_length(repair_digest)=32 AND octet_length(repair_review) BETWEEN 1 AND 4096
        AND rebuild_plan_id IS NULL AND disposition_operation_id IS NULL AND source_epoch IS NOT NULL)
);
CREATE UNIQUE INDEX aequora_feed_quarantine_repair_operation
    ON aequora_feed_quarantine(repair_operation_id) WHERE repair_operation_id IS NOT NULL;
";

/// Independently reviewed repair of one exact archived event at a paused consumer checkpoint.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QuarantineRepair {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub expected: ConsumerCursor,
    pub archive_end: ConsumerCursor,
    pub record: ConsumerQuarantineRecord,
    pub reason: String,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl QuarantineRepair {
    /// Binds review to the checkpoint, archive boundary and original quarantine evidence.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        let (_, digest) = self.review_bytes()?;
        Ok(broker_review_target(
            "consumer-quarantine-archive-repair",
            self.tenant,
            self.record.consumer_id,
            &digest,
        ))
    }

    fn review_bytes(&self) -> Result<(Vec<u8>, [u8; 32]), FeedError> {
        self.record.validate()?;
        if self.record.consumer_id != self.expected.consumer_id
            || self.expected.authority_id != self.archive_end.authority_id
            || self.expected.authority_epoch != self.archive_end.authority_epoch
            || self.record.sequence > self.expected.sequence
            || self.record.sequence > self.archive_end.sequence
            || !matches!(
                self.record.state,
                QuarantineState::Pending | QuarantineState::RetryApproved
            )
            || self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.reason.trim().is_empty()
            || self.reason.len() > 1024
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        let bytes = encode(self)?;
        if bytes.len() > 4096 {
            return Err(FeedError::LimitExceeded("quarantine repair review"));
        }
        let digest = blake3::derive_key("aequora/feed-quarantine-archive-repair/v1", &bytes);
        Ok((bytes, digest))
    }
}

/// Repairs one projection with local SQL in the supplied transaction. The host must use the
/// original event identity to reconcile any existing effect and preserve newer projection state.
/// The hook must not perform external I/O or advance a cursor.
#[async_trait]
pub trait PostgresQuarantineRepair: Send + Sync {
    async fn repair(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event: &ChangeFeedEvent,
    ) -> Result<(), FeedError>;
}

impl PostgresFeedStore {
    /// Repairs an already-checkpointed compacted event without replaying the surrounding journal.
    /// The original quarantine and its immutable repair receipt are retained for admin recovery.
    pub async fn repair_compacted_quarantine(
        &self,
        review: &QuarantineRepair,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
        projection: &dyn PostgresQuarantineRepair,
    ) -> Result<(), FeedError> {
        let (bytes, digest) = review.review_bytes()?;
        self.verify_timeline(&review.expected)?;
        let id = review.record.consumer_id.as_uuid();
        let event = review.record.event_id.as_uuid();
        let admin = review.admin_operation_id.as_uuid();
        if repair_already_saved(&self.pool, id, event, admin, &digest).await? {
            return Ok(());
        }
        let archived = self.load_quarantine_event(review, surface, objects).await?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, review.record.consumer_id).await?;
        if repair_already_saved(&mut *tx, id, event, admin, &digest).await? {
            return Ok(());
        }
        if current.cursor != review.expected {
            return Err(FeedError::CheckpointConflict);
        }
        if current.tenant != review.tenant
            || current.scope != review.scope
            || !current.registration.authorization.can_historical_replay
            || !current
                .registration
                .filter
                .matches(&archived.event, &current.registration.authorization)
            || !partitions::selects_entity(
                current.partition.as_ref(),
                &current.registration,
                current.tenant,
                archived.event.entity,
            )?
        {
            return Err(FeedError::ReplayDenied);
        }
        if current.lease.is_some()
            || !matches!(
                current.registration.status,
                ConsumerStatus::Paused | ConsumerStatus::Failed
            )
        {
            return Err(FeedError::InvalidStatusTransition);
        }
        let (floor, _) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        if review.record.sequence > floor
            || archived.event.authority_epoch != current.cursor.authority_epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let row = sqlx::query(
            "SELECT record,source_epoch FROM aequora_feed_quarantine
             WHERE consumer_id=$1 AND event_id=$2 FOR UPDATE",
        )
        .bind(id)
        .bind(event)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        if row.try_get::<&[u8], _>("record").map_err(db_error)? != encode(&review.record)?
            || row
                .try_get::<Option<i64>, _>("source_epoch")
                .map_err(db_error)?
                != Some(number(review.expected.authority_epoch.get())?)
        {
            return Err(FeedError::CheckpointConflict);
        }
        archived.confirm_receipt(&mut tx).await?;
        verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        let started = database_now(&mut tx).await?;
        projection.repair(&mut tx, &archived.event).await?;
        if database_now(&mut tx).await?.saturating_sub(started)
            > current.registration.batch.max_processing_ms
        {
            return Err(FeedError::LimitExceeded(
                "quarantine repair processing time",
            ));
        }
        sqlx::query(
            "UPDATE aequora_feed_quarantine SET repair_operation_id=$3,repair_digest=$4,repair_review=$5
             WHERE consumer_id=$1 AND event_id=$2",
        ).bind(id).bind(event).bind(admin).bind(digest.as_slice()).bind(bytes)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}

async fn repair_already_saved<'a>(
    db: impl sqlx::PgExecutor<'a>,
    consumer: Uuid,
    event: Uuid,
    admin: Uuid,
    digest: &[u8; 32],
) -> Result<bool, FeedError> {
    let saved: Option<(Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT repair_operation_id,repair_digest FROM aequora_feed_quarantine
         WHERE consumer_id=$1 AND event_id=$2 AND repair_operation_id IS NOT NULL",
    )
    .bind(consumer)
    .bind(event)
    .fetch_optional(db)
    .await
    .map_err(db_error)?;
    match saved {
        Some((saved_admin, saved_digest)) if saved_admin == admin && saved_digest == *digest => {
            Ok(true)
        }
        Some(_) => Err(FeedError::CheckpointConflict),
        None => Ok(false),
    }
}
