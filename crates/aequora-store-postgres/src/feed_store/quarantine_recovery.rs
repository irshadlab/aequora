//! Resolve an exact quarantine record using a committed, reviewed snapshot rebuild.

use aequora_protocol::feed::{
    ConsumerCursor, ConsumerId, ConsumerQuarantineRecord, ConsumerResetMode, ConsumerResetPlan,
    ConsumerResetPlanId, FeedError, QuarantineState,
};
use aequora_types::{EventId, TenantId};
use sqlx::Row;
use uuid::Uuid;

use super::{PostgresFeedStore, db_error, encode, lock_consumer, number};

pub(crate) const MIGRATION_0040: &str = r"
ALTER TABLE aequora_feed_quarantine ADD COLUMN source_epoch bigint CHECK (source_epoch > 0);
ALTER TABLE aequora_feed_quarantine ADD COLUMN rebuild_plan_id uuid
    REFERENCES aequora_feed_recovery_receipts(plan_id);
ALTER TABLE aequora_feed_quarantine ADD CHECK (rebuild_plan_id IS NULL OR source_epoch IS NOT NULL);
";

mod disposition;
mod repair;
pub(crate) use disposition::MIGRATION_0042;
pub use disposition::QuarantineDisposition;
pub(crate) use repair::MIGRATION_0043;
pub use repair::{PostgresQuarantineRepair, QuarantineRepair};

impl PostgresFeedStore {
    /// Marks a quarantine record covered by a reviewed rebuild as resolved, even after compaction.
    /// This records the original rebuild receipt and preserves the consumer cursor.
    pub async fn resolve_quarantine_from_rebuild(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        event: EventId,
        rebuild: ConsumerResetPlanId,
    ) -> Result<(), FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        if current.tenant != tenant {
            return Err(FeedError::TenantDenied);
        }
        let id = consumer.as_uuid();
        let event_id = event.as_uuid();
        let row = sqlx::query(
            "SELECT record,source_epoch,rebuild_plan_id,repair_operation_id FROM aequora_feed_quarantine
             WHERE consumer_id=$1 AND event_id=$2 FOR UPDATE",
        )
        .bind(id)
        .bind(event_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let mut record: ConsumerQuarantineRecord =
            postcard::from_bytes(row.try_get("record").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        record.validate()?;
        if record.consumer_id != consumer || record.event_id != event {
            return Err(FeedError::EventIdentityMismatch);
        }
        if row
            .try_get::<Option<Uuid>, _>("repair_operation_id")
            .map_err(db_error)?
            .is_some()
        {
            return Err(FeedError::CheckpointConflict);
        }
        let saved: Option<Uuid> = row.try_get("rebuild_plan_id").map_err(db_error)?;
        if let Some(saved) = saved {
            return if saved == rebuild.as_uuid()
                && record.state == QuarantineState::ResolvedByRebuild
            {
                Ok(())
            } else {
                Err(FeedError::CheckpointConflict)
            };
        }
        self.verify_timeline(&current.cursor)?;
        if !matches!(
            record.state,
            QuarantineState::Pending | QuarantineState::RetryApproved
        ) || row
            .try_get::<Option<i64>, _>("source_epoch")
            .map_err(db_error)?
            != Some(number(current.cursor.authority_epoch.get())?)
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let receipt = sqlx::query(
            "SELECT plan,result_cursor FROM aequora_feed_recovery_receipts
             WHERE plan_id=$1 AND consumer_id=$2
               AND expected_projection_digest=projection_digest AND reviewed_boundary IS NULL",
        )
        .bind(rebuild.as_uuid())
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let plan: ConsumerResetPlan =
            postcard::from_bytes(receipt.try_get("plan").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        let result: ConsumerCursor =
            postcard::from_bytes(receipt.try_get("result_cursor").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        if plan.plan_id != rebuild
            || plan.consumer_id != consumer
            || !plan.approved
            || !matches!(plan.mode, ConsumerResetMode::RebuildFromSnapshot(_))
            || result.consumer_id != consumer
            || result.authority_id != current.cursor.authority_id
            || result.authority_epoch != current.cursor.authority_epoch
            || result.sequence < record.sequence
            || result.sequence > current.cursor.sequence
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        record.state = QuarantineState::ResolvedByRebuild;
        sqlx::query(
            "UPDATE aequora_feed_quarantine SET record=$3,rebuild_plan_id=$4
             WHERE consumer_id=$1 AND event_id=$2",
        )
        .bind(id)
        .bind(event_id)
        .bind(encode(&record)?)
        .bind(rebuild.as_uuid())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
