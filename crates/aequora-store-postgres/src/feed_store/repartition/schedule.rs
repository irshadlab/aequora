//! Durable polling of reviewed partition drains and cutovers.

use aequora_authority::admin::AdminOperationId;
use aequora_protocol::feed::FeedError;
use sqlx::{Postgres, Transaction, types::Uuid};
use std::num::NonZeroU64;

use super::{
    PartitionCutoverProgress, PostgresFeedPartitionCutover, PostgresFeedRepartitionPlan,
    PostgresFeedStore, database_now, db_error, encode, number,
};

pub(crate) const MIGRATION_0044: &str = r"
ALTER TABLE aequora_feed_partition_drains ADD COLUMN scheduled_plan bytea;
ALTER TABLE aequora_feed_partition_drains ADD COLUMN poll_after_ms bigint CHECK (poll_after_ms >= 0);
ALTER TABLE aequora_feed_partition_drains ADD COLUMN scheduled_authority_id uuid;
ALTER TABLE aequora_feed_partition_drains ADD CHECK (
    num_nonnulls(scheduled_plan,poll_after_ms,scheduled_authority_id) IN (0,3)
    AND octet_length(scheduled_plan) BETWEEN 1 AND 262144
);
CREATE INDEX aequora_feed_partition_due
    ON aequora_feed_partition_drains (scheduled_authority_id,authority_epoch,poll_after_ms,admin_operation_id)
    WHERE scheduled_plan IS NOT NULL;
";

/// Result of one scheduled cutover poll. A failed poll keeps its plan available for retry.
#[derive(Debug, Eq, PartialEq)]
pub struct ScheduledPartitionCutoverPoll {
    pub admin_operation_id: AdminOperationId,
    pub result: Result<PartitionCutoverProgress, FeedError>,
}

impl PostgresFeedStore {
    /// Arms the drain and saves its exact approved plan atomically for a host polling loop.
    /// Schedule admission requires an executing, independently reviewed admin operation.
    /// An exact retry preserves any existing poll reservation.
    pub async fn schedule_partition_cutover(
        &self,
        plan: &PostgresFeedRepartitionPlan,
    ) -> Result<usize, FeedError> {
        self.arm_repartition_drain_inner(plan, true).await
    }

    /// Runs a bounded database-time cutover polling loop until the host requests shutdown.
    /// A poll already in progress completes before shutdown; its reviewed plan and existing
    /// durable reservation govern any later retry. The callback receives each outcome.
    ///
    /// # Errors
    /// Returns a store-level polling failure so the host can restart the loop with backoff.
    pub async fn run_scheduled_partition_cutovers<Wait>(
        &self,
        retry_after_ms: NonZeroU64,
        projection: &dyn PostgresFeedPartitionCutover,
        mut wait_to_poll: impl FnMut() -> Wait + Send,
        mut observe: impl FnMut(ScheduledPartitionCutoverPoll) + Send,
    ) -> Result<(), FeedError>
    where
        Wait: std::future::Future<Output = bool> + Send,
    {
        // The host supplies a cancellation-aware, nonzero cadence. Returning false
        // before the first or any subsequent poll stops the worker.
        while wait_to_poll().await {
            if let Some(result) = self
                .poll_next_scheduled_partition_cutover(retry_after_ms, projection)
                .await?
            {
                observe(result);
            }
        }
        Ok(())
    }

    /// Reserves and polls one due cutover. A host supplies cadence and routes the projection
    /// callback using its reviewed plan. No source cursor is advanced by this scheduler.
    ///
    /// Reservation uses database time. After interruption the same plan is eligible again
    /// when the reservation expires, unless its approval expired or its receipt committed.
    pub async fn poll_next_scheduled_partition_cutover(
        &self,
        retry_after_ms: NonZeroU64,
        projection: &dyn PostgresFeedPartitionCutover,
    ) -> Result<Option<ScheduledPartitionCutoverPoll>, FeedError> {
        let mut tx = self.transaction().await?;
        let now = database_now(&mut tx).await?;
        let row: Option<(Uuid, Vec<u8>, Vec<u8>, i64)> = sqlx::query_as(
            "SELECT d.admin_operation_id,d.scheduled_plan,d.review_digest,d.expires_ms
             FROM aequora_feed_partition_drains d
             WHERE d.scheduled_authority_id=$1 AND d.authority_epoch=$2
               AND d.scheduled_plan IS NOT NULL AND d.poll_after_ms<=$3 AND d.expires_ms>$3
               AND NOT EXISTS (SELECT 1 FROM aequora_feed_partition_cutovers c
                               WHERE c.admin_operation_id=d.admin_operation_id)
             ORDER BY d.poll_after_ms,d.admin_operation_id LIMIT 1 FOR UPDATE SKIP LOCKED",
        )
        .bind(self.authority.authority_id.as_uuid())
        .bind(number(self.authority.epoch.get())?)
        .bind(number(now)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        let Some((operation, bytes, digest, expires)) = row else {
            return Ok(None);
        };
        let due = number(
            now.saturating_add(retry_after_ms.get())
                .min(super::unsigned(expires)?),
        )?;
        sqlx::query(
            "UPDATE aequora_feed_partition_drains SET poll_after_ms=$2 WHERE admin_operation_id=$1",
        )
        .bind(operation)
        .bind(due)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        let result = async {
            let plan: PostgresFeedRepartitionPlan =
                postcard::from_bytes(&bytes).map_err(|_| FeedError::ResetNotAuthorized)?;
            if operation != plan.admin_operation_id.as_uuid()
                || plan.authority_id != self.authority.authority_id
                || plan.authority_epoch != self.authority.epoch
                || plan.digest()? != digest.as_slice()
            {
                return Err(FeedError::ResetNotAuthorized);
            }
            self.poll_partition_cutover(&plan, projection).await
        }
        .await;
        Ok(Some(ScheduledPartitionCutoverPoll {
            admin_operation_id: AdminOperationId::from_uuid(operation),
            result,
        }))
    }
}

pub(super) async fn store_schedule(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
    now: u64,
) -> Result<(), FeedError> {
    let bytes = encode(plan)?;
    sqlx::query(
        "UPDATE aequora_feed_partition_drains
         SET scheduled_plan=$2,poll_after_ms=$3,scheduled_authority_id=$4
         WHERE admin_operation_id=$1 AND scheduled_plan IS NULL",
    )
    .bind(plan.admin_operation_id.as_uuid())
    .bind(bytes)
    .bind(number(now)?)
    .bind(plan.authority_id.as_uuid())
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(())
}
