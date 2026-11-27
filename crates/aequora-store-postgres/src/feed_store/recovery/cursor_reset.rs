use super::{
    PostgresFeedStore, RecoveryEvidence, apply_reset_cursor, database_now, db_error, encode,
    journal, lock_consumer, recovery_receipt, require_reset_ready, reset_target,
    verify_admin_review, verify_runtime, verify_snapshot_tail, write_receipt,
};
use aequora_authority::admin::AdminTarget;
use aequora_protocol::feed::{
    ConsumerCheckpoint, ConsumerCursor, ConsumerResetMode, ConsumerResetPlan,
    ConsumerRetentionPolicy, FeedError, Rebuildability,
};
use aequora_types::{Sequence, TenantId};
use async_trait::async_trait;
use sqlx::{Postgres, Transaction};

/// Rewinds the local projection to exactly the approved cursor. All writes use the supplied
/// transaction. The returned checkpoint describes the actual baseline after the rewind.
#[async_trait]
pub trait PostgresFeedReplayProjection: Send + Sync {
    async fn rewind(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        cursor: ConsumerCursor,
    ) -> Result<ConsumerCheckpoint, FeedError>;
}

/// Builds a durable admin target bound to the exact replay boundary and optional digest.
pub fn replay_reset_target(
    tenant: TenantId,
    plan: &ConsumerResetPlan,
    expected_digest: Option<[u8; 32]>,
) -> Result<AdminTarget, FeedError> {
    if !matches!(plan.mode, ConsumerResetMode::ReplayFrom(_)) {
        return Err(FeedError::ResetNotAuthorized);
    }
    reset_target(
        tenant,
        plan,
        expected_digest,
        "consumer-replay-reset",
        "aequora/feed-replay-target/v1",
    )
}

/// Builds a durable admin target bound to the exact journal head approved for a skip.
pub fn skip_reset_target(
    tenant: TenantId,
    plan: &ConsumerResetPlan,
    reviewed_head: Sequence,
) -> Result<AdminTarget, FeedError> {
    if plan.mode != ConsumerResetMode::SkipToCurrent {
        return Err(FeedError::ResetNotAuthorized);
    }
    reset_target(
        tenant,
        plan,
        reviewed_head,
        "consumer-skip-reset",
        "aequora/feed-skip-target/v1",
    )
}

enum ResetWork<'a> {
    Replay {
        projection: &'a dyn PostgresFeedReplayProjection,
        expected_digest: Option<[u8; 32]>,
    },
    Skip,
}

/// The durable cursor and current bounds used to draft an exact reset review.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FeedResetBounds {
    pub cursor: ConsumerCursor,
    pub floor: Sequence,
    pub head: Sequence,
}

impl PostgresFeedStore {
    /// Reads the reset bounds from the registered scope under the current authority.
    pub async fn reset_bounds(
        &self,
        consumer: aequora_protocol::feed::ConsumerId,
    ) -> Result<FeedResetBounds, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        let (floor, head) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(FeedResetBounds {
            cursor: current.cursor,
            floor,
            head,
        })
    }
    /// Commits the application rewind, consumer offset, and recovery receipt together.
    /// The approved cursor must remain within the retained journal in the current epoch.
    pub async fn reset_for_replay(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        projection: &dyn PostgresFeedReplayProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        let ConsumerResetMode::ReplayFrom(boundary) = plan.mode else {
            return Err(FeedError::ResetNotAuthorized);
        };
        self.reset_cursor(
            plan,
            boundary,
            ResetWork::Replay {
                projection,
                expected_digest,
            },
        )
        .await
    }

    /// Skips only a best-effort consumer to the exact reviewed head. A different observed head
    /// requires a new review. The offset and durable recovery receipt commit together.
    pub async fn reset_skip_to_current(
        &self,
        plan: &ConsumerResetPlan,
        reviewed_head: Sequence,
    ) -> Result<ConsumerCursor, FeedError> {
        if plan.mode != ConsumerResetMode::SkipToCurrent {
            return Err(FeedError::ResetNotAuthorized);
        }
        self.reset_cursor(plan, reviewed_head, ResetWork::Skip)
            .await
    }

    async fn reset_cursor(
        &self,
        plan: &ConsumerResetPlan,
        boundary: Sequence,
        work: ResetWork<'_>,
    ) -> Result<ConsumerCursor, FeedError> {
        if plan.plan_id.as_uuid().is_nil() || plan.consumer_id != plan.expected_cursor.consumer_id {
            return Err(FeedError::ResetNotAuthorized);
        }
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, plan.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        let mut evidence = RecoveryEvidence {
            boundary: Some(boundary),
            ..RecoveryEvidence::default()
        };
        if let ResetWork::Replay {
            expected_digest, ..
        } = work
        {
            evidence.expected_digest = expected_digest;
        }
        let bytes = encode(plan)?;
        if let Some(cursor) = recovery_receipt(&mut tx, plan, &bytes, evidence).await? {
            return Ok(cursor);
        }
        require_reset_ready(&current, plan)?;
        let now = database_now(&mut tx).await?;
        plan.validate(&current.registration.authorization, now)?;
        super::super::retention::lock_scope_floor(&mut tx, current.tenant, current.scope)
            .await
            .map_err(|error| super::super::store_error(&error))?;
        let (floor, head) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        let cursor = ConsumerCursor {
            sequence: boundary,
            ..current.cursor
        };
        let target = match work {
            ResetWork::Replay {
                expected_digest, ..
            } => {
                if current.registration.rebuildability != Rebuildability::CanRebuild {
                    return Err(FeedError::ResetNotAuthorized);
                }
                if boundary < floor || boundary > head || boundary > current.cursor.sequence {
                    return Err(FeedError::MissingRecoveryBoundary);
                }
                if boundary < head {
                    verify_snapshot_tail(
                        &mut tx,
                        current.tenant,
                        current.scope,
                        boundary,
                        self.authority,
                    )
                    .await?;
                }
                replay_reset_target(current.tenant, plan, expected_digest)?
            }
            ResetWork::Skip => {
                if current.registration.retention != ConsumerRetentionPolicy::BestEffort {
                    return Err(FeedError::UnsafeSkip);
                }
                if boundary != head || boundary < floor || boundary < current.cursor.sequence {
                    return Err(FeedError::CheckpointConflict);
                }
                skip_reset_target(current.tenant, plan, boundary)?
            }
        };
        let admin = verify_admin_review(&mut tx, plan, target).await?;
        if let ResetWork::Replay {
            projection,
            expected_digest,
        } = work
        {
            let checkpoint = projection.rewind(&mut tx, cursor).await?;
            if checkpoint.cursor != cursor
                || checkpoint.projection_applied_sequence != boundary
                || expected_digest
                    .is_some_and(|digest| checkpoint.projection_digest != Some(digest))
            {
                return Err(FeedError::RebuildVerificationFailed);
            }
            evidence.actual_digest = checkpoint.projection_digest;
        }
        let finished = verify_runtime(&mut tx, &current.registration, now).await?;
        plan.validate(&current.registration.authorization, finished)?;
        apply_reset_cursor(&mut tx, &current.registration, cursor).await?;
        write_receipt(&mut tx, plan, admin, &bytes, cursor, evidence, finished).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }
}
