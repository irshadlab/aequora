//! Durable bounded pages for a reviewed shadow projection.

use super::{
    PostgresFeedStore, RecoveryEvidence, apply_reset_cursor, database_now, db_error, encode,
    lock_consumer, number, recovery_receipt, require_reset_ready, snapshot_reset_target, unsigned,
    verify_admin_review, verify_runtime, verify_snapshot_filter, write_receipt,
};
use crate::feed_store::ConsumerRow;
use aequora_protocol::{
    SnapshotEntity,
    feed::{
        ConsumerCursor, ConsumerResetMode, ConsumerResetPlan, ConsumerResetPlanId, ConsumerStatus,
        FeedError, Rebuildability,
    },
};
use aequora_types::SnapshotId;
use async_trait::async_trait;
use sqlx::{Postgres, Row, Transaction, types::Uuid};

pub(crate) const MIGRATION_0014: &str = r"
CREATE TABLE aequora_feed_staged_rebuilds (
    consumer_id uuid PRIMARY KEY REFERENCES aequora_feed_consumers (consumer_id),
    plan_id uuid NOT NULL UNIQUE,
    plan bytea NOT NULL CHECK (octet_length(plan) <= 262144),
    expected_digest bytea CHECK (octet_length(expected_digest)=32),
    target_cursor bytea NOT NULL CHECK (octet_length(target_cursor) <= 256),
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    complete boolean NOT NULL DEFAULT false
);
CREATE TABLE aequora_feed_staged_cancellations (
    plan_id uuid PRIMARY KEY,
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers (consumer_id),
    cancelled_ms bigint NOT NULL CHECK (cancelled_ms >= 0)
);
";

/// Application-owned SQL operations on a shadow projection keyed by the reviewed plan.
/// Page writes must stay invisible to readers until `publish`. Every operation uses the
/// supplied transaction and must leave the active projection untouched on error.
#[async_trait]
pub trait PostgresFeedStagedProjection: Send + Sync {
    async fn stage_page(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        page: &StagedRebuildPage<'_>,
    ) -> Result<(), FeedError>;

    async fn publish(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan_id: ConsumerResetPlanId,
        cursor: ConsumerCursor,
    ) -> Result<Option<[u8; 32]>, FeedError>;

    async fn discard(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan_id: ConsumerResetPlanId,
    ) -> Result<(), FeedError>;
}

pub struct StagedRebuildPage<'a> {
    pub plan_id: ConsumerResetPlanId,
    pub cursor: ConsumerCursor,
    pub after: u64,
    pub through: u64,
    pub entities: &'a [SnapshotEntity],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedRebuildProgress {
    pub cursor: ConsumerCursor,
    pub next_offset: u64,
    pub complete: bool,
}

const MAX_PAGE_ROWS: i64 = 256;
const MAX_PAGE_BYTES: i64 = 4 * 1024 * 1024;
const MAX_REBUILD_BATCH_PAGES: u8 = 16;

pub(crate) const MIGRATION_0016: &str = r"
ALTER TABLE aequora_feed_consumers ADD COLUMN bootstrap_snapshot_id uuid;
ALTER TABLE aequora_feed_consumers ADD CONSTRAINT aequora_feed_bootstrap_pending
    CHECK (bootstrap_snapshot_id IS NULL OR (offset_sequence=0 AND worker_id IS NULL));
";

impl PostgresFeedStore {
    /// Creates or resumes durable staging for an exact reviewed snapshot reset.
    pub async fn begin_staged_rebuild(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<StagedRebuildProgress, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, plan.consumer_id).await?;
        if current.registration.status == ConsumerStatus::Rebuilding {
            require_rebuilding(&current, plan)?;
            let progress = load_progress(&mut tx, plan, expected_digest).await?;
            tx.commit().await.map_err(db_error)?;
            return Ok(progress);
        }
        require_reset_ready(&current, plan)?;
        require_uncancelled(&mut tx, plan.plan_id).await?;
        let bytes = encode(plan)?;
        let evidence = RecoveryEvidence {
            expected_digest,
            ..RecoveryEvidence::default()
        };
        if recovery_receipt(&mut tx, plan, &bytes, evidence)
            .await?
            .is_some()
        {
            return Err(FeedError::CheckpointConflict);
        }
        let (_, cursor) = self
            .review_staged(&mut tx, &current, plan, expected_digest)
            .await?;
        sqlx::query(
            "INSERT INTO aequora_feed_staged_rebuilds (consumer_id,plan_id,plan,expected_digest,target_cursor)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(cursor.consumer_id.as_uuid()).bind(plan.plan_id.as_uuid()).bind(bytes)
        .bind(expected_digest.as_ref().map(<[u8;32]>::as_slice)).bind(encode(&cursor)?)
        .execute(&mut *tx).await.map_err(db_error)?;
        update_status(&mut tx, current, ConsumerStatus::Rebuilding).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(StagedRebuildProgress {
            cursor,
            next_offset: 0,
            complete: false,
        })
    }

    /// Resumes a reviewed rebuild and stages at most 16 pages in one worker pass.
    /// Each page commits independently. A failed page leaves the last successful offset
    /// durable. Publication remains a separate reviewed transaction.
    pub async fn stage_rebuild_batch(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        max_pages: u8,
        projection: &dyn PostgresFeedStagedProjection,
    ) -> Result<StagedRebuildProgress, FeedError> {
        if !(1..=MAX_REBUILD_BATCH_PAGES).contains(&max_pages) {
            return Err(FeedError::LimitExceeded("staged rebuild page batch"));
        }
        let mut progress = self.begin_staged_rebuild(plan, expected_digest).await?;
        for _ in 0..max_pages {
            if progress.complete {
                break;
            }
            progress = self
                .stage_rebuild_page(plan, expected_digest, progress.next_offset, projection)
                .await?;
        }
        Ok(progress)
    }

    /// Stages one bounded page and commits its progress atomically with the shadow writes.
    pub async fn stage_rebuild_page(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        offset: u64,
        projection: &dyn PostgresFeedStagedProjection,
    ) -> Result<StagedRebuildProgress, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, plan.consumer_id).await?;
        require_rebuilding(&current, plan)?;
        let mut progress = load_progress(&mut tx, plan, expected_digest).await?;
        if progress.next_offset != offset {
            return Err(FeedError::CheckpointConflict);
        }
        let (_, cursor) = self
            .review_staged(&mut tx, &current, plan, expected_digest)
            .await?;
        if progress.cursor != cursor {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        if !progress.complete {
            let started = database_now(&mut tx).await?;
            let page = read_page(&mut tx, &current, snapshot_id(plan)?, offset).await?;
            progress.next_offset = page.next_offset;
            progress.complete = page.next_offset == offset;
            if !progress.complete {
                projection
                    .stage_page(
                        &mut tx,
                        &StagedRebuildPage {
                            plan_id: plan.plan_id,
                            cursor,
                            after: offset,
                            through: page.next_offset,
                            entities: &page.entities,
                        },
                    )
                    .await?;
            }
            let finished = verify_runtime(&mut tx, &current.registration, started).await?;
            plan.validate(&current.registration.authorization, finished)?;
            sqlx::query("UPDATE aequora_feed_staged_rebuilds SET next_offset=$2,complete=$3 WHERE consumer_id=$1")
                .bind(cursor.consumer_id.as_uuid()).bind(number(progress.next_offset)?).bind(progress.complete)
                .execute(&mut *tx).await.map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(progress)
    }

    /// Atomically publishes the verified shadow projection and its cursor.
    pub async fn finish_staged_rebuild(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        projection: &dyn PostgresFeedStagedProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, plan.consumer_id).await?;
        let bytes = encode(plan)?;
        let evidence = RecoveryEvidence {
            expected_digest,
            ..RecoveryEvidence::default()
        };
        if let Some(cursor) = recovery_receipt(&mut tx, plan, &bytes, evidence).await? {
            return Ok(cursor);
        }
        require_rebuilding(&current, plan)?;
        let progress = load_progress(&mut tx, plan, expected_digest).await?;
        if !progress.complete {
            return Err(FeedError::RebuildVerificationFailed);
        }
        let (admin, cursor) = self
            .review_staged(&mut tx, &current, plan, expected_digest)
            .await?;
        if progress.cursor != cursor {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let started = database_now(&mut tx).await?;
        let actual_digest = projection.publish(&mut tx, plan.plan_id, cursor).await?;
        if expected_digest.is_some_and(|expected| actual_digest != Some(expected)) {
            return Err(FeedError::RebuildVerificationFailed);
        }
        let finished = verify_runtime(&mut tx, &current.registration, started).await?;
        plan.validate(&current.registration.authorization, finished)?;
        apply_reset_cursor(&mut tx, &current.registration, cursor).await?;
        write_receipt(
            &mut tx,
            plan,
            admin,
            &bytes,
            cursor,
            RecoveryEvidence {
                actual_digest,
                ..evidence
            },
            finished,
        )
        .await?;
        delete_progress(&mut tx, plan).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    /// Discards a staging namespace under the current authority. The host authorizes
    /// cancellation separately so expired plans can be cleaned up. The cursor stays put.
    pub async fn abort_staged_rebuild(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        projection: &dyn PostgresFeedStagedProjection,
    ) -> Result<(), FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, plan.consumer_id).await?;
        require_rebuilding(&current, plan)?;
        load_progress(&mut tx, plan, expected_digest).await?;
        projection.discard(&mut tx, plan.plan_id).await?;
        let cancelled_ms = database_now(&mut tx).await?;
        sqlx::query(
            "INSERT INTO aequora_feed_staged_cancellations (plan_id,consumer_id,cancelled_ms)
             VALUES ($1,$2,$3)",
        )
        .bind(plan.plan_id.as_uuid())
        .bind(plan.consumer_id.as_uuid())
        .bind(number(cancelled_ms)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        delete_progress(&mut tx, plan).await?;
        update_status(&mut tx, current, ConsumerStatus::Paused).await?;
        tx.commit().await.map_err(db_error)
    }

    async fn review_staged(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        current: &ConsumerRow,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<(Uuid, ConsumerCursor), FeedError> {
        let snapshot = snapshot_id(plan)?;
        if current.registration.rebuildability != Rebuildability::CanRebuild {
            return Err(FeedError::InvalidStatusTransition);
        }
        if current.cursor.authority_id != self.authority.authority_id
            || current.cursor.authority_epoch > self.authority.epoch
        {
            return Err(FeedError::AuthorityRollback);
        }
        verify_snapshot_filter(&current.registration)?;
        plan.validate(&current.registration.authorization, database_now(tx).await?)?;
        let target = snapshot_reset_target(current.tenant, plan, expected_digest)?;
        let admin = verify_admin_review(tx, plan, target).await?;
        let snapshot = self
            .snapshot_plan(
                tx,
                &current.registration,
                current.tenant,
                current.scope,
                snapshot,
                expected_digest,
            )
            .await?;
        Ok((
            admin,
            ConsumerCursor {
                consumer_id: plan.consumer_id,
                authority_id: snapshot.authority_id,
                authority_epoch: snapshot.authority_epoch,
                sequence: snapshot.snapshot_sequence,
            },
        ))
    }
}

pub(super) async fn require_uncancelled(
    tx: &mut Transaction<'_, Postgres>,
    plan: ConsumerResetPlanId,
) -> Result<(), FeedError> {
    let cancelled: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_feed_staged_cancellations WHERE plan_id=$1)",
    )
    .bind(plan.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if cancelled {
        return Err(FeedError::ResetNotAuthorized);
    }
    Ok(())
}

fn snapshot_id(plan: &ConsumerResetPlan) -> Result<SnapshotId, FeedError> {
    match plan.mode {
        ConsumerResetMode::RebuildFromSnapshot(snapshot)
            if !plan.plan_id.as_uuid().is_nil()
                && plan.consumer_id == plan.expected_cursor.consumer_id =>
        {
            Ok(snapshot)
        }
        _ => Err(FeedError::ResetNotAuthorized),
    }
}

fn require_rebuilding(current: &ConsumerRow, plan: &ConsumerResetPlan) -> Result<(), FeedError> {
    if current.cursor != plan.expected_cursor {
        return Err(FeedError::CheckpointConflict);
    }
    if current.registration.status != ConsumerStatus::Rebuilding || current.lease.is_some() {
        return Err(FeedError::InvalidStatusTransition);
    }
    Ok(())
}

async fn load_progress(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ConsumerResetPlan,
    expected_digest: Option<[u8; 32]>,
) -> Result<StagedRebuildProgress, FeedError> {
    let row = sqlx::query(
        "SELECT plan,expected_digest,target_cursor,next_offset,complete FROM aequora_feed_staged_rebuilds
         WHERE consumer_id=$1 AND plan_id=$2",
    )
    .bind(plan.consumer_id.as_uuid()).bind(plan.plan_id.as_uuid()).fetch_optional(&mut **tx)
        .await.map_err(db_error)?.ok_or(FeedError::ResetNotAuthorized)?;
    if row.try_get::<&[u8], _>("plan").map_err(db_error)? != encode(plan)?
        || row
            .try_get::<Option<&[u8]>, _>("expected_digest")
            .map_err(db_error)?
            != expected_digest.as_ref().map(<[u8; 32]>::as_slice)
    {
        return Err(FeedError::ResetNotAuthorized);
    }
    let cursor = postcard::from_bytes(row.try_get("target_cursor").map_err(db_error)?)
        .map_err(|_| FeedError::CorruptJournalEvent)?;
    Ok(StagedRebuildProgress {
        cursor,
        next_offset: unsigned(row.try_get("next_offset").map_err(db_error)?)?,
        complete: row.try_get("complete").map_err(db_error)?,
    })
}

async fn delete_progress(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ConsumerResetPlan,
) -> Result<(), FeedError> {
    sqlx::query("DELETE FROM aequora_feed_staged_rebuilds WHERE consumer_id=$1 AND plan_id=$2")
        .bind(plan.consumer_id.as_uuid())
        .bind(plan.plan_id.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

async fn update_status(
    tx: &mut Transaction<'_, Postgres>,
    mut row: ConsumerRow,
    status: ConsumerStatus,
) -> Result<(), FeedError> {
    // These transitions are owned by the staged recovery transaction.
    row.registration.status = status;
    sqlx::query("UPDATE aequora_feed_consumers SET registration=$2 WHERE consumer_id=$1")
        .bind(row.cursor.consumer_id.as_uuid())
        .bind(encode(&row.registration)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

struct Page {
    next_offset: u64,
    entities: Vec<SnapshotEntity>,
}

async fn read_page(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    snapshot: SnapshotId,
    offset: u64,
) -> Result<Page, FeedError> {
    let types = current
        .registration
        .filter
        .entity_types
        .iter()
        .copied()
        .map(i32::from)
        .collect::<Vec<_>>();
    let rows = sqlx::query(
        "WITH prefix AS MATERIALIZED (
           SELECT entity_order,(cardinality($4::int[])=0 OR entity_type=ANY($4)) AS selected,
                  octet_length(payload) AS payload_size
             FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2 AND entity_order >= $3
             ORDER BY entity_order LIMIT $5
         ), measured AS (
           SELECT entity_order,selected,sum(CASE WHEN selected THEN payload_size ELSE 0 END)
                 OVER (ORDER BY entity_order) AS bytes FROM prefix
         )
         SELECT measured.entity_order, selected, entity_type,entity_id,entity_version,tombstone,
             CASE WHEN selected AND bytes <= $6 THEN payload END AS selected_payload, bytes
           FROM measured JOIN aequora_snapshot_entities AS entity ON entity.entity_order=measured.entity_order
                AND entity.tenant_id=$1 AND entity.snapshot_id=$2 ORDER BY measured.entity_order",
    )
    .bind(current.tenant.as_uuid()).bind(snapshot.as_uuid()).bind(number(offset)?)
    .bind(types).bind(MAX_PAGE_ROWS).bind(MAX_PAGE_BYTES)
    .fetch_all(&mut **tx).await.map_err(db_error)?;
    let mut page = Page {
        next_offset: offset,
        entities: Vec::new(),
    };
    for row in &rows {
        if unsigned(row.try_get("entity_order").map_err(db_error)?)? != page.next_offset {
            return Err(FeedError::CorruptJournalEvent);
        }
        if row.try_get::<i64, _>("bytes").map_err(db_error)? > MAX_PAGE_BYTES {
            if page.next_offset == offset {
                return Err(FeedError::LimitExceeded("staged snapshot entity"));
            }
            break;
        }
        if row.try_get::<bool, _>("selected").map_err(db_error)? {
            let entity = crate::snapshot_entity_from_row(
                row,
                row.try_get("selected_payload").map_err(db_error)?,
            )
            .map_err(|_| FeedError::CorruptJournalEvent)?;
            if super::super::partitions::selects_entity(
                current.partition.as_ref(),
                &current.registration,
                current.tenant,
                entity.entity,
            )? {
                page.entities.push(entity);
            }
        }
        page.next_offset = page
            .next_offset
            .checked_add(1)
            .ok_or(FeedError::ArithmeticOverflow)?;
    }
    Ok(page)
}
