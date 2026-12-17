//! Atomic snapshot replacement and reviewed recovery receipts.

use super::{
    ConsumerRow, PostgresFeedStore, database_now, db_error, encode, insert_consumer, journal,
    lock_consumer, number, require_active, unsigned, verify_registration,
};
use aequora_authority::admin::{
    AdminApproval, AdminCommand, AdminOperationRecord, AdminOperationStatus, AdminTarget,
    ApprovalStatus,
};
use aequora_protocol::{
    SnapshotEntity,
    feed::{
        ConsumerBootstrapMode, ConsumerCursor, ConsumerRebuildPlan, ConsumerRegistration,
        ConsumerReplaySource, ConsumerResetMode, ConsumerResetPlan, ConsumerStatus, FeedError,
        Rebuildability,
    },
};
use aequora_types::{Sequence, SnapshotId, SyncScopeId, TenantId};
use async_trait::async_trait;
use sqlx::{Postgres, Row, Transaction, types::Uuid};

pub(crate) const MIGRATION_0011: &str = r"
CREATE TABLE aequora_feed_recovery_receipts (
    plan_id uuid PRIMARY KEY,
    admin_operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations(operation_id),
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    plan bytea NOT NULL CHECK (octet_length(plan) <= 262144),
    result_cursor bytea NOT NULL CHECK (octet_length(result_cursor) <= 256),
    expected_projection_digest bytea CHECK (octet_length(expected_projection_digest)=32),
    projection_digest bytea CHECK (octet_length(projection_digest)=32),
    completed_ms bigint NOT NULL CHECK (completed_ms >= 0)
);
";

pub(crate) const MIGRATION_0012: &str = "
ALTER TABLE aequora_feed_recovery_receipts
    ADD COLUMN reviewed_boundary bigint CHECK (reviewed_boundary >= 0);
";

mod cursor_reset;
mod staged;
pub use cursor_reset::{
    FeedResetBounds, PostgresFeedReplayProjection, replay_reset_target, skip_reset_target,
};
pub(crate) use staged::{MIGRATION_0014, MIGRATION_0016};
pub use staged::{PostgresFeedStagedProjection, StagedRebuildPage, StagedRebuildProgress};

#[derive(Clone, Copy, Default)]
struct RecoveryEvidence {
    boundary: Option<Sequence>,
    expected_digest: Option<[u8; 32]>,
    actual_digest: Option<[u8; 32]>,
}

const MAX_SNAPSHOT_ENTITIES: i64 = 2_048;
const MAX_SNAPSHOT_BYTES: i64 = 16 * 1024 * 1024;

/// Replaces a consumer's local SQL projection from a complete, scoped snapshot.
/// All writes must use the supplied transaction. The callback owns the application
/// projection and returns its verification digest when the caller requires one.
#[async_trait]
pub trait PostgresFeedSnapshotProjection: Send + Sync {
    async fn replace(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cursor: ConsumerCursor,
        entities: &[SnapshotEntity],
    ) -> Result<Option<[u8; 32]>, FeedError>;
}

/// Builds the exact target to use in the reviewed `AdminCommand::ResetConsumer`.
/// The `audit_event_id` field names the durable admin operation whose execution audit
/// authorizes recovery. Allocate its ID before submitting the command for review.
pub fn snapshot_reset_target(
    tenant: TenantId,
    plan: &ConsumerResetPlan,
    expected_digest: Option<[u8; 32]>,
) -> Result<AdminTarget, FeedError> {
    reset_target(
        tenant,
        plan,
        expected_digest,
        "consumer-snapshot-reset",
        "aequora/feed-reset-target/v1",
    )
}

fn reset_target(
    tenant: TenantId,
    plan: &ConsumerResetPlan,
    evidence: impl serde::Serialize,
    kind: &str,
    domain: &str,
) -> Result<AdminTarget, FeedError> {
    let mut draft = plan.clone();
    draft.approved = false;
    let bytes = encode(&(tenant, &draft, evidence))?;
    let digest = blake3::derive_key(domain, &bytes);
    Ok(AdminTarget {
        kind: kind.to_owned(),
        id: format!("{}:{}", plan.consumer_id.as_uuid(), hex::encode(digest)),
        tenant_id: Some(tenant),
    })
}

impl PostgresFeedStore {
    /// Registers a non-delivering snapshot-and-tail consumer for a reviewed staged rebuild.
    /// The returned zero offset is the expected cursor for review. The installed cursor is
    /// unavailable to readers until the selected snapshot is published with its projection.
    /// Retrying the exact preparation before publication returns the same review boundary.
    pub async fn prepare_staged_bootstrap(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
        snapshot: SnapshotId,
    ) -> Result<ConsumerCursor, FeedError> {
        verify_registration(registration, tenant, scope)?;
        require_active(registration.status)?;
        if registration.bootstrap != ConsumerBootstrapMode::SnapshotAndTail
            || registration.rebuildability != Rebuildability::CanRebuild
        {
            return Err(FeedError::InvalidRegistration(
                "staged snapshot bootstrap mode",
            ));
        }
        verify_snapshot_filter(registration)?;
        let mut waiting = registration.clone();
        waiting.status = ConsumerStatus::Paused;
        let cursor = ConsumerCursor {
            consumer_id: waiting.consumer_id,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            sequence: Sequence(0),
        };
        let mut tx = self.transaction().await?;
        match insert_consumer(&mut tx, &waiting, tenant, scope, cursor).await {
            Ok(()) => {
                self.snapshot_plan(&mut tx, &waiting, tenant, scope, snapshot, None)
                    .await?;
                sqlx::query("UPDATE aequora_feed_consumers SET bootstrap_snapshot_id=$2 WHERE consumer_id=$1")
                    .bind(cursor.consumer_id.as_uuid()).bind(snapshot.as_uuid())
                    .execute(&mut *tx).await.map_err(db_error)?;
            }
            Err(FeedError::ConsumerIdentityReused) => {
                let mut saved = lock_consumer(&mut tx, cursor.consumer_id).await?;
                if saved.registration.status == ConsumerStatus::Rebuilding {
                    saved.registration.status = ConsumerStatus::Paused;
                }
                if saved.registration != waiting
                    || saved.tenant != tenant
                    || saved.scope != scope
                    || saved.cursor != cursor
                    || saved.bootstrap_snapshot != Some(snapshot)
                {
                    return Err(FeedError::ConsumerIdentityReused);
                }
            }
            Err(error) => return Err(error),
        }
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    /// Installs a retained snapshot for a new snapshot-and-tail consumer. The projection
    /// and initial consumer cursor become visible together.
    pub async fn bootstrap_snapshot(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
        snapshot: SnapshotId,
        projection: &dyn PostgresFeedSnapshotProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        verify_registration(registration, tenant, scope)?;
        require_active(registration.status)?;
        if registration.bootstrap != ConsumerBootstrapMode::SnapshotAndTail
            || registration.rebuildability != Rebuildability::CanRebuild
        {
            return Err(FeedError::InvalidRegistration("snapshot bootstrap mode"));
        }
        verify_snapshot_filter(registration)?;
        let mut tx = self.transaction().await?;
        let snapshot = self
            .snapshot_plan(&mut tx, registration, tenant, scope, snapshot, None)
            .await?;
        let cursor = snapshot.activate(snapshot.snapshot_sequence, None)?;
        insert_consumer(&mut tx, registration, tenant, scope, cursor).await?;
        let started = database_now(&mut tx).await?;
        replace_projection(&mut tx, tenant, registration, &snapshot, None, projection).await?;
        verify_runtime(&mut tx, registration, started).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    /// Rebuilds an existing paused or failed consumer from an exact reviewed snapshot plan.
    /// The SQL projection replacement, cursor, fence revocation, and replay receipt commit
    /// together. The consumer is left paused for an explicit resume.
    pub async fn reset_with_snapshot(
        &self,
        plan: &ConsumerResetPlan,
        expected_digest: Option<[u8; 32]>,
        projection: &dyn PostgresFeedSnapshotProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        if plan.plan_id.as_uuid().is_nil() || plan.consumer_id != plan.expected_cursor.consumer_id {
            return Err(FeedError::ResetNotAuthorized);
        }
        let ConsumerResetMode::RebuildFromSnapshot(snapshot_id) = plan.mode else {
            return Err(FeedError::ResetNotAuthorized);
        };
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
        require_reset_ready(&current, plan)?;
        staged::require_uncancelled(&mut tx, plan.plan_id).await?;
        if current.registration.rebuildability != Rebuildability::CanRebuild {
            return Err(FeedError::InvalidStatusTransition);
        }
        if current.cursor.authority_id != self.authority.authority_id
            || current.cursor.authority_epoch > self.authority.epoch
        {
            return Err(FeedError::AuthorityRollback);
        }
        verify_snapshot_filter(&current.registration)?;
        let now = database_now(&mut tx).await?;
        plan.validate(&current.registration.authorization, now)?;
        let target = snapshot_reset_target(current.tenant, plan, expected_digest)?;
        let admin = verify_admin_review(&mut tx, plan, target).await?;
        let snapshot = self
            .snapshot_plan(
                &mut tx,
                &current.registration,
                current.tenant,
                current.scope,
                snapshot_id,
                expected_digest,
            )
            .await?;
        let actual_digest = replace_projection(
            &mut tx,
            current.tenant,
            &current.registration,
            &snapshot,
            current.partition.as_ref(),
            projection,
        )
        .await?;
        let cursor = snapshot.activate(snapshot.snapshot_sequence, actual_digest)?;
        let finished = verify_runtime(&mut tx, &current.registration, now).await?;
        plan.validate(&current.registration.authorization, finished)?;

        apply_reset_cursor(&mut tx, &current, cursor).await?;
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
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    async fn snapshot_plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
        snapshot: SnapshotId,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<ConsumerRebuildPlan, FeedError> {
        super::retention::lock_scope_floor(tx, tenant, scope)
            .await
            .map_err(|error| super::store_error(&error))?;
        let sequence: i64 = sqlx::query_scalar(
            "SELECT cursor_sequence FROM aequora_snapshots WHERE tenant_id=$1 AND snapshot_id=$2
             AND scope_id=$3 AND authority_id=$4 AND authority_epoch=$5 AND publication_status='published'",
        )
        .bind(tenant.as_uuid())
        .bind(snapshot.as_uuid())
        .bind(scope.as_uuid())
        .bind(self.authority.authority_id.as_uuid())
        .bind(number(self.authority.epoch.get())?)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let sequence = Sequence(unsigned(sequence)?);
        let (floor, head) = journal::bounds(tx, tenant, scope).await?;
        if sequence < floor || sequence > head {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        if sequence < head {
            verify_snapshot_tail(tx, tenant, scope, sequence, self.authority).await?;
        }
        Ok(ConsumerRebuildPlan {
            consumer_id: registration.consumer_id,
            snapshot_id: snapshot,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            snapshot_sequence: sequence,
            projection_version: registration.projection_version,
            source: ConsumerReplaySource::SnapshotPlusJournal,
            expected_projection_digest: expected_digest,
        })
    }
}

fn require_reset_ready(
    current: &super::ConsumerRow,
    plan: &ConsumerResetPlan,
) -> Result<(), FeedError> {
    if current.cursor != plan.expected_cursor {
        return Err(FeedError::CheckpointConflict);
    }
    if current
        .bootstrap_snapshot
        .is_some_and(|snapshot| plan.mode != ConsumerResetMode::RebuildFromSnapshot(snapshot))
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    if !matches!(
        current.registration.status,
        ConsumerStatus::Paused | ConsumerStatus::Failed
    ) || current.lease.is_some()
    {
        return Err(FeedError::InvalidStatusTransition);
    }
    Ok(())
}

async fn apply_reset_cursor(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    cursor: ConsumerCursor,
) -> Result<(), FeedError> {
    if current.partition_drain.is_some() && current.active_drain(database_now(tx).await?).is_some()
    {
        return Err(FeedError::CheckpointConflict);
    }
    let mut registration = current.registration.clone();
    registration.status = registration.status.transition(ConsumerStatus::Paused)?;
    sqlx::query(
        "UPDATE aequora_feed_consumers SET authority_epoch=$2,offset_sequence=$3,
             registration=$4,worker_id=NULL,expires_ms=NULL,bootstrap_snapshot_id=NULL WHERE consumer_id=$1",
    )
    .bind(cursor.consumer_id.as_uuid())
    .bind(number(cursor.authority_epoch.get())?)
    .bind(number(cursor.sequence.0)?)
    .bind(encode(&registration)?)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(())
}

fn verify_snapshot_filter(registration: &ConsumerRegistration) -> Result<(), FeedError> {
    if !registration.filter.event_kinds.is_empty()
        || !registration.filter.operation_kinds.is_empty()
    {
        return Err(FeedError::InvalidRegistration(
            "snapshot cannot reproduce event-history filters",
        ));
    }
    Ok(())
}

async fn replace_projection(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    registration: &ConsumerRegistration,
    plan: &ConsumerRebuildPlan,
    partition: Option<&super::partitions::PartitionMembership>,
    projection: &dyn PostgresFeedSnapshotProjection,
) -> Result<Option<[u8; 32]>, FeedError> {
    let (count, bytes, first, last): (i64, i64, Option<i64>, Option<i64>) = sqlx::query_as(
        "SELECT count(*),COALESCE(sum(size),0)::bigint,min(entity_order),max(entity_order) FROM (
           SELECT entity_order,octet_length(payload)::bigint AS size FROM aequora_snapshot_entities
           WHERE tenant_id=$1 AND snapshot_id=$2 ORDER BY entity_order LIMIT $3
         ) AS bounded",
    )
    .bind(tenant.as_uuid())
    .bind(plan.snapshot_id.as_uuid())
    .bind(MAX_SNAPSHOT_ENTITIES + 1)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if count > MAX_SNAPSHOT_ENTITIES || bytes > MAX_SNAPSHOT_BYTES {
        return Err(FeedError::LimitExceeded("atomic snapshot projection"));
    }
    if count != 0 && (first != Some(0) || last != Some(count - 1)) {
        return Err(FeedError::CorruptJournalEvent);
    }
    let entity_types = registration
        .filter
        .entity_types
        .iter()
        .copied()
        .map(i32::from)
        .collect::<Vec<_>>();
    let rows = sqlx::query(
        "SELECT entity_type,entity_id,entity_version,payload,tombstone
         FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2
         AND (cardinality($3::int[])=0 OR entity_type=ANY($3)) ORDER BY entity_order",
    )
    .bind(tenant.as_uuid())
    .bind(plan.snapshot_id.as_uuid())
    .bind(entity_types)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    let mut entities = Vec::with_capacity(rows.len());
    for row in &rows {
        let entity =
            crate::snapshot_entity_from_row(row, row.try_get("payload").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        if super::partitions::selects_entity(partition, registration, tenant, entity.entity)? {
            entities.push(entity);
        }
    }
    // The snapshot descriptor is authoritative. The projector may verify additional digest evidence.
    let cursor = ConsumerCursor {
        consumer_id: plan.consumer_id,
        authority_id: plan.authority_id,
        authority_epoch: plan.authority_epoch,
        sequence: plan.snapshot_sequence,
    };
    projection.replace(tx, cursor, &entities).await
}

pub(super) async fn verify_snapshot_tail(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    sequence: Sequence,
    authority: aequora_authority::AuthorityCommitContext,
) -> Result<(), FeedError> {
    let first: Option<(i64, Option<Uuid>, Option<i64>)> = sqlx::query_as(
        "SELECT sequence,authority_id,authority_epoch FROM aequora_sync_events
         WHERE tenant_id=$1 AND scope_id=$2 AND sequence>$3 ORDER BY sequence LIMIT 1",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(number(sequence.0)?)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    let expected = sequence
        .0
        .checked_add(1)
        .ok_or(FeedError::ArithmeticOverflow)?;
    if first
        != Some((
            number(expected)?,
            Some(authority.authority_id.as_uuid()),
            Some(number(authority.epoch.get())?),
        ))
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(())
}

async fn verify_admin_review(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ConsumerResetPlan,
    target: AdminTarget,
) -> Result<Uuid, FeedError> {
    let admin = plan
        .audit_event_id
        .filter(|value| !value.is_nil())
        .ok_or(FeedError::ResetNotAuthorized)?;
    verify_consumer_admin_review(tx, admin, &plan.authorized_by, target).await?;
    Ok(admin)
}

pub(super) async fn verify_consumer_admin_review(
    tx: &mut Transaction<'_, Postgres>,
    admin: Uuid,
    authorized_by: &str,
    target: AdminTarget,
) -> Result<(), FeedError> {
    let row = sqlx::query(
        "SELECT operation.record,
         EXISTS(SELECT 1 FROM aequora_admin_audit_events AS audit
                WHERE audit.operation_id=operation.operation_id AND audit.kind='executing') AS audited,
         approval.record AS approval
         FROM aequora_admin_operations AS operation
         JOIN aequora_admin_approvals AS approval ON approval.operation_id=operation.operation_id
         WHERE operation.operation_id=$1
         FOR SHARE OF operation,approval",
    ).bind(admin).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(FeedError::ResetNotAuthorized)?;
    let action: AdminOperationRecord =
        postcard::from_bytes(row.try_get("record").map_err(db_error)?)
            .map_err(|_| FeedError::ResetNotAuthorized)?;
    let approval: AdminApproval = postcard::from_bytes(row.try_get("approval").map_err(db_error)?)
        .map_err(|_| FeedError::ResetNotAuthorized)?;
    if !row.try_get::<bool, _>("audited").map_err(db_error)?
        || action.status != AdminOperationStatus::Executing
        || action.action.admin_operation_id.as_uuid() != admin
        || action.action.actor.principal_id != authorized_by
        || action.action.command != (AdminCommand::ResetConsumer { target })
        || action
            .action
            .digest()
            .map_err(|_| FeedError::ResetNotAuthorized)?
            != action.payload_digest
        || approval.status != ApprovalStatus::Approved
        || Some(approval.approval_id) != action.approval_id
        || approval.admin_operation_id.as_uuid() != admin
        || approval.action_digest != action.payload_digest
        || approval.requestor != authorized_by
        || approval
            .approver
            .as_ref()
            .is_none_or(|actor| actor == &approval.requestor)
    {
        return Err(FeedError::ResetNotAuthorized);
    }
    Ok(())
}

async fn recovery_receipt(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ConsumerResetPlan,
    bytes: &[u8],
    evidence: RecoveryEvidence,
) -> Result<Option<ConsumerCursor>, FeedError> {
    let row = sqlx::query(
        "SELECT plan,result_cursor,expected_projection_digest,reviewed_boundary FROM aequora_feed_recovery_receipts WHERE plan_id=$1",
    ).bind(plan.plan_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some(row) = row else { return Ok(None) };
    if row.try_get::<&[u8], _>("plan").map_err(db_error)? != bytes
        || row
            .try_get::<Option<&[u8]>, _>("expected_projection_digest")
            .map_err(db_error)?
            != evidence.expected_digest.as_ref().map(<[u8; 32]>::as_slice)
        || row
            .try_get::<Option<i64>, _>("reviewed_boundary")
            .map_err(db_error)?
            != evidence
                .boundary
                .map(|sequence| number(sequence.0))
                .transpose()?
    {
        return Err(FeedError::ResetNotAuthorized);
    }
    let cursor: ConsumerCursor =
        postcard::from_bytes(row.try_get("result_cursor").map_err(db_error)?)
            .map_err(|_| FeedError::CorruptJournalEvent)?;
    if cursor.consumer_id != plan.consumer_id {
        return Err(FeedError::CorruptJournalEvent);
    }
    Ok(Some(cursor))
}

async fn write_receipt(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ConsumerResetPlan,
    admin: Uuid,
    bytes: &[u8],
    cursor: ConsumerCursor,
    evidence: RecoveryEvidence,
    finished: u64,
) -> Result<(), FeedError> {
    let result = sqlx::query(
        "INSERT INTO aequora_feed_recovery_receipts
         (plan_id,admin_operation_id,consumer_id,plan,result_cursor,expected_projection_digest,projection_digest,completed_ms,reviewed_boundary)
         VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING",
    ).bind(plan.plan_id.as_uuid()).bind(admin).bind(cursor.consumer_id.as_uuid()).bind(bytes).bind(encode(&cursor)?)
        .bind(evidence.expected_digest.as_ref().map(<[u8;32]>::as_slice))
        .bind(evidence.actual_digest.as_ref().map(<[u8;32]>::as_slice))
        .bind(number(finished)?).bind(evidence.boundary.map(|sequence| number(sequence.0)).transpose()?).execute(&mut **tx).await.map_err(db_error)?;
    if result.rows_affected() != 1 {
        return Err(FeedError::ResetNotAuthorized);
    }
    Ok(())
}

async fn verify_runtime(
    tx: &mut Transaction<'_, Postgres>,
    registration: &ConsumerRegistration,
    started: u64,
) -> Result<u64, FeedError> {
    let now = database_now(tx).await?;
    if now.saturating_sub(started) > registration.batch.max_processing_ms {
        return Err(FeedError::LimitExceeded("feed recovery processing time"));
    }
    Ok(now)
}
