//! Reviewed changes to per-entity routing at a shared, fenced journal boundary.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ChangeFeedEvent, ConsumerCursor, ConsumerGroupId, ConsumerId, ConsumerPartitionCursor,
    ConsumerQuarantineRecord, ConsumerRetentionPolicy, ConsumerStatus, FeedError, QuarantineState,
    partition_for_entity,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction, postgres::PgRow, types::Uuid};

use super::{
    ConsumerRow, PostgresFeedPartition, PostgresFeedStore, database_now, db_error, encode,
    insert_consumer, journal, lock_consumer, number, partitions, partitions::unique_non_nil,
    recovery, retention, store_error, unsigned, verify_registration,
};

pub(crate) const MIGRATION_0031: &str = r"
CREATE TABLE aequora_feed_partition_cutovers (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    source_group_id uuid NOT NULL UNIQUE REFERENCES aequora_feed_partition_groups(group_id),
    replacement_group_id uuid NOT NULL UNIQUE REFERENCES aequora_feed_partition_groups(group_id),
    tenant_id uuid NOT NULL,
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32)
);
";

pub(crate) const MIGRATION_0032: &str = r"
CREATE TABLE aequora_feed_partition_drains (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    boundary bigint NOT NULL CHECK (boundary >= 0),
    authority_epoch bigint NOT NULL CHECK (authority_epoch > 0),
    expires_ms bigint NOT NULL CHECK (expires_ms > 0),
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32)
);
ALTER TABLE aequora_feed_consumers
    ADD COLUMN partition_drain_id uuid REFERENCES aequora_feed_partition_drains(admin_operation_id),
    ADD CHECK (partition_drain_id IS NULL OR partition_group_id IS NOT NULL);
";

mod schedule;
pub(crate) use schedule::MIGRATION_0044;
pub use schedule::ScheduledPartitionCutoverPoll;

#[derive(Clone, Copy)]
pub(super) struct PartitionDrain {
    pub(super) boundary: Sequence,
    operation_id: Uuid,
    authority_epoch: u64,
    expires_ms: u64,
}

pub(super) fn decode_drain(row: &PgRow) -> Result<Option<PartitionDrain>, FeedError> {
    let Some(operation_id) = row.try_get("partition_drain_id").map_err(db_error)? else {
        return Ok(None);
    };
    Ok(Some(PartitionDrain {
        operation_id,
        boundary: Sequence(unsigned(row.try_get("drain_boundary").map_err(db_error)?)?),
        authority_epoch: unsigned(row.try_get("drain_epoch").map_err(db_error)?)?,
        expires_ms: unsigned(row.try_get("drain_expires_ms").map_err(db_error)?)?,
    }))
}

impl ConsumerRow {
    pub(super) fn active_drain(&self, now: u64) -> Option<PartitionDrain> {
        self.partition_drain.filter(|drain| {
            drain.authority_epoch == self.cursor.authority_epoch.get() && now < drain.expires_ms
        })
    }
}

/// Exact review for replacing one per-entity group at its shared checkpoint.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PostgresFeedRepartitionPlan {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub boundary: Sequence,
    pub source_group: ConsumerGroupId,
    pub replacement_group: ConsumerGroupId,
    /// New partitions in routing order, with new consumer identities.
    pub members: Vec<PostgresFeedPartition>,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
    pub expires_at_unix_ms: u64,
}

impl PostgresFeedRepartitionPlan {
    /// Returns the exact target for a reviewed `AdminCommand::ResetConsumer`.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        Ok(cutover_target(
            self.tenant,
            self.source_group.as_uuid(),
            &self.digest()?,
        ))
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if !(2..=64).contains(&self.members.len())
            || self.source_group == self.replacement_group
            || self.source_group.as_uuid().is_nil()
            || self.replacement_group.as_uuid().is_nil()
            || self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.authorized_by.len() > 256
            || !unique_non_nil(
                &self
                    .members
                    .iter()
                    .map(|m| m.partition_id.as_uuid())
                    .collect::<Vec<_>>(),
            )
            || !unique_non_nil(
                &self
                    .members
                    .iter()
                    .map(|m| m.consumer_id.as_uuid())
                    .collect::<Vec<_>>(),
            )
        {
            return Err(FeedError::InvalidPartitioning);
        }
        Ok(blake3::derive_key(
            "aequora/feed-partition-cutover/v1",
            &encode(self)?,
        ))
    }
}

pub(super) fn cutover_target(tenant: TenantId, source: Uuid, digest: &[u8]) -> AdminTarget {
    AdminTarget {
        kind: "consumer-partition-cutover".to_owned(),
        id: format!("{source}:{}", hex::encode(digest)),
        tenant_id: Some(tenant),
    }
}

/// Moves application projection ownership at the cutover boundary.
///
/// All writes use the supplied transaction. A shared projection can verify its existing
/// state here. A projection keyed by partition must transfer ownership before returning.
#[async_trait]
pub trait PostgresFeedPartitionCutover: Send + Sync {
    async fn transfer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &PostgresFeedRepartitionPlan,
        previous: &[PostgresFeedPartition],
    ) -> Result<(), FeedError>;
}

/// Outcome of one poll of a reviewed partition cutover.
#[derive(Debug, Eq, PartialEq)]
pub enum PartitionCutoverProgress {
    Draining { remaining: usize },
    Complete(Vec<ConsumerPartitionCursor>),
}

impl PostgresFeedStore {
    /// Arms or checks a drain and commits the cutover when every source member has caught up.
    /// Each call is bounded and can be repeated with the same approval after an interruption.
    pub async fn poll_partition_cutover(
        &self,
        plan: &PostgresFeedRepartitionPlan,
        projection: &dyn PostgresFeedPartitionCutover,
    ) -> Result<PartitionCutoverProgress, FeedError> {
        let remaining = self.arm_repartition_drain(plan).await?;
        if remaining != 0 {
            return Ok(PartitionCutoverProgress::Draining { remaining });
        }
        self.repartition_at_checkpoint(plan, projection)
            .await
            .map(PartitionCutoverProgress::Complete)
    }

    /// Arms the independently reviewed boundary for every source worker in one transaction.
    /// Returns the number of members still below the boundary. Call again to check progress.
    /// Ordinary scans and checkpoints respect the barrier until the approval expires.
    pub async fn arm_repartition_drain(
        &self,
        plan: &PostgresFeedRepartitionPlan,
    ) -> Result<usize, FeedError> {
        self.arm_repartition_drain_inner(plan, false).await
    }

    async fn arm_repartition_drain_inner(
        &self,
        plan: &PostgresFeedRepartitionPlan,
        scheduled: bool,
    ) -> Result<usize, FeedError> {
        let digest = plan.digest()?;
        let mut tx = self.transaction().await?;
        let admin = plan.admin_operation_id.as_uuid();
        if let Some(saved) = cutover_receipt(&mut tx, admin).await? {
            return if saved == digest {
                Ok(0)
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        let sources = lock_sources(&mut tx, plan).await?;
        let started = self
            .check_cutover_review(&mut tx, plan, &digest, &sources)
            .await?;
        let existing: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT review_digest FROM aequora_feed_partition_drains WHERE admin_operation_id=$1",
        )
        .bind(admin)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some(existing) = existing {
            if existing != digest {
                return Err(FeedError::ResetNotAuthorized);
            }
        } else {
            sqlx::query(
                "INSERT INTO aequora_feed_partition_drains
                 (admin_operation_id,boundary,authority_epoch,expires_ms,review_digest)
                 VALUES ($1,$2,$3,$4,$5)",
            )
            .bind(admin)
            .bind(number(plan.boundary.0)?)
            .bind(number(plan.authority_epoch.get())?)
            .bind(number(plan.expires_at_unix_ms)?)
            .bind(digest.as_slice())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        if scheduled {
            schedule::store_schedule(&mut tx, plan, started).await?;
        }
        let remaining = sources
            .iter()
            .filter(|source| source.cursor.sequence < plan.boundary)
            .count();
        // Updating the locked member rows also fences older repeatable-read snapshots.
        sqlx::query(
            "UPDATE aequora_feed_consumers SET partition_drain_id=$2
             WHERE partition_group_id=$1 AND partition_drain_id IS DISTINCT FROM $2",
        )
        .bind(plan.source_group.as_uuid())
        .bind(admin)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        let finished = database_now(&mut tx).await?;
        if finished >= plan.expires_at_unix_ms
            || finished.saturating_sub(started) > sources[0].registration.batch.max_processing_ms
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(remaining)
    }

    /// Atomically installs new routing, retires old workers, and hands off the SQL projection.
    ///
    /// Every source member must be at the exact reviewed checkpoint. An exact retry returns
    /// the original replacement cursors, even after those consumers have advanced.
    pub async fn repartition_at_checkpoint(
        &self,
        plan: &PostgresFeedRepartitionPlan,
        projection: &dyn PostgresFeedPartitionCutover,
    ) -> Result<Vec<ConsumerPartitionCursor>, FeedError> {
        let digest = plan.digest()?;
        let mut tx = self.transaction().await?;
        let admin = plan.admin_operation_id.as_uuid();
        let saved = cutover_receipt(&mut tx, admin).await?;
        let cursors = replacement_cursors(plan);
        if let Some(saved) = saved {
            return if saved == digest {
                Ok(cursors)
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        let sources = lock_sources(&mut tx, plan).await?;
        if sources
            .iter()
            .any(|source| source.cursor.sequence != plan.boundary)
        {
            return Err(FeedError::CheckpointConflict);
        }
        let started = self
            .check_cutover_review(&mut tx, plan, &digest, &sources)
            .await?;
        let deadline = install_replacement(&mut tx, plan, &sources, &cursors, started).await?;
        handoff_quarantine(&mut tx, plan, &sources).await?;
        let previous = sources
            .iter()
            .map(|source| {
                let member = source
                    .partition
                    .as_ref()
                    .ok_or(FeedError::InvalidPartitioning)?;
                Ok(PostgresFeedPartition {
                    partition_id: member.partition,
                    consumer_id: source.cursor.consumer_id,
                })
            })
            .collect::<Result<Vec<_>, FeedError>>()?;
        projection.transfer(&mut tx, plan, &previous).await?;
        let finished = database_now(&mut tx).await?;
        if finished >= plan.expires_at_unix_ms
            || deadline.is_some_and(|deadline| finished >= deadline)
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        if finished.saturating_sub(started) > sources[0].registration.batch.max_processing_ms {
            return Err(FeedError::LimitExceeded(
                "partition cutover processing time",
            ));
        }
        sqlx::query(
            "INSERT INTO aequora_feed_partition_cutovers
             (admin_operation_id,source_group_id,replacement_group_id,tenant_id,review_digest)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(admin)
        .bind(plan.source_group.as_uuid())
        .bind(plan.replacement_group.as_uuid())
        .bind(plan.tenant.as_uuid())
        .bind(digest.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursors)
    }

    async fn check_cutover_review(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &PostgresFeedRepartitionPlan,
        digest: &[u8; 32],
        sources: &[ConsumerRow],
    ) -> Result<u64, FeedError> {
        if plan.authority_id != self.authority.authority_id
            || plan.authority_epoch != self.authority.epoch
        {
            return Err(FeedError::WrongEpochOrOrder);
        }
        let now = database_now(tx).await?;
        let id = plan.admin_operation_id.as_uuid();
        if now >= plan.expires_at_unix_ms
            || sources.iter().any(|source| {
                source
                    .active_drain(now)
                    .is_some_and(|drain| drain.operation_id != id)
            })
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        retention::lock_scope_floor(tx, plan.tenant, plan.scope)
            .await
            .map_err(|error| store_error(&error))?;
        let (floor, head) = journal::bounds(tx, plan.tenant, plan.scope).await?;
        if plan.boundary > head || sources.iter().any(|source| source.cursor.sequence < floor) {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        recovery::verify_consumer_admin_review(
            tx,
            id,
            &plan.authorized_by,
            cutover_target(plan.tenant, plan.source_group.as_uuid(), digest),
        )
        .await?;
        Ok(now)
    }
}

async fn cutover_receipt(
    tx: &mut Transaction<'_, Postgres>,
    admin: Uuid,
) -> Result<Option<Vec<u8>>, FeedError> {
    sqlx::query_scalar(
        "SELECT review_digest FROM aequora_feed_partition_cutovers WHERE admin_operation_id=$1",
    )
    .bind(admin)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

async fn lock_sources(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
) -> Result<Vec<ConsumerRow>, FeedError> {
    let members: Vec<Uuid> = sqlx::query_scalar(
        "SELECT consumer_id FROM aequora_feed_consumers WHERE partition_group_id=$1
         ORDER BY consumer_id LIMIT 65",
    )
    .bind(plan.source_group.as_uuid())
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    if !(2..=64).contains(&members.len()) {
        return Err(FeedError::InvalidPartitioning);
    }
    let mut sources = Vec::with_capacity(members.len());
    for id in &members {
        let current = lock_consumer(tx, ConsumerId::from_uuid(*id)).await?;
        if current.tenant != plan.tenant
            || current.scope != plan.scope
            || current.registration.group_id != plan.source_group
            || current.cursor.authority_id != plan.authority_id
            || current.cursor.authority_epoch != plan.authority_epoch
            || current.cursor.sequence > plan.boundary
            || current.bootstrap_snapshot.is_some()
            || !matches!(
                current.registration.status,
                ConsumerStatus::Active | ConsumerStatus::Lagging | ConsumerStatus::Paused
            )
        {
            return Err(FeedError::CheckpointConflict);
        }
        if current
            .partition
            .as_ref()
            .is_none_or(|partition| partition.all.len() != members.len())
        {
            return Err(FeedError::InvalidPartitioning);
        }
        sources.push(current);
    }
    let template = &sources[0].registration;
    if plan.members.len() > template.batch.max_concurrency {
        return Err(FeedError::InvalidPartitioning);
    }
    for source in &sources {
        let mut registration = source.registration.clone();
        registration.consumer_id = template.consumer_id;
        registration.status = template.status;
        if registration != *template {
            return Err(FeedError::InvalidPartitioning);
        }
    }
    let routing = sources[0]
        .partition
        .as_ref()
        .ok_or(FeedError::InvalidPartitioning)?
        .all
        .clone();
    sources.sort_unstable_by_key(|source| {
        source
            .partition
            .as_ref()
            .and_then(|member| routing.iter().position(|id| *id == member.partition))
    });
    Ok(sources)
}

async fn handoff_quarantine(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
    sources: &[ConsumerRow],
) -> Result<(), FeedError> {
    let ids = sources
        .iter()
        .map(|source| source.cursor.consumer_id.as_uuid())
        .collect::<Vec<_>>();
    let records: Vec<(Uuid, Uuid, Vec<u8>, bool)> = sqlx::query_as(
        "SELECT consumer_id,event_id,record,repair_operation_id IS NOT NULL FROM aequora_feed_quarantine
         WHERE consumer_id=ANY($1) ORDER BY consumer_id,event_id LIMIT 257",
    )
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    if records.len() > 256 {
        return Err(FeedError::LimitExceeded("partition quarantine handoff"));
    }
    let replacements = plan
        .members
        .iter()
        .map(|member| member.partition_id)
        .collect::<Vec<_>>();
    for (consumer_id, event_id, bytes, repaired) in records {
        let mut record: ConsumerQuarantineRecord =
            postcard::from_bytes(&bytes).map_err(|_| FeedError::CorruptJournalEvent)?;
        record.validate()?;
        if record.consumer_id.as_uuid() != consumer_id || record.event_id.as_uuid() != event_id {
            return Err(FeedError::EventIdentityMismatch);
        }
        if repaired
            || matches!(
                record.state,
                QuarantineState::IgnoredWithAudit | QuarantineState::ResolvedByRebuild
            )
        {
            continue;
        }
        if record.sequence <= plan.boundary {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let source = sources
            .iter()
            .find(|source| source.cursor.consumer_id == record.consumer_id)
            .ok_or(FeedError::InvalidPartitioning)?;
        let event = quarantined_event(tx, source, record.sequence).await?;
        if event.event_id != record.event_id
            || event.payload_digest != record.payload_digest
            || !partitions::selects_entity(
                source.partition.as_ref(),
                &source.registration,
                plan.tenant,
                event.entity,
            )?
        {
            return Err(FeedError::EventIdentityMismatch);
        }
        let partition = partition_for_entity(
            &source.registration,
            plan.tenant,
            event.entity,
            &replacements,
        )?;
        let replacement = plan
            .members
            .iter()
            .find(|member| member.partition_id == partition)
            .ok_or(FeedError::InvalidPartitioning)?;
        record.consumer_id = replacement.consumer_id;
        record.state = QuarantineState::Pending;
        sqlx::query(
            "INSERT INTO aequora_feed_quarantine (consumer_id,event_id,record,source_epoch) VALUES ($1,$2,$3,$4)",
        )
        .bind(record.consumer_id.as_uuid())
        .bind(event_id)
        .bind(encode(&record)?)
        .bind(number(event.authority_epoch.get())?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    }
    Ok(())
}

async fn quarantined_event(
    tx: &mut Transaction<'_, Postgres>,
    source: &ConsumerRow,
    sequence: Sequence,
) -> Result<ChangeFeedEvent, FeedError> {
    let row = sqlx::query(
        "SELECT event.*,ledger.operation_kind FROM aequora_sync_events AS event
         LEFT JOIN aequora_applied_operations AS ledger
           ON ledger.tenant_id=event.tenant_id AND ledger.operation_id=event.operation_id
         WHERE event.tenant_id=$1 AND event.scope_id=$2 AND event.sequence=$3
           AND octet_length(event.payload)<=$4",
    )
    .bind(source.tenant.as_uuid())
    .bind(source.scope.as_uuid())
    .bind(number(sequence.0)?)
    .bind(
        i64::try_from(
            source
                .registration
                .batch
                .max_bytes
                .min(journal::MAX_SCAN_BYTES),
        )
        .map_err(|_| FeedError::ArithmeticOverflow)?,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(FeedError::MissingRecoveryBoundary)?;
    journal::decode_event(&row, source)
}

async fn install_replacement(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
    sources: &[ConsumerRow],
    cursors: &[ConsumerPartitionCursor],
    started: u64,
) -> Result<Option<u64>, FeedError> {
    let template = &sources[0].registration;
    let mut deadline = None;
    if template.retention == ConsumerRetentionPolicy::PinJournal {
        for source in sources {
            let expiry = retention::pin_expiry(tx, source.cursor.consumer_id).await?;
            if expiry <= started {
                return Err(FeedError::PinnedHistoryLost);
            }
            deadline = Some(deadline.map_or(expiry, |previous: u64| previous.min(expiry)));
        }
    }
    let ids = plan
        .members
        .iter()
        .map(|member| member.partition_id.as_uuid())
        .collect::<Vec<_>>();
    let inserted = sqlx::query(
        "INSERT INTO aequora_feed_partition_groups (group_id,partition_ids) VALUES ($1,$2)
         ON CONFLICT DO NOTHING",
    )
    .bind(plan.replacement_group.as_uuid())
    .bind(ids)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    if inserted.rows_affected() != 1 {
        return Err(FeedError::ConsumerIdentityReused);
    }

    for destination in cursors {
        let mut registration = template.clone();
        registration.consumer_id = destination.consumer_id;
        registration.group_id = plan.replacement_group;
        registration.status = ConsumerStatus::Active;
        verify_registration(&registration, plan.tenant, plan.scope)?;
        let cursor = ConsumerCursor {
            consumer_id: destination.consumer_id,
            authority_id: destination.authority_id,
            authority_epoch: destination.authority_epoch,
            sequence: destination.sequence,
        };
        insert_consumer(tx, &registration, plan.tenant, plan.scope, cursor).await?;
        sqlx::query(
            "UPDATE aequora_feed_consumers SET partition_group_id=$2,partition_id=$3
             WHERE consumer_id=$1",
        )
        .bind(destination.consumer_id.as_uuid())
        .bind(plan.replacement_group.as_uuid())
        .bind(destination.partition_id.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if let Some(expiry) = deadline {
            retention::insert_pin_deadline(tx, destination.consumer_id, expiry).await?;
        }
    }
    for source in sources {
        let mut retired = source.registration.clone();
        retired.status = retired
            .status
            .transition(ConsumerStatus::Paused)?
            .transition(ConsumerStatus::Disabled)?;
        sqlx::query(
            "UPDATE aequora_feed_consumers SET registration=$2,worker_id=NULL,expires_ms=NULL
             WHERE consumer_id=$1",
        )
        .bind(retired.consumer_id.as_uuid())
        .bind(encode(&retired)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if deadline.is_some() {
            sqlx::query("DELETE FROM aequora_feed_retention_pins WHERE consumer_id=$1")
                .bind(retired.consumer_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
        }
    }
    Ok(deadline)
}

fn replacement_cursors(plan: &PostgresFeedRepartitionPlan) -> Vec<ConsumerPartitionCursor> {
    plan.members
        .iter()
        .map(|member| ConsumerPartitionCursor {
            consumer_id: member.consumer_id,
            partition_id: member.partition_id,
            authority_id: plan.authority_id,
            authority_epoch: plan.authority_epoch,
            sequence: plan.boundary,
        })
        .collect()
}
