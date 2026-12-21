//! Scope-bound PostgreSQL internal change feeds and atomic projection checkpoints.

#![allow(clippy::missing_errors_doc)]

use aequora_authority::AuthorityCommitContext;
use aequora_protocol::feed::{
    AckRequest, BatchLimits, ChangeFeedSource, ConsumerBootstrapMode, ConsumerCursor,
    ConsumerEpochRecoveryPolicy, ConsumerFencingToken, ConsumerId, ConsumerLease,
    ConsumerQuarantineRecord, ConsumerRegistration, ConsumerRetentionPolicy, ConsumerStatus,
    ConsumerStore, ConsumerWorkerId, DeliveryMode, FeedBatch, FeedError, FeedVisibility,
    QuarantineState, TenantSelector,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use sqlx::{PgPool, Postgres, Row, Transaction, postgres::PgRow};

pub(crate) mod admin_evidence;
mod archive;
mod broker;
mod epoch_mapping;
mod journal;
mod ordered;
mod ordered_broker;
mod partitions;
mod quarantine_recovery;
pub(crate) use quarantine_recovery::{MIGRATION_0040, MIGRATION_0042, MIGRATION_0043};
pub use quarantine_recovery::{PostgresQuarantineRepair, QuarantineDisposition, QuarantineRepair};
mod recovery;
mod repartition;
pub(crate) mod retention;
mod scope_groups;
pub(crate) use archive::{
    ArchiveCompactionProof, MIGRATION_0019, MIGRATION_0020, MIGRATION_0035, MIGRATION_0076,
    archive_compaction_limit,
};
pub use archive::{
    ArchiveSubjectClassifier, ArchiveSubjectCoverage, PreparedFeedArchive, PublishedFeedArchive,
    VerifiedOrderedArchive,
};
pub use broker::{
    BrokerOutboxDisposition, BrokerOutboxRecovery, BrokerRetryReview, BrokerSkipEvidence,
    PendingBrokerPublication,
};
pub(crate) use broker::{MIGRATION_0021, MIGRATION_0022, MIGRATION_0023, MIGRATION_0024};
pub(crate) use epoch_mapping::{MIGRATION_0025, MIGRATION_0026, preserve_compacted_prefix};
pub(crate) use ordered::{MIGRATION_0033, MIGRATION_0034};
pub use ordered::{
    OrderedArchiveLookup, OrderedHistoryBoundary, OrderedScopeEvent, PostgresOrderedScopeProjection,
};
pub(crate) use ordered_broker::{
    MIGRATION_0036, MIGRATION_0037, MIGRATION_0038, MIGRATION_0039, MIGRATION_0041,
};
pub use ordered_broker::{
    OrderedBrokerDisposition, OrderedBrokerMapper, OrderedBrokerReceiptRecovery,
    OrderedBrokerRollover,
};
pub(crate) use partitions::MIGRATION_0027;
pub use partitions::PostgresFeedPartition;
pub use recovery::{
    FeedResetBounds, PostgresFeedReplayProjection, PostgresFeedSnapshotProjection,
    PostgresFeedStagedProjection, StagedRebuildPage, StagedRebuildProgress, replay_reset_target,
    skip_reset_target, snapshot_reset_target,
};
pub(crate) use recovery::{MIGRATION_0011, MIGRATION_0012, MIGRATION_0014, MIGRATION_0016};
pub(crate) use repartition::{MIGRATION_0031, MIGRATION_0032, MIGRATION_0044};
pub use repartition::{
    PartitionCutoverProgress, PostgresFeedPartitionCutover, PostgresFeedRepartitionPlan,
    ScheduledPartitionCutoverPoll,
};
pub use retention::{RetentionPinBoundary, RetentionPinRenewal};
pub(crate) use scope_groups::MIGRATION_0028;
pub use scope_groups::{PostgresFeedScopeCursor, PostgresFeedScopeMember};

pub(crate) const MIGRATION_0010: &str = r"
CREATE TABLE aequora_feed_consumers (
    consumer_id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    scope_id uuid NOT NULL,
    authority_id uuid NOT NULL,
    authority_epoch bigint NOT NULL CHECK (authority_epoch > 0),
    offset_sequence bigint NOT NULL CHECK (offset_sequence >= 0),
    registration bytea NOT NULL CHECK (octet_length(registration) <= 262144),
    fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    worker_id uuid,
    expires_ms bigint,
    CHECK ((worker_id IS NULL) = (expires_ms IS NULL))
);
CREATE TABLE aequora_feed_quarantine (
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    event_id uuid NOT NULL,
    record bytea NOT NULL CHECK (octet_length(record) <= 4096),
    PRIMARY KEY (consumer_id,event_id)
);
";

/// Projection applies only local SQL work through the supplied transaction. Return success
/// after applying or intentionally ignoring every supplied event. External delivery has its
/// own durable receipt and is outside this local projection contract.
#[async_trait]
pub trait PostgresFeedProjection: Send + Sync {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        batch: &FeedBatch,
    ) -> Result<(), FeedError>;
}

/// One cursor per consumer and per explicitly authorized PostgreSQL scope.
pub struct PostgresFeedStore {
    pool: PgPool,
    authority: AuthorityCommitContext,
}

struct ConsumerRow {
    tenant: TenantId,
    scope: SyncScopeId,
    registration: ConsumerRegistration,
    cursor: ConsumerCursor,
    lease: Option<ConsumerLease>,
    token: u64,
    bootstrap_snapshot: Option<aequora_types::SnapshotId>,
    partition: Option<partitions::PartitionMembership>,
    partition_drain: Option<repartition::PartitionDrain>,
}

impl PostgresFeedStore {
    #[must_use]
    pub const fn new(pool: PgPool, authority: AuthorityCommitContext) -> Self {
        Self { pool, authority }
    }

    async fn transaction(&self) -> Result<Transaction<'_, Postgres>, FeedError> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        crate::lock_authority_for_write(&mut tx, self.authority)
            .await
            .map_err(|error| store_error(&error))?;
        Ok(tx)
    }

    /// Registers a trusted, active internal consumer and binds its initial cursor to the scope.
    /// Beginning requires a retained full prefix. Starting at the head requires skip permission.
    pub async fn register(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<ConsumerCursor, FeedError> {
        verify_registration(registration, tenant, scope)?;
        require_active(registration.status)?;
        let mut tx = self.transaction().await?;
        let cursor = self
            .register_in_transaction(&mut tx, registration, tenant, scope)
            .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    async fn register_in_transaction(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<ConsumerCursor, FeedError> {
        let id = registration.consumer_id;
        let pinning = registration.retention == ConsumerRetentionPolicy::PinJournal;
        if pinning {
            retention::lock_scope_floor(tx, tenant, scope)
                .await
                .map_err(|error| store_error(&error))?;
        }
        let (floor, head) = journal::bounds(tx, tenant, scope).await?;
        let sequence = match registration.bootstrap {
            ConsumerBootstrapMode::FromBeginning
                if floor == Sequence(0) && registration.authorization.can_historical_replay =>
            {
                Sequence(0)
            }
            ConsumerBootstrapMode::CurrentOnly if registration.authorization.can_skip_history => {
                head
            }
            ConsumerBootstrapMode::FromBeginning if floor != Sequence(0) => {
                return Err(FeedError::MissingRecoveryBoundary);
            }
            _ => return Err(FeedError::ReplayDenied),
        };
        let cursor = ConsumerCursor {
            consumer_id: id,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            sequence,
        };
        insert_consumer(tx, registration, tenant, scope, cursor).await?;
        if pinning {
            retention::insert_pin(tx, registration).await?;
        }
        Ok(cursor)
    }

    /// Applies one canonical journal prefix and advances the independent consumer offset
    /// in the same transaction, with a database-time lease check after projection completes.
    pub async fn checkpoint_with(
        &self,
        request: AckRequest,
        batch: &FeedBatch,
        lease: &ConsumerLease,
        projection: &dyn PostgresFeedProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        self.commit_checkpoint(request, batch, lease, Some(projection))
            .await
    }

    /// Releases the exact current lease without changing the cursor.
    pub async fn release(&self, lease: &ConsumerLease) -> Result<(), FeedError> {
        let mut tx = self.transaction().await?;
        let state = lock_consumer(&mut tx, lease.consumer_id).await?;
        self.verify_timeline(&state.cursor)?;
        if state.lease.as_ref() != Some(lease) {
            return Err(FeedError::StaleWorker);
        }
        sqlx::query(
            "UPDATE aequora_feed_consumers SET worker_id=NULL,expires_ms=NULL WHERE consumer_id=$1",
        )
        .bind(lease.consumer_id.as_uuid())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    /// Applies a reviewed status change and revokes the lease without moving the cursor.
    /// The host authorizes administrative changes before calling this method.
    pub async fn transition_status(
        &self,
        consumer: ConsumerId,
        expected: ConsumerStatus,
        next: ConsumerStatus,
    ) -> Result<(), FeedError> {
        let mut tx = self.transaction().await?;
        let mut current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        apply_consumer_status(&mut tx, &mut current, expected, next).await?;
        tx.commit().await.map_err(db_error)
    }

    async fn commit_checkpoint(
        &self,
        request: AckRequest,
        batch: &FeedBatch,
        lease: &ConsumerLease,
        projection: Option<&dyn PostgresFeedProjection>,
    ) -> Result<ConsumerCursor, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, request.expected.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        if current.cursor != request.expected || batch.through() < current.cursor.sequence {
            return Err(FeedError::CheckpointConflict);
        }
        let saved = current
            .lease
            .filter(|saved| saved == lease)
            .ok_or(FeedError::StaleWorker)?;
        let now = database_now(&mut tx).await?;
        request.validate(batch, &saved, now)?;
        let canonical = journal::read(
            &mut tx,
            &current,
            current.registration.batch,
            Some(batch.through()),
        )
        .await?;
        if canonical != *batch {
            return Err(FeedError::CheckpointConflict);
        }
        let target =
            apply_projection_checkpoint(&mut tx, &current, saved, now, &canonical, projection)
                .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(target)
    }

    fn verify_timeline(&self, cursor: &ConsumerCursor) -> Result<(), FeedError> {
        if cursor.authority_id != self.authority.authority_id
            || cursor.authority_epoch > self.authority.epoch
        {
            return Err(FeedError::AuthorityRollback);
        }
        if cursor.authority_epoch != self.authority.epoch {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        Ok(())
    }

    async fn load_consumer(&self, consumer: ConsumerId) -> Result<Option<ConsumerRow>, FeedError> {
        sqlx::query("SELECT member.*,groups.partition_ids,
                    drain.boundary AS drain_boundary,drain.expires_ms AS drain_expires_ms,
                    drain.authority_epoch AS drain_epoch
            FROM aequora_feed_consumers AS member
            LEFT JOIN aequora_feed_partition_groups AS groups ON groups.group_id=member.partition_group_id
            LEFT JOIN aequora_feed_partition_drains AS drain ON drain.admin_operation_id=member.partition_drain_id
            WHERE member.consumer_id=$1")
            .bind(consumer.as_uuid())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?
            .as_ref()
            .map(decode_consumer)
            .transpose()
    }
}

async fn apply_projection_checkpoint(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    lease: ConsumerLease,
    started: u64,
    batch: &FeedBatch,
    projection: Option<&dyn PostgresFeedProjection>,
) -> Result<ConsumerCursor, FeedError> {
    if current
        .active_drain(started)
        .is_some_and(|drain| batch.through() > drain.boundary)
    {
        return Err(FeedError::CheckpointConflict);
    }
    let target = ConsumerCursor {
        sequence: batch.through(),
        ..current.cursor
    };
    if !batch.events.is_empty() {
        projection
            .ok_or(FeedError::EffectNotDurable)?
            .apply(tx, batch)
            .await?;
        broker::verify_checkpoint_handoff(tx, target, batch).await?;
    }
    epoch_mapping::attest_checkpoint(tx, current, target).await?;
    let finished = database_now(tx).await?;
    if !lease.is_active(finished) {
        return Err(FeedError::StaleWorker);
    }
    if finished.saturating_sub(started) > current.registration.batch.max_processing_ms {
        return Err(FeedError::LimitExceeded("checkpoint processing time"));
    }
    sqlx::query("UPDATE aequora_feed_consumers SET offset_sequence=$2 WHERE consumer_id=$1")
        .bind(current.cursor.consumer_id.as_uuid())
        .bind(number(target.sequence.0)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(target)
}

#[async_trait]
impl ChangeFeedSource for PostgresFeedStore {
    async fn scan(
        &self,
        registration: &ConsumerRegistration,
        cursor: ConsumerCursor,
        limits: BatchLimits,
    ) -> Result<FeedBatch, FeedError> {
        self.scan_to(registration, cursor, limits, None).await
    }
}

impl PostgresFeedStore {
    /// Scans a canonical prefix without crossing an operator-selected journal boundary.
    /// The ordinary checkpoint path validates and commits the returned batch.
    pub async fn scan_through(
        &self,
        registration: &ConsumerRegistration,
        cursor: ConsumerCursor,
        limits: BatchLimits,
        through: Sequence,
    ) -> Result<FeedBatch, FeedError> {
        if through < cursor.sequence {
            return Err(FeedError::CheckpointConflict);
        }
        self.scan_to(registration, cursor, limits, Some(through))
            .await
    }

    async fn scan_to(
        &self,
        registration: &ConsumerRegistration,
        cursor: ConsumerCursor,
        limits: BatchLimits,
        through: Option<Sequence>,
    ) -> Result<FeedBatch, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, cursor.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        if current.registration != *registration || current.cursor != cursor {
            return Err(FeedError::CheckpointConflict);
        }
        let batch = journal::read(&mut tx, &current, limits, through).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(batch)
    }
}

#[async_trait]
impl ConsumerStore for PostgresFeedStore {
    async fn registration(
        &self,
        consumer: ConsumerId,
    ) -> Result<Option<ConsumerRegistration>, FeedError> {
        Ok(self
            .load_consumer(consumer)
            .await?
            .map(|row| row.registration))
    }

    async fn cursor(&self, consumer: ConsumerId) -> Result<Option<ConsumerCursor>, FeedError> {
        Ok(self
            .load_consumer(consumer)
            .await?
            .filter(|row| row.bootstrap_snapshot.is_none())
            .map(|row| row.cursor))
    }

    async fn claim(
        &self,
        consumer: ConsumerId,
        worker: ConsumerWorkerId,
        _now_unix_ms: u64,
        lease_ms: u64,
    ) -> Result<ConsumerLease, FeedError> {
        if worker.as_uuid().is_nil() || !(1..=900_000).contains(&lease_ms) {
            return Err(FeedError::StaleWorker);
        }
        let mut tx = self.transaction().await?;
        let mut current = lock_consumer(&mut tx, consumer).await?;
        if current.cursor.authority_epoch < self.authority.epoch
            && current.registration.epoch_recovery == ConsumerEpochRecoveryPolicy::ContinueIfMapped
        {
            current.cursor = self
                .map_feed_epoch(&mut tx, &current, current.cursor)
                .await?;
            current.lease = None;
        }
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        let now = database_now(&mut tx).await?;
        if current.lease.is_some_and(|lease| lease.is_active(now)) {
            return Err(FeedError::StaleWorker);
        }
        let token = current
            .token
            .checked_add(1)
            .ok_or(FeedError::ArithmeticOverflow)?;
        let expires = now
            .checked_add(lease_ms)
            .ok_or(FeedError::ArithmeticOverflow)?;
        sqlx::query("UPDATE aequora_feed_consumers SET fencing_token=$2,worker_id=$3,expires_ms=$4 WHERE consumer_id=$1")
            .bind(consumer.as_uuid()).bind(number(token)?).bind(worker.as_uuid()).bind(number(expires)?)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(ConsumerLease {
            consumer_id: consumer,
            worker_id: worker,
            fencing_token: ConsumerFencingToken::new(token)?,
            expires_at_unix_ms: expires,
        })
    }

    async fn checkpoint(
        &self,
        request: AckRequest,
        batch: &FeedBatch,
        lease: &ConsumerLease,
        _now_unix_ms: u64,
    ) -> Result<ConsumerCursor, FeedError> {
        self.commit_checkpoint(request, batch, lease, None).await
    }

    async fn quarantine(
        &self,
        record: ConsumerQuarantineRecord,
        fencing_token: ConsumerFencingToken,
    ) -> Result<(), FeedError> {
        record.validate()?;
        if record.state != QuarantineState::Pending {
            return Err(FeedError::UnsafeSkip);
        }
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, record.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        let lease = current
            .lease
            .filter(|lease| lease.fencing_token == fencing_token)
            .ok_or(FeedError::StaleWorker)?;
        let batch = journal::read(
            &mut tx,
            &current,
            current.registration.batch,
            Some(record.sequence),
        )
        .await?;
        let source = batch
            .events
            .iter()
            .find(|event| {
                event.sequence == record.sequence
                    && event.event_id == record.event_id
                    && event.payload_digest == record.payload_digest
            })
            .ok_or(FeedError::EventIdentityMismatch)?;
        if !lease.is_active(database_now(&mut tx).await?) {
            return Err(FeedError::StaleWorker);
        }
        let changed = sqlx::query(
            "INSERT INTO aequora_feed_quarantine (consumer_id,event_id,record,source_epoch) VALUES ($1,$2,$3,$4)
             ON CONFLICT(consumer_id,event_id) DO UPDATE SET source_epoch=EXCLUDED.source_epoch
             WHERE aequora_feed_quarantine.record=EXCLUDED.record
               AND (aequora_feed_quarantine.source_epoch IS NULL
                    OR aequora_feed_quarantine.source_epoch=EXCLUDED.source_epoch)",
        )
        .bind(record.consumer_id.as_uuid())
        .bind(record.event_id.as_uuid())
        .bind(encode(&record)?)
        .bind(number(source.authority_epoch.get())?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if changed.rows_affected() != 1 {
            return Err(FeedError::EventIdentityMismatch);
        }
        tx.commit().await.map_err(db_error)
    }
}

async fn apply_consumer_status(
    tx: &mut Transaction<'_, Postgres>,
    current: &mut ConsumerRow,
    expected: ConsumerStatus,
    next: ConsumerStatus,
) -> Result<(), FeedError> {
    if current.registration.status == ConsumerStatus::Rebuilding {
        return Err(FeedError::InvalidStatusTransition);
    }
    if current.bootstrap_snapshot.is_some() && next != ConsumerStatus::Disabled {
        return Err(FeedError::InvalidStatusTransition);
    }
    if current.registration.status != expected {
        return Err(FeedError::CheckpointConflict);
    }
    if !matches!(
        next,
        ConsumerStatus::Active
            | ConsumerStatus::Lagging
            | ConsumerStatus::Paused
            | ConsumerStatus::Failed
            | ConsumerStatus::Disabled
    ) {
        return Err(FeedError::InvalidStatusTransition);
    }
    current.registration.status = expected.transition(next)?;
    if expected != next {
        sqlx::query(
            "UPDATE aequora_feed_consumers SET registration=$2,worker_id=NULL,expires_ms=NULL
                 WHERE consumer_id=$1",
        )
        .bind(current.cursor.consumer_id.as_uuid())
        .bind(encode(&current.registration)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if next == ConsumerStatus::Disabled {
            sqlx::query("DELETE FROM aequora_feed_retention_pins WHERE consumer_id=$1")
                .bind(current.cursor.consumer_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
        }
    }
    Ok(())
}

pub(crate) async fn apply_admin_pause_or_resume(
    tx: &mut Transaction<'_, Postgres>,
    consumer: ConsumerId,
    pause: bool,
) -> Result<(), FeedError> {
    let mut current = lock_consumer(tx, consumer).await?;
    let status = current.registration.status;
    let next = match (pause, status) {
        (true, ConsumerStatus::Active | ConsumerStatus::Lagging) => ConsumerStatus::Paused,
        (false, ConsumerStatus::Paused) => ConsumerStatus::Active,
        _ => return Err(FeedError::InvalidStatusTransition),
    };
    apply_consumer_status(tx, &mut current, status, next).await
}

async fn insert_consumer(
    tx: &mut Transaction<'_, Postgres>,
    registration: &ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
    cursor: ConsumerCursor,
) -> Result<(), FeedError> {
    let id = registration.consumer_id;
    let bytes = encode(registration)?;
    let changed = sqlx::query(
            "INSERT INTO aequora_feed_consumers
             (consumer_id,tenant_id,scope_id,authority_id,authority_epoch,offset_sequence,registration)
             VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",
        )
        .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(scope.as_uuid())
        .bind(cursor.authority_id.as_uuid()).bind(number(cursor.authority_epoch.get())?)
        .bind(number(cursor.sequence.0)?).bind(bytes)
        .execute(&mut **tx).await.map_err(db_error)?;
    if changed.rows_affected() != 1 {
        return Err(FeedError::ConsumerIdentityReused);
    }
    Ok(())
}

fn verify_registration(
    registration: &ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<(), FeedError> {
    registration.validate()?;
    if registration.visibility != FeedVisibility::InternalOnly {
        return Err(FeedError::VisibilityDenied);
    }
    if registration.delivery_mode == DeliveryMode::BrokerPublication {
        return Err(FeedError::InvalidRegistration(
            "PostgreSQL internal scope feed",
        ));
    }
    verify_scope_access(registration, tenant, scope)
}

fn verify_scope_access(
    registration: &ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<(), FeedError> {
    let authorized = registration.authorization.tenants.contains(&tenant)
        && match &registration.filter.tenants {
            TenantSelector::AllAuthorized => true,
            TenantSelector::Explicit(tenants) => tenants.contains(&tenant),
        };
    if !authorized {
        return Err(FeedError::TenantDenied);
    }
    if registration.consumer_id.as_uuid().is_nil()
        || tenant.as_uuid().is_nil()
        || scope.as_uuid().is_nil()
    {
        return Err(FeedError::InvalidRegistration(
            "PostgreSQL internal scope feed",
        ));
    }
    Ok(())
}

fn require_active(status: ConsumerStatus) -> Result<(), FeedError> {
    if matches!(status, ConsumerStatus::Active | ConsumerStatus::Lagging) {
        Ok(())
    } else {
        Err(FeedError::InvalidStatusTransition)
    }
}

async fn lock_consumer(
    tx: &mut Transaction<'_, Postgres>,
    id: ConsumerId,
) -> Result<ConsumerRow, FeedError> {
    let row = sqlx::query("SELECT member.*,groups.partition_ids,
                    drain.boundary AS drain_boundary,drain.expires_ms AS drain_expires_ms,
                    drain.authority_epoch AS drain_epoch
            FROM aequora_feed_consumers AS member
            LEFT JOIN aequora_feed_partition_groups AS groups ON groups.group_id=member.partition_group_id
            LEFT JOIN aequora_feed_partition_drains AS drain ON drain.admin_operation_id=member.partition_drain_id
            WHERE member.consumer_id=$1 FOR UPDATE OF member")
        .bind(id.as_uuid())
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::UnknownConsumer)?;
    decode_consumer(&row)
}

fn decode_consumer(row: &PgRow) -> Result<ConsumerRow, FeedError> {
    let id = ConsumerId::from_uuid(row.try_get("consumer_id").map_err(db_error)?);
    let registration: ConsumerRegistration =
        postcard::from_bytes(row.try_get("registration").map_err(db_error)?)
            .map_err(|_| FeedError::CorruptJournalEvent)?;
    let tenant = TenantId::from_uuid(row.try_get("tenant_id").map_err(db_error)?);
    let scope = SyncScopeId::from_uuid(row.try_get("scope_id").map_err(db_error)?);
    verify_registration(&registration, tenant, scope)?;
    let partition = partitions::decode_membership(row, &registration)?;
    if registration.consumer_id != id {
        return Err(FeedError::CursorConsumerMismatch);
    }
    let cursor = ConsumerCursor {
        consumer_id: id,
        authority_id: AuthorityId::from_uuid(row.try_get("authority_id").map_err(db_error)?),
        authority_epoch: AuthorityEpoch::new(unsigned(
            row.try_get("authority_epoch").map_err(db_error)?,
        )?)
        .map_err(|_| FeedError::WrongEpochOrOrder)?,
        sequence: Sequence(unsigned(row.try_get("offset_sequence").map_err(db_error)?)?),
    };
    let token = unsigned(row.try_get("fencing_token").map_err(db_error)?)?;
    let worker: Option<uuid::Uuid> = row.try_get("worker_id").map_err(db_error)?;
    let expires: Option<i64> = row.try_get("expires_ms").map_err(db_error)?;
    let lease = match (worker, expires) {
        (Some(worker), Some(expires)) => Some(ConsumerLease {
            consumer_id: id,
            worker_id: ConsumerWorkerId::from_uuid(worker),
            fencing_token: ConsumerFencingToken::new(token)?,
            expires_at_unix_ms: unsigned(expires)?,
        }),
        (None, None) => None,
        _ => return Err(FeedError::StaleWorker),
    };
    Ok(ConsumerRow {
        tenant,
        scope,
        registration,
        cursor,
        lease,
        token,
        partition,
        partition_drain: repartition::decode_drain(row)?,
        bootstrap_snapshot: row
            .try_get::<Option<uuid::Uuid>, _>("bootstrap_snapshot_id")
            .map_err(db_error)?
            .map(aequora_types::SnapshotId::from_uuid),
    })
}

fn encode(value: &impl serde::Serialize) -> Result<Vec<u8>, FeedError> {
    let bytes = postcard::to_allocvec(value).map_err(|_| FeedError::CorruptJournalEvent)?;
    if bytes.len() > 262_144 {
        return Err(FeedError::LimitExceeded("storage record"));
    }
    Ok(bytes)
}

fn number(value: u64) -> Result<i64, FeedError> {
    i64::try_from(value).map_err(|_| FeedError::ArithmeticOverflow)
}

fn unsigned(value: i64) -> Result<u64, FeedError> {
    u64::try_from(value).map_err(|_| FeedError::ArithmeticOverflow)
}

async fn database_now(tx: &mut Transaction<'_, Postgres>) -> Result<u64, FeedError> {
    crate::job_store::database_now(tx)
        .await
        .map_err(|_| FeedError::StoreUnavailable)
}

fn db_error(error: sqlx::Error) -> FeedError {
    store_error(&crate::postgres_error(error))
}

fn store_error(error: &aequora_store::StoreError) -> FeedError {
    use aequora_store::StoreErrorReason;
    match error.reason {
        StoreErrorReason::LeadershipLost => FeedError::StaleWorker,
        StoreErrorReason::SerializationFailure | StoreErrorReason::Deadlock => {
            FeedError::CheckpointConflict
        }
        StoreErrorReason::Unspecified => FeedError::StoreUnavailable,
    }
}
