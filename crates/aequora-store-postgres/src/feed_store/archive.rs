//! Governed, scope-bound internal feed archives.

use aequora_adapter_sdk::object::ObjectStore;
use aequora_authority::{AuthorityCommitContext, governance::DataSubjectRef};
use aequora_protocol::feed::{
    AckRequest, BatchLimits, ChangeFeedEvent, ConsumerCursor, ConsumerId, ConsumerLease,
    ConsumerResult, ConsumerStorageSurface, DurableEventReceipt, FeedArchiveSegment,
    FeedArchiveSegmentId, FeedBatch, FeedError,
};
use aequora_store::StoreError;
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};

use super::{
    OrderedScopeEvent, PostgresFeedProjection, PostgresFeedStore, apply_projection_checkpoint,
    database_now, db_error, encode, journal, lock_consumer, number, require_active,
};

pub(crate) const MIGRATION_0019: &str = r"
CREATE TABLE aequora_feed_archive_receipts (
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    authority_epoch bigint NOT NULL CHECK (authority_epoch > 0),
    through_sequence bigint NOT NULL CHECK (through_sequence > 0),
    receipt bytea NOT NULL CHECK (octet_length(receipt) <= 512),
    PRIMARY KEY (consumer_id, authority_epoch, through_sequence)
);
";

pub(crate) const MIGRATION_0020: &str = r"
CREATE TABLE aequora_feed_archive_requirements (
    tenant_id uuid NOT NULL,
    scope_id uuid NOT NULL,
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    residency_digest bytea NOT NULL CHECK (octet_length(residency_digest)=32),
    PRIMARY KEY (tenant_id, scope_id)
);
";

pub(crate) const MIGRATION_0035: &str = r"
ALTER TABLE aequora_feed_archive_receipts ADD COLUMN feed_positions bigint[]
    CHECK (cardinality(feed_positions) BETWEEN 1 AND 512);
";

pub(crate) const MIGRATION_0076: &str = r"
CREATE TABLE aequora_archive_subject_coverage (
    consumer_id uuid NOT NULL,
    authority_epoch bigint NOT NULL,
    through_sequence bigint NOT NULL,
    tenant_id uuid NOT NULL,
    scope_id uuid NOT NULL,
    archive_receipt bytea NOT NULL CHECK(octet_length(archive_receipt)<=512),
    subjects bytea[] NOT NULL CHECK(cardinality(subjects)<=4096 AND array_position(subjects,NULL) IS NULL),
    subjects_digest bytea NOT NULL CHECK(octet_length(subjects_digest)=32),
    PRIMARY KEY(consumer_id,authority_epoch,through_sequence),
    FOREIGN KEY(consumer_id,authority_epoch,through_sequence) REFERENCES aequora_feed_archive_receipts
);
";

/// Application-owned classifier. Each successful answer covers all subject references
/// in every verified event of the segment, including payload and metadata.
pub trait ArchiveSubjectClassifier: Send + Sync {
    fn classify(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        events: &[ChangeFeedEvent],
    ) -> Result<Vec<DataSubjectRef>, FeedError>;
}

/// Immutable verified coverage of one exact archived prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveSubjectCoverage {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub archive_end: ConsumerCursor,
    pub archive_digest: [u8; 32],
    pub subjects: Vec<DataSubjectRef>,
}

// The journal scan is capped at 8 MiB of payload. Leave room for metadata in the object.
const MAX_ARCHIVE_BYTES: usize = 9 * 1024 * 1024;
const ARCHIVE_VERSION: u8 = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Boundary {
    tenant: TenantId,
    scope: SyncScopeId,
    consumer: ConsumerId,
    authority: AuthorityId,
    epoch: AuthorityEpoch,
    after: Sequence,
    through: Sequence,
    residency_digest: [u8; 32],
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ArchiveReceipt {
    boundary: Boundary,
    bytes: u64,
    digest: [u8; 32],
    event_root: [u8; 32],
}

pub(super) struct ArchivedQuarantineEvent {
    receipt: ArchiveReceipt,
    pub(super) event: ChangeFeedEvent,
}

impl ArchivedQuarantineEvent {
    pub(super) async fn confirm_receipt(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), FeedError> {
        let boundary = self.receipt.boundary;
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_feed_archive_receipts
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3 AND receipt=$4)",
        )
        .bind(boundary.consumer.as_uuid())
        .bind(number(boundary.epoch.get())?)
        .bind(number(boundary.through.0)?)
        .bind(encode(&self.receipt)?)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if !found {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        Ok(())
    }
}

/// A verified, bounded archive fragment tied to its committed receipt.
pub struct VerifiedOrderedArchive {
    receipt: ArchiveReceipt,
    pub(super) events: Vec<OrderedScopeEvent>,
}

impl VerifiedOrderedArchive {
    pub(super) fn covers(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        cursor: ConsumerCursor,
        offset: Sequence,
    ) -> bool {
        let boundary = self.receipt.boundary;
        boundary.tenant == tenant
            && boundary.scope == scope
            && boundary.authority == cursor.authority_id
            && boundary.epoch == cursor.authority_epoch
            && boundary.after <= offset
            && offset < boundary.through
    }

    pub(super) async fn confirm_receipt(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<(), FeedError> {
        let boundary = self.receipt.boundary;
        let positions = self
            .events
            .iter()
            .map(|event| number(event.position.0))
            .collect::<Result<Vec<_>, _>>()?;
        let found: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM aequora_feed_archive_receipts
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3
               AND receipt=$4 AND feed_positions=$5)",
        )
        .bind(boundary.consumer.as_uuid())
        .bind(number(boundary.epoch.get())?)
        .bind(number(boundary.through.0)?)
        .bind(encode(&self.receipt)?)
        .bind(positions)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if !found {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        Ok(())
    }
}

pub(crate) struct ArchiveCompactionProof {
    authority: AuthorityCommitContext,
    receipt: ArchiveReceipt,
}

impl ArchiveCompactionProof {
    pub(crate) const fn authority(&self) -> AuthorityCommitContext {
        self.authority
    }
}

/// Checks archive policy under the floor lock before the ordinary retention limits are applied.
pub(crate) async fn archive_compaction_limit(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    requested: i64,
    proof: Option<&ArchiveCompactionProof>,
) -> Result<Option<i64>, StoreError> {
    let policy: Option<(uuid::Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT consumer_id,residency_digest FROM aequora_feed_archive_requirements
         WHERE tenant_id=$1 AND scope_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    let Some((consumer, residency)) = policy else {
        if proof.is_some() {
            return Err(StoreError::permanent(
                "scope has no archive compaction policy",
            ));
        }
        return Ok(Some(requested));
    };
    let Some(proof) = proof else { return Ok(None) };
    let receipt = &proof.receipt;
    let boundary = receipt.boundary;
    if boundary.tenant != tenant
        || boundary.scope != scope
        || boundary.consumer.as_uuid() != consumer
        || boundary.residency_digest != residency.as_slice()
        || boundary.authority != proof.authority.authority_id
        || boundary.epoch != proof.authority.epoch
    {
        return Err(StoreError::permanent(
            "archive receipt does not match scope policy",
        ));
    }
    let through = crate::to_i64(boundary.through.0, "archive receipt boundary")?;
    let saved: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT receipt FROM aequora_feed_archive_receipts
         WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
    )
    .bind(consumer)
    .bind(crate::to_i64(
        boundary.epoch.get(),
        "archive receipt epoch",
    )?)
    .bind(through)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    let encoded = encode(receipt).map_err(|error| StoreError::permanent(error.to_string()))?;
    if saved.as_deref() != Some(encoded.as_slice()) {
        return Err(StoreError::permanent(
            "archive receipt changed before compaction",
        ));
    }
    let floor: i64 = sqlx::query_scalar(
        "SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    if through <= floor || requested <= floor {
        return Ok(None);
    }
    if crate::to_i64(boundary.after.0, "archive receipt start")? > floor {
        return Err(StoreError::permanent(
            "archive receipt leaves a gap above the journal floor",
        ));
    }
    Ok(Some(requested.min(through)))
}

impl ArchiveReceipt {
    fn key(&self) -> String {
        let boundary = self.boundary;
        format!(
            "feed-archive/v1/{}/{}/{}/{}/{}",
            boundary.authority.as_uuid(),
            boundary.epoch.get(),
            boundary.tenant.as_uuid(),
            boundary.scope.as_uuid(),
            hex::encode(self.digest),
        )
    }

    async fn read_verified(
        &self,
        objects: &dyn ObjectStore,
    ) -> Result<Vec<ChangeFeedEvent>, FeedError> {
        let length =
            usize::try_from(self.bytes).map_err(|_| FeedError::ArchiveVerificationFailed)?;
        if !(1..=MAX_ARCHIVE_BYTES).contains(&length) {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let key = self.key();
        let info = objects
            .head(&key)
            .await
            .map_err(|_| FeedError::StoreUnavailable)?;
        if info.is_none_or(|info| info.bytes != self.bytes || info.digest != self.digest) {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let bytes = objects
            .get_range(&key, 0, length)
            .await
            .map_err(|_| FeedError::StoreUnavailable)?;
        if bytes.len() != length || *blake3::hash(&bytes).as_bytes() != self.digest {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let ((version, boundary, events), remaining): ((u8, Boundary, Vec<ChangeFeedEvent>), _) =
            postcard::take_from_bytes(&bytes).map_err(|_| FeedError::ArchiveVerificationFailed)?;
        if version != ARCHIVE_VERSION
            || boundary != self.boundary
            || !remaining.is_empty()
            || events
                .iter()
                .any(|event| event.tenant_id != boundary.tenant)
        {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        self.segment()?.verify(&events)?;
        Ok(events)
    }

    fn segment(&self) -> Result<FeedArchiveSegment, FeedError> {
        let boundary = self.boundary;
        let mut identity = [0; 16];
        identity.copy_from_slice(&self.digest[..16]);
        Ok(FeedArchiveSegment {
            segment_id: FeedArchiveSegmentId::from_uuid(uuid::Uuid::from_bytes(identity)),
            authority_id: boundary.authority,
            authority_epoch: boundary.epoch,
            start_sequence: Sequence(
                boundary
                    .after
                    .0
                    .checked_add(1)
                    .ok_or(FeedError::ArithmeticOverflow)?,
            ),
            end_sequence: boundary.through,
            object_ref: self.key(),
            root_digest: self.event_root,
            complete: true,
            manifest_durable: true,
        })
    }
}

/// A bounded canonical archive prefix from a governed internal consumer.
pub struct PreparedFeedArchive {
    batch: FeedBatch,
    receipt: ArchiveReceipt,
    bytes: Vec<u8>,
}

impl PreparedFeedArchive {
    #[must_use]
    pub const fn batch(&self) -> &FeedBatch {
        &self.batch
    }

    /// Publishes and reads back an immutable object before issuing a checkpoint proof.
    /// The object key is stable across retries, including retries after an ambiguous write.
    pub async fn publish(
        &self,
        objects: &dyn ObjectStore,
    ) -> Result<PublishedFeedArchive, FeedError> {
        let published = objects
            .put_immutable(&self.receipt.key(), &self.bytes, self.receipt.digest)
            .await;
        match self.receipt.read_verified(objects).await {
            Ok(_) => {}
            Err(_) if published.is_err() => return Err(FeedError::StoreUnavailable),
            Err(error) => return Err(error),
        }
        Ok(PublishedFeedArchive(self.receipt.clone()))
    }
}

/// Proof that the bounded archive object was published and verified.
pub struct PublishedFeedArchive(ArchiveReceipt);

#[async_trait]
impl PostgresFeedProjection for PublishedFeedArchive {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        batch: &FeedBatch,
    ) -> Result<(), FeedError> {
        let receipt = &self.0;
        let boundary = receipt.boundary;
        if boundary.consumer != batch.consumer_id
            || boundary.authority != batch.authority_id
            || boundary.epoch != batch.authority_epoch
            || boundary.after != batch.after
            || boundary.through != batch.through()
            || *blake3::hash(&archive_bytes(boundary, &batch.events)?).as_bytes() != receipt.digest
        {
            return Err(FeedError::CheckpointConflict);
        }
        let positions: Vec<i64> = sqlx::query_scalar(
            "SELECT feed_order FROM aequora_sync_events
             WHERE tenant_id=$1 AND scope_id=$2 AND authority_id=$3 AND authority_epoch=$4
               AND sequence>$5 AND sequence<=$6 AND feed_order IS NOT NULL ORDER BY sequence",
        )
        .bind(boundary.tenant.as_uuid())
        .bind(boundary.scope.as_uuid())
        .bind(boundary.authority.as_uuid())
        .bind(number(boundary.epoch.get())?)
        .bind(number(boundary.after.0)?)
        .bind(number(boundary.through.0)?)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_error)?;
        let ordered =
            (!positions.is_empty() && positions.len() == batch.events.len()).then_some(positions);
        sqlx::query(
            "INSERT INTO aequora_feed_archive_receipts
               (consumer_id,authority_epoch,through_sequence,receipt,feed_positions)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(boundary.consumer.as_uuid())
        .bind(number(boundary.epoch.get())?)
        .bind(number(boundary.through.0)?)
        .bind(encode(receipt)?)
        .bind(ordered)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        Ok(())
    }
}

impl PostgresFeedStore {
    /// Discovers and applies one eligible archive prefix. Returns `None` when the
    /// worker has reached the hot journal. A missing receipt below the floor is a gap.
    pub async fn replay_next_archived_prefix(
        &self,
        source: ConsumerId,
        expected: ConsumerCursor,
        lease: &ConsumerLease,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
        projection: &dyn PostgresFeedProjection,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let source_after = ConsumerCursor {
            consumer_id: source,
            ..expected
        };
        let _ = verify_surface(surface, source)?;
        self.verify_timeline(&expected)?;
        let archive = self.archive_reader(source_after).await?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, expected.consumer_id).await?;
        if current.cursor != expected {
            return Err(FeedError::CheckpointConflict);
        }
        require_active(current.registration.status)?;
        if current.tenant != archive.tenant
            || current.scope != archive.scope
            || !current.registration.authorization.can_historical_replay
        {
            return Err(FeedError::ReplayDenied);
        }
        if current.lease.as_ref() != Some(lease) || !lease.is_active(database_now(&mut tx).await?) {
            return Err(FeedError::StaleWorker);
        }
        let (floor, _) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        tx.commit().await.map_err(db_error)?;
        if expected.sequence >= floor {
            return Ok(None);
        }
        let end = self
            .next_archive_end(source_after)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        self.replay_archived_prefix(end, expected, lease, surface, objects, projection)
            .await
            .map(Some)
    }

    /// Applies one bounded archived batch to a lagging consumer in the same scope and epoch.
    /// Only the archived prefix at or below the hot journal floor is eligible. The caller can
    /// resume from the returned cursor or continue with the normal hot journal scan at the floor.
    /// The object is read outside the transaction. The projection and offset commit together.
    pub async fn replay_archived_prefix(
        &self,
        source_end: ConsumerCursor,
        expected: ConsumerCursor,
        lease: &ConsumerLease,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
        projection: &dyn PostgresFeedProjection,
    ) -> Result<ConsumerCursor, FeedError> {
        self.verify_timeline(&source_end)?;
        self.verify_timeline(&expected)?;
        let receipt = self.archive_receipt(source_end, surface).await?;
        let events = receipt.read_verified(objects).await?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, expected.consumer_id).await?;
        if current.cursor != expected {
            return Err(FeedError::CheckpointConflict);
        }
        require_active(current.registration.status)?;
        let boundary = receipt.boundary;
        if current.tenant != boundary.tenant
            || current.scope != boundary.scope
            || !current.registration.authorization.can_historical_replay
        {
            return Err(FeedError::ReplayDenied);
        }
        if expected.sequence < boundary.after || expected.sequence >= boundary.through {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let receipt_present: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM aequora_feed_archive_receipts
                WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3 AND receipt=$4
             )",
        )
        .bind(source_end.consumer_id.as_uuid())
        .bind(number(source_end.authority_epoch.get())?)
        .bind(number(source_end.sequence.0)?)
        .bind(encode(&receipt)?)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if !receipt_present {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let saved = current
            .lease
            .filter(|saved| saved == lease)
            .ok_or(FeedError::StaleWorker)?;
        let started = database_now(&mut tx).await?;
        if !saved.is_active(started) {
            return Err(FeedError::StaleWorker);
        }
        let (floor, _) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        if expected.sequence >= floor {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let batch = bounded_replay_batch(&current, events, floor)?;
        let cursor = apply_projection_checkpoint(
            &mut tx,
            &current,
            saved,
            started,
            &batch,
            Some(projection),
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursor)
    }

    /// Installs an archive requirement for the consumer's exact scope. This trusted host action
    /// is idempotent for the same consumer and residency policy and rejects a conflicting binding.
    /// The requirement protects future compaction from the existing retained floor onward.
    pub async fn require_archive_for_compaction(
        &self,
        consumer: ConsumerId,
        surface: &ConsumerStorageSurface,
    ) -> Result<(), FeedError> {
        let digest = verify_surface(surface, consumer)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        require_archive_source(&current)?;
        if !current.registration.authorization.can_historical_replay {
            return Err(FeedError::ReplayDenied);
        }
        super::retention::lock_scope_floor(&mut tx, current.tenant, current.scope)
            .await
            .map_err(|error| super::store_error(&error))?;
        sqlx::query(
            "INSERT INTO aequora_feed_archive_requirements (tenant_id,scope_id,consumer_id,residency_digest)
             VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING",
        ).bind(current.tenant.as_uuid()).bind(current.scope.as_uuid()).bind(consumer.as_uuid())
         .bind(digest.as_slice()).execute(&mut *tx).await.map_err(db_error)?;
        let actual: (uuid::Uuid, Vec<u8>) = sqlx::query_as(
            "SELECT consumer_id, residency_digest FROM aequora_feed_archive_requirements
             WHERE tenant_id=$1 AND scope_id=$2",
        )
        .bind(current.tenant.as_uuid())
        .bind(current.scope.as_uuid())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if actual.0 != consumer.as_uuid() || actual.1 != digest {
            return Err(FeedError::CheckpointConflict);
        }
        tx.commit().await.map_err(db_error)
    }

    /// Prepares one complete prefix for an internal archive. The host provides a registered
    /// storage surface and an object store authorized to hold data for that residency policy.
    pub async fn prepare_archive(
        &self,
        cursor: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        limits: BatchLimits,
    ) -> Result<Option<PreparedFeedArchive>, FeedError> {
        self.prepare_archive_with_lease(cursor, surface, limits, None)
            .await
    }

    /// Publishes and checkpoints one bounded prefix. A failed or interrupted checkpoint
    /// leaves the cursor eligible for retry. Identical prefixes reuse the immutable object key.
    pub async fn archive_next_prefix(
        &self,
        cursor: ConsumerCursor,
        lease: &ConsumerLease,
        surface: &ConsumerStorageSurface,
        limits: BatchLimits,
        objects: &dyn ObjectStore,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let Some(prepared) = self
            .prepare_archive_with_lease(cursor, surface, limits, Some(lease))
            .await?
        else {
            return Ok(None);
        };
        let published = prepared.publish(objects).await?;
        let batch = prepared.batch();
        let request = AckRequest {
            expected: cursor,
            ack_through: batch.through(),
            projection_applied_through: batch.through(),
            fencing_token: lease.fencing_token,
            receipts: batch
                .events
                .iter()
                .map(|event| DurableEventReceipt {
                    event_id: event.event_id,
                    sequence: event.sequence,
                    result: ConsumerResult::Applied,
                    effect_durable: true,
                })
                .collect(),
        };
        self.checkpoint_archive(request, batch, lease, &published)
            .await
            .map(Some)
    }

    async fn prepare_archive_with_lease(
        &self,
        cursor: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        limits: BatchLimits,
        lease: Option<&ConsumerLease>,
    ) -> Result<Option<PreparedFeedArchive>, FeedError> {
        let residency_digest = verify_surface(surface, cursor.consumer_id)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, cursor.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        if current.cursor != cursor {
            return Err(FeedError::CheckpointConflict);
        }
        if let Some(lease) = lease {
            if !current.registration.authorization.can_historical_replay {
                return Err(FeedError::ReplayDenied);
            }
            if current.lease.as_ref() != Some(lease)
                || !lease.is_active(database_now(&mut tx).await?)
            {
                return Err(FeedError::StaleWorker);
            }
        }
        require_archive_source(&current)?;
        let batch = journal::read(&mut tx, &current, limits, None).await?;
        tx.commit().await.map_err(db_error)?;
        if batch.events.is_empty() {
            return Ok(None);
        }
        let boundary = Boundary {
            tenant: current.tenant,
            scope: current.scope,
            consumer: cursor.consumer_id,
            authority: cursor.authority_id,
            epoch: cursor.authority_epoch,
            after: cursor.sequence,
            through: batch.through(),
            residency_digest,
        };
        let bytes = archive_bytes(boundary, &batch.events)?;
        let receipt = ArchiveReceipt {
            boundary,
            bytes: u64::try_from(bytes.len()).map_err(|_| FeedError::ArithmeticOverflow)?,
            digest: *blake3::hash(&bytes).as_bytes(),
            event_root: FeedArchiveSegment::digest(&batch.events),
        };
        receipt.segment()?.verify(&batch.events)?;
        Ok(Some(PreparedFeedArchive {
            batch,
            receipt,
            bytes,
        }))
    }

    /// Commits the verified archive receipt and consumer checkpoint together.
    pub async fn checkpoint_archive(
        &self,
        request: AckRequest,
        batch: &FeedBatch,
        lease: &ConsumerLease,
        archive: &PublishedFeedArchive,
    ) -> Result<ConsumerCursor, FeedError> {
        if batch.events.is_empty() {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        self.checkpoint_with(request, batch, lease, archive).await
    }

    /// Reads and re-verifies a previously checkpointed archive object.
    pub async fn read_archived_prefix(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<Vec<ChangeFeedEvent>, FeedError> {
        let receipt = self.archive_receipt(end, surface).await?;
        receipt.read_verified(objects).await
    }

    /// Classifies an immutable verified archive even after its source prefix was compacted.
    /// The trusted classifier sees the complete bounded segment. Publication changes the
    /// governance revision, never a consumer cursor or retention floor.
    pub async fn publish_archived_subject_coverage(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
        classifier: &dyn ArchiveSubjectClassifier,
    ) -> Result<ArchiveSubjectCoverage, FeedError> {
        let receipt = self.archive_receipt(end, surface).await?;
        let events = receipt.read_verified(objects).await?;
        let boundary = receipt.boundary;
        let discovered_subjects = classifier.classify(boundary.tenant, boundary.scope, &events)?;
        let subjects = crate::historical_classification::selectors(&discovered_subjects)
            .map_err(|_| FeedError::GovernanceCoverageMissing)?;
        let encoded = encode(&receipt)?;
        let mut tx = self.transaction().await?;
        let revision = crate::admin_store::lock_tenant(&mut tx, boundary.tenant)
            .await
            .map_err(db_error)?;
        let live:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_feed_archive_receipts WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3 AND receipt=$4)")
            .bind(boundary.consumer.as_uuid()).bind(number(boundary.epoch.get())?).bind(number(boundary.through.0)?).bind(&encoded).fetch_one(&mut *tx).await.map_err(db_error)?;
        if !live {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let inserted=sqlx::query("INSERT INTO aequora_archive_subject_coverage VALUES($1,$2,$3,$4,$5,$6,$7,aequora_subject_coverage_digest($7)) ON CONFLICT DO NOTHING")
            .bind(boundary.consumer.as_uuid()).bind(number(boundary.epoch.get())?).bind(number(boundary.through.0)?).bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(&encoded).bind(&subjects).execute(&mut *tx).await.map_err(db_error)?;
        let coverage = load_archive_subject_coverage(&mut tx, &receipt, end)
            .await?
            .ok_or(FeedError::GovernanceCoverageMissing)?;
        if crate::historical_classification::selectors(&coverage.subjects)
            .map_err(|_| FeedError::GovernanceCoverageMissing)?
            != subjects
        {
            return Err(FeedError::GovernanceCoverageMissing);
        }
        if inserted.rows_affected() == 1 {
            crate::historical_classification::advance_revision(&mut tx, boundary.tenant, revision)
                .await
                .map_err(|error| super::store_error(&error))?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(coverage)
    }

    /// Reads an exact coverage record after re-verifying the archive object and its receipt.
    pub async fn read_archived_subject_coverage(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<Option<ArchiveSubjectCoverage>, FeedError> {
        let receipt = self.archive_receipt(end, surface).await?;
        receipt.read_verified(objects).await?;
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        load_archive_subject_coverage(&mut tx, &receipt, end).await
    }

    pub(super) async fn load_quarantine_event(
        &self,
        review: &super::QuarantineRepair,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<ArchivedQuarantineEvent, FeedError> {
        let receipt = self.archive_receipt(review.archive_end, surface).await?;
        if receipt.boundary.tenant != review.tenant || receipt.boundary.scope != review.scope {
            return Err(FeedError::ReplayDenied);
        }
        let record = &review.record;
        let event = receipt
            .read_verified(objects)
            .await?
            .into_iter()
            .find(|event| {
                event.sequence == record.sequence
                    && event.event_id == record.event_id
                    && event.payload_digest == record.payload_digest
            })
            .ok_or(FeedError::EventIdentityMismatch)?;
        Ok(ArchivedQuarantineEvent { receipt, event })
    }

    /// Reads a verified archive segment with its original cross-scope positions.
    /// A legacy or incompletely numbered receipt has no recoverable order evidence.
    /// The result is a single scope fragment and does not advance any cursor.
    pub async fn read_ordered_archived_prefix(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<Vec<OrderedScopeEvent>, FeedError> {
        Ok(self
            .verify_ordered_archive(end, surface, objects)
            .await?
            .events)
    }

    /// Loads a verified fragment for use in an ordered projection checkpoint.
    pub async fn verify_ordered_archive(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<VerifiedOrderedArchive, FeedError> {
        let receipt = self.archive_receipt(end, surface).await?;
        self.verify_ordered_receipt(receipt, objects).await
    }

    pub(super) async fn discover_ordered_archive(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        offset: Sequence,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
        remaining_bytes: &mut u64,
    ) -> Result<VerifiedOrderedArchive, FeedError> {
        let after = ConsumerCursor {
            consumer_id: surface.consumer_id,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            sequence: offset,
        };
        let residency = verify_surface(surface, after.consumer_id)?;
        let source = self.archive_reader(after).await?;
        if source.scope != scope || source.tenant != tenant {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let end = self
            .next_archive_end(after)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        let receipt = self.load_archive_receipt(end, &source, residency).await?;
        if receipt.boundary.after > offset {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        *remaining_bytes = remaining_bytes
            .checked_sub(receipt.bytes)
            .ok_or(FeedError::LimitExceeded("ordered archive lookup bytes"))?;
        self.verify_ordered_receipt(receipt, objects).await
    }

    async fn verify_ordered_receipt(
        &self,
        receipt: ArchiveReceipt,
        objects: &dyn ObjectStore,
    ) -> Result<VerifiedOrderedArchive, FeedError> {
        let boundary = receipt.boundary;
        let positions: Vec<i64> = sqlx::query_scalar(
            "SELECT feed_positions FROM aequora_feed_archive_receipts
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3
               AND receipt=$4 AND feed_positions IS NOT NULL",
        )
        .bind(boundary.consumer.as_uuid())
        .bind(number(boundary.epoch.get())?)
        .bind(number(boundary.through.0)?)
        .bind(encode(&receipt)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let events = receipt.read_verified(objects).await?;
        if positions.len() != events.len()
            || positions.first().is_none_or(|position| *position <= 0)
            || positions.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        let events = positions
            .into_iter()
            .zip(events)
            .map(|(position, event)| {
                Ok(OrderedScopeEvent {
                    position: Sequence(super::unsigned(position)?),
                    scope: receipt.boundary.scope,
                    event,
                })
            })
            .collect::<Result<_, FeedError>>()?;
        Ok(VerifiedOrderedArchive { receipt, events })
    }

    /// Reads the next verified segment from an exact archive boundary without moving any cursor.
    /// A later receipt that does not begin at the requested boundary is treated as a gap.
    pub async fn read_next_archived_prefix(
        &self,
        after: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<Option<(ConsumerCursor, Vec<ChangeFeedEvent>)>, FeedError> {
        let residency_digest = verify_surface(surface, after.consumer_id)?;
        let current = self.archive_reader(after).await?;
        let Some(end) = self.next_archive_end(after).await? else {
            return Ok(None);
        };
        let receipt = self
            .load_archive_receipt(end, &current, residency_digest)
            .await?;
        if receipt.boundary.after != after.sequence {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        Ok(Some((end, receipt.read_verified(objects).await?)))
    }

    async fn next_archive_end(
        &self,
        after: ConsumerCursor,
    ) -> Result<Option<ConsumerCursor>, FeedError> {
        let next: Option<i64> = sqlx::query_scalar(
            "SELECT through_sequence FROM aequora_feed_archive_receipts
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence>$3
             ORDER BY through_sequence LIMIT 1",
        )
        .bind(after.consumer_id.as_uuid())
        .bind(number(after.authority_epoch.get())?)
        .bind(number(after.sequence.0)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        next.map(|end| {
            Ok(ConsumerCursor {
                sequence: Sequence(super::unsigned(end)?),
                ..after
            })
        })
        .transpose()
    }

    /// Re-verifies one immutable archived prefix, then applies normal compaction limits under
    /// the scope lock. The object read is outside the transaction. The configured store must
    /// retain immutable objects for as long as their policy requires them.
    pub async fn compact_archived_journal(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<u64, FeedError> {
        self.verify_timeline(&end)?;
        let receipt = self.archive_receipt(end, surface).await?;
        self.compact_verified_receipt(receipt, end.sequence, objects)
            .await
    }

    /// Re-verifies the first archived segment above the persisted floor and compacts
    /// through at most the requested position. A zero deletion count can mean that
    /// ordinary retention limits blocked the selected segment.
    pub async fn compact_next_archived_prefix(
        &self,
        consumer: ConsumerId,
        through: Sequence,
        surface: &ConsumerStorageSurface,
        objects: &dyn ObjectStore,
    ) -> Result<Option<u64>, FeedError> {
        let residency = verify_surface(surface, consumer)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        if !current.registration.authorization.can_historical_replay {
            return Err(FeedError::ReplayDenied);
        }
        let (floor, _) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        tx.commit().await.map_err(db_error)?;
        if through <= floor {
            return Ok(None);
        }
        let boundary = ConsumerCursor {
            sequence: floor,
            ..current.cursor
        };
        let Some(end) = self.next_archive_end(boundary).await? else {
            return Ok(None);
        };
        let receipt = self.load_archive_receipt(end, &current, residency).await?;
        let removed = self
            .compact_verified_receipt(receipt, through.min(end.sequence), objects)
            .await?;
        Ok(Some(removed))
    }

    async fn compact_verified_receipt(
        &self,
        receipt: ArchiveReceipt,
        through: Sequence,
        objects: &dyn ObjectStore,
    ) -> Result<u64, FeedError> {
        receipt.read_verified(objects).await?;
        let boundary = receipt.boundary;
        let proof = ArchiveCompactionProof {
            authority: self.authority,
            receipt,
        };
        let transaction = self.pool.begin().await.map_err(db_error)?;
        crate::compact_scope_journal(
            transaction,
            boundary.tenant,
            boundary.scope,
            through,
            Some(&proof),
        )
        .await
        .map_err(|error| super::store_error(&error))
    }

    async fn archive_receipt(
        &self,
        end: ConsumerCursor,
        surface: &ConsumerStorageSurface,
    ) -> Result<ArchiveReceipt, FeedError> {
        let residency_digest = verify_surface(surface, end.consumer_id)?;
        let current = self.archive_reader(end).await?;
        self.load_archive_receipt(end, &current, residency_digest)
            .await
    }

    async fn archive_reader(
        &self,
        cursor: ConsumerCursor,
    ) -> Result<super::ConsumerRow, FeedError> {
        let current = self
            .load_consumer(cursor.consumer_id)
            .await?
            .ok_or(FeedError::UnknownConsumer)?;
        if !current.registration.authorization.can_historical_replay {
            return Err(FeedError::ReplayDenied);
        }
        if current.cursor.authority_id != cursor.authority_id {
            return Err(FeedError::AuthorityRollback);
        }
        Ok(current)
    }

    async fn load_archive_receipt(
        &self,
        end: ConsumerCursor,
        current: &super::ConsumerRow,
        residency_digest: [u8; 32],
    ) -> Result<ArchiveReceipt, FeedError> {
        let bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT receipt FROM aequora_feed_archive_receipts
             WHERE consumer_id=$1 AND authority_epoch=$2 AND through_sequence=$3",
        )
        .bind(end.consumer_id.as_uuid())
        .bind(number(end.authority_epoch.get())?)
        .bind(number(end.sequence.0)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let receipt: ArchiveReceipt =
            postcard::from_bytes(&bytes).map_err(|_| FeedError::ArchiveVerificationFailed)?;
        if receipt.boundary.tenant != current.tenant
            || receipt.boundary.scope != current.scope
            || receipt.boundary.consumer != end.consumer_id
            || receipt.boundary.authority != end.authority_id
            || receipt.boundary.epoch != end.authority_epoch
            || receipt.boundary.through != end.sequence
            || receipt.boundary.residency_digest != residency_digest
        {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        Ok(receipt)
    }
}

fn require_archive_source(current: &super::ConsumerRow) -> Result<(), FeedError> {
    let filter = &current.registration.filter;
    if current.partition.is_some()
        || !filter.entity_types.is_empty()
        || !filter.event_kinds.is_empty()
        || !filter.operation_kinds.is_empty()
    {
        return Err(FeedError::InvalidRegistration(
            "archive requires an unfiltered scope",
        ));
    }
    Ok(())
}

fn bounded_replay_batch(
    current: &super::ConsumerRow,
    events: Vec<ChangeFeedEvent>,
    floor: Sequence,
) -> Result<FeedBatch, FeedError> {
    let limits = current.registration.batch;
    let mut scanned = Vec::new();
    let mut bytes = 0usize;
    for event in events
        .into_iter()
        .filter(|event| event.sequence > current.cursor.sequence)
    {
        if event.sequence > floor || scanned.len() == limits.max_events {
            break;
        }
        bytes = bytes
            .checked_add(event.payload.len())
            .ok_or(FeedError::ArithmeticOverflow)?;
        if bytes > limits.max_bytes {
            break;
        }
        scanned.push(event);
    }
    if scanned.is_empty() {
        return Err(FeedError::LimitExceeded("archive replay batch"));
    }
    super::partitions::build_batch(current, scanned)
}

fn verify_surface(
    surface: &ConsumerStorageSurface,
    consumer: ConsumerId,
) -> Result<[u8; 32], FeedError> {
    if surface.consumer_id != consumer || !surface.contains_governed_tenant_data {
        return Err(FeedError::GovernanceCoverageMissing);
    }
    surface.validate()?;
    let residency = encode(&(&surface.residency_policy_id, surface.region))?;
    Ok(blake3::derive_key(
        "aequora/internal-feed-archive-residency/v1",
        &residency,
    ))
}

fn archive_bytes(boundary: Boundary, events: &[ChangeFeedEvent]) -> Result<Vec<u8>, FeedError> {
    let bytes = postcard::to_allocvec(&(ARCHIVE_VERSION, boundary, events))
        .map_err(|_| FeedError::ArchiveVerificationFailed)?;
    if bytes.len() > MAX_ARCHIVE_BYTES {
        return Err(FeedError::LimitExceeded("archive bytes"));
    }
    Ok(bytes)
}

async fn load_archive_subject_coverage(
    tx: &mut Transaction<'_, Postgres>,
    receipt: &ArchiveReceipt,
    end: ConsumerCursor,
) -> Result<Option<ArchiveSubjectCoverage>, FeedError> {
    let boundary = receipt.boundary;
    let values:Option<Vec<Vec<u8>>>=sqlx::query_scalar("SELECT c.subjects FROM aequora_archive_subject_coverage c JOIN aequora_feed_archive_receipts r USING(consumer_id,authority_epoch,through_sequence) WHERE c.consumer_id=$1 AND c.authority_epoch=$2 AND c.through_sequence=$3 AND c.tenant_id=$4 AND c.scope_id=$5 AND c.archive_receipt=$6 AND r.receipt=c.archive_receipt AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects)")
        .bind(boundary.consumer.as_uuid()).bind(number(boundary.epoch.get())?).bind(number(boundary.through.0)?).bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(encode(receipt)?).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some(values) = values else {
        return Ok(None);
    };
    let mut subjects = Vec::with_capacity(values.len());
    for value in values {
        let selector: aequora_authority::governance::HoldSelector =
            postcard::from_bytes(&value).map_err(|_| FeedError::GovernanceCoverageMissing)?;
        let aequora_authority::governance::HoldSelector::Subject(subject) = selector else {
            return Err(FeedError::GovernanceCoverageMissing);
        };
        subjects.push(subject);
    }
    Ok(Some(ArchiveSubjectCoverage {
        tenant: boundary.tenant,
        scope: boundary.scope,
        archive_end: end,
        archive_digest: receipt.digest,
        subjects,
    }))
}
