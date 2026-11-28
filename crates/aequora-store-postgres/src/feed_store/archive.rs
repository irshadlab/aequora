//! Governed, scope-bound internal feed archives.

use aequora_adapter_sdk::object::ObjectStore;
use aequora_protocol::feed::{
    AckRequest, BatchLimits, ChangeFeedEvent, ConsumerCursor, ConsumerId, ConsumerLease,
    ConsumerStorageSurface, FeedArchiveSegment, FeedArchiveSegmentId, FeedBatch, FeedError,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};

use super::{
    PostgresFeedProjection, PostgresFeedStore, db_error, encode, journal, lock_consumer, number,
    require_active,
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
        sqlx::query(
            "INSERT INTO aequora_feed_archive_receipts (consumer_id,authority_epoch,through_sequence,receipt)
             VALUES ($1,$2,$3,$4)",
        )
        .bind(boundary.consumer.as_uuid()).bind(number(boundary.epoch.get())?)
        .bind(number(boundary.through.0)?).bind(encode(receipt)?)
        .execute(&mut **tx).await.map_err(db_error)?;
        Ok(())
    }
}

impl PostgresFeedStore {
    /// Prepares one complete prefix for an internal archive. The host provides a registered
    /// storage surface and an object store authorized to hold data for that residency policy.
    pub async fn prepare_archive(
        &self,
        cursor: ConsumerCursor,
        surface: &ConsumerStorageSurface,
        limits: BatchLimits,
    ) -> Result<Option<PreparedFeedArchive>, FeedError> {
        let residency_digest = verify_surface(surface, cursor.consumer_id)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, cursor.consumer_id).await?;
        self.verify_timeline(&current.cursor)?;
        require_active(current.registration.status)?;
        if current.cursor != cursor {
            return Err(FeedError::CheckpointConflict);
        }
        let filter = &current.registration.filter;
        if !filter.entity_types.is_empty()
            || !filter.event_kinds.is_empty()
            || !filter.operation_kinds.is_empty()
        {
            return Err(FeedError::InvalidRegistration(
                "archive requires an unfiltered scope",
            ));
        }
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
        let residency_digest = verify_surface(surface, end.consumer_id)?;
        let current = self
            .load_consumer(end.consumer_id)
            .await?
            .ok_or(FeedError::UnknownConsumer)?;
        if !current.registration.authorization.can_historical_replay {
            return Err(FeedError::ReplayDenied);
        }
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
            || current.cursor.authority_id != end.authority_id
        {
            return Err(FeedError::ArchiveVerificationFailed);
        }
        receipt.read_verified(objects).await
    }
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
