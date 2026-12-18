//! Bounded source evidence for native scope boundaries in a reviewed ordered rollover.

use aequora_authority::admin::AdminTarget;
use aequora_protocol::feed::{ConsumerCursor, FeedError};
use aequora_types::{Sequence, SyncScopeId, TenantId};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    OrderedBrokerRollover, PostgresFeedStore, VerifiedOrderedArchive, db_error, encode, journal,
    number, unsigned,
};

const MAX_BOUNDARY_BYTES: usize = 8 * 1024 * 1024;

impl OrderedBrokerRollover {
    /// Binds a reviewed rollover to a source digest captured before promotion.
    pub fn witnessed_admin_target(
        &self,
        prefix_digest: [u8; 32],
    ) -> Result<AdminTarget, FeedError> {
        Ok(self.target(self.digest_with_prefix(prefix_digest)?, true))
    }

    pub(super) fn digest_with_prefix(
        &self,
        prefix_digest: [u8; 32],
    ) -> Result<[u8; 32], FeedError> {
        let mut evidence = [0; 64];
        evidence[..32].copy_from_slice(&self.digest()?);
        evidence[32..].copy_from_slice(&prefix_digest);
        Ok(blake3::derive_key(
            "aequora/feed-ordered-broker-witnessed-rollover/v1",
            &evidence,
        ))
    }
}

impl PostgresFeedStore {
    /// Captures the source route, its registration, and each selected scope's exact native tip.
    /// Capture on the serving source after its writers drain. Retain the result independently
    /// of the database to be promoted. The source must be at the head of each selected scope.
    pub async fn attest_ordered_broker_prefix(
        &self,
        tenant: TenantId,
        source: ConsumerCursor,
        destination: &str,
    ) -> Result<[u8; 32], FeedError> {
        self.attest_ordered_broker_prefix_with_archives(tenant, source, destination, &[])
            .await
    }

    /// Captures equivalent source evidence using verified archives for compacted scope tips.
    pub async fn attest_ordered_broker_prefix_with_archives(
        &self,
        tenant: TenantId,
        source: ConsumerCursor,
        destination: &str,
        archives: &[VerifiedOrderedArchive],
    ) -> Result<[u8; 32], FeedError> {
        self.verify_timeline(&source)?;
        let mut tx = self.transaction().await?;
        let current = self
            .lock_ordered_broker(&mut tx, tenant, source.consumer_id, destination)
            .await?;
        if current != source {
            return Err(FeedError::CheckpointConflict);
        }
        let registration: Vec<u8> = sqlx::query_scalar(
            "SELECT registration FROM aequora_ordered_feed_consumers WHERE consumer_id=$1",
        )
        .bind(source.consumer_id.as_uuid())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        let digest = digest(
            &mut tx,
            tenant,
            source,
            destination,
            &registration,
            true,
            archives,
        )
        .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(digest)
    }

    /// Performs reviewed rollover after checking externally retained source boundary evidence.
    pub async fn continue_ordered_broker_epoch_with_prefix(
        &self,
        review: &OrderedBrokerRollover,
        prefix_digest: [u8; 32],
    ) -> Result<ConsumerCursor, FeedError> {
        self.continue_ordered_broker_epoch_with_prefix_and_archives(review, prefix_digest, &[])
            .await
    }

    /// Performs witnessed rollover using verified archives where native scope tips were compacted.
    pub async fn continue_ordered_broker_epoch_with_prefix_and_archives(
        &self,
        review: &OrderedBrokerRollover,
        prefix_digest: [u8; 32],
        archives: &[VerifiedOrderedArchive],
    ) -> Result<ConsumerCursor, FeedError> {
        self.continue_ordered_broker_epoch_reviewed(review, Some(prefix_digest), archives)
            .await
    }
}

pub(super) async fn verify(
    tx: &mut Transaction<'_, Postgres>,
    review: &OrderedBrokerRollover,
    registration: &[u8],
    expected: [u8; 32],
    archives: &[VerifiedOrderedArchive],
) -> Result<(), FeedError> {
    let observed = digest(
        tx,
        review.tenant,
        review.source,
        &review.destination,
        registration,
        false,
        archives,
    )
    .await?;
    if observed != expected {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(())
}

pub(super) async fn digest(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    cursor: ConsumerCursor,
    destination: &str,
    registration: &[u8],
    require_head: bool,
    archives: &[VerifiedOrderedArchive],
) -> Result<[u8; 32], FeedError> {
    if archives.len() > 64 {
        return Err(FeedError::LimitExceeded("rollover archive fragments"));
    }
    let scopes: Vec<(Uuid, i64)> = sqlx::query_as(
        "SELECT scope_id,offset_sequence FROM aequora_ordered_feed_scopes
         WHERE consumer_id=$1 ORDER BY scope_id LIMIT 65",
    )
    .bind(cursor.consumer_id.as_uuid())
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    if !(2..=64).contains(&scopes.len()) {
        return Err(FeedError::InvalidPartitioning);
    }
    let mut hash = blake3::Hasher::new_derive_key("aequora/feed-ordered-broker-source-tip/v1");
    hash.update(&encode(&(
        tenant,
        cursor,
        destination,
        registration,
        &scopes,
    ))?);
    let mut remaining = MAX_BOUNDARY_BYTES;
    for (scope, offset) in scopes {
        let scope = SyncScopeId::from_uuid(scope);
        let (floor, head) = journal::bounds(tx, tenant, scope).await?;
        let position = Sequence(unsigned(offset)?);
        if position > head || (require_head && position != head) {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        if offset == 0 {
            continue;
        }
        let tip = if position <= floor {
            archived_tip(tx, tenant, scope, cursor, position, archives).await?
        } else {
            live_tip(tx, tenant, scope, offset, remaining).await?
        };
        remaining = remaining
            .checked_sub(tip.payload_bytes)
            .ok_or(FeedError::LimitExceeded("rollover scope tip bytes"))?;
        hash.update(&encode(&(
            tip.event_id,
            tip.operation_id,
            tip.authority_id,
            tip.authority_epoch,
            tip.payload_digest,
        ))?);
    }
    Ok(*hash.finalize().as_bytes())
}

struct Tip {
    event_id: Uuid,
    operation_id: Uuid,
    authority_id: Option<Uuid>,
    authority_epoch: Option<i64>,
    payload_digest: [u8; 32],
    payload_bytes: usize,
}

async fn live_tip(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    offset: i64,
    remaining: usize,
) -> Result<Tip, FeedError> {
    let (event_id, operation_id, authority_id, authority_epoch, payload): (
        Uuid,
        Uuid,
        Option<Uuid>,
        Option<i64>,
        Vec<u8>,
    ) = sqlx::query_as(
        "SELECT event_id,operation_id,authority_id,authority_epoch,payload FROM aequora_sync_events
             WHERE tenant_id=$1 AND scope_id=$2 AND sequence=$3 AND octet_length(payload)<=$4",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(offset)
    .bind(i64::try_from(remaining).map_err(|_| FeedError::ArithmeticOverflow)?)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(FeedError::MissingRecoveryBoundary)?;
    Ok(Tip {
        event_id,
        operation_id,
        authority_id,
        authority_epoch,
        payload_digest: *blake3::hash(&payload).as_bytes(),
        payload_bytes: payload.len(),
    })
}

async fn archived_tip(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    cursor: ConsumerCursor,
    position: Sequence,
    archives: &[VerifiedOrderedArchive],
) -> Result<Tip, FeedError> {
    let before = Sequence(
        position
            .0
            .checked_sub(1)
            .ok_or(FeedError::MissingRecoveryBoundary)?,
    );
    let archive = archives
        .iter()
        .find(|archive| archive.covers(tenant, scope, cursor, before))
        .ok_or(FeedError::MissingRecoveryBoundary)?;
    let tip = archive
        .events
        .iter()
        .find(|entry| entry.event.sequence == position)
        .ok_or(FeedError::MissingRecoveryBoundary)?;
    if tip.event.authority_epoch != cursor.authority_epoch || tip.position > cursor.sequence {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    archive.confirm_receipt(tx).await?;
    Ok(Tip {
        event_id: tip.event.event_id.as_uuid(),
        operation_id: tip.event.operation_id.as_uuid(),
        authority_id: Some(cursor.authority_id.as_uuid()),
        authority_epoch: Some(number(tip.event.authority_epoch.get())?),
        payload_digest: tip.event.payload_digest,
        payload_bytes: tip.event.payload.len(),
    })
}

/// Proves that all compacted events after the old checkpoint belong to the successor.
/// This does not consume them. The ordered reader starts at the unchanged native offset.
pub(super) async fn verify_compacted_successor(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    successor: ConsumerCursor,
    mut offset: Sequence,
    floor: Sequence,
    archives: &[VerifiedOrderedArchive],
) -> Result<(), FeedError> {
    let mut ordinal = Sequence(0);
    while offset < floor {
        let fragment = archives
            .iter()
            .find(|archive| archive.covers(tenant, scope, successor, offset))
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        fragment.confirm_receipt(tx).await?;
        let after = offset;
        for entry in fragment
            .events
            .iter()
            .filter(|entry| entry.event.sequence > after && entry.event.sequence <= floor)
        {
            if offset.0.checked_add(1) != Some(entry.event.sequence.0)
                || entry.event.authority_epoch != successor.authority_epoch
                || entry.position <= ordinal
            {
                return Err(FeedError::MissingRecoveryBoundary);
            }
            offset = entry.event.sequence;
            ordinal = entry.position;
        }
        if offset == after {
            return Err(FeedError::MissingRecoveryBoundary);
        }
    }
    let floor_bound: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM aequora_journal_floors
         WHERE tenant_id=$1 AND scope_id=$2 AND minimum_cursor=$3
         AND ordered_authority_id=$4 AND ordered_epoch=$5 AND ordered_position=$6)",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(number(floor.0)?)
    .bind(successor.authority_id.as_uuid())
    .bind(number(successor.authority_epoch.get())?)
    .bind(number(ordinal.0)?)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if !floor_bound {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(())
}
