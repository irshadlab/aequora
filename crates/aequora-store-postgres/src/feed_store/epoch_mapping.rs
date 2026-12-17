//! Bounded same-sequence continuation across a proven authority transition.

use aequora_protocol::feed::{ConsumerCursor, ConsumerEpochRecoveryPolicy, FeedError};
use sqlx::{Postgres, Row, Transaction};
mod prefix;
pub(crate) use prefix::{MIGRATION_0026, preserve_compacted_prefix};

use super::{
    ConsumerRow, PostgresFeedStore, db_error, encode, journal, lock_consumer, number,
    require_active, retention, store_error,
};

pub(crate) const MIGRATION_0025: &str = r"
CREATE TABLE aequora_feed_epoch_boundaries (
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    source_epoch bigint NOT NULL CHECK (source_epoch > 0),
    boundary bigint NOT NULL CHECK (boundary >= 0),
    prefix_digest bytea NOT NULL CHECK (octet_length(prefix_digest)=32),
    registration_digest bytea NOT NULL CHECK (octet_length(registration_digest)=32),
    mapped_epoch bigint CHECK (mapped_epoch > source_epoch),
    PRIMARY KEY (consumer_id,source_epoch)
);
";

const MAX_MAPPING_EVENTS: u64 = 512;
const MAX_MAPPING_BYTES: i64 = 8 * 1024 * 1024;

impl PostgresFeedStore {
    /// Captures the exact processed boundary under the source authority fence. This can
    /// seed automatic checkpoint attestations for a consumer with a retained prefix.
    pub async fn attest_feed_epoch_boundary(
        &self,
        expected: ConsumerCursor,
    ) -> Result<(), FeedError> {
        self.verify_timeline(&expected)?;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, expected.consumer_id).await?;
        if current.cursor != expected {
            return Err(FeedError::CheckpointConflict);
        }
        verify_policy(&current)?;
        let registration = registration_digest(&current)?;
        let prefix = prefix::digest(&mut tx, &current).await?;
        save_attestation(&mut tx, expected, &prefix, &registration).await?;
        tx.commit().await.map_err(db_error)
    }

    /// Continues an opted-in consumer at the same proven sequence in the active epoch.
    /// The original worker lease is revoked and exact replay returns the saved mapping.
    pub async fn continue_feed_epoch(
        &self,
        source: ConsumerCursor,
    ) -> Result<ConsumerCursor, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, source.consumer_id).await?;
        let target = self.map_feed_epoch(&mut tx, &current, source).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(target)
    }

    pub(super) async fn map_feed_epoch(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        current: &ConsumerRow,
        source: ConsumerCursor,
    ) -> Result<ConsumerCursor, FeedError> {
        if current.cursor.authority_id != source.authority_id
            || source.authority_id != self.authority.authority_id
            || source.authority_epoch > self.authority.epoch
        {
            return Err(FeedError::AuthorityRollback);
        }
        if source.authority_epoch == self.authority.epoch {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let target = ConsumerCursor {
            authority_epoch: self.authority.epoch,
            ..source
        };
        let proof = sqlx::query(
            "SELECT boundary,prefix_digest,registration_digest,mapped_epoch,digest_version
             FROM aequora_feed_epoch_boundaries WHERE consumer_id=$1 AND source_epoch=$2",
        )
        .bind(source.consumer_id.as_uuid())
        .bind(number(source.authority_epoch.get())?)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        if proof.try_get::<i64, _>("boundary").map_err(db_error)? != number(source.sequence.0)? {
            return Err(FeedError::CheckpointConflict);
        }
        let mapped: Option<i64> = proof.try_get("mapped_epoch").map_err(db_error)?;
        if mapped == Some(number(target.authority_epoch.get())?)
            && current.cursor.authority_epoch == target.authority_epoch
        {
            return Ok(target);
        }
        if mapped.is_some() || current.cursor != source {
            return Err(FeedError::CheckpointConflict);
        }
        verify_policy(current)?;
        let direct: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_authority_transitions
             WHERE authority_id=$1 AND old_epoch=$2 AND new_epoch=$3)",
        )
        .bind(source.authority_id.as_uuid())
        .bind(number(source.authority_epoch.get())?)
        .bind(number(target.authority_epoch.get())?)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        let saved_registration: &[u8] = proof.try_get("registration_digest").map_err(db_error)?;
        if !direct || saved_registration != registration_digest(current)? {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let saved_prefix: &[u8] = proof.try_get("prefix_digest").map_err(db_error)?;
        let version: i16 = proof.try_get("digest_version").map_err(db_error)?;
        let observed = match version {
            1 => legacy_prefix_digest(tx, current).await?,
            2 => prefix::digest(tx, current).await?,
            _ => return Err(FeedError::MissingRecoveryBoundary),
        };
        if saved_prefix != observed {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let (_, head) = journal::bounds(tx, current.tenant, current.scope).await?;
        if source.sequence < head {
            super::recovery::verify_snapshot_tail(
                tx,
                current.tenant,
                current.scope,
                source.sequence,
                self.authority,
            )
            .await?;
        }
        sqlx::query(
            "UPDATE aequora_feed_consumers SET authority_epoch=$2,worker_id=NULL,expires_ms=NULL
             WHERE consumer_id=$1",
        )
        .bind(target.consumer_id.as_uuid())
        .bind(number(target.authority_epoch.get())?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        sqlx::query(
            "UPDATE aequora_feed_epoch_boundaries SET mapped_epoch=$3 WHERE consumer_id=$1 AND source_epoch=$2",
        )
        .bind(source.consumer_id.as_uuid())
        .bind(number(source.authority_epoch.get())?)
        .bind(number(target.authority_epoch.get())?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if version == 2 {
            save_attestation(tx, target, &observed, saved_registration).await?;
        }
        Ok(target)
    }
}

pub(super) async fn attest_checkpoint(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    target: ConsumerCursor,
) -> Result<(), FeedError> {
    if current.registration.epoch_recovery != ConsumerEpochRecoveryPolicy::ContinueIfMapped
        || target.sequence <= current.cursor.sequence
    {
        return Ok(());
    }
    let registration = registration_digest(current)?;
    let cursor = current.cursor;
    let saved: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT prefix_digest FROM aequora_feed_epoch_boundaries
         WHERE consumer_id=$1 AND source_epoch=$2 AND boundary=$3 AND registration_digest=$4
               AND digest_version=2 AND mapped_epoch IS NULL",
    )
    .bind(cursor.consumer_id.as_uuid())
    .bind(number(cursor.authority_epoch.get())?)
    .bind(number(cursor.sequence.0)?)
    .bind(registration.as_slice())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    let saved = saved
        .map(|bytes| bytes.try_into().map_err(|_| FeedError::CorruptJournalEvent))
        .transpose()?;
    if let Some(prefix) = prefix::checkpoint_digest(tx, current, target.sequence, saved).await? {
        save_attestation(tx, target, &prefix, &registration).await?;
    }
    Ok(())
}

async fn save_attestation(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
    prefix: &[u8; 32],
    registration: &[u8],
) -> Result<(), FeedError> {
    sqlx::query(
            "INSERT INTO aequora_feed_epoch_boundaries
             (consumer_id,source_epoch,boundary,prefix_digest,registration_digest,digest_version)
             VALUES ($1,$2,$3,$4,$5,2)
             ON CONFLICT (consumer_id,source_epoch) DO UPDATE
             SET boundary=EXCLUDED.boundary,prefix_digest=EXCLUDED.prefix_digest,
                 registration_digest=EXCLUDED.registration_digest,digest_version=EXCLUDED.digest_version
             WHERE aequora_feed_epoch_boundaries.mapped_epoch IS NULL",
        )
        .bind(cursor.consumer_id.as_uuid())
        .bind(number(cursor.authority_epoch.get())?)
        .bind(number(cursor.sequence.0)?)
        .bind(prefix.as_slice())
        .bind(registration)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

fn verify_policy(current: &ConsumerRow) -> Result<(), FeedError> {
    require_active(current.registration.status)?;
    if current.bootstrap_snapshot.is_some()
        || current.registration.epoch_recovery != ConsumerEpochRecoveryPolicy::ContinueIfMapped
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(())
}

fn registration_digest(current: &ConsumerRow) -> Result<[u8; 32], FeedError> {
    if let Some(partition) = &current.partition {
        return Ok(blake3::derive_key(
            "aequora/feed-epoch-partition-registration/v1",
            &encode(&(&current.registration, partition))?,
        ));
    }
    Ok(blake3::derive_key(
        "aequora/feed-epoch-registration/v1",
        &encode(&current.registration)?,
    ))
}

async fn legacy_prefix_digest(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
) -> Result<[u8; 32], FeedError> {
    let boundary = current.cursor.sequence;
    if boundary.0 > MAX_MAPPING_EVENTS {
        return Err(FeedError::LimitExceeded("feed epoch prefix events"));
    }
    retention::lock_scope_floor(tx, current.tenant, current.scope)
        .await
        .map_err(|error| store_error(&error))?;
    let (floor, head) = journal::bounds(tx, current.tenant, current.scope).await?;
    if floor.0 != 0 || boundary > head {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    let bytes: i64 = sqlx::query_scalar(
        "SELECT COALESCE(sum(octet_length(payload)::bigint),0)::bigint FROM aequora_sync_events
         WHERE tenant_id=$1 AND scope_id=$2 AND sequence<=$3",
    )
    .bind(current.tenant.as_uuid())
    .bind(current.scope.as_uuid())
    .bind(number(boundary.0)?)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if bytes > MAX_MAPPING_BYTES {
        return Err(FeedError::LimitExceeded("feed epoch prefix bytes"));
    }
    let rows = sqlx::query(
        "SELECT event.sequence,event.authority_id,event.authority_epoch,ledger.operation_kind,
                sha256(convert_to(to_jsonb(event)::text,'UTF8')) AS row_digest
         FROM aequora_sync_events AS event
         LEFT JOIN aequora_applied_operations AS ledger ON ledger.tenant_id=event.tenant_id
              AND ledger.operation_id=event.operation_id
         WHERE event.tenant_id=$1 AND event.scope_id=$2 AND event.sequence<=$3
         ORDER BY event.sequence",
    )
    .bind(current.tenant.as_uuid())
    .bind(current.scope.as_uuid())
    .bind(number(boundary.0)?)
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    if u64::try_from(rows.len()).map_err(|_| FeedError::ArithmeticOverflow)? != boundary.0 {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    let mut digest = blake3::Hasher::new_derive_key("aequora/feed-epoch-prefix/v1");
    digest.update(current.tenant.as_uuid().as_bytes());
    digest.update(current.scope.as_uuid().as_bytes());
    digest.update(current.cursor.authority_id.as_uuid().as_bytes());
    for (index, row) in (1_i64..).zip(rows) {
        let authority: Option<uuid::Uuid> = row.try_get("authority_id").map_err(db_error)?;
        let epoch: Option<i64> = row.try_get("authority_epoch").map_err(db_error)?;
        if row.try_get::<i64, _>("sequence").map_err(db_error)? != index
            || authority != Some(current.cursor.authority_id.as_uuid())
            || !epoch.is_some_and(|epoch| {
                u64::try_from(epoch)
                    .is_ok_and(|epoch| epoch <= current.cursor.authority_epoch.get())
            })
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let kind: Option<i32> = row.try_get("operation_kind").map_err(db_error)?;
        let kind = kind.ok_or(FeedError::MissingRecoveryBoundary)?;
        digest.update(&kind.to_le_bytes());
        digest.update(row.try_get::<&[u8], _>("row_digest").map_err(db_error)?);
    }
    Ok(*digest.finalize().as_bytes())
}
