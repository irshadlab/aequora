//! Composable journal prefix evidence that can survive deletion of compacted rows.

use aequora_protocol::feed::FeedError;
use aequora_types::{Sequence, SyncScopeId, TenantId};
use sqlx::{Postgres, Row, Transaction};
use uuid::Uuid;

use super::super::{ConsumerRow, db_error, journal, number, retention, store_error, unsigned};

pub(crate) const MIGRATION_0026: &str = r"
ALTER TABLE aequora_feed_epoch_boundaries ADD COLUMN digest_version smallint NOT NULL DEFAULT 1
    CHECK (digest_version IN (1,2));
CREATE TABLE aequora_feed_compacted_prefixes (
    tenant_id uuid NOT NULL,
    scope_id uuid NOT NULL,
    through_sequence bigint NOT NULL CHECK (through_sequence > 0),
    authority_id uuid NOT NULL,
    last_epoch bigint NOT NULL CHECK (last_epoch > 0),
    prefix_digest bytea NOT NULL CHECK (octet_length(prefix_digest)=32),
    PRIMARY KEY (tenant_id,scope_id)
);
";

struct Prefix {
    through: i64,
    authority: Option<Uuid>,
    epoch: i64,
    digest: [u8; 32],
}

impl Prefix {
    fn append(&mut self, row: &sqlx::postgres::PgRow) -> Result<bool, FeedError> {
        let sequence: i64 = row.try_get("sequence").map_err(db_error)?;
        let authority: Option<Uuid> = row.try_get("authority_id").map_err(db_error)?;
        let epoch: Option<i64> = row.try_get("authority_epoch").map_err(db_error)?;
        let kind: Option<i32> = row.try_get("operation_kind").map_err(db_error)?;
        let Some((authority, epoch, kind)) = authority
            .zip(epoch)
            .zip(kind)
            .map(|((authority, epoch), kind)| (authority, epoch, kind))
        else {
            return Ok(false);
        };
        if self.through.checked_add(1) != Some(sequence)
            || self.authority.is_some_and(|saved| saved != authority)
            || epoch < self.epoch
            || epoch <= 0
        {
            return Ok(false);
        }
        let mut digest = blake3::Hasher::new_derive_key("aequora/feed-epoch-prefix-step/v2");
        digest.update(&self.digest);
        digest.update(&kind.to_le_bytes());
        digest.update(row.try_get::<&[u8], _>("row_digest").map_err(db_error)?);
        self.digest = *digest.finalize().as_bytes();
        self.through = sequence;
        self.authority = Some(authority);
        self.epoch = epoch;
        Ok(true)
    }
}

async fn load_floor(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    floor: i64,
) -> Result<Option<Prefix>, FeedError> {
    if floor == 0 {
        let mut digest = blake3::Hasher::new_derive_key("aequora/feed-epoch-prefix-origin/v2");
        digest.update(tenant.as_uuid().as_bytes());
        digest.update(scope.as_uuid().as_bytes());
        return Ok(Some(Prefix {
            through: 0,
            authority: None,
            epoch: 0,
            digest: *digest.finalize().as_bytes(),
        }));
    }
    let row = sqlx::query(
        "SELECT authority_id,last_epoch,prefix_digest FROM aequora_feed_compacted_prefixes
         WHERE tenant_id=$1 AND scope_id=$2 AND through_sequence=$3",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(floor)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    row.map(|row| {
        let digest: &[u8] = row.try_get("prefix_digest").map_err(db_error)?;
        Ok(Prefix {
            through: floor,
            authority: Some(row.try_get("authority_id").map_err(db_error)?),
            epoch: row.try_get("last_epoch").map_err(db_error)?,
            digest: digest
                .try_into()
                .map_err(|_| FeedError::CorruptJournalEvent)?,
        })
    })
    .transpose()
}

async fn through_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    through: Sequence,
) -> Result<Option<Prefix>, FeedError> {
    let (floor, head) = journal::bounds(tx, tenant, scope).await?;
    if through < floor || through > head {
        return Ok(None);
    }
    let end = number(through.0)?;
    let Some(prefix) = load_floor(tx, tenant, scope, number(floor.0)?).await? else {
        return Ok(None);
    };
    extend_prefix(tx, tenant, scope, prefix, end).await
}

async fn extend_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    mut prefix: Prefix,
    end: i64,
) -> Result<Option<Prefix>, FeedError> {
    while prefix.through < end {
        let rows = sqlx::query(
            "WITH page AS MATERIALIZED (
                 SELECT sequence,octet_length(payload)::bigint AS size FROM aequora_sync_events
                 WHERE tenant_id=$1 AND scope_id=$2 AND sequence>$3 AND sequence<=$4
                 ORDER BY sequence LIMIT 512
             ), measured AS (
                 SELECT sequence,sum(size) OVER (ORDER BY sequence) AS bytes,
                        row_number() OVER (ORDER BY sequence) AS ordinal FROM page
             )
             SELECT event.sequence,event.authority_id,event.authority_epoch,ledger.operation_kind,
                    pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.jsonb_build_array(
                        event.sequence,event.authority_id,event.authority_epoch,event.event_id,
                        event.operation_id,event.entity_type,event.entity_id,event.entity_version,
                        event.change_kind,event.physical_ms,event.logical_clock,event.clock_node,
                        event.correlation_id,event.caused_by_kind,event.caused_by_id
                    )::text,'UTF8') || pg_catalog.sha256(event.payload)) AS row_digest
             FROM measured
             JOIN aequora_sync_events AS event ON event.tenant_id=$1 AND event.scope_id=$2
                  AND event.sequence=measured.sequence
             LEFT JOIN aequora_applied_operations AS ledger ON ledger.tenant_id=event.tenant_id
                  AND ledger.operation_id=event.operation_id
             WHERE measured.bytes<=8388608 OR measured.ordinal=1 ORDER BY event.sequence",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .bind(prefix.through)
        .bind(end)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_error)?;
        if rows.is_empty() {
            return Ok(None);
        }
        for row in &rows {
            if !prefix.append(row)? {
                return Ok(None);
            }
        }
    }
    Ok(Some(prefix))
}

/// Extends only the hot checkpoint suffix. Missing history leaves the checkpoint eligible
/// to commit without an attestation.
pub(super) async fn checkpoint_digest(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    through: Sequence,
    saved: Option<[u8; 32]>,
) -> Result<Option<[u8; 32]>, FeedError> {
    let cursor = current.cursor;
    let (floor, head) = journal::bounds(tx, current.tenant, current.scope).await?;
    if cursor.sequence < floor || through > head {
        return Ok(None);
    }
    let authority = cursor.authority_id.as_uuid();
    let epoch = number(cursor.authority_epoch.get())?;
    let seed = if let Some(digest) = saved {
        Some(Prefix {
            through: number(cursor.sequence.0)?,
            authority: Some(authority),
            epoch,
            digest,
        })
    } else if cursor.sequence == floor {
        load_floor(tx, current.tenant, current.scope, number(floor.0)?).await?
    } else {
        None
    };
    let Some(mut seed) = seed else {
        return Ok(None);
    };
    if seed.authority.is_some_and(|id| id != authority) || seed.epoch > epoch {
        return Ok(None);
    }
    seed.authority = Some(authority);
    seed.epoch = epoch;
    let prefix = extend_prefix(tx, current.tenant, current.scope, seed, number(through.0)?).await?;
    Ok(prefix
        .filter(|prefix| prefix.epoch == epoch)
        .map(|prefix| prefix.digest))
}

pub(super) async fn digest(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
) -> Result<[u8; 32], FeedError> {
    let cursor = current.cursor;
    retention::lock_scope_floor(tx, current.tenant, current.scope)
        .await
        .map_err(|error| store_error(&error))?;
    let prefix = through_prefix(tx, current.tenant, current.scope, cursor.sequence)
        .await?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
    if prefix
        .authority
        .is_some_and(|id| id != cursor.authority_id.as_uuid())
        || unsigned(prefix.epoch)? > cursor.authority_epoch.get()
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(prefix.digest)
}

/// Called with the scope floor already locked, before publishing the floor and deleting rows.
/// Scopes missing historical evidence remain compactable and ineligible for continuation.
pub(crate) async fn preserve_compacted_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    through: i64,
) -> Result<(), FeedError> {
    let (floor, _) = journal::bounds(tx, tenant, scope).await?;
    if through <= number(floor.0)? {
        return Ok(());
    }
    let Some(prefix) = through_prefix(tx, tenant, scope, Sequence(unsigned(through)?)).await?
    else {
        return Ok(());
    };
    let Some(authority) = prefix.authority else {
        return Ok(());
    };
    sqlx::query(
        "INSERT INTO aequora_feed_compacted_prefixes
         (tenant_id,scope_id,through_sequence,authority_id,last_epoch,prefix_digest)
         VALUES ($1,$2,$3,$4,$5,$6)
         ON CONFLICT (tenant_id,scope_id) DO UPDATE SET through_sequence=EXCLUDED.through_sequence,
              authority_id=EXCLUDED.authority_id,last_epoch=EXCLUDED.last_epoch,prefix_digest=EXCLUDED.prefix_digest",
    )
    .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(prefix.through).bind(authority)
    .bind(prefix.epoch).bind(prefix.digest.as_slice())
    .execute(&mut **tx).await.map_err(db_error)?;
    Ok(())
}
