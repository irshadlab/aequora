use super::{ConsumerRow, db_error, number, unsigned};
use aequora_protocol::{
    ChangeKind,
    feed::{
        BatchLimits, ChangeFeedEvent, EventKind, EventSchemaVersion, FEED_SCHEMA_VERSION,
        FeedBatch, FeedError,
    },
    metadata::Timestamp,
};
use aequora_types::{Sequence, SyncScopeId, TenantId};
use sqlx::{Postgres, Row, Transaction, postgres::PgRow};

pub(super) const MAX_SCAN_EVENTS: usize = 512;
pub(super) const MAX_SCAN_BYTES: usize = 8 * 1024 * 1024;

pub(super) async fn bounds(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<(Sequence, Sequence), FeedError> {
    let (floor, head): (i64,i64) = sqlx::query_as(
        "SELECT COALESCE((SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$2),0),
                COALESCE((SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$2),0)",
    )
    .bind(tenant.as_uuid()).bind(scope.as_uuid())
    .fetch_one(&mut **tx).await.map_err(db_error)?;
    Ok((Sequence(unsigned(floor)?), Sequence(unsigned(head)?)))
}

pub(super) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    current: &ConsumerRow,
    limits: BatchLimits,
    through: Option<Sequence>,
) -> Result<FeedBatch, FeedError> {
    limits.validate()?;
    let (floor, head) = bounds(tx, current.tenant, current.scope).await?;
    if current.cursor.sequence < floor {
        return Err(
            if current.registration.retention
                == aequora_protocol::feed::ConsumerRetentionPolicy::PinJournal
            {
                FeedError::PinnedHistoryLost
            } else {
                FeedError::MissingRecoveryBoundary
            },
        );
    }
    if current.cursor.sequence > head || through.is_some_and(|end| end > head) {
        return Err(FeedError::CursorAheadOfAuthority);
    }
    let mut end = through.unwrap_or(head);
    if current.partition_drain.is_some()
        && let Some(drain) = current.active_drain(super::database_now(tx).await?)
    {
        end = end.min(drain.boundary);
    }
    let limit = limits
        .max_events
        .min(current.registration.batch.max_events)
        .min(MAX_SCAN_EVENTS);
    let max_bytes = limits
        .max_bytes
        .min(current.registration.batch.max_bytes)
        .min(MAX_SCAN_BYTES);
    // Bound the unfiltered prefix in SQL before returning payload bytes to the process.
    let rows = sqlx::query(
        "WITH prefix AS MATERIALIZED (
             SELECT sequence,octet_length(payload)::bigint AS size
             FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence>$3 AND sequence<=$4
             ORDER BY sequence LIMIT $5
         ), measured AS (
             SELECT sequence,sum(size) OVER (ORDER BY sequence) AS cumulative FROM prefix
         )
         SELECT event.*,ledger.operation_kind FROM measured
         JOIN aequora_sync_events AS event ON event.tenant_id=$1 AND event.scope_id=$2
              AND event.sequence=measured.sequence
         LEFT JOIN aequora_applied_operations AS ledger ON ledger.tenant_id=$1
              AND ledger.operation_id=event.operation_id
         WHERE measured.cumulative <= $6::bigint ORDER BY event.sequence",
    )
    .bind(current.tenant.as_uuid()).bind(current.scope.as_uuid())
    .bind(number(current.cursor.sequence.0)?).bind(number(end.0)?)
    .bind(i64::try_from(limit).map_err(|_| FeedError::ArithmeticOverflow)?)
    .bind(i64::try_from(max_bytes).map_err(|_| FeedError::ArithmeticOverflow)?)
    .fetch_all(&mut **tx).await.map_err(db_error)?;
    if rows.is_empty() && current.cursor.sequence < end {
        return Err(FeedError::LimitExceeded("journal scan prefix"));
    }
    let mut scanned = current.cursor.sequence;
    let mut events = Vec::with_capacity(rows.len());
    for row in &rows {
        let event = decode_event(row, current)?;
        if scanned.0.checked_add(1) != Some(event.sequence.0) {
            return Err(FeedError::CorruptJournalEvent);
        }
        scanned = event.sequence;
        events.push(event);
    }
    if through.is_some_and(|expected| expected != scanned) {
        return Err(FeedError::CheckpointConflict);
    }
    super::partitions::build_batch(current, events)
}

pub(super) fn decode_event(
    row: &PgRow,
    consumer: &ConsumerRow,
) -> Result<ChangeFeedEvent, FeedError> {
    decode_scoped_event(row, consumer.tenant, consumer.scope, consumer.cursor)
}

pub(super) fn decode_scoped_event(
    row: &PgRow,
    tenant: TenantId,
    scope: SyncScopeId,
    cursor: aequora_protocol::feed::ConsumerCursor,
) -> Result<ChangeFeedEvent, FeedError> {
    let authority: Option<uuid::Uuid> = row.try_get("authority_id").map_err(db_error)?;
    let epoch: Option<i64> = row.try_get("authority_epoch").map_err(db_error)?;
    if authority != Some(cursor.authority_id.as_uuid())
        || epoch != Some(number(cursor.authority_epoch.get())?)
    {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    let payload = row.try_get("payload").map_err(db_error)?;
    let change = crate::remote_change_from_row(tenant, scope, row, payload)
        .map_err(|_| FeedError::CorruptJournalEvent)?;
    let kind: Option<i32> = row.try_get("operation_kind").map_err(db_error)?;
    let operation_kind = Some(
        u32::try_from(kind.ok_or(FeedError::CorruptJournalEvent)?)
            .map_err(|_| FeedError::CorruptJournalEvent)?,
    );
    let ms = change.timestamp.physical_ms;
    let nanos = u32::try_from(ms.rem_euclid(1_000) * 1_000_000)
        .map_err(|_| FeedError::ArithmeticOverflow)?;
    Ok(ChangeFeedEvent {
        event_id: change.event_id,
        authority_epoch: cursor.authority_epoch,
        sequence: change.sequence,
        tenant_id: tenant,
        entity: change.entity,
        entity_version: change.version,
        event_kind: EventKind::new(match change.change_kind {
            ChangeKind::Upsert => 1,
            ChangeKind::Tombstone => 2,
        })?,
        schema_version: EventSchemaVersion::new(u32::from(FEED_SCHEMA_VERSION))?,
        payload_digest: *blake3::hash(&change.payload).as_bytes(),
        payload: change.payload,
        operation_id: change.operation_id,
        operation_kind,
        correlation_id: change.lineage.correlation_id,
        occurred_at: Timestamp::new(ms.div_euclid(1_000), nanos)
            .map_err(|_| FeedError::CorruptJournalEvent)?,
    })
}
