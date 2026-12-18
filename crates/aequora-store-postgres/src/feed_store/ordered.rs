//! A single transactional projection cursor over explicitly selected scope journals.

use aequora_adapter_sdk::object::ObjectStore;
use aequora_protocol::feed::{
    ChangeFeedEvent, ConsumerBootstrapMode, ConsumerCursor, ConsumerId, ConsumerOrderingPolicy,
    ConsumerRegistration, ConsumerRetentionPolicy, ConsumerStorageSurface, DeliveryMode, FeedError,
    FeedVisibility,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use sqlx::{Postgres, Row, Transaction, types::Uuid};
use std::collections::BTreeMap;

use super::ordered_broker::{OrderedBrokerMapper, stage_ordered_publications};
use super::{
    PostgresFeedStore, VerifiedOrderedArchive, database_now, db_error, encode, journal, number,
    require_active, unsigned, verify_registration, verify_scope_access,
};

pub(crate) const MIGRATION_0033: &str = r"
ALTER TABLE aequora_sync_events ADD COLUMN feed_order bigint CHECK (feed_order > 0);
CREATE TABLE aequora_feed_order_heads (
    tenant_id uuid NOT NULL, authority_id uuid NOT NULL, authority_epoch bigint NOT NULL,
    head bigint NOT NULL CHECK (head > 0),
    PRIMARY KEY (tenant_id,authority_id,authority_epoch)
);
CREATE FUNCTION aequora_assign_feed_order() RETURNS trigger LANGUAGE plpgsql
SET search_path FROM CURRENT AS $$
DECLARE next_order bigint;
BEGIN
    IF NEW.authority_id IS NULL OR NEW.authority_epoch IS NULL
       OR NEW.authority_id = '00000000-0000-0000-0000-000000000000' THEN
        RETURN NULL;
    END IF;
    INSERT INTO aequora_feed_order_heads VALUES (NEW.tenant_id,NEW.authority_id,NEW.authority_epoch,1)
    ON CONFLICT (tenant_id,authority_id,authority_epoch) DO UPDATE
    SET head=aequora_feed_order_heads.head+1 RETURNING head INTO next_order;
    UPDATE aequora_sync_events SET feed_order=next_order
    WHERE tenant_id=NEW.tenant_id AND scope_id=NEW.scope_id AND sequence=NEW.sequence;
    IF NOT FOUND THEN RAISE EXCEPTION 'ordered feed journal row unavailable'; END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER aequora_feed_order_at_commit AFTER INSERT ON aequora_sync_events
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION aequora_assign_feed_order();
CREATE INDEX aequora_feed_order_by_scope ON aequora_sync_events
    (tenant_id,authority_id,authority_epoch,scope_id,feed_order) WHERE feed_order IS NOT NULL;
CREATE TABLE aequora_ordered_feed_consumers (
    consumer_id uuid PRIMARY KEY, tenant_id uuid NOT NULL,
    authority_id uuid NOT NULL, authority_epoch bigint NOT NULL,
    offset_order bigint NOT NULL CHECK (offset_order >= 0),
    registration bytea NOT NULL CHECK (octet_length(registration) <= 262144)
);
CREATE TABLE aequora_ordered_feed_scopes (
    consumer_id uuid NOT NULL REFERENCES aequora_ordered_feed_consumers,
    scope_id uuid NOT NULL, offset_sequence bigint NOT NULL CHECK (offset_sequence >= 0),
    PRIMARY KEY (consumer_id,scope_id)
);
";

pub(crate) const MIGRATION_0034: &str = r"
ALTER TABLE aequora_journal_floors
    ADD COLUMN ordered_authority_id uuid,
    ADD COLUMN ordered_epoch bigint CHECK (ordered_epoch > 0),
    ADD COLUMN ordered_position bigint CHECK (ordered_position > 0),
    ADD CHECK (num_nonnulls(ordered_authority_id,ordered_epoch,ordered_position) IN (0,3));
";

/// One event in authority commit order, with its original scope and scope sequence intact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrderedScopeEvent {
    pub position: Sequence,
    pub scope: SyncScopeId,
    pub event: ChangeFeedEvent,
}

/// Trusted scope-to-archive routing and total object byte budget for one poll.
pub struct OrderedArchiveLookup<'a> {
    pub sources: &'a [(SyncScopeId, ConsumerStorageSurface)],
    pub objects: &'a dyn ObjectStore,
    pub max_bytes: u64,
}

/// Explicit starting position in one authority timeline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OrderedHistoryBoundary {
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub after: Sequence,
}

/// Applies bounded internal projection work using the checkpoint transaction.
#[async_trait]
pub trait PostgresOrderedScopeProjection: Send + Sync {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[OrderedScopeEvent],
    ) -> Result<(), FeedError>;
}

pub(super) enum OrderedEffect<'a> {
    Projection(&'a dyn PostgresOrderedScopeProjection),
    Broker(&'a OrderedBrokerMapper<'a>),
}

impl PostgresFeedStore {
    /// Starts an internal ordered projection at the current committed heads of two to 64 scopes.
    /// The registration must explicitly authorize current-only delivery.
    pub async fn register_ordered_scopes(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scopes: &[SyncScopeId],
    ) -> Result<Sequence, FeedError> {
        self.register_ordered_at(registration, tenant, scopes, None, None)
            .await
    }

    /// Starts ordered replay after a position in the current authority epoch.
    ///
    /// Every compacted scope must prove its floor is at or before the requested position.
    /// The remaining journal must be complete and numbered in that epoch.
    /// A nonzero position requires explicit permission to omit the preceding history.
    pub async fn register_ordered_scopes_from(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scopes: &[SyncScopeId],
        boundary: OrderedHistoryBoundary,
    ) -> Result<Sequence, FeedError> {
        if boundary.authority_id != self.authority.authority_id
            || boundary.authority_epoch != self.authority.epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        self.register_ordered_at(registration, tenant, scopes, Some(boundary.after), None)
            .await
    }

    pub(super) async fn register_ordered_at(
        &self,
        registration: &ConsumerRegistration,
        tenant: TenantId,
        scopes: &[SyncScopeId],
        after: Option<Sequence>,
        destination: Option<&str>,
    ) -> Result<Sequence, FeedError> {
        if !(2..=64).contains(&scopes.len())
            || scopes
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != scopes.len()
        {
            return Err(FeedError::InvalidPartitioning);
        }
        if registration.ordering != ConsumerOrderingPolicy::Global
            || registration.retention != ConsumerRetentionPolicy::BestEffort
        {
            return Err(FeedError::OrderingViolation);
        }
        match after {
            None if registration.bootstrap == ConsumerBootstrapMode::CurrentOnly
                && registration.authorization.can_skip_history => {}
            Some(after)
                if registration.bootstrap == ConsumerBootstrapMode::FromBeginning
                    && registration.authorization.can_historical_replay
                    && (after == Sequence(0) || registration.authorization.can_skip_history) => {}
            None => return Err(FeedError::OrderingViolation),
            Some(_) => return Err(FeedError::ReplayDenied),
        }
        verify_ordered_registration(registration, tenant, scopes, destination.is_some())?;
        let mut tx = self.transaction().await?;
        let authority = self.authority.authority_id.as_uuid();
        let epoch = number(self.authority.epoch.get())?;
        let head: i64 = sqlx::query_scalar(
            "SELECT COALESCE((SELECT head FROM aequora_feed_order_heads
             WHERE tenant_id=$1 AND authority_id=$2 AND authority_epoch=$3),0)",
        )
        .bind(tenant.as_uuid())
        .bind(authority)
        .bind(epoch)
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        let position = after.map_or(Ok(head), |position| number(position.0))?;
        if position > head {
            return Err(FeedError::CursorAheadOfAuthority);
        }
        let id = registration.consumer_id.as_uuid();
        let inserted = sqlx::query(
            "INSERT INTO aequora_ordered_feed_consumers VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(tenant.as_uuid())
        .bind(authority)
        .bind(epoch)
        .bind(position)
        .bind(encode(registration)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if inserted.rows_affected() != 1 {
            return Err(FeedError::ConsumerIdentityReused);
        }
        if let Some(destination) = destination {
            sqlx::query("INSERT INTO aequora_ordered_broker_routes VALUES ($1,$2)")
                .bind(id)
                .bind(destination)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        let cursor = ConsumerCursor {
            consumer_id: registration.consumer_id,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            sequence: Sequence(unsigned(position)?),
        };
        for &scope in scopes {
            let scope_offset = if after.is_some() {
                historical_scope_offset(&mut tx, tenant, scope, cursor).await?
            } else {
                number(journal::bounds(&mut tx, tenant, scope).await?.1.0)?
            };
            sqlx::query("INSERT INTO aequora_ordered_feed_scopes VALUES ($1,$2,$3)")
                .bind(id)
                .bind(scope.as_uuid())
                .bind(scope_offset)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(Sequence(unsigned(position)?))
    }

    /// Reads the durable ordered position for retry after an ambiguous projection response.
    pub async fn ordered_scope_position(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
    ) -> Result<Option<Sequence>, FeedError> {
        let saved: Option<i64> = sqlx::query_scalar(
            "SELECT offset_order FROM aequora_ordered_feed_consumers
             WHERE consumer_id=$1 AND tenant_id=$2 AND authority_id=$3 AND authority_epoch=$4",
        )
        .bind(consumer.as_uuid())
        .bind(tenant.as_uuid())
        .bind(self.authority.authority_id.as_uuid())
        .bind(number(self.authority.epoch.get())?)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_error)?;
        saved
            .map(|position| unsigned(position).map(Sequence))
            .transpose()
    }

    /// Applies one bounded ordered prefix and commits its offsets with the projection.
    /// Supply the last returned position as the expected cursor. A stale cursor fails closed.
    pub async fn project_ordered_scopes(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        projection: &dyn PostgresOrderedScopeProjection,
    ) -> Result<Sequence, FeedError> {
        self.project_ordered_scopes_with_archives(tenant, consumer, expected, &[], projection)
            .await
    }

    /// Discovers one committed archive fragment for each lagging scope, then checkpoints a merge.
    /// Object reads occur before the checkpoint transaction. Concurrent cursor or floor changes
    /// can require another poll.
    pub async fn project_ordered_scopes_from_archives(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        lookup: OrderedArchiveLookup<'_>,
        projection: &dyn PostgresOrderedScopeProjection,
    ) -> Result<Sequence, FeedError> {
        let archives = self
            .load_ordered_archives(tenant, consumer, expected, lookup)
            .await?;
        self.project_ordered_scopes_with_archives(tenant, consumer, expected, &archives, projection)
            .await
    }

    pub(super) async fn load_ordered_archives(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        lookup: OrderedArchiveLookup<'_>,
    ) -> Result<Vec<VerifiedOrderedArchive>, FeedError> {
        if lookup.sources.len() > 64 {
            return Err(FeedError::LimitExceeded("ordered archive sources"));
        }
        let sources: BTreeMap<_, _> = lookup
            .sources
            .iter()
            .map(|(scope, surface)| (*scope, surface))
            .collect();
        if sources.len() != lookup.sources.len() {
            return Err(FeedError::InvalidPartitioning);
        }
        let rows: Vec<(i64, Uuid, i64, Option<i64>)> = sqlx::query_as(
            "SELECT c.offset_order,s.scope_id,s.offset_sequence,f.minimum_cursor
             FROM aequora_ordered_feed_consumers c
             JOIN aequora_ordered_feed_scopes s USING (consumer_id)
             LEFT JOIN aequora_journal_floors f ON f.tenant_id=c.tenant_id AND f.scope_id=s.scope_id
             WHERE c.consumer_id=$1 AND c.tenant_id=$2 AND c.authority_id=$3
               AND c.authority_epoch=$4 ORDER BY s.scope_id",
        )
        .bind(consumer.as_uuid())
        .bind(tenant.as_uuid())
        .bind(self.authority.authority_id.as_uuid())
        .bind(number(self.authority.epoch.get())?)
        .fetch_all(&self.pool)
        .await
        .map_err(db_error)?;
        let Some(first) = rows.first() else {
            return Err(FeedError::MissingRecoveryBoundary);
        };
        if first.0 != number(expected.0)? {
            return Err(FeedError::CheckpointConflict);
        }
        let mut remaining_bytes = lookup.max_bytes;
        let mut archives = Vec::new();
        for (_, scope, offset, floor) in rows {
            if floor.is_some_and(|floor| floor > offset) {
                let scope = SyncScopeId::from_uuid(scope);
                let surface = sources
                    .get(&scope)
                    .ok_or(FeedError::MissingRecoveryBoundary)?;
                archives.push(
                    self.discover_ordered_archive(
                        tenant,
                        scope,
                        Sequence(unsigned(offset)?),
                        surface,
                        lookup.objects,
                        &mut remaining_bytes,
                    )
                    .await?,
                );
            }
        }
        Ok(archives)
    }

    /// Merges verified archive fragments and live journal rows into one checkpoint.
    /// Supply a fragment covering the next unread event for each scope below its retention floor.
    /// Another poll may require the next fragment for a scope if its archived prefix spans objects.
    pub async fn project_ordered_scopes_with_archives(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        archives: &[VerifiedOrderedArchive],
        projection: &dyn PostgresOrderedScopeProjection,
    ) -> Result<Sequence, FeedError> {
        self.checkpoint_ordered_scopes(
            tenant,
            consumer,
            expected,
            archives,
            OrderedEffect::Projection(projection),
        )
        .await
    }

    pub(super) async fn checkpoint_ordered_scopes(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        expected: Sequence,
        archives: &[VerifiedOrderedArchive],
        effect: OrderedEffect<'_>,
    ) -> Result<Sequence, FeedError> {
        if archives.len() > 64 {
            return Err(FeedError::LimitExceeded("ordered archive fragments"));
        }
        let mut tx = self.transaction().await?;
        let started = database_now(&mut tx).await?;
        let id = consumer.as_uuid();
        let authority = self.authority.authority_id.as_uuid();
        let epoch = number(self.authority.epoch.get())?;
        let after = number(expected.0)?;
        let row = sqlx::query(
            "SELECT * FROM aequora_ordered_feed_consumers
             WHERE consumer_id=$1 AND tenant_id=$2 FOR UPDATE",
        )
        .bind(id)
        .bind(tenant.as_uuid())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::UnknownConsumer)?;
        if row.try_get::<Uuid, _>("authority_id").map_err(db_error)? != authority
            || row.try_get::<i64, _>("authority_epoch").map_err(db_error)? != epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        if row.try_get::<i64, _>("offset_order").map_err(db_error)? != after {
            return Err(FeedError::CheckpointConflict);
        }
        let registration: ConsumerRegistration =
            postcard::from_bytes(row.try_get("registration").map_err(db_error)?)
                .map_err(|_| FeedError::CorruptJournalEvent)?;
        require_active(registration.status)?;
        if (registration.delivery_mode == DeliveryMode::BrokerPublication)
            != matches!(effect, OrderedEffect::Broker(_))
        {
            return Err(FeedError::VisibilityDenied);
        }
        let cursor = ConsumerCursor {
            consumer_id: consumer,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            sequence: expected,
        };
        let (next, offsets, events) =
            read_prefix(&mut tx, tenant, cursor, &registration, archives).await?;
        if !events.is_empty() {
            match effect {
                OrderedEffect::Projection(projection) => projection.apply(&mut tx, &events).await?,
                OrderedEffect::Broker(mapper) => {
                    stage_ordered_publications(&mut tx, cursor, &registration, &events, mapper)
                        .await?;
                }
            }
        }
        if database_now(&mut tx).await?.saturating_sub(started)
            > registration.batch.max_processing_ms
        {
            return Err(FeedError::LimitExceeded(
                "ordered projection processing time",
            ));
        }
        for (scope, sequence) in offsets {
            sqlx::query("UPDATE aequora_ordered_feed_scopes SET offset_sequence=$3 WHERE consumer_id=$1 AND scope_id=$2")
                .bind(id).bind(scope).bind(number(sequence.0)?)
                .execute(&mut *tx).await.map_err(db_error)?;
        }
        if next != expected {
            sqlx::query(
                "UPDATE aequora_ordered_feed_consumers SET offset_order=$2 WHERE consumer_id=$1",
            )
            .bind(id)
            .bind(number(next.0)?)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(next)
    }
}

fn verify_ordered_registration(
    registration: &ConsumerRegistration,
    tenant: TenantId,
    scopes: &[SyncScopeId],
    broker: bool,
) -> Result<(), FeedError> {
    if broker {
        registration.validate()?;
        if registration.delivery_mode != DeliveryMode::BrokerPublication
            || registration.visibility == FeedVisibility::InternalOnly
        {
            return Err(FeedError::VisibilityDenied);
        }
        for &scope in scopes {
            verify_scope_access(registration, tenant, scope)?;
        }
    } else {
        for &scope in scopes {
            verify_registration(registration, tenant, scope)?;
        }
    }
    require_active(registration.status)
}

async fn historical_scope_offset(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    cursor: ConsumerCursor,
) -> Result<i64, FeedError> {
    let (floor, head) = journal::bounds(tx, tenant, scope).await?;
    let position = number(cursor.sequence.0)?;
    let authority = cursor.authority_id.as_uuid();
    let epoch = number(cursor.authority_epoch.get())?;
    let floor_value = number(floor.0)?;
    if floor.0 != 0 {
        let precedes: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM aequora_journal_floors
             WHERE tenant_id=$1 AND scope_id=$2 AND minimum_cursor=$3
               AND ordered_authority_id=$4 AND ordered_epoch=$5 AND ordered_position<=$6)",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .bind(floor_value)
        .bind(authority)
        .bind(epoch)
        .bind(position)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if !precedes {
            return Err(FeedError::MissingRecoveryBoundary);
        }
    }
    let (captured, offset): (i64, Option<i64>) = sqlx::query_as(
        "SELECT count(*),max(sequence) FILTER (WHERE feed_order<=$5)
         FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND authority_id=$3
           AND authority_epoch=$4 AND feed_order IS NOT NULL AND sequence>$6",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(authority)
    .bind(epoch)
    .bind(position)
    .bind(floor_value)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if Some(unsigned(captured)?) != head.0.checked_sub(floor.0) {
        return Err(FeedError::MissingRecoveryBoundary);
    }
    Ok(offset.unwrap_or(floor_value))
}

struct ArchiveWindow<'a> {
    offsets: BTreeMap<Uuid, Sequence>,
    events: Vec<&'a OrderedScopeEvent>,
    through: i64,
}

async fn archive_window<'a>(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    cursor: ConsumerCursor,
    archives: &'a [VerifiedOrderedArchive],
) -> Result<ArchiveWindow<'a>, FeedError> {
    let scopes: Vec<(Uuid, i64, i64)> = sqlx::query_as(
        "SELECT s.scope_id,s.offset_sequence,COALESCE(f.minimum_cursor,0)
         FROM aequora_ordered_feed_scopes s LEFT JOIN aequora_journal_floors f
         ON f.tenant_id=$2 AND f.scope_id=s.scope_id WHERE s.consumer_id=$1",
    )
    .bind(cursor.consumer_id.as_uuid())
    .bind(tenant.as_uuid())
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    let mut result = ArchiveWindow {
        offsets: BTreeMap::new(),
        events: Vec::new(),
        through: i64::MAX,
    };
    for (scope, offset, floor) in scopes {
        let offset = Sequence(unsigned(offset)?);
        let floor = Sequence(unsigned(floor)?);
        result.offsets.insert(scope, offset);
        if offset >= floor {
            continue;
        }
        let archive = archives
            .iter()
            .find(|archive| archive.covers(tenant, SyncScopeId::from_uuid(scope), cursor, offset))
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        archive.confirm_receipt(tx).await?;
        let mut seen = offset;
        let mut last = None;
        for entry in archive
            .events
            .iter()
            .filter(|entry| entry.event.sequence > offset && entry.event.sequence <= floor)
        {
            if seen.0.checked_add(1) != Some(entry.event.sequence.0)
                || entry.position <= cursor.sequence
            {
                return Err(FeedError::MissingRecoveryBoundary);
            }
            seen = entry.event.sequence;
            last = Some(entry.position);
            result.events.push(entry);
        }
        // Stop before any scope could have an earlier event in an unprovided fragment.
        if seen < floor {
            result.through = result
                .through
                .min(number(last.ok_or(FeedError::MissingRecoveryBoundary)?.0)?);
        }
    }
    Ok(result)
}

async fn read_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    cursor: ConsumerCursor,
    registration: &ConsumerRegistration,
    archives: &[VerifiedOrderedArchive],
) -> Result<(Sequence, BTreeMap<Uuid, Sequence>, Vec<OrderedScopeEvent>), FeedError> {
    let mut window = archive_window(tx, tenant, cursor, archives).await?;
    let hot = read_live_prefix(tx, tenant, cursor, registration, window.through).await?;
    if let Some(last) = hot.last() {
        // A bounded hot scan may have omitted later journal entries.
        window.through = window.through.min(number(last.position.0)?);
    }
    window
        .events
        .retain(|entry| i64::try_from(entry.position.0).is_ok_and(|pos| pos <= window.through));
    window.events.extend(&hot);
    window.events.sort_unstable_by_key(|entry| entry.position);
    let mut next = cursor.sequence;
    let mut offsets = BTreeMap::new();
    let mut events = Vec::new();
    let mut bytes = 0usize;
    for entry in window
        .events
        .into_iter()
        .take(registration.batch.max_events.min(journal::MAX_SCAN_EVENTS))
    {
        bytes = bytes
            .checked_add(entry.event.payload.len())
            .ok_or(FeedError::ArithmeticOverflow)?;
        if bytes > registration.batch.max_bytes.min(journal::MAX_SCAN_BYTES) {
            if next == cursor.sequence {
                return Err(FeedError::LimitExceeded("ordered journal prefix"));
            }
            break;
        }
        let scope = entry.scope.as_uuid();
        let previous = offsets
            .get(&scope)
            .or_else(|| window.offsets.get(&scope))
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if previous.0.checked_add(1) != Some(entry.event.sequence.0) || entry.position <= next {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        next = entry.position;
        offsets.insert(scope, entry.event.sequence);
        if registration
            .filter
            .matches(&entry.event, &registration.authorization)
        {
            events.push(entry.clone());
        }
    }
    Ok((next, offsets, events))
}

async fn read_live_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    cursor: ConsumerCursor,
    registration: &ConsumerRegistration,
    through: i64,
) -> Result<Vec<OrderedScopeEvent>, FeedError> {
    let id = cursor.consumer_id.as_uuid();
    let rows = sqlx::query(
        "WITH prefix AS MATERIALIZED (
            SELECT e.scope_id,e.sequence,e.feed_order,e.size
            FROM aequora_ordered_feed_scopes s CROSS JOIN LATERAL (
                SELECT scope_id,sequence,feed_order,octet_length(payload)::bigint AS size
                FROM aequora_sync_events WHERE tenant_id=$2 AND authority_id=$3 AND authority_epoch=$4
                 AND scope_id=s.scope_id AND feed_order>$5 AND feed_order<=$8
                ORDER BY feed_order LIMIT $6
            ) e WHERE s.consumer_id=$1 ORDER BY e.feed_order LIMIT $6
         ), measured AS (
            SELECT *,sum(size) OVER (ORDER BY feed_order) AS bytes FROM prefix
         )
         SELECT event.*,ledger.operation_kind,measured.bytes <= $7::bigint AS fits
         FROM measured JOIN aequora_sync_events event ON event.tenant_id=$2
           AND event.scope_id=measured.scope_id AND event.sequence=measured.sequence
         LEFT JOIN aequora_applied_operations ledger ON ledger.tenant_id=$2 AND ledger.operation_id=event.operation_id
         WHERE measured.bytes <= $7 OR measured.feed_order=(SELECT min(feed_order) FROM prefix)
         ORDER BY measured.feed_order",
    ).bind(id).bind(tenant.as_uuid()).bind(cursor.authority_id.as_uuid())
        .bind(number(cursor.authority_epoch.get())?).bind(number(cursor.sequence.0)?)
        .bind(i64::try_from(registration.batch.max_events.min(journal::MAX_SCAN_EVENTS)).map_err(|_| FeedError::ArithmeticOverflow)?)
        .bind(i64::try_from(registration.batch.max_bytes.min(journal::MAX_SCAN_BYTES)).map_err(|_| FeedError::ArithmeticOverflow)?)
        .bind(through)
        .fetch_all(&mut **tx).await.map_err(db_error)?;
    rows.iter()
        .map(|row| {
            if !row.try_get::<bool, _>("fits").map_err(db_error)? {
                return Err(FeedError::LimitExceeded("ordered journal prefix"));
            }
            let scope = SyncScopeId::from_uuid(row.try_get("scope_id").map_err(db_error)?);
            Ok(OrderedScopeEvent {
                position: Sequence(unsigned(row.try_get("feed_order").map_err(db_error)?)?),
                scope,
                event: journal::decode_scoped_event(row, tenant, scope, cursor)?,
            })
        })
        .collect()
}
