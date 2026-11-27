//! Time-bounded feed retention pins shared with authoritative compaction.

use super::{database_now, db_error, number};
use aequora_protocol::feed::{ConsumerRegistration, FeedError};
use aequora_store::StoreError;
use aequora_types::{SyncScopeId, TenantId};
use sqlx::{Postgres, Transaction};

pub(crate) const MIGRATION_0013: &str = r"
CREATE TABLE aequora_feed_retention_pins (
    consumer_id uuid PRIMARY KEY REFERENCES aequora_feed_consumers(consumer_id),
    expires_ms bigint NOT NULL CHECK (expires_ms > 0)
);
CREATE INDEX aequora_feed_consumer_scope_idx
    ON aequora_feed_consumers (tenant_id,scope_id,consumer_id);
";

/// Pin registration and compaction serialize on the same floor row. Under repeatable
/// read, a concurrent floor update causes registration to retry with a fresh snapshot.
pub(crate) async fn lock_scope_floor(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO aequora_journal_floors (tenant_id,scope_id,minimum_cursor)
         VALUES ($1,$2,0) ON CONFLICT DO NOTHING",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .execute(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    sqlx::query(
        "SELECT minimum_cursor FROM aequora_journal_floors
         WHERE tenant_id=$1 AND scope_id=$2 FOR UPDATE",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    Ok(())
}

pub(super) async fn insert_pin(
    tx: &mut Transaction<'_, Postgres>,
    registration: &ConsumerRegistration,
) -> Result<(), FeedError> {
    let age = registration
        .max_retention_pin_age_ms
        .filter(|age| *age > 0)
        .ok_or(FeedError::InvalidRegistration("retention pin age"))?;
    let deadline = database_now(tx)
        .await?
        .checked_add(age)
        .ok_or(FeedError::ArithmeticOverflow)?;
    sqlx::query("INSERT INTO aequora_feed_retention_pins (consumer_id,expires_ms) VALUES ($1,$2)")
        .bind(registration.consumer_id.as_uuid())
        .bind(number(deadline)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

pub(crate) async fn minimum_pinning_cursor(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    now_ms: i64,
) -> Result<Option<i64>, StoreError> {
    sqlx::query_scalar(
        "SELECT MIN(consumer.offset_sequence) FROM aequora_feed_consumers AS consumer
         JOIN aequora_feed_retention_pins AS pin USING (consumer_id)
         WHERE consumer.tenant_id=$1 AND consumer.scope_id=$2 AND pin.expires_ms>$3",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(now_ms)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::postgres_error)
}
