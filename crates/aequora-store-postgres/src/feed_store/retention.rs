//! Time-bounded feed retention pins shared with authoritative compaction.

use super::{
    PostgresFeedStore, database_now, db_error, encode, journal, lock_consumer, number, unsigned,
};
use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ConsumerCursor, ConsumerId, ConsumerRegistration, ConsumerRetentionPolicy, ConsumerStatus,
    FeedError,
};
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

pub(crate) const MIGRATION_0017: &str = r"
CREATE TABLE aequora_feed_pin_renewals (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers(consumer_id),
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32),
    expires_ms bigint NOT NULL CHECK (expires_ms > 0)
);
";

/// The scope, cursor, and expiry observed when preparing a renewal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct RetentionPinBoundary {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub cursor: ConsumerCursor,
    pub expires_at_unix_ms: u64,
}

/// A proposed extension tied to one independently approved admin operation.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct RetentionPinRenewal {
    pub expected: RetentionPinBoundary,
    pub new_expires_at_unix_ms: u64,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl RetentionPinRenewal {
    /// Builds the target for the reviewed `AdminCommand::ResetConsumer` operation.
    /// The target binds the exact renewal without authorizing a cursor reset.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        let digest = self.digest()?;
        Ok(pin_renewal_target(
            self.expected.tenant,
            self.expected.cursor.consumer_id,
            &digest,
        ))
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.new_expires_at_unix_ms <= self.expected.expires_at_unix_ms
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        Ok(blake3::derive_key(
            "aequora/feed-retention-renewal/v1",
            &encode(self)?,
        ))
    }
}

pub(super) fn pin_renewal_target(
    tenant: TenantId,
    consumer: ConsumerId,
    digest: &[u8],
) -> AdminTarget {
    AdminTarget {
        kind: "consumer-retention-pin-renewal".to_owned(),
        id: format!("{}:{}", consumer.as_uuid(), hex::encode(digest)),
        tenant_id: Some(tenant),
    }
}

impl PostgresFeedStore {
    /// Reads scoped evidence for review without extending a pin.
    pub async fn retention_pin_boundary(
        &self,
        consumer: ConsumerId,
    ) -> Result<RetentionPinBoundary, FeedError> {
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, consumer).await?;
        self.verify_timeline(&current.cursor)?;
        let expires_at_unix_ms = pin_expiry(&mut tx, consumer).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(RetentionPinBoundary {
            tenant: current.tenant,
            scope: current.scope,
            cursor: current.cursor,
            expires_at_unix_ms,
        })
    }

    /// Renews a pin without advancing its cursor. The receipt and extended expiry commit
    /// together. Exact retries return the recorded expiry and cannot extend it again.
    pub async fn renew_retention_pin(
        &self,
        review: &RetentionPinRenewal,
    ) -> Result<u64, FeedError> {
        let digest = review.digest()?;
        let admin = review.admin_operation_id.as_uuid();
        let expected = review.expected;
        let id = expected.cursor.consumer_id;
        let mut tx = self.transaction().await?;
        let current = lock_consumer(&mut tx, id).await?;
        let receipt: Option<(uuid::Uuid, Vec<u8>, i64)> = sqlx::query_as(
            "SELECT consumer_id,review_digest,expires_ms FROM aequora_feed_pin_renewals WHERE admin_operation_id=$1",
        ).bind(admin).fetch_optional(&mut *tx).await.map_err(db_error)?;
        if let Some((consumer, saved, expires)) = receipt {
            if consumer != id.as_uuid() || saved != digest {
                return Err(FeedError::ResetNotAuthorized);
            }
            return unsigned(expires);
        }
        self.verify_timeline(&current.cursor)?;
        if current.tenant != expected.tenant
            || current.scope != expected.scope
            || current.cursor != expected.cursor
            || pin_expiry(&mut tx, id).await? != expected.expires_at_unix_ms
        {
            return Err(FeedError::CheckpointConflict);
        }
        if current.registration.retention != ConsumerRetentionPolicy::PinJournal
            || current.registration.status == ConsumerStatus::Disabled
        {
            return Err(FeedError::InvalidStatusTransition);
        }
        super::recovery::verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        lock_scope_floor(&mut tx, current.tenant, current.scope)
            .await
            .map_err(|error| super::store_error(&error))?;
        let (floor, head) = journal::bounds(&mut tx, current.tenant, current.scope).await?;
        if current.cursor.sequence < floor {
            return Err(FeedError::PinnedHistoryLost);
        }
        if current.cursor.sequence > head {
            return Err(FeedError::CursorAheadOfAuthority);
        }
        let now = database_now(&mut tx).await?;
        let latest = now
            .checked_add(pin_age(&current.registration)?)
            .ok_or(FeedError::ArithmeticOverflow)?;
        let expiry = review.new_expires_at_unix_ms;
        if expiry <= now || expiry > latest {
            return Err(FeedError::LimitExceeded("reviewed retention pin expiry"));
        }
        sqlx::query("UPDATE aequora_feed_retention_pins SET expires_ms=$2 WHERE consumer_id=$1")
            .bind(id.as_uuid())
            .bind(number(expiry)?)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        sqlx::query("INSERT INTO aequora_feed_pin_renewals (admin_operation_id,consumer_id,review_digest,expires_ms) VALUES ($1,$2,$3,$4)")
            .bind(admin).bind(id.as_uuid()).bind(digest.as_slice()).bind(number(expiry)?)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(expiry)
    }
}

pub(super) async fn pin_expiry(
    tx: &mut Transaction<'_, Postgres>,
    id: ConsumerId,
) -> Result<u64, FeedError> {
    let expires = sqlx::query_scalar(
        "SELECT expires_ms FROM aequora_feed_retention_pins WHERE consumer_id=$1",
    )
    .bind(id.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(FeedError::InvalidRegistration("retention pin missing"))?;
    unsigned(expires)
}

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
    let deadline = database_now(tx)
        .await?
        .checked_add(pin_age(registration)?)
        .ok_or(FeedError::ArithmeticOverflow)?;
    insert_pin_deadline(tx, registration.consumer_id, deadline).await
}

pub(super) async fn insert_pin_deadline(
    tx: &mut Transaction<'_, Postgres>,
    consumer: ConsumerId,
    deadline: u64,
) -> Result<(), FeedError> {
    sqlx::query("INSERT INTO aequora_feed_retention_pins (consumer_id,expires_ms) VALUES ($1,$2)")
        .bind(consumer.as_uuid())
        .bind(number(deadline)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

fn pin_age(registration: &ConsumerRegistration) -> Result<u64, FeedError> {
    registration
        .max_retention_pin_age_ms
        .filter(|age| *age > 0)
        .ok_or(FeedError::InvalidRegistration("retention pin age"))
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
