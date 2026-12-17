//! Unordered cross-scope delivery through independently checkpointed scope members.

use aequora_protocol::feed::{
    ConsumerCursor, ConsumerGroupId, ConsumerId, ConsumerOrderingPolicy, ConsumerRegistration,
    FeedError,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use sqlx::Row;
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{PostgresFeedStore, db_error, require_active, unsigned, verify_registration};

pub(crate) const MIGRATION_0028: &str = r"
CREATE TABLE aequora_feed_scope_groups (
    group_id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL
);
CREATE TABLE aequora_feed_scope_group_members (
    group_id uuid NOT NULL REFERENCES aequora_feed_scope_groups(group_id),
    scope_id uuid NOT NULL,
    consumer_id uuid NOT NULL UNIQUE REFERENCES aequora_feed_consumers(consumer_id),
    PRIMARY KEY (group_id,scope_id)
);
";

const MAX_SCOPE_MEMBERS: usize = 64;

/// Permanent binding of one member cursor to a sync scope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresFeedScopeMember {
    pub scope_id: SyncScopeId,
    pub consumer_id: ConsumerId,
}

/// The scope and independent cursor observed for a group member.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresFeedScopeCursor {
    pub scope_id: SyncScopeId,
    pub cursor: ConsumerCursor,
}

impl PostgresFeedStore {
    /// Registers an immutable set of scope workers for a single tenant in one transaction.
    /// Each member runs the standard claim, scan and checkpoint APIs with its own consumer ID.
    pub async fn register_scope_group(
        &self,
        template: &ConsumerRegistration,
        tenant: TenantId,
        members: &[PostgresFeedScopeMember],
    ) -> Result<Vec<PostgresFeedScopeCursor>, FeedError> {
        if template.ordering != ConsumerOrderingPolicy::Unordered {
            return Err(FeedError::OrderingViolation);
        }
        if !(2..=MAX_SCOPE_MEMBERS).contains(&members.len())
            || members.len() > template.batch.max_concurrency
            || members.first().map(|member| member.consumer_id) != Some(template.consumer_id)
            || template.group_id.as_uuid().is_nil()
        {
            return Err(FeedError::InvalidPartitioning);
        }
        let mut scopes = BTreeSet::new();
        let mut consumers = BTreeSet::new();
        for member in members {
            verify_registration(template, tenant, member.scope_id)?;
            if member.consumer_id.as_uuid().is_nil()
                || !scopes.insert(member.scope_id)
                || !consumers.insert(member.consumer_id)
            {
                return Err(FeedError::InvalidPartitioning);
            }
        }
        require_active(template.status)?;
        let mut tx = self.transaction().await?;
        let created = sqlx::query(
            "INSERT INTO aequora_feed_scope_groups (group_id,tenant_id) VALUES ($1,$2)
             ON CONFLICT DO NOTHING",
        )
        .bind(template.group_id.as_uuid())
        .bind(tenant.as_uuid())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if created.rows_affected() != 1 {
            return Err(FeedError::ConsumerIdentityReused);
        }

        // Acquire retention floor locks in scope order when a pinned registration needs them.
        let mut ordered = members.to_vec();
        ordered.sort_unstable_by_key(|member| member.scope_id);
        let mut cursors = Vec::with_capacity(members.len());
        for member in ordered {
            let mut registration = template.clone();
            registration.consumer_id = member.consumer_id;
            let cursor = self
                .register_in_transaction(&mut tx, &registration, tenant, member.scope_id)
                .await?;
            sqlx::query(
                "INSERT INTO aequora_feed_scope_group_members (group_id,scope_id,consumer_id)
                 VALUES ($1,$2,$3)",
            )
            .bind(template.group_id.as_uuid())
            .bind(member.scope_id.as_uuid())
            .bind(member.consumer_id.as_uuid())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            cursors.push(PostgresFeedScopeCursor {
                scope_id: member.scope_id,
                cursor,
            });
        }
        tx.commit().await.map_err(db_error)?;
        Ok(cursors)
    }

    /// Reads the tenant's persisted scope bindings and offsets in scope order.
    /// The returned offsets belong to separate journals and are independently resumable.
    pub async fn scope_group_cursors(
        &self,
        tenant: TenantId,
        group: ConsumerGroupId,
    ) -> Result<Option<Vec<PostgresFeedScopeCursor>>, FeedError> {
        let rows = sqlx::query(
            "SELECT member.scope_id AS bound_scope, consumer.consumer_id, consumer.tenant_id,
                    consumer.scope_id, consumer.authority_id, consumer.authority_epoch,
                    consumer.offset_sequence
             FROM aequora_feed_scope_groups AS scope_group
             JOIN aequora_feed_scope_group_members AS member ON member.group_id=scope_group.group_id
             JOIN aequora_feed_consumers AS consumer ON consumer.consumer_id=member.consumer_id
             WHERE scope_group.group_id=$1 AND scope_group.tenant_id=$2
             ORDER BY member.scope_id LIMIT $3",
        )
        .bind(group.as_uuid())
        .bind(tenant.as_uuid())
        .bind(i64::try_from(MAX_SCOPE_MEMBERS + 1).map_err(|_| FeedError::ArithmeticOverflow)?)
        .fetch_all(&self.pool)
        .await
        .map_err(db_error)?;
        if rows.is_empty() {
            return Ok(None);
        }
        if !(2..=MAX_SCOPE_MEMBERS).contains(&rows.len()) {
            return Err(FeedError::InvalidPartitioning);
        }
        let mut cursors = Vec::with_capacity(rows.len());
        for row in rows {
            let scope: Uuid = row.try_get("bound_scope").map_err(db_error)?;
            if row.try_get::<Uuid, _>("tenant_id").map_err(db_error)? != tenant.as_uuid()
                || row.try_get::<Uuid, _>("scope_id").map_err(db_error)? != scope
            {
                return Err(FeedError::InvalidPartitioning);
            }
            cursors.push(PostgresFeedScopeCursor {
                scope_id: SyncScopeId::from_uuid(scope),
                cursor: ConsumerCursor {
                    consumer_id: ConsumerId::from_uuid(
                        row.try_get("consumer_id").map_err(db_error)?,
                    ),
                    authority_id: AuthorityId::from_uuid(
                        row.try_get("authority_id").map_err(db_error)?,
                    ),
                    authority_epoch: AuthorityEpoch::new(unsigned(
                        row.try_get("authority_epoch").map_err(db_error)?,
                    )?)
                    .map_err(|_| FeedError::WrongEpochOrOrder)?,
                    sequence: Sequence(unsigned(
                        row.try_get("offset_sequence").map_err(db_error)?,
                    )?),
                },
            });
        }
        Ok(Some(cursors))
    }
}
