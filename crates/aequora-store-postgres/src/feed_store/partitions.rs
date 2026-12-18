//! Durable per-entity partitions over a single authoritative scope journal.

use aequora_protocol::feed::{
    ChangeFeedEvent, ConsumerId, ConsumerOrderingPolicy, ConsumerPartitionCursor,
    ConsumerPartitionId, ConsumerRegistration, FeedBatch, FeedError, partition_for,
    partition_for_entity,
};
use aequora_types::{EntityRef, SyncScopeId, TenantId};
use serde::{Deserialize, Serialize};
use sqlx::{Row, postgres::PgRow};
use std::collections::BTreeSet;
use uuid::Uuid;

use super::{ConsumerRow, PostgresFeedStore, db_error};

pub(crate) const MIGRATION_0027: &str = r"
CREATE TABLE aequora_feed_partition_groups (
    group_id uuid PRIMARY KEY,
    partition_ids uuid[] NOT NULL CHECK (cardinality(partition_ids) BETWEEN 2 AND 64)
);
ALTER TABLE aequora_feed_consumers ADD COLUMN partition_group_id uuid
    REFERENCES aequora_feed_partition_groups(group_id);
ALTER TABLE aequora_feed_consumers ADD COLUMN partition_id uuid;
ALTER TABLE aequora_feed_consumers ADD CONSTRAINT aequora_feed_partition_binding
    CHECK ((partition_group_id IS NULL) = (partition_id IS NULL));
CREATE UNIQUE INDEX aequora_feed_partition_member
    ON aequora_feed_consumers(partition_group_id,partition_id) WHERE partition_group_id IS NOT NULL;
";

/// A partition and the independent consumer identity used by its worker.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PostgresFeedPartition {
    pub partition_id: ConsumerPartitionId,
    pub consumer_id: ConsumerId,
}

#[derive(Serialize)]
pub(super) struct PartitionMembership {
    pub(super) partition: ConsumerPartitionId,
    pub(super) all: Vec<ConsumerPartitionId>,
}

pub(super) fn selects_entity(
    membership: Option<&PartitionMembership>,
    registration: &ConsumerRegistration,
    tenant: TenantId,
    entity: EntityRef,
) -> Result<bool, FeedError> {
    let Some(membership) = membership else {
        return Ok(true);
    };
    Ok(
        partition_for_entity(registration, tenant, entity, &membership.all)?
            == membership.partition,
    )
}

impl PostgresFeedStore {
    /// Reloads a member's persisted routing identity and cursor.
    pub async fn partition_cursor(
        &self,
        consumer: ConsumerId,
    ) -> Result<Option<ConsumerPartitionCursor>, FeedError> {
        Ok(self.load_consumer(consumer).await?.and_then(|current| {
            current.partition.map(|membership| ConsumerPartitionCursor {
                consumer_id: consumer,
                partition_id: membership.partition,
                authority_id: current.cursor.authority_id,
                authority_epoch: current.cursor.authority_epoch,
                sequence: current.cursor.sequence,
            })
        }))
    }

    /// Atomically creates an immutable, ordered set of internal per-entity partitions.
    /// The first member carries the template's consumer ID. Workers use the ordinary feed
    /// methods with a copy of the template carrying their member's consumer ID.
    pub async fn register_partitioned(
        &self,
        template: &ConsumerRegistration,
        tenant: TenantId,
        scope: SyncScopeId,
        members: &[PostgresFeedPartition],
    ) -> Result<Vec<ConsumerPartitionCursor>, FeedError> {
        super::verify_registration(template, tenant, scope)?;
        super::require_active(template.status)?;
        if template.ordering != ConsumerOrderingPolicy::PerEntity {
            return Err(FeedError::OrderingViolation);
        }
        if !(2..=64).contains(&members.len())
            || members.len() > template.batch.max_concurrency
            || members.first().map(|member| member.consumer_id) != Some(template.consumer_id)
            || template.group_id.as_uuid().is_nil()
        {
            return Err(FeedError::InvalidPartitioning);
        }
        let ids: Vec<Uuid> = members
            .iter()
            .map(|member| member.partition_id.as_uuid())
            .collect();
        let consumers: Vec<Uuid> = members
            .iter()
            .map(|member| member.consumer_id.as_uuid())
            .collect();
        if !unique_non_nil(&ids) || !unique_non_nil(&consumers) {
            return Err(FeedError::InvalidPartitioning);
        }
        let mut tx = self.transaction().await?;
        let created = sqlx::query(
            "INSERT INTO aequora_feed_partition_groups (group_id,partition_ids) VALUES ($1,$2)
             ON CONFLICT DO NOTHING",
        )
        .bind(template.group_id.as_uuid())
        .bind(&ids)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if created.rows_affected() != 1 {
            return Err(FeedError::ConsumerIdentityReused);
        }
        let mut cursors = Vec::with_capacity(members.len());
        for member in members {
            let mut registration = template.clone();
            registration.consumer_id = member.consumer_id;
            let cursor = self
                .register_in_transaction(&mut tx, &registration, tenant, scope)
                .await?;
            sqlx::query(
                "UPDATE aequora_feed_consumers SET partition_group_id=$2,partition_id=$3 WHERE consumer_id=$1",
            )
            .bind(member.consumer_id.as_uuid())
            .bind(template.group_id.as_uuid())
            .bind(member.partition_id.as_uuid())
            .execute(&mut *tx).await.map_err(db_error)?;
            cursors.push(ConsumerPartitionCursor {
                consumer_id: member.consumer_id,
                partition_id: member.partition_id,
                authority_id: cursor.authority_id,
                authority_epoch: cursor.authority_epoch,
                sequence: cursor.sequence,
            });
        }
        tx.commit().await.map_err(db_error)?;
        Ok(cursors)
    }
}

pub(super) fn unique_non_nil(ids: &[Uuid]) -> bool {
    let unique: BTreeSet<Uuid> = ids.iter().copied().collect();
    unique.len() == ids.len() && !unique.contains(&Uuid::nil())
}

pub(super) fn decode_membership(
    row: &PgRow,
    registration: &ConsumerRegistration,
) -> Result<Option<PartitionMembership>, FeedError> {
    let id: Option<Uuid> = row.try_get("partition_id").map_err(db_error)?;
    let Some(id) = id else {
        return Ok(None);
    };
    let ids: Vec<Uuid> = row.try_get("partition_ids").map_err(db_error)?;
    let group: Uuid = row.try_get("partition_group_id").map_err(db_error)?;
    if registration.ordering != ConsumerOrderingPolicy::PerEntity
        || group != registration.group_id.as_uuid()
        || !(2..=64).contains(&ids.len())
        || ids.len() > registration.batch.max_concurrency
        || !unique_non_nil(&ids)
        || !ids.contains(&id)
    {
        return Err(FeedError::InvalidPartitioning);
    }
    Ok(Some(PartitionMembership {
        partition: ConsumerPartitionId::from_uuid(id),
        all: ids
            .into_iter()
            .map(ConsumerPartitionId::from_uuid)
            .collect(),
    }))
}

pub(super) fn build_batch(
    current: &ConsumerRow,
    events: impl IntoIterator<Item = ChangeFeedEvent>,
) -> Result<FeedBatch, FeedError> {
    let mut batch = FeedBatch::build(current.cursor, events, &current.registration)?;
    if let Some(membership) = &current.partition {
        batch.total_bytes = 0;
        for event in std::mem::take(&mut batch.events) {
            if partition_for(&current.registration, &event, &membership.all)?
                == membership.partition
            {
                batch.total_bytes = batch
                    .total_bytes
                    .checked_add(event.payload.len())
                    .ok_or(FeedError::ArithmeticOverflow)?;
                batch.events.push(event);
            }
        }
    }
    Ok(batch)
}
