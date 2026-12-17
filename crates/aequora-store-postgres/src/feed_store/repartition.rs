//! Reviewed changes to per-entity routing at a shared, fenced journal boundary.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ConsumerCursor, ConsumerGroupId, ConsumerId, ConsumerPartitionCursor, ConsumerRetentionPolicy,
    ConsumerStatus, FeedError,
};
use aequora_types::{AuthorityEpoch, AuthorityId, Sequence, SyncScopeId, TenantId};
use async_trait::async_trait;
use serde::Serialize;
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    ConsumerRow, PostgresFeedPartition, PostgresFeedStore, database_now, db_error, encode,
    insert_consumer, journal, lock_consumer, partitions::unique_non_nil, recovery, retention,
    store_error, verify_registration,
};

pub(crate) const MIGRATION_0031: &str = r"
CREATE TABLE aequora_feed_partition_cutovers (
    admin_operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations(operation_id),
    source_group_id uuid NOT NULL UNIQUE REFERENCES aequora_feed_partition_groups(group_id),
    replacement_group_id uuid NOT NULL UNIQUE REFERENCES aequora_feed_partition_groups(group_id),
    tenant_id uuid NOT NULL,
    review_digest bytea NOT NULL CHECK (octet_length(review_digest)=32)
);
";

/// Exact review for replacing one per-entity group at its shared checkpoint.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PostgresFeedRepartitionPlan {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub boundary: Sequence,
    pub source_group: ConsumerGroupId,
    pub replacement_group: ConsumerGroupId,
    /// New partitions in routing order, with new consumer identities.
    pub members: Vec<PostgresFeedPartition>,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
    pub expires_at_unix_ms: u64,
}

impl PostgresFeedRepartitionPlan {
    /// Returns the exact target for a reviewed `AdminCommand::ResetConsumer`.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        Ok(cutover_target(
            self.tenant,
            self.source_group.as_uuid(),
            &self.digest()?,
        ))
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if !(2..=64).contains(&self.members.len())
            || self.source_group == self.replacement_group
            || self.source_group.as_uuid().is_nil()
            || self.replacement_group.as_uuid().is_nil()
            || self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.authorized_by.len() > 256
            || !unique_non_nil(
                &self
                    .members
                    .iter()
                    .map(|m| m.partition_id.as_uuid())
                    .collect::<Vec<_>>(),
            )
            || !unique_non_nil(
                &self
                    .members
                    .iter()
                    .map(|m| m.consumer_id.as_uuid())
                    .collect::<Vec<_>>(),
            )
        {
            return Err(FeedError::InvalidPartitioning);
        }
        Ok(blake3::derive_key(
            "aequora/feed-partition-cutover/v1",
            &encode(self)?,
        ))
    }
}

pub(super) fn cutover_target(tenant: TenantId, source: Uuid, digest: &[u8]) -> AdminTarget {
    AdminTarget {
        kind: "consumer-partition-cutover".to_owned(),
        id: format!("{source}:{}", hex::encode(digest)),
        tenant_id: Some(tenant),
    }
}

/// Moves application projection ownership at the cutover boundary.
///
/// All writes use the supplied transaction. A shared projection can verify its existing
/// state here. A projection keyed by partition must transfer ownership before returning.
#[async_trait]
pub trait PostgresFeedPartitionCutover: Send + Sync {
    async fn transfer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &PostgresFeedRepartitionPlan,
        previous: &[PostgresFeedPartition],
    ) -> Result<(), FeedError>;
}

impl PostgresFeedStore {
    /// Atomically installs new routing, retires old workers, and hands off the SQL projection.
    ///
    /// Every source member must be at the exact reviewed checkpoint. An exact retry returns
    /// the original replacement cursors, even after those consumers have advanced.
    pub async fn repartition_at_checkpoint(
        &self,
        plan: &PostgresFeedRepartitionPlan,
        projection: &dyn PostgresFeedPartitionCutover,
    ) -> Result<Vec<ConsumerPartitionCursor>, FeedError> {
        let digest = plan.digest()?;
        let mut tx = self.transaction().await?;
        let admin = plan.admin_operation_id.as_uuid();
        let saved: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT review_digest FROM aequora_feed_partition_cutovers WHERE admin_operation_id=$1",
        )
        .bind(admin)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        let cursors = replacement_cursors(plan);
        if let Some(saved) = saved {
            return if saved == digest {
                Ok(cursors)
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        if plan.authority_id != self.authority.authority_id
            || plan.authority_epoch != self.authority.epoch
        {
            return Err(FeedError::WrongEpochOrOrder);
        }
        let started = database_now(&mut tx).await?;
        if started >= plan.expires_at_unix_ms {
            return Err(FeedError::ResetNotAuthorized);
        }
        let sources = lock_sources(&mut tx, plan).await?;
        let template = &sources[0].registration;
        if plan.members.len() > template.batch.max_concurrency {
            return Err(FeedError::InvalidPartitioning);
        }
        retention::lock_scope_floor(&mut tx, plan.tenant, plan.scope)
            .await
            .map_err(|error| store_error(&error))?;
        let (floor, head) = journal::bounds(&mut tx, plan.tenant, plan.scope).await?;
        if plan.boundary < floor || plan.boundary > head {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        recovery::verify_consumer_admin_review(
            &mut tx,
            admin,
            &plan.authorized_by,
            cutover_target(plan.tenant, plan.source_group.as_uuid(), &digest),
        )
        .await?;
        let deadline = install_replacement(&mut tx, plan, &sources, &cursors, started).await?;
        let previous = sources
            .iter()
            .map(|source| {
                let member = source
                    .partition
                    .as_ref()
                    .ok_or(FeedError::InvalidPartitioning)?;
                Ok(PostgresFeedPartition {
                    partition_id: member.partition,
                    consumer_id: source.cursor.consumer_id,
                })
            })
            .collect::<Result<Vec<_>, FeedError>>()?;
        projection.transfer(&mut tx, plan, &previous).await?;
        let finished = database_now(&mut tx).await?;
        if finished >= plan.expires_at_unix_ms
            || deadline.is_some_and(|deadline| finished >= deadline)
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        if finished.saturating_sub(started) > template.batch.max_processing_ms {
            return Err(FeedError::LimitExceeded(
                "partition cutover processing time",
            ));
        }
        sqlx::query(
            "INSERT INTO aequora_feed_partition_cutovers
             (admin_operation_id,source_group_id,replacement_group_id,tenant_id,review_digest)
             VALUES ($1,$2,$3,$4,$5)",
        )
        .bind(admin)
        .bind(plan.source_group.as_uuid())
        .bind(plan.replacement_group.as_uuid())
        .bind(plan.tenant.as_uuid())
        .bind(digest.as_slice())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(cursors)
    }
}

async fn lock_sources(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
) -> Result<Vec<ConsumerRow>, FeedError> {
    let members: Vec<Uuid> = sqlx::query_scalar(
        "SELECT consumer_id FROM aequora_feed_consumers WHERE partition_group_id=$1
         ORDER BY consumer_id LIMIT 65",
    )
    .bind(plan.source_group.as_uuid())
    .fetch_all(&mut **tx)
    .await
    .map_err(db_error)?;
    if !(2..=64).contains(&members.len()) {
        return Err(FeedError::InvalidPartitioning);
    }
    let mut sources = Vec::with_capacity(members.len());
    for id in &members {
        let current = lock_consumer(tx, ConsumerId::from_uuid(*id)).await?;
        if current.tenant != plan.tenant
            || current.scope != plan.scope
            || current.registration.group_id != plan.source_group
            || current.cursor.authority_id != plan.authority_id
            || current.cursor.authority_epoch != plan.authority_epoch
            || current.cursor.sequence != plan.boundary
            || current.bootstrap_snapshot.is_some()
            || !matches!(
                current.registration.status,
                ConsumerStatus::Active | ConsumerStatus::Lagging | ConsumerStatus::Paused
            )
        {
            return Err(FeedError::CheckpointConflict);
        }
        if current
            .partition
            .as_ref()
            .is_none_or(|partition| partition.all.len() != members.len())
        {
            return Err(FeedError::InvalidPartitioning);
        }
        sources.push(current);
    }
    // An unresolved or historical quarantine record must not be abandoned by this path.
    let quarantined: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_feed_quarantine WHERE consumer_id=ANY($1))",
    )
    .bind(&members)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if quarantined {
        return Err(FeedError::InvalidStatusTransition);
    }
    let template = &sources[0].registration;
    for source in &sources {
        let mut registration = source.registration.clone();
        registration.consumer_id = template.consumer_id;
        registration.status = template.status;
        if registration != *template {
            return Err(FeedError::InvalidPartitioning);
        }
    }
    let routing = sources[0]
        .partition
        .as_ref()
        .ok_or(FeedError::InvalidPartitioning)?
        .all
        .clone();
    sources.sort_unstable_by_key(|source| {
        source
            .partition
            .as_ref()
            .and_then(|member| routing.iter().position(|id| *id == member.partition))
    });
    Ok(sources)
}

async fn install_replacement(
    tx: &mut Transaction<'_, Postgres>,
    plan: &PostgresFeedRepartitionPlan,
    sources: &[ConsumerRow],
    cursors: &[ConsumerPartitionCursor],
    started: u64,
) -> Result<Option<u64>, FeedError> {
    let template = &sources[0].registration;
    let mut deadline = None;
    if template.retention == ConsumerRetentionPolicy::PinJournal {
        for source in sources {
            let expiry = retention::pin_expiry(tx, source.cursor.consumer_id).await?;
            if expiry <= started {
                return Err(FeedError::PinnedHistoryLost);
            }
            deadline = Some(deadline.map_or(expiry, |previous: u64| previous.min(expiry)));
        }
    }
    let ids = plan
        .members
        .iter()
        .map(|member| member.partition_id.as_uuid())
        .collect::<Vec<_>>();
    let inserted = sqlx::query(
        "INSERT INTO aequora_feed_partition_groups (group_id,partition_ids) VALUES ($1,$2)
         ON CONFLICT DO NOTHING",
    )
    .bind(plan.replacement_group.as_uuid())
    .bind(ids)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    if inserted.rows_affected() != 1 {
        return Err(FeedError::ConsumerIdentityReused);
    }

    for destination in cursors {
        let mut registration = template.clone();
        registration.consumer_id = destination.consumer_id;
        registration.group_id = plan.replacement_group;
        registration.status = ConsumerStatus::Active;
        verify_registration(&registration, plan.tenant, plan.scope)?;
        let cursor = ConsumerCursor {
            consumer_id: destination.consumer_id,
            authority_id: destination.authority_id,
            authority_epoch: destination.authority_epoch,
            sequence: destination.sequence,
        };
        insert_consumer(tx, &registration, plan.tenant, plan.scope, cursor).await?;
        sqlx::query(
            "UPDATE aequora_feed_consumers SET partition_group_id=$2,partition_id=$3
             WHERE consumer_id=$1",
        )
        .bind(destination.consumer_id.as_uuid())
        .bind(plan.replacement_group.as_uuid())
        .bind(destination.partition_id.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if let Some(expiry) = deadline {
            retention::insert_pin_deadline(tx, destination.consumer_id, expiry).await?;
        }
    }
    for source in sources {
        let mut retired = source.registration.clone();
        retired.status = retired
            .status
            .transition(ConsumerStatus::Paused)?
            .transition(ConsumerStatus::Disabled)?;
        sqlx::query(
            "UPDATE aequora_feed_consumers SET registration=$2,worker_id=NULL,expires_ms=NULL
             WHERE consumer_id=$1",
        )
        .bind(retired.consumer_id.as_uuid())
        .bind(encode(&retired)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if deadline.is_some() {
            sqlx::query("DELETE FROM aequora_feed_retention_pins WHERE consumer_id=$1")
                .bind(retired.consumer_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(db_error)?;
        }
    }
    Ok(deadline)
}

fn replacement_cursors(plan: &PostgresFeedRepartitionPlan) -> Vec<ConsumerPartitionCursor> {
    plan.members
        .iter()
        .map(|member| ConsumerPartitionCursor {
            consumer_id: member.consumer_id,
            partition_id: member.partition_id,
            authority_id: plan.authority_id,
            authority_epoch: plan.authority_epoch,
            sequence: plan.boundary,
        })
        .collect()
}
