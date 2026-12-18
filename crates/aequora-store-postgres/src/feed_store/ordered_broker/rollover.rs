//! Reviewed continuation of a drained ordered broker route.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    ConsumerCursor, ConsumerEpochRecoveryPolicy, ConsumerRegistration, FeedError,
};
use aequora_types::{AuthorityEpoch, Sequence, SyncScopeId, TenantId};
use serde::Serialize;
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{PostgresFeedStore, db_error, number, unsigned};
use crate::feed_store::{
    broker::broker_review_target,
    encode, journal,
    recovery::{verify_consumer_admin_review, verify_snapshot_tail},
};

/// A reviewed continuation from the exact checkpoint observed before promotion.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OrderedBrokerRollover {
    pub tenant: TenantId,
    pub source: ConsumerCursor,
    pub target_epoch: AuthorityEpoch,
    pub destination: String,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl OrderedBrokerRollover {
    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.destination.len() > 256
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        Ok(blake3::derive_key(
            "aequora/feed-ordered-broker-rollover/v1",
            &encode(self)?,
        ))
    }

    /// Binds an independent admin approval to the exact old cursor and new epoch.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        Ok(broker_review_target(
            "consumer-ordered-broker-rollover",
            self.tenant,
            self.source.consumer_id,
            &self.digest()?,
        ))
    }
}

impl PostgresFeedStore {
    /// Rolls a drained route into a directly succeeding, independently reviewed authority epoch.
    /// The reviewer verifies the source checkpoint and destination against pre-promotion evidence.
    /// All selected scopes must be caught up to the transition. Native offsets and broker
    /// receipts are retained, and the new epoch starts at ordinal zero.
    /// Exact replay returns the original new-epoch boundary even after further checkpoints.
    pub async fn continue_ordered_broker_epoch(
        &self,
        review: &OrderedBrokerRollover,
    ) -> Result<ConsumerCursor, FeedError> {
        let source = review.source;
        let digest = review.digest()?;
        let admin = review.admin_operation_id.as_uuid();
        let target = ConsumerCursor {
            authority_epoch: self.authority.epoch,
            sequence: Sequence(0),
            ..source
        };
        if source.authority_id != self.authority.authority_id
            || source.authority_epoch >= target.authority_epoch
            || review.target_epoch != target.authority_epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let mut tx = self.transaction().await?;
        let id = source.consumer_id.as_uuid();
        let from = number(source.authority_epoch.get())?;
        let to = number(target.authority_epoch.get())?;
        let position = number(source.sequence.0)?;
        let (bound, epoch, offset, registration): (String, i64, i64, Vec<u8>) = sqlx::query_as(
            "SELECT r.destination,c.authority_epoch,c.offset_order,c.registration
             FROM aequora_ordered_feed_consumers c JOIN aequora_ordered_broker_routes r USING (consumer_id)
             WHERE c.consumer_id=$1 AND c.tenant_id=$2 AND c.authority_id=$3 FOR UPDATE OF c",
        )
        .bind(id)
        .bind(review.tenant.as_uuid())
        .bind(source.authority_id.as_uuid())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        if bound != review.destination {
            return Err(FeedError::VisibilityDenied);
        }
        let saved: Option<(i64, i64, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT source_position,target_epoch,admin_operation_id,review_digest FROM aequora_ordered_broker_rollovers
             WHERE consumer_id=$1 AND source_epoch=$2",
        )
        .bind(id)
        .bind(from)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if let Some(saved) = saved {
            return if saved == (position, to, admin, digest.to_vec()) && epoch == to {
                Ok(target)
            } else {
                Err(FeedError::CheckpointConflict)
            };
        }
        if (epoch, offset) != (from, position) {
            return Err(FeedError::CheckpointConflict);
        }
        let registration: ConsumerRegistration =
            postcard::from_bytes(&registration).map_err(|_| FeedError::CorruptJournalEvent)?;
        if registration.epoch_recovery != ConsumerEpochRecoveryPolicy::ContinueIfMapped {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        self.verify_ordered_rollover(&mut tx, review.tenant, source)
            .await?;
        verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        sqlx::query("INSERT INTO aequora_ordered_broker_rollovers VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(id)
            .bind(from)
            .bind(position)
            .bind(to)
            .bind(admin)
            .bind(digest.as_slice())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        sqlx::query("UPDATE aequora_ordered_feed_consumers SET authority_epoch=$2,offset_order=0 WHERE consumer_id=$1")
            .bind(id).bind(to)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(target)
    }

    async fn verify_ordered_rollover(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        source: ConsumerCursor,
    ) -> Result<(), FeedError> {
        let direct: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_authority_transitions
             WHERE authority_id=$1 AND old_epoch=$2 AND new_epoch=$3
               AND old_final_sequence=new_base_sequence)",
        )
        .bind(source.authority_id.as_uuid())
        .bind(number(source.authority_epoch.get())?)
        .bind(number(self.authority.epoch.get())?)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if !direct {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let pending: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_ordered_broker_outbox WHERE consumer_id=$1 AND receipt IS NULL AND disposition_operation_id IS NULL)",
        ).bind(source.consumer_id.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
        if pending {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        self.verify_ordered_rollover_scopes(tx, tenant, source.consumer_id.as_uuid())
            .await?;
        Ok(())
    }

    async fn verify_ordered_rollover_scopes(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        consumer: Uuid,
    ) -> Result<(), FeedError> {
        let scopes: Vec<(Uuid, i64)> = sqlx::query_as(
            "SELECT scope_id,offset_sequence FROM aequora_ordered_feed_scopes
             WHERE consumer_id=$1 ORDER BY scope_id LIMIT 65",
        )
        .bind(consumer)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_error)?;
        if !(2..=64).contains(&scopes.len()) {
            return Err(FeedError::InvalidPartitioning);
        }
        for (scope, sequence) in scopes {
            let scope = SyncScopeId::from_uuid(scope);
            let sequence = Sequence(unsigned(sequence)?);
            let (floor, head) = journal::bounds(tx, tenant, scope).await?;
            if sequence < floor || sequence > head {
                return Err(FeedError::MissingRecoveryBoundary);
            }
            if sequence < head {
                verify_snapshot_tail(tx, tenant, scope, sequence, self.authority).await?;
            }
        }
        Ok(())
    }
}
