//! Reviewed positive receipt recovery for a prior-epoch ordered outbox head.

use aequora_authority::admin::{AdminOperationId, AdminTarget};
use aequora_protocol::feed::{
    BrokerReceipt, ConsumerCursor, ConsumerId, FeedBatchManifest, FeedError,
};
use aequora_types::{AuthorityEpoch, TenantId};
use serde::Serialize;
use sqlx::{Postgres, Row, Transaction, types::Uuid};

use super::{
    OrderedPublication, PendingBrokerPublication, PostgresFeedStore, db_error, decode_publication,
    number, publication_limit,
};
use crate::feed_store::{
    broker::{MAX_PUBLICATION_ID_BYTES, broker_review_target},
    encode,
    recovery::verify_consumer_admin_review,
};

/// Evidence of acceptance of one publication in its original epoch.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OrderedBrokerReceiptRecovery {
    pub tenant: TenantId,
    pub boundary: ConsumerCursor,
    pub target_epoch: AuthorityEpoch,
    pub destination: String,
    pub manifest: FeedBatchManifest,
    pub attempt_id: Option<Uuid>,
    pub receipt: BrokerReceipt,
    pub admin_operation_id: AdminOperationId,
    pub authorized_by: String,
}

impl OrderedBrokerReceiptRecovery {
    /// Binds the independent review to the original publication, attempt, and acceptance evidence.
    pub fn admin_target(&self) -> Result<AdminTarget, FeedError> {
        Ok(broker_review_target(
            "consumer-ordered-broker-prior-receipt",
            self.tenant,
            self.boundary.consumer_id,
            &self.digest()?,
        ))
    }

    fn digest(&self) -> Result<[u8; 32], FeedError> {
        if self.admin_operation_id.as_uuid().is_nil()
            || self.authorized_by.trim().is_empty()
            || self.destination.trim().is_empty()
            || self.destination.len() > 256
            || self.receipt.publication_id.len() > MAX_PUBLICATION_ID_BYTES
            || self.receipt.accepted_event_ids.len() != 1
        {
            return Err(FeedError::ResetNotAuthorized);
        }
        Ok(blake3::derive_key(
            "aequora/feed-ordered-broker-prior-receipt/v1",
            &encode(self)?,
        ))
    }
}

impl PostgresFeedStore {
    /// Exposes the prior-epoch head and its optional provider attempt ID for receipt lookup.
    /// This path performs no broker I/O and does not change the checkpoint.
    pub async fn pending_prior_ordered_broker_outbox(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        source_epoch: AuthorityEpoch,
    ) -> Result<Option<(PendingBrokerPublication, Option<Uuid>)>, FeedError> {
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_prior_ordered_route(&mut tx, tenant, consumer, destination, source_epoch)
            .await?;
        let pending = load_prior_head(&mut tx, cursor).await?.map(|head| {
            (
                PendingBrokerPublication {
                    cursor: head.cursor,
                    destination: destination.to_owned(),
                    manifest: head.manifest,
                    event_ids: vec![head.event.event_id],
                    attempting: head.attempting,
                },
                head.attempt_id,
            )
        });
        tx.commit().await.map_err(db_error)?;
        Ok(pending)
    }

    /// Commits independently reviewed positive acceptance of the oldest attempted prior-epoch
    /// publication. The reviewed receipt releases that item without dispatch or cursor movement.
    /// Exact review replay is accepted after rollover in the same active epoch.
    pub async fn recover_prior_ordered_broker_outbox(
        &self,
        review: &OrderedBrokerReceiptRecovery,
    ) -> Result<(), FeedError> {
        let boundary = review.boundary;
        let admin = review.admin_operation_id.as_uuid();
        let digest = review.digest()?;
        if boundary.authority_id != self.authority.authority_id
            || review.target_epoch != self.authority.epoch
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let mut tx = self.transaction().await?;
        let cursor = self
            .lock_prior_ordered_route(
                &mut tx,
                review.tenant,
                boundary.consumer_id,
                &review.destination,
                boundary.authority_epoch,
            )
            .await?;
        let row = sqlx::query(
            "SELECT position,payload,digest,attempting,attempt_id,retry_authorized,receipt,
                    recovery_operation_id,recovery_digest,disposition_operation_id FROM aequora_ordered_broker_outbox
             WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3 FOR UPDATE",
        )
        .bind(boundary.consumer_id.as_uuid())
        .bind(number(boundary.authority_epoch.get())?)
        .bind(number(boundary.sequence.0)?)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(FeedError::MissingRecoveryBoundary)?;
        let publication = decode_publication(&row, cursor)?;
        if row
            .try_get::<Option<Uuid>, _>("disposition_operation_id")
            .map_err(db_error)?
            .is_some()
            || publication.manifest != review.manifest
            || publication.attempt_id != review.attempt_id
            || !publication.attempting
            || publication.retry_authorized
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        review
            .receipt
            .validate(std::slice::from_ref(&publication.event))?;
        let receipt = encode(&review.receipt)?;
        if let Some(saved) = row
            .try_get::<Option<Vec<u8>>, _>("receipt")
            .map_err(db_error)?
        {
            let saved_admin: Option<Uuid> =
                row.try_get("recovery_operation_id").map_err(db_error)?;
            let saved_digest: Option<&[u8]> = row.try_get("recovery_digest").map_err(db_error)?;
            return if saved == receipt
                && saved_admin == Some(admin)
                && saved_digest == Some(digest.as_slice())
            {
                Ok(())
            } else {
                Err(FeedError::ResetNotAuthorized)
            };
        }
        let head = load_prior_head(&mut tx, cursor)
            .await?
            .ok_or(FeedError::MissingRecoveryBoundary)?;
        if head.cursor != boundary {
            return Err(FeedError::CheckpointConflict);
        }
        verify_consumer_admin_review(
            &mut tx,
            admin,
            &review.authorized_by,
            review.admin_target()?,
        )
        .await?;
        sqlx::query(
            "UPDATE aequora_ordered_broker_outbox SET receipt=$4,recovery_operation_id=$5,recovery_digest=$6
             WHERE consumer_id=$1 AND authority_epoch=$2 AND position=$3",
        ).bind(boundary.consumer_id.as_uuid()).bind(number(boundary.authority_epoch.get())?)
            .bind(number(boundary.sequence.0)?).bind(receipt).bind(admin).bind(digest.as_slice())
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    pub(super) async fn lock_prior_ordered_route(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        consumer: ConsumerId,
        destination: &str,
        source_epoch: AuthorityEpoch,
    ) -> Result<ConsumerCursor, FeedError> {
        let current_epoch = self.authority.epoch;
        if source_epoch >= current_epoch {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        let cursor = self
            .lock_ordered_broker_route(tx, tenant, consumer, destination)
            .await?;
        let direct: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_authority_transitions
             WHERE authority_id=$1 AND old_epoch=$2 AND new_epoch=$3)",
        )
        .bind(cursor.authority_id.as_uuid())
        .bind(number(source_epoch.get())?)
        .bind(number(current_epoch.get())?)
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
        if !direct
            || (cursor.authority_epoch != source_epoch && cursor.authority_epoch != current_epoch)
        {
            return Err(FeedError::MissingRecoveryBoundary);
        }
        publication_limit(tx, cursor, source_epoch).await
    }
}

pub(super) async fn load_prior_head(
    tx: &mut Transaction<'_, Postgres>,
    cursor: ConsumerCursor,
) -> Result<Option<OrderedPublication>, FeedError> {
    let row = sqlx::query(
        "SELECT position,payload,digest,attempting,attempt_id,retry_authorized
         FROM aequora_ordered_broker_outbox
         WHERE consumer_id=$1 AND authority_epoch=$2 AND receipt IS NULL AND disposition_operation_id IS NULL
         ORDER BY position LIMIT 1 FOR UPDATE",
    )
    .bind(cursor.consumer_id.as_uuid())
    .bind(number(cursor.authority_epoch.get())?)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    row.as_ref()
        .map(|row| decode_publication(row, cursor))
        .transpose()
}
