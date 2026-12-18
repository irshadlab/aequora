//! Read-only evidence for completing an interrupted feed admin operation.

use aequora_authority::admin::{AdminCommand, AdminError, AdminOperationRecord, AdminTarget};
use aequora_protocol::feed::{ConsumerCursor, ConsumerId, ConsumerResetMode, ConsumerResetPlan};
use aequora_types::{Sequence, TenantId};
use sqlx::{PgPool, Row, postgres::PgRow, types::Uuid};

use super::{
    broker::broker_review_target, repartition::cutover_target, replay_reset_target,
    retention::pin_renewal_target, skip_reset_target, snapshot_reset_target,
};

pub(crate) async fn verifies_feed_completion(
    pool: &PgPool,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let AdminCommand::ResetConsumer { target } = &record.action.command else {
        return Ok(false);
    };
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let operation = record.action.admin_operation_id.as_uuid();
    if let Some(query) = review_receipt_query(&target.kind) {
        let receipt: Option<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(query)
            .bind(operation)
            .fetch_optional(pool)
            .await
            .map_err(|_| AdminError::StoreUnavailable)?;
        return Ok(receipt.is_some_and(|(tenant, consumer, digest)| {
            digest.len() == 32
                && *target
                    == broker_review_target(
                        &target.kind,
                        TenantId::from_uuid(tenant),
                        ConsumerId::from_uuid(consumer),
                        &digest,
                    )
        }));
    }
    if target.kind == "consumer-partition-cutover" {
        let receipt: Option<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT tenant_id,source_group_id,review_digest FROM aequora_feed_partition_cutovers
             WHERE admin_operation_id=$1",
        )
        .bind(operation)
        .fetch_optional(pool)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
        return Ok(receipt.is_some_and(|(tenant, source, digest)| {
            *target == cutover_target(TenantId::from_uuid(tenant), source, &digest)
        }));
    }
    if target.kind == "consumer-retention-pin-renewal" {
        let receipt: Option<(Uuid, Uuid, Vec<u8>)> = sqlx::query_as(
            "SELECT c.tenant_id,r.consumer_id,r.review_digest FROM aequora_feed_pin_renewals r
             JOIN aequora_feed_consumers c USING (consumer_id)
             WHERE r.admin_operation_id=$1",
        )
        .bind(operation)
        .fetch_optional(pool)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
        return Ok(receipt.is_some_and(|(tenant, consumer, digest)| {
            *target
                == pin_renewal_target(
                    TenantId::from_uuid(tenant),
                    ConsumerId::from_uuid(consumer),
                    &digest,
                )
        }));
    }
    let Some(row) = sqlx::query(
        "SELECT c.tenant_id,r.consumer_id,r.plan_id,r.plan,r.result_cursor,
                r.expected_projection_digest,r.projection_digest,r.reviewed_boundary
         FROM aequora_feed_recovery_receipts r
         JOIN aequora_feed_consumers c USING (consumer_id)
         WHERE r.admin_operation_id=$1",
    )
    .bind(operation)
    .fetch_optional(pool)
    .await
    .map_err(|_| AdminError::StoreUnavailable)?
    else {
        return Ok(false);
    };
    reset_receipt_matches(&row, record, target)
}

fn review_receipt_query(kind: &str) -> Option<&'static str> {
    match kind {
        "consumer-quarantine-archive-repair" => Some(
            "SELECT c.tenant_id,q.consumer_id,q.repair_digest FROM aequora_feed_quarantine q
             JOIN aequora_feed_consumers c USING (consumer_id)
             WHERE q.repair_operation_id=$1 AND q.repair_review IS NOT NULL",
        ),
        "consumer-quarantine-disposition" => Some(
            "SELECT c.tenant_id,q.consumer_id,q.disposition_digest FROM aequora_feed_quarantine q
             JOIN aequora_feed_consumers c USING (consumer_id)
             WHERE q.disposition_operation_id=$1 AND q.disposition_review IS NOT NULL",
        ),
        "consumer-broker-receipt-recovery" => Some(
            "SELECT c.tenant_id,b.consumer_id,b.recovery_digest FROM aequora_feed_broker_outbox b
             JOIN aequora_feed_consumers c USING (consumer_id)
             WHERE b.recovery_operation_id=$1 AND b.receipt IS NOT NULL",
        ),
        "consumer-broker-retry" => Some(
            "SELECT c.tenant_id,r.consumer_id,r.review_digest FROM aequora_feed_broker_retry_reviews r
             JOIN aequora_feed_consumers c USING (consumer_id) WHERE r.admin_operation_id=$1",
        ),
        "consumer-ordered-broker-prior-disposition" => Some(
            "SELECT c.tenant_id,b.consumer_id,b.disposition_digest FROM aequora_ordered_broker_outbox b
             JOIN aequora_ordered_feed_consumers c USING (consumer_id)
             WHERE b.disposition_operation_id=$1 AND b.disposition_review IS NOT NULL",
        ),
        "consumer-ordered-broker-prior-receipt" => Some(
            "SELECT c.tenant_id,b.consumer_id,b.recovery_digest FROM aequora_ordered_broker_outbox b
             JOIN aequora_ordered_feed_consumers c USING (consumer_id)
             WHERE b.recovery_operation_id=$1 AND b.receipt IS NOT NULL",
        ),
        "consumer-ordered-broker-rollover" | "consumer-ordered-broker-witnessed-rollover" => Some(
            "SELECT c.tenant_id,r.consumer_id,r.review_digest FROM aequora_ordered_broker_rollovers r
             JOIN aequora_ordered_feed_consumers c USING (consumer_id) WHERE r.admin_operation_id=$1",
        ),
        "consumer-ordered-broker-retry" => Some(
            "SELECT c.tenant_id,r.consumer_id,r.review_digest FROM aequora_ordered_broker_retry_reviews r
             JOIN aequora_ordered_feed_consumers c USING (consumer_id) WHERE r.admin_operation_id=$1",
        ),
        "consumer-broker-prior-epoch-skip" => Some(
            "SELECT c.tenant_id,b.consumer_id,b.disposition_digest FROM aequora_feed_broker_outbox b
             JOIN aequora_feed_consumers c USING (consumer_id)
             WHERE b.disposition_operation_id=$1 AND b.disposition_review IS NOT NULL",
        ),
        _ => None,
    }
}

fn reset_receipt_matches(
    row: &PgRow,
    record: &AdminOperationRecord,
    target: &AdminTarget,
) -> Result<bool, AdminError> {
    let invalid = |_| AdminError::PostconditionNotVerified;
    let plan: ConsumerResetPlan = postcard::from_bytes(row.try_get("plan").map_err(invalid)?)
        .map_err(|_| AdminError::PostconditionNotVerified)?;
    let cursor: ConsumerCursor =
        postcard::from_bytes(row.try_get("result_cursor").map_err(invalid)?)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
    let tenant = TenantId::from_uuid(row.try_get("tenant_id").map_err(invalid)?);
    let consumer = ConsumerId::from_uuid(row.try_get("consumer_id").map_err(invalid)?);
    let plan_id: Uuid = row.try_get("plan_id").map_err(invalid)?;
    let expected: Option<Vec<u8>> = row.try_get("expected_projection_digest").map_err(invalid)?;
    let actual: Option<Vec<u8>> = row.try_get("projection_digest").map_err(invalid)?;
    let boundary: Option<i64> = row.try_get("reviewed_boundary").map_err(invalid)?;
    if !plan.approved
        || plan.audit_event_id != Some(record.action.admin_operation_id.as_uuid())
        || plan.authorized_by != record.action.actor.principal_id
        || plan.plan_id.as_uuid() != plan_id
        || plan.consumer_id != consumer
        || plan.expected_cursor.consumer_id != consumer
        || cursor.consumer_id != consumer
        || cursor.authority_id != plan.expected_cursor.authority_id
        || cursor.authority_epoch < plan.expected_cursor.authority_epoch
        || expected
            .as_ref()
            .is_some_and(|expected| actual.as_ref() != Some(expected))
    {
        return Ok(false);
    }
    let digest = expected
        .map(TryInto::try_into)
        .transpose()
        .map_err(|_| AdminError::PostconditionNotVerified)?;
    let boundary = boundary
        .map(u64::try_from)
        .transpose()
        .map_err(|_| AdminError::PostconditionNotVerified)?
        .map(Sequence);
    let verified = match plan.mode {
        ConsumerResetMode::RebuildFromSnapshot(_) if boundary.is_none() => {
            snapshot_reset_target(tenant, &plan, digest)
        }
        ConsumerResetMode::ReplayFrom(sequence)
            if boundary == Some(sequence) && cursor.sequence == sequence =>
        {
            replay_reset_target(tenant, &plan, digest)
        }
        ConsumerResetMode::SkipToCurrent
            if boundary == Some(cursor.sequence) && digest.is_none() && actual.is_none() =>
        {
            skip_reset_target(tenant, &plan, cursor.sequence)
        }
        _ => return Ok(false),
    };
    Ok(verified.is_ok_and(|reviewed| reviewed == *target))
}
