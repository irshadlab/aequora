//! Durable publication of provider results through the normal authority operation pipeline.

use aequora_authority::side_effects::{
    AuthoritativeOperationSink, AuthoritativeResultOperation, ExternalOutcome, SideEffectError,
    SideEffectIntentId, SideEffectStore, SideEffectStoreError,
};
use aequora_types::TenantId;
use sqlx::types::Uuid;

use super::{PostgresSideEffectStore, db_error, job_error};

pub(crate) const MIGRATION_0030: &str = r"
CREATE TABLE aequora_runtime_side_effect_results (
    tenant_id uuid NOT NULL,
    intent_id uuid NOT NULL,
    operation_kind bigint NOT NULL CHECK (operation_kind BETWEEN 1 AND 4294967295),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 262144),
    submitted boolean NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tenant_id,intent_id),
    FOREIGN KEY (tenant_id,intent_id)
        REFERENCES aequora_runtime_side_effect_intents(tenant_id,intent_id)
);
CREATE INDEX aequora_runtime_side_effect_results_pending
    ON aequora_runtime_side_effect_results (tenant_id,intent_id) WHERE NOT submitted;
";

/// Result from attempting one queued provider command.
#[derive(Debug)]
pub struct ProviderResultDelivery {
    pub intent_id: SideEffectIntentId,
    pub result: Result<(), SideEffectStoreError>,
}

impl PostgresSideEffectStore {
    /// Captures the exact command to submit for a confirmed provider outcome.
    ///
    /// The builder is pure. Repeating the same command returns false; a changed command
    /// for the same intent is rejected, including after successful submission.
    ///
    /// # Errors
    /// Rejects non-final outcomes, payloads over 256 KiB, conflicting commands,
    /// a stale authority, and storage failures.
    pub async fn queue_provider_result(
        &self,
        tenant: TenantId,
        intent_id: SideEffectIntentId,
        build_command: impl FnOnce(&ExternalOutcome) -> (u32, Vec<u8>),
    ) -> Result<bool, SideEffectStoreError> {
        let command = self
            .provider_result(tenant, intent_id, build_command)
            .await?;
        if command.payload.len() > 256 * 1024 {
            return Err(SideEffectStoreError::Invalid(
                SideEffectError::InvalidPayload,
            ));
        }
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let kind = i64::from(command.operation_kind);
        let inserted = sqlx::query(
            "INSERT INTO aequora_runtime_side_effect_results (tenant_id,intent_id,operation_kind,payload)
             VALUES ($1,$2,$3,$4) ON CONFLICT (tenant_id,intent_id) DO NOTHING",
        )
        .bind(tenant.as_uuid())
        .bind(intent_id.as_uuid())
        .bind(kind)
        .bind(&command.payload)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?
        .rows_affected()
            == 1;
        if !inserted {
            let existing: (i64, Vec<u8>) = sqlx::query_as(
                "SELECT operation_kind,payload FROM aequora_runtime_side_effect_results
                 WHERE tenant_id=$1 AND intent_id=$2",
            )
            .bind(tenant.as_uuid())
            .bind(intent_id.as_uuid())
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
            if existing != (kind, command.payload) {
                return Err(SideEffectStoreError::IntentConflict);
            }
        }
        tx.commit().await.map_err(db_error)?;
        Ok(inserted)
    }

    /// Submits up to 64 queued commands for one tenant. Use the final intent ID to continue
    /// a scan and start each polling round without a cursor so failed submissions can retry.
    ///
    /// The sink uses the normal Tx B ledger and may see the same command again after an
    /// ambiguous reply, a loss of authority, or a concurrent submission. A queue item
    /// remains pending until a successful reply is recorded under the current authority.
    ///
    /// # Errors
    /// Rejects invalid limits and listing failures. Individual submission failures are returned
    /// with their intent IDs and leave those commands pending.
    pub async fn deliver_provider_result_page(
        &self,
        tenant: TenantId,
        after: Option<SideEffectIntentId>,
        limit: u16,
        sink: &(impl AuthoritativeOperationSink + ?Sized),
    ) -> Result<Vec<ProviderResultDelivery>, SideEffectStoreError> {
        if !(1..=64).contains(&limit) {
            return Err(SideEffectStoreError::StateConflict);
        }
        let ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT intent_id FROM aequora_runtime_side_effect_results
             WHERE tenant_id=$1 AND NOT submitted AND intent_id > $2 ORDER BY intent_id LIMIT $3",
        )
        .bind(tenant.as_uuid())
        .bind(after.map_or(Uuid::nil(), SideEffectIntentId::as_uuid))
        .bind(i64::from(limit))
        .fetch_all(self.jobs.pool())
        .await
        .map_err(db_error)?;
        let mut delivered = Vec::with_capacity(ids.len());
        for id in ids {
            let intent_id = SideEffectIntentId::from_uuid(id);
            let result = self
                .deliver_queued_provider_result(tenant, intent_id, sink)
                .await;
            delivered.push(ProviderResultDelivery { intent_id, result });
        }
        Ok(delivered)
    }

    async fn deliver_queued_provider_result(
        &self,
        tenant: TenantId,
        intent_id: SideEffectIntentId,
        sink: &(impl AuthoritativeOperationSink + ?Sized),
    ) -> Result<(), SideEffectStoreError> {
        let Some((kind, payload)): Option<(i64, Vec<u8>)> = sqlx::query_as(
            "SELECT operation_kind,payload FROM aequora_runtime_side_effect_results
             WHERE tenant_id=$1 AND intent_id=$2 AND NOT submitted",
        )
        .bind(tenant.as_uuid())
        .bind(intent_id.as_uuid())
        .fetch_optional(self.jobs.pool())
        .await
        .map_err(db_error)?
        else {
            return Ok(());
        };
        let intent = self.load_intent(intent_id, tenant).await?;
        sink.submit_result(AuthoritativeResultOperation {
            tenant_id: tenant,
            intent_id,
            caused_by_operation_id: intent.operation_id,
            correlation_id: intent.correlation_id,
            operation_kind: u32::try_from(kind).map_err(|_| SideEffectStoreError::StateConflict)?,
            payload,
        })
        .await?;
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        sqlx::query(
            "UPDATE aequora_runtime_side_effect_results SET submitted=TRUE
             WHERE tenant_id=$1 AND intent_id=$2 AND NOT submitted",
        )
        .bind(tenant.as_uuid())
        .bind(intent_id.as_uuid())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }
}
