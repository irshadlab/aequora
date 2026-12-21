//! Exact PostgreSQL job admin targets and durable transition receipts.

use crate::side_effect_store::{decode_execution, decode_intent};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    jobs::{AdminAction as JobAction, JobState},
    side_effects::{SideEffectExecutionState, SideEffectIntentId},
};
use aequora_types::{JobId, TenantId};
use sqlx::{Postgres, Row, Transaction};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, lock_operation, require_audit,
};
use crate::job_store::{
    StoredJob, admin_transition, database_now, load_job, schedule_provider_reconciliation,
};

pub(crate) const MIGRATION_0049: &str = r"
CREATE TABLE aequora_admin_job_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL
);
";

pub(crate) const MIGRATION_0050: &str = r"
ALTER TABLE aequora_runtime_side_effect_intents
    ADD COLUMN lookup_only_by uuid REFERENCES aequora_admin_job_receipts(operation_id);
";

pub(crate) const MIGRATION_0052: &str = r"
ALTER TABLE aequora_runtime_side_effect_intents
    ADD COLUMN lookup_revision bigint NOT NULL DEFAULT 0 CHECK (lookup_revision >= 0);
CREATE FUNCTION aequora_guard_provider_lookup_write() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF (OLD.lookup_only_by IS NOT NULL OR NEW.lookup_only_by IS NOT NULL)
        AND NEW.lookup_revision <> OLD.lookup_revision + 1 THEN
        RAISE check_violation USING MESSAGE='lookup-only intent requires fenced lookup writer';
    END IF;
    RETURN NEW;
END;
$body$;
CREATE TRIGGER aequora_provider_lookup_write
    BEFORE UPDATE OF execution,execution_fence ON aequora_runtime_side_effect_intents
    FOR EACH ROW EXECUTE FUNCTION aequora_guard_provider_lookup_write();
";

pub(super) const fn supports(command: &AdminCommand) -> bool {
    matches!(
        command,
        AdminCommand::CancelJob { .. }
            | AdminCommand::QuarantineJob { .. }
            | AdminCommand::RetryJob { .. }
            | AdminCommand::ReconcileJob { .. }
    )
}

fn command_target(
    command: &AdminCommand,
) -> Result<(&AdminTarget, JobId, TenantId, JobAction), AdminError> {
    let (target, job, action) = match command {
        AdminCommand::CancelJob { target, job_id } => (target, *job_id, JobAction::Cancel),
        AdminCommand::QuarantineJob { target, job_id } => (target, *job_id, JobAction::Quarantine),
        AdminCommand::RetryJob { target, job_id } => (target, *job_id, JobAction::Retry),
        AdminCommand::ReconcileJob { target, job_id } => (target, *job_id, JobAction::Release),
        _ => return Err(AdminError::InvalidTarget),
    };
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let kind = if matches!(action, JobAction::Release) {
        "postgres-provider-reconciliation"
    } else {
        "postgres-job"
    };
    if target.kind != kind {
        return Err(AdminError::InvalidTarget);
    }
    Ok((target, job, tenant, action))
}

#[derive(Clone, Copy)]
enum ReconciliationEvidence {
    SideEffect(blake3::Hash),
    DurableGovernance(blake3::Hash),
}
impl ReconciliationEvidence {
    fn digest(self) -> blake3::Hash {
        match self {
            Self::SideEffect(hash) | Self::DurableGovernance(hash) => hash,
        }
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Loads an authority and state-bound target for a job admin command.
    ///
    /// # Errors
    /// Rejects missing jobs, stale authority and storage failures.
    pub fn job_admin_target(
        &self,
        tenant: TenantId,
        job: JobId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let stored = load_job(&mut tx, job, Some(tenant))
                .await
                .map_err(|_| AdminError::InvalidTarget)?;
            self.target_for_job(&stored)
        })
    }

    /// Loads a target bound to the failed or quarantined job and exact uncertain provider evidence.
    ///
    /// # Errors
    /// Rejects missing intent, unsupported job state, final results, and storage failures.
    pub fn job_reconciliation_target(
        &self,
        tenant: TenantId,
        job: JobId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let evidence = locked_reconciliation_evidence(&mut tx, tenant, job).await?;
            let stored = load_job(&mut tx, job, Some(tenant))
                .await
                .map_err(|_| AdminError::InvalidTarget)?;
            self.reconciliation_target(&stored, evidence)
        })
    }

    fn reconciliation_target(
        &self,
        stored: &StoredJob,
        evidence: ReconciliationEvidence,
    ) -> Result<AdminTarget, AdminError> {
        if !matches!(stored.job.state, JobState::Failed | JobState::Quarantined) {
            return Err(AdminError::PostconditionNotVerified);
        }
        let mut target = self.target_for_job(stored)?;
        target.kind = "postgres-provider-reconciliation".into();
        target.id.push(':');
        target.id.push_str(&evidence.digest().to_hex());
        Ok(target)
    }

    fn target_for_job(&self, stored: &StoredJob) -> Result<AdminTarget, AdminError> {
        let digest = stored
            .admin_fingerprint()
            .map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(AdminTarget {
            kind: "postgres-job".into(),
            id: format!(
                "{}:{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                stored.job.job_id,
                digest.to_hex()
            ),
            tenant_id: Some(stored.job.tenant_id),
        })
    }

    pub(super) fn job_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, job, tenant, transition) = command_target(command)?;
        let current = if matches!(transition, JobAction::Release) {
            self.job_reconciliation_target(tenant, job)?
        } else {
            self.job_admin_target(tenant, job)?
        };
        if current != *target {
            return Err(AdminError::PlanStale);
        }
        let fingerprint = blake3::hash(target.id.as_bytes());
        let version = fingerprint.as_bytes()[..8]
            .try_into()
            .map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: u64::from_le_bytes(version),
        })
    }

    pub(super) fn execute_job_admin(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, job, tenant, transition) = command_target(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if receipt_matches(&mut tx, &record, job, tenant).await? && record.action == *action {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing || record.action != *action
                || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let reconcile = matches!(transition, JobAction::Release);
            // Provider execution always locks intent before job.
            let evidence = if reconcile {
                Some(locked_reconciliation_evidence(&mut tx, tenant, job).await?)
            } else { None };
            let mut stored = load_job(&mut tx, job, Some(tenant)).await.map_err(|_| AdminError::InvalidTarget)?;
            let current = if let Some(evidence) = evidence {
                self.reconciliation_target(&stored, evidence)?
            } else { self.target_for_job(&stored)? };
            if current != *target {
                return Err(AdminError::PlanStale);
            }
            let now = database_now(&mut tx).await.map_err(|_| AdminError::StoreUnavailable)?;
            let reason = u32::from(action.reason as u16);
            if reconcile {
                schedule_provider_reconciliation(&mut tx, &mut stored, reason, now, self.authority.epoch).await
            } else {
                admin_transition(&mut tx, &mut stored, transition, reason, now, self.authority.epoch, self.job_registry.as_deref()).await
            }.map_err(|_| AdminError::PostconditionNotVerified)?;
            sqlx::query("INSERT INTO aequora_admin_job_receipts(operation_id, action_digest, tenant_id, job_id) VALUES ($1,$2,$3,$4)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(tenant.as_uuid()).bind(job.as_uuid())
                .execute(&mut *tx).await.map_err(db_error)?;
            if matches!(evidence,Some(ReconciliationEvidence::SideEffect(_))) {
                let changed = sqlx::query("UPDATE aequora_runtime_side_effect_intents SET lookup_only_by=$1 WHERE tenant_id=$2 AND job_id=$3")
                    .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(job.as_uuid())
                    .execute(&mut *tx).await.map_err(db_error)?;
                if changed.rows_affected() != 1 { return Err(AdminError::StoreContract); }
            }
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_job_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        let (_, job, tenant, _) = command_target(&record.action.command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record, job, tenant).await
        })
    }
}

async fn locked_reconciliation_evidence(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    job: JobId,
) -> Result<ReconciliationEvidence, AdminError> {
    let row = sqlx::query("SELECT intent_id,intent,job_id,execution,execution_fence,lookup_only_by
        FROM aequora_runtime_side_effect_intents WHERE tenant_id=$1 AND job_id=$2 FOR NO KEY UPDATE")
        .bind(tenant.as_uuid()).bind(job.as_uuid()).fetch_optional(&mut **tx).await
        .map_err(db_error)?;
    let Some(row) = row else {
        if let Some(evidence) =
            super::promotion::promotion_job_reconciliation_evidence(tx, tenant, job).await?
        {
            return Ok(ReconciliationEvidence::DurableGovernance(evidence));
        }
        if let Some(evidence) =
            super::reviewed_governance::governance_job_reconciliation_evidence(tx, tenant, job)
                .await?
        {
            return Ok(ReconciliationEvidence::DurableGovernance(evidence));
        }
        return Err(AdminError::InvalidTarget);
    };
    let id = SideEffectIntentId::from_uuid(row.try_get("intent_id").map_err(db_error)?);
    let intent =
        decode_intent(&row, id, tenant).map_err(|_| AdminError::PostconditionNotVerified)?;
    let execution = decode_execution(&row, id)
        .map_err(|_| AdminError::PostconditionNotVerified)?
        .ok_or(AdminError::PostconditionNotVerified)?;
    if !matches!(
        execution.state,
        SideEffectExecutionState::Ambiguous
            | SideEffectExecutionState::Executing
            | SideEffectExecutionState::ManualReview
    ) {
        return Err(AdminError::PostconditionNotVerified);
    }
    let fence: Option<i64> = row.try_get("execution_fence").map_err(db_error)?;
    let previous: Option<sqlx::types::Uuid> = row.try_get("lookup_only_by").map_err(db_error)?;
    let data = postcard::to_allocvec(&(intent, execution, fence, previous))
        .map_err(|_| AdminError::CanonicalEncoding)?;
    Ok(ReconciliationEvidence::SideEffect(blake3::hash(&data)))
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
    job: JobId,
    tenant: TenantId,
) -> Result<bool, AdminError> {
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_admin_job_receipts WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND job_id=$4)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice())
        .bind(tenant.as_uuid()).bind(job.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)
}
