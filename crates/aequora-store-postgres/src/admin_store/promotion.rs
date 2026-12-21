//! Durable reviewed promotion dispatch across the authority fence transition.
use super::snapshot_build::{AdminJobSpec, enqueue_admin_job};
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    load_live_plan, lock_operation, require_audit,
};
use crate::{
    SqlxPostgresBackend,
    epoch_witness::{
        PhysicalFenceReceipt, PromotionApproval, PromotionHost, TrafficSwitchReceipt,
        orchestrate_promotion,
    },
};
use aequora_authority::{
    AuthorityRuntimeMode, AuthorityState,
    admin::{
        AdminAction, AdminCommand, AdminOperationId, AdminTarget, ExecutionResult, SafetySnapshot,
    },
    jobs::{
        FencedUpdate, JobKind, JobPayloadRef, JobPayloadSchemaVersion, JobRunOutcome, JobState,
        JobStore,
    },
};
use aequora_types::{AuthorityTransitionId, JobId, OperationId, TenantId};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};

pub(crate) const MIGRATION_0078: &str = r"
CREATE TABLE aequora_admin_promotion_stages (
    digest bytea PRIMARY KEY CHECK(octet_length(digest)=32),
    request bytea NOT NULL CHECK(octet_length(request)<=65536)
);
CREATE TABLE aequora_admin_promotion_executions (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    stage_digest bytea NOT NULL REFERENCES aequora_admin_promotion_stages,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    job_id uuid NOT NULL UNIQUE REFERENCES aequora_runtime_jobs(job_id),
    started boolean NOT NULL DEFAULT false
);
";

/// The dedicated control-plane tenant owns the runtime job; the admin command itself is
/// global and requires a global administrative principal.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PromotionAdminRequest {
    pub approval: PromotionApproval,
    pub activated_at_unix_ms: u64,
    pub control_tenant: TenantId,
    pub job_kind: JobKind,
    pub job_version: JobPayloadSchemaVersion,
    pub retention_class: u16,
}
impl PromotionAdminRequest {
    fn force(self) -> bool {
        self.approval
            .plan
            .evaluate()
            .is_ok_and(|outcome| outcome.state.epoch != self.approval.plan.current.epoch)
    }
    fn verify(self) -> Result<(), AdminError> {
        let approval = self.approval;
        if approval.operation_id.as_uuid().is_nil()
            || self.control_tenant.as_uuid().is_nil()
            || self.retention_class == 0
            || self.activated_at_unix_ms < approval.plan.request.created_at_unix_ms
            || approval.expected_witness_epoch < approval.plan.current.epoch
            || !approval.plan.request.manually_approved
            || !approval.plan.request.evidence.old_primary_externally_fenced
            || approval.plan.request.new_instance_id == approval.plan.current.instance_id
            || approval.plan.request.new_instance_id.as_uuid().is_nil()
            || approval.plan.request.created_at_unix_ms < approval.plan.current.updated_at_unix_ms
        {
            return Err(AdminError::InvalidTarget);
        }
        approval
            .plan
            .evaluate()
            .map_err(|_| AdminError::InvalidTarget)?;
        Ok(())
    }
    fn target(self, digest: [u8; 32]) -> AdminTarget {
        AdminTarget {
            kind: if self.force() {
                "postgres-reviewed-force-promotion"
            } else {
                "postgres-reviewed-promotion"
            }
            .into(),
            id: hex::encode(digest),
            tenant_id: None,
        }
    }
}

pub(super) fn supports(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::PromoteAuthority{target} if target.kind=="postgres-reviewed-promotion" && target.tenant_id.is_none())
        || matches!(command,AdminCommand::ForcePromoteAuthority{target} if target.kind=="postgres-reviewed-force-promotion" && target.tenant_id.is_none())
}
fn digest_for(command: &AdminCommand) -> Result<[u8; 32], AdminError> {
    if !supports(command) {
        return Err(AdminError::InvalidTarget);
    }
    hex::decode(&command.target().id)
        .map_err(|_| AdminError::InvalidTarget)?
        .try_into()
        .map_err(|_| AdminError::InvalidTarget)
}
async fn load_stage(
    tx: &mut Transaction<'_, Postgres>,
    digest: [u8; 32],
) -> Result<PromotionAdminRequest, AdminError> {
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT request FROM aequora_admin_promotion_stages WHERE digest=$1")
            .bind(digest.as_slice())
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_error)?
            .ok_or(AdminError::InvalidTarget)?;
    if blake3::hash(&bytes).as_bytes() != &digest {
        return Err(AdminError::StoreContract);
    }
    let request: PromotionAdminRequest = super::decode(&bytes)?;
    request.verify()?;
    Ok(request)
}
async fn state(tx: &mut Transaction<'_, Postgres>) -> Result<AuthorityState, AdminError> {
    let row = sqlx::query("SELECT * FROM aequora_authority_state WHERE singleton=TRUE")
        .fetch_one(&mut **tx)
        .await
        .map_err(db_error)?;
    crate::authority_state_from_row(&row).map_err(|_| AdminError::StoreContract)
}
impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Stages the exact global promotion plan and returns its normal admin target.
    ///
    /// # Errors
    /// Rejects stale authority, invalid promotion class or unsupported job contracts.
    pub fn reviewed_promotion_target(
        &self,
        request: PromotionAdminRequest,
    ) -> Result<AdminTarget, AdminError> {
        request.verify()?;
        self.promotion_descriptor(request)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            if state(&mut tx).await? != request.approval.plan.current {
                return Err(AdminError::PlanStale);
            }
            let bytes = super::encode(&request)?;
            let digest = *blake3::hash(&bytes).as_bytes();
            sqlx::query(
                "INSERT INTO aequora_admin_promotion_stages VALUES($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(digest.as_slice())
            .bind(bytes)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if load_stage(&mut tx, digest).await? != request {
                return Err(AdminError::StoreContract);
            }
            tx.commit().await.map_err(db_error)?;
            Ok(request.target(digest))
        })
    }
    fn promotion_descriptor(
        &self,
        request: PromotionAdminRequest,
    ) -> Result<&aequora_authority::jobs::JobDescriptor, AdminError> {
        self.job_registry
            .as_ref()
            .and_then(|registry| registry.descriptor(request.job_kind))
            .filter(|descriptor| {
                descriptor.requires_external_idempotency
                    && descriptor.payload_versions.contains(&request.job_version)
            })
            .ok_or(AdminError::InvalidTarget)
    }
    pub(super) fn promotion_safety(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let digest = digest_for(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let request = load_stage(&mut tx, digest).await?;
            if request.target(digest) != *command.target()
                || state(&mut tx).await? != request.approval.plan.current
            {
                return Err(AdminError::PlanStale);
            }
            self.promotion_descriptor(request)?;
            Ok(SafetySnapshot {
                authority_epoch: self.authority.epoch,
                policy_generation: ConfigGeneration::INITIAL,
                governance_generation: 1,
                target_version: self.authority.fence_token.get(),
            })
        })
    }
    pub(super) fn execute_promotion_admin(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let digest = digest_for(&action.command)?;
        let id = action.admin_operation_id;
        let job_id = JobId::from_uuid(id.as_uuid());
        let result = ExecutionResult {
            result_code: AdminResultCode::AcceptedAsJob,
            job_id: Some(job_id),
            postcondition_verified: false,
        };
        self.runtime.wait(async {
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action || record.payload_digest!=action.digest()? || record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            let existing:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_promotion_executions WHERE operation_id=$1 AND stage_digest=$2 AND action_digest=$3 AND job_id=$4)").bind(id.as_uuid()).bind(digest.as_slice()).bind(record.payload_digest.as_slice()).bind(job_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if existing{return Ok(result);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            let request=load_stage(&mut tx,digest).await?;
            let plan=load_live_plan(&mut tx,&record).await?;
            if request.approval.operation_id.as_uuid()!=id.as_uuid() || request.target(digest)!=*action.command.target() || state(&mut tx).await?!=request.approval.plan.current || plan.action_digest!=*blake3::hash(&super::encode(&action.command)?).as_bytes() || plan.safety_snapshot!=(SafetySnapshot{authority_epoch:self.authority.epoch,policy_generation:ConfigGeneration::INITIAL,governance_generation:1,target_version:self.authority.fence_token.get()}) {return Err(AdminError::PlanStale);}
            let descriptor=self.promotion_descriptor(request)?;
            let registry=self.job_registry.clone().ok_or(AdminError::InvalidTarget)?;
            enqueue_admin_job(&mut tx,&crate::job_store::PostgresJobStore::new(self.pool.clone(),self.authority,registry),AdminJobSpec{job_id,tenant:request.control_tenant,kind:request.job_kind,version:request.job_version,retention_class:request.retention_class,payload:JobPayloadRef::Inline(digest.to_vec()),required_capabilities:descriptor.required_capabilities.clone(),epoch:self.authority.epoch}).await?;
            sqlx::query("INSERT INTO aequora_admin_promotion_executions(operation_id,stage_digest,action_digest,job_id) VALUES($1,$2,$3,$4)").bind(id.as_uuid()).bind(digest.as_slice()).bind(record.payload_digest.as_slice()).bind(job_id.as_uuid()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(result)
        })
    }
    /// Commits a first promotion dispatch under the live job lease. This is the only entry
    /// point that may authorize a new physical promotion from the admin queue.
    ///
    /// # Errors
    /// Rejects unapproved, stale, unrelated or expired jobs.
    pub async fn start_reviewed_promotion(&self, update: FencedUpdate) -> Result<(), AdminError> {
        if update.expected_state != JobState::Running {
            return Err(AdminError::InvalidTarget);
        }
        let mut tx = self.transaction().await?;
        let (stored, _, _) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        let id = AdminOperationId::from_uuid(update.job_id.as_uuid());
        let (record, request, started) = promotion_execution(&mut tx, id).await?;
        if record.status != AdminOperationStatus::Executing
            || stored.job.tenant_id != request.control_tenant
            || stored.job.kind != request.job_kind
            || stored.job.payload_schema_version != request.job_version
            || !stored.requires_external_idempotency
            || stored.job.payload
                != JobPayloadRef::Inline(digest_for(&record.action.command)?.to_vec())
        {
            return Err(AdminError::StoreContract);
        }
        if !started {
            if state(&mut tx).await? != request.approval.plan.current {
                return Err(AdminError::PlanStale);
            }
            load_live_plan(&mut tx, &record).await?;
            sqlx::query("UPDATE aequora_admin_promotion_executions SET started=true WHERE operation_id=$1 AND started=false").bind(id.as_uuid()).execute(&mut *tx).await.map_err(db_error)?;
        }
        crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        tx.commit().await.map_err(db_error)?;
        Ok(())
    }
    /// Resumes only an already dispatched operation. The independent witness and host enforce
    /// physical fencing and monotonic routing after the original writer lease is gone.
    ///
    /// # Errors
    /// Rejects undispatched, superseded or unverified promotions.
    pub async fn resume_reviewed_promotion(
        &self,
        id: AdminOperationId,
        witness: &PgPool,
        host: &dyn PromotionHost,
    ) -> Result<AuthorityState, AdminError> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        let (record, request, started) = promotion_execution(&mut tx, id).await?;
        if !started || record.status != AdminOperationStatus::Executing {
            return Err(AdminError::PostconditionNotVerified);
        }
        tx.commit().await.map_err(db_error)?;
        orchestrate_promotion(
            &SqlxPostgresBackend::from_pool(self.pool.clone()),
            witness,
            request.approval,
            request.activated_at_unix_ms,
            host,
        )
        .await
        .map_err(|error| super::store_error(&error))
    }
    /// Completes the runtime job with a current lease on the activated authority after verifying
    /// the exact durable physical fence and switch proof.
    ///
    /// # Errors
    /// Rejects missing promotion evidence and stale job leases.
    pub async fn finish_reviewed_promotion_job(
        &self,
        update: FencedUpdate,
    ) -> Result<(), AdminError> {
        let id = AdminOperationId::from_uuid(update.job_id.as_uuid());
        let mut tx = self.transaction().await?;
        let (stored, _, _) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        let (record, request, started) = promotion_execution(&mut tx, id).await?;
        if stored.job.tenant_id != request.control_tenant
            || stored.job.kind != request.job_kind
            || stored.job.payload_schema_version != request.job_version
            || !stored.requires_external_idempotency
            || stored.job.payload
                != JobPayloadRef::Inline(digest_for(&record.action.command)?.to_vec())
            || !started
            || !verify_promotion_receipt(&mut tx, &record, request).await?
        {
            return Err(AdminError::PostconditionNotVerified);
        }
        tx.commit().await.map_err(db_error)?;
        let registry = self.job_registry.clone().ok_or(AdminError::InvalidTarget)?;
        crate::job_store::PostgresJobStore::new(self.pool.clone(), self.authority, registry)
            .finish(update, JobRunOutcome::Completed { result: None })
            .await
            .map_err(|_| AdminError::PlanStale)
    }
    pub(super) fn verifies_promotion_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let (stored, request, started) =
                promotion_execution(&mut tx, record.action.admin_operation_id).await?;
            if !started || stored != *record {
                return Ok(false);
            }
            verify_promotion_receipt(&mut tx, record, request).await
        })
    }
}
async fn promotion_execution(
    tx: &mut Transaction<'_, Postgres>,
    id: AdminOperationId,
) -> Result<(AdminOperationRecord, PromotionAdminRequest, bool), AdminError> {
    let record = lock_operation(tx, id).await?;
    let digest = digest_for(&record.action.command)?;
    let started:bool=sqlx::query_scalar("SELECT started FROM aequora_admin_promotion_executions WHERE operation_id=$1 AND stage_digest=$2 AND action_digest=$3 AND job_id=$1").bind(id.as_uuid()).bind(digest.as_slice()).bind(record.payload_digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
    let request = load_stage(tx, digest).await?;
    if record.action.digest()? != record.payload_digest
        || request.target(digest) != *record.action.command.target()
        || request.approval.operation_id.as_uuid() != id.as_uuid()
    {
        return Err(AdminError::StoreContract);
    }
    require_audit(tx, id, AdminAuditEventKind::Executing).await?;
    require_audit(tx, id, AdminAuditEventKind::Approved).await?;
    Ok((record, request, started))
}
async fn verify_promotion_receipt(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
    request: PromotionAdminRequest,
) -> Result<bool, AdminError> {
    let approval = request.approval;
    let id = record.action.admin_operation_id;
    let digest = blake3::hash(&super::encode(&(
        approval.operation_id,
        approval.expected_witness_epoch,
        approval.plan,
        request.activated_at_unix_ms,
    ))?);
    let row:Option<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT fence_receipt,traffic_receipt FROM aequora_promotion_host_receipts WHERE operation_id=$1 AND approval_digest=$2 AND traffic_receipt IS NOT NULL").bind(id.as_uuid()).bind(digest.as_bytes().as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((fence, traffic)) = row else {
        return Ok(false);
    };
    let fence: PhysicalFenceReceipt = super::decode(&fence)?;
    let traffic: TrafficSwitchReceipt = super::decode(&traffic)?;
    let mut expected = approval
        .plan
        .evaluate()
        .map_err(|_| AdminError::StoreContract)?;
    let transition = AuthorityTransitionId::from_uuid(id.as_uuid());
    let epoch = if request.force() {
        approval
            .expected_witness_epoch
            .checked_next()
            .ok_or(AdminError::StoreContract)?
    } else {
        approval.plan.current.epoch
    };
    expected.state.epoch = epoch;
    expected.state.transition_id = transition;
    expected.state.runtime_mode = AuthorityRuntimeMode::Serving;
    expected.state.updated_at_unix_ms = request.activated_at_unix_ms;
    expected.transition.transition_id = transition;
    expected.transition.new_epoch = epoch;
    let valid = fence.operation_id == OperationId::from_uuid(id.as_uuid())
        && fence.previous == approval.plan.current
        && fence.evidence_digest != [0; 32]
        && traffic.operation_id == fence.operation_id
        && traffic.serving == expected.state
        && traffic.evidence_digest != [0; 32];
    if !valid {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_authority_transitions WHERE transition_id=$1 AND authority_id=$2 AND manifest_digest=$3)").bind(transition.as_uuid()).bind(expected.state.authority_id.as_uuid()).bind(expected.transition.canonical_digest().as_slice()).fetch_one(&mut **tx).await.map_err(db_error)
}

/// Exact positive promotion evidence permits a lookup-only job reconciliation on a later fence.
pub(super) async fn promotion_job_reconciliation_evidence(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    job: JobId,
) -> Result<Option<blake3::Hash>, AdminError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_admin_promotion_executions WHERE job_id=$1)",
    )
    .bind(job.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if !exists {
        return Ok(None);
    }
    let (record, request, started) =
        promotion_execution(tx, AdminOperationId::from_uuid(job.as_uuid())).await?;
    if request.control_tenant != tenant
        || !matches!(
            record.status,
            AdminOperationStatus::Executing | AdminOperationStatus::Completed
        )
        || !started
        || !verify_promotion_receipt(tx, &record, request).await?
    {
        return Err(AdminError::PostconditionNotVerified);
    }
    let (approval,fence,traffic):(Vec<u8>,Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT approval_digest,fence_receipt,traffic_receipt FROM aequora_promotion_host_receipts WHERE operation_id=$1").bind(job.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
    Ok(Some(blake3::hash(&super::encode(&(
        record.payload_digest,
        approval,
        fence,
        traffic,
    ))?)))
}
