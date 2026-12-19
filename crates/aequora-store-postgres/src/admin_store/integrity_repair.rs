//! Reviewed device-bound remote integrity repair handoff and completion evidence.

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    integrity_scan::{IntegrityScanRequest, decode_result},
    load_live_plan, lock_operation, require_audit,
    snapshot_build::{AdminJobSpec, enqueue_admin_job},
};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    executor::AuthContext,
    jobs::{JobKind, JobPayloadRef, JobPayloadSchemaVersion},
};
use aequora_protocol::integrity::{IntegritySnapshot, PartitionScheme, RepairPlan, RepairStrategy};
use aequora_types::{ActorId, DeviceId, JobId, SyncScopeId, TenantId};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};

pub(crate) const MIGRATION_0059: &str = r"
CREATE TABLE aequora_admin_integrity_repairs (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    job_id uuid NOT NULL UNIQUE REFERENCES aequora_runtime_jobs(job_id),
    request bytea NOT NULL CHECK (octet_length(request)<=512),
    evidence bytea NOT NULL CHECK (octet_length(evidence)<=1048576),
    receipt bytea CHECK (octet_length(receipt)<=1048576),
    receipt_digest bytea CHECK (octet_length(receipt_digest)=32),
    CHECK ((receipt IS NULL)=(receipt_digest IS NULL))
);
";

/// Reviewed request targeting one registered replica and one completed authority scan.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct IntegrityRepairRequest {
    pub tenant: TenantId,
    pub actor: ActorId,
    pub device: DeviceId,
    pub binding_generation: u64,
    pub scan: AdminOperationId,
    pub plan: RepairPlan,
    pub kind: JobKind,
    pub version: JobPayloadSchemaVersion,
    pub retention_class: u16,
}

/// Exact dispatch obtained by an authenticated, scope-authorized replica host.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct IntegrityRepairDispatch {
    pub operation: AdminOperationId,
    pub action_digest: [u8; 32],
    pub request: IntegrityRepairRequest,
    pub evidence: IntegritySnapshot,
}

pub use aequora_protocol::integrity::RemoteIntegrityRepairReceipt as IntegrityRepairReceipt;

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, AdminError> {
    postcard::to_allocvec(value).map_err(|_| AdminError::CanonicalEncoding)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, AdminError> {
    postcard::from_bytes(bytes).map_err(|_| AdminError::StoreContract)
}

impl IntegrityRepairRequest {
    fn target(&self) -> Result<AdminTarget, AdminError> {
        let bytes = encode(self)?;
        if self.binding_generation == 0
            || i64::try_from(self.binding_generation).is_err()
            || self.retention_class == 0
            || self.plan.affected_entities.is_empty()
            || self
                .plan
                .affected_entities
                .windows(2)
                .any(|pair| pair[0] >= pair[1])
            || self.plan.strategy != RepairStrategy::ReplaceEntities
            || bytes.len() > 512
        {
            return Err(AdminError::InvalidTarget);
        }
        Ok(AdminTarget {
            kind: "postgres-integrity-repair".into(),
            tenant_id: Some(self.tenant),
            id: hex::encode(bytes),
        })
    }

    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::RepairIntegrity { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        target.validate()?;
        let request: Self =
            decode(&hex::decode(&target.id).map_err(|_| AdminError::InvalidTarget)?)?;
        if request.target()? != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }

    fn authenticates(&self, auth: &AuthContext, generation: u64, scope: SyncScopeId) -> bool {
        self.tenant == auth.tenant_id
            && self.actor == auth.actor_id
            && self.device == auth.device_id
            && self.binding_generation == generation
            && self.plan.boundary.scope == scope
    }
}

async fn require_active_binding(
    tx: &mut Transaction<'_, Postgres>,
    request: &IntegrityRepairRequest,
) -> Result<(), AdminError> {
    // Serialize against suspension (even when a tenant has no policy row yet).
    sqlx::query(
        "SELECT singleton FROM aequora_authority_write_fence WHERE singleton=TRUE FOR SHARE",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let active: Option<i32> = sqlx::query_scalar("SELECT 1 FROM aequora_devices
        WHERE tenant_id=$1 AND actor_id=$2 AND device_id=$3 AND binding_generation=$4 AND status='active'
        AND NOT EXISTS(SELECT 1 FROM aequora_admin_tenant_access WHERE tenant_id=$1 AND mode='suspended') FOR SHARE")
        .bind(request.tenant.as_uuid()).bind(request.actor.as_uuid()).bind(request.device.as_uuid())
        .bind(i64::try_from(request.binding_generation).map_err(|_| AdminError::InvalidTarget)?)
        .fetch_optional(&mut **tx).await.map_err(db_error)?;
    if active.is_none() {
        return Err(AdminError::Forbidden);
    }
    Ok(())
}

async fn scan_evidence(
    tx: &mut Transaction<'_, Postgres>,
    request: &IntegrityRepairRequest,
) -> Result<IntegritySnapshot, AdminError> {
    let (scan, result, digest): (Vec<u8>, Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT request,result,result_digest FROM aequora_admin_integrity_scans
        WHERE operation_id=$1 AND tenant_id=$2 AND result IS NOT NULL",
    )
    .bind(request.scan.as_uuid())
    .bind(request.tenant.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(AdminError::PostconditionNotVerified)?;
    let scan: IntegrityScanRequest = decode(&scan)?;
    scan.validate()?;
    let evidence =
        decode_result(&scan, &result, &digest).map_err(|_| AdminError::PostconditionNotVerified)?;
    if scan.tenant != request.tenant
        || evidence.manifest.boundary != request.plan.boundary
        || evidence.manifest.generation != aequora_protocol::integrity::CURRENT_INTEGRITY_GENERATION
    {
        return Err(AdminError::PlanStale);
    }
    Ok(evidence)
}

fn verifies_receipt(dispatch: &IntegrityRepairDispatch, receipt: &IntegrityRepairReceipt) -> bool {
    let authority = &dispatch.evidence;
    let after = &receipt.after;
    if receipt.action_digest != dispatch.action_digest
        || receipt.repair_id != dispatch.request.plan.repair_id
        || authority.verify_structure().is_err()
        || after.verify_structure().is_err()
        || after.manifest.boundary != authority.manifest.boundary
        || after.manifest.scope != authority.manifest.scope
        || after.manifest.generation != authority.manifest.generation
        || after.manifest.partition_count != authority.manifest.partition_count
    {
        return false;
    }
    let Ok(scheme) = PartitionScheme::new(authority.manifest.partition_count) else {
        return false;
    };
    dispatch
        .request
        .plan
        .affected_entities
        .iter()
        .all(|entity| {
            usize::try_from(scheme.partition(*entity).0)
                .is_ok_and(|index| after.partitions.get(index) == authority.partitions.get(index))
        })
}

type RepairRow = (Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

async fn load_dispatch(
    tx: &mut Transaction<'_, Postgres>,
    operation: AdminOperationId,
) -> Result<(IntegrityRepairDispatch, Option<Vec<u8>>, Option<Vec<u8>>), AdminError> {
    let record = lock_operation(tx, operation).await?;
    let (digest, request, evidence, receipt, receipt_digest): RepairRow = sqlx::query_as(
        "SELECT action_digest,request,evidence,receipt,receipt_digest FROM aequora_admin_integrity_repairs
         WHERE operation_id=$1 FOR UPDATE")
        .bind(operation.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?
        .ok_or(AdminError::InvalidTarget)?;
    let dispatch = IntegrityRepairDispatch {
        operation,
        action_digest: digest.try_into().map_err(|_| AdminError::StoreContract)?,
        request: decode(&request)?,
        evidence: decode(&evidence)?,
    };
    dispatch.request.target()?;
    if record.payload_digest != dispatch.action_digest
        || record.action.digest()? != dispatch.action_digest
        || IntegrityRepairRequest::from_command(&record.action.command)? != dispatch.request
        || dispatch.evidence != scan_evidence(tx, &dispatch.request).await?
    {
        return Err(AdminError::StoreContract);
    }
    require_audit(tx, operation, AdminAuditEventKind::Executing).await?;
    Ok((dispatch, receipt, receipt_digest))
}

async fn require_running_job(
    tx: &mut Transaction<'_, Postgres>,
    operation: AdminOperationId,
) -> Result<(), AdminError> {
    let active: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM aequora_runtime_jobs WHERE job_id=$1 AND state='running'
         AND lease_expires_ms > EXTRACT(EPOCH FROM clock_timestamp())*1000 FOR SHARE",
    )
    .bind(operation.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if active.is_none() {
        return Err(AdminError::PostconditionNotVerified);
    }
    Ok(())
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns a bounded plan target for a completed scan and active registered replica.
    /// # Errors
    /// Rejects stale scan or binding, missing job registration or invalid request.
    pub fn integrity_repair_target(
        &self,
        request: &IntegrityRepairRequest,
    ) -> Result<AdminTarget, AdminError> {
        let target = request.target()?;
        self.repair_safety_snapshot(&AdminCommand::RepairIntegrity {
            target: target.clone(),
        })?;
        Ok(target)
    }

    fn repair_descriptor(
        &self,
        request: &IntegrityRepairRequest,
    ) -> Result<&aequora_authority::jobs::JobDescriptor, AdminError> {
        if request.plan.boundary.authority_id != self.authority.authority_id
            || request.plan.boundary.authority_epoch != self.authority.epoch
        {
            return Err(AdminError::PlanStale);
        }
        self.job_registry
            .as_ref()
            .and_then(|registry| registry.descriptor(request.kind))
            .filter(|descriptor| {
                !descriptor.requires_external_idempotency
                    && descriptor.payload_versions.contains(&request.version)
            })
            .ok_or(AdminError::PostconditionNotVerified)
    }

    pub(super) fn repair_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let request = IntegrityRepairRequest::from_command(command)?;
        self.repair_descriptor(&request)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            require_active_binding(&mut tx, &request).await?;
            scan_evidence(&mut tx, &request).await?;
            Ok(SafetySnapshot {
                authority_epoch: self.authority.epoch,
                policy_generation: ConfigGeneration::INITIAL,
                governance_generation: 1,
                target_version: request.binding_generation,
            })
        })
    }

    pub(super) fn execute_integrity_repair(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let request = IntegrityRepairRequest::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        let job_id = JobId::from_uuid(id.as_uuid());
        let accepted = ExecutionResult {
            result_code: AdminResultCode::AcceptedAsJob,
            job_id: Some(job_id),
            postcondition_verified: false,
        };
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action != *action || record.payload_digest != digest { return Err(AdminError::StoreContract); }
            let existing: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_integrity_repairs WHERE operation_id=$1 AND action_digest=$2 AND job_id=$3)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if existing { return Ok(accepted); }
            if record.status != AdminOperationStatus::Executing { return Err(AdminError::StoreContract); }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let plan = load_live_plan(&mut tx, &record).await?;
            if plan.action_digest != *blake3::hash(&encode(&action.command)?).as_bytes()
                || plan.safety_snapshot != (SafetySnapshot { authority_epoch:self.authority.epoch,
                    policy_generation:ConfigGeneration::INITIAL,governance_generation:1,target_version:request.binding_generation })
            { return Err(AdminError::PlanStale); }
            let descriptor = self.repair_descriptor(&request)?;
            require_active_binding(&mut tx, &request).await?;
            let evidence = scan_evidence(&mut tx, &request).await?;
            let bytes = encode(&request)?;
            let registry = self.job_registry.clone().ok_or(AdminError::PostconditionNotVerified)?;
            enqueue_admin_job(&mut tx, &crate::job_store::PostgresJobStore::new(self.pool.clone(),self.authority,registry),
                AdminJobSpec { job_id, tenant:request.tenant,kind:request.kind,version:request.version,retention_class:request.retention_class,
                    payload:JobPayloadRef::Inline(bytes.clone()),required_capabilities:descriptor.required_capabilities.clone(),epoch:self.authority.epoch }).await?;
            sqlx::query("INSERT INTO aequora_admin_integrity_repairs(operation_id,action_digest,job_id,request,evidence) VALUES($1,$2,$3,$4,$5)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).bind(bytes).bind(encode(&evidence)?)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(accepted)
        })
    }

    async fn authorized_running_dispatch(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        operation: AdminOperationId,
        auth: &AuthContext,
        generation: u64,
        authorized_scope: SyncScopeId,
    ) -> Result<IntegrityRepairDispatch, AdminError> {
        let (dispatch, _, _) = load_dispatch(tx, operation).await?;
        if !dispatch
            .request
            .authenticates(auth, generation, authorized_scope)
        {
            return Err(AdminError::Forbidden);
        }
        self.repair_descriptor(&dispatch.request)?;
        require_active_binding(tx, &dispatch.request).await?;
        let record = lock_operation(tx, operation).await?;
        if record.status != AdminOperationStatus::Executing {
            return Err(AdminError::StoreContract);
        }
        require_running_job(tx, operation).await?;
        Ok(dispatch)
    }

    /// Reads only reviewed metadata for recovery of an already committed replica receipt,
    /// even when the original authoritative canonical payload boundary is no longer current.
    /// The host must verify credentials and scope authorization on this request.
    ///
    /// # Errors
    /// Rejects wrong recipient, stale authority, missing live job or revoked binding.
    pub fn remote_integrity_repair_manifest(
        &self,
        operation: AdminOperationId,
        auth: &AuthContext,
        generation: u64,
        authorized_scope: SyncScopeId,
    ) -> Result<IntegrityRepairDispatch, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let dispatch = self
                .authorized_running_dispatch(&mut tx, operation, auth, generation, authorized_scope)
                .await?;
            tx.commit().await.map_err(db_error)?;
            Ok(dispatch)
        })
    }

    /// Reads a dispatch only for the authenticated device and host-authorized scope.
    /// The transport must derive identity and generation from verified credentials.
    /// # Errors
    /// Rejects wrong recipient, revoked binding, suspended tenant, or stale authority.
    pub fn remote_integrity_repair_dispatch(
        &self,
        operation: AdminOperationId,
        auth: &AuthContext,
        generation: u64,
        authorized_scope: SyncScopeId,
    ) -> Result<
        (
            IntegrityRepairDispatch,
            Vec<aequora_protocol::integrity::CanonicalEntity>,
        ),
        AdminError,
    > {
        self.runtime.wait(async {
            let mut tx = self.pool.begin().await.map_err(db_error)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            crate::lock_authority_for_write(&mut tx, self.authority)
                .await
                .map_err(|error| super::store_error(&error))?;
            let dispatch = self
                .authorized_running_dispatch(&mut tx, operation, auth, generation, authorized_scope)
                .await?;
            let scheme = PartitionScheme::new(dispatch.evidence.manifest.partition_count)
                .map_err(|_| AdminError::StoreContract)?;
            let partitions: Vec<_> = dispatch
                .request
                .plan
                .affected_entities
                .iter()
                .map(|entity| scheme.partition(*entity))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            let data = crate::integrity_scan_partition_data_in_transaction(
                &mut tx,
                self.authority,
                dispatch.request.tenant,
                dispatch.request.scan,
                &partitions,
            )
            .await
            .map_err(|error| super::store_error(&error))?;
            tx.commit().await.map_err(db_error)?;
            Ok((dispatch, data))
        })
    }

    /// Persists the authenticated replica's exact post-repair evidence, once.
    /// The host must verify credentials and scope authorization on this request.
    /// # Errors
    /// Rejects mismatched recipient, receipt, stale binding or changed receipt replay.
    pub fn record_remote_integrity_repair(
        &self,
        operation: AdminOperationId,
        auth: &AuthContext,
        generation: u64,
        authorized_scope: SyncScopeId,
        receipt: &IntegrityRepairReceipt,
    ) -> Result<(), AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let (dispatch, previous, previous_digest) = load_dispatch(&mut tx, operation).await?;
            if !dispatch.request.authenticates(auth, generation, authorized_scope) { return Err(AdminError::Forbidden); }
            self.repair_descriptor(&dispatch.request)?;
            require_active_binding(&mut tx, &dispatch.request).await?;
            if !verifies_receipt(&dispatch, receipt) { return Err(AdminError::PostconditionNotVerified); }
            let bytes = encode(receipt)?;
            let digest = blake3::hash(&bytes);
            if let Some(previous) = previous {
                if previous != bytes || previous_digest.as_deref() != Some(digest.as_bytes().as_slice()) { return Err(AdminError::StoreContract); }
                return Ok(());
            }
            let record = lock_operation(&mut tx, operation).await?;
            if record.status != AdminOperationStatus::Executing { return Err(AdminError::StoreContract); }
            require_running_job(&mut tx, operation).await?;
            sqlx::query("UPDATE aequora_admin_integrity_repairs SET receipt=$2,receipt_digest=$3 WHERE operation_id=$1")
                .bind(operation.as_uuid()).bind(bytes).bind(digest.as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }

    pub(super) fn verifies_repair_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let (dispatch, receipt, digest) =
                load_dispatch(&mut tx, record.action.admin_operation_id).await?;
            let (Some(receipt), Some(digest)) = (receipt, digest) else {
                return Ok(false);
            };
            Ok(dispatch.action_digest == record.payload_digest
                && blake3::hash(&receipt).as_bytes() == digest.as_slice()
                && verifies_receipt(&dispatch, &decode(&receipt)?))
        })
    }
}
