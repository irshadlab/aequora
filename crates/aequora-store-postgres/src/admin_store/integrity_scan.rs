//! Durable scoped integrity scan scheduling and exact completion evidence.

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    lock_operation, require_audit,
    snapshot_build::{AdminJobSpec, enqueue_admin_job},
};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    jobs::{JobKind, JobPayloadRef, JobPayloadSchemaVersion},
};
use aequora_protocol::integrity::{IntegrityGeneration, IntegritySnapshot, PartitionScheme};
use aequora_types::{AuthorityEpoch, AuthorityId, JobId, SyncScopeId, TenantId};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Uuid};

pub(crate) const MIGRATION_0058: &str = r"
CREATE TABLE aequora_admin_integrity_scans (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    job_id uuid NOT NULL UNIQUE REFERENCES aequora_runtime_jobs(job_id),
    tenant_id uuid NOT NULL,
    request bytea NOT NULL CHECK(octet_length(request)<=4096),
    result bytea CHECK(octet_length(result)<=1048576),
    result_digest bytea CHECK(octet_length(result_digest)=32),
    CHECK((result IS NULL)=(result_digest IS NULL))
);
";

/// Reviewed scan scope and resource bounds, carried by a registered Part 23 job.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IntegrityScanRequest {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub kind: JobKind,
    pub version: JobPayloadSchemaVersion,
    pub retention_class: u16,
    pub generation: IntegrityGeneration,
    pub scheme: PartitionScheme,
    pub max_entities: u32,
    pub max_payload_bytes: u64,
}

impl IntegrityScanRequest {
    fn target(&self) -> AdminTarget {
        AdminTarget {
            kind: "postgres-integrity-scan".into(),
            tenant_id: Some(self.tenant),
            id: format!(
                "{}:{}:{}:{}:{}:{}:{}:{}:{}:{}",
                self.authority_id,
                self.authority_epoch.get(),
                self.scope,
                self.kind.get(),
                self.version.get(),
                self.retention_class,
                self.generation.0,
                self.scheme.bucket_count(),
                self.max_entities,
                self.max_payload_bytes
            ),
        }
    }
    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::ScanIntegrity { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let mut parts = target.id.split(':');
        let mut field = || parts.next().ok_or(AdminError::InvalidTarget);
        let request = Self {
            tenant: target.tenant_id.ok_or(AdminError::InvalidTarget)?,
            authority_id: AuthorityId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            authority_epoch: AuthorityEpoch::new(
                field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            )
            .map_err(|_| AdminError::InvalidTarget)?,
            scope: SyncScopeId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            kind: JobKind::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
                .map_err(|_| AdminError::InvalidTarget)?,
            version: JobPayloadSchemaVersion::new(
                field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            )
            .map_err(|_| AdminError::InvalidTarget)?,
            retention_class: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            generation: IntegrityGeneration(
                field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            ),
            scheme: PartitionScheme::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
                .map_err(|_| AdminError::InvalidTarget)?,
            max_entities: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            max_payload_bytes: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
        };
        request.validate()?;
        if request.target() != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }

    pub(crate) fn validate(&self) -> Result<(), AdminError> {
        if self.retention_class == 0
            || self.generation.0 == 0
            || self.max_entities == 0
            || self.max_payload_bytes == 0
            || i64::try_from(self.max_payload_bytes).is_err()
            || PartitionScheme::new(self.scheme.bucket_count()).is_err()
        {
            return Err(AdminError::InvalidTarget);
        }
        Ok(())
    }
    pub(crate) fn verifies_result(&self, result: &IntegritySnapshot) -> bool {
        result.verify_structure().is_ok()
            && result.manifest.scope == self.scope
            && result.manifest.boundary.scope == self.scope
            && result.manifest.boundary.authority_id == self.authority_id
            && result.manifest.boundary.authority_epoch == self.authority_epoch
            && result.manifest.generation == self.generation
            && result.manifest.partition_count == self.scheme.bucket_count()
            && result.manifest.entity_count <= u64::from(self.max_entities)
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Binds the authority, registry job contract and exact scan limits.
    ///
    /// # Errors
    /// Rejects invalid limits, stale authority or unavailable local job contracts.
    pub fn integrity_scan_target(
        &self,
        request: &IntegrityScanRequest,
    ) -> Result<AdminTarget, AdminError> {
        request.validate()?;
        self.scan_descriptor(request)?;
        Ok(request.target())
    }

    fn scan_descriptor(
        &self,
        request: &IntegrityScanRequest,
    ) -> Result<&aequora_authority::jobs::JobDescriptor, AdminError> {
        if request.authority_id != self.authority.authority_id
            || request.authority_epoch != self.authority.epoch
        {
            return Err(AdminError::PlanStale);
        }
        self.job_registry
            .as_ref()
            .and_then(|r| r.descriptor(request.kind))
            .filter(|d| {
                !d.requires_external_idempotency && d.payload_versions.contains(&request.version)
            })
            .ok_or(AdminError::PostconditionNotVerified)
    }

    pub(super) fn scan_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let request = IntegrityScanRequest::from_command(command)?;
        self.scan_descriptor(&request)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: request.generation.0,
        })
    }

    pub(super) fn execute_integrity_scan(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let request = IntegrityScanRequest::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        let job_id = JobId::from_uuid(id.as_uuid());
        let accepted = ExecutionResult {
            result_code: AdminResultCode::AcceptedAsJob,
            job_id: Some(job_id),
            postcondition_verified: false,
        };
        self.runtime.wait(async {
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action || record.payload_digest!=digest{return Err(AdminError::StoreContract);}
            let existing:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_integrity_scans WHERE operation_id=$1 AND action_digest=$2 AND job_id=$3)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if existing{return Ok(accepted);}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            let descriptor=self.scan_descriptor(&request)?;
            let registry=self.job_registry.clone().ok_or(AdminError::PostconditionNotVerified)?;
            let bytes=postcard::to_allocvec(&request).map_err(|_|AdminError::CanonicalEncoding)?;
            enqueue_admin_job(&mut tx,&crate::job_store::PostgresJobStore::new(self.pool.clone(),self.authority,registry),
                AdminJobSpec{job_id,tenant:request.tenant,kind:request.kind,version:request.version,retention_class:request.retention_class,payload:JobPayloadRef::Inline(bytes.clone()),required_capabilities:descriptor.required_capabilities.clone(),epoch:self.authority.epoch}).await?;
            sqlx::query("INSERT INTO aequora_admin_integrity_scans(operation_id,action_digest,job_id,tenant_id,request) VALUES($1,$2,$3,$4,$5)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).bind(request.tenant.as_uuid()).bind(bytes).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(accepted)
        })
    }

    pub(super) fn verifies_scan_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        let request = IntegrityScanRequest::from_command(&record.action.command)?;
        if record.action.digest()? != record.payload_digest {
            return Ok(false);
        }
        self.runtime.wait(async {
            let bytes=postcard::to_allocvec(&request).map_err(|_|AdminError::CanonicalEncoding)?;
            let result:Option<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT result,result_digest FROM aequora_admin_integrity_scans WHERE operation_id=$1 AND action_digest=$2 AND request=$3 AND result IS NOT NULL")
                .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(bytes).fetch_optional(&self.pool).await.map_err(db_error)?;
            match result{Some((result,digest))=>Ok(decode_result(&request,&result,&digest).is_ok()),None=>Ok(false)}
        })
    }
}

type ScanRow = (Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);
pub(crate) async fn lock_scan(
    tx: &mut Transaction<'_, Postgres>,
    job: JobId,
) -> Result<ScanRow, sqlx::Error> {
    sqlx::query_as("SELECT request,result,result_digest FROM aequora_admin_integrity_scans WHERE job_id=$1 FOR UPDATE").bind(job.as_uuid()).fetch_one(&mut **tx).await
}
pub(crate) fn decode_result(
    request: &IntegrityScanRequest,
    bytes: &[u8],
    digest: &[u8],
) -> Result<IntegritySnapshot, aequora_store::StoreError> {
    if blake3::hash(bytes).as_bytes() != digest {
        return Err(aequora_store::StoreError::permanent(
            "integrity result digest mismatch",
        ));
    }
    let result: IntegritySnapshot = postcard::from_bytes(bytes)
        .map_err(|_| aequora_store::StoreError::permanent("invalid integrity result"))?;
    if !request.verifies_result(&result) {
        return Err(aequora_store::StoreError::permanent(
            "integrity result does not match request",
        ));
    }
    Ok(result)
}
pub(crate) async fn finish_scan(
    tx: &mut Transaction<'_, Postgres>,
    job: JobId,
    result: &IntegritySnapshot,
) -> Result<(), aequora_store::StoreError> {
    let bytes = postcard::to_allocvec(result)
        .map_err(|_| aequora_store::StoreError::permanent("integrity result encoding failed"))?;
    let digest = blake3::hash(&bytes);
    sqlx::query(
        "UPDATE aequora_admin_integrity_scans SET result=$2,result_digest=$3 WHERE job_id=$1",
    )
    .bind(job.as_uuid())
    .bind(bytes)
    .bind(digest.as_bytes().as_slice())
    .execute(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    Ok(())
}
