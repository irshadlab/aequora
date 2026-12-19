//! Durable Part 23 scheduling and exact completion evidence for snapshot builds.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_authority::jobs::{
    JobEpochPolicy, JobExecutionRegionPolicy, JobGovernanceMetadata, JobKind, JobPayloadRef,
    JobPayloadSchemaVersion, JobRecord, JobState, NewJob,
};
use aequora_protocol::Partition;
use aequora_types::{
    AuthorityEpoch, AuthorityId, JobId, LineageContext, SnapshotId, SyncScopeId, TenantId,
    scheduler::WorkClass,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    lock_operation, require_audit,
};

pub(crate) const MIGRATION_0057: &str = r"
CREATE TABLE aequora_admin_snapshot_builds (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    job_id uuid NOT NULL UNIQUE REFERENCES aequora_runtime_jobs(job_id),
    request bytea NOT NULL CHECK(octet_length(request)<=4096),
    result_snapshot_id uuid,
    result_sequence bigint,
    CHECK ((result_snapshot_id IS NULL)=(result_sequence IS NULL))
);
";

/// Stable payload for a host-registered snapshot job. The host supplies partition selectors
/// matching the reviewed digest when it executes the job.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotBuildRequest {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub authority_id: AuthorityId,
    pub authority_epoch: AuthorityEpoch,
    pub kind: JobKind,
    pub version: JobPayloadSchemaVersion,
    pub retention_class: u16,
    pub partition_digest: [u8; 32],
}

impl SnapshotBuildRequest {
    pub(crate) fn target(&self) -> AdminTarget {
        AdminTarget {
            kind: "postgres-snapshot-build".into(),
            tenant_id: Some(self.tenant),
            id: format!(
                "{}:{}:{}:{}:{}:{}:{}",
                self.authority_id,
                self.authority_epoch.get(),
                self.scope,
                self.kind.get(),
                self.version.get(),
                self.retention_class,
                blake3::Hash::from(self.partition_digest).to_hex()
            ),
        }
    }
    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::BuildSnapshot { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let mut parts = target.id.split(':');
        let mut field = || parts.next().ok_or(AdminError::InvalidTarget);
        let authority_id = AuthorityId::from_uuid(
            Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
        );
        let authority_epoch =
            AuthorityEpoch::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
                .map_err(|_| AdminError::InvalidTarget)?;
        let scope = SyncScopeId::from_uuid(
            Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
        );
        let kind = JobKind::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
            .map_err(|_| AdminError::InvalidTarget)?;
        let version =
            JobPayloadSchemaVersion::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
                .map_err(|_| AdminError::InvalidTarget)?;
        let retention_class = field()?.parse().map_err(|_| AdminError::InvalidTarget)?;
        let partition_digest = *blake3::Hash::from_hex(field()?)
            .map_err(|_| AdminError::InvalidTarget)?
            .as_bytes();
        let request = Self {
            tenant: target.tenant_id.ok_or(AdminError::InvalidTarget)?,
            scope,
            authority_id,
            authority_epoch,
            kind,
            version,
            retention_class,
            partition_digest,
        };
        if request.target() != *target || retention_class == 0 {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }

    pub(crate) fn partition_digest(partitions: &[Partition]) -> Result<[u8; 32], AdminError> {
        let bytes = postcard::to_allocvec(partitions).map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Binds scope, partition digest and the host's registered job contract to a build request.
    ///
    /// # Errors
    /// Rejects unregistered or external-effect job kinds and invalid retention policy.
    pub fn snapshot_build_target(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        kind: JobKind,
        version: JobPayloadSchemaVersion,
        retention_class: u16,
        partitions: &[Partition],
    ) -> Result<AdminTarget, AdminError> {
        let request = SnapshotBuildRequest {
            tenant,
            scope,
            authority_id: self.authority.authority_id,
            authority_epoch: self.authority.epoch,
            kind,
            version,
            retention_class,
            partition_digest: SnapshotBuildRequest::partition_digest(partitions)?,
        };
        self.build_descriptor(&request)?;
        Ok(request.target())
    }

    fn build_descriptor(
        &self,
        request: &SnapshotBuildRequest,
    ) -> Result<&aequora_authority::jobs::JobDescriptor, AdminError> {
        if request.authority_id != self.authority.authority_id
            || request.authority_epoch != self.authority.epoch
            || request.retention_class == 0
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

    pub(super) fn build_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let request = SnapshotBuildRequest::from_command(command)?;
        self.build_descriptor(&request)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    pub(super) fn execute_snapshot_build(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let request = SnapshotBuildRequest::from_command(&action.command)?;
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
            let existing:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_snapshot_builds WHERE operation_id=$1 AND action_digest=$2 AND job_id=$3)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if existing{return Ok(accepted);}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            let descriptor=self.build_descriptor(&request)?;
            let registry=self.job_registry.clone().ok_or(AdminError::PostconditionNotVerified)?;
            let bytes=postcard::to_allocvec(&request).map_err(|_|AdminError::CanonicalEncoding)?;
            enqueue_admin_job(&mut tx,&crate::job_store::PostgresJobStore::new(self.pool.clone(),self.authority,registry),
                AdminJobSpec{job_id,tenant:request.tenant,kind:request.kind,version:request.version,retention_class:request.retention_class,payload:JobPayloadRef::Inline(bytes.clone()),required_capabilities:descriptor.required_capabilities.clone(),epoch:self.authority.epoch}).await?;
            sqlx::query("INSERT INTO aequora_admin_snapshot_builds(operation_id,action_digest,job_id,request) VALUES($1,$2,$3,$4)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).bind(bytes).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(accepted)
        })
    }

    pub(super) fn verifies_build_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        let request = SnapshotBuildRequest::from_command(&record.action.command)?;
        if record.action.digest()? != record.payload_digest {
            return Ok(false);
        }
        self.runtime.wait(async {
            let bytes=postcard::to_allocvec(&request).map_err(|_|AdminError::CanonicalEncoding)?;
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_snapshot_builds b JOIN aequora_snapshot_publication_roots r ON r.tenant_id=$4 AND r.snapshot_id=b.result_snapshot_id WHERE b.operation_id=$1 AND b.action_digest=$2 AND b.request=$3 AND b.result_sequence IS NOT NULL)")
                .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(bytes).bind(request.tenant.as_uuid()).fetch_one(&self.pool).await.map_err(db_error)
        })
    }
}

pub(super) struct AdminJobSpec {
    pub job_id: JobId,
    pub tenant: TenantId,
    pub kind: JobKind,
    pub version: JobPayloadSchemaVersion,
    pub retention_class: u16,
    pub payload: JobPayloadRef,
    pub required_capabilities:
        std::collections::BTreeSet<aequora_authority::jobs::WorkerCapability>,
    pub epoch: AuthorityEpoch,
}
pub(super) async fn enqueue_admin_job(
    tx: &mut Transaction<'_, Postgres>,
    store: &crate::job_store::PostgresJobStore,
    spec: AdminJobSpec,
) -> Result<(), AdminError> {
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    let job = NewJob {
        job: JobRecord {
            job_id: spec.job_id,
            tenant_id: spec.tenant,
            kind: spec.kind,
            state: JobState::Ready,
            priority: WorkClass::Background,
            payload_schema_version: spec.version,
            payload_digest: spec.payload.digest(),
            payload: spec.payload,
            checkpoint: None,
            workflow_id: None,
            lineage: LineageContext::root(),
            attempt_count: 0,
            next_run_at_unix_ms: None,
            deadline_unix_ms: None,
            created_at_unix_ms: now,
            updated_at_unix_ms: now,
            created_under_epoch: Some(spec.epoch),
            epoch_policy: JobEpochPolicy::Revalidate,
            region_policy: JobExecutionRegionPolicy::AuthorityOnly,
            governance: JobGovernanceMetadata {
                retention_class: spec.retention_class,
                contains_personal_data: true,
                legal_hold_eligible: true,
                subject_references: vec![],
                artifact_references: vec![],
            },
        },
        dependencies: vec![],
        required_capabilities: spec.required_capabilities,
    };
    store
        .insert_in_transaction(tx, job)
        .await
        .map_err(|_| AdminError::PostconditionNotVerified)
}

type BuildRow = (Vec<u8>, Option<Uuid>, Option<i64>);
pub(crate) async fn lock_build(
    tx: &mut Transaction<'_, Postgres>,
    job: JobId,
) -> Result<BuildRow, sqlx::Error> {
    sqlx::query_as("SELECT request,result_snapshot_id,result_sequence FROM aequora_admin_snapshot_builds WHERE job_id=$1 FOR UPDATE")
        .bind(job.as_uuid()).fetch_one(&mut **tx).await
}

pub(crate) async fn finish_build(
    tx: &mut Transaction<'_, Postgres>,
    job: JobId,
    snapshot: SnapshotId,
    sequence: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE aequora_admin_snapshot_builds SET result_snapshot_id=$2,result_sequence=$3 WHERE job_id=$1")
        .bind(job.as_uuid()).bind(snapshot.as_uuid()).bind(sequence).execute(&mut **tx).await?;
    Ok(())
}
