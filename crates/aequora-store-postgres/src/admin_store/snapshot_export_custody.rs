//! Audited, bounded canonical snapshot export custody.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminPrincipal, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, lock_tenant,
    require_audit, store_error,
};
use crate::snapshot_export::{
    SnapshotExportRequest, SnapshotRecordMapper, capture_snapshot_export,
};
use aequora_authority::{
    admin::{
        AdminAction, AdminCommand, AdminOperationId, AdminTarget, ExecutionResult, SafetySnapshot,
    },
    migration::{CanonicalExport, ExportLimits},
};
use aequora_store::SnapshotDescriptor;
use aequora_types::{Cursor, SnapshotId, TenantId, schema::SchemaRegistry};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use std::sync::Arc;

pub(crate) const MIGRATION_0072: &str = r"
CREATE TABLE aequora_admin_snapshot_exports(
 operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
 action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
 tenant_id uuid NOT NULL,snapshot_id uuid NOT NULL,
 publication_root bytea NOT NULL CHECK(octet_length(publication_root)=32),
 artifact bytea CHECK(octet_length(artifact)<=16777216),
 artifact_digest bytea NOT NULL CHECK(octet_length(artifact_digest)=32),
 created_ms bigint NOT NULL CHECK(created_ms>=0),
 expires_ms bigint NOT NULL CHECK(expires_ms>created_ms),
 purge_operation uuid UNIQUE REFERENCES aequora_admin_operations,
 purge_action_digest bytea CHECK(octet_length(purge_action_digest)=32),
 purge_revision bigint,
 CHECK(num_nonnulls(purge_operation,purge_action_digest,purge_revision) IN (0,3)),
 CHECK((artifact IS NULL)=(purge_operation IS NOT NULL))
);
CREATE TABLE aequora_admin_snapshot_export_access(
 access_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 operation_id uuid NOT NULL REFERENCES aequora_admin_snapshot_exports,
 actor text NOT NULL,accessed_ms bigint NOT NULL CHECK(accessed_ms>=0)
);
";

/// Host-provided mapping identity, canonical schema and bounded capture policy.
pub struct SnapshotExportContract {
    pub mapper_digest: [u8; 32],
    pub registry: SchemaRegistry,
    pub source_schema_version: u32,
    pub limits: ExportLimits,
    pub mapper: Arc<dyn SnapshotRecordMapper>,
}
impl SnapshotExportContract {
    fn digest(&self) -> Result<[u8; 32], AdminError> {
        if self.mapper_digest == [0; 32]
            || self.source_schema_version == 0
            || self.limits.max_bytes == 0
            || self.limits.max_bytes > 16 * 1024 * 1024
        {
            return Err(AdminError::InvalidTarget);
        }
        self.registry
            .validate()
            .map_err(|_| AdminError::InvalidTarget)?;
        let bytes = postcard::to_allocvec(&(
            self.mapper_digest,
            &self.registry,
            self.source_schema_version,
            self.limits.max_bytes,
            self.limits.max_chunks,
            self.limits.max_records,
            self.limits.max_records_per_chunk,
        ))
        .map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub struct SnapshotExportCustodyRequest {
    pub tenant: TenantId,
    pub snapshot_id: SnapshotId,
    pub cursor: Cursor,
    pub publication_root: [u8; 32],
    pub contract_digest: [u8; 32],
    pub ttl_ms: u64,
}
impl SnapshotExportCustodyRequest {
    fn target(self) -> Result<AdminTarget, AdminError> {
        if self.ttl_ms == 0
            || self.ttl_ms > 30 * 24 * 60 * 60 * 1000
            || self.publication_root == [0; 32]
            || self.contract_digest == [0; 32]
        {
            return Err(AdminError::InvalidTarget);
        }
        let bytes = postcard::to_allocvec(&self).map_err(|_| AdminError::CanonicalEncoding)?;
        let target = AdminTarget {
            kind: "postgres-snapshot-export".into(),
            tenant_id: Some(self.tenant),
            id: hex::encode(bytes),
        };
        target.validate()?;
        Ok(target)
    }
    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::CreateExport { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let bytes = hex::decode(&target.id).map_err(|_| AdminError::InvalidTarget)?;
        let request: Self = postcard::from_bytes(&bytes).map_err(|_| AdminError::InvalidTarget)?;
        if request.target()? != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }
}
pub(super) fn supports(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::CreateExport{target} if target.kind=="postgres-snapshot-export")
        || supports_purge(command)
}

type CustodyRow = (
    Vec<u8>,
    sqlx::types::Uuid,
    sqlx::types::Uuid,
    Vec<u8>,
    Option<Vec<u8>>,
    Vec<u8>,
    i64,
    i64,
);
async fn read_custody(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<Option<(CanonicalExport, u64)>, AdminError> {
    let request = SnapshotExportCustodyRequest::from_command(&record.action.command)?;
    let row:Option<CustodyRow>=sqlx::query_as("SELECT action_digest,tenant_id,snapshot_id,publication_root,artifact,artifact_digest,created_ms,expires_ms FROM aequora_admin_snapshot_exports WHERE operation_id=$1")
        .bind(record.action.admin_operation_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((digest, tenant, snapshot, root, bytes, hash, created, expiry)) = row else {
        return Ok(None);
    };
    if record.action.digest()? != record.payload_digest
        || digest.as_slice() != record.payload_digest
        || tenant != request.tenant.as_uuid()
        || snapshot != request.snapshot_id.as_uuid()
        || root.as_slice() != request.publication_root
        || u64::try_from(created).ok().is_none_or(|created| {
            created < record.created_at_unix_ms
                || created.checked_add(request.ttl_ms) != u64::try_from(expiry).ok()
        })
    {
        return Err(AdminError::StoreContract);
    }
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    if hash.as_slice() != blake3::hash(&bytes).as_bytes() {
        return Err(AdminError::StoreContract);
    }
    let artifact: CanonicalExport =
        postcard::from_bytes(&bytes).map_err(|_| AdminError::StoreContract)?;
    Ok(Some((
        artifact,
        u64::try_from(expiry).map_err(|_| AdminError::StoreContract)?,
    )))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Builds an audited capture target bound to the registered mapping and publication root.
    ///
    /// # Errors
    /// Rejects unavailable configuration, invalid target or missing publication evidence.
    pub fn snapshot_export_custody_target(
        &self,
        tenant: TenantId,
        snapshot: SnapshotDescriptor,
        publication_root: [u8; 32],
        ttl_ms: u64,
    ) -> Result<AdminTarget, AdminError> {
        let contract = self
            .snapshot_export_contract
            .as_ref()
            .ok_or(AdminError::InvalidTarget)?;
        SnapshotExportCustodyRequest {
            tenant,
            snapshot_id: snapshot.snapshot_id,
            cursor: snapshot.cursor,
            publication_root,
            contract_digest: contract.digest()?,
            ttl_ms,
        }
        .target()
    }
    pub(super) fn snapshot_export_custody_safety(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        if supports_purge(command) {
            return self.snapshot_export_purge_safety(command);
        }
        let request = SnapshotExportCustodyRequest::from_command(command)?;
        let contract = self
            .snapshot_export_contract
            .as_ref()
            .ok_or(AdminError::InvalidTarget)?;
        if request.contract_digest != contract.digest()?
            || request.cursor.authority_id != self.authority.authority_id
            || request.cursor.authority_epoch != self.authority.epoch
        {
            return Err(AdminError::PlanStale);
        }
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: request.cursor.sequence.0,
        })
    }
    pub(super) fn execute_snapshot_export_custody(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        if supports_purge(&action.command) {
            return self.execute_snapshot_export_purge(action);
        }
        let request = SnapshotExportCustodyRequest::from_command(&action.command)?;
        let contract = self
            .snapshot_export_contract
            .as_ref()
            .ok_or(AdminError::InvalidTarget)?;
        self.snapshot_export_custody_safety(&action.command)?;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self
                .pool
                .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ")
                .await
                .map_err(db_error)?;
            crate::lock_authority_for_write(&mut tx, self.authority)
                .await
                .map_err(|error| store_error(&error))?;
            let id = action.admin_operation_id;
            let record = lock_operation(&mut tx, id).await?;
            if record.action != *action || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            if read_custody(&mut tx, &record).await?.is_some() || purged_custody_matches(&mut tx,&record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let result = capture_snapshot_export(
                &mut tx,
                SnapshotExportRequest {
                    tenant: request.tenant,
                    snapshot: SnapshotDescriptor {
                        snapshot_id: request.snapshot_id,
                        cursor: request.cursor,
                    },
                    source_schema_version: contract.source_schema_version,
                    limits: contract.limits,
                },
                &contract.registry,
                contract.mapper.as_ref(),
            )
            .await
            .map_err(|error| store_error(&error))?;
            if result.publication_root != request.publication_root {
                return Err(AdminError::PlanStale);
            }
            let bytes = result
                .artifact
                .encode(contract.limits)
                .map_err(|_| AdminError::PostconditionNotVerified)?;
            let hash = blake3::hash(&bytes);
            let now = crate::job_store::database_now(&mut tx)
                .await
                .map_err(|_| AdminError::StoreUnavailable)?;
            let expires = i64::try_from(
                now.checked_add(request.ttl_ms)
                    .ok_or(AdminError::InvalidTarget)?,
            )
            .map_err(|_| AdminError::InvalidTarget)?;
            sqlx::query(
                "INSERT INTO aequora_admin_snapshot_exports(operation_id,action_digest,tenant_id,snapshot_id,publication_root,artifact,artifact_digest,created_ms,expires_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)",
            )
            .bind(id.as_uuid())
            .bind(digest.as_slice())
            .bind(request.tenant.as_uuid())
            .bind(request.snapshot_id.as_uuid())
            .bind(request.publication_root.as_slice())
            .bind(bytes)
            .bind(hash.as_bytes().as_slice())
            .bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?)
                .bind(expires)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
    /// Returns the exact unexpired canonical export to its original authorized requester.
    ///
    /// # Errors
    /// Rejects unavailable or tampered evidence and unauthorized or expired access.
    pub fn read_snapshot_export_custody(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
    ) -> Result<CanonicalExport, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            record.authorize_completion_recovery(actor,now)?;
            if record.status!=AdminOperationStatus::Completed || record.action.actor.principal_id!=actor.principal_id{return Err(AdminError::Forbidden);}
            let (artifact,expires)=read_custody(&mut tx,&record).await?.ok_or(AdminError::PostconditionNotVerified)?;
            if now>=expires{return Err(AdminError::Forbidden);}
            let request=SnapshotExportCustodyRequest::from_command(&record.action.command)?;
            let contract=self.snapshot_export_contract.as_ref().ok_or(AdminError::PostconditionNotVerified)?;
            if request.contract_digest!=contract.digest()? || artifact.verify(&contract.registry,contract.limits).is_err(){return Err(AdminError::PostconditionNotVerified);}
            sqlx::query("INSERT INTO aequora_admin_snapshot_export_access(operation_id,actor,accessed_ms) VALUES($1,$2,$3)")
                .bind(id.as_uuid()).bind(&actor.principal_id).bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(artifact)
        })
    }
    pub(super) fn verifies_snapshot_export_custody(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        if supports_purge(&record.action.command) {
            return self.verifies_snapshot_export_purge(record);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            Ok(read_custody(&mut tx, record).await?.is_some()
                || purged_custody_matches(&mut tx, record).await?)
        })
    }
}

fn supports_purge(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::ExecuteGovernancePlan{target} if target.kind=="postgres-snapshot-export-purge")
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct SnapshotExportPurge {
    tenant: TenantId,
    export: AdminOperationId,
    artifact_digest: [u8; 32],
    governance_revision: i64,
}
impl SnapshotExportPurge {
    fn target(self) -> Result<AdminTarget, AdminError> {
        let bytes = postcard::to_allocvec(&self).map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(AdminTarget {
            kind: "postgres-snapshot-export-purge".into(),
            tenant_id: Some(self.tenant),
            id: hex::encode(bytes),
        })
    }
    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        if !supports_purge(command) {
            return Err(AdminError::InvalidTarget);
        }
        let bytes = hex::decode(&command.target().id).map_err(|_| AdminError::InvalidTarget)?;
        let value: Self = postcard::from_bytes(&bytes).map_err(|_| AdminError::InvalidTarget)?;
        if value.target()? != *command.target() || value.governance_revision <= 0 {
            return Err(AdminError::InvalidTarget);
        }
        Ok(value)
    }
}
async fn inspect_purge(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    export: AdminOperationId,
) -> Result<SnapshotExportPurge, AdminError> {
    let record = lock_operation(tx, export).await?;
    let request = SnapshotExportCustodyRequest::from_command(&record.action.command)?;
    if request.tenant != tenant || record.status != AdminOperationStatus::Completed {
        return Err(AdminError::InvalidTarget);
    }
    let (_, expiry) = read_custody(tx, &record)
        .await?
        .ok_or(AdminError::PlanStale)?;
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    if now < expiry {
        return Err(AdminError::PostconditionNotVerified);
    }
    let revision = lock_tenant(tx, tenant).await.map_err(db_error)?;
    let held:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_legal_holds WHERE tenant_id=$1 AND release_operation IS NULL)").bind(tenant.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
    if held {
        return Err(AdminError::LegalHoldBlocks);
    }
    let digest:Vec<u8>=sqlx::query_scalar("SELECT artifact_digest FROM aequora_admin_snapshot_exports WHERE operation_id=$1 AND artifact IS NOT NULL").bind(export.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
    Ok(SnapshotExportPurge {
        tenant,
        export,
        artifact_digest: digest.try_into().map_err(|_| AdminError::StoreContract)?,
        governance_revision: revision,
    })
}
async fn purge_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let target = SnapshotExportPurge::from_command(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_snapshot_exports WHERE operation_id=$1 AND tenant_id=$2 AND artifact_digest=$3 AND purge_operation=$4 AND purge_action_digest=$5 AND purge_revision=$6 AND artifact IS NULL)")
        .bind(target.export.as_uuid()).bind(target.tenant.as_uuid()).bind(target.artifact_digest.as_slice()).bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(target.governance_revision).fetch_one(&mut **tx).await.map_err(db_error)
}
async fn purged_custody_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let request = SnapshotExportCustodyRequest::from_command(&record.action.command)?;
    let row:Option<sqlx::types::Uuid>=sqlx::query_scalar("SELECT purge_operation FROM aequora_admin_snapshot_exports WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND snapshot_id=$4 AND publication_root=$5 AND expires_ms=created_ms+$6 AND artifact IS NULL AND purge_operation IS NOT NULL")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(request.tenant.as_uuid()).bind(request.snapshot_id.as_uuid()).bind(request.publication_root.as_slice()).bind(i64::try_from(request.ttl_ms).map_err(|_|AdminError::StoreContract)?).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some(id) = row else {
        return Ok(false);
    };
    let purge = lock_operation(tx, AdminOperationId::from_uuid(id)).await?;
    purge_matches(tx, &purge).await
}
impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Forms an exact, independently reviewed purge target for an expired snapshot export copy.
    ///
    /// # Errors
    /// Rejects held, unexpired or unavailable copies.
    pub fn snapshot_export_custody_purge_target(
        &self,
        tenant: TenantId,
        export: AdminOperationId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            inspect_purge(&mut tx, tenant, export).await?.target()
        })
    }
    fn purge_safety(&self, target: SnapshotExportPurge) -> Result<SafetySnapshot, AdminError> {
        let revision =
            u64::try_from(target.governance_revision).map_err(|_| AdminError::PlanStale)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: revision,
            target_version: revision,
        })
    }
    fn snapshot_export_purge_safety(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let target = SnapshotExportPurge::from_command(command)?;
        if self.snapshot_export_custody_purge_target(target.tenant, target.export)?
            != *command.target()
        {
            return Err(AdminError::PlanStale);
        }
        self.purge_safety(target)
    }
    fn execute_snapshot_export_purge(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let target = SnapshotExportPurge::from_command(&action.command)?;
        let digest = action.digest()?;
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let id=action.admin_operation_id;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action||record.payload_digest!=digest{return Err(AdminError::StoreContract);}
            if purge_matches(&mut tx,&record).await?{return Ok(executed(AdminResultCode::IdempotentReplay));}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            let plan=load_live_plan(&mut tx,&record).await?;
            let bytes=postcard::to_allocvec(&action.command).map_err(|_|AdminError::CanonicalEncoding)?;
            if plan.action_digest!=*blake3::hash(&bytes).as_bytes()||plan.safety_snapshot!=self.purge_safety(target)?||inspect_purge(&mut tx,target.tenant,target.export).await?!=target{return Err(AdminError::PlanStale);}
            let result=sqlx::query("UPDATE aequora_admin_snapshot_exports SET artifact=NULL,purge_operation=$2,purge_action_digest=$3,purge_revision=$4 WHERE operation_id=$1 AND artifact IS NOT NULL")
                .bind(target.export.as_uuid()).bind(id.as_uuid()).bind(digest.as_slice()).bind(target.governance_revision).execute(&mut *tx).await.map_err(db_error)?;
            if result.rows_affected()!=1{return Err(AdminError::PlanStale);}
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
    fn verifies_snapshot_export_purge(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            purge_matches(&mut tx, record).await
        })
    }
}
