//! Bounded payload-free audit export, restricted retrieval and historical evidence.

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminPrincipal, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_store::{AuditOffset, AuditRecord};
use aequora_types::TenantId;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};

const MAX_RECORDS: u32 = 1024;
const MAX_TTL_MS: u64 = 24 * 60 * 60 * 1000;
const MAX_BYTES: usize = 1024 * 1024;

pub(crate) const MIGRATION_0063: &str = r"
CREATE TABLE aequora_admin_audit_exports (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    artifact bytea NOT NULL CHECK(octet_length(artifact)<=1048576),
    artifact_digest bytea NOT NULL CHECK(octet_length(artifact_digest)=32)
);
CREATE TABLE aequora_admin_audit_export_access (
    access_id bigserial PRIMARY KEY,
    operation_id uuid NOT NULL REFERENCES aequora_admin_audit_exports,
    actor text NOT NULL,
    accessed_at_ms bigint NOT NULL CHECK(accessed_at_ms>=0)
);
";

pub(crate) const MIGRATION_0064: &str = r"
ALTER TABLE aequora_admin_audit_exports
    ALTER COLUMN artifact DROP NOT NULL,
    ADD COLUMN purge_operation uuid UNIQUE REFERENCES aequora_admin_operations,
    ADD COLUMN purged_at_ms bigint CHECK(purged_at_ms>=0),
    ADD CONSTRAINT aequora_audit_export_purge_state CHECK (
      (artifact IS NULL)=(purge_operation IS NOT NULL) AND (purge_operation IS NULL)=(purged_at_ms IS NULL)
    );
CREATE TABLE aequora_admin_audit_export_purge_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    export_operation uuid NOT NULL UNIQUE REFERENCES aequora_admin_audit_exports,
    artifact_digest bytea NOT NULL CHECK(octet_length(artifact_digest)=32),
    governance_revision bigint NOT NULL CHECK(governance_revision>0)
);
";

pub(super) fn supports_purge(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::ExecuteGovernancePlan{target} if target.kind=="postgres-expired-audit-export-purge")
}

/// A finite range of payload-free authoritative audit records.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuditExportRequest {
    pub tenant: TenantId,
    pub after: AuditOffset,
    pub through: AuditOffset,
    pub max_records: u32,
    pub ttl_ms: u64,
}

/// Immutable capture of the visible audit records in one bounded database read.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AuditExportArtifact {
    pub format_version: u16,
    pub operation: AdminOperationId,
    pub action_digest: [u8; 32],
    pub request: AuditExportRequest,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub records: Vec<AuditRecord>,
}

impl AuditExportRequest {
    fn target(self) -> Result<AdminTarget, AdminError> {
        if self.through.0 <= self.after.0
            || i64::try_from(self.through.0).is_err()
            || self.max_records == 0
            || self.max_records > MAX_RECORDS
            || self.ttl_ms == 0
            || self.ttl_ms > MAX_TTL_MS
        {
            return Err(AdminError::InvalidTarget);
        }
        Ok(AdminTarget {
            kind: "postgres-audit-metadata-export".into(),
            tenant_id: Some(self.tenant),
            id: format!(
                "{}:{}:{}:{}",
                self.after.0, self.through.0, self.max_records, self.ttl_ms
            ),
        })
    }

    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::CreateExport { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let mut parts = target.id.split(':');
        let mut field = || parts.next().ok_or(AdminError::InvalidTarget);
        let request = Self {
            tenant: target.tenant_id.ok_or(AdminError::InvalidTarget)?,
            after: AuditOffset(field()?.parse().map_err(|_| AdminError::InvalidTarget)?),
            through: AuditOffset(field()?.parse().map_err(|_| AdminError::InvalidTarget)?),
            max_records: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            ttl_ms: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
        };
        if request.target()? != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }
}

impl AuditExportArtifact {
    fn verifies(&self, record: &AdminOperationRecord) -> Result<bool, AdminError> {
        let request = AuditExportRequest::from_command(&record.action.command)?;
        Ok(self.format_version == 1
            && self.operation == record.action.admin_operation_id
            && self.action_digest == record.payload_digest
            && record.action.digest()? == record.payload_digest
            && self.request == request
            && self.created_at_ms >= record.created_at_unix_ms
            && self.created_at_ms.checked_add(request.ttl_ms) == Some(self.expires_at_ms)
            && self.records.len()
                <= usize::try_from(request.max_records).map_err(|_| AdminError::StoreContract)?
            && self.records.iter().all(|entry| {
                entry.tenant_id == request.tenant
                    && entry.offset > request.after
                    && entry.offset <= request.through
            })
            && self
                .records
                .windows(2)
                .all(|pair| pair[0].offset < pair[1].offset))
    }
}

async fn load_artifact(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<Option<AuditExportArtifact>, AdminError> {
    let row:Option<(Vec<u8>,Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT action_digest,artifact,artifact_digest FROM aequora_admin_audit_exports WHERE operation_id=$1 AND artifact IS NOT NULL")
        .bind(record.action.admin_operation_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((action, artifact, digest)) = row else {
        return Ok(None);
    };
    if action != record.payload_digest || blake3::hash(&artifact).as_bytes() != digest.as_slice() {
        return Err(AdminError::StoreContract);
    }
    let artifact: AuditExportArtifact =
        postcard::from_bytes(&artifact).map_err(|_| AdminError::StoreContract)?;
    if !artifact.verifies(record)? {
        return Err(AdminError::StoreContract);
    }
    Ok(Some(artifact))
}

async fn purged_export_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    if record.action.digest()? != record.payload_digest
        || !matches!(record.action.command, AdminCommand::CreateExport { .. })
    {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_audit_exports e JOIN aequora_admin_audit_export_purge_receipts p
        ON p.export_operation=e.operation_id AND p.operation_id=e.purge_operation AND p.artifact_digest=e.artifact_digest
        WHERE e.operation_id=$1 AND e.action_digest=$2 AND e.artifact IS NULL AND e.purged_at_ms IS NOT NULL)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).fetch_one(&mut **tx).await.map_err(db_error)
}

#[derive(Clone, Copy)]
struct PurgeTarget {
    tenant: TenantId,
    export: AdminOperationId,
    digest: [u8; 32],
    revision: i64,
}

impl PurgeTarget {
    fn target(self) -> AdminTarget {
        AdminTarget {
            kind: "postgres-expired-audit-export-purge".into(),
            tenant_id: Some(self.tenant),
            id: format!(
                "{}:{}:{}",
                self.export.as_uuid(),
                hex::encode(self.digest),
                self.revision
            ),
        }
    }

    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::ExecuteGovernancePlan { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let mut parts = target.id.split(':');
        let mut field = || parts.next().ok_or(AdminError::InvalidTarget);
        let value = Self {
            tenant: target.tenant_id.ok_or(AdminError::InvalidTarget)?,
            export: AdminOperationId::from_uuid(
                sqlx::types::Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            digest: hex::decode(field()?)
                .map_err(|_| AdminError::InvalidTarget)?
                .try_into()
                .map_err(|_| AdminError::InvalidTarget)?,
            revision: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
        };
        if value.revision <= 0 || value.target() != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(value)
    }
}

async fn inspect_purge(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    id: AdminOperationId,
) -> Result<PurgeTarget, AdminError> {
    let record = lock_operation(tx, id).await?;
    if record.status != AdminOperationStatus::Completed
        || AuditExportRequest::from_command(&record.action.command)?.tenant != tenant
    {
        return Err(AdminError::InvalidTarget);
    }
    let artifact = load_artifact(tx, &record)
        .await?
        .ok_or(AdminError::PlanStale)?;
    let entities = artifact
        .records
        .iter()
        .map(|record| record.entity)
        .collect::<Vec<_>>();
    let (revision, blocked) = super::legal_hold::export_hold_guard(tx, tenant, &entities)
        .await
        .map_err(|error| super::store_error(&error))?;
    if blocked {
        return Err(AdminError::LegalHoldBlocks);
    }
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    if now < artifact.expires_at_ms {
        return Err(AdminError::PostconditionNotVerified);
    }
    let bytes = postcard::to_allocvec(&artifact).map_err(|_| AdminError::CanonicalEncoding)?;
    Ok(PurgeTarget {
        tenant,
        export: id,
        digest: *blake3::hash(&bytes).as_bytes(),
        revision,
    })
}

async fn purge_receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let target = PurgeTarget::from_command(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_audit_export_purge_receipts p JOIN aequora_admin_audit_exports e
        ON e.operation_id=p.export_operation AND e.purge_operation=p.operation_id AND e.artifact_digest=p.artifact_digest
        WHERE p.operation_id=$1 AND p.action_digest=$2 AND p.export_operation=$3 AND p.artifact_digest=$4 AND p.governance_revision=$5
        AND e.artifact IS NULL AND e.purged_at_ms IS NOT NULL)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(target.export.as_uuid())
        .bind(target.digest.as_slice()).bind(target.revision).fetch_one(&mut **tx).await.map_err(db_error)
}

async fn capture_records(
    tx: &mut Transaction<'_, Postgres>,
    request: AuditExportRequest,
) -> Result<Vec<AuditRecord>, AdminError> {
    let head: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(audit_offset),0) FROM aequora_audit_log WHERE tenant_id=$1",
    )
    .bind(request.tenant.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if i64::try_from(request.through.0).map_err(|_| AdminError::InvalidTarget)? > head {
        return Err(AdminError::PlanStale);
    }
    let rows=sqlx::query("SELECT audit_offset, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, actor_id, device_id, operation_kind, entity_type, entity_id, entity_version, command_digest, physical_ms, logical_clock, clock_node, authority_id, authority_epoch FROM aequora_audit_log WHERE tenant_id=$1 AND audit_offset>$2 AND audit_offset<=$3 ORDER BY audit_offset LIMIT $4")
        .bind(request.tenant.as_uuid()).bind(i64::try_from(request.after.0).map_err(|_|AdminError::InvalidTarget)?)
        .bind(i64::try_from(request.through.0).map_err(|_|AdminError::InvalidTarget)?)
        .bind(i64::from(request.max_records)+1).fetch_all(&mut **tx).await.map_err(db_error)?;
    if rows.len() > usize::try_from(request.max_records).map_err(|_| AdminError::InvalidTarget)? {
        return Err(AdminError::PostconditionNotVerified);
    }
    rows.iter()
        .map(|row| {
            crate::audit_from_row(request.tenant, row).map_err(|error| super::store_error(&error))
        })
        .collect()
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns the exact bounded audit metadata export target.
    /// # Errors
    /// Rejects invalid offsets, record bound or TTL.
    pub fn audit_export_target(
        &self,
        request: AuditExportRequest,
    ) -> Result<AdminTarget, AdminError> {
        request.target()
    }

    pub(super) fn audit_export_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let request = AuditExportRequest::from_command(command)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: request.through.0,
        })
    }

    pub(super) fn execute_audit_export(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let request = AuditExportRequest::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action != *action || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            if load_artifact(&mut tx, &record).await?.is_some() || purged_export_matches(&mut tx,&record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let records = capture_records(&mut tx, request).await?;
            let now = crate::job_store::database_now(&mut tx)
                .await
                .map_err(|_| AdminError::StoreUnavailable)?;
            let artifact = AuditExportArtifact {
                format_version: 1,
                operation: id,
                action_digest: digest,
                request,
                created_at_ms: now,
                expires_at_ms: now
                    .checked_add(request.ttl_ms)
                    .ok_or(AdminError::InvalidTarget)?,
                records,
            };
            if !artifact.verifies(&record)? {
                return Err(AdminError::StoreContract);
            }
            let bytes =
                postcard::to_allocvec(&artifact).map_err(|_| AdminError::CanonicalEncoding)?;
            if bytes.len() > MAX_BYTES {
                return Err(AdminError::PostconditionNotVerified);
            }
            let artifact_digest = blake3::hash(&bytes);
            sqlx::query("INSERT INTO aequora_admin_audit_exports(operation_id,action_digest,artifact,artifact_digest) VALUES($1,$2,$3,$4)")
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(bytes)
                .bind(artifact_digest.as_bytes().as_slice())
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    /// Retrieves a completed unexpired export for its original authenticated admin.
    /// Each successful retrieval records an access event in the same transaction.
    /// # Errors
    /// Rejects other principals, expired artifacts, unauthorized scopes and corrupt records.
    pub fn read_audit_export(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
    ) -> Result<AuditExportArtifact, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            record.authorize_completion_recovery(actor,now)?;
            if record.status!=AdminOperationStatus::Completed || record.action.actor.principal_id!=actor.principal_id{return Err(AdminError::Forbidden);}
            let artifact=load_artifact(&mut tx,&record).await?.ok_or(AdminError::PostconditionNotVerified)?;
            if now>=artifact.expires_at_ms{return Err(AdminError::Forbidden);}
            sqlx::query("INSERT INTO aequora_admin_audit_export_access(operation_id,actor,accessed_at_ms) VALUES($1,$2,$3)")
                .bind(id.as_uuid()).bind(&actor.principal_id).bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(artifact)
        })
    }

    /// Returns a generation- and artifact-bound purge target for an expired export copy.
    /// The destructive action requires a plan and independent approval under Part 24.
    /// # Errors
    /// Rejects unexpired, held, unavailable or already purged exports.
    pub fn audit_export_purge_target(
        &self,
        tenant: TenantId,
        id: AdminOperationId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            Ok(inspect_purge(&mut tx, tenant, id).await?.target())
        })
    }

    fn purge_snapshot(&self, revision: i64) -> Result<SafetySnapshot, AdminError> {
        let generation = u64::try_from(revision).map_err(|_| AdminError::PlanStale)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: generation,
            target_version: generation,
        })
    }

    pub(super) fn export_purge_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let target = PurgeTarget::from_command(command)?;
        if self.audit_export_purge_target(target.tenant, target.export)? != *command.target() {
            return Err(AdminError::PlanStale);
        }
        self.purge_snapshot(target.revision)
    }

    pub(super) fn execute_export_purge(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let target = PurgeTarget::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action || record.payload_digest!=digest{return Err(AdminError::StoreContract);}
            if purge_receipt_matches(&mut tx,&record).await?{return Ok(executed(AdminResultCode::IdempotentReplay));}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            let plan=load_live_plan(&mut tx,&record).await?;
            let command=postcard::to_allocvec(&action.command).map_err(|_|AdminError::CanonicalEncoding)?;
            if plan.action_digest!=*blake3::hash(&command).as_bytes(){return Err(AdminError::PlanDigestMismatch);}
            if plan.safety_snapshot!=self.purge_snapshot(target.revision)?{return Err(AdminError::PlanStale);}
            if inspect_purge(&mut tx,target.tenant,target.export).await?.target()!=*action.command.target(){return Err(AdminError::PlanStale);}
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            let changed=sqlx::query("UPDATE aequora_admin_audit_exports SET artifact=NULL,purge_operation=$2,purged_at_ms=$3 WHERE operation_id=$1 AND artifact IS NOT NULL AND artifact_digest=$4")
                .bind(target.export.as_uuid()).bind(id.as_uuid()).bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?)
                .bind(target.digest.as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            if changed.rows_affected()!=1{return Err(AdminError::PlanStale);}
            sqlx::query("INSERT INTO aequora_admin_audit_export_purge_receipts VALUES($1,$2,$3,$4,$5)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(target.export.as_uuid()).bind(target.digest.as_slice()).bind(target.revision)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_export_purge_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            purge_receipt_matches(&mut tx, record).await
        })
    }

    pub(super) fn verifies_audit_export_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            Ok(load_artifact(&mut tx, record).await?.is_some()
                || purged_export_matches(&mut tx, record).await?)
        })
    }
}
