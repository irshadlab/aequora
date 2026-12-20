//! Reviewed device/scope recovery fence and authenticated installation evidence.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    executor::AuthContext,
};
use aequora_types::{ActorId, Cursor, DeviceId, SyncScopeId, TenantId};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Uuid};

type InstallationState = (Uuid, i64, i64, i64, Option<Vec<u8>>, Option<Vec<u8>>);

pub(crate) const MIGRATION_0066: &str = r"
CREATE TABLE aequora_admin_device_rebootstraps (
 operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
 action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
 tenant_id uuid NOT NULL, device_id uuid NOT NULL, scope_id uuid NOT NULL,
 actor_id uuid NOT NULL, binding_generation bigint NOT NULL CHECK(binding_generation>0),
 authority_id uuid NOT NULL, authority_epoch bigint NOT NULL CHECK(authority_epoch>0),
 minimum_sequence bigint NOT NULL CHECK(minimum_sequence>=0),
 requested_ms bigint NOT NULL CHECK(requested_ms>=0),
 superseded_by uuid REFERENCES aequora_admin_operations,
 installation bytea CHECK(octet_length(installation)<=512),
 installation_digest bytea CHECK(octet_length(installation_digest)=32),
 CHECK ((installation IS NULL)=(installation_digest IS NULL))
);
CREATE UNIQUE INDEX aequora_admin_device_rebootstrap_active ON aequora_admin_device_rebootstraps(tenant_id,device_id,scope_id) WHERE installation IS NULL AND superseded_by IS NULL;
";

/// Reviewed exact registered device and scope.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DeviceRebootstrapRequest {
    pub tenant: TenantId,
    pub actor: ActorId,
    pub device: DeviceId,
    pub scope: SyncScopeId,
    pub binding_generation: u64,
}
impl DeviceRebootstrapRequest {
    fn target(self) -> Result<AdminTarget, AdminError> {
        if self.binding_generation == 0 || i64::try_from(self.binding_generation).is_err() {
            return Err(AdminError::InvalidTarget);
        }
        Ok(AdminTarget {
            kind: "postgres-device-rebootstrap".into(),
            tenant_id: Some(self.tenant),
            id: format!(
                "{}:{}:{}:{}",
                self.actor, self.device, self.scope, self.binding_generation
            ),
        })
    }
    fn from_command(command: &AdminCommand) -> Result<Self, AdminError> {
        let AdminCommand::ForceRebootstrap { target } = command else {
            return Err(AdminError::InvalidTarget);
        };
        let mut fields = target.id.split(':');
        let mut field = || fields.next().ok_or(AdminError::InvalidTarget);
        let request = Self {
            tenant: target.tenant_id.ok_or(AdminError::InvalidTarget)?,
            actor: ActorId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            device: DeviceId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            scope: SyncScopeId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
            binding_generation: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
        };
        if request.target()? != *target {
            return Err(AdminError::InvalidTarget);
        }
        Ok(request)
    }
}
/// Exact recovery requirement returned to the authenticated host.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeviceRebootstrapRequirement {
    pub operation: AdminOperationId,
    pub minimum: Cursor,
    pub requested_ms: u64,
}

pub(crate) async fn rebootstrap_pending(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    device: DeviceId,
    scope: SyncScopeId,
) -> Result<bool, sqlx::Error> {
    let pending:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_device_rebootstraps WHERE tenant_id=$1 AND device_id=$2 AND scope_id=$3 AND installation IS NULL AND superseded_by IS NULL)")
        .bind(tenant.as_uuid()).bind(device.as_uuid()).bind(scope.as_uuid()).fetch_one(&mut **tx).await?;
    Ok(pending
        || super::scope_generation::scope_generation_pending(tx, tenant, device, scope).await?)
}
pub(super) async fn lock_admission(tx: &mut Transaction<'_, Postgres>) -> Result<(), AdminError> {
    sqlx::query("UPDATE aequora_authority_write_fence SET tenant_policy_revision=tenant_policy_revision+1 WHERE singleton=TRUE").execute(&mut **tx).await.map_err(db_error)?;
    Ok(())
}
pub(super) async fn active_binding(
    tx: &mut Transaction<'_, Postgres>,
    request: DeviceRebootstrapRequest,
) -> Result<(), AdminError> {
    let found:Option<i32>=sqlx::query_scalar("SELECT 1 FROM aequora_devices WHERE tenant_id=$1 AND actor_id=$2 AND device_id=$3 AND binding_generation=$4 AND status='active'
        AND NOT EXISTS(SELECT 1 FROM aequora_admin_tenant_access WHERE tenant_id=$1 AND mode='suspended') FOR SHARE")
        .bind(request.tenant.as_uuid()).bind(request.actor.as_uuid()).bind(request.device.as_uuid()).bind(i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?)
        .fetch_optional(&mut **tx).await.map_err(db_error)?;
    if found.is_none() {
        return Err(AdminError::Forbidden);
    }
    Ok(())
}
async fn current_pending(
    tx: &mut Transaction<'_, Postgres>,
    request: DeviceRebootstrapRequest,
    authority: aequora_authority::AuthorityCommitContext,
) -> Result<bool, AdminError> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_device_rebootstraps WHERE tenant_id=$1 AND device_id=$2 AND scope_id=$3 AND binding_generation=$4 AND authority_id=$5 AND authority_epoch=$6 AND installation IS NULL AND superseded_by IS NULL)")
        .bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).bind(i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?)
        .bind(authority.authority_id.as_uuid()).bind(i64::try_from(authority.epoch.get()).map_err(|_|AdminError::StoreContract)?).fetch_one(&mut **tx).await.map_err(db_error)
}

async fn head(
    tx: &mut Transaction<'_, Postgres>,
    request: DeviceRebootstrapRequest,
) -> Result<i64, AdminError> {
    sqlx::query_scalar("SELECT COALESCE((SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$2),0)")
        .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)
}
impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Creates an exact device/scope recovery target under the active binding.
    /// # Errors
    /// Rejects stale identity or an already pending recovery.
    pub fn device_rebootstrap_target(
        &self,
        request: DeviceRebootstrapRequest,
    ) -> Result<AdminTarget, AdminError> {
        let target = request.target()?;
        self.rebootstrap_safety_snapshot(&AdminCommand::ForceRebootstrap {
            target: target.clone(),
        })?;
        Ok(target)
    }
    async fn rebootstrap_snapshot(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        request: DeviceRebootstrapRequest,
    ) -> Result<SafetySnapshot, AdminError> {
        let generation:i64=sqlx::query_scalar("SELECT COUNT(*)+1 FROM aequora_admin_device_rebootstraps WHERE tenant_id=$1 AND device_id=$2 AND scope_id=$3").bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: u64::try_from(generation)
                .map_err(|_| AdminError::GenerationExhausted)?,
            target_version: request.binding_generation,
        })
    }
    pub(super) fn rebootstrap_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let request = DeviceRebootstrapRequest::from_command(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            active_binding(&mut tx, request).await?;
            if current_pending(&mut tx, request, self.authority).await? {
                return Err(AdminError::PlanStale);
            }
            self.rebootstrap_snapshot(&mut tx, request).await
        })
    }
    pub(super) fn execute_rebootstrap(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let request = DeviceRebootstrapRequest::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action||record.payload_digest!=digest{return Err(AdminError::StoreContract);}
            if receipt(&mut tx,&record).await?{return Ok(executed(AdminResultCode::IdempotentReplay));}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            lock_admission(&mut tx).await?;
            active_binding(&mut tx,request).await?;
            if current_pending(&mut tx,request,self.authority).await?{return Err(AdminError::PlanStale);}
            let safety=self.rebootstrap_snapshot(&mut tx,request).await?;
            serialize_plan(&mut tx,&record,safety).await?;
            sqlx::query("UPDATE aequora_admin_device_rebootstraps SET superseded_by=$4 WHERE tenant_id=$1 AND device_id=$2 AND scope_id=$3 AND installation IS NULL AND superseded_by IS NULL")
                .bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).bind(id.as_uuid()).execute(&mut *tx).await.map_err(db_error)?;
            let sequence=head(&mut tx,request).await?;
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            sqlx::query("INSERT INTO aequora_admin_device_rebootstraps(operation_id,action_digest,tenant_id,device_id,scope_id,actor_id,binding_generation,authority_id,authority_epoch,minimum_sequence,requested_ms) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).bind(request.actor.as_uuid())
                .bind(i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?).bind(self.authority.authority_id.as_uuid())
                .bind(i64::try_from(self.authority.epoch.get()).map_err(|_|AdminError::StoreContract)?).bind(sequence).bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
    /// Reads the requirement for a credential-authenticated scope-authorized device.
    /// # Errors
    /// Rejects inactive identity and stale authority.
    pub fn device_rebootstrap_requirement(
        &self,
        request: DeviceRebootstrapRequest,
    ) -> Result<Option<DeviceRebootstrapRequirement>, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            active_binding(&mut tx,request).await?;
            let row:Option<(Uuid,Uuid,i64,i64,i64)>=sqlx::query_as("SELECT operation_id,authority_id,authority_epoch,minimum_sequence,requested_ms FROM aequora_admin_device_rebootstraps WHERE tenant_id=$1 AND device_id=$2 AND scope_id=$3 AND actor_id=$4 AND binding_generation=$5 AND installation IS NULL AND superseded_by IS NULL")
                .bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).bind(request.actor.as_uuid()).bind(i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?)
                .fetch_optional(&mut *tx).await.map_err(db_error)?;
            row.map(|(id,authority,epoch,sequence,requested)|{
                if authority!=self.authority.authority_id.as_uuid()||u64::try_from(epoch).ok()!=Some(self.authority.epoch.get()){return Err(AdminError::PlanStale);}
                Ok(DeviceRebootstrapRequirement{operation:AdminOperationId::from_uuid(id),minimum:Cursor::new(self.authority.authority_id,self.authority.epoch,request.scope,aequora_types::Sequence(u64::try_from(sequence).map_err(|_|AdminError::StoreContract)?)),requested_ms:u64::try_from(requested).map_err(|_|AdminError::StoreContract)?})
            }).transpose()
        })
    }
    /// Clears the exact recovery fence after a host-authenticated installation receipt.
    /// The host verifies current credentials, scope authorization and device report.
    /// # Errors
    /// Rejects stale, mismatched or unproven snapshot boundaries.
    pub fn confirm_device_rebootstrap(
        &self,
        operation: AdminOperationId,
        request: DeviceRebootstrapRequest,
        auth: &AuthContext,
        installation: &aequora_protocol::SnapshotInstallationReceipt,
    ) -> Result<(), AdminError> {
        if auth.tenant_id != request.tenant
            || auth.actor_id != request.actor
            || auth.device_id != request.device
        {
            return Err(AdminError::Forbidden);
        }
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,operation).await?;
            if DeviceRebootstrapRequest::from_command(&record.action.command)?!=request||!receipt(&mut tx,&record).await?{return Err(AdminError::StoreContract);}
            lock_admission(&mut tx).await?;
            active_binding(&mut tx,request).await?;
            let (authority,epoch,minimum,requested,previous,previous_digest):InstallationState=sqlx::query_as("SELECT authority_id,authority_epoch,minimum_sequence,requested_ms,installation,installation_digest FROM aequora_admin_device_rebootstraps WHERE operation_id=$1 AND superseded_by IS NULL FOR UPDATE")
                .bind(operation.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            let bytes=postcard::to_allocvec(installation).map_err(|_|AdminError::CanonicalEncoding)?;
            if let Some(previous)=previous{return if previous==bytes&&previous_digest.as_deref()==Some(blake3::hash(&bytes).as_bytes().as_slice()){Ok(())}else{Err(AdminError::StoreContract)};}
            let cursor=installation.cursor;
            if authority!=self.authority.authority_id.as_uuid()||u64::try_from(epoch).ok()!=Some(self.authority.epoch.get())
                ||cursor.authority_id!=self.authority.authority_id||cursor.authority_epoch!=self.authority.epoch||cursor.scope!=request.scope
                ||i64::try_from(cursor.sequence.0).map_err(|_|AdminError::InvalidTarget)?<minimum{return Err(AdminError::PlanStale);}
            crate::feed_store::retention::lock_scope_floor(&mut tx,request.tenant,request.scope).await.map_err(|error|super::store_error(&error))?;
            let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_snapshots WHERE tenant_id=$1 AND snapshot_id=$2 AND scope_id=$3 AND authority_id=$4 AND authority_epoch=$5 AND cursor_sequence=$6 AND publication_status='published' AND created_at>=to_timestamp($7::double precision/1000)
                AND cursor_sequence>=COALESCE((SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$3),0))")
                .bind(request.tenant.as_uuid()).bind(installation.snapshot_id.as_uuid()).bind(request.scope.as_uuid()).bind(authority).bind(epoch)
                .bind(i64::try_from(cursor.sequence.0).map_err(|_|AdminError::InvalidTarget)?).bind(requested).fetch_one(&mut *tx).await.map_err(db_error)?;
            if !valid{return Err(AdminError::PostconditionNotVerified);}
            sqlx::query("UPDATE aequora_admin_device_rebootstraps SET installation=$2,installation_digest=$3 WHERE operation_id=$1")
                .bind(operation.as_uuid()).bind(&bytes).bind(blake3::hash(&bytes).as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }
    pub(super) fn verifies_rebootstrap_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt(&mut tx, record).await
        })
    }
}
async fn serialize_plan(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
    safety: SafetySnapshot,
) -> Result<(), AdminError> {
    let plan = load_live_plan(tx, record).await?;
    let bytes =
        postcard::to_allocvec(&record.action.command).map_err(|_| AdminError::CanonicalEncoding)?;
    if plan.action_digest != *blake3::hash(&bytes).as_bytes() {
        return Err(AdminError::PlanDigestMismatch);
    }
    if plan.safety_snapshot != safety {
        return Err(AdminError::PlanStale);
    }
    Ok(())
}
async fn receipt(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let request = DeviceRebootstrapRequest::from_command(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_device_rebootstraps WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND device_id=$4 AND scope_id=$5 AND actor_id=$6 AND binding_generation=$7)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(request.tenant.as_uuid()).bind(request.device.as_uuid()).bind(request.scope.as_uuid()).bind(request.actor.as_uuid()).bind(i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?).fetch_one(&mut **tx).await.map_err(db_error)
}

/// PostgreSQL recovery receipt sink for an authenticated HTTP or device transport.
pub struct PostgresInstallationSink<R> {
    admin: std::sync::Arc<PostgresAdminStore<R>>,
}
impl<R> PostgresInstallationSink<R> {
    #[must_use]
    pub fn new(admin: std::sync::Arc<PostgresAdminStore<R>>) -> Self {
        Self { admin }
    }
}

impl<R: AdminBlockingRuntime + 'static> aequora_authority::executor::SnapshotInstallationSink
    for PostgresInstallationSink<R>
{
    fn report_installation(
        &self,
        identity: aequora_authority::executor::BoundSyncIdentity,
        session: &aequora_protocol::SessionMetadata,
        receipt: aequora_protocol::SnapshotInstallationReceipt,
    ) -> Result<(), AdminError> {
        let auth = identity.auth;
        if auth.tenant_id != session.tenant_id
            || auth.device_id != session.device_id
            || auth.actor_id != session.actor_id
            || receipt.cursor.scope != session.scope_id
        {
            return Err(AdminError::Forbidden);
        }
        let request = DeviceRebootstrapRequest {
            tenant: auth.tenant_id,
            actor: auth.actor_id,
            device: auth.device_id,
            scope: session.scope_id,
            binding_generation: identity.binding_generation,
        };
        if let Some(requirement) = self.admin.device_rebootstrap_requirement(request)? {
            self.admin.confirm_device_rebootstrap(
                requirement.operation,
                request,
                &auth,
                &receipt,
            )?;
        }
        if let Some(requirement) = self.admin.scope_generation_requirement(request)? {
            self.admin
                .confirm_scope_generation(requirement.operation, request, &auth, &receipt)?;
        }
        Ok(())
    }
}
