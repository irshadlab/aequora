//! Reviewed scope generation recovery barrier and per-binding installation evidence.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed,
    db_error, load_live_plan, lock_operation,
    rebootstrap::{DeviceRebootstrapRequest, active_binding, lock_admission},
    require_audit,
};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    executor::AuthContext,
};
use aequora_protocol::{SnapshotInstallationReceipt, scope::ScopeGeneration};
use aequora_types::{
    AuthorityEpoch, AuthorityId, Cursor, DeviceId, Sequence, SyncScopeId, TenantId,
};
use sqlx::{Postgres, Transaction, types::Uuid};

pub(crate) const MIGRATION_0067: &str = r"
CREATE TABLE aequora_admin_scope_generations(
 tenant_id uuid NOT NULL,scope_id uuid NOT NULL,generation bigint NOT NULL CHECK(generation>1),
 operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations,
 action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
 authority_id uuid NOT NULL,authority_epoch bigint NOT NULL CHECK(authority_epoch>0),
 minimum_sequence bigint NOT NULL CHECK(minimum_sequence>=0),requested_ms bigint NOT NULL CHECK(requested_ms>=0),
 PRIMARY KEY(tenant_id,scope_id,generation)
);
CREATE TABLE aequora_scope_generation_installations(
 tenant_id uuid NOT NULL,scope_id uuid NOT NULL,generation bigint NOT NULL,
 device_id uuid NOT NULL,actor_id uuid NOT NULL,binding_generation bigint NOT NULL CHECK(binding_generation>0),
 sequence bigint NOT NULL CHECK(sequence>=0),receipt bytea NOT NULL CHECK(octet_length(receipt)<=512),
 receipt_digest bytea NOT NULL CHECK(octet_length(receipt_digest)=32),
 PRIMARY KEY(tenant_id,scope_id,generation,device_id,binding_generation),
 FOREIGN KEY(tenant_id,scope_id,generation) REFERENCES aequora_admin_scope_generations(tenant_id,scope_id,generation)
);
";

/// Latest reviewed scope generation and its minimum snapshot boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScopeGenerationRequirement {
    pub operation: AdminOperationId,
    pub generation: ScopeGeneration,
    pub minimum: Cursor,
    pub requested_ms: u64,
}

type GenerationRow = (i64, Uuid, Uuid, i64, i64, i64);
async fn latest(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<Option<GenerationRow>, AdminError> {
    sqlx::query_as("SELECT generation,operation_id,authority_id,authority_epoch,minimum_sequence,requested_ms FROM aequora_admin_scope_generations WHERE tenant_id=$1 AND scope_id=$2 ORDER BY generation DESC LIMIT 1")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)
}
fn target(tenant: TenantId, scope: SyncScopeId, generation: i64) -> AdminTarget {
    AdminTarget {
        kind: "postgres-scope-generation".into(),
        tenant_id: Some(tenant),
        id: format!("{scope}:{generation}"),
    }
}
fn parts(command: &AdminCommand) -> Result<(TenantId, SyncScopeId, i64), AdminError> {
    let AdminCommand::BumpScopeGeneration { target: reviewed } = command else {
        return Err(AdminError::InvalidTarget);
    };
    let tenant = reviewed.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let (scope, generation) = reviewed
        .id
        .split_once(':')
        .ok_or(AdminError::InvalidTarget)?;
    let scope =
        SyncScopeId::from_uuid(Uuid::parse_str(scope).map_err(|_| AdminError::InvalidTarget)?);
    let generation = generation
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    if generation < 1 || scope.as_uuid().is_nil() || target(tenant, scope, generation) != *reviewed
    {
        return Err(AdminError::InvalidTarget);
    }
    Ok((tenant, scope, generation))
}

type ScopeInstallationRow = (
    Uuid,
    i64,
    i64,
    Option<i64>,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
);

// A receipt counts only if it matches the current binding, authority, generation,
// and exact stored installation boundary. Missing or corrupt proof fails closed.
async fn scope_installation(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    device: DeviceId,
    scope: SyncScopeId,
) -> Result<(bool, Option<Cursor>), sqlx::Error> {
    let row: Option<ScopeInstallationRow> = sqlx::query_as(
        "WITH current AS (SELECT * FROM aequora_admin_scope_generations WHERE tenant_id=$1 AND scope_id=$3 ORDER BY generation DESC LIMIT 1)
         SELECT c.authority_id,c.authority_epoch,c.minimum_sequence,matched.sequence,matched.receipt,matched.receipt_digest
         FROM current c LEFT JOIN LATERAL (
           SELECT i.sequence,i.receipt,i.receipt_digest FROM aequora_scope_generation_installations i
           JOIN aequora_devices d ON d.tenant_id=i.tenant_id AND d.device_id=i.device_id AND d.actor_id=i.actor_id AND d.binding_generation=i.binding_generation AND d.status='active'
           JOIN aequora_authority_state a ON a.singleton=TRUE AND a.authority_id=c.authority_id AND a.authority_epoch=c.authority_epoch
           WHERE i.tenant_id=c.tenant_id AND i.scope_id=c.scope_id AND i.generation=c.generation AND i.device_id=$2
         ) matched ON TRUE")
        .bind(tenant.as_uuid()).bind(device.as_uuid()).bind(scope.as_uuid()).fetch_optional(&mut **tx).await?;
    let Some((authority, epoch, minimum, sequence, receipt, digest)) = row else {
        return Ok((false, None));
    };
    let (Some(sequence), Some(receipt), Some(digest)) = (sequence, receipt, digest) else {
        return Ok((true, None));
    };
    let invalid = || sqlx::Error::Protocol("invalid durable scope installation evidence".into());
    let cursor = Cursor::new(
        AuthorityId::from_uuid(authority),
        AuthorityEpoch::new(u64::try_from(epoch).map_err(|_| invalid())?).map_err(|_| invalid())?,
        scope,
        Sequence(u64::try_from(sequence).map_err(|_| invalid())?),
    );
    let decoded: SnapshotInstallationReceipt =
        postcard::from_bytes(&receipt).map_err(|_| invalid())?;
    if sequence < minimum
        || blake3::hash(&receipt).as_bytes() != digest.as_slice()
        || decoded.cursor != cursor
    {
        return Err(invalid());
    }
    Ok((true, Some(cursor)))
}

/// Unknown or rebound devices are fenced after a reviewed bump until they prove
/// installation on the current generation. Legacy scopes without a bump are unaffected.
pub(crate) async fn scope_generation_pending(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    device: DeviceId,
    scope: SyncScopeId,
) -> Result<bool, sqlx::Error> {
    let (has_generation, installed) = scope_installation(tx, tenant, device, scope).await?;
    Ok(has_generation && installed.is_none())
}

/// The snapshot boundary accepted for the currently registered device and generation.
pub(crate) async fn recovery_floor(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    device: DeviceId,
    scope: SyncScopeId,
) -> Result<Option<Cursor>, aequora_store::StoreError> {
    scope_installation(tx, tenant, device, scope)
        .await
        .map(|(_, floor)| floor)
        .map_err(crate::postgres_error)
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Creates an exact current scope-generation bump target (initial generation is one).
    /// # Errors
    /// Rejects invalid scope, unavailable authority or storage failure.
    pub fn scope_generation_target(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<AdminTarget, AdminError> {
        if scope.as_uuid().is_nil() {
            return Err(AdminError::InvalidTarget);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            Ok(target(
                tenant,
                scope,
                latest(&mut tx, tenant, scope).await?.map_or(1, |row| row.0),
            ))
        })
    }
    fn generation_snapshot(&self, generation: i64) -> Result<SafetySnapshot, AdminError> {
        let version = u64::try_from(generation).map_err(|_| AdminError::StoreContract)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: version,
            target_version: version,
        })
    }
    pub(super) fn scope_generation_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (tenant, scope, generation) = parts(command)?;
        if self.scope_generation_target(tenant, scope)? != *command.target() {
            return Err(AdminError::PlanStale);
        }
        self.generation_snapshot(generation)
    }
    pub(super) fn execute_scope_generation(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (tenant, scope, generation) = parts(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action||record.payload_digest!=digest{return Err(AdminError::StoreContract);}
            if receipt(&mut tx,&record).await?{return Ok(executed(AdminResultCode::IdempotentReplay));}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            lock_admission(&mut tx).await?;
            if latest(&mut tx,tenant,scope).await?.map_or(1,|row|row.0)!=generation{return Err(AdminError::PlanStale);}
            let plan=load_live_plan(&mut tx,&record).await?;
            let bytes=postcard::to_allocvec(&action.command).map_err(|_|AdminError::CanonicalEncoding)?;
            if plan.action_digest!=*blake3::hash(&bytes).as_bytes(){return Err(AdminError::PlanDigestMismatch);}
            if plan.safety_snapshot!=self.generation_snapshot(generation)?{return Err(AdminError::PlanStale);}
            let head:i64=sqlx::query_scalar("SELECT COALESCE((SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$2),0)")
                .bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            let next=generation.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            sqlx::query("INSERT INTO aequora_admin_scope_generations VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
                .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(next).bind(id.as_uuid()).bind(digest.as_slice()).bind(self.authority.authority_id.as_uuid())
                .bind(i64::try_from(self.authority.epoch.get()).map_err(|_|AdminError::StoreContract)?).bind(head).bind(i64::try_from(now).map_err(|_|AdminError::StoreContract)?).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
    /// Reads the current scope barrier for the host-authenticated device.
    /// # Errors
    /// Rejects an inactive binding or authority timeline requiring a new reviewed bump.
    pub fn scope_generation_requirement(
        &self,
        request: DeviceRebootstrapRequest,
    ) -> Result<Option<ScopeGenerationRequirement>, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            active_binding(&mut tx, request).await?;
            if !scope_generation_pending(&mut tx, request.tenant, request.device, request.scope)
                .await
                .map_err(db_error)?
            {
                return Ok(None);
            }
            let (generation, id, authority, epoch, minimum, requested) =
                latest(&mut tx, request.tenant, request.scope)
                    .await?
                    .ok_or(AdminError::StoreContract)?;
            if authority != self.authority.authority_id.as_uuid()
                || u64::try_from(epoch).ok() != Some(self.authority.epoch.get())
            {
                return Err(AdminError::PlanStale);
            }
            Ok(Some(ScopeGenerationRequirement {
                operation: AdminOperationId::from_uuid(id),
                generation: ScopeGeneration::new(
                    u64::try_from(generation).map_err(|_| AdminError::StoreContract)?,
                )
                .map_err(|_| AdminError::StoreContract)?,
                minimum: Cursor::new(
                    self.authority.authority_id,
                    self.authority.epoch,
                    request.scope,
                    Sequence(u64::try_from(minimum).map_err(|_| AdminError::StoreContract)?),
                ),
                requested_ms: u64::try_from(requested).map_err(|_| AdminError::StoreContract)?,
            }))
        })
    }
    /// Confirms an exact current-generation installation for a host-authenticated scope-authorized device.
    /// # Errors
    /// Rejects stale generation, identity, snapshot or conflicting evidence.
    pub fn confirm_scope_generation(
        &self,
        operation: AdminOperationId,
        request: DeviceRebootstrapRequest,
        auth: &AuthContext,
        installation: &SnapshotInstallationReceipt,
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
            let (tenant,scope,_)=parts(&record.action.command)?;
            if tenant!=request.tenant||scope!=request.scope||!receipt(&mut tx,&record).await?{return Err(AdminError::StoreContract);}
            lock_admission(&mut tx).await?;
            active_binding(&mut tx,request).await?;
            let(generation,id,authority,epoch,minimum,requested)=latest(&mut tx,tenant,scope).await?.ok_or(AdminError::PlanStale)?;
            let cursor=installation.cursor;
            if id!=operation.as_uuid()||authority!=self.authority.authority_id.as_uuid()||u64::try_from(epoch).ok()!=Some(self.authority.epoch.get())
                ||cursor.authority_id!=self.authority.authority_id||cursor.authority_epoch!=self.authority.epoch||cursor.scope!=scope
                ||i64::try_from(cursor.sequence.0).map_err(|_|AdminError::InvalidTarget)?<minimum{return Err(AdminError::PlanStale);}
            let binding=i64::try_from(request.binding_generation).map_err(|_|AdminError::InvalidTarget)?;
            let bytes=postcard::to_allocvec(installation).map_err(|_|AdminError::CanonicalEncoding)?;
            let digest=blake3::hash(&bytes);
            let previous:Option<(Uuid,Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT actor_id,receipt,receipt_digest FROM aequora_scope_generation_installations WHERE tenant_id=$1 AND scope_id=$2 AND generation=$3 AND device_id=$4 AND binding_generation=$5")
                .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(generation).bind(request.device.as_uuid()).bind(binding).fetch_optional(&mut *tx).await.map_err(db_error)?;
            if let Some((actor,previous,previous_digest))=previous{
                return if actor==request.actor.as_uuid()&&previous==bytes&&previous_digest==digest.as_bytes().as_slice(){Ok(())}else{Err(AdminError::StoreContract)};
            }
            crate::feed_store::retention::lock_scope_floor(&mut tx,tenant,scope).await.map_err(|error|super::store_error(&error))?;
            let valid:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_snapshots WHERE tenant_id=$1 AND snapshot_id=$2 AND scope_id=$3 AND authority_id=$4 AND authority_epoch=$5 AND cursor_sequence=$6 AND publication_status='published' AND created_at>=to_timestamp($7::double precision/1000) AND cursor_sequence>=COALESCE((SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$3),0))")
                .bind(tenant.as_uuid()).bind(installation.snapshot_id.as_uuid()).bind(scope.as_uuid()).bind(authority).bind(epoch)
                .bind(i64::try_from(cursor.sequence.0).map_err(|_|AdminError::InvalidTarget)?).bind(requested).fetch_one(&mut *tx).await.map_err(db_error)?;
            if !valid{return Err(AdminError::PostconditionNotVerified);}
            sqlx::query("INSERT INTO aequora_scope_generation_installations VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
                .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(generation).bind(request.device.as_uuid()).bind(request.actor.as_uuid()).bind(binding)
                .bind(i64::try_from(cursor.sequence.0).map_err(|_|AdminError::InvalidTarget)?).bind(bytes).bind(digest.as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }
    pub(super) fn verifies_scope_generation_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt(&mut tx, record).await
        })
    }
}

async fn receipt(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (tenant, scope, generation) = parts(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let next = generation
        .checked_add(1)
        .ok_or(AdminError::GenerationExhausted)?;
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_scope_generations WHERE tenant_id=$1 AND scope_id=$2 AND generation=$3 AND operation_id=$4 AND action_digest=$5)")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(next).bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).fetch_one(&mut **tx).await.map_err(db_error)
}
