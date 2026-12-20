//! Reviewed erasure, external retention and key-destruction work with durable evidence.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    load_live_plan, lock_operation, lock_tenant, require_audit,
    snapshot_build::{AdminJobSpec, enqueue_admin_job},
};
use aequora_authority::{
    admin::{
        AdminAction, AdminCommand, AdminOperationId, AdminTarget, ExecutionResult, SafetySnapshot,
    },
    governance::{
        DataSubjectGraph, ErasureActionKind, ErasurePlan, ExternalGovernanceDispatch,
        ExternalGovernanceReceipt, ExternalGovernanceWork, KeyDestructionRequest, PurgePlan,
        verify_classified_action,
    },
    jobs::{FencedUpdate, JobKind, JobPayloadRef, JobPayloadSchemaVersion, JobState},
};
use aequora_protocol::ChangeKind;
use aequora_store::{CommitOperation, StoreError};
use aequora_types::{
    ActorId, DeviceId, EntityRef, EntityVersion, JobId, OperationId, SyncScopeId, TenantId,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Uuid};

pub(crate) const MIGRATION_0075: &str = r"
CREATE TABLE aequora_governance_work_stages(
 tenant_id uuid NOT NULL,digest bytea NOT NULL CHECK(octet_length(digest)=32),
 governance_revision bigint NOT NULL CHECK(governance_revision>0),
 request bytea NOT NULL CHECK(octet_length(request)<=16777216),
 domain_operation_id uuid,
 PRIMARY KEY(tenant_id,digest)
);
CREATE INDEX aequora_governance_domain_operation ON aequora_governance_work_stages(tenant_id,domain_operation_id) WHERE domain_operation_id IS NOT NULL;
CREATE TABLE aequora_governance_work_executions(
 operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
 tenant_id uuid NOT NULL,stage_digest bytea NOT NULL,
 job_id uuid NOT NULL UNIQUE REFERENCES aequora_runtime_jobs(job_id),
 action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
 domain_operation_id uuid,
 receipt bytea CHECK(octet_length(receipt)<=1048576),
 receipt_digest bytea CHECK(octet_length(receipt_digest)=32),
 CHECK((receipt IS NULL)=(receipt_digest IS NULL)),
 FOREIGN KEY(tenant_id,stage_digest) REFERENCES aequora_governance_work_stages,
 UNIQUE(tenant_id,domain_operation_id)
);
CREATE TABLE aequora_governance_provider_attempts(
 operation_id uuid NOT NULL REFERENCES aequora_governance_work_executions,
 dispatch_digest bytea NOT NULL CHECK(octet_length(dispatch_digest)=32),
 dispatch bytea NOT NULL CHECK(octet_length(dispatch)<=16777216),
 PRIMARY KEY(operation_id,dispatch_digest)
);

";

/// Trusted application command mapping for one classified erasure action. The domain
/// handler remains responsible for the actual field changes under the normal Tx B pipeline.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct DomainErasureBinding {
    pub plan: ErasurePlan,
    pub classification_generation: u64,
    pub action_id: [u8; 32],
    pub entity: EntityRef,
    pub expected_version: EntityVersion,
    pub actor: ActorId,
    pub device: DeviceId,
    pub scope: SyncScopeId,
    pub operation_kind: u16,
    pub command_digest: [u8; 32],
}
impl DomainErasureBinding {
    /// Stable operation identity for the reviewed plan action.
    #[must_use]
    pub fn operation_id(&self) -> OperationId {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"aequora-reviewed-domain-erasure-v1");
        hasher.update(self.plan.tenant_id.as_uuid().as_bytes());
        hasher.update(&self.plan.digest);
        hasher.update(&self.action_id);
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
        OperationId::from_uuid(Uuid::from_bytes(bytes))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GovernanceWork {
    DomainErasure(DomainErasureBinding),
    DestroyKey(KeyDestructionRequest),
    ExternalRetention(PurgePlan),
}
impl GovernanceWork {
    fn tenant(&self) -> TenantId {
        match self {
            Self::DomainErasure(binding) => binding.plan.tenant_id,
            Self::DestroyKey(request) => request.tenant_id,
            Self::ExternalRetention(plan) => plan.tenant_id,
        }
    }
    fn domain_id(&self) -> Option<Uuid> {
        match self {
            Self::DomainErasure(binding) => Some(binding.operation_id().as_uuid()),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GovernanceWorkSpec {
    pub work: GovernanceWork,
    pub job_kind: JobKind,
    pub job_version: JobPayloadSchemaVersion,
    pub retention_class: u16,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GovernanceWorkReceipt {
    DomainErasure,
    External(ExternalGovernanceReceipt),
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, AdminError> {
    postcard::to_allocvec(value).map_err(|_| AdminError::CanonicalEncoding)
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, AdminError> {
    postcard::from_bytes(bytes).map_err(|_| AdminError::StoreContract)
}
fn stage_digest(revision: i64, request: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"aequora-governance-stage-v1");
    h.update(&revision.to_le_bytes());
    h.update(request);
    *h.finalize().as_bytes()
}
fn target(tenant: TenantId, digest: [u8; 32], work: &GovernanceWork) -> AdminTarget {
    AdminTarget {
        kind: if matches!(work, GovernanceWork::DestroyKey(_)) {
            "postgres-reviewed-key-destruction"
        } else {
            "postgres-reviewed-governance"
        }
        .into(),
        tenant_id: Some(tenant),
        id: hex::encode(digest),
    }
}
pub(super) fn supports(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::ExecuteGovernancePlan{target} if target.kind=="postgres-reviewed-governance")
        || matches!(command,AdminCommand::DestroyKey{target} if target.kind=="postgres-reviewed-key-destruction")
}
fn parts(command: &AdminCommand) -> Result<(TenantId, [u8; 32]), AdminError> {
    if !supports(command) {
        return Err(AdminError::InvalidTarget);
    }
    let target = command.target();
    Ok((
        target.tenant_id.ok_or(AdminError::InvalidTarget)?,
        hex::decode(&target.id)
            .map_err(|_| AdminError::InvalidTarget)?
            .try_into()
            .map_err(|_| AdminError::InvalidTarget)?,
    ))
}

async fn require_unheld(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    revision: i64,
) -> Result<(), AdminError> {
    if lock_tenant(tx, tenant).await.map_err(db_error)? != revision {
        return Err(AdminError::PlanStale);
    }
    let held:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_legal_holds WHERE tenant_id=$1 AND release_operation IS NULL)").bind(tenant.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
    if held {
        return Err(AdminError::LegalHoldBlocks);
    }
    Ok(())
}
async fn classify_domain(
    tx: &mut Transaction<'_, Postgres>,
    binding: &DomainErasureBinding,
) -> Result<ChangeKind, AdminError> {
    if binding.command_digest == [0; 32]
        || binding.operation_kind == 0
        || binding.classification_generation == 0
    {
        return Err(AdminError::InvalidTarget);
    }
    let subject = encode(&binding.plan.subject)?;
    let digest = blake3::hash(&subject);
    let row:Option<(i64,Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT h.generation,c.graph,c.graph_digest FROM aequora_subject_classification_heads h JOIN aequora_subject_classifications c USING(tenant_id,subject_digest,generation) WHERE h.tenant_id=$1 AND h.subject_digest=$2 AND h.graph_digest=c.graph_digest FOR SHARE OF h")
        .bind(binding.plan.tenant_id.as_uuid()).bind(digest.as_bytes().as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let (generation, bytes, hash) = row.ok_or(AdminError::PlanStale)?;
    if u64::try_from(generation).ok() != Some(binding.classification_generation)
        || hash.as_slice() != blake3::hash(&bytes).as_bytes()
    {
        return Err(AdminError::PlanStale);
    }
    let graph: DataSubjectGraph = decode(&bytes)?;
    match verify_classified_action(&binding.plan, &graph, binding.action_id)
        .map_err(|_| AdminError::InvalidTarget)?
    {
        ErasureActionKind::DeleteEntity(entity) if entity == binding.entity => {
            Ok(ChangeKind::Tombstone)
        }
        ErasureActionKind::PseudonymizeFields { entity, .. } if entity == binding.entity => {
            Ok(ChangeKind::Upsert)
        }
        _ => Err(AdminError::InvalidTarget),
    }
}
async fn verify_work(
    tx: &mut Transaction<'_, Postgres>,
    spec: &GovernanceWorkSpec,
) -> Result<(), AdminError> {
    if spec.retention_class == 0 {
        return Err(AdminError::InvalidTarget);
    }
    match &spec.work {
        GovernanceWork::DomainErasure(binding) => {
            classify_domain(tx, binding).await?;
        }
        GovernanceWork::DestroyKey(request) => {
            request.verify().map_err(|_| AdminError::InvalidTarget)?;
        }
        GovernanceWork::ExternalRetention(plan) => {
            if !plan.may_execute() {
                return Err(AdminError::InvalidTarget);
            }
        }
    }
    Ok(())
}
async fn stage(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    digest: [u8; 32],
) -> Result<(GovernanceWorkSpec, i64), AdminError> {
    let (revision,bytes):(i64,Vec<u8>)=sqlx::query_as("SELECT governance_revision,request FROM aequora_governance_work_stages WHERE tenant_id=$1 AND digest=$2")
        .bind(tenant.as_uuid()).bind(digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::InvalidTarget)?;
    if stage_digest(revision, &bytes) != digest {
        return Err(AdminError::StoreContract);
    }
    let spec: GovernanceWorkSpec = decode(&bytes)?;
    if spec.work.tenant() != tenant {
        return Err(AdminError::StoreContract);
    }
    Ok((spec, revision))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Stages exact application-reviewed work for a subsequent independently approved admin action.
    /// Staging alone does not authorize a mutation or external provider effect.
    ///
    /// # Errors
    /// Rejects invalid work, stale classification, committed operation reuse or active holds.
    pub fn reviewed_governance_target(
        &self,
        spec: &GovernanceWorkSpec,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let tenant=spec.work.tenant();
            if let Some(id)=spec.work.domain_id(){
                let key=format!("operation:{tenant}:{id}");
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))").bind(key).execute(&mut *tx).await.map_err(db_error)?;
                let committed:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_applied_operations WHERE tenant_id=$1 AND operation_id=$2)").bind(tenant.as_uuid()).bind(id).fetch_one(&mut *tx).await.map_err(db_error)?;
                if committed{return Err(AdminError::PlanStale);}
            }
            let revision=lock_tenant(&mut tx,tenant).await.map_err(db_error)?;
            require_unheld(&mut tx,tenant,revision).await?;
            verify_work(&mut tx,spec).await?;
            let bytes=encode(spec)?;
            if bytes.len()>16*1024*1024{return Err(AdminError::InvalidTarget);}
            let digest=stage_digest(revision,&bytes);
            sqlx::query("INSERT INTO aequora_governance_work_stages VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
                .bind(tenant.as_uuid()).bind(digest.as_slice()).bind(revision).bind(&bytes).bind(spec.work.domain_id()).execute(&mut *tx).await.map_err(db_error)?;
            let (stored,stored_revision)=stage(&mut tx,tenant,digest).await?;
            if stored!=*spec||stored_revision!=revision{return Err(AdminError::StoreContract);}
            tx.commit().await.map_err(db_error)?;
            Ok(target(tenant,digest,&spec.work))
        })
    }
    pub(super) fn reviewed_governance_safety(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (tenant, digest) = parts(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let (spec, revision) = stage(&mut tx, tenant, digest).await?;
            if target(tenant, digest, &spec.work) != *command.target() {
                return Err(AdminError::InvalidTarget);
            }
            require_unheld(&mut tx, tenant, revision).await?;
            verify_work(&mut tx, &spec).await?;
            let rev = u64::try_from(revision).map_err(|_| AdminError::StoreContract)?;
            Ok(SafetySnapshot {
                authority_epoch: self.authority.epoch,
                policy_generation: ConfigGeneration::INITIAL,
                governance_generation: rev,
                target_version: rev,
            })
        })
    }
    pub(super) fn execute_reviewed_governance(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (tenant, digest) = parts(&action.command)?;
        let id = action.admin_operation_id;
        let action_digest = action.digest()?;
        let job_id = JobId::from_uuid(id.as_uuid());
        let result = ExecutionResult {
            result_code: AdminResultCode::AcceptedAsJob,
            job_id: Some(job_id),
            postcondition_verified: false,
        };
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action || record.payload_digest!=action_digest{return Err(AdminError::StoreContract);}
            let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_governance_work_executions WHERE operation_id=$1 AND action_digest=$2 AND stage_digest=$3 AND job_id=$4)")
              .bind(id.as_uuid()).bind(action_digest.as_slice()).bind(digest.as_slice()).bind(job_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if exists{return Ok(result);}
            if record.status!=AdminOperationStatus::Executing{return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            let plan=load_live_plan(&mut tx,&record).await?;
            let (spec,revision)=stage(&mut tx,tenant,digest).await?;
            let rev=u64::try_from(revision).map_err(|_|AdminError::StoreContract)?;
            if target(tenant,digest,&spec.work)!=*action.command.target() || plan.action_digest!=*blake3::hash(&encode(&action.command)?).as_bytes()
                || plan.safety_snapshot!=(SafetySnapshot{authority_epoch:self.authority.epoch,policy_generation:ConfigGeneration::INITIAL,governance_generation:rev,target_version:rev}){
                return Err(AdminError::PlanStale);
            }
            require_unheld(&mut tx,tenant,revision).await?;
            verify_work(&mut tx,&spec).await?;
            let registry=self.job_registry.clone().ok_or(AdminError::InvalidTarget)?;
            let external=!matches!(&spec.work,GovernanceWork::DomainErasure(_));
            let descriptor=registry.descriptor(spec.job_kind).filter(|d|d.payload_versions.contains(&spec.job_version)&&d.requires_external_idempotency==external).ok_or(AdminError::InvalidTarget)?;
            enqueue_admin_job(&mut tx,&crate::job_store::PostgresJobStore::new(self.pool.clone(),self.authority,registry.clone()),
                AdminJobSpec{job_id,tenant,kind:spec.job_kind,version:spec.job_version,retention_class:spec.retention_class,payload:JobPayloadRef::Inline(digest.to_vec()),required_capabilities:descriptor.required_capabilities.clone(),epoch:self.authority.epoch}).await?;
            sqlx::query("INSERT INTO aequora_governance_work_executions(operation_id,tenant_id,stage_digest,job_id,action_digest,domain_operation_id) VALUES($1,$2,$3,$4,$5,$6)")
                .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(digest.as_slice()).bind(job_id.as_uuid()).bind(action_digest.as_slice()).bind(spec.work.domain_id()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(result)
        })
    }
    /// Reads a reviewed work dispatch under its current durable job lease and governance fence.
    /// External effects require the provider's own current physical fencing and idempotency;
    /// reading this dispatch is not proof that such an effect has occurred.
    ///
    /// # Errors
    /// Rejects lost lease, stale classification, changed revision or active hold.
    pub fn reviewed_governance_dispatch(
        &self,
        update: FencedUpdate,
    ) -> Result<GovernanceWorkSpec, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let (tenant, digest, record) = load_running_execution(&mut tx, update).await?;
            let (spec, revision) = stage(&mut tx, tenant, digest).await?;
            if target(tenant, digest, &spec.work) != *record.action.command.target() {
                return Err(AdminError::StoreContract);
            }
            require_unheld(&mut tx, tenant, revision).await?;
            verify_work(&mut tx, &spec).await?;
            tx.commit().await.map_err(db_error)?;
            Ok(spec)
        })
    }
    /// Commits the exact provider attempt before any external call. The provider must
    /// validate live fencing before irreversible effects; this returns no completion evidence.
    ///
    /// # Errors
    /// Rejects stale approvals, leases, holds and non-external work.
    pub fn reviewed_external_governance_dispatch(
        &self,
        update: FencedUpdate,
    ) -> Result<ExternalGovernanceDispatch, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let (tenant,digest,record)=load_running_execution(&mut tx,update).await?;
            let (spec,revision)=stage(&mut tx,tenant,digest).await?;
            require_unheld(&mut tx,tenant,revision).await?;
            verify_work(&mut tx,&spec).await?;
            let (_,lease,_)=crate::job_store::locked_lease(&mut tx,update).await.map_err(|_|AdminError::PlanStale)?;
            let work=match spec.work {
                GovernanceWork::DestroyKey(request)=>ExternalGovernanceWork::DestroyKey(request),
                GovernanceWork::ExternalRetention(plan)=>ExternalGovernanceWork::Retention(plan),
                GovernanceWork::DomainErasure(_)=>return Err(AdminError::InvalidTarget),
            };
            let dispatch=ExternalGovernanceDispatch{operation_id:record.action.admin_operation_id,tenant,stage_digest:digest,action_digest:record.payload_digest,governance_revision:u64::try_from(revision).map_err(|_|AdminError::StoreContract)?,lease,work};
            let dispatch_digest=dispatch.digest().map_err(|_|AdminError::InvalidTarget)?;
            sqlx::query("INSERT INTO aequora_governance_provider_attempts VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
                .bind(dispatch.operation_id.as_uuid()).bind(dispatch_digest.as_slice()).bind(encode(&dispatch)?).execute(&mut *tx).await.map_err(db_error)?;
            let stored:Vec<u8>=sqlx::query_scalar("SELECT dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest=$2")
                .bind(dispatch.operation_id.as_uuid()).bind(dispatch_digest.as_slice()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if decode::<ExternalGovernanceDispatch>(&stored)?!=dispatch{return Err(AdminError::StoreContract);}
            tx.commit().await.map_err(db_error)?;
            Ok(dispatch)
        })
    }
    /// Pages already committed provider attempts for lookup-only reconciliation.
    /// A changed hold or governance revision does not authorize a new effect,
    /// but must not prevent recovering an earlier durable receipt.
    ///
    /// # Errors
    /// Rejects invalid bounds, lost job lease and inconsistent historic attempts.
    pub fn reviewed_external_governance_attempts(
        &self,
        update: FencedUpdate,
        after: Option<[u8; 32]>,
        limit: u16,
    ) -> Result<Vec<ExternalGovernanceDispatch>, AdminError> {
        if limit == 0 || limit > 64 {
            return Err(AdminError::InvalidTarget);
        }
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let (tenant,digest,record)=load_running_execution(&mut tx,update).await?;
            let rows:Vec<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT dispatch_digest,dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND ($2::bytea IS NULL OR dispatch_digest>$2) ORDER BY dispatch_digest LIMIT $3")
                .bind(record.action.admin_operation_id.as_uuid()).bind(after.map(|value|value.to_vec())).bind(i64::from(limit)).fetch_all(&mut *tx).await.map_err(db_error)?;
            rows.into_iter().map(|(stored,bytes)| {
                let dispatch:ExternalGovernanceDispatch=decode(&bytes)?;
                if dispatch.operation_id!=record.action.admin_operation_id||dispatch.tenant!=tenant||dispatch.stage_digest!=digest||dispatch.action_digest!=record.payload_digest||dispatch.digest().map_err(|_|AdminError::StoreContract)?.as_slice()!=stored.as_slice(){return Err(AdminError::StoreContract);}
                Ok(dispatch)
            }).collect()
        })
    }
    /// Records exact completion evidence from a host-authenticated, qualified provider or
    /// the normal Tx B ledger. This method does not execute destructive provider effects.
    ///
    /// # Errors
    /// Rejects lost lease, conflicting replay and invalid or absent completion proof.
    pub fn confirm_reviewed_governance(
        &self,
        update: FencedUpdate,
        receipt: &GovernanceWorkReceipt,
    ) -> Result<(), AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let (tenant,digest,record)=load_running_execution(&mut tx,update).await?;
            let (spec,_)=stage(&mut tx,tenant,digest).await?;
            verify_receipt(&mut tx,&spec.work,&record,digest,receipt).await?;
            let bytes=encode(receipt)?;
            if bytes.len()>1_048_576{return Err(AdminError::InvalidTarget);}
            let hash=blake3::hash(&bytes);
            let changed=sqlx::query("UPDATE aequora_governance_work_executions SET receipt=$2,receipt_digest=$3 WHERE operation_id=$1 AND (receipt IS NULL OR (receipt=$2 AND receipt_digest=$3))")
                .bind(record.action.admin_operation_id.as_uuid()).bind(bytes).bind(hash.as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            if changed.rows_affected()!=1{return Err(AdminError::StoreContract);}
            crate::job_store::locked_lease(&mut tx,update).await.map_err(|_|AdminError::PlanStale)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }
    pub(super) fn verifies_reviewed_governance_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let (tenant,digest)=parts(&record.action.command)?;
            let row:Option<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT receipt,receipt_digest FROM aequora_governance_work_executions WHERE operation_id=$1 AND action_digest=$2 AND stage_digest=$3 AND receipt IS NOT NULL")
                .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(digest.as_slice()).fetch_optional(&mut *tx).await.map_err(db_error)?;
            let Some((bytes,hash))=row else{return Ok(false);};
            if hash.as_slice()!=blake3::hash(&bytes).as_bytes(){return Err(AdminError::StoreContract);}
            let (spec,_)=stage(&mut tx,tenant,digest).await?;
            verify_receipt(&mut tx,&spec.work,record,digest,&decode(&bytes)?).await?;
            Ok(true)
        })
    }
}
async fn load_running_execution(
    tx: &mut Transaction<'_, Postgres>,
    update: FencedUpdate,
) -> Result<(TenantId, [u8; 32], AdminOperationRecord), AdminError> {
    if update.expected_state != JobState::Running {
        return Err(AdminError::InvalidTarget);
    }
    let (stored, _, _) = crate::job_store::locked_lease(tx, update)
        .await
        .map_err(|_| AdminError::PlanStale)?;
    let (operation,tenant,digest,action_digest):(Uuid,Uuid,Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT operation_id,tenant_id,stage_digest,action_digest FROM aequora_governance_work_executions WHERE job_id=$1")
        .bind(update.job_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::InvalidTarget)?;
    let record = lock_operation(tx, AdminOperationId::from_uuid(operation)).await?;
    if stored.job.tenant_id.as_uuid() != tenant
        || stored.job.payload != JobPayloadRef::Inline(digest.clone())
        || record.status != AdminOperationStatus::Executing
        || record.payload_digest.as_slice() != action_digest
        || record.action.digest()? != record.payload_digest
        || parts(&record.action.command)?
            != (
                TenantId::from_uuid(tenant),
                digest
                    .clone()
                    .try_into()
                    .map_err(|_| AdminError::StoreContract)?,
            )
    {
        return Err(AdminError::StoreContract);
    }
    Ok((
        TenantId::from_uuid(tenant),
        digest.try_into().map_err(|_| AdminError::StoreContract)?,
        record,
    ))
}
async fn verify_receipt(
    tx: &mut Transaction<'_, Postgres>,
    work: &GovernanceWork,
    record: &AdminOperationRecord,
    stage_digest: [u8; 32],
    receipt: &GovernanceWorkReceipt,
) -> Result<(), AdminError> {
    match (work, receipt) {
        (GovernanceWork::DomainErasure(binding), GovernanceWorkReceipt::DomainErasure) => {
            let found:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_applied_operations l JOIN aequora_audit_log a USING(tenant_id,operation_id)
                WHERE l.tenant_id=$1 AND l.operation_id=$2 AND l.event_id=a.event_id AND l.payload_digest=$3 AND a.command_digest=$3 AND l.operation_kind=$4 AND l.scope_id=$5 AND a.entity_type=$6 AND a.entity_id=$7 AND a.actor_id=$8 AND a.device_id=$9 AND l.correlation_id=$10 AND l.caused_by_kind=3 AND l.caused_by_id=$11 AND a.caused_by_kind=3 AND a.caused_by_id=$11)")
                .bind(binding.plan.tenant_id.as_uuid()).bind(binding.operation_id().as_uuid()).bind(binding.command_digest.as_slice()).bind(i32::from(binding.operation_kind)).bind(binding.scope.as_uuid()).bind(i32::from(binding.entity.entity_type.get())).bind(binding.entity.entity_id.as_uuid()).bind(binding.actor.as_uuid()).bind(binding.device.as_uuid()).bind(binding.plan.correlation_id.as_uuid()).bind(record.action.admin_operation_id.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
            if !found {
                return Err(AdminError::PostconditionNotVerified);
            }
        }
        (
            GovernanceWork::DestroyKey(_) | GovernanceWork::ExternalRetention(_),
            GovernanceWorkReceipt::External(receipt),
        ) => {
            let bytes:Vec<u8>=sqlx::query_scalar("SELECT dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest=$2")
                .bind(record.action.admin_operation_id.as_uuid()).bind(receipt.dispatch_digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
            let dispatch: ExternalGovernanceDispatch = decode(&bytes)?;
            let expected = match work {
                GovernanceWork::DestroyKey(request) => ExternalGovernanceWork::DestroyKey(*request),
                GovernanceWork::ExternalRetention(plan) => {
                    ExternalGovernanceWork::Retention(plan.clone())
                }
                GovernanceWork::DomainErasure(_) => {
                    return Err(AdminError::PostconditionNotVerified);
                }
            };
            if dispatch.operation_id != record.action.admin_operation_id
                || dispatch.stage_digest != stage_digest
                || dispatch.action_digest != record.payload_digest
                || dispatch.work != expected
            {
                return Err(AdminError::PostconditionNotVerified);
            }
            receipt
                .verify_against(&dispatch)
                .map_err(|_| AdminError::PostconditionNotVerified)?;
        }
        _ => return Err(AdminError::PostconditionNotVerified),
    }
    Ok(())
}

/// Called inside normal Tx B after the duplicate ledger check and before domain mutation.
pub(crate) async fn authorize_domain_erasure_commit(
    tx: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
) -> Result<(), StoreError> {
    let staged:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_governance_work_stages WHERE tenant_id=$1 AND domain_operation_id=$2)")
        .bind(commit.tenant_id.as_uuid()).bind(commit.operation_id.as_uuid()).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    if !staged {
        return Ok(());
    }
    let row:Option<(Vec<u8>,Uuid,Uuid,Vec<u8>)>=sqlx::query_as("SELECT stage_digest,job_id,operation_id,action_digest FROM aequora_governance_work_executions WHERE tenant_id=$1 AND domain_operation_id=$2")
        .bind(commit.tenant_id.as_uuid()).bind(commit.operation_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(crate::postgres_error)?;
    let (digest, job, admin_id, action_digest) =
        row.ok_or_else(|| StoreError::permanent("erasure command is awaiting review"))?;
    lock_live_domain_job(tx, commit.tenant_id, job).await?;
    let record = lock_operation(tx, AdminOperationId::from_uuid(admin_id))
        .await
        .map_err(|_| StoreError::permanent("erasure admin evidence unavailable"))?;
    if record.status != AdminOperationStatus::Executing
        || record.payload_digest.as_slice() != action_digest
        || record.action.digest().ok() != Some(record.payload_digest)
    {
        return Err(StoreError::permanent("erasure admin authorization changed"));
    }
    let (spec, revision) = stage(
        tx,
        commit.tenant_id,
        digest
            .try_into()
            .map_err(|_| StoreError::permanent("invalid erasure stage digest"))?,
    )
    .await
    .map_err(|_| StoreError::permanent("invalid erasure stage"))?;
    require_unheld(tx, commit.tenant_id, revision)
        .await
        .map_err(|_| StoreError::permanent("erasure governance fence changed"))?;
    let GovernanceWork::DomainErasure(binding) = spec.work else {
        return Err(StoreError::permanent("invalid domain erasure binding"));
    };
    let kind = classify_domain(tx, &binding)
        .await
        .map_err(|_| StoreError::permanent("erasure classification changed"))?;
    if commit.operation_id != binding.operation_id()
        || commit.scope_id != binding.scope
        || commit.entity != binding.entity
        || commit.actor_id != binding.actor
        || commit.device_id != binding.device
        || commit.operation_kind != binding.operation_kind
        || commit.command_digest != binding.command_digest
        || commit.expected_version != Some(binding.expected_version)
        || commit.change_kind != kind
        || commit.operation_lineage.correlation_id != binding.plan.correlation_id
        || commit.operation_lineage.caused_by
            != Some(aequora_types::LineageRef::Job(JobId::from_uuid(job)))
    {
        return Err(StoreError::permanent(
            "reviewed erasure command or live job mismatch",
        ));
    }
    Ok(())
}

async fn lock_live_domain_job(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    job: Uuid,
) -> Result<(), StoreError> {
    let present: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM aequora_runtime_jobs WHERE tenant_id=$1 AND job_id=$2 FOR SHARE",
    )
    .bind(tenant.as_uuid())
    .bind(job)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    if present.is_none() {
        return Err(StoreError::permanent("erasure job unavailable"));
    }
    let active:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_runtime_jobs WHERE tenant_id=$1 AND job_id=$2 AND state='running' AND lease_expires_ms>floor(extract(epoch FROM clock_timestamp())*1000)::bigint AND (deadline_ms IS NULL OR deadline_ms>floor(extract(epoch FROM clock_timestamp())*1000)::bigint))")
        .bind(tenant.as_uuid()).bind(job).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    if !active {
        return Err(StoreError::transient("erasure job lease lost"));
    }
    Ok(())
}

/// Persists the reviewed erasure completion receipt within the same Tx B as its ledger.
pub(crate) async fn record_domain_erasure_commit(
    tx: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
) -> Result<(), StoreError> {
    let job:Option<Uuid>=sqlx::query_scalar("SELECT job_id FROM aequora_governance_work_executions WHERE tenant_id=$1 AND domain_operation_id=$2")
        .bind(commit.tenant_id.as_uuid()).bind(commit.operation_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(crate::postgres_error)?;
    let Some(job) = job else {
        return Ok(());
    };
    lock_live_domain_job(tx, commit.tenant_id, job).await?;
    let bytes = postcard::to_allocvec(&GovernanceWorkReceipt::DomainErasure)
        .map_err(|_| StoreError::permanent("erasure receipt encoding failed"))?;
    let hash = blake3::hash(&bytes);
    let changed=sqlx::query("UPDATE aequora_governance_work_executions SET receipt=$3,receipt_digest=$4 WHERE tenant_id=$1 AND domain_operation_id=$2 AND (receipt IS NULL OR (receipt=$3 AND receipt_digest=$4))")
        .bind(commit.tenant_id.as_uuid()).bind(commit.operation_id.as_uuid()).bind(bytes).bind(hash.as_bytes().as_slice()).execute(&mut **tx).await.map_err(crate::postgres_error)?;
    if changed.rows_affected() != 1 {
        return Err(StoreError::permanent("erasure receipt conflict"));
    }
    Ok(())
}
