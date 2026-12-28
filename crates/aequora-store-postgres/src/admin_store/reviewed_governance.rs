//! Reviewed erasure, external retention and key-destruction work with durable evidence.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore, db_error,
    load_live_plan, lock_operation, lock_tenant, require_audit,
    snapshot_build::{AdminJobSpec, enqueue_admin_job},
};
use aequora_authority::{
    admin::{
        AdminAction, AdminCommand, AdminOperationId, AdminPrincipal, AdminTarget, ExecutionResult,
        SafetySnapshot,
    },
    governance::{
        DataSubjectGraph, EncryptionKeyTransition, ErasureActionKind, ErasurePlan,
        ExternalGovernanceDispatch, ExternalGovernanceProvider, ExternalGovernanceReceipt,
        ExternalGovernanceResult, ExternalGovernanceWork, IncidentBundleCustodyReceipt,
        IncidentBundleCustodyRequest, IncidentBundlePurgeRequest, KeyDestructionRequest, PurgePlan,
        SigningKeyTransition, verify_classified_action,
    },
    jobs::{
        ClaimRequest, ErrorClass, FencedUpdate, JobDescriptor, JobError, JobKind, JobPayloadRef,
        JobPayloadSchemaVersion, JobRegistry, JobRunOutcome, JobState, JobStore, JobStoreError,
    },
};
use aequora_protocol::{ChangeKind, OperationEnvelope, OperationKind, OperationMetadata};
use aequora_store::{CommitOperation, StoreError};
use aequora_types::{
    ActorId, DeviceId, EntityRef, EntityVersion, HybridTimestamp, JobId, LineageContext,
    LineageRef, OperationId, ProtocolVersion, SchemaVersion, SyncScopeId, TenantId,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction, types::Uuid};

mod incident_custody;
#[cfg(target_os = "linux")]
pub use incident_custody::FileIncidentSurface;
pub(crate) use incident_custody::MIGRATION_0080;
pub use incident_custody::{PostgresFencedIncidentPreparer, PostgresIncidentCustodyProvider};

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

pub(crate) const MIGRATION_0077: &str = r"
CREATE TABLE aequora_incident_bundle_access (
 access_id uuid PRIMARY KEY,
 operation_id uuid NOT NULL REFERENCES aequora_governance_work_executions,
 bundle_id uuid NOT NULL,
 actor_id text NOT NULL,
 accessed_at_ms bigint NOT NULL CHECK(accessed_at_ms>0),
 receipt_digest bytea NOT NULL CHECK(octet_length(receipt_digest)=32)
);
";

/// Builds reviewed custody work from a production-validated diagnostic plan. The
/// full postcard encoding binds the exact selectors, boundary, policy and approval inputs.
///
/// # Errors
/// Rejects invalid plans, protection settings and encoding bounds.
pub fn incident_bundle_work(
    plan: &aequora_diagnostics::BundlePlan,
    bundle_id: aequora_diagnostics::IncidentBundleId,
    recipient_key_digest: [u8; 32],
    requested_at_unix_ms: u64,
    expires_at_unix_ms: u64,
) -> Result<GovernanceWork, AdminError> {
    plan.request
        .validate(true)
        .map_err(|_| AdminError::InvalidTarget)?;
    plan.verify_binding()
        .map_err(|_| AdminError::InvalidTarget)?;
    let bytes = encode(plan)?;
    let request = IncidentBundleCustodyRequest {
        tenant_id: plan.request.tenant_id,
        incident_id: plan.request.incident_id.as_uuid(),
        bundle_id: bundle_id.as_uuid(),
        plan_digest: *blake3::hash(&bytes).as_bytes(),
        plan: bytes,
        recipient_key_digest,
        signature_required: plan.request.policy.require_signature.is_required(),
        max_bytes: plan.request.policy.max_bytes,
        requested_at_unix_ms,
        expires_at_unix_ms,
    };
    request.verify().map_err(|_| AdminError::InvalidTarget)?;
    Ok(GovernanceWork::CreateIncidentBundle(Box::new(request)))
}

/// Constructs an expiry purge from a previously verified immutable custody receipt.
///
/// # Errors
/// Rejects malformed receipt identities and encoding failures.
pub fn incident_bundle_purge_work(
    operation: AdminOperationId,
    receipt: &IncidentBundleCustodyReceipt,
) -> Result<GovernanceWork, AdminError> {
    let request = IncidentBundlePurgeRequest {
        tenant_id: receipt.tenant_id,
        custody_operation_id: operation,
        bundle_id: receipt.bundle_id,
        object_digest: receipt.object_digest,
        custody_receipt_digest: *blake3::hash(&encode(receipt)?).as_bytes(),
        expires_at_unix_ms: receipt.expires_at_unix_ms,
    };
    request.verify().map_err(|_| AdminError::InvalidTarget)?;
    Ok(GovernanceWork::PurgeIncidentBundle(request))
}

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

    /// Constructs the command for the normal authenticated server execution entry point.
    /// The application supplies its registered command payload and schema, while this
    /// binding supplies the reviewed identities, expected version and job causation.
    ///
    /// # Errors
    /// Rejects payload changes and invalid command version or identity.
    pub fn mapped_operation(
        &self,
        job: JobId,
        payload: Vec<u8>,
        protocol: ProtocolVersion,
        schema: SchemaVersion,
        created_at: HybridTimestamp,
    ) -> Result<OperationEnvelope, AdminError> {
        if job.as_uuid().is_nil()
            || protocol.0 == 0
            || schema.0 == 0
            || self.operation_kind == 0
            || *blake3::hash(&payload).as_bytes() != self.command_digest
        {
            return Err(AdminError::InvalidTarget);
        }
        Ok(OperationEnvelope {
            protocol_version: protocol,
            operation_id: self.operation_id(),
            tenant_id: self.plan.tenant_id,
            actor_id: self.actor,
            device_id: self.device,
            entity: self.entity,
            base_version: Some(self.expected_version),
            created_at,
            schema_version: schema,
            operation_kind: OperationKind(self.operation_kind),
            payload,
            metadata: OperationMetadata {
                lineage: LineageContext {
                    correlation_id: self.plan.correlation_id,
                    caused_by: Some(LineageRef::Job(job)),
                },
                ..OperationMetadata::default()
            },
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum GovernanceWork {
    DomainErasure(DomainErasureBinding),
    DestroyKey(KeyDestructionRequest),
    ExternalRetention(PurgePlan),
    RotateSigningKey(SigningKeyTransition),
    RevokeSigningKey(SigningKeyTransition),
    RotateEncryptionKey(EncryptionKeyTransition),
    CreateIncidentBundle(Box<IncidentBundleCustodyRequest>),
    PurgeIncidentBundle(IncidentBundlePurgeRequest),
}
impl GovernanceWork {
    fn tenant(&self) -> TenantId {
        match self {
            Self::DomainErasure(binding) => binding.plan.tenant_id,
            Self::DestroyKey(request) => request.tenant_id,
            Self::ExternalRetention(plan) => plan.tenant_id,
            Self::RotateSigningKey(request) | Self::RevokeSigningKey(request) => request.tenant_id,
            Self::RotateEncryptionKey(request) => request.tenant_id,
            Self::CreateIncidentBundle(request) => request.tenant_id,
            Self::PurgeIncidentBundle(request) => request.tenant_id,
        }
    }
    fn external_work(&self) -> Option<ExternalGovernanceWork> {
        match self {
            Self::DomainErasure(_) => None,
            Self::PurgeIncidentBundle(request) => {
                Some(ExternalGovernanceWork::PurgeIncidentBundle(*request))
            }
            Self::CreateIncidentBundle(request) => Some(
                ExternalGovernanceWork::CreateIncidentBundle(request.clone()),
            ),
            Self::DestroyKey(request) => Some(ExternalGovernanceWork::DestroyKey(*request)),
            Self::ExternalRetention(plan) => Some(ExternalGovernanceWork::Retention(plan.clone())),
            Self::RotateSigningKey(request) => {
                Some(ExternalGovernanceWork::RotateSigningKey(*request))
            }
            Self::RotateEncryptionKey(request) => {
                Some(ExternalGovernanceWork::RotateEncryptionKey(*request))
            }
            Self::RevokeSigningKey(request) => {
                Some(ExternalGovernanceWork::RevokeSigningKey(*request))
            }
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

/// The application supplies its registered payload schema and normal authenticated command
/// executor. This worker never interprets domain fields or directly writes canonical state.
#[derive(Clone, Debug)]
pub struct MappedDomainErasureCommand {
    pub payload: Vec<u8>,
    pub protocol: ProtocolVersion,
    pub schema: SchemaVersion,
    pub created_at: HybridTimestamp,
}
#[async_trait::async_trait]
pub trait DomainErasureApplication: Send + Sync {
    async fn map_command(
        &self,
        binding: &DomainErasureBinding,
    ) -> Result<MappedDomainErasureCommand, AdminError>;
    async fn execute_authorized(
        &self,
        scope: SyncScopeId,
        operation: OperationEnvelope,
    ) -> Result<(), AdminError>;
}

/// The application's exact reviewed erasure routing boundary.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct DomainErasureRoute {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub entity_type: aequora_types::EntityType,
    pub operation_kind: u16,
}

/// Startup registration of application-owned command mappings and authenticated
/// execution handlers. Both stages resolve the same exact route.
#[derive(Default)]
pub struct DomainErasureRouter<'a> {
    routes: std::collections::BTreeMap<DomainErasureRoute, DomainErasureHandlerRef<'a>>,
}

enum DomainErasureHandlerRef<'a> {
    Borrowed(&'a dyn DomainErasureApplication),
    Owned(std::sync::Arc<dyn DomainErasureApplication>),
}

impl DomainErasureHandlerRef<'_> {
    fn application(&self) -> &dyn DomainErasureApplication {
        match self {
            Self::Borrowed(handler) => *handler,
            Self::Owned(handler) => handler.as_ref(),
        }
    }
}

impl<'a> DomainErasureRouter<'a> {
    /// Registers a dedicated domain handler without replacing an existing route.
    ///
    /// # Errors
    /// Rejects invalid or duplicate registrations.
    pub fn register(
        &mut self,
        route: DomainErasureRoute,
        handler: &'a dyn DomainErasureApplication,
    ) -> Result<(), AdminError> {
        self.register_handler(route, DomainErasureHandlerRef::Borrowed(handler))
    }

    /// Registers an owned handler suitable for a long-running worker runtime.
    ///
    /// # Errors
    /// Rejects invalid or duplicate registrations.
    pub fn register_owned(
        &mut self,
        route: DomainErasureRoute,
        handler: std::sync::Arc<dyn DomainErasureApplication>,
    ) -> Result<(), AdminError> {
        self.register_handler(route, DomainErasureHandlerRef::Owned(handler))
    }

    fn register_handler(
        &mut self,
        route: DomainErasureRoute,
        handler: DomainErasureHandlerRef<'a>,
    ) -> Result<(), AdminError> {
        if route.tenant.as_uuid().is_nil()
            || route.scope.as_uuid().is_nil()
            || route.operation_kind == 0
            || self.routes.contains_key(&route)
        {
            return Err(AdminError::InvalidTarget);
        }
        self.routes.insert(route, handler);
        Ok(())
    }
}

#[async_trait::async_trait]
impl DomainErasureApplication for DomainErasureRouter<'_> {
    async fn map_command(
        &self,
        binding: &DomainErasureBinding,
    ) -> Result<MappedDomainErasureCommand, AdminError> {
        let route = DomainErasureRoute {
            tenant: binding.plan.tenant_id,
            scope: binding.scope,
            entity_type: binding.entity.entity_type,
            operation_kind: binding.operation_kind,
        };
        self.routes
            .get(&route)
            .ok_or(AdminError::InvalidTarget)?
            .application()
            .map_command(binding)
            .await
    }

    async fn execute_authorized(
        &self,
        scope: SyncScopeId,
        operation: OperationEnvelope,
    ) -> Result<(), AdminError> {
        let route = DomainErasureRoute {
            tenant: operation.tenant_id,
            scope,
            entity_type: operation.entity.entity_type,
            operation_kind: operation.operation_kind.0,
        };
        self.routes
            .get(&route)
            .ok_or(AdminError::InvalidTarget)?
            .application()
            .execute_authorized(scope, operation)
            .await
    }
}

/// Runtime handler for registered reviewed external governance jobs. The normal
/// job dispatcher owns the final lease-fenced job transition.
pub struct ReviewedExternalGovernanceHandler<R> {
    pub admin: std::sync::Arc<PostgresAdminStore<R>>,
    pub worker_id: aequora_authority::jobs::WorkerId,
    pub provider: std::sync::Arc<dyn ExternalGovernanceProvider>,
}

/// Runtime handler for registered reviewed domain erasure jobs.
pub struct ReviewedDomainErasureHandler<R> {
    pub admin: std::sync::Arc<PostgresAdminStore<R>>,
    pub worker_id: aequora_authority::jobs::WorkerId,
    pub application: std::sync::Arc<dyn DomainErasureApplication>,
}

async fn governance_handler_update<R: AdminBlockingRuntime>(
    admin: &PostgresAdminStore<R>,
    worker_id: aequora_authority::jobs::WorkerId,
    context: &aequora_authority::jobs::JobHandlerContext,
    payload: &JobPayloadRef,
    checkpoint: Option<&aequora_authority::jobs::JobCheckpoint>,
    external: bool,
) -> Result<FencedUpdate, JobError> {
    if context.cancellation_requested || checkpoint.is_some() {
        return Err(JobError::InvalidReference);
    }
    let update = FencedUpdate {
        job_id: context.job_id,
        worker_id,
        fencing_token: context.fence,
        expected_state: JobState::Running,
        now_unix_ms: 0,
    };
    let mut tx = admin
        .transaction()
        .await
        .map_err(|_| JobError::InvalidReference)?;
    let (stored, _, _) = crate::job_store::locked_lease(&mut tx, update)
        .await
        .map_err(|_| JobError::InvalidReference)?;
    let job = &stored.job;
    if job.tenant_id != context.tenant_id
        || job.attempt_count != context.attempt
        || &job.payload != payload
        || job.lineage.correlation_id != context.correlation_id
        || job.lineage.caused_by != context.caused_by
        || admin
            .job_registry
            .as_ref()
            .and_then(|registry| registry.descriptor(job.kind))
            .is_none_or(|descriptor| descriptor.requires_external_idempotency != external)
    {
        return Err(JobError::InvalidReference);
    }
    tx.commit().await.map_err(|_| JobError::InvalidReference)?;
    Ok(update)
}

fn handler_failure(error: &AdminError) -> JobRunOutcome {
    JobRunOutcome::Retryable {
        error: match error {
            AdminError::StoreUnavailable | AdminError::PlanStale => {
                ErrorClass::InfrastructureTransient
            }
            _ => ErrorClass::InvariantViolation,
        },
        retry_after_ms: None,
    }
}

impl<R: AdminBlockingRuntime> aequora_authority::jobs::FencedExternalJobHandler
    for ReviewedExternalGovernanceHandler<R>
{
}

#[async_trait::async_trait]
impl<R: AdminBlockingRuntime> aequora_authority::jobs::JobHandler
    for ReviewedExternalGovernanceHandler<R>
{
    async fn run(
        &self,
        context: &aequora_authority::jobs::JobHandlerContext,
        payload: &JobPayloadRef,
        checkpoint: Option<&aequora_authority::jobs::JobCheckpoint>,
    ) -> Result<JobRunOutcome, JobError> {
        let update = governance_handler_update(
            &self.admin,
            self.worker_id,
            context,
            payload,
            checkpoint,
            true,
        )
        .await?;
        Ok(
            match self
                .admin
                .run_reviewed_external_governance(update, self.provider.as_ref())
                .await
            {
                Ok(ExternalGovernanceProgress::Verified) => {
                    JobRunOutcome::Completed { result: None }
                }
                Ok(ExternalGovernanceProgress::AwaitingReceipt) => JobRunOutcome::Retryable {
                    error: ErrorClass::ProviderTransient,
                    retry_after_ms: None,
                },
                Err(error) => handler_failure(&error),
            },
        )
    }
}

#[async_trait::async_trait]
impl<R: AdminBlockingRuntime> aequora_authority::jobs::JobHandler
    for ReviewedDomainErasureHandler<R>
{
    async fn run(
        &self,
        context: &aequora_authority::jobs::JobHandlerContext,
        payload: &JobPayloadRef,
        checkpoint: Option<&aequora_authority::jobs::JobCheckpoint>,
    ) -> Result<JobRunOutcome, JobError> {
        let update = governance_handler_update(
            &self.admin,
            self.worker_id,
            context,
            payload,
            checkpoint,
            false,
        )
        .await?;
        Ok(
            match self
                .admin
                .run_reviewed_domain_erasure(update, self.application.as_ref())
                .await
            {
                Ok(()) => JobRunOutcome::Completed { result: None },
                Err(error) => handler_failure(&error),
            },
        )
    }
}

/// Outcome of a bounded external-governance worker pass.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExternalGovernanceProgress {
    Verified,
    AwaitingReceipt,
}

/// Registers the dedicated domain and external governance job contracts atomically.
///
/// # Errors
/// Rejects duplicate kinds, invalid descriptors and incorrectly classified external work.
pub fn register_reviewed_governance_jobs(
    registry: &mut JobRegistry,
    domain: JobDescriptor,
    external: JobDescriptor,
) -> Result<(), JobError> {
    if domain.requires_external_idempotency || !external.requires_external_idempotency {
        return Err(JobError::InvalidDescriptor);
    }
    let mut updated = registry.clone();
    updated.register(domain)?;
    updated.register(external)?;
    *registry = updated;
    Ok(())
}

#[derive(Debug)]
pub enum GovernanceWorkerError {
    Admin(AdminError),
    Store(JobStoreError),
}
impl std::fmt::Display for GovernanceWorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Admin(error) => write!(f, "{error}"),
            Self::Store(error) => write!(f, "{error}"),
        }
    }
}
impl std::error::Error for GovernanceWorkerError {}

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
        kind: match work {
            GovernanceWork::DestroyKey(_) => "postgres-reviewed-key-destruction",
            GovernanceWork::CreateIncidentBundle(_) => "postgres-reviewed-incident-bundle",
            GovernanceWork::RotateSigningKey(_) => "postgres-reviewed-key-rotation",
            GovernanceWork::RotateEncryptionKey(_) => "postgres-reviewed-encryption-key-rotation",
            GovernanceWork::RevokeSigningKey(_) => "postgres-reviewed-key-revocation",
            _ => "postgres-reviewed-governance",
        }
        .into(),
        tenant_id: Some(tenant),
        id: hex::encode(digest),
    }
}
pub(super) fn supports(command: &AdminCommand) -> bool {
    matches!(command,AdminCommand::ExecuteGovernancePlan{target} if target.kind=="postgres-reviewed-governance")
        || matches!(command,AdminCommand::CreateIncidentBundle{target} if target.kind=="postgres-reviewed-incident-bundle")
        || matches!(command,AdminCommand::DestroyKey{target} if target.kind=="postgres-reviewed-key-destruction")
        || matches!(command,AdminCommand::RotateKey{target} if target.kind=="postgres-reviewed-key-rotation")
        || matches!(command,AdminCommand::RotateKey{target} if target.kind=="postgres-reviewed-encryption-key-rotation")
        || matches!(command,AdminCommand::RevokeKey{target} if target.kind=="postgres-reviewed-key-revocation")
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
        GovernanceWork::RotateSigningKey(request) => request
            .verify(false)
            .map_err(|_| AdminError::InvalidTarget)?,
        GovernanceWork::RevokeSigningKey(request) => request
            .verify(true)
            .map_err(|_| AdminError::InvalidTarget)?,
        GovernanceWork::RotateEncryptionKey(request) => {
            request.verify().map_err(|_| AdminError::InvalidTarget)?;
        }
        GovernanceWork::CreateIncidentBundle(request) => {
            request.verify().map_err(|_| AdminError::InvalidTarget)?;
            let current: i64 = sqlx::query_scalar(
                "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(db_error)?;
            if u64::try_from(current).map_err(|_| AdminError::StoreContract)?
                >= request.expires_at_unix_ms
            {
                return Err(AdminError::PlanStale);
            }
            let plan: aequora_diagnostics::BundlePlan = decode(&request.plan)?;
            plan.request
                .validate(true)
                .map_err(|_| AdminError::InvalidTarget)?;
            plan.verify_binding()
                .map_err(|_| AdminError::InvalidTarget)?;
            if plan.request.tenant_id != request.tenant_id
                || plan.request.incident_id.as_uuid() != request.incident_id
                || plan.request.policy.max_bytes != request.max_bytes
                || plan.estimated_bytes > request.max_bytes
                || plan.request.policy.require_signature.is_required() != request.signature_required
            {
                return Err(AdminError::InvalidTarget);
            }
        }
        GovernanceWork::PurgeIncidentBundle(request) => verify_incident_purge(tx, *request).await?,
        GovernanceWork::ExternalRetention(plan) => {
            if !plan.may_execute() {
                return Err(AdminError::InvalidTarget);
            }
        }
    }
    Ok(())
}
async fn verify_incident_purge(
    tx: &mut Transaction<'_, Postgres>,
    request: IncidentBundlePurgeRequest,
) -> Result<(), AdminError> {
    request.verify().map_err(|_| AdminError::InvalidTarget)?;
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    if now < request.expires_at_unix_ms {
        return Err(AdminError::PlanStale);
    }
    let record = lock_operation(tx, request.custody_operation_id).await?;
    if record.status != AdminOperationStatus::Completed
        || !matches!(
            record.action.command,
            AdminCommand::CreateIncidentBundle { .. }
        )
    {
        return Err(AdminError::InvalidTarget);
    }
    let (tenant, digest) = parts(&record.action.command)?;
    if tenant != request.tenant_id {
        return Err(AdminError::InvalidTarget);
    }
    let (spec, _) = stage(tx, tenant, digest).await?;
    let (bytes,hash):(Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT receipt,receipt_digest FROM aequora_governance_work_executions WHERE operation_id=$1 AND action_digest=$2 AND stage_digest=$3 AND receipt IS NOT NULL").bind(request.custody_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
    if hash.as_slice() != blake3::hash(&bytes).as_bytes() {
        return Err(AdminError::StoreContract);
    }
    let receipt: GovernanceWorkReceipt = decode(&bytes)?;
    verify_receipt(tx, &spec.work, &record, digest, &receipt).await?;
    let GovernanceWorkReceipt::External(ExternalGovernanceReceipt {
        result: ExternalGovernanceResult::CreateIncidentBundle(custody),
        ..
    }) = receipt
    else {
        return Err(AdminError::PostconditionNotVerified);
    };
    if incident_bundle_purge_work(request.custody_operation_id, &custody)?
        != GovernanceWork::PurgeIncidentBundle(request)
    {
        return Err(AdminError::PostconditionNotVerified);
    }
    let GovernanceWork::CreateIncidentBundle(custody_request) = &spec.work else {
        return Err(AdminError::StoreContract);
    };
    super::incident_registry::complete_custody(
        tx,
        custody_request,
        &custody,
        JobId::from_uuid(request.custody_operation_id.as_uuid()),
        &record.action.actor.principal_id,
    )
    .await?;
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
            if let GovernanceWork::CreateIncidentBundle(request)=&spec.work {super::incident_registry::stage_custody(&mut tx,request,job_id,&action.actor.principal_id).await?;}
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
        self.runtime.wait(self.load_governance_dispatch(update))
    }

    async fn load_governance_dispatch(
        &self,
        update: FencedUpdate,
    ) -> Result<GovernanceWorkSpec, AdminError> {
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
        self.runtime
            .wait(self.prepare_external_dispatch(update, false))
    }

    async fn prepare_external_dispatch(
        &self,
        update: FencedUpdate,
        first_only: bool,
    ) -> Result<ExternalGovernanceDispatch, AdminError> {
        let mut tx = self.transaction().await?;
        let (tenant, digest, record) = load_running_execution(&mut tx, update).await?;
        if first_only {
            let attempted:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_governance_provider_attempts WHERE operation_id=$1)")
                    .bind(record.action.admin_operation_id.as_uuid()).fetch_one(&mut *tx).await.map_err(db_error)?;
            if attempted {
                return Err(AdminError::PostconditionNotVerified);
            }
        }
        let (spec, revision) = stage(&mut tx, tenant, digest).await?;
        if target(tenant, digest, &spec.work) != *record.action.command.target() {
            return Err(AdminError::StoreContract);
        }
        require_unheld(&mut tx, tenant, revision).await?;
        verify_work(&mut tx, &spec).await?;
        let (_, lease, _) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        let work = spec.work.external_work().ok_or(AdminError::InvalidTarget)?;
        let dispatch = ExternalGovernanceDispatch {
            operation_id: record.action.admin_operation_id,
            tenant,
            stage_digest: digest,
            action_digest: record.payload_digest,
            governance_revision: u64::try_from(revision).map_err(|_| AdminError::StoreContract)?,
            lease,
            work,
        };
        let dispatch_digest = dispatch.digest().map_err(|_| AdminError::InvalidTarget)?;
        // A new lease does not prove that an earlier provider attempt failed. The
        // exact existing dispatch may replay on its own lease; any different attempt
        // must recover through prior-receipt lookup.
        let earlier:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest<>$2)").bind(dispatch.operation_id.as_uuid()).bind(dispatch_digest.as_slice()).fetch_one(&mut *tx).await.map_err(db_error)?;
        if earlier {
            return Err(AdminError::PostconditionNotVerified);
        }
        sqlx::query("INSERT INTO aequora_governance_provider_attempts VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
                .bind(dispatch.operation_id.as_uuid()).bind(dispatch_digest.as_slice()).bind(encode(&dispatch)?).execute(&mut *tx).await.map_err(db_error)?;
        let stored:Vec<u8>=sqlx::query_scalar("SELECT dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest=$2")
                .bind(dispatch.operation_id.as_uuid()).bind(dispatch_digest.as_slice()).fetch_one(&mut *tx).await.map_err(db_error)?;
        if decode::<ExternalGovernanceDispatch>(&stored)? != dispatch {
            return Err(AdminError::StoreContract);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(dispatch)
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
        self.runtime
            .wait(self.load_external_attempts(update, after, limit))
    }

    async fn load_external_attempts(
        &self,
        update: FencedUpdate,
        after: Option<[u8; 32]>,
        limit: u16,
    ) -> Result<Vec<ExternalGovernanceDispatch>, AdminError> {
        if limit == 0 || limit > 64 {
            return Err(AdminError::InvalidTarget);
        }

        let mut tx = self.transaction().await?;
        let (tenant, digest, record) = load_running_execution(&mut tx, update).await?;
        let rows:Vec<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT dispatch_digest,dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND ($2::bytea IS NULL OR dispatch_digest>$2) ORDER BY dispatch_digest LIMIT $3")
                .bind(record.action.admin_operation_id.as_uuid()).bind(after.map(|value|value.to_vec())).bind(i64::from(limit)).fetch_all(&mut *tx).await.map_err(db_error)?;
        rows.into_iter()
            .map(|(stored, bytes)| {
                let dispatch: ExternalGovernanceDispatch = decode(&bytes)?;
                if dispatch.operation_id != record.action.admin_operation_id
                    || dispatch.tenant != tenant
                    || dispatch.stage_digest != digest
                    || dispatch.action_digest != record.payload_digest
                    || dispatch
                        .digest()
                        .map_err(|_| AdminError::StoreContract)?
                        .as_slice()
                        != stored.as_slice()
                {
                    return Err(AdminError::StoreContract);
                }
                Ok(dispatch)
            })
            .collect()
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
        self.runtime
            .wait(self.persist_governance_receipt(update, receipt))
    }

    async fn persist_governance_receipt(
        &self,
        update: FencedUpdate,
        receipt: &GovernanceWorkReceipt,
    ) -> Result<(), AdminError> {
        let mut tx = self.transaction().await?;
        let (tenant, digest, record) = load_running_execution(&mut tx, update).await?;
        let (spec, _) = stage(&mut tx, tenant, digest).await?;
        verify_receipt(&mut tx, &spec.work, &record, digest, receipt).await?;
        let bytes = encode(receipt)?;
        if bytes.len() > 1_048_576 {
            return Err(AdminError::InvalidTarget);
        }
        let hash = blake3::hash(&bytes);
        let changed=sqlx::query("UPDATE aequora_governance_work_executions SET receipt=$2,receipt_digest=$3 WHERE operation_id=$1 AND (receipt IS NULL OR (receipt=$2 AND receipt_digest=$3))")
                .bind(record.action.admin_operation_id.as_uuid()).bind(bytes).bind(hash.as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
        if changed.rows_affected() != 1 {
            return Err(AdminError::StoreContract);
        }
        project_incident_receipt(&mut tx, &spec.work, &record, receipt).await?;
        crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        tx.commit().await.map_err(db_error)?;
        Ok(())
    }
    /// Executes the first durable external attempt or reconciles prior attempts by lookup only.
    /// An ambiguous first attempt is never automatically resubmitted. Provider I/O is outside
    /// the SQL transaction and every completion is revalidated under the live worker fence.
    ///
    /// # Errors
    /// Rejects stale leases, invalid work and untrusted completion evidence.
    pub async fn run_reviewed_external_governance(
        &self,
        update: FencedUpdate,
        provider: &dyn ExternalGovernanceProvider,
    ) -> Result<ExternalGovernanceProgress, AdminError> {
        if self.recover_governance_worker_receipt(update, true).await? {
            return Ok(ExternalGovernanceProgress::Verified);
        }
        let attempts = self.load_external_attempts(update, None, 64).await?;
        if attempts.is_empty() {
            let dispatch = self.prepare_external_dispatch(update, true).await?;
            if let Ok(receipt) = provider.execute_fenced(&dispatch).await {
                receipt
                    .verify_against(&dispatch)
                    .map_err(|_| AdminError::PostconditionNotVerified)?;
                self.persist_governance_receipt(update, &GovernanceWorkReceipt::External(receipt))
                    .await?;
                return Ok(ExternalGovernanceProgress::Verified);
            }
        } else {
            for dispatch in attempts {
                if let Ok(Some(receipt)) = provider.lookup_fenced(&dispatch).await {
                    receipt
                        .verify_against(&dispatch)
                        .map_err(|_| AdminError::PostconditionNotVerified)?;
                    self.persist_governance_receipt(
                        update,
                        &GovernanceWorkReceipt::External(receipt),
                    )
                    .await?;
                    return Ok(ExternalGovernanceProgress::Verified);
                }
            }
        }
        Ok(ExternalGovernanceProgress::AwaitingReceipt)
    }

    /// Claims and processes one dedicated external governance job. A lost provider reply
    /// schedules lookup-only recovery using the registered retry policy. A job is completed
    /// only after its exact receipt has been committed and the lease remains current.
    ///
    /// # Errors
    /// Rejects non-dedicated claim requests, missing descriptors, stale leases and invalid evidence.
    pub async fn poll_reviewed_external_governance_once(
        &self,
        store: &crate::job_store::PostgresJobStore,
        request: ClaimRequest,
        provider: &dyn ExternalGovernanceProvider,
    ) -> Result<Option<ExternalGovernanceProgress>, GovernanceWorkerError> {
        let valid = request.limit == 1
            && request.supported_kinds.len() == 1
            && self.job_registry.as_ref().is_some_and(|registry| {
                request.supported_kinds.iter().all(|kind| {
                    registry
                        .descriptor(*kind)
                        .is_some_and(|descriptor| descriptor.requires_external_idempotency)
                })
            });
        if !valid {
            return Err(GovernanceWorkerError::Admin(AdminError::InvalidTarget));
        }
        let claims = store
            .claim_ready(request)
            .await
            .map_err(GovernanceWorkerError::Store)?;
        let Some(claim) = claims.into_iter().next() else {
            return Ok(None);
        };
        let update = FencedUpdate {
            job_id: claim.job.job_id,
            worker_id: claim.lease.worker_id,
            fencing_token: claim.lease.fencing_token,
            expected_state: JobState::Running,
            now_unix_ms: 0,
        };
        let progress = self
            .run_reviewed_external_governance(update, provider)
            .await
            .map_err(GovernanceWorkerError::Admin)?;
        let outcome = match progress {
            ExternalGovernanceProgress::Verified => JobRunOutcome::Completed { result: None },
            ExternalGovernanceProgress::AwaitingReceipt => JobRunOutcome::Retryable {
                error: ErrorClass::ProviderTransient,
                retry_after_ms: None,
            },
        };
        store
            .finish(update, outcome)
            .await
            .map_err(GovernanceWorkerError::Store)?;
        Ok(Some(progress))
    }

    /// Claims and completes one dedicated domain-erasure job through its application command executor.
    ///
    /// # Errors
    /// Rejects invalid claim configuration, stale leases and unverified command receipts.
    pub async fn poll_reviewed_domain_erasure_once(
        &self,
        store: &crate::job_store::PostgresJobStore,
        request: ClaimRequest,
        application: &dyn DomainErasureApplication,
    ) -> Result<bool, GovernanceWorkerError> {
        let valid = request.limit == 1
            && request.supported_kinds.len() == 1
            && self.job_registry.as_ref().is_some_and(|registry| {
                request.supported_kinds.iter().all(|kind| {
                    registry
                        .descriptor(*kind)
                        .is_some_and(|descriptor| !descriptor.requires_external_idempotency)
                })
            });
        if !valid {
            return Err(GovernanceWorkerError::Admin(AdminError::InvalidTarget));
        }
        let Some(claim) = store
            .claim_ready(request)
            .await
            .map_err(GovernanceWorkerError::Store)?
            .into_iter()
            .next()
        else {
            return Ok(false);
        };
        let update = FencedUpdate {
            job_id: claim.job.job_id,
            worker_id: claim.lease.worker_id,
            fencing_token: claim.lease.fencing_token,
            expected_state: JobState::Running,
            now_unix_ms: 0,
        };
        self.run_reviewed_domain_erasure(update, application)
            .await
            .map_err(GovernanceWorkerError::Admin)?;
        store
            .finish(update, JobRunOutcome::Completed { result: None })
            .await
            .map_err(GovernanceWorkerError::Store)?;
        Ok(true)
    }

    /// Maps a reviewed erasure via the application's normal authenticated command pipeline.
    /// Completion requires the exact receipt committed by Tx B, including after a lost reply.
    ///
    /// # Errors
    /// Rejects an invalid mapping, stale authorization, or missing durable postcondition.
    pub async fn run_reviewed_domain_erasure(
        &self,
        update: FencedUpdate,
        application: &dyn DomainErasureApplication,
    ) -> Result<(), AdminError> {
        if self.recover_reviewed_domain_erasure(update).await? {
            return Ok(());
        }
        let spec = self.load_governance_dispatch(update).await?;
        let GovernanceWork::DomainErasure(binding) = spec.work else {
            return Err(AdminError::InvalidTarget);
        };
        let mapped = application.map_command(&binding).await?;
        let operation = binding.mapped_operation(
            update.job_id,
            mapped.payload,
            mapped.protocol,
            mapped.schema,
            mapped.created_at,
        )?;
        let result = application
            .execute_authorized(binding.scope, operation)
            .await;
        if self.recover_reviewed_domain_erasure(update).await? {
            return Ok(());
        }
        result?;
        Err(AdminError::PostconditionNotVerified)
    }

    /// Recovers an already committed domain-erasure receipt without issuing the mapped command
    /// again, including when governance changed after Tx B committed.
    ///
    /// # Errors
    /// Rejects lost leases, non-domain work or invalid durable evidence.
    pub async fn recover_reviewed_domain_erasure(
        &self,
        update: FencedUpdate,
    ) -> Result<bool, AdminError> {
        self.recover_governance_worker_receipt(update, false).await
    }

    async fn recover_governance_worker_receipt(
        &self,
        update: FencedUpdate,
        external: bool,
    ) -> Result<bool, AdminError> {
        let mut tx = self.transaction().await?;
        let (tenant, digest, record) = load_execution(&mut tx, update, true).await?;
        let (spec, _) = stage(&mut tx, tenant, digest).await?;
        if spec.work.external_work().is_some() != external {
            return Err(AdminError::InvalidTarget);
        }
        let existing: Option<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT receipt,receipt_digest FROM aequora_governance_work_executions WHERE operation_id=$1 AND receipt IS NOT NULL")
          .bind(record.action.admin_operation_id.as_uuid()).fetch_optional(&mut *tx).await.map_err(db_error)?;
        if let Some((bytes, hash)) = existing {
            if hash.as_slice() != blake3::hash(&bytes).as_bytes() {
                return Err(AdminError::StoreContract);
            }
            verify_receipt(&mut tx, &spec.work, &record, digest, &decode(&bytes)?).await?;
            crate::job_store::locked_lease(&mut tx, update)
                .await
                .map_err(|_| AdminError::PlanStale)?;
            return Ok(true);
        }
        if record.status == AdminOperationStatus::Completed {
            return Err(AdminError::PostconditionNotVerified);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(false)
    }

    /// Returns protected incident custody metadata only to its authenticated original requestor.
    /// Every successful access is durably audited under the current authority and expiry fence.
    /// The qualified object provider enforces the corresponding artifact access policy.
    ///
    /// # Errors
    /// Rejects unauthorized, expired, incomplete or inconsistent custody records.
    pub fn read_incident_bundle_custody(
        &self,
        operation: AdminOperationId,
        actor: &AdminPrincipal,
    ) -> Result<IncidentBundleCustodyReceipt, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let receipt = authorize_incident_custody_read(&mut tx, operation, actor).await?;
            tx.commit().await.map_err(db_error)?;
            Ok(receipt)
        })
    }

    /// Reconstructs registry metadata from a completed, verified custody or purge receipt,
    /// including history created before migration 79. The caller must authorize the original
    /// administrative command. No physical effect is invoked.
    ///
    /// # Errors
    /// Rejects unverified, unauthorized or unrelated incident work.
    pub fn reconcile_incident_registry(
        &self,
        operation: AdminOperationId,
        actor: &AdminPrincipal,
    ) -> Result<(), AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            let record=lock_operation(&mut tx,operation).await?;
            record.authorize_completion_recovery(actor,now)?;
            if record.status!=AdminOperationStatus::Completed{return Err(AdminError::PostconditionNotVerified);}
            let (tenant,digest)=parts(&record.action.command)?;
            let (spec,_)=stage(&mut tx,tenant,digest).await?;
            if !matches!(spec.work,GovernanceWork::CreateIncidentBundle(_)|GovernanceWork::PurgeIncidentBundle(_)){return Err(AdminError::InvalidTarget);}
            let (bytes,hash):(Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT receipt,receipt_digest FROM aequora_governance_work_executions WHERE operation_id=$1 AND action_digest=$2 AND stage_digest=$3 AND receipt IS NOT NULL").bind(operation.as_uuid()).bind(record.payload_digest.as_slice()).bind(digest.as_slice()).fetch_optional(&mut *tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
            if hash.as_slice()!=blake3::hash(&bytes).as_bytes(){return Err(AdminError::StoreContract);}
            let receipt:GovernanceWorkReceipt=decode(&bytes)?;
            verify_receipt(&mut tx,&spec.work,&record,digest,&receipt).await?;
            project_incident_receipt(&mut tx,&spec.work,&record,&receipt).await?;
            tx.commit().await.map_err(db_error)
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
async fn authorize_incident_custody_read(
    tx: &mut Transaction<'_, Postgres>,
    operation: AdminOperationId,
    actor: &AdminPrincipal,
) -> Result<IncidentBundleCustodyReceipt, AdminError> {
    let record = lock_operation(tx, operation).await?;
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    record.authorize_completion_recovery(actor, now)?;
    if record.status != AdminOperationStatus::Completed
        || record.action.actor.principal_id != actor.principal_id
        || !matches!(
            record.action.command,
            AdminCommand::CreateIncidentBundle { .. }
        )
    {
        return Err(AdminError::Forbidden);
    }
    let (tenant, digest) = parts(&record.action.command)?;
    let (spec, _) = stage(tx, tenant, digest).await?;
    let (bytes,hash):(Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT receipt,receipt_digest FROM aequora_governance_work_executions WHERE operation_id=$1 AND action_digest=$2 AND stage_digest=$3 AND receipt IS NOT NULL").bind(operation.as_uuid()).bind(record.payload_digest.as_slice()).bind(digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
    if hash.as_slice() != blake3::hash(&bytes).as_bytes() {
        return Err(AdminError::StoreContract);
    }
    let receipt: GovernanceWorkReceipt = decode(&bytes)?;
    verify_receipt(tx, &spec.work, &record, digest, &receipt).await?;
    let GovernanceWorkReceipt::External(ExternalGovernanceReceipt {
        result: ExternalGovernanceResult::CreateIncidentBundle(receipt),
        ..
    }) = receipt
    else {
        return Err(AdminError::PostconditionNotVerified);
    };
    if now >= receipt.expires_at_unix_ms {
        return Err(AdminError::Forbidden);
    }
    let GovernanceWork::CreateIncidentBundle(request) = &spec.work else {
        return Err(AdminError::StoreContract);
    };
    super::incident_registry::complete_custody(
        tx,
        request,
        &receipt,
        JobId::from_uuid(operation.as_uuid()),
        &record.action.actor.principal_id,
    )
    .await?;
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    record.authorize_completion_recovery(actor, now)?;
    if now >= receipt.expires_at_unix_ms {
        return Err(AdminError::Forbidden);
    }
    let current = i64::try_from(now).map_err(|_| AdminError::StoreContract)?;
    sqlx::query("INSERT INTO aequora_incident_bundle_access VALUES($1,$2,$3,$4,$5,$6)")
        .bind(Uuid::now_v7())
        .bind(operation.as_uuid())
        .bind(receipt.bundle_id)
        .bind(&actor.principal_id)
        .bind(current)
        .bind(hash)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(*receipt)
}

async fn project_incident_receipt(
    tx: &mut Transaction<'_, Postgres>,
    work: &GovernanceWork,
    record: &AdminOperationRecord,
    receipt: &GovernanceWorkReceipt,
) -> Result<(), AdminError> {
    match (work, receipt) {
        (
            GovernanceWork::CreateIncidentBundle(request),
            GovernanceWorkReceipt::External(ExternalGovernanceReceipt {
                result: ExternalGovernanceResult::CreateIncidentBundle(custody),
                ..
            }),
        ) => {
            super::incident_registry::complete_custody(
                tx,
                request,
                custody,
                JobId::from_uuid(record.action.admin_operation_id.as_uuid()),
                &record.action.actor.principal_id,
            )
            .await
        }
        (
            GovernanceWork::PurgeIncidentBundle(request),
            GovernanceWorkReceipt::External(ExternalGovernanceReceipt {
                result: ExternalGovernanceResult::PurgeIncidentBundle(purge),
                ..
            }),
        ) => {
            verify_incident_purge(tx, *request).await?;
            super::incident_registry::complete_purge(tx, purge, &record.action.actor.principal_id)
                .await
        }
        _ => Ok(()),
    }
}

async fn load_running_execution(
    tx: &mut Transaction<'_, Postgres>,
    update: FencedUpdate,
) -> Result<(TenantId, [u8; 32], AdminOperationRecord), AdminError> {
    load_execution(tx, update, false).await
}
async fn load_execution(
    tx: &mut Transaction<'_, Postgres>,
    update: FencedUpdate,
    allow_completed: bool,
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
        || !(record.status == AdminOperationStatus::Executing
            || (allow_completed && record.status == AdminOperationStatus::Completed))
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
            GovernanceWork::DestroyKey(_)
            | GovernanceWork::ExternalRetention(_)
            | GovernanceWork::RotateSigningKey(_)
            | GovernanceWork::RevokeSigningKey(_)
            | GovernanceWork::RotateEncryptionKey(_)
            | GovernanceWork::CreateIncidentBundle(_)
            | GovernanceWork::PurgeIncidentBundle(_),
            GovernanceWorkReceipt::External(receipt),
        ) => {
            let bytes:Vec<u8>=sqlx::query_scalar("SELECT dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest=$2")
                .bind(record.action.admin_operation_id.as_uuid()).bind(receipt.dispatch_digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
            let dispatch: ExternalGovernanceDispatch = decode(&bytes)?;
            let expected = work
                .external_work()
                .ok_or(AdminError::PostconditionNotVerified)?;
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
            if matches!(work, GovernanceWork::CreateIncidentBundle(_))
                && let Some(local) = incident_custody::lookup_receipt(tx, &dispatch).await?
                && &local != receipt
            {
                return Err(AdminError::PostconditionNotVerified);
            }
            if let GovernanceWork::PurgeIncidentBundle(request) = work {
                let local:bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_incident_custody_artifacts WHERE operation_id=$1)").bind(request.custody_operation_id.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
                if local
                    && incident_custody::lookup_receipt(tx, &dispatch)
                        .await?
                        .as_ref()
                        != Some(receipt)
                {
                    return Err(AdminError::PostconditionNotVerified);
                }
            }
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

/// Returns a bounded fingerprint of already dispatched external work. Reconciliation
/// of such a job can only look up the prior provider attempts, never create a new effect.
pub(super) async fn governance_job_reconciliation_evidence(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    job: JobId,
) -> Result<Option<blake3::Hash>, AdminError> {
    type EvidenceRow = (Uuid, Vec<u8>, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);
    let row:Option<EvidenceRow>=sqlx::query_as("SELECT operation_id,stage_digest,action_digest,receipt,receipt_digest FROM aequora_governance_work_executions WHERE tenant_id=$1 AND job_id=$2").bind(tenant.as_uuid()).bind(job.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((operation, digest, action, receipt, receipt_digest)) = row else {
        return Ok(None);
    };
    let digest: [u8; 32] = digest.try_into().map_err(|_| AdminError::StoreContract)?;
    let record = lock_operation(tx, AdminOperationId::from_uuid(operation)).await?;
    let (spec, _) = stage(tx, tenant, digest).await?;
    let work = spec.work.external_work().ok_or(AdminError::InvalidTarget)?;
    if !matches!(
        record.status,
        AdminOperationStatus::Executing | AdminOperationStatus::Completed
    ) || (record.status == AdminOperationStatus::Completed && receipt.is_none())
        || record.payload_digest.as_slice() != action
        || record.action.digest()? != record.payload_digest
        || target(tenant, digest, &spec.work) != *record.action.command.target()
    {
        return Err(AdminError::StoreContract);
    }
    let attempts:Vec<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT dispatch_digest,dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 ORDER BY dispatch_digest LIMIT 65").bind(operation).fetch_all(&mut **tx).await.map_err(db_error)?;
    if attempts.is_empty() || attempts.len() > 64 {
        return Err(AdminError::PostconditionNotVerified);
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(&action);
    hasher.update(&digest);
    for (hash, bytes) in attempts {
        let dispatch: ExternalGovernanceDispatch = decode(&bytes)?;
        if dispatch.operation_id.as_uuid() != operation
            || dispatch.tenant != tenant
            || dispatch.action_digest != record.payload_digest
            || dispatch.stage_digest != digest
            || dispatch.work != work
            || dispatch
                .digest()
                .map_err(|_| AdminError::StoreContract)?
                .as_slice()
                != hash.as_slice()
        {
            return Err(AdminError::StoreContract);
        }
        hasher.update(&hash);
    }
    if let (Some(bytes), Some(hash)) = (receipt, receipt_digest) {
        if blake3::hash(&bytes).as_bytes().as_slice() != hash.as_slice() {
            return Err(AdminError::StoreContract);
        }
        verify_receipt(tx, &spec.work, &record, digest, &decode(&bytes)?).await?;
        hasher.update(&hash);
    }
    Ok(Some(hasher.finalize()))
}
