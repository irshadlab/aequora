//! Application-owned authorization and domain execution boundary.

use aequora_protocol::{ChangeKind, OperationEnvelope, RejectionCode, SessionMetadata};
use aequora_types::{
    ActorId, DeviceId, EventId, JobId, LineageContext, LineageRef, OperationId, SchemaVersion,
    TenantId,
};
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    sync::Arc,
};
use thiserror::Error;

/// Server-derived authenticated identity. Client claims must match it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AuthContext {
    /// Authenticated actor.
    pub actor_id: ActorId,
    /// Authenticated tenant.
    pub tenant_id: TenantId,
    /// Authenticated device.
    pub device_id: DeviceId,
}

impl AuthContext {
    /// Converts a policy-validated security identity into the mandatory sync identity.
    ///
    /// This is the intended bridge from transport authentication into authoritative execution.
    /// A protected sync request cannot proceed without an active, server-validated device binding.
    ///
    /// # Errors
    ///
    /// Returns [`aequora_security::SecurityError::DeviceBindingRequired`] when the validated
    /// authentication context does not bind an active device required by synchronization.
    pub fn from_validated_security(
        context: &aequora_security::ValidatedAuthContext,
    ) -> Result<Self, aequora_security::SecurityError> {
        if context.device_state() != Some(aequora_security::DeviceState::Active) {
            return Err(aequora_security::SecurityError::DeviceBindingRequired);
        }
        let device_id = context
            .device_id()
            .ok_or(aequora_security::SecurityError::DeviceBindingRequired)?;
        Ok(Self {
            actor_id: context.principal_id(),
            tenant_id: context.tenant_id(),
            device_id,
        })
    }
}

/// Untrusted operation before authenticated identity claims are checked.
#[derive(Clone, Copy, Debug)]
pub struct IncomingOperation<'a>(&'a OperationEnvelope);

impl<'a> IncomingOperation<'a> {
    /// Wraps one structurally validated but still untrusted operation.
    #[must_use]
    pub const fn new(operation: &'a OperationEnvelope) -> Self {
        Self(operation)
    }

    /// Checks every claimed identity against the connection-derived context.
    ///
    /// # Errors
    ///
    /// Returns [`ExecutionError`] when tenant, actor, or device claims differ.
    pub fn authenticate(
        self,
        auth: &AuthContext,
    ) -> Result<AuthenticatedOperation<'a>, ExecutionError> {
        if self.0.tenant_id != auth.tenant_id
            || self.0.actor_id != auth.actor_id
            || self.0.device_id != auth.device_id
        {
            return Err(ExecutionError::identity_mismatch(
                "operation identity does not match the authenticated context",
            ));
        }
        Ok(AuthenticatedOperation(self.0))
    }
}

/// Operation whose identity claims match the authenticated connection.
#[derive(Clone, Copy, Debug)]
pub struct AuthenticatedOperation<'a>(&'a OperationEnvelope);

impl<'a> AuthenticatedOperation<'a> {
    /// Borrows the underlying wire envelope for application authorization.
    #[must_use]
    pub const fn envelope(self) -> &'a OperationEnvelope {
        self.0
    }

    /// Builds server-trusted identity and causal metadata after claim authentication succeeds.
    #[must_use]
    pub fn provenance(self, auth: &AuthContext) -> TrustedProvenance {
        TrustedProvenance {
            actor_id: auth.actor_id,
            tenant_id: auth.tenant_id,
            device_id: auth.device_id,
            operation_id: self.0.operation_id,
            operation_lineage: self
                .0
                .metadata
                .lineage
                .resolved_for_operation(self.0.operation_id),
        }
    }

    /// Marks successful application authorization. Callers should invoke this only after their
    /// policy has approved the operation.
    #[must_use]
    pub const fn authorize(self) -> AuthorizedOperation<'a> {
        AuthorizedOperation(self.0)
    }
}

/// Server-trusted provenance created only from an authenticated operation and connection context.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TrustedProvenance {
    actor_id: ActorId,
    tenant_id: TenantId,
    device_id: DeviceId,
    operation_id: OperationId,
    operation_lineage: LineageContext,
}

impl TrustedProvenance {
    /// Authenticated actor responsible for the originating command.
    #[must_use]
    pub const fn actor_id(self) -> ActorId {
        self.actor_id
    }

    /// Authenticated tenant that owns every derived artifact.
    #[must_use]
    pub const fn tenant_id(self) -> TenantId {
        self.tenant_id
    }

    /// Authenticated device that submitted the originating command.
    #[must_use]
    pub const fn device_id(self) -> DeviceId {
        self.device_id
    }

    /// Original operation identifier.
    #[must_use]
    pub const fn operation_id(self) -> OperationId {
        self.operation_id
    }

    /// Client-originating lineage retained by the operation ledger and audit record.
    #[must_use]
    pub const fn operation_lineage(self) -> LineageContext {
        self.operation_lineage
    }

    /// Creates the primary authoritative event lineage with the operation as direct cause.
    #[must_use]
    pub const fn primary_event(self, event_id: EventId) -> DerivedEventProvenance {
        DerivedEventProvenance {
            event_id,
            lineage: self
                .operation_lineage
                .derived(LineageRef::Operation(self.operation_id)),
        }
    }

    /// Creates durable job/outbox metadata while retaining the originating correlation chain.
    #[must_use]
    pub const fn job(self, job_id: JobId, caused_by: LineageRef) -> JobProvenance {
        JobProvenance {
            job_id,
            lineage: self.operation_lineage.derived(caused_by),
        }
    }
}

/// Identity and inherited lineage for a server-derived authoritative event.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DerivedEventProvenance {
    /// Stable event identity allocated by the server.
    pub event_id: EventId,
    /// Correlation-preserving direct causal reference.
    pub lineage: LineageContext,
}

impl DerivedEventProvenance {
    /// Derives a follow-up event whose direct cause is this event.
    #[must_use]
    pub const fn derive(self, event_id: EventId) -> Self {
        Self {
            event_id,
            lineage: self.lineage.derived(LineageRef::Event(self.event_id)),
        }
    }
}

/// Required durable metadata for a job/outbox record derived from an authenticated operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JobProvenance {
    /// Stable job identity.
    pub job_id: JobId,
    /// Inherited correlation and direct cause; persist this alongside the job payload.
    pub lineage: LineageContext,
}

/// Authenticated operation approved by application authorization policy.
#[derive(Clone, Copy, Debug)]
pub struct AuthorizedOperation<'a>(&'a OperationEnvelope);

impl<'a> AuthorizedOperation<'a> {
    /// Borrows the underlying envelope for conflict and authoritative-state validation.
    #[must_use]
    pub const fn envelope(self) -> &'a OperationEnvelope {
        self.0
    }

    /// Marks successful structural, business-precondition, and conflict validation.
    #[must_use]
    pub const fn validate(self) -> ValidatedOperation<'a> {
        ValidatedOperation(self.0)
    }
}

/// Authorized operation whose authoritative preconditions were validated.
#[derive(Clone, Copy, Debug)]
pub struct ValidatedOperation<'a>(&'a OperationEnvelope);

impl<'a> ValidatedOperation<'a> {
    /// Converts a validated operation into the only type accepted by execution.
    #[must_use]
    pub const fn executable(self) -> ExecutableOperation<'a> {
        ExecutableOperation(self.0)
    }
}

/// Fully planned operation accepted by [`OperationExecutor::execute`].
#[derive(Clone, Copy, Debug)]
pub struct ExecutableOperation<'a>(&'a OperationEnvelope);

impl<'a> ExecutableOperation<'a> {
    /// Borrows the underlying envelope for decoding and domain execution.
    #[must_use]
    pub const fn envelope(self) -> &'a OperationEnvelope {
        self.0
    }
}

/// Current authoritative snapshot passed into an application handler.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CurrentEntity {
    /// Current version.
    pub version: aequora_types::EntityVersion,
    /// Opaque application-owned snapshot bytes.
    pub payload: Vec<u8>,
    /// Whether the snapshot is a tombstone.
    pub tombstone: bool,
}

/// Mutation produced only after application authorization and validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthoritativeMutation {
    /// Authoritative payload to persist and journal.
    pub payload: Vec<u8>,
    /// Upsert or tombstone.
    pub change_kind: ChangeKind,
}

/// Typed application rejection.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[error("{message}")]
pub struct ExecutionError {
    /// Stable rejection category.
    pub code: RejectionCode,
    /// Bounded, non-sensitive explanation.
    pub message: String,
}

impl ExecutionError {
    /// Constructs an authenticated-identity mismatch.
    #[must_use]
    pub fn identity_mismatch(message: impl Into<String>) -> Self {
        Self {
            code: RejectionCode::IdentityMismatch,
            message: message.into(),
        }
    }

    /// Constructs an authorization rejection.
    #[must_use]
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            code: RejectionCode::Unauthorized,
            message: message.into(),
        }
    }

    /// Constructs a business-rule rejection.
    #[must_use]
    pub fn business_rule(message: impl Into<String>) -> Self {
        Self {
            code: RejectionCode::BusinessRule,
            message: message.into(),
        }
    }

    /// Constructs a malformed or unknown operation rejection.
    #[must_use]
    pub fn invalid_operation(message: impl Into<String>) -> Self {
        Self {
            code: RejectionCode::InvalidOperation,
            message: message.into(),
        }
    }

    /// Constructs an unsupported domain-schema rejection.
    #[must_use]
    pub fn schema_incompatible(message: impl Into<String>) -> Self {
        Self {
            code: RejectionCode::SchemaIncompatible,
            message: message.into(),
        }
    }
}

/// Application operation registry/dispatcher.
///
/// Implementations decode `operation.payload` according to `operation_kind`, authorize
/// against `AuthContext`, validate business rules, and return an authoritative mutation.
#[async_trait]
pub trait OperationExecutor: Send + Sync {
    /// Authorizes a requested partial sync scope before any entity or journal data is read.
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError>;

    /// Authorizes an operation before authoritative state is disclosed or conflict-tested.
    async fn authorize<'a>(
        &self,
        auth: &AuthContext,
        operation: AuthenticatedOperation<'a>,
    ) -> Result<AuthorizedOperation<'a>, ExecutionError>;

    /// Validates business rules and executes an authorized operation into a
    /// store-independent mutation.
    async fn execute(
        &self,
        auth: &AuthContext,
        operation: ExecutableOperation<'_>,
        current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError>;
}

/// Strongly typed domain command registered with [`OperationRegistry`].
pub trait DomainOperation: DeserializeOwned + Send + Sync + 'static {
    /// Stable operation kind on the wire.
    const KIND: u16;
    /// Current application payload schema understood by its handler.
    const CURRENT_SCHEMA: u16;
}

/// Authorization and execution logic for one typed domain command.
///
/// This compatibility boundary does not receive a captured execution context and therefore does
/// not, by itself, qualify for full deterministic replay. New replayable authority paths should
/// implement `crate::replay::ReplayHandler`, persist its `ExecutionPlan` through a native atomic
/// commit, and keep this handler only as an integration facade where required.
#[async_trait]
pub trait OperationHandler<O>: Send + Sync
where
    O: DomainOperation,
{
    /// Authorizes the decoded command before authoritative entity state is read.
    async fn authorize(
        &self,
        auth: &AuthContext,
        operation: &O,
        envelope: &OperationEnvelope,
    ) -> Result<(), ExecutionError>;

    /// Validates and executes the decoded command against current authoritative state.
    async fn execute(
        &self,
        auth: &AuthContext,
        operation: &O,
        envelope: &OperationEnvelope,
        current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError>;
}

/// Application authorization for a requested partial synchronization scope.
#[async_trait]
pub trait ScopeAuthorizer: Send + Sync {
    /// Authorizes all requested opaque partition selectors before data access.
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError>;
}

/// Identity produced by a credential verifier, including the exact device binding generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BoundSyncIdentity {
    pub auth: AuthContext,
    pub binding_generation: u64,
}

/// Result of authenticating a high-entropy opaque bearer credential.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BoundCredentialError {
    Invalid,
    Expired,
    Revoked,
    Unavailable,
}

/// Host credential backend. The bearer is borrowed solely for verification.
#[async_trait]
pub trait BoundCredentialVerifier: Send + Sync {
    async fn verify_bearer(&self, bearer: &str) -> Result<BoundSyncIdentity, BoundCredentialError>;
}

/// Provider-authenticated external subject and device/session identity. The provider
/// verifies signature, issuer, audience and token validity before constructing this assertion.
#[derive(Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ExternalIdentityKey {
    pub issuer: String,
    pub subject: String,
    pub audience: String,
    pub binding: String,
}
impl ExternalIdentityKey {
    /// Produces the exact bounded local lookup digest without storing provider identifiers.
    ///
    /// # Errors
    /// Rejects empty or oversized external identity components.
    pub fn digest(&self) -> Result<[u8; 32], BoundCredentialError> {
        if [&self.issuer, &self.subject, &self.audience, &self.binding]
            .iter()
            .any(|value| value.trim().is_empty() || value.len() > 512)
        {
            return Err(BoundCredentialError::Invalid);
        }
        let bytes = postcard::to_stdvec(self).map_err(|_| BoundCredentialError::Invalid)?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}
#[derive(Clone, Eq, PartialEq)]
pub struct ExternalIdentityAssertion {
    pub key: ExternalIdentityKey,
    pub expires_at_unix_ms: u64,
}
#[async_trait]
pub trait ExternalIdentityProvider: Send + Sync {
    async fn verify_external_bearer(
        &self,
        bearer: &str,
    ) -> Result<ExternalIdentityAssertion, BoundCredentialError>;
}
#[async_trait]
pub trait ExternalIdentityResolver: Send + Sync {
    async fn resolve_external_identity(
        &self,
        assertion: &ExternalIdentityAssertion,
    ) -> Result<BoundSyncIdentity, BoundCredentialError>;
}

/// Composes the external provider's credential verification with the local authoritative binding.
pub struct ExternalBoundCredentialVerifier {
    pub provider: std::sync::Arc<dyn ExternalIdentityProvider>,
    pub bindings: std::sync::Arc<dyn ExternalIdentityResolver>,
}
#[async_trait]
impl BoundCredentialVerifier for ExternalBoundCredentialVerifier {
    async fn verify_bearer(&self, bearer: &str) -> Result<BoundSyncIdentity, BoundCredentialError> {
        let assertion = self.provider.verify_external_bearer(bearer).await?;
        self.bindings.resolve_external_identity(&assertion).await
    }
}

/// Rechecks authoritative tenant and device admission after credential verification.
#[async_trait]
pub trait SyncBindingAuthorizer: Send + Sync {
    async fn binding_is_allowed(
        &self,
        identity: BoundSyncIdentity,
    ) -> Result<bool, crate::admin::AdminError>;
}

/// Receives installation evidence after current scope authorization and credential verification.
pub trait SnapshotInstallationSink: Send + Sync {
    /// Called on a blocking execution boundary.
    ///
    /// # Errors
    /// Rejects unavailable storage or invalid, stale or unauthorized evidence.
    fn report_installation(
        &self,
        identity: BoundSyncIdentity,
        session: &SessionMetadata,
        receipt: aequora_protocol::SnapshotInstallationReceipt,
    ) -> Result<(), crate::admin::AdminError>;
}

/// Pure adapter that upgrades one supported historical payload directly to the handler's
/// current schema. Database migrations remain separate.
pub trait PayloadMigrator: Send + Sync {
    /// Returns current-schema Postcard bytes for a historical payload.
    ///
    /// # Errors
    ///
    /// Returns [`ExecutionError`] when the historical payload is malformed or cannot be upgraded.
    fn migrate(&self, from: SchemaVersion, payload: &[u8]) -> Result<Vec<u8>, ExecutionError>;
}

#[async_trait]
trait ErasedOperationHandler: Send + Sync {
    async fn authorize(
        &self,
        auth: &AuthContext,
        envelope: &OperationEnvelope,
    ) -> Result<(), ExecutionError>;

    async fn execute(
        &self,
        auth: &AuthContext,
        envelope: &OperationEnvelope,
        current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError>;
}

struct TypedHandler<O, H> {
    handler: H,
    minimum_schema: u16,
    migrator: Option<Arc<dyn PayloadMigrator>>,
    marker: std::marker::PhantomData<fn() -> O>,
}

impl<O, H> TypedHandler<O, H>
where
    O: DomainOperation,
{
    fn decode(&self, envelope: &OperationEnvelope) -> Result<O, ExecutionError> {
        let schema = envelope.schema_version.0;
        if schema < self.minimum_schema || schema > O::CURRENT_SCHEMA {
            return Err(ExecutionError::schema_incompatible(format!(
                "operation schema {schema} is outside supported range {}..={}",
                self.minimum_schema,
                O::CURRENT_SCHEMA
            )));
        }
        if schema == O::CURRENT_SCHEMA {
            return postcard::from_bytes(&envelope.payload).map_err(|_| {
                ExecutionError::invalid_operation("current operation payload is malformed")
            });
        }
        let migrator = self.migrator.as_ref().ok_or_else(|| {
            ExecutionError::schema_incompatible("historical operation requires a migration adapter")
        })?;
        let current = migrator.migrate(envelope.schema_version, &envelope.payload)?;
        postcard::from_bytes(&current).map_err(|_| {
            ExecutionError::invalid_operation("migrated operation payload is malformed")
        })
    }
}

#[async_trait]
impl<O, H> ErasedOperationHandler for TypedHandler<O, H>
where
    O: DomainOperation,
    H: OperationHandler<O>,
{
    async fn authorize(
        &self,
        auth: &AuthContext,
        envelope: &OperationEnvelope,
    ) -> Result<(), ExecutionError> {
        let operation = self.decode(envelope)?;
        self.handler.authorize(auth, &operation, envelope).await
    }

    async fn execute(
        &self,
        auth: &AuthContext,
        envelope: &OperationEnvelope,
        current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError> {
        let operation = self.decode(envelope)?;
        self.handler
            .execute(auth, &operation, envelope, current)
            .await
    }
}

/// Invalid typed registration configuration.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum RegistrationError {
    /// An operation kind already has a handler.
    #[error("operation kind {0} is already registered")]
    Duplicate(u16),
    /// The minimum supported schema is zero or newer than the command's current schema.
    #[error("operation schema window is invalid")]
    SchemaWindow,
}

/// Typed operation dispatcher with an explicit scope authorizer and schema compatibility window.
pub struct OperationRegistry {
    scope_authorizer: Arc<dyn ScopeAuthorizer>,
    handlers: HashMap<u16, Arc<dyn ErasedOperationHandler>>,
}

impl OperationRegistry {
    /// Creates an empty registry. Requiring an authorizer prevents an accidental allow-all scope.
    #[must_use]
    pub fn new<A>(scope_authorizer: A) -> Self
    where
        A: ScopeAuthorizer + 'static,
    {
        Self {
            scope_authorizer: Arc::new(scope_authorizer),
            handlers: HashMap::new(),
        }
    }

    /// Registers a handler for only its current payload schema.
    ///
    /// # Errors
    ///
    /// Returns [`RegistrationError::Duplicate`] when the operation kind is already registered.
    pub fn register<O, H>(&mut self, handler: H) -> Result<&mut Self, RegistrationError>
    where
        O: DomainOperation,
        H: OperationHandler<O> + 'static,
    {
        self.register_inner::<O, H>(handler, O::CURRENT_SCHEMA, None)
    }

    /// Registers a handler and direct migration adapter for a bounded historical schema window.
    ///
    /// # Errors
    ///
    /// Returns [`RegistrationError`] for duplicate kinds or an invalid compatibility window.
    pub fn register_with_migration<O, H, M>(
        &mut self,
        minimum_schema: u16,
        handler: H,
        migrator: M,
    ) -> Result<&mut Self, RegistrationError>
    where
        O: DomainOperation,
        H: OperationHandler<O> + 'static,
        M: PayloadMigrator + 'static,
    {
        self.register_inner::<O, H>(handler, minimum_schema, Some(Arc::new(migrator)))
    }

    fn register_inner<O, H>(
        &mut self,
        handler: H,
        minimum_schema: u16,
        migrator: Option<Arc<dyn PayloadMigrator>>,
    ) -> Result<&mut Self, RegistrationError>
    where
        O: DomainOperation,
        H: OperationHandler<O> + 'static,
    {
        if minimum_schema == 0 || minimum_schema > O::CURRENT_SCHEMA {
            return Err(RegistrationError::SchemaWindow);
        }
        if self.handlers.contains_key(&O::KIND) {
            return Err(RegistrationError::Duplicate(O::KIND));
        }
        self.handlers.insert(
            O::KIND,
            Arc::new(TypedHandler::<O, H> {
                handler,
                minimum_schema,
                migrator,
                marker: std::marker::PhantomData,
            }),
        );
        Ok(self)
    }

    fn handler(
        &self,
        operation_kind: u16,
    ) -> Result<&Arc<dyn ErasedOperationHandler>, ExecutionError> {
        self.handlers.get(&operation_kind).ok_or_else(|| {
            ExecutionError::invalid_operation(format!(
                "operation kind {operation_kind} is not registered"
            ))
        })
    }
}

#[async_trait]
impl OperationExecutor for OperationRegistry {
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError> {
        self.scope_authorizer.authorize_scope(auth, session).await
    }

    async fn authorize<'a>(
        &self,
        auth: &AuthContext,
        operation: AuthenticatedOperation<'a>,
    ) -> Result<AuthorizedOperation<'a>, ExecutionError> {
        let envelope = operation.envelope();
        self.handler(envelope.operation_kind.0)?
            .authorize(auth, envelope)
            .await?;
        Ok(operation.authorize())
    }

    async fn execute(
        &self,
        auth: &AuthContext,
        operation: ExecutableOperation<'_>,
        current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError> {
        let envelope = operation.envelope();
        self.handler(envelope.operation_kind.0)?
            .execute(auth, envelope, current)
            .await
    }
}

/// Invalid intra-batch operation dependency graph.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum DependencyError {
    /// An operation ID appeared more than once.
    #[error("operation {0} appears more than once in the dependency graph")]
    Duplicate(aequora_types::OperationId),
    /// Intra-batch dependencies contain a cycle. No operation should execute.
    #[error("operation dependency graph contains a cycle")]
    Cycle,
}

/// Deterministic topological execution plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DependencyPlan {
    ordered_indices: Vec<usize>,
    groups: Vec<Vec<usize>>,
}

impl DependencyPlan {
    /// Operation indexes in stable topological order.
    #[must_use]
    pub fn ordered_indices(&self) -> &[usize] {
        &self.ordered_indices
    }

    /// Independent topological levels. CPU-only validation within one level may run in parallel.
    #[must_use]
    pub fn groups(&self) -> &[Vec<usize>] {
        &self.groups
    }
}

/// Builds a stable `O(V + E)` dependency plan for operations contained in one batch.
/// Dependencies outside the batch remain server-ledger prerequisites and are not graph edges.
///
/// # Errors
///
/// Returns [`DependencyError::Duplicate`] for duplicate operation IDs and
/// [`DependencyError::Cycle`] when no topological execution order exists.
pub fn plan_dependencies(
    operations: &[OperationEnvelope],
) -> Result<DependencyPlan, DependencyError> {
    let mut positions = HashMap::with_capacity(operations.len());
    for (index, operation) in operations.iter().enumerate() {
        if positions.insert(operation.operation_id, index).is_some() {
            return Err(DependencyError::Duplicate(operation.operation_id));
        }
    }

    let mut indegree = vec![0_usize; operations.len()];
    let mut outgoing = vec![Vec::new(); operations.len()];
    for (index, operation) in operations.iter().enumerate() {
        for dependency in &operation.metadata.dependencies {
            if let Some(&dependency_index) = positions.get(dependency) {
                indegree[index] = indegree[index].saturating_add(1);
                outgoing[dependency_index].push(index);
            }
        }
    }

    let mut ready: BinaryHeap<Reverse<usize>> = indegree
        .iter()
        .enumerate()
        .filter_map(|(index, degree)| (*degree == 0).then_some(Reverse(index)))
        .collect();
    let mut ordered_indices = Vec::with_capacity(operations.len());
    let mut groups = Vec::new();
    while !ready.is_empty() {
        let mut group = Vec::with_capacity(ready.len());
        while let Some(Reverse(index)) = ready.pop() {
            group.push(index);
        }
        for &index in &group {
            ordered_indices.push(index);
            for &dependent in &outgoing[index] {
                indegree[dependent] = indegree[dependent].saturating_sub(1);
                if indegree[dependent] == 0 {
                    ready.push(Reverse(dependent));
                }
            }
        }
        groups.push(group);
    }
    if ordered_indices.len() != operations.len() {
        return Err(DependencyError::Cycle);
    }
    Ok(DependencyPlan {
        ordered_indices,
        groups,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_protocol::{OperationKind, OperationMetadata};
    use aequora_types::{
        EntityId, EntityRef, EntityType, HybridTimestamp, NodeId, OperationId, ProtocolVersion,
    };
    use serde::{Deserialize, Serialize};

    #[test]
    fn verification_only_device_cannot_construct_sync_identity()
    -> Result<(), aequora_security::SecurityError> {
        use aequora_security::{
            AssuranceLevel, AuthMethod, AuthenticationEvidence, AuthenticationPolicy, DeviceState,
        };
        let policy = AuthenticationPolicy {
            trusted_issuers: ["issuer".to_owned()].into(),
            required_audience: "sync".into(),
            require_device_binding: true,
            minimum_assurance: AssuranceLevel::MultiFactor,
            max_authentication_age_ms: 1_000,
        };
        let mut evidence = AuthenticationEvidence {
            principal_id: ActorId::new(),
            tenant_id: TenantId::new(),
            device_id: Some(DeviceId::new()),
            auth_method: AuthMethod::BearerToken,
            assurance: AssuranceLevel::MultiFactor,
            issuer: "issuer".into(),
            audience: "sync".into(),
            authenticated_at_unix_ms: 100,
            expires_at_unix_ms: 1_000,
            device_state: Some(DeviceState::VerificationOnly),
        };
        let verified = policy.authenticate(evidence.clone(), 200)?;
        assert_eq!(
            AuthContext::from_validated_security(&verified),
            Err(aequora_security::SecurityError::DeviceBindingRequired)
        );
        evidence.device_state = Some(DeviceState::Active);
        let active = policy.authenticate(evidence, 200)?;
        assert!(AuthContext::from_validated_security(&active).is_ok());
        Ok(())
    }

    #[derive(Deserialize, Serialize)]
    struct CurrentCommand {
        value: u16,
    }

    impl DomainOperation for CurrentCommand {
        const KIND: u16 = 9;
        const CURRENT_SCHEMA: u16 = 2;
    }

    #[derive(Deserialize, Serialize)]
    struct LegacyCommand {
        value: u8,
    }

    struct CommandMigration;

    impl PayloadMigrator for CommandMigration {
        fn migrate(&self, from: SchemaVersion, payload: &[u8]) -> Result<Vec<u8>, ExecutionError> {
            if from != SchemaVersion(1) {
                return Err(ExecutionError::schema_incompatible(
                    "only schema one can be migrated",
                ));
            }
            let legacy: LegacyCommand = postcard::from_bytes(payload)
                .map_err(|_| ExecutionError::invalid_operation("legacy payload is malformed"))?;
            postcard::to_stdvec(&CurrentCommand {
                value: u16::from(legacy.value),
            })
            .map_err(|_| ExecutionError::invalid_operation("migration encoding failed"))
        }
    }

    struct AllowScope;

    #[async_trait]
    impl ScopeAuthorizer for AllowScope {
        async fn authorize_scope(
            &self,
            _auth: &AuthContext,
            _session: &SessionMetadata,
        ) -> Result<(), ExecutionError> {
            Ok(())
        }
    }

    struct CurrentHandler;

    #[async_trait]
    impl OperationHandler<CurrentCommand> for CurrentHandler {
        async fn authorize(
            &self,
            _auth: &AuthContext,
            _operation: &CurrentCommand,
            _envelope: &OperationEnvelope,
        ) -> Result<(), ExecutionError> {
            Ok(())
        }

        async fn execute(
            &self,
            _auth: &AuthContext,
            operation: &CurrentCommand,
            _envelope: &OperationEnvelope,
            _current: Option<&CurrentEntity>,
        ) -> Result<AuthoritativeMutation, ExecutionError> {
            Ok(AuthoritativeMutation {
                payload: operation.value.to_be_bytes().to_vec(),
                change_kind: ChangeKind::Upsert,
            })
        }
    }

    fn envelope(payload: Vec<u8>, schema_version: SchemaVersion) -> OperationEnvelope {
        OperationEnvelope {
            protocol_version: ProtocolVersion::V1,
            operation_id: OperationId::new(),
            tenant_id: TenantId::new(),
            actor_id: ActorId::new(),
            device_id: DeviceId::new(),
            entity: EntityRef {
                entity_type: EntityType::new(1).unwrap_or_else(|error| panic!("{error}")),
                entity_id: EntityId::new(),
            },
            base_version: None,
            created_at: HybridTimestamp {
                physical_ms: 1,
                logical: 0,
                node: NodeId::new(),
            },
            schema_version,
            operation_kind: OperationKind(CurrentCommand::KIND),
            payload,
            metadata: OperationMetadata::default(),
        }
    }

    #[test]
    fn registry_migrates_only_the_explicit_schema_window() {
        futures_executor::block_on(async {
            let mut registry = OperationRegistry::new(AllowScope);
            registry
                .register_with_migration::<CurrentCommand, _, _>(
                    1,
                    CurrentHandler,
                    CommandMigration,
                )
                .unwrap_or_else(|error| panic!("{error}"));
            let legacy = LegacyCommand { value: 42 };
            let operation = envelope(
                postcard::to_stdvec(&legacy).unwrap_or_else(|error| panic!("{error}")),
                SchemaVersion(1),
            );
            let auth = AuthContext {
                actor_id: operation.actor_id,
                tenant_id: operation.tenant_id,
                device_id: operation.device_id,
            };

            let authenticated = IncomingOperation::new(&operation)
                .authenticate(&auth)
                .unwrap_or_else(|error| panic!("{error}"));
            let authorized = registry
                .authorize(&auth, authenticated)
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            let mutation = registry
                .execute(&auth, authorized.validate().executable(), None)
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            assert_eq!(mutation.payload, 42_u16.to_be_bytes());

            let unsupported = envelope(Vec::new(), SchemaVersion(3));
            let unsupported_auth = AuthContext {
                actor_id: unsupported.actor_id,
                tenant_id: unsupported.tenant_id,
                device_id: unsupported.device_id,
            };
            let unsupported = IncomingOperation::new(&unsupported)
                .authenticate(&unsupported_auth)
                .unwrap_or_else(|error| panic!("{error}"));
            assert!(matches!(
                registry.authorize(&unsupported_auth, unsupported).await,
                Err(ExecutionError {
                    code: RejectionCode::SchemaIncompatible,
                    ..
                })
            ));
        });
    }

    #[test]
    fn authenticated_provenance_preserves_correlation_for_events_and_jobs() {
        let operation = envelope(Vec::new(), SchemaVersion(1));
        let auth = AuthContext {
            actor_id: operation.actor_id,
            tenant_id: operation.tenant_id,
            device_id: operation.device_id,
        };
        let authenticated = IncomingOperation::new(&operation)
            .authenticate(&auth)
            .unwrap_or_else(|error| panic!("{error}"));
        let provenance = authenticated.provenance(&auth);
        let event = provenance.primary_event(EventId::new());
        let derived = event.derive(EventId::new());
        let job = provenance.job(JobId::new(), LineageRef::Event(derived.event_id));

        assert_eq!(provenance.tenant_id(), auth.tenant_id);
        assert_eq!(
            event.lineage.correlation_id,
            operation.metadata.lineage.correlation_id
        );
        assert_eq!(
            event.lineage.caused_by,
            Some(LineageRef::Operation(operation.operation_id))
        );
        assert_eq!(derived.lineage.correlation_id, event.lineage.correlation_id);
        assert_eq!(
            derived.lineage.caused_by,
            Some(LineageRef::Event(event.event_id))
        );
        assert_eq!(job.lineage.correlation_id, event.lineage.correlation_id);
        assert_eq!(
            job.lineage.caused_by,
            Some(LineageRef::Event(derived.event_id))
        );
    }
}
