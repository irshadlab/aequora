//! Secret-free provider dispatch and receipt contract for reviewed external governance.
use super::{
    GovernanceError, GovernanceJobState, KeyDestructionReceipt, KeyDestructionRequest, PurgePlan,
    PurgeVerificationReport, TenantKeyId,
};
use crate::{admin::AdminOperationId, jobs::JobLease};
use aequora_types::TenantId;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Reviewed signing key transition. The provider must compare the live registry
/// digest and atomically publish the transition while preventing further old-key signing.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyTransition {
    pub tenant_id: TenantId,
    pub previous_key: Uuid,
    pub successor_key: Uuid,
    pub expected_registry_digest: [u8; 32],
    pub requested_at_unix_ms: u64,
    pub revocation: Option<SigningKeyRevocation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyRevocation {
    pub reason_code: u32,
    pub compromise_time_unix_ms: Option<u64>,
}
impl SigningKeyTransition {
    /// Validates identities and the action-specific compromise metadata.
    ///
    /// # Errors
    /// Returns an error for an invalid transition or inconsistent revocation metadata.
    pub fn verify(self, revoking: bool) -> Result<(), GovernanceError> {
        if self.tenant_id.as_uuid().is_nil()
            || self.previous_key.is_nil()
            || self.successor_key.is_nil()
            || self.previous_key == self.successor_key
            || self.expected_registry_digest == [0; 32]
            || self.requested_at_unix_ms == 0
            || self.revocation.is_some() != revoking
            || self.revocation.is_some_and(|metadata| {
                metadata.reason_code == 0
                    || metadata
                        .compromise_time_unix_ms
                        .is_some_and(|time| time == 0 || time > self.requested_at_unix_ms)
            })
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}

/// Exact provider evidence for rotation or compromise revocation. The predecessor's
/// published public metadata must be retained, and the successor must be active.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyTransitionReceipt {
    pub transition: SigningKeyTransition,
    pub published_registry_digest: [u8; 32],
    pub predecessor_metadata_digest: [u8; 32],
    pub successor_public_key_digest: [u8; 32],
    pub completed_at_unix_ms: u64,
}
impl SigningKeyTransitionReceipt {
    fn verify_against(self, request: SigningKeyTransition) -> Result<(), GovernanceError> {
        if self.transition != request
            || self.completed_at_unix_ms < request.requested_at_unix_ms
            || self.published_registry_digest == [0; 32]
            || self.published_registry_digest == request.expected_registry_digest
            || self.predecessor_metadata_digest == [0; 32]
            || self.successor_public_key_digest == [0; 32]
        {
            return Err(GovernanceError::DigestMismatch);
        }
        Ok(())
    }
}

/// Rotation of a data encryption key retains access to historical ciphertext.
/// Rewrapping changes only the wrapping key for an exact reviewed inventory.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum EncryptionKeyTransitionKind {
    RotateDataKey,
    Rewrap {
        inventory_digest: [u8; 32],
        wrap_count: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EncryptionKeyTransition {
    pub tenant_id: TenantId,
    pub previous_key: TenantKeyId,
    pub successor_key: TenantKeyId,
    pub expected_registry_digest: [u8; 32],
    pub requested_at_unix_ms: u64,
    pub kind: EncryptionKeyTransitionKind,
}
impl EncryptionKeyTransition {
    /// Validates key identities, registry precondition and the reviewed rewrap inventory.
    ///
    /// # Errors
    /// Rejects incomplete or contradictory transition inputs.
    pub fn verify(self) -> Result<(), GovernanceError> {
        if self.tenant_id.as_uuid().is_nil()
            || self.previous_key.as_uuid().is_nil()
            || self.successor_key.as_uuid().is_nil()
            || self.previous_key == self.successor_key
            || self.expected_registry_digest == [0; 32]
            || self.requested_at_unix_ms == 0
            || matches!(self.kind, EncryptionKeyTransitionKind::Rewrap{inventory_digest,wrap_count} if inventory_digest==[0;32] || wrap_count==0)
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}

/// Provider evidence of a completed transition. Predecessor custody is retained until a
/// separate destruction decision. Rewrap proves the exact input inventory and resulting wraps.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EncryptionKeyTransitionReceipt {
    pub transition: EncryptionKeyTransition,
    pub published_registry_digest: [u8; 32],
    pub predecessor_custody_digest: [u8; 32],
    pub successor_metadata_digest: [u8; 32],
    pub resulting_wrap_inventory_digest: Option<[u8; 32]>,
    pub verified_wrap_count: u64,
    pub completed_at_unix_ms: u64,
}
impl EncryptionKeyTransitionReceipt {
    fn verify_against(self, request: EncryptionKeyTransition) -> Result<(), GovernanceError> {
        request.verify()?;
        let complete = match request.kind {
            EncryptionKeyTransitionKind::RotateDataKey => {
                self.verified_wrap_count == 0 && self.resulting_wrap_inventory_digest.is_none()
            }
            EncryptionKeyTransitionKind::Rewrap {
                wrap_count,
                inventory_digest,
            } => {
                self.verified_wrap_count == wrap_count
                    && self
                        .resulting_wrap_inventory_digest
                        .is_some_and(|digest| digest != [0; 32] && digest != inventory_digest)
            }
        };
        if self.transition != request
            || !complete
            || self.published_registry_digest == [0; 32]
            || self.published_registry_digest == request.expected_registry_digest
            || self.predecessor_custody_digest == [0; 32]
            || self.successor_metadata_digest == [0; 32]
            || self.completed_at_unix_ms < request.requested_at_unix_ms
        {
            return Err(GovernanceError::DigestMismatch);
        }
        Ok(())
    }
}

/// Exact reviewed diagnostic plan and protected-object custody constraints.
/// The plan is encoded by the diagnostics owner and bound in full by its digest.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentBundleCustodyRequest {
    pub tenant_id: TenantId,
    pub incident_id: Uuid,
    pub bundle_id: Uuid,
    pub plan: Vec<u8>,
    pub plan_digest: [u8; 32],
    pub recipient_key_digest: [u8; 32],
    pub signature_required: bool,
    pub max_bytes: u64,
    pub requested_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
}
impl IncidentBundleCustodyRequest {
    /// Verifies the bounded exact plan and required protection metadata.
    ///
    /// # Errors
    /// Rejects incomplete or mismatched custody inputs.
    pub fn verify(&self) -> Result<(), GovernanceError> {
        if self.tenant_id.as_uuid().is_nil()
            || self.incident_id.is_nil()
            || self.bundle_id.is_nil()
            || self.plan.is_empty()
            || self.plan.len() > 65_536
            || *blake3::hash(&self.plan).as_bytes() != self.plan_digest
            || self.recipient_key_digest == [0; 32]
            || self.max_bytes == 0
            || self.requested_at_unix_ms == 0
            || self.expires_at_unix_ms <= self.requested_at_unix_ms
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}

/// Authenticated provider evidence of a complete, sanitized, encrypted immutable artifact.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentBundleCustodyReceipt {
    pub tenant_id: TenantId,
    pub incident_id: Uuid,
    pub bundle_id: Uuid,
    pub plan_digest: [u8; 32],
    pub object_digest: [u8; 32],
    pub ciphertext_digest: [u8; 32],
    pub manifest_digest: [u8; 32],
    pub recipient_key_digest: [u8; 32],
    pub sanitization_digest: [u8; 32],
    pub signature_digest: Option<[u8; 32]>,
    pub ciphertext_bytes: u64,
    pub completed_at_unix_ms: u64,
    pub expires_at_unix_ms: u64,
}
impl IncidentBundleCustodyReceipt {
    fn verify_against(
        &self,
        request: &IncidentBundleCustodyRequest,
    ) -> Result<(), GovernanceError> {
        request.verify()?;
        if self.tenant_id != request.tenant_id
            || self.incident_id != request.incident_id
            || self.bundle_id != request.bundle_id
            || self.plan_digest != request.plan_digest
            || self.object_digest == [0; 32]
            || self.ciphertext_digest == [0; 32]
            || self.manifest_digest == [0; 32]
            || self.recipient_key_digest != request.recipient_key_digest
            || self.sanitization_digest == [0; 32]
            || (request.signature_required && self.signature_digest.is_none())
            || self.signature_digest == Some([0; 32])
            || self.ciphertext_bytes == 0
            || self.ciphertext_bytes > request.max_bytes
            || self.completed_at_unix_ms < request.requested_at_unix_ms
            || self.completed_at_unix_ms >= request.expires_at_unix_ms
            || self.expires_at_unix_ms != request.expires_at_unix_ms
        {
            return Err(GovernanceError::DigestMismatch);
        }
        Ok(())
    }
}

/// Protected bytes and manifest evidence supplied by an authenticated incident assembler.
/// The physical provider independently validates the envelope and the live dispatch.
#[derive(Serialize, Deserialize)]
pub struct PreparedIncidentArtifact {
    pub request: IncidentBundleCustodyRequest,
    pub bytes: Vec<u8>,
    pub manifest_digest: [u8; 32],
    pub sanitization_digest: [u8; 32],
}

#[derive(Deserialize)]
struct ProtectedIncidentEnvelope {
    version: u16,
    ciphertext: Vec<u8>,
    plaintext_digest: [u8; 32],
    encryption_key_id: String,
    signature_key_id: Option<String>,
    signature: Option<Vec<u8>>,
}

impl PreparedIncidentArtifact {
    /// Derives custody metadata from the exact bounded protected envelope.
    ///
    /// # Errors
    /// Rejects a mismatched review, malformed envelope or incomplete protection evidence.
    pub fn custody_evidence(
        &self,
        request: &IncidentBundleCustodyRequest,
        completed_at_unix_ms: u64,
    ) -> Result<IncidentBundleCustodyReceipt, GovernanceError> {
        request.verify()?;
        if &self.request != request
            || self.bytes.is_empty()
            || self.bytes.len() as u64 > request.max_bytes
        {
            return Err(GovernanceError::DigestMismatch);
        }
        let (envelope, trailing): (ProtectedIncidentEnvelope, &[u8]) =
            postcard::take_from_bytes(&self.bytes)?;
        if envelope.version != 1
            || !trailing.is_empty()
            || envelope.ciphertext.is_empty()
            || envelope.plaintext_digest == [0; 32]
            || envelope.encryption_key_id.trim().is_empty()
        {
            return Err(GovernanceError::DigestMismatch);
        }
        let signature_digest = match (envelope.signature_key_id, envelope.signature) {
            (Some(key), Some(signature)) if !key.trim().is_empty() && !signature.is_empty() => {
                Some(*blake3::hash(&signature).as_bytes())
            }
            (None, None) if !request.signature_required => None,
            _ => return Err(GovernanceError::DigestMismatch),
        };
        let receipt = IncidentBundleCustodyReceipt {
            tenant_id: request.tenant_id,
            incident_id: request.incident_id,
            bundle_id: request.bundle_id,
            plan_digest: request.plan_digest,
            object_digest: *blake3::hash(&self.bytes).as_bytes(),
            ciphertext_digest: *blake3::hash(&envelope.ciphertext).as_bytes(),
            manifest_digest: self.manifest_digest,
            recipient_key_digest: request.recipient_key_digest,
            sanitization_digest: self.sanitization_digest,
            signature_digest,
            ciphertext_bytes: envelope.ciphertext.len() as u64,
            completed_at_unix_ms,
            expires_at_unix_ms: request.expires_at_unix_ms,
        };
        receipt.verify_against(request)?;
        Ok(receipt)
    }
}

/// Host-owned collection and cryptographic protection. Preparation must not publish
/// the artifact or perform irreversible effects.
#[async_trait]
pub trait IncidentArtifactPreparer: Send + Sync {
    async fn prepare(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<PreparedIncidentArtifact, GovernanceError>;
}

/// Independent cryptographic and content verification of prepared protected bytes.
/// Implementations must authenticate recipient custody and validate the exact reviewed artifact.
#[async_trait]
pub trait IncidentArtifactVerifier: Send + Sync {
    async fn verify(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        artifact: &PreparedIncidentArtifact,
    ) -> Result<(), GovernanceError>;
}

/// An incident assembler that checks the persisted live authority and worker
/// fence before and after preparation. No physical publication is authorized.
pub trait LiveIncidentArtifactPreparer: IncidentArtifactPreparer {}

/// Protected preparation response, bound to the exact persisted attempt.
#[derive(Serialize, Deserialize)]
pub struct RemoteIncidentPreparation {
    pub dispatch_digest: [u8; 32],
    pub artifact: PreparedIncidentArtifact,
}
impl RemoteIncidentPreparation {
    /// # Errors
    /// Rejects unrelated dispatches and malformed protected envelopes. This only
    /// validates preparation; the physical provider still owns effect fencing.
    pub fn verify_against(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(), GovernanceError> {
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        if self.dispatch_digest != dispatch.digest()? {
            return Err(GovernanceError::DigestMismatch);
        }
        self.artifact
            .custody_evidence(request, request.requested_at_unix_ms)?;
        Ok(())
    }
}

/// Reviewed expiry purge of the immutable object from one exact completed custody receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentBundlePurgeRequest {
    pub tenant_id: TenantId,
    pub custody_operation_id: AdminOperationId,
    pub bundle_id: Uuid,
    pub object_digest: [u8; 32],
    pub custody_receipt_digest: [u8; 32],
    pub expires_at_unix_ms: u64,
}
impl IncidentBundlePurgeRequest {
    /// Rejects missing or malformed custody identifiers and proof digests.
    ///
    /// # Errors
    /// Returns an error for incomplete expiry purge inputs.
    pub fn verify(self) -> Result<(), GovernanceError> {
        if self.tenant_id.as_uuid().is_nil()
            || self.custody_operation_id.as_uuid().is_nil()
            || self.bundle_id.is_nil()
            || self.object_digest == [0; 32]
            || self.custody_receipt_digest == [0; 32]
            || self.expires_at_unix_ms == 0
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentBundlePurgeReceipt {
    pub request: IncidentBundlePurgeRequest,
    pub removed_at_unix_ms: u64,
    pub remaining_registered_copies: u32,
    pub deletion_evidence_digest: [u8; 32],
}
impl IncidentBundlePurgeReceipt {
    fn verify_against(self, request: IncidentBundlePurgeRequest) -> Result<(), GovernanceError> {
        request.verify()?;
        if self.request != request
            || self.removed_at_unix_ms < request.expires_at_unix_ms
            || self.remaining_registered_copies != 0
            || self.deletion_evidence_digest == [0; 32]
        {
            return Err(GovernanceError::DigestMismatch);
        }
        Ok(())
    }
}

/// Positive provider evidence for registered copies outside the authority-local
/// incident artifact surface, including the applicable backup/key retention policy.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentOtherCopiesEvidence {
    pub request: IncidentBundlePurgeRequest,
    pub dispatch_digest: [u8; 32],
    pub remaining_other_registered_copies: u32,
    pub verification_digest: [u8; 32],
}

impl IncidentOtherCopiesEvidence {
    /// Checks exact dispatch binding and complete external-copy evidence.
    ///
    /// # Errors
    /// Rejects incomplete or unrelated evidence.
    pub fn verify_against(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(), GovernanceError> {
        if dispatch.work != ExternalGovernanceWork::PurgeIncidentBundle(self.request)
            || dispatch.digest()? != self.dispatch_digest
            || self.verification_digest == [0; 32]
            || self.remaining_other_registered_copies != 0
        {
            return Err(GovernanceError::ExternalEffectUnverified);
        }
        Ok(())
    }
}

/// Verifies independently durable, physically fenced external-copy retention
/// evidence. This lookup must not initiate destructive effects.
#[async_trait]
pub trait IncidentOtherCopiesVerifier: Send + Sync {
    async fn verify_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<IncidentOtherCopiesEvidence, GovernanceError>;
}

/// Positive independently verified retention evidence for one configured physical surface.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentSurfaceRemovalEvidence {
    pub surface: super::StorageSurfaceId,
    pub evidence: IncidentOtherCopiesEvidence,
}

impl IncidentSurfaceRemovalEvidence {
    /// # Errors
    /// Rejects evidence for another surface or dispatch.
    pub fn verify_against(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: super::StorageSurfaceId,
    ) -> Result<(), GovernanceError> {
        if surface.get() == 0 || self.surface != surface {
            return Err(GovernanceError::ExternalEffectUnverified);
        }
        self.evidence.verify_against(dispatch)
    }
}

/// Exact lookup binding transmitted to a private physical-surface provider.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IncidentSurfaceRemovalRequest {
    pub dispatch: ExternalGovernanceDispatch,
    pub surface: super::StorageSurfaceId,
}
impl IncidentSurfaceRemovalRequest {
    /// # Errors
    /// Rejects malformed or unrelated lookup requests before provider access.
    pub fn verify(&self) -> Result<(), GovernanceError> {
        self.dispatch.digest()?;
        if self.surface.get() == 0
            || !matches!(
                self.dispatch.work,
                ExternalGovernanceWork::PurgeIncidentBundle(_)
            )
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}

/// Lookup-only provider for a registered backup, replica, archive or key surface.
#[async_trait]
pub trait IncidentSurfaceRemovalVerifier: Send + Sync {
    async fn verify_surface_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: super::StorageSurfaceId,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError>;
}

/// An explicit, closed inventory of external surfaces. Construction requires
/// exactly one verifier for every declared surface; an empty inventory cannot
/// be used as positive evidence of removal.
pub struct IncidentRetentionInventory {
    verifiers: std::collections::BTreeMap<
        super::StorageSurfaceId,
        std::sync::Arc<dyn IncidentSurfaceRemovalVerifier>,
    >,
}

impl IncidentRetentionInventory {
    /// # Errors
    /// Rejects empty, duplicate or incomplete surface inventories.
    pub fn new(
        required: &std::collections::BTreeSet<super::StorageSurfaceId>,
        registrations: impl IntoIterator<
            Item = (
                super::StorageSurfaceId,
                std::sync::Arc<dyn IncidentSurfaceRemovalVerifier>,
            ),
        >,
    ) -> Result<Self, GovernanceError> {
        if required.is_empty()
            || required.len() > 256
            || required.iter().any(|surface| surface.get() == 0)
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        let mut verifiers = std::collections::BTreeMap::new();
        for (surface, verifier) in registrations {
            if !required.contains(&surface) || verifiers.insert(surface, verifier).is_some() {
                return Err(GovernanceError::InvalidPurgePlan);
            }
        }
        if verifiers.len() != required.len() {
            return Err(GovernanceError::ExternalEffectUnverified);
        }
        Ok(Self { verifiers })
    }

    /// Retrieves exact, canonical-order evidence for every registered surface.
    /// # Errors
    /// Rejects unrelated, duplicate, incomplete or unavailable evidence.
    pub async fn verify_coverage(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Vec<IncidentSurfaceRemovalEvidence>, GovernanceError> {
        dispatch.digest()?;
        if !matches!(
            dispatch.work,
            ExternalGovernanceWork::PurgeIncidentBundle(_)
        ) {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        let mut evidence = Vec::with_capacity(self.verifiers.len());
        for (surface, verifier) in &self.verifiers {
            let receipt = verifier.verify_surface_removed(dispatch, *surface).await?;
            receipt.verify_against(dispatch, *surface)?;
            evidence.push(receipt);
        }
        Ok(evidence)
    }
}

#[async_trait]
impl IncidentOtherCopiesVerifier for IncidentRetentionInventory {
    async fn verify_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<IncidentOtherCopiesEvidence, GovernanceError> {
        let ExternalGovernanceWork::PurgeIncidentBundle(request) = dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        let coverage = self.verify_coverage(dispatch).await?;
        let digest = blake3::hash(&postcard::to_stdvec(&(
            "aequora.incident.retention.inventory.v1",
            &coverage,
        ))?)
        .into();
        Ok(IncidentOtherCopiesEvidence {
            request,
            dispatch_digest: dispatch.digest()?,
            remaining_other_registered_copies: 0,
            verification_digest: digest,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceWork {
    DestroyKey(KeyDestructionRequest),
    Retention(PurgePlan),
    RotateSigningKey(SigningKeyTransition),
    RevokeSigningKey(SigningKeyTransition),
    RotateEncryptionKey(EncryptionKeyTransition),
    CreateIncidentBundle(Box<IncidentBundleCustodyRequest>),
    PurgeIncidentBundle(IncidentBundlePurgeRequest),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExternalGovernanceDispatch {
    pub operation_id: AdminOperationId,
    pub tenant: TenantId,
    pub stage_digest: [u8; 32],
    pub action_digest: [u8; 32],
    pub governance_revision: u64,
    pub lease: JobLease,
    pub work: ExternalGovernanceWork,
}
impl ExternalGovernanceDispatch {
    /// Verifies the exact secret-free reviewed dispatch and computes its canonical digest.
    pub fn digest(&self) -> Result<[u8; 32], GovernanceError> {
        if self.operation_id.as_uuid().is_nil()
            || self.tenant.as_uuid().is_nil()
            || self.stage_digest == [0; 32]
            || self.action_digest == [0; 32]
            || self.governance_revision == 0
            || self.lease.job_id.as_uuid() != self.operation_id.as_uuid()
            || self.lease.worker_id.as_uuid().is_nil()
            || self.lease.expires_at_unix_ms == 0
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        match &self.work {
            ExternalGovernanceWork::DestroyKey(request) if request.tenant_id == self.tenant => {
                request
                    .verify()
                    .map_err(|_| GovernanceError::InvalidPurgePlan)?;
            }
            ExternalGovernanceWork::Retention(plan)
                if plan.tenant_id == self.tenant && plan.may_execute() => {}
            ExternalGovernanceWork::RotateSigningKey(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify(false)?;
            }
            ExternalGovernanceWork::RevokeSigningKey(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify(true)?;
            }
            ExternalGovernanceWork::RotateEncryptionKey(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify()?;
            }
            ExternalGovernanceWork::CreateIncidentBundle(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify()?;
            }
            ExternalGovernanceWork::PurgeIncidentBundle(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify()?;
            }
            _ => return Err(GovernanceError::InvalidPurgePlan),
        }
        Ok(*blake3::hash(&postcard::to_stdvec(self)?).as_bytes())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceResult {
    DestroyKey(KeyDestructionReceipt),
    Retention(PurgeVerificationReport),
    RotateSigningKey(Box<SigningKeyTransitionReceipt>),
    RevokeSigningKey(Box<SigningKeyTransitionReceipt>),
    RotateEncryptionKey(Box<EncryptionKeyTransitionReceipt>),
    CreateIncidentBundle(Box<IncidentBundleCustodyReceipt>),
    PurgeIncidentBundle(Box<IncidentBundlePurgeReceipt>),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExternalGovernanceReceipt {
    pub dispatch_digest: [u8; 32],
    pub evidence_digest: [u8; 32],
    pub result: ExternalGovernanceResult,
}
impl ExternalGovernanceReceipt {
    /// Rejects unrelated, partial or unproven provider evidence.
    pub fn verify_against(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(), GovernanceError> {
        if self.dispatch_digest != dispatch.digest()? || self.evidence_digest == [0; 32] {
            return Err(GovernanceError::DigestMismatch);
        }
        match (&dispatch.work, &self.result) {
            (
                ExternalGovernanceWork::DestroyKey(request),
                ExternalGovernanceResult::DestroyKey(receipt),
            ) => receipt
                .verify_against(*request)
                .map_err(|_| GovernanceError::DigestMismatch),
            (
                ExternalGovernanceWork::Retention(plan),
                ExternalGovernanceResult::Retention(report),
            ) if report.purge_id == plan.purge_id
                && report
                    .stores
                    .iter()
                    .all(|store| plan.required_surfaces.contains(&store.surface))
                && report.state(&plan.required_surfaces)? == GovernanceJobState::Completed =>
            {
                Ok(())
            }
            (
                ExternalGovernanceWork::RotateSigningKey(request),
                ExternalGovernanceResult::RotateSigningKey(receipt),
            )
            | (
                ExternalGovernanceWork::RevokeSigningKey(request),
                ExternalGovernanceResult::RevokeSigningKey(receipt),
            ) => receipt.verify_against(*request),
            (
                ExternalGovernanceWork::RotateEncryptionKey(request),
                ExternalGovernanceResult::RotateEncryptionKey(receipt),
            ) => receipt.verify_against(*request),
            (
                ExternalGovernanceWork::CreateIncidentBundle(request),
                ExternalGovernanceResult::CreateIncidentBundle(receipt),
            ) => receipt.verify_against(request),
            (
                ExternalGovernanceWork::PurgeIncidentBundle(request),
                ExternalGovernanceResult::PurgeIncidentBundle(receipt),
            ) => receipt.verify_against(*request),
            _ => Err(GovernanceError::InvalidPurgePlan),
        }
    }
}

/// Provider owns physical fencing of irreversible effects, including stale/delayed requests.
/// Exact administrative work replay returns durable evidence. A mere dispatch is not sufficient
/// authorization: the provider must atomically check the live governance and worker fence.
#[async_trait]
pub trait ExternalGovernanceProvider: Send + Sync {
    /// Reads receipt evidence for an already committed provider attempt. It must
    /// have no irreversible effect, even if the original attempt never executed.
    async fn lookup_fenced(
        &self,
        _dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
        Err(GovernanceError::ExternalEffectUnverified)
    }
    async fn execute_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, GovernanceError>;
}

/// Deployment routing key for the existing external governance work variants.
/// It does not change any serialized work or registry identifier.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ExternalGovernanceKind {
    DestroyKey,
    Retention,
    RotateSigningKey,
    RevokeSigningKey,
    RotateEncryptionKey,
    CreateIncidentBundle,
    PurgeIncidentBundle,
}

impl ExternalGovernanceWork {
    #[must_use]
    pub const fn kind(&self) -> ExternalGovernanceKind {
        match self {
            Self::DestroyKey(_) => ExternalGovernanceKind::DestroyKey,
            Self::Retention(_) => ExternalGovernanceKind::Retention,
            Self::RotateSigningKey(_) => ExternalGovernanceKind::RotateSigningKey,
            Self::RevokeSigningKey(_) => ExternalGovernanceKind::RevokeSigningKey,
            Self::RotateEncryptionKey(_) => ExternalGovernanceKind::RotateEncryptionKey,
            Self::CreateIncidentBundle(_) => ExternalGovernanceKind::CreateIncidentBundle,
            Self::PurgeIncidentBundle(_) => ExternalGovernanceKind::PurgeIncidentBundle,
        }
    }
}

/// Immutable-at-runtime registration of concrete external governance providers.
#[derive(Default)]
pub struct ExternalGovernanceRouter {
    routes: std::collections::BTreeMap<
        ExternalGovernanceKind,
        std::sync::Arc<dyn ExternalGovernanceProvider>,
    >,
}

impl ExternalGovernanceRouter {
    /// # Errors
    /// Rejects duplicate registration rather than replacing an existing provider.
    pub fn register(
        &mut self,
        kind: ExternalGovernanceKind,
        provider: std::sync::Arc<dyn ExternalGovernanceProvider>,
    ) -> Result<(), GovernanceError> {
        if self.routes.contains_key(&kind) {
            return Err(GovernanceError::DuplicateAction);
        }
        self.routes.insert(kind, provider);
        Ok(())
    }
}

#[async_trait]
impl ExternalGovernanceProvider for ExternalGovernanceRouter {
    async fn execute_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, GovernanceError> {
        dispatch.digest()?;
        let provider = self
            .routes
            .get(&dispatch.work.kind())
            .ok_or(GovernanceError::ExternalEffectUnverified)?;
        let receipt = provider.execute_fenced(dispatch).await?;
        receipt.verify_against(dispatch)?;
        Ok(receipt)
    }
    async fn lookup_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
        dispatch.digest()?;
        let provider = self
            .routes
            .get(&dispatch.work.kind())
            .ok_or(GovernanceError::ExternalEffectUnverified)?;
        let receipt = provider.lookup_fenced(dispatch).await?;
        if let Some(receipt) = &receipt {
            receipt.verify_against(dispatch)?;
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signing_transition_rejects_missing_compromise_metadata_and_unrelated_receipts()
    -> Result<(), GovernanceError> {
        let rotation = SigningKeyTransition {
            tenant_id: TenantId::new(),
            previous_key: Uuid::now_v7(),
            successor_key: Uuid::now_v7(),
            expected_registry_digest: [1; 32],
            requested_at_unix_ms: 10,
            revocation: None,
        };
        rotation.verify(false)?;
        assert!(rotation.verify(true).is_err());
        assert!(
            SigningKeyTransition {
                successor_key: rotation.previous_key,
                ..rotation
            }
            .verify(false)
            .is_err()
        );
        let revocation = SigningKeyTransition {
            revocation: Some(SigningKeyRevocation {
                reason_code: 1,
                compromise_time_unix_ms: Some(9),
            }),
            ..rotation
        };
        revocation.verify(true)?;
        assert!(revocation.verify(false).is_err());
        assert!(
            SigningKeyTransition {
                revocation: Some(SigningKeyRevocation {
                    reason_code: 1,
                    compromise_time_unix_ms: Some(11)
                }),
                ..revocation
            }
            .verify(true)
            .is_err()
        );
        let receipt = SigningKeyTransitionReceipt {
            transition: revocation,
            published_registry_digest: [2; 32],
            predecessor_metadata_digest: [3; 32],
            successor_public_key_digest: [4; 32],
            completed_at_unix_ms: 10,
        };
        receipt.verify_against(revocation)?;
        assert!(receipt.verify_against(rotation).is_err());
        assert!(
            SigningKeyTransitionReceipt {
                published_registry_digest: revocation.expected_registry_digest,
                ..receipt
            }
            .verify_against(revocation)
            .is_err()
        );
        assert!(
            SigningKeyTransitionReceipt {
                completed_at_unix_ms: 9,
                ..receipt
            }
            .verify_against(revocation)
            .is_err()
        );
        Ok(())
    }
    #[test]
    fn encryption_rewrap_requires_complete_inventory_and_retained_key()
    -> Result<(), GovernanceError> {
        let request = EncryptionKeyTransition {
            tenant_id: TenantId::new(),
            previous_key: TenantKeyId::new(),
            successor_key: TenantKeyId::new(),
            expected_registry_digest: [1; 32],
            requested_at_unix_ms: 5,
            kind: EncryptionKeyTransitionKind::Rewrap {
                inventory_digest: [2; 32],
                wrap_count: 3,
            },
        };
        request.verify()?;
        let receipt = EncryptionKeyTransitionReceipt {
            transition: request,
            published_registry_digest: [3; 32],
            predecessor_custody_digest: [4; 32],
            successor_metadata_digest: [5; 32],
            resulting_wrap_inventory_digest: Some([6; 32]),
            verified_wrap_count: 3,
            completed_at_unix_ms: 6,
        };
        receipt.verify_against(request)?;
        assert!(
            EncryptionKeyTransitionReceipt {
                verified_wrap_count: 2,
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        assert!(
            EncryptionKeyTransitionReceipt {
                predecessor_custody_digest: [0; 32],
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        assert!(
            EncryptionKeyTransitionReceipt {
                resulting_wrap_inventory_digest: None,
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn protected_incident_receipt_requires_exact_plan_recipient_and_chronology()
    -> Result<(), GovernanceError> {
        let plan = vec![1, 2];
        let request = IncidentBundleCustodyRequest {
            tenant_id: TenantId::new(),
            incident_id: Uuid::now_v7(),
            bundle_id: Uuid::now_v7(),
            plan_digest: *blake3::hash(&plan).as_bytes(),
            plan,
            recipient_key_digest: [1; 32],
            signature_required: true,
            max_bytes: 128,
            requested_at_unix_ms: 5,
            expires_at_unix_ms: 10,
        };
        let receipt = IncidentBundleCustodyReceipt {
            tenant_id: request.tenant_id,
            incident_id: request.incident_id,
            bundle_id: request.bundle_id,
            plan_digest: request.plan_digest,
            object_digest: [2; 32],
            ciphertext_digest: [3; 32],
            manifest_digest: [4; 32],
            recipient_key_digest: request.recipient_key_digest,
            sanitization_digest: [5; 32],
            signature_digest: Some([6; 32]),
            ciphertext_bytes: 128,
            completed_at_unix_ms: 6,
            expires_at_unix_ms: 10,
        };
        receipt.verify_against(&request)?;
        assert!(
            IncidentBundleCustodyReceipt {
                signature_digest: None,
                ..receipt.clone()
            }
            .verify_against(&request)
            .is_err()
        );
        assert!(
            IncidentBundleCustodyReceipt {
                recipient_key_digest: [9; 32],
                ..receipt.clone()
            }
            .verify_against(&request)
            .is_err()
        );
        assert!(
            IncidentBundleCustodyReceipt {
                completed_at_unix_ms: 4,
                ..receipt
            }
            .verify_against(&request)
            .is_err()
        );
        Ok(())
    }
    #[test]
    fn incident_expiry_purge_requires_complete_removal_after_expiry() -> Result<(), GovernanceError>
    {
        let request = IncidentBundlePurgeRequest {
            tenant_id: TenantId::new(),
            custody_operation_id: AdminOperationId::new(),
            bundle_id: Uuid::now_v7(),
            object_digest: [1; 32],
            custody_receipt_digest: [2; 32],
            expires_at_unix_ms: 10,
        };
        let receipt = IncidentBundlePurgeReceipt {
            request,
            removed_at_unix_ms: 10,
            remaining_registered_copies: 0,
            deletion_evidence_digest: [3; 32],
        };
        receipt.verify_against(request)?;
        assert!(
            IncidentBundlePurgeReceipt {
                removed_at_unix_ms: 9,
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        assert!(
            IncidentBundlePurgeReceipt {
                remaining_registered_copies: 1,
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        assert!(
            IncidentBundlePurgeReceipt {
                deletion_evidence_digest: [0; 32],
                ..receipt
            }
            .verify_against(request)
            .is_err()
        );
        Ok(())
    }
}
