//! Read-only server boundary for bounded incident evidence collection.

use aequora_authority::governance::IncidentBundleCustodyRequest;
use aequora_diagnostics::{
    BundleEncryptor, BundlePlan, BundleSigner, DefaultDiagnosticSanitizer, DiagnosticError,
    DiagnosticProvider, DiagnosticRequest, DiagnosticSanitizer, DiagnosticSection,
    DiagnosticSectionId, IncidentBundleId,
};
use aequora_diagnostics::{
    BundleProducer, BundleSignatureVerifier, BundleState, BundleVerification, HashEntry,
    HashInventory, IncidentBundleManifest, IncidentBundleSchemaVersion, IncidentClass,
    SectionCompleteness,
};
use aequora_types::TenantId;

pub trait DiagnosticAccessPolicy: Send + Sync {
    /// Authorizes a forensic read for exactly one tenant.
    ///
    /// # Errors
    ///
    /// Returns a policy error when the principal cannot read the requested tenant evidence.
    fn authorize_tenant(
        &self,
        principal_id: &str,
        tenant_id: TenantId,
    ) -> Result<(), DiagnosticError>;

    /// Authorizes the exact artifact plan and protection recipients. Hosts implementing
    /// reviewed exports must check the durable approval and current access policy here.
    ///
    /// # Errors
    /// Refuses export unless the application explicitly authorizes it.
    fn authorize_artifact(
        &self,
        _principal_id: &str,
        _review: ReviewedArtifact<'_>,
        _recipient_key: &str,
        _signature_key: Option<&str>,
    ) -> Result<(), DiagnosticError> {
        Err(DiagnosticError::Provider(
            "artifact export authorization unavailable".into(),
        ))
    }
}

pub struct ServerDiagnosticCollector<P, A> {
    provider: P,
    access: A,
    production: bool,
}

impl<P, A> ServerDiagnosticCollector<P, A>
where
    P: DiagnosticProvider,
    A: DiagnosticAccessPolicy,
{
    #[must_use]
    pub const fn new(provider: P, access: A, production: bool) -> Self {
        Self {
            provider,
            access,
            production,
        }
    }

    /// Collects and sanitizes one section from an already bounded request.
    ///
    /// # Errors
    ///
    /// Returns an authorization, policy, provider, limit, or sanitization error.
    pub async fn collect_section(
        &self,
        principal_id: &str,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(self.production)?;
        self.access
            .authorize_tenant(principal_id, request.tenant_id)?;
        if !request.requested_sections.contains(&section) {
            return Err(DiagnosticError::Provider(
                "section was not included in the approved plan".to_owned(),
            ));
        }
        let collected = self.provider.diagnostics(request, section).await?;
        if collected.id != section {
            return Err(DiagnosticError::Provider(
                "provider returned unrelated section".into(),
            ));
        }
        DefaultDiagnosticSanitizer.sanitize(collected, &request.policy)
    }
}

/// Exact encrypted artifact bytes prepared by the authorized collector. Retain this
/// value across publication retries; a different artifact cannot overwrite its key.
pub struct PreparedDiagnosticArtifact {
    key: String,
    plan: BundlePlan,
    review: IncidentBundleCustodyRequest,
    incident_class: IncidentClass,
    created_at_unix_ms: u64,
    recipient_key: String,
    signature_key: Option<String>,
    bytes: Vec<u8>,
    digest: [u8; 32],
    evidence: ArtifactStorageEvidence,
}

impl PreparedDiagnosticArtifact {
    /// Storage key scoped by tenant and bundle identity.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Digest of the complete stored protected envelope.
    #[must_use]
    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Transfers the already authorized and protected bytes to a custody provider.
    /// The provider must establish its live effect fence before publication.
    #[must_use]
    pub fn into_incident_artifact(self) -> aequora_authority::governance::PreparedIncidentArtifact {
        aequora_authority::governance::PreparedIncidentArtifact {
            request: self.review,
            bytes: self.bytes,
            manifest_digest: self.evidence.manifest_digest,
            sanitization_digest: self.evidence.sanitization_digest,
        }
    }

    /// Publishes exact immutable bytes and verifies the returned metadata and content.
    /// This storage proof must still be bound to the reviewed governance execution.
    ///
    /// # Errors
    /// Rejects storage conflicts, missing metadata or corrupt read-back.
    pub async fn publish(
        &self,
        objects: &dyn aequora_adapter_sdk::object::ObjectStore,
        access: &dyn DiagnosticAccessPolicy,
        principal_id: &str,
    ) -> Result<ArtifactStorageEvidence, DiagnosticError> {
        access.authorize_tenant(principal_id, self.plan.request.tenant_id)?;
        access.authorize_artifact(
            principal_id,
            ReviewedArtifact {
                plan: &self.plan,
                request: &self.review,
                incident_class: self.incident_class,
                created_at_unix_ms: self.created_at_unix_ms,
            },
            &self.recipient_key,
            self.signature_key.as_deref(),
        )?;
        let failure = |_| DiagnosticError::Provider("artifact storage unavailable".into());
        objects
            .put_immutable(&self.key, &self.bytes, self.digest)
            .await
            .map_err(failure)?;
        let head = objects
            .head(&self.key)
            .await
            .map_err(failure)?
            .ok_or(DiagnosticError::ContentDigestMismatch)?;
        if head.bytes != self.bytes.len() as u64 || head.digest != self.digest {
            return Err(DiagnosticError::ContentDigestMismatch);
        }
        let mut offset = 0_u64;
        for expected in self.bytes.chunks(64 * 1024) {
            let actual = objects
                .get_range(&self.key, offset, expected.len())
                .await
                .map_err(failure)?;
            if actual != expected {
                return Err(DiagnosticError::ContentDigestMismatch);
            }
            offset += expected.len() as u64;
        }
        Ok(self.evidence)
    }
}

/// Exact reviewed custody inputs and authenticated incident metadata.
#[derive(Clone, Copy)]
pub struct ReviewedArtifact<'a> {
    pub plan: &'a BundlePlan,
    pub request: &'a IncidentBundleCustodyRequest,
    pub incident_class: IncidentClass,
    pub created_at_unix_ms: u64,
}

impl ReviewedArtifact<'_> {
    fn validate(
        &self,
        production: bool,
        recipient_key_digest: [u8; 32],
    ) -> Result<(), DiagnosticError> {
        let plan = self.plan;
        let request = self.request;
        plan.verify_binding()?;
        let rebuilt = BundlePlan::new(
            plan.request.clone(),
            plan.estimated_bytes,
            plan.sensitivity.clone(),
            production,
        )?;
        request
            .verify()
            .map_err(|_| DiagnosticError::PlanDigestMismatch)?;
        let encoded_plan = aequora_codec::encode_artifact_payload(plan, 65_536)
            .map_err(|_| DiagnosticError::PlanDigestMismatch)?;
        if &rebuilt != plan
            || encoded_plan != request.plan
            || request.tenant_id != plan.request.tenant_id
            || request.incident_id != plan.request.incident_id.as_uuid()
            || request.recipient_key_digest != recipient_key_digest
            || request.max_bytes != plan.request.policy.max_bytes
            || request.signature_required != plan.request.policy.require_signature.is_required()
            || self.created_at_unix_ms < request.requested_at_unix_ms
            || self.created_at_unix_ms >= request.expires_at_unix_ms
        {
            return Err(DiagnosticError::PlanDigestMismatch);
        }
        Ok(())
    }
}

/// Verified physical storage evidence, to be bound by the authorized provider to
/// the live governance dispatch and its durable custody receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArtifactStorageEvidence {
    pub object_digest: [u8; 32],
    pub ciphertext_digest: [u8; 32],
    pub ciphertext_bytes: u64,
    pub manifest_digest: [u8; 32],
    pub sanitization_digest: [u8; 32],
    pub signature_digest: Option<[u8; 32]>,
}

/// Protection configuration for an explicitly authorized artifact.
pub struct ArtifactProtection<'a> {
    pub recipient_key: &'a str,
    /// Fingerprint resolved by the host's authenticated key provider.
    pub recipient_key_digest: [u8; 32],
    pub encryptor: &'a dyn BundleEncryptor,
    pub signature_key: Option<&'a str>,
    pub signer: Option<&'a dyn BundleSigner>,
    pub verifier: Option<&'a dyn BundleSignatureVerifier>,
}

impl<P: DiagnosticProvider, A: DiagnosticAccessPolicy> ServerDiagnosticCollector<P, A> {
    /// Collects every requested section, sanitizes it, and protects the complete
    /// versioned evidence envelope before any object storage call.
    ///
    /// # Errors
    /// Rejects unapproved exports, plan changes, incomplete evidence, mismatched
    /// provider responses, size limits and failed cryptographic protection.
    pub async fn prepare_artifact(
        &self,
        principal_id: &str,
        review: ReviewedArtifact<'_>,
        protection: ArtifactProtection<'_>,
    ) -> Result<PreparedDiagnosticArtifact, DiagnosticError> {
        let plan = review.plan;
        let request = review.request;
        let bundle = IncidentBundleId::from_uuid(request.bundle_id);
        review.validate(self.production, protection.recipient_key_digest)?;
        self.access
            .authorize_tenant(principal_id, plan.request.tenant_id)?;
        self.access.authorize_artifact(
            principal_id,
            review,
            protection.recipient_key,
            protection.signature_key,
        )?;
        let sections = self.collect_artifact_sections(principal_id, plan).await?;
        let evidence = aequora_codec::encode_artifact_payload(
            &(1_u16, bundle, plan, sections),
            plan.request.policy.max_bytes,
        )
        .map_err(|_| DiagnosticError::InvalidManifest)?;
        let assembled = assemble_reviewed_files(review, &protection, evidence)?;
        let protected = aequora_diagnostics::protect_bundle(
            &assembled.bytes,
            &plan.request.policy,
            protection.recipient_key,
            protection.encryptor,
            protection.signature_key,
            protection.signer,
        )?;
        if let (Some(key), Some(signature)) = (&protected.signature_key_id, &protected.signature) {
            protection
                .verifier
                .ok_or(DiagnosticError::SignatureVerifierUnavailable)?
                .verify_signature(key, &protected.plaintext_digest, signature)?;
        }
        let ciphertext_digest = *blake3::hash(&protected.ciphertext).as_bytes();
        let ciphertext_bytes = protected.ciphertext.len() as u64;
        let signature_digest = protected
            .signature
            .as_ref()
            .map(|signature| *blake3::hash(signature).as_bytes());
        let bytes = aequora_codec::encode_artifact_payload(
            &(
                1_u16,
                protected.ciphertext,
                protected.plaintext_digest,
                protected.encryption_key_id,
                protected.signature_key_id,
                protected.signature,
            ),
            plan.request.policy.max_bytes,
        )
        .map_err(|_| DiagnosticError::InvalidManifest)?;
        if bytes.len() as u64 > plan.request.policy.max_bytes {
            return Err(DiagnosticError::LimitExceeded(
                "protected artifact envelope",
            ));
        }
        let key = format!(
            "diagnostics/{}/{}",
            plan.request.tenant_id,
            bundle.as_uuid()
        );
        let digest = *blake3::hash(&bytes).as_bytes();
        Ok(PreparedDiagnosticArtifact {
            key,
            plan: plan.clone(),
            review: request.clone(),
            incident_class: review.incident_class,
            created_at_unix_ms: review.created_at_unix_ms,
            recipient_key: protection.recipient_key.to_owned(),
            signature_key: protection.signature_key.map(str::to_owned),
            bytes,
            digest,
            evidence: ArtifactStorageEvidence {
                object_digest: digest,
                ciphertext_digest,
                ciphertext_bytes,
                manifest_digest: assembled.manifest_digest,
                sanitization_digest: assembled.sanitization_digest,
                signature_digest,
            },
        })
    }
    async fn collect_artifact_sections(
        &self,
        principal_id: &str,
        plan: &BundlePlan,
    ) -> Result<Vec<DiagnosticSection>, DiagnosticError> {
        let mut sections = Vec::new();
        let mut section_bytes = 0_u64;
        for section in &plan.request.requested_sections {
            let evidence = self
                .collect_section(principal_id, &plan.request, *section)
                .await?;
            if evidence.truncated_records != 0 {
                return Err(DiagnosticError::InvalidCompleteness);
            }
            if evidence
                .records
                .iter()
                .flat_map(|record| record.fields.values())
                .any(|field| !plan.sensitivity.contains(&field.classification))
            {
                return Err(DiagnosticError::PlanDigestMismatch);
            }
            let encoded =
                aequora_codec::encode_artifact_payload(&evidence, plan.request.policy.max_bytes)
                    .map_err(|_| DiagnosticError::InvalidManifest)?;
            section_bytes = section_bytes
                .checked_add(encoded.len() as u64)
                .ok_or(DiagnosticError::LimitExceeded("artifact sections"))?;
            if section_bytes > plan.request.policy.max_bytes {
                return Err(DiagnosticError::LimitExceeded("artifact sections"));
            }
            sections.push(evidence);
        }
        Ok(sections)
    }
}

/// Authenticated decryption result from the qualified recipient-key provider.
/// The provider must resolve the fingerprint of the actual key used for decryption.
pub struct DecryptedIncidentBundle {
    pub recipient_key_digest: [u8; 32],
    pub plaintext: Vec<u8>,
}

pub trait IncidentBundleDecryptor: Send + Sync {
    /// # Errors
    /// Rejects ciphertext authentication failures, unknown keys and oversized plaintext.
    fn decrypt(
        &self,
        key_id: &str,
        ciphertext: &[u8],
        max_bytes: u64,
    ) -> Result<DecryptedIncidentBundle, DiagnosticError>;
}

/// Verifies separately prepared bytes before allowing the custody provider to publish them.
pub struct IncidentProtectionVerifier {
    pub decryptor: std::sync::Arc<dyn IncidentBundleDecryptor>,
    pub signatures: Option<std::sync::Arc<dyn BundleSignatureVerifier>>,
}

type ProtectedEnvelope = (
    u16,
    Vec<u8>,
    [u8; 32],
    String,
    Option<String>,
    Option<Vec<u8>>,
);
type ArtifactFiles = (u16, Vec<(String, Vec<u8>)>);

impl IncidentProtectionVerifier {
    /// # Errors
    /// Rejects mismatched custody, key, signatures, archive, manifest, inventory or evidence.
    pub fn verify_artifact(
        &self,
        artifact: &aequora_authority::governance::PreparedIncidentArtifact,
        request: &IncidentBundleCustodyRequest,
    ) -> Result<(), DiagnosticError> {
        artifact
            .custody_evidence(request, request.requested_at_unix_ms)
            .map_err(|_| DiagnosticError::InvalidManifest)?;
        let invalid = |_| DiagnosticError::InvalidManifest;
        let (version, ciphertext, plaintext_digest, key, signature_key, signature): ProtectedEnvelope = aequora_codec::decode_artifact_payload(&artifact.bytes, request.max_bytes).map_err(invalid)?;
        let decrypted = self
            .decryptor
            .decrypt(&key, &ciphertext, request.max_bytes)?;
        if version != 1
            || decrypted.recipient_key_digest != request.recipient_key_digest
            || decrypted.plaintext.len() as u64 > request.max_bytes
            || *blake3::hash(&decrypted.plaintext).as_bytes() != plaintext_digest
        {
            return Err(DiagnosticError::ContentDigestMismatch);
        }
        if let (Some(key), Some(signature)) = (signature_key.as_deref(), signature.as_deref()) {
            self.signatures
                .as_deref()
                .ok_or(DiagnosticError::SignatureVerifierUnavailable)?
                .verify_signature(key, &plaintext_digest, signature)?;
        }
        self.verify_archive(
            artifact,
            request,
            &decrypted.plaintext,
            &key,
            signature_key.as_deref(),
        )
    }

    fn verify_archive(
        &self,
        artifact: &aequora_authority::governance::PreparedIncidentArtifact,
        request: &IncidentBundleCustodyRequest,
        plaintext: &[u8],
        key: &str,
        signature_key: Option<&str>,
    ) -> Result<(), DiagnosticError> {
        let (version, files): ArtifactFiles =
            aequora_codec::decode_artifact_payload(plaintext, request.max_bytes)
                .map_err(|_| DiagnosticError::InvalidManifest)?;
        let count = files.len();
        let files: std::collections::BTreeMap<_, _> = files.into_iter().collect();
        if version != 1
            || count != files.len()
            || count != if signature_key.is_some() { 4 } else { 3 }
        {
            return Err(DiagnosticError::UnsafeArchive);
        }
        let manifest_bytes = files
            .get("manifest.ron")
            .ok_or(DiagnosticError::InvalidManifest)?;
        let hashes = files
            .get("hashes.ron")
            .ok_or(DiagnosticError::InvalidManifest)?;
        let evidence = files
            .get("metadata/evidence.postcard")
            .ok_or(DiagnosticError::InvalidManifest)?;
        if *blake3::hash(manifest_bytes).as_bytes() != artifact.manifest_digest
            || *blake3::hash(evidence).as_bytes() != artifact.sanitization_digest
        {
            return Err(DiagnosticError::ContentDigestMismatch);
        }
        let manifest: IncidentBundleManifest = aequora_codec::from_ron(
            std::str::from_utf8(manifest_bytes).map_err(|_| DiagnosticError::InvalidManifest)?,
        )
        .map_err(|_| DiagnosticError::InvalidManifest)?;
        let inventory: HashInventory = aequora_codec::from_ron(
            std::str::from_utf8(hashes).map_err(|_| DiagnosticError::InvalidManifest)?,
        )
        .map_err(|_| DiagnosticError::InvalidManifest)?;
        let (version, bundle, plan, sections): (
            u16,
            IncidentBundleId,
            BundlePlan,
            Vec<DiagnosticSection>,
        ) = aequora_codec::decode_artifact_payload(evidence, request.max_bytes)
            .map_err(|_| DiagnosticError::InvalidManifest)?;
        ReviewedArtifact {
            plan: &plan,
            request,
            incident_class: manifest.incident_class,
            created_at_unix_ms: manifest.created_at_unix_ms,
        }
        .validate(true, request.recipient_key_digest)?;
        if version != 1
            || bundle.as_uuid() != request.bundle_id
            || manifest.bundle_id != bundle
            || manifest.tenant_id != request.tenant_id
            || manifest.incident_id != plan.request.incident_id
            || manifest.expires_at_unix_ms != request.expires_at_unix_ms
            || manifest.producer != BundleProducer::Server
            || manifest.state != BundleState::Ready
            || manifest.schema_version.get() != 1
            || manifest.mode != plan.request.policy.mode
            || manifest.selectors != plan.request.selectors
            || manifest.boundary != plan.request.boundary
            || manifest.completeness.requested != plan.request.requested_sections
            || manifest.encryption_key_id.as_deref() != Some(key)
            || manifest.signature_key_id.as_deref() != signature_key
            || count > plan.request.policy.max_files as usize
            || plan.request.policy.max_archive_depth < 2
        {
            return Err(DiagnosticError::PlanDigestMismatch);
        }
        if inventory.entries.len() != 1
            || inventory.entries[0].relative_path != "metadata/evidence.postcard"
        {
            return Err(DiagnosticError::InvalidManifest);
        }
        inventory.entries[0].verify(evidence)?;
        aequora_diagnostics::verify_bundle(
            &BundleVerification {
                manifest: &manifest,
                inventory: &inventory,
                signature: files.get("signature.bin").map(Vec::as_slice),
            },
            &plan.request.policy,
            self.signatures.as_deref(),
        )?;
        verify_artifact_sections(&plan, sections)
    }
}
fn verify_artifact_sections(
    plan: &BundlePlan,
    sections: Vec<DiagnosticSection>,
) -> Result<(), DiagnosticError> {
    let mut seen = std::collections::BTreeSet::new();
    for section in sections {
        if !seen.insert(section.id)
            || section.truncated_records != 0
            || section
                .records
                .iter()
                .flat_map(|record| record.fields.values())
                .any(|field| !plan.sensitivity.contains(&field.classification))
            || DefaultDiagnosticSanitizer.sanitize(section.clone(), &plan.request.policy)?
                != section
        {
            return Err(DiagnosticError::InvalidCompleteness);
        }
    }
    if seen != plan.request.requested_sections {
        return Err(DiagnosticError::InvalidCompleteness);
    }
    Ok(())
}

#[async_trait::async_trait]
impl aequora_authority::governance::IncidentArtifactVerifier for IncidentProtectionVerifier {
    async fn verify(
        &self,
        dispatch: &aequora_authority::governance::ExternalGovernanceDispatch,
        artifact: &aequora_authority::governance::PreparedIncidentArtifact,
    ) -> Result<(), aequora_authority::governance::GovernanceError> {
        use aequora_authority::governance::{ExternalGovernanceWork, GovernanceError};
        dispatch.digest()?;
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        self.verify_artifact(artifact, request)
            .map_err(|_| GovernanceError::ExternalEffectUnverified)
    }
}

struct AssembledArtifactFiles {
    bytes: Vec<u8>,
    manifest_digest: [u8; 32],
    sanitization_digest: [u8; 32],
}

fn assemble_reviewed_files(
    review: ReviewedArtifact<'_>,
    protection: &ArtifactProtection<'_>,
    evidence: Vec<u8>,
) -> Result<AssembledArtifactFiles, DiagnosticError> {
    let plan = review.plan;
    let policy = &plan.request.policy;
    let entry = HashEntry::from_bytes("metadata/evidence.postcard".into(), &evidence);
    let sanitization_digest = entry.digest;
    let inventory = HashInventory {
        entries: vec![entry],
    };
    let content_digest = inventory.canonical_digest();
    let signature = match protection.signature_key {
        Some(key) => Some(
            protection
                .signer
                .ok_or(DiagnosticError::SignatureVerifierUnavailable)?
                .sign(key, &content_digest)?,
        ),
        None => None,
    };
    let manifest = IncidentBundleManifest {
        bundle_id: IncidentBundleId::from_uuid(review.request.bundle_id),
        incident_id: plan.request.incident_id,
        tenant_id: plan.request.tenant_id,
        created_at_unix_ms: review.created_at_unix_ms,
        expires_at_unix_ms: review.request.expires_at_unix_ms,
        producer: BundleProducer::Server,
        incident_class: review.incident_class,
        selectors: plan.request.selectors.clone(),
        schema_version: IncidentBundleSchemaVersion::new(1),
        mode: policy.mode,
        boundary: plan.request.boundary,
        completeness: SectionCompleteness {
            requested: plan.request.requested_sections.clone(),
            collected: plan.request.requested_sections.clone(),
            missing: std::collections::BTreeMap::new(),
        },
        content_digest,
        encryption_key_id: Some(protection.recipient_key.to_owned()),
        signature_key_id: protection.signature_key.map(str::to_owned),
        state: BundleState::Ready,
    };
    aequora_diagnostics::verify_bundle(
        &BundleVerification {
            manifest: &manifest,
            inventory: &inventory,
            signature: signature.as_deref(),
        },
        policy,
        protection.verifier,
    )?;
    let manifest_bytes = aequora_codec::to_ron(&manifest)
        .map_err(|_| DiagnosticError::InvalidManifest)?
        .into_bytes();
    let manifest_digest = *blake3::hash(&manifest_bytes).as_bytes();
    let hashes = aequora_codec::to_ron(&inventory)
        .map_err(|_| DiagnosticError::InvalidManifest)?
        .into_bytes();
    let mut files = vec![
        ("manifest.ron", manifest_bytes),
        ("hashes.ron", hashes),
        ("metadata/evidence.postcard", evidence),
    ];
    if let Some(signature) = signature {
        files.push(("signature.bin", signature));
    }
    if files.len() as u64 > u64::from(policy.max_files) || policy.max_archive_depth < 2 {
        return Err(DiagnosticError::UnsafeArchive);
    }
    let bytes = aequora_codec::encode_artifact_payload(&(1_u16, files), policy.max_bytes)
        .map_err(|_| DiagnosticError::LimitExceeded("bundle archive"))?;
    Ok(AssembledArtifactFiles {
        bytes,
        manifest_digest,
        sanitization_digest,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_diagnostics::{
        ClassifiedValue, DataClassification, DiagnosticPolicy, DiagnosticRecord,
        DiagnosticSelector, DiagnosticValue, EvidenceConfidence, IncidentId,
    };
    use aequora_types::SyncScopeId;
    struct Provider {
        section: DiagnosticSectionId,
        truncated: u64,
    }
    #[async_trait::async_trait]
    impl DiagnosticProvider for Provider {
        async fn diagnostics(
            &self,
            _: &DiagnosticRequest,
            _: DiagnosticSectionId,
        ) -> Result<DiagnosticSection, DiagnosticError> {
            Ok(DiagnosticSection {
                id: self.section,
                schema_version: 1,
                confidence: EvidenceConfidence::Authoritative,
                records: vec![DiagnosticRecord {
                    kind: "fixture".into(),
                    confidence: EvidenceConfidence::Authoritative,
                    fields: [(
                        "secret".into(),
                        ClassifiedValue {
                            classification: DataClassification::Secret,
                            value: DiagnosticValue::Text("private-token".into()),
                        },
                    )]
                    .into(),
                }],
                truncated_records: self.truncated,
            })
        }
    }
    struct Access(bool);
    impl DiagnosticAccessPolicy for Access {
        fn authorize_tenant(&self, _: &str, _: TenantId) -> Result<(), DiagnosticError> {
            Ok(())
        }
        fn authorize_artifact(
            &self,
            _: &str,
            _: ReviewedArtifact<'_>,
            _: &str,
            _: Option<&str>,
        ) -> Result<(), DiagnosticError> {
            if self.0 {
                Ok(())
            } else {
                Err(DiagnosticError::RegistryUnavailable)
            }
        }
    }
    struct Decryptor([u8; 32]);
    impl IncidentBundleDecryptor for Decryptor {
        fn decrypt(
            &self,
            key_id: &str,
            ciphertext: &[u8],
            max_bytes: u64,
        ) -> Result<DecryptedIncidentBundle, DiagnosticError> {
            if key_id != "fixture" || ciphertext.len() as u64 > max_bytes {
                return Err(DiagnosticError::EncryptionFailed);
            }
            Ok(DecryptedIncidentBundle {
                recipient_key_digest: self.0,
                plaintext: ciphertext.iter().map(|byte| byte ^ 0xa5).collect(),
            })
        }
    }
    struct SignatureFixture;
    impl BundleSigner for SignatureFixture {
        fn sign(&self, key: &str, digest: &[u8; 32]) -> Result<Vec<u8>, DiagnosticError> {
            if key != "fixture-signing" {
                return Err(DiagnosticError::SignatureInvalid);
            }
            Ok(digest.iter().map(|byte| byte ^ 0x5a).collect())
        }
    }
    impl BundleSignatureVerifier for SignatureFixture {
        fn verify_signature(
            &self,
            key: &str,
            digest: &[u8; 32],
            signature: &[u8],
        ) -> Result<(), DiagnosticError> {
            if self.sign(key, digest)? != signature {
                return Err(DiagnosticError::SignatureInvalid);
            }
            Ok(())
        }
    }
    struct Encryptor;
    impl BundleEncryptor for Encryptor {
        fn encrypt(&self, _: &str, plaintext: &[u8]) -> Result<Vec<u8>, DiagnosticError> {
            assert!(
                !plaintext
                    .windows(b"private-token".len())
                    .any(|part| part == b"private-token")
            );
            assert!(
                plaintext
                    .windows(b"manifest.ron".len())
                    .any(|part| part == b"manifest.ron")
            );
            assert!(
                plaintext
                    .windows(b"hashes.ron".len())
                    .any(|part| part == b"hashes.ron")
            );
            Ok(plaintext.iter().map(|byte| byte ^ 0xa5).collect())
        }
    }
    #[derive(Default)]
    struct Objects {
        bytes: std::sync::Mutex<Option<Vec<u8>>>,
        corrupt: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl aequora_adapter_sdk::object::ObjectStore for Objects {
        async fn put_immutable(
            &self,
            _: &str,
            bytes: &[u8],
            _: [u8; 32],
        ) -> Result<(), aequora_adapter_sdk::AdapterError> {
            let mut stored = self.bytes.lock().map_err(|_| storage_error())?;
            if stored.as_ref().is_some_and(|existing| existing != bytes) {
                return Err(storage_error());
            }
            *stored = Some(bytes.to_vec());
            Ok(())
        }
        async fn head(
            &self,
            _: &str,
        ) -> Result<
            Option<aequora_adapter_sdk::object::ObjectMetadata>,
            aequora_adapter_sdk::AdapterError,
        > {
            Ok(self
                .bytes
                .lock()
                .map_err(|_| storage_error())?
                .as_ref()
                .map(|bytes| aequora_adapter_sdk::object::ObjectMetadata {
                    bytes: bytes.len() as u64,
                    digest: *blake3::hash(bytes).as_bytes(),
                }))
        }
        async fn get_range(
            &self,
            _: &str,
            offset: u64,
            length: usize,
        ) -> Result<Vec<u8>, aequora_adapter_sdk::AdapterError> {
            let offset = usize::try_from(offset).map_err(|_| storage_error())?;
            let stored = self.bytes.lock().map_err(|_| storage_error())?;
            let mut bytes = stored
                .as_ref()
                .and_then(|bytes| bytes.get(offset..offset.checked_add(length)?))
                .ok_or_else(storage_error)?
                .to_vec();
            if self.corrupt.load(std::sync::atomic::Ordering::Relaxed)
                && let Some(first) = bytes.first_mut()
            {
                *first ^= 1;
            }
            Ok(bytes)
        }
        async fn delete(&self, _: &str) -> Result<(), aequora_adapter_sdk::AdapterError> {
            Err(storage_error())
        }
        async fn list_prefix(
            &self,
            _: &str,
            _: usize,
        ) -> Result<Vec<String>, aequora_adapter_sdk::AdapterError> {
            Err(storage_error())
        }
    }
    fn storage_error() -> aequora_adapter_sdk::AdapterError {
        aequora_adapter_sdk::AdapterError::new(
            aequora_adapter_sdk::AdapterErrorKind::Storage,
            "fixture",
        )
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn authorized_artifact_rejects_wrong_sections_truncation_and_changed_plan()
    -> Result<(), DiagnosticError> {
        let plan = BundlePlan::new(
            DiagnosticRequest {
                incident_id: IncidentId::new(),
                tenant_id: TenantId::new(),
                selectors: vec![DiagnosticSelector::Scope(SyncScopeId::new())],
                requested_sections: [DiagnosticSectionId::Scope].into(),
                boundary: None,
                policy: DiagnosticPolicy::support_minimal(),
            },
            1024,
            [DataClassification::Secret].into(),
            true,
        )?;
        let bundle = IncidentBundleId::new();
        let encoded = aequora_codec::encode_artifact_payload(&plan, 65_536)
            .map_err(|_| DiagnosticError::InvalidManifest)?;
        let request = IncidentBundleCustodyRequest {
            tenant_id: plan.request.tenant_id,
            incident_id: plan.request.incident_id.as_uuid(),
            bundle_id: bundle.as_uuid(),
            plan_digest: *blake3::hash(&encoded).as_bytes(),
            plan: encoded,
            recipient_key_digest: [7; 32],
            signature_required: false,
            max_bytes: plan.request.policy.max_bytes,
            requested_at_unix_ms: 10,
            expires_at_unix_ms: 20,
        };
        let review = ReviewedArtifact {
            plan: &plan,
            request: &request,
            incident_class: IncidentClass::Unknown,
            created_at_unix_ms: 11,
        };

        let protection = || ArtifactProtection {
            recipient_key: "fixture",
            recipient_key_digest: [7; 32],
            encryptor: &Encryptor,
            signature_key: None,
            signer: None,
            verifier: None,
        };
        let collector = |section, truncated, allowed| {
            ServerDiagnosticCollector::new(Provider { section, truncated }, Access(allowed), true)
        };
        let ready = collector(DiagnosticSectionId::Scope, 0, true)
            .prepare_artifact("actor", review, protection())
            .await?;
        let objects = Objects::default();
        assert!(
            ready
                .publish(&objects, &Access(false), "actor")
                .await
                .is_err()
        );
        assert!(
            objects
                .bytes
                .lock()
                .map_err(|_| DiagnosticError::RegistryUnavailable)?
                .is_none()
        );
        let proof = ready.publish(&objects, &Access(true), "actor").await?;
        assert_eq!(proof.object_digest, ready.digest());
        assert_ne!(proof.manifest_digest, [0; 32]);
        assert_ne!(proof.sanitization_digest, [0; 32]);
        assert_eq!(
            ready.publish(&objects, &Access(true), "actor").await?,
            proof
        );

        objects
            .corrupt
            .store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(
            ready
                .publish(&objects, &Access(true), "actor")
                .await
                .is_err()
        );
        assert_eq!(ready.digest(), *blake3::hash(&ready.bytes).as_bytes());
        let mut artifact = ready.into_incident_artifact();
        let verifier = IncidentProtectionVerifier {
            decryptor: std::sync::Arc::new(Decryptor([7; 32])),
            signatures: None,
        };
        verifier.verify_artifact(&artifact, &request)?;
        let signed = collector(DiagnosticSectionId::Scope, 0, true)
            .prepare_artifact(
                "actor",
                review,
                ArtifactProtection {
                    recipient_key: "fixture",
                    recipient_key_digest: [7; 32],
                    encryptor: &Encryptor,
                    signature_key: Some("fixture-signing"),
                    signer: Some(&SignatureFixture),
                    verifier: Some(&SignatureFixture),
                },
            )
            .await?
            .into_incident_artifact();
        assert!(verifier.verify_artifact(&signed, &request).is_err());
        let signed_verifier = IncidentProtectionVerifier {
            decryptor: std::sync::Arc::new(Decryptor([7; 32])),
            signatures: Some(std::sync::Arc::new(SignatureFixture)),
        };
        signed_verifier.verify_artifact(&signed, &request)?;
        let mut tampered = signed;
        let mut envelope: ProtectedEnvelope =
            aequora_codec::decode_artifact_payload(&tampered.bytes, request.max_bytes)
                .map_err(|_| DiagnosticError::InvalidManifest)?;
        envelope
            .5
            .as_mut()
            .ok_or(DiagnosticError::SignatureRequired)?[0] ^= 1;
        tampered.bytes = aequora_codec::encode_artifact_payload(&envelope, request.max_bytes)
            .map_err(|_| DiagnosticError::InvalidManifest)?;
        assert!(
            signed_verifier
                .verify_artifact(&tampered, &request)
                .is_err()
        );

        let wrong_key = IncidentProtectionVerifier {
            decryptor: std::sync::Arc::new(Decryptor([9; 32])),
            signatures: None,
        };
        assert!(wrong_key.verify_artifact(&artifact, &request).is_err());
        let original_manifest = artifact.manifest_digest;
        artifact.manifest_digest = [9; 32];
        assert!(verifier.verify_artifact(&artifact, &request).is_err());
        artifact.manifest_digest = original_manifest;
        let original_sanitization = artifact.sanitization_digest;
        artifact.sanitization_digest = [9; 32];
        assert!(verifier.verify_artifact(&artifact, &request).is_err());
        artifact.sanitization_digest = original_sanitization;

        let evidence = artifact
            .custody_evidence(&request, 12)
            .map_err(|_| DiagnosticError::InvalidManifest)?;
        assert_eq!(evidence.object_digest, proof.object_digest);
        assert_eq!(evidence.ciphertext_digest, proof.ciphertext_digest);
        assert_eq!(evidence.manifest_digest, proof.manifest_digest);
        assert_eq!(evidence.sanitization_digest, proof.sanitization_digest);
        assert_eq!(evidence.ciphertext_bytes, proof.ciphertext_bytes);
        assert!(
            artifact
                .custody_evidence(&request, request.expires_at_unix_ms)
                .is_err()
        );
        artifact.bytes.push(0);
        assert!(artifact.custody_evidence(&request, 12).is_err());

        for (section, truncated, allowed) in [
            (DiagnosticSectionId::Journal, 0, true),
            (DiagnosticSectionId::Scope, 1, true),
            (DiagnosticSectionId::Scope, 0, false),
        ] {
            assert!(
                collector(section, truncated, allowed)
                    .prepare_artifact("actor", review, protection())
                    .await
                    .is_err()
            );
        }
        let mut wrong_recipient = request.clone();
        wrong_recipient.recipient_key_digest = [8; 32];
        assert!(
            collector(DiagnosticSectionId::Scope, 0, true)
                .prepare_artifact(
                    "actor",
                    ReviewedArtifact {
                        request: &wrong_recipient,
                        ..review
                    },
                    protection()
                )
                .await
                .is_err()
        );
        assert!(
            collector(DiagnosticSectionId::Scope, 0, true)
                .prepare_artifact(
                    "actor",
                    ReviewedArtifact {
                        created_at_unix_ms: request.expires_at_unix_ms,
                        ..review
                    },
                    protection()
                )
                .await
                .is_err()
        );
        let mut tampered = plan.clone();
        tampered.required_approval = !tampered.required_approval;
        assert!(
            collector(DiagnosticSectionId::Scope, 0, true)
                .prepare_artifact(
                    "actor",
                    ReviewedArtifact {
                        plan: &tampered,
                        ..review
                    },
                    protection()
                )
                .await
                .is_err()
        );
        Ok(())
    }
}
