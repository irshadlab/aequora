//! Secret-free key lifecycle safety contracts available without cryptographic providers.
use aequora_types::TenantId;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Identity of one immutable tenant encryption-key version.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct TenantKeyId(Uuid);
impl TenantKeyId {
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }
    #[must_use]
    pub const fn from_uuid(value: Uuid) -> Self {
        Self(value)
    }
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}
impl Default for TenantKeyId {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct CanonicalDigest(pub [u8; 32]);
impl CanonicalDigest {
    pub const DOMAIN: &'static str = "AEQUORA:CANONICAL:v1";
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(domain_digest(Self::DOMAIN, bytes))
    }
    #[must_use]
    pub const fn bytes(self) -> [u8; 32] {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct CryptoTimestamp(pub i64);

/// Computes an unambiguous BLAKE3 digest with length-framed domain separation.
#[must_use]
pub fn domain_digest(domain: &str, bytes: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"AEQUORA:DOMAIN-DIGEST:v1\0");
    hasher.update(&(domain.len() as u64).to_le_bytes());
    hasher.update(domain.as_bytes());
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
    *hasher.finalize().as_bytes()
}

/// Key destruction or rotation safety failure.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum KeyLifecycleError {
    #[error("required ciphertext still depends on this key")]
    RequiredCiphertextRemains,
    #[error("a usable recovery or backup key copy remains")]
    UsableKeyCopyRemains,
    #[error("a plaintext cache remains")]
    PlaintextCacheRemains,
    #[error("key status transition is invalid")]
    InvalidTransition,
    #[error("key destruction authorization evidence is missing")]
    AuthorizationEvidenceMissing,
    #[error("key destruction receipt does not match authorized request")]
    ReceiptMismatch,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct KeyDestructionEvidence {
    pub required_ciphertext_references: u64,
    pub usable_backup_copies: u32,
    pub usable_recovery_wraps: u32,
    pub plaintext_caches: u32,
    pub intentional_erasure_authorized: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum KeyDestructionDecision {
    SafeRotationCleanup,
    SafeIntentionalErasure,
}

impl KeyDestructionEvidence {
    /// Determines whether destruction is safe and accurately classified.
    ///
    /// # Errors
    ///
    /// Returns [`KeyLifecycleError`] while required data, key copies, or caches remain.
    pub fn evaluate(self) -> Result<KeyDestructionDecision, KeyLifecycleError> {
        if self.usable_backup_copies > 0 || self.usable_recovery_wraps > 0 {
            return Err(KeyLifecycleError::UsableKeyCopyRemains);
        }
        if self.plaintext_caches > 0 {
            return Err(KeyLifecycleError::PlaintextCacheRemains);
        }
        if self.required_ciphertext_references > 0 && !self.intentional_erasure_authorized {
            return Err(KeyLifecycleError::RequiredCiphertextRemains);
        }
        Ok(if self.intentional_erasure_authorized {
            KeyDestructionDecision::SafeIntentionalErasure
        } else {
            KeyDestructionDecision::SafeRotationCleanup
        })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct KeyDestructionRequest {
    pub tenant_id: TenantId,
    pub key_id: TenantKeyId,
    pub requested_at: CryptoTimestamp,
    pub authorization_digest: CanonicalDigest,
    pub evidence: KeyDestructionEvidence,
}

impl KeyDestructionRequest {
    /// Verifies all registered key copies/caches and explicit authorization before destruction.
    ///
    /// # Errors
    ///
    /// Returns [`KeyLifecycleError`] for missing authorization or incomplete destruction evidence.
    pub fn verify(self) -> Result<KeyDestructionDecision, KeyLifecycleError> {
        if self.authorization_digest.0 == [0; 32]
            || self.tenant_id.as_uuid().is_nil()
            || self.key_id.as_uuid().is_nil()
        {
            return Err(KeyLifecycleError::AuthorizationEvidenceMissing);
        }
        self.evidence.evaluate()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct KeyDestructionReceipt {
    pub tenant_id: TenantId,
    pub key_id: TenantKeyId,
    pub destroyed_at: CryptoTimestamp,
    pub authorization_digest: CanonicalDigest,
    pub decision: KeyDestructionDecision,
}

#[async_trait]
pub trait CryptoKeyStore: Send + Sync {
    /// Atomically destroys every usable provider-side copy authorized by this request.
    /// Exact request replay must return the same receipt; conflicting authorization must fail.
    async fn destroy_for_erasure(
        &self,
        request: KeyDestructionRequest,
    ) -> Result<KeyDestructionReceipt, KeyLifecycleError>;
}

impl KeyDestructionReceipt {
    /// Checks provider evidence against the exact authorized destruction request.
    ///
    /// # Errors
    /// Rejects mismatched identity, authorization, decision or chronology.
    pub fn verify_against(self, request: KeyDestructionRequest) -> Result<(), KeyLifecycleError> {
        let decision = request.verify()?;
        if self.tenant_id != request.tenant_id
            || self.key_id != request.key_id
            || self.authorization_digest != request.authorization_digest
            || self.decision != decision
            || self.destroyed_at.0 < request.requested_at.0
        {
            return Err(KeyLifecycleError::ReceiptMismatch);
        }
        Ok(())
    }
}

/// Executes a provider's idempotent key destruction contract only after the
/// request's safety evidence qualifies, then verifies the exact receipt.
///
/// # Errors
/// Rejects unsafe requests, provider failures and mismatched completion evidence.
pub async fn destroy_verified_key(
    provider: &dyn CryptoKeyStore,
    request: KeyDestructionRequest,
) -> Result<KeyDestructionReceipt, KeyLifecycleError> {
    request.verify()?;
    let receipt = provider.destroy_for_erasure(request).await?;
    receipt.verify_against(request)?;
    Ok(receipt)
}
