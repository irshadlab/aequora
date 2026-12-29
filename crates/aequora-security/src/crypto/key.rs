use crate::crypto::{CanonicalDigest, KeyLifecycleError, policy::SignatureAlgorithm};
pub use crate::key_lifecycle::{
    CryptoKeyStore, CryptoTimestamp, KeyDestructionDecision, KeyDestructionEvidence,
    KeyDestructionReceipt, KeyDestructionRequest, TenantKeyId, destroy_verified_key,
};
use aequora_types::{DeviceId, TenantId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use uuid::Uuid;

macro_rules! key_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            #[must_use]
            pub fn new() -> Self { Self(Uuid::now_v7()) }
            #[must_use]
            pub const fn from_uuid(value: Uuid) -> Self { Self(value) }
            #[must_use]
            pub const fn as_uuid(self) -> Uuid { self.0 }
        }

        impl Default for $name {
            fn default() -> Self { Self::new() }
        }
    };
}

key_id!(
    /// Identity of one immutable signing-key version.
    SigningKeyId
);
key_id!(
    /// Identity of a registry/root signing key.
    RootKeyId
);

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum KeyPurpose {
    ServerArtifactSigning,
    DeviceOperationSigning,
    TenantDataEncryption,
    SnapshotEncryption,
    ExportEncryption,
    ReplayBundleEncryption,
    AuditArchiveEncryption,
    AuditCheckpointSigning,
    RegistrySigning,
    /// Signs final packaged bytes for release distribution.
    ReleaseArtifactSigning,
    /// Signs the coordinated release manifest after artifact assembly.
    ReleaseManifestSigning,
    /// Signs replay-resistant desktop update metadata.
    UpdateMetadataSigning,
    /// Signs OCI images or their provenance independently of native packages.
    ContainerSigning,
    /// Represents native platform signing identities held outside ordinary build jobs.
    PlatformApplicationSigning,
    /// Signs immutable source tags independently from artifact identities.
    GitTagSigning,
}

impl KeyPurpose {
    #[must_use]
    pub const fn is_signing(self) -> bool {
        matches!(
            self,
            Self::ServerArtifactSigning
                | Self::DeviceOperationSigning
                | Self::AuditCheckpointSigning
                | Self::RegistrySigning
                | Self::ReleaseArtifactSigning
                | Self::ReleaseManifestSigning
                | Self::UpdateMetadataSigning
                | Self::ContainerSigning
                | Self::PlatformApplicationSigning
                | Self::GitTagSigning
        )
    }

    #[must_use]
    pub const fn is_encryption(self) -> bool {
        !self.is_signing()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum KeyStatus {
    Pending,
    Active,
    Retiring,
    VerificationOnly,
    Revoked,
    Destroyed,
}

impl KeyStatus {
    #[must_use]
    pub const fn permits_signing(self) -> bool {
        matches!(self, Self::Active)
    }

    #[must_use]
    pub const fn permits_verification(self) -> bool {
        matches!(self, Self::Active | Self::Retiring | Self::VerificationOnly)
    }

    /// Applies the one-way key lifecycle.
    ///
    /// # Errors
    ///
    /// Returns [`KeyLifecycleError`] for rollback, reactivation, or skipped states.
    pub const fn transition(self, next: Self) -> Result<Self, KeyLifecycleError> {
        let valid = matches!(
            (self, next),
            (Self::Pending, Self::Active | Self::Revoked)
                | (Self::Active, Self::Retiring | Self::Revoked)
                | (Self::Retiring, Self::VerificationOnly | Self::Revoked)
                | (Self::VerificationOnly, Self::Revoked | Self::Destroyed)
                | (Self::Revoked, Self::Destroyed)
        );
        if valid {
            Ok(next)
        } else {
            Err(KeyLifecycleError::InvalidTransition)
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct PublicKeyBytes(pub [u8; 32]);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct SignatureBytes(pub Vec<u8>);

impl SignatureBytes {
    pub const ED25519_LENGTH: usize = 64;
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DeviceKeyRecord {
    pub device_id: DeviceId,
    pub key_id: SigningKeyId,
    pub algorithm: SignatureAlgorithm,
    pub public_key: PublicKeyBytes,
    pub status: KeyStatus,
    pub not_before: CryptoTimestamp,
    pub not_after: Option<CryptoTimestamp>,
    pub revoked_at: Option<CryptoTimestamp>,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct KeyReference {
    pub tenant_id: TenantId,
    pub key_id: TenantKeyId,
    pub reference_id: Uuid,
    pub data_class: u16,
    pub required: bool,
    pub retention_until: Option<CryptoTimestamp>,
}

#[derive(Clone, Debug, Default)]
pub struct KeyReferenceIndex {
    references: HashMap<TenantKeyId, BTreeSet<KeyReference>>,
}

impl KeyReferenceIndex {
    pub fn insert(&mut self, reference: KeyReference) -> bool {
        self.references
            .entry(reference.key_id)
            .or_default()
            .insert(reference)
    }

    pub fn remove(&mut self, reference: &KeyReference) -> bool {
        self.references
            .get_mut(&reference.key_id)
            .is_some_and(|references| references.remove(reference))
    }

    #[must_use]
    pub fn references(&self, key_id: TenantKeyId) -> Vec<&KeyReference> {
        self.references.get(&key_id).into_iter().flatten().collect()
    }

    #[must_use]
    pub fn required_references(&self, key_id: TenantKeyId) -> usize {
        self.references(key_id)
            .into_iter()
            .filter(|reference| reference.required)
            .count()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum KeyIdentity {
    Signing(SigningKeyId),
    Encryption(TenantKeyId),
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum KeyLifecycleEventKind {
    Created,
    Activated,
    Rotated,
    Retired,
    Revoked,
    RecoveryUsed,
    DestroyedForErasure,
}

/// Secret-free canonical declaration for application audit integration.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct KeyLifecycleEvent {
    pub tenant_id: Option<TenantId>,
    pub key: KeyIdentity,
    pub purpose: KeyPurpose,
    pub kind: KeyLifecycleEventKind,
    pub occurred_at: CryptoTimestamp,
    pub authorization_digest: Option<CanonicalDigest>,
}
