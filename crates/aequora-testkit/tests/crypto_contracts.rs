use aequora_security::crypto::{
    AssociatedData, CryptoPolicy, DataEncryptionKey, EncryptionError,
    InMemoryEncryptionKeyProvider, KeyPurpose, KeyStatus, TenantKeyId, decrypt_payload,
    encrypt_payload,
};
use aequora_types::TenantId;
use uuid::Uuid;

#[tokio::test]
async fn encrypted_artifact_provider_contract_rejects_cross_tenant_swap_and_key_loss() {
    let tenant_a = TenantId::from_uuid(Uuid::from_u128(1));
    let key_id = TenantKeyId::from_uuid(Uuid::from_u128(2));
    let provider = InMemoryEncryptionKeyProvider::default();
    provider.insert(
        key_id,
        KeyPurpose::ReplayBundleEncryption,
        KeyStatus::Active,
        DataEncryptionKey::from_bytes([23; 32]),
    );
    let aad = AssociatedData {
        tenant_id: tenant_a,
        purpose: KeyPurpose::ReplayBundleEncryption,
        resource_kind: 3,
        resource_id: Uuid::from_u128(3),
        field_id: None,
        schema_version: 1,
    };
    let policy = CryptoPolicy::enterprise();
    let encrypted = encrypt_payload(&provider, &policy, key_id, &aad, b"sensitive replay", false)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let mut wrong_tenant = aad.clone();
    wrong_tenant.tenant_id = TenantId::from_uuid(Uuid::from_u128(4));
    assert_eq!(
        decrypt_payload(&provider, &policy, &wrong_tenant, &encrypted).await,
        Err(EncryptionError::DecryptFailed)
    );

    provider
        .set_status(key_id, KeyStatus::Revoked)
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        decrypt_payload(&provider, &policy, &aad, &encrypted).await,
        Err(EncryptionError::KeyNotActive)
    );
}

#[tokio::test]
async fn key_destruction_requires_safe_request_and_exact_provider_receipt() {
    use aequora_security::crypto::{
        CanonicalDigest, CryptoKeyStore, CryptoTimestamp, KeyDestructionEvidence,
        KeyDestructionReceipt, KeyDestructionRequest, KeyLifecycleError, destroy_verified_key,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Provider {
        calls: AtomicUsize,
        wrong: bool,
    }
    #[async_trait::async_trait]
    impl CryptoKeyStore for Provider {
        async fn destroy_for_erasure(
            &self,
            request: KeyDestructionRequest,
        ) -> Result<KeyDestructionReceipt, KeyLifecycleError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(KeyDestructionReceipt {
                tenant_id: if self.wrong {
                    TenantId::new()
                } else {
                    request.tenant_id
                },
                key_id: request.key_id,
                destroyed_at: request.requested_at,
                authorization_digest: request.authorization_digest,
                decision: request.verify()?,
            })
        }
    }
    let provider = Provider {
        calls: AtomicUsize::new(0),
        wrong: false,
    };
    let request = KeyDestructionRequest {
        tenant_id: TenantId::new(),
        key_id: TenantKeyId::new(),
        requested_at: CryptoTimestamp(10),
        authorization_digest: CanonicalDigest([8; 32]),
        evidence: KeyDestructionEvidence {
            required_ciphertext_references: 0,
            usable_backup_copies: 0,
            usable_recovery_wraps: 0,
            plaintext_caches: 0,
            intentional_erasure_authorized: false,
        },
    };
    let unsafe_request = KeyDestructionRequest {
        evidence: KeyDestructionEvidence {
            usable_recovery_wraps: 1,
            ..request.evidence
        },
        ..request
    };
    assert_eq!(
        destroy_verified_key(&provider, unsafe_request).await,
        Err(KeyLifecycleError::UsableKeyCopyRemains)
    );
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert!(destroy_verified_key(&provider, request).await.is_ok());
    let wrong = Provider {
        calls: AtomicUsize::new(0),
        wrong: true,
    };
    assert_eq!(
        destroy_verified_key(&wrong, request).await,
        Err(KeyLifecycleError::ReceiptMismatch)
    );
}
