use super::*;
use crate::NoRequestHeaders;
use aequora_authority::{
    admin::AdminOperationId,
    governance::{IncidentBundlePurgeRequest, IncidentOtherCopiesEvidence},
    jobs::{FencingToken, JobLease, WorkerId},
};
use aequora_security::crypto::{InMemorySigningKeyProvider, KeyStatus, SigningSecret};
use aequora_types::{JobId, TenantId};
use std::collections::BTreeSet;

type Failure = Box<dyn std::error::Error>;

fn dispatch() -> ExternalGovernanceDispatch {
    let tenant = TenantId::new();
    let operation_id = AdminOperationId::new();
    ExternalGovernanceDispatch {
        operation_id,
        tenant,
        stage_digest: [1; 32],
        action_digest: [2; 32],
        governance_revision: 9,
        lease: JobLease {
            job_id: JobId::from_uuid(operation_id.as_uuid()),
            worker_id: WorkerId::new(),
            fencing_token: FencingToken::INITIAL,
            expires_at_unix_ms: u64::MAX,
        },
        work: ExternalGovernanceWork::PurgeIncidentBundle(IncidentBundlePurgeRequest {
            tenant_id: tenant,
            custody_operation_id: AdminOperationId::new(),
            bundle_id: AdminOperationId::new().as_uuid(),
            object_digest: [3; 32],
            custody_receipt_digest: [4; 32],
            expires_at_unix_ms: 10,
        }),
    }
}

struct Ledger(u32);
#[async_trait]
impl IncidentSurfaceRemovalVerifier for Ledger {
    async fn verify_surface_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: StorageSurfaceId,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        let ExternalGovernanceWork::PurgeIncidentBundle(request) = dispatch.work else {
            return Err(DENIED);
        };
        Ok(IncidentSurfaceRemovalEvidence {
            surface,
            evidence: IncidentOtherCopiesEvidence {
                request,
                dispatch_digest: dispatch.digest()?,
                remaining_other_registered_copies: self.0,
                verification_digest: [7; 32],
            },
        })
    }
}
fn registration(
    surface: StorageSurfaceId,
    key_id: SigningKeyId,
    pin: PublicKeyBytes,
) -> Result<SignedRetentionSurface, Failure> {
    Ok(SignedRetentionSurface::new(
        Client::builder(),
        &Url::parse(&format!("https://surface-{}.invalid/", surface.get()))?,
        Arc::new(NoRequestHeaders),
        surface,
        key_id,
        pin,
    )?)
}

#[tokio::test]
async fn external_copy_admission_binds_exact_lease_expiry_and_object() -> Result<(), Failure> {
    let backend = InMemorySigningKeyProvider::default();
    let key = SigningSecret::from_bytes([43; 32]);
    let pin = key.public_key();
    let id = SigningKeyId::new();
    backend.insert(
        id,
        KeyPurpose::ServerArtifactSigning,
        KeyStatus::Active,
        key,
    );
    let plan = dispatch();
    let surface = StorageSurfaceId::new(8)?;
    let root = registration(surface, id, pin)?;
    let receipt = SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &backend, id).await?;
    let wire = aequora_codec::to_json(&receipt)?;
    let current = now()?;
    let accepted = root.verify(aequora_codec::from_json(&wire)?, &plan, current)?;
    assert_ne!(accepted.evidence.verification_digest, [7; 32]);
    assert!(
        SignedSurfaceReceipt::observe(&Ledger(1), &plan, surface, &backend, id)
            .await
            .is_err()
    );
    let mut changed = receipt.clone();
    changed.removal.evidence.verification_digest[0] ^= 1;
    assert!(root.verify(changed, &plan, current).is_err());
    let mut wrong = plan.clone();
    wrong.lease.fencing_token = FencingToken::new(2)?;
    assert!(root.verify(receipt.clone(), &wrong, current).is_err());
    let mut substituted = plan.clone();
    substituted.governance_revision += 1;
    assert!(root.verify(receipt.clone(), &substituted, current).is_err());
    assert!(
        root.verify(receipt.clone(), &plan, receipt.observed_at_unix_ms - 1)
            .is_err()
    );
    assert!(root.verify(receipt.clone(), &plan, u64::MAX).is_err());
    let unrelated = registration(StorageSurfaceId::new(9)?, id, pin)?;
    assert!(unrelated.verify(receipt.clone(), &plan, current).is_err());
    let other = registration(
        surface,
        id,
        SigningSecret::from_bytes([44; 32]).public_key(),
    )?;
    assert!(other.verify(receipt.clone(), &plan, current).is_err());
    let mut expired = plan.clone();
    expired.lease.expires_at_unix_ms = current;
    assert!(
        SignedSurfaceReceipt::observe(&Ledger(0), &expired, surface, &backend, id)
            .await
            .is_err()
    );
    let ExternalGovernanceWork::PurgeIncidentBundle(ref mut request) = expired.work else {
        return Err("wrong fixture".into());
    };
    request.expires_at_unix_ms = u64::MAX;
    expired.lease.expires_at_unix_ms = u64::MAX;
    assert!(
        SignedSurfaceReceipt::observe(&Ledger(0), &expired, surface, &backend, id)
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn deployment_cannot_collapse_two_surfaces_onto_one_witness() -> Result<(), Failure> {
    let a = StorageSurfaceId::new(5)?;
    let b = StorageSurfaceId::new(6)?;
    let required = BTreeSet::from([a, b]);
    let id = SigningKeyId::new();
    let key = SigningSecret::from_bytes([7; 32]).public_key();
    let other = SigningSecret::from_bytes([12; 32]).public_key();
    let first = || registration(a, id, key);
    assert!(signed_inventory(&required, [first()?]).is_err());
    let mut alias = registration(b, SigningKeyId::new(), other)?;
    alias.base = first()?.base;
    assert!(signed_inventory(&required, [first()?, alias]).is_err());
    assert!(
        signed_inventory(
            &required,
            [first()?, registration(b, SigningKeyId::new(), key)?]
        )
        .is_err()
    );
    assert!(signed_inventory(&required, [first()?, registration(b, id, other)?]).is_err());
    signed_inventory(
        &required,
        [first()?, registration(b, SigningKeyId::new(), other)?],
    )?;
    Ok(())
}

mod live;
