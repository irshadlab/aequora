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

#[tokio::test]
async fn rollover_drains_only_the_reviewed_immutable_version() -> Result<(), Failure> {
    let backend = InMemorySigningKeyProvider::default();
    let old = SigningSecret::from_bytes([71; 32]);
    let active = SigningSecret::from_bytes([72; 32]);
    let (old_pin, pin) = (old.public_key(), active.public_key());
    let (old_id, id) = (SigningKeyId::new(), SigningKeyId::new());
    for (key_id, key) in [(old_id, old), (id, active)] {
        backend.insert(
            key_id,
            KeyPurpose::ServerArtifactSigning,
            KeyStatus::Active,
            key,
        );
    }
    let plan = dispatch();
    let surface = StorageSurfaceId::new(9)?;
    let mut previous =
        SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &backend, old_id).await?;
    let mut rotated =
        SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &backend, id).await?;
    let cutover = previous.observed_at_unix_ms + 10;
    let retire = cutover + 60;
    let make = || registration(surface, id, pin);
    let root = make()?.with_previous_witness(old_id, old_pin, cutover, retire)?;
    root.verify(previous.clone(), &plan, retire - 1)?;
    assert!(root.verify(previous.clone(), &plan, retire).is_err());
    assert!(root.verify(rotated.clone(), &plan, cutover - 1).is_err());
    // Use genuine signatures at the exact cutover for both versions.
    for receipt in [&mut previous, &mut rotated] {
        receipt.observed_at_unix_ms = cutover;
        receipt.signature = backend
            .sign(
                KeyPurpose::ServerArtifactSigning,
                receipt.key_id,
                receipt.digest()?,
            )
            .await?;
    }
    assert!(root.verify(previous, &plan, cutover).is_err());
    assert!(root.verify(rotated.clone(), &plan, cutover - 1).is_err());
    root.verify(rotated.clone(), &plan, cutover)?;
    root.verify(rotated.clone(), &plan, retire)?;
    rotated.key_id = old_id;
    assert!(root.verify(rotated, &plan, cutover).is_err());
    assert!(
        make()?
            .with_previous_witness(id, old_pin, cutover, retire)
            .is_err()
    );
    assert!(
        make()?
            .with_previous_witness(old_id, pin, cutover, retire)
            .is_err()
    );
    assert!(
        make()?
            .with_previous_witness(old_id, old_pin, 0, retire)
            .is_err()
    );
    assert!(
        make()?
            .with_previous_witness(old_id, old_pin, retire, retire)
            .is_err()
    );
    assert!(
        root.with_previous_witness(old_id, old_pin, cutover, retire)
            .is_err()
    );
    Ok(())
}

#[test]
fn draining_witnesses_cannot_be_reused_on_other_surfaces() -> Result<(), Failure> {
    let a = StorageSurfaceId::new(1)?;
    let b = StorageSurfaceId::new(2)?;
    let required = BTreeSet::from([a, b]);
    let old_id = SigningKeyId::new();
    let pin = |n| SigningSecret::from_bytes([n; 32]).public_key();
    let left = || -> Result<_, Failure> {
        Ok(
            registration(a, SigningKeyId::new(), pin(11))?.with_previous_witness(
                old_id,
                pin(12),
                100,
                200,
            )?,
        )
    };
    let right = || registration(b, SigningKeyId::new(), pin(13));
    assert!(signed_inventory(&required, [left()?, registration(b, old_id, pin(13))?]).is_err());
    assert!(
        signed_inventory(
            &required,
            [registration(b, SigningKeyId::new(), pin(12))?, left()?]
        )
        .is_err()
    );
    assert!(
        signed_inventory(
            &required,
            [
                left()?,
                right()?.with_previous_witness(old_id, pin(14), 100, 200)?
            ]
        )
        .is_err()
    );
    assert!(
        signed_inventory(
            &required,
            [
                left()?,
                right()?.with_previous_witness(SigningKeyId::new(), pin(12), 100, 200)?
            ]
        )
        .is_err()
    );
    signed_inventory(
        &required,
        [
            left()?,
            right()?.with_previous_witness(SigningKeyId::new(), pin(14), 100, 200)?,
        ],
    )?;
    Ok(())
}

mod live;

#[test]
fn provider_credentials_cannot_substitute_method_preconditions_or_request_ranges()
-> Result<(), Failure> {
    use crate::StaticRequestHeaders;
    use http::{HeaderMap, HeaderValue, header};
    let root = registration(
        StorageSurfaceId::new(1)?,
        SigningKeyId::new(),
        SigningSecret::from_bytes([98; 32]).public_key(),
    )?;
    for name in [
        header::HOST,
        header::RANGE,
        header::IF_MATCH,
        header::IF_NONE_MATCH,
        header::IF_RANGE,
        header::IF_MODIFIED_SINCE,
        header::IF_UNMODIFIED_SINCE,
        header::TRANSFER_ENCODING,
        header::CONTENT_LENGTH,
        header::CONTENT_RANGE,
        header::CONTENT_ENCODING,
        header::CONNECTION,
        header::UPGRADE,
        header::TRAILER,
        header::PROXY_AUTHORIZATION,
        header::FORWARDED,
        header::HeaderName::from_static("x-http-method-override"),
        header::HeaderName::from_static("x-method-override"),
        header::HeaderName::from_static("x-http-method"),
        header::HeaderName::from_static("x-forwarded-host"),
        header::HeaderName::from_static("x-forwarded-proto"),
        header::HeaderName::from_static("x-original-url"),
        header::HeaderName::from_static("x-rewrite-url"),
    ] {
        let mut values = HeaderMap::new();
        values.insert(name, HeaderValue::from_static("override"));
        assert!(
            root.endpoint(&StaticRequestHeaders::new(values), &dispatch())
                .is_err()
        );
    }
    for field in [header::AUTHORIZATION, header::COOKIE] {
        let mut values = HeaderMap::new();
        values.insert(field.clone(), HeaderValue::from_static("fixture"));
        let (_, admitted) =
            root.endpoint(&StaticRequestHeaders::new(values.clone()), &dispatch())?;
        assert!(admitted[&field].is_sensitive());
        assert_eq!(admitted[header::CACHE_CONTROL], "no-cache, no-store");
        values.append(field.clone(), HeaderValue::from_static("other"));
        assert!(
            root.endpoint(&StaticRequestHeaders::new(values.clone()), &dispatch())
                .is_err()
        );
        values.insert(field, HeaderValue::from_static(""));
        assert!(
            root.endpoint(&StaticRequestHeaders::new(values), &dispatch())
                .is_err()
        );
    }
    Ok(())
}
