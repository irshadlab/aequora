//! Signed, lookup-only removal evidence. The independent storage operator must
//! fence its own destructive action and durably retain the original receipt.
use super::{client, origin, pinned_key};
use crate::{RequestHeaders, read_bounded};
use aequora_authority::governance::{
    ExternalGovernanceDispatch, ExternalGovernanceWork, GovernanceError,
    IncidentSurfaceRemovalEvidence, IncidentSurfaceRemovalVerifier, StorageSurfaceId,
};
use aequora_security::crypto::{
    KeyProvider, KeyPurpose, PublicKeyBytes, SignatureBytes, SigningKeyId, canonical_bytes,
    domain_digest,
};
use async_trait::async_trait;
use ed25519_dalek::{Signature, VerifyingKey};
use reqwest::{Client, ClientBuilder, Url};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

const DENIED: GovernanceError = GovernanceError::ExternalEffectUnverified;

fn now() -> Result<u64, GovernanceError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| DENIED)?
        .as_millis()
        .try_into()
        .map_err(|_| DENIED)
}

fn current(dispatch: &ExternalGovernanceDispatch, now: u64) -> Result<(), GovernanceError> {
    let ExternalGovernanceWork::PurgeIncidentBundle(request) = &dispatch.work else {
        return Err(GovernanceError::InvalidPurgePlan);
    };
    if now < request.expires_at_unix_ms || !dispatch.lease.is_current_at(now) {
        return Err(DENIED);
    }
    Ok(())
}

/// A receipt from a separately operated backup, replica, archive or key-service witness.
/// The dispatch digest binds the operation, review revision, lease fence and exact object.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedSurfaceReceipt {
    /// Canonical evidence from the provider's durable lookup.
    pub removal: IncidentSurfaceRemovalEvidence,
    /// Pinned immutable version of the removal witness.
    pub key_id: SigningKeyId,
    /// Database-independent observation time, after expiration and before lease expiry.
    pub observed_at_unix_ms: u64,
    /// Strict Ed25519 signature of the domain-separated receipt digest.
    pub signature: SignatureBytes,
}

impl SignedSurfaceReceipt {
    fn digest(&self) -> Result<[u8; 32], GovernanceError> {
        let bytes = canonical_bytes(&(self.key_id, self.observed_at_unix_ms, &self.removal))
            .map_err(|_| DENIED)?;
        Ok(domain_digest("AEQUORA:INCIDENT-SURFACE-REMOVAL:v1", &bytes))
    }

    /// Reads the independently registered verifier. This method never requests deletion.
    ///
    /// # Errors
    /// Refuses partial, stale, retained, unrelated or unverifiable provider evidence.
    pub async fn observe(
        lookup: &dyn IncidentSurfaceRemovalVerifier,
        dispatch: &ExternalGovernanceDispatch,
        surface: StorageSurfaceId,
        signer: &dyn KeyProvider,
        key_id: SigningKeyId,
    ) -> Result<Self, GovernanceError> {
        dispatch.digest()?;
        current(dispatch, now()?)?;
        if surface.get() == 0 || key_id.as_uuid().is_nil() {
            return Err(DENIED);
        }
        let removal = lookup.verify_surface_removed(dispatch, surface).await?;
        removal.verify_against(dispatch, surface)?;
        let timestamp = now()?;
        current(dispatch, timestamp)?;
        let mut receipt = Self {
            removal,
            key_id,
            observed_at_unix_ms: timestamp,
            signature: SignatureBytes(Vec::new()),
        };
        receipt.signature = signer
            .sign(KeyPurpose::ServerArtifactSigning, key_id, receipt.digest()?)
            .await
            .map_err(|_| DENIED)?;
        current(dispatch, now()?)?;
        Ok(receipt)
    }
}

struct PreviousWitness {
    id: SigningKeyId,
    key: VerifyingKey,
    cutover_ms: u64,
    retire_ms: u64,
}

/// A separately pinned lookup endpoint for one and only one registered storage surface.
pub struct SignedRetentionSurface {
    client: Client,
    base: Url,
    surface: StorageSurfaceId,
    key_id: SigningKeyId,
    key: VerifyingKey,
    previous: Option<PreviousWitness>,
    headers: Arc<dyn RequestHeaders>,
}

impl SignedRetentionSurface {
    /// Serves immutable receipt lookups from a dedicated, review-controlled HTTPS origin.
    /// # Errors
    /// Fails on ambiguous routing, nil registration or invalid public key.
    pub fn new(
        builder: ClientBuilder,
        endpoint: &Url,
        headers: Arc<dyn RequestHeaders>,
        surface: StorageSurfaceId,
        key_id: SigningKeyId,
        public: PublicKeyBytes,
    ) -> Result<Self, GovernanceError> {
        if !origin(endpoint) || surface.get() == 0 || key_id.as_uuid().is_nil() {
            return Err(DENIED);
        }
        let base = endpoint
            .join(&format!("v1/retention/incident/{}/", surface.get()))
            .map_err(|_| DENIED)?;
        Ok(Self {
            client: client(builder).map_err(|_| DENIED)?,
            base,
            surface,
            key_id,
            previous: None,
            key: pinned_key(public).map_err(|_| DENIED)?,
            headers,
        })
    }

    /// Permit immutable pre-cutover evidence to drain under the previous pin.
    /// The current registration is the sole publishing key from cutover onward.
    /// This is planned overlap only. Omit the old pin on compromise or revocation.
    ///
    /// # Errors
    /// Rejects ambiguous identities, replaced schedules and invalid intervals or pins.
    pub fn with_previous_witness(
        mut self,
        id: SigningKeyId,
        public: PublicKeyBytes,
        cutover_ms: u64,
        retire_ms: u64,
    ) -> Result<Self, GovernanceError> {
        let key = pinned_key(public).map_err(|_| DENIED)?;
        if self.previous.is_some()
            || id.as_uuid().is_nil()
            || id == self.key_id
            || key == self.key
            || cutover_ms == 0
            || cutover_ms >= retire_ms
        {
            return Err(DENIED);
        }
        self.previous = Some(PreviousWitness {
            id,
            key,
            cutover_ms,
            retire_ms,
        });
        Ok(self)
    }

    fn witness(
        &self,
        receipt: &SignedSurfaceReceipt,
        at: u64,
    ) -> Result<&VerifyingKey, GovernanceError> {
        let observed = receipt.observed_at_unix_ms;
        if observed > at {
            return Err(DENIED);
        }
        if let Some(old) = &self.previous {
            if receipt.key_id == old.id && observed < old.cutover_ms && at < old.retire_ms {
                return Ok(&old.key);
            }
            if observed < old.cutover_ms {
                return Err(DENIED);
            }
        }
        if receipt.key_id != self.key_id {
            return Err(DENIED);
        }
        Ok(&self.key)
    }

    fn endpoint(
        &self,
        credentials: &dyn RequestHeaders,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(Url, http::HeaderMap), GovernanceError> {
        current(dispatch, now()?)?;
        let digest = dispatch.digest()?;
        let mut name = String::with_capacity(64);
        for byte in digest {
            use std::fmt::Write;
            write!(&mut name, "{byte:02x}").map_err(|_| DENIED)?;
        }
        let endpoint = self.base.join(&name).map_err(|_| DENIED)?;
        let mut headers = credentials.headers().map_err(|_| DENIED)?;
        // Credentials may supply identity, but cannot redirect a read, override
        // create-only semantics, or turn readback into partial or cached evidence.
        // Some gateways interpret these before conditional PUT reaches storage.
        for name in [
            "x-http-method-override",
            "x-method-override",
            "x-http-method",
            "x-original-url",
            "x-rewrite-url",
            "x-forwarded-host",
            "x-forwarded-proto",
            "forwarded",
            "connection",
            "trailer",
            "upgrade",
            "proxy-authorization",
            "host",
            "range",
            "content-length",
            "transfer-encoding",
            "if-modified-since",
            "if-unmodified-since",
            "if-match",
            "if-none-match",
            "if-range",
            "content-range",
            "content-encoding",
        ] {
            if headers.contains_key(name) {
                return Err(DENIED);
            }
        }
        for name in [http::header::AUTHORIZATION, http::header::COOKIE] {
            if let Some(value) = headers.get_mut(&name) {
                if value.is_empty() {
                    return Err(DENIED);
                }
                value.set_sensitive(true);
                if headers.get_all(name).iter().count() != 1 {
                    return Err(DENIED);
                }
            }
        }
        headers.insert(
            http::header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-cache, no-store"),
        );
        current(dispatch, now()?)?;
        Ok((endpoint, headers))
    }

    async fn retrieve(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<SignedSurfaceReceipt, GovernanceError> {
        let (endpoint, headers) = self.endpoint(self.headers.as_ref(), dispatch)?;
        let response = self
            .client
            .get(endpoint)
            .headers(headers)
            .send()
            .await
            .map_err(|_| DENIED)?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(DENIED);
        }
        let bytes = read_bounded(response, 16_384).await.map_err(|_| DENIED)?;
        let receipt = aequora_codec::from_json(std::str::from_utf8(&bytes).map_err(|_| DENIED)?)
            .map_err(|_| DENIED)?;
        Ok(receipt)
    }

    /// Publishes an already signed observation with create-only semantics.
    /// Use a provider-only writer credential. The authority lookup role needs GET only.
    /// After an ambiguous outcome, repeat the lookup with the same dispatch.
    ///
    /// # Errors
    /// Requires a current signed statement, a conditional create or existing
    /// record, and independent readback of the same provider evidence.
    pub async fn publish_once(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        receipt: &SignedSurfaceReceipt,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        self.publish_with_writer(dispatch, receipt, self.headers.as_ref())
            .await
    }

    /// Use a single-call create credential for PUT. GET, reconciliation and
    /// readback always use this registration's lookup identity. Install only
    /// lookup credentials on the authority and authorize conditional creation
    /// at the provider independently. The writer credential is never retained.
    ///
    /// # Errors
    /// Fails on invalid input, denied publication, missing readback, a changed
    /// receipt or a lease that expires during the round trip.
    pub async fn publish_with_writer(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        receipt: &SignedSurfaceReceipt,
        writer: &dyn RequestHeaders,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        self.verify(receipt.clone(), dispatch, now()?)?;
        if receipt.key_id != self.key_id {
            // A retired issuer can only reconcile its own exact, existing statement.
            let stored = self.retrieve(dispatch).await?;
            if stored.digest()? != receipt.digest()? {
                return Err(DENIED);
            }
            return self.verify(stored, dispatch, now()?);
        }
        let (url, mut headers) = self.endpoint(writer, dispatch)?;
        let payload = aequora_codec::to_json(receipt).map_err(|_| DENIED)?;
        if payload.len() > 16_384 {
            return Err(DENIED);
        }
        headers.insert(
            http::header::IF_NONE_MATCH,
            http::HeaderValue::from_static("*"),
        );
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        let response = self
            .client
            .put(url)
            .headers(headers)
            .body(payload)
            .send()
            .await
            .map_err(|_| DENIED)?;
        if !matches!(
            response.status(),
            reqwest::StatusCode::CREATED | reqwest::StatusCode::PRECONDITION_FAILED
        ) {
            return Err(DENIED);
        }
        drop(response);
        let stored = self.retrieve(dispatch).await?;
        if stored.removal != receipt.removal {
            return Err(DENIED);
        }
        self.verify(stored, dispatch, now()?)
    }

    fn verify(
        &self,
        receipt: SignedSurfaceReceipt,
        dispatch: &ExternalGovernanceDispatch,
        now: u64,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        let witness = self.witness(&receipt, now)?;
        current(dispatch, receipt.observed_at_unix_ms)?;
        current(dispatch, now)?;
        receipt.removal.verify_against(dispatch, self.surface)?;
        let digest = receipt.digest()?;
        let signature = Signature::from_slice(&receipt.signature.0).map_err(|_| DENIED)?;
        witness
            .verify_strict(&digest, &signature)
            .map_err(|_| DENIED)?;
        // Carry the signed statement identity into the existing closed-inventory
        // digest. The immutable original is retained in the provider's ledger.
        let mut result = receipt.removal;
        result.evidence.verification_digest = digest;
        Ok(result)
    }
}

#[async_trait]
impl IncidentSurfaceRemovalVerifier for SignedRetentionSurface {
    async fn verify_surface_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: StorageSurfaceId,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        if surface != self.surface {
            return Err(DENIED);
        }
        let statement = self.retrieve(dispatch).await?;
        self.verify(statement, dispatch, now()?)
    }
}

/// Builds the closed inventory using a different pinned witness for each
/// registered surface. Key aliases must not collapse independent trust roots.
///
/// # Errors
/// Fails on missing, duplicate or unexpected registrations and reused pins.
pub fn signed_inventory(
    required: &std::collections::BTreeSet<StorageSurfaceId>,
    registrations: impl IntoIterator<Item = SignedRetentionSurface>,
) -> Result<aequora_authority::governance::IncidentRetentionInventory, GovernanceError> {
    let mut keys = std::collections::BTreeSet::new();
    let mut ids = std::collections::BTreeSet::new();
    let mut origins = std::collections::BTreeSet::new();
    let mut providers = Vec::new();
    for surface in registrations {
        if !required.contains(&surface.surface)
            || !origins.insert(surface.base.origin().ascii_serialization())
            || !ids.insert(surface.key_id)
            || !keys.insert(surface.key.to_bytes())
            || providers.len() >= 256
        {
            return Err(DENIED);
        }
        if let Some(old) = &surface.previous
            && (!ids.insert(old.id) || !keys.insert(old.key.to_bytes()))
        {
            return Err(DENIED);
        }
        let surface_id = surface.surface;
        let verifier: Arc<dyn IncidentSurfaceRemovalVerifier> = Arc::new(surface);
        providers.push((surface_id, verifier));
    }
    aequora_authority::governance::IncidentRetentionInventory::new(required, providers)
}

#[cfg(test)]
mod tests;
