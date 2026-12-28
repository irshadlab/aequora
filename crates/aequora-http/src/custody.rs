//! Opt-in HTTPS custody adapters. The host pins immutable versions and provider identities.
//! No signing secret, root credential or destructive retention API belongs here.

pub mod retention;

use crate::{RequestHeaders, read_bounded};
use aequora_security::crypto::{
    KeyProvider, KeyPurpose, PublicKeyBytes, SignatureBytes, SigningError, SigningKeyId,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ed25519_dalek::{Signature, VerifyingKey};
use http::{HeaderMap, HeaderValue, header::CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, StatusCode, Url, redirect};
use serde::{Deserialize, Serialize};
use std::{num::NonZeroU32, sync::Arc, time::Duration};

/// Binds one immutable application key identity to an approved Ed25519 Transit key.
pub struct TransitSigner {
    key_id: SigningKeyId,
    purpose: KeyPurpose,
    transit: TransitEndpoint,
}

struct TransitEndpoint {
    client: Client,
    url: Url,
    credentials: Arc<dyn RequestHeaders>,
    version: NonZeroU32,
    public: VerifyingKey,
}

#[derive(Serialize)]
struct SignInput {
    key_version: u32,
    input: String,
}

#[derive(Deserialize)]
struct SignReply {
    data: SignedOutput,
}

#[derive(Deserialize)]
struct TransitFailure {
    errors: Vec<String>,
}

// OpenBao 2.6 returns HTTP 500 for a Transit signing version below the
// configured floor. Keep actual service outages distinct from that refusal.
fn signing_failure(body: &[u8]) -> SigningError {
    let unavailable = SigningError::ProviderUnavailable;
    let Ok(text) = std::str::from_utf8(body) else {
        return unavailable;
    };
    let Ok(error) = aequora_codec::from_json::<TransitFailure>(text) else {
        return unavailable;
    };
    let [reason] = error.errors.as_slice() else {
        return unavailable;
    };
    let reason = reason
        .trim()
        .strip_prefix("1 error occurred:")
        .unwrap_or(reason)
        .trim();
    let reason = reason.strip_prefix('*').unwrap_or(reason).trim();
    if reason == "requested version for signing is less than the minimum encryption key version" {
        SigningError::ProviderDenied
    } else {
        unavailable
    }
}

#[derive(Deserialize)]
struct SignedOutput {
    signature: String,
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn client(builder: ClientBuilder) -> Result<Client, SigningError> {
    builder
        .https_only(true)
        .redirect(redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|_| SigningError::ProviderUnavailable)
}

fn origin(url: &Url) -> bool {
    url.scheme() == "https"
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none()
        && url.path() == "/"
}

fn pinned_key(public: PublicKeyBytes) -> Result<VerifyingKey, SigningError> {
    let key = VerifyingKey::from_bytes(&public.0).map_err(|_| SigningError::ProviderDenied)?;
    if key.is_weak() {
        return Err(SigningError::ProviderDenied);
    }
    Ok(key)
}

/// Immutable per-version routing from the reviewed application registry.
/// Construct a new binding for each rotation. Public keys never come from a signing reply.
#[derive(Clone, Copy, Debug)]
pub struct TransitBinding {
    /// Identity of the pinned registry entry.
    pub key_id: SigningKeyId,
    /// Allowed signing domain.
    pub purpose: KeyPurpose,
    /// Transit version. Zero (the moving default) cannot be selected.
    pub version: NonZeroU32,
    /// Raw Ed25519 key distributed through the trusted registry.
    pub public: PublicKeyBytes,
}

impl TransitSigner {
    /// Uses a trusted TLS builder and an origin dedicated to the Transit service.
    /// Credentials are fetched once per attempt. The public key comes from the host registry.
    ///
    /// # Errors
    /// Rejects unsafe routing, nil identities, invalid pins and non-signing key purposes.
    pub fn new(
        tls: ClientBuilder,
        endpoint: &Url,
        credentials: Arc<dyn RequestHeaders>,
        name: &str,
        binding: TransitBinding,
    ) -> Result<Self, SigningError> {
        let TransitBinding {
            key_id,
            purpose,
            version,
            public,
        } = binding;
        if key_id.as_uuid().is_nil() {
            return Err(SigningError::ProviderDenied);
        }
        if !matches!(
            purpose,
            KeyPurpose::ServerArtifactSigning
                | KeyPurpose::AuditCheckpointSigning
                | KeyPurpose::RegistrySigning
                | KeyPurpose::ReleaseArtifactSigning
                | KeyPurpose::ReleaseManifestSigning
                | KeyPurpose::UpdateMetadataSigning
                | KeyPurpose::ContainerSigning
                | KeyPurpose::GitTagSigning
        ) {
            return Err(SigningError::PurposeMismatch);
        }
        if name.starts_with("host-approval-") {
            return Err(SigningError::ProviderDenied);
        }
        let transit = TransitEndpoint::connect(tls, endpoint, credentials, name, version, public)?;
        Ok(Self {
            key_id,
            purpose,
            transit,
        })
    }
}

impl TransitEndpoint {
    fn connect(
        tls: ClientBuilder,
        endpoint: &Url,
        credentials: Arc<dyn RequestHeaders>,
        name: &str,
        version: NonZeroU32,
        public: PublicKeyBytes,
    ) -> Result<Self, SigningError> {
        if !origin(endpoint) || !valid_name(name) {
            return Err(SigningError::ProviderDenied);
        }
        let url = endpoint
            .join(&format!("v1/transit/sign/{name}"))
            .map_err(|_| SigningError::ProviderDenied)?;
        Ok(Self {
            client: client(tls)?,
            url,
            credentials,
            version,
            public: pinned_key(public)?,
        })
    }

    fn headers(&self) -> Result<HeaderMap, SigningError> {
        let supplied = self
            .credentials
            .headers()
            .map_err(|_| SigningError::ProviderUnavailable)?;
        let mut headers = HeaderMap::new();
        for name in ["x-vault-token", "x-vault-namespace"] {
            let mut values = supplied.get_all(name).iter();
            if let Some(value) = values.next() {
                if value.is_empty() || values.next().is_some() {
                    return Err(SigningError::ProviderDenied);
                }
                let mut value = value.clone();
                value.set_sensitive(true);
                headers.insert(name, value);
            }
        }
        if !headers.contains_key("x-vault-token") {
            return Err(SigningError::ProviderDenied);
        }
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(headers)
    }

    fn decode(&self, body: &[u8], digest: &[u8]) -> Result<SignatureBytes, SigningError> {
        let invalid = SigningError::ProviderDenied;
        let reply: SignReply =
            aequora_codec::from_json(std::str::from_utf8(body).map_err(|_| invalid.clone())?)
                .map_err(|_| invalid.clone())?;
        let prefix = format!("vault:v{}:", self.version);
        let raw = reply
            .data
            .signature
            .strip_prefix(&prefix)
            .ok_or_else(|| invalid.clone())?;
        let mut bytes = [0u8; 64];
        let length = STANDARD
            .decode_slice(raw, &mut bytes)
            .map_err(|_| invalid.clone())?;
        if length != 64 {
            return Err(invalid);
        }
        self.public
            .verify_strict(digest, &Signature::from_bytes(&bytes))
            .map_err(|_| invalid)?;
        Ok(SignatureBytes(bytes.to_vec()))
    }
    async fn sign_message(&self, input: &[u8]) -> Result<SignatureBytes, SigningError> {
        let body = aequora_codec::to_json(&SignInput {
            key_version: self.version.get(),
            input: STANDARD.encode(input),
        })
        .map_err(|_| SigningError::CanonicalEncoding)?;
        let response = self
            .client
            .post(self.url.clone())
            .headers(self.headers()?)
            .body(body)
            .send()
            .await
            .map_err(|_| SigningError::ProviderUnavailable)?;
        match response.status() {
            StatusCode::OK => {}
            StatusCode::INTERNAL_SERVER_ERROR => {
                let bytes = read_bounded(response, 4096)
                    .await
                    .map_err(|_| SigningError::ProviderUnavailable)?;
                return Err(signing_failure(&bytes));
            }
            StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED => {
                return Err(SigningError::ProviderDenied);
            }
            _ => return Err(SigningError::ProviderUnavailable),
        }
        let bytes = read_bounded(response, 16_384)
            .await
            .map_err(|_| SigningError::ProviderUnavailable)?;
        self.decode(&bytes, input)
    }
}

#[async_trait]
impl KeyProvider for TransitSigner {
    async fn sign(
        &self,
        purpose: KeyPurpose,
        key_id: SigningKeyId,
        digest: [u8; 32],
    ) -> Result<SignatureBytes, SigningError> {
        if self.key_id != key_id {
            return Err(SigningError::KeyUnknown);
        }
        if self.purpose != purpose {
            return Err(SigningError::PurposeMismatch);
        }
        self.transit.sign_message(&digest).await
    }

    async fn public_key(&self, key_id: SigningKeyId) -> Result<PublicKeyBytes, SigningError> {
        if key_id != self.key_id {
            return Err(SigningError::KeyUnknown);
        }
        Ok(PublicKeyBytes(self.transit.public.to_bytes()))
    }
}

/// Independent host-review signer. Its remote key namespace is separate
/// from that of digests signed through the application key registry.
pub struct TransitApprover {
    role: &'static str,
    transit: TransitEndpoint,
}

impl TransitApprover {
    /// Routes to exactly one dedicated, role-specific approver key.
    ///
    /// # Errors
    /// Returns a denial for an unknown role, unsafe endpoint or invalid pin.
    pub fn new(
        builder: ClientBuilder,
        endpoint: &Url,
        credentials: Arc<dyn RequestHeaders>,
        role: &str,
        version: NonZeroU32,
        public: PublicKeyBytes,
    ) -> Result<Self, SigningError> {
        let role = match role {
            "attendance-review" => "attendance-review",
            "task-review" => "task-review",
            "collector" => "collector",
            "integrity-worker" => "integrity-worker",
            _ => return Err(SigningError::ProviderDenied),
        };
        let transit = TransitEndpoint::connect(
            builder,
            endpoint,
            credentials,
            &format!("host-approval-{role}"),
            version,
            public,
        )?;
        Ok(Self { role, transit })
    }

    /// Compares every byte of the role request to separately reviewed policy.
    /// The reviewer supplies the authority-prefixed route, period and input digest.
    /// # Errors
    /// No signature is returned for an ambiguous, unrelated or inactive approval.
    pub async fn approve(
        &self,
        request: &[u8],
        route: &str,
        issued: u64,
        until: u64,
        input_digest: [u8; 32],
    ) -> Result<SignatureBytes, SigningError> {
        let expected = self.expected(route, issued, until, &input_digest)?;
        if expected.as_bytes() != request {
            return Err(SigningError::ProviderDenied);
        }
        Self::active(issued, until)?;
        let signature = self.transit.sign_message(request).await?;
        Self::active(issued, until)?;
        Ok(signature)
    }

    fn active(issued: u64, until: u64) -> Result<(), SigningError> {
        let now = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| SigningError::ProviderUnavailable)?
                .as_millis(),
        )
        .map_err(|_| SigningError::ProviderUnavailable)?;
        if now < issued || now >= until {
            return Err(SigningError::KeyNotActive);
        }
        Ok(())
    }

    fn expected(
        &self,
        route: &str,
        issued: u64,
        until: u64,
        digest: &[u8; 32],
    ) -> Result<String, SigningError> {
        let denied = SigningError::ProviderDenied;
        if issued == 0
            || issued >= until
            || until - issued > 86_400_000
            || *digest == [0; 32]
            || route.len() > 512
            || !route.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(denied);
        }
        let (authority, scope) = route.split_once('/').ok_or_else(|| denied.clone())?;
        let id: aequora_types::AuthorityId = authority.parse().map_err(|_| denied.clone())?;
        if id.as_uuid().is_nil() || scope.is_empty() || id.to_string() != authority {
            return Err(denied);
        }
        let mut hash = String::with_capacity(64);
        for byte in digest {
            use std::fmt::Write;
            write!(&mut hash, "{byte:02x}").map_err(|_| SigningError::CanonicalEncoding)?;
        }
        Ok(format!(
            "aequora-host-v1 {} {route} {issued} {until} {hash}\n",
            self.role
        ))
    }
}

#[cfg(test)]
mod tests;
