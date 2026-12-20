//! HTTPS OAuth token introspection with explicit issuer, audience and device binding.
use crate::{RequestHeaders, read_bounded};
use aequora_authority::executor::{
    BoundCredentialError, ExternalIdentityAssertion, ExternalIdentityKey, ExternalIdentityProvider,
};
use async_trait::async_trait;
use reqwest::{Client, ClientBuilder, Url, redirect};
use serde::Deserialize;
use std::sync::Arc;

/// Trusted introspection endpoint. The provider must authenticate the external
/// token and include an issuer, subject, audience, expiry and signed/device-bound
/// `aequora_binding` claim in the authenticated introspection response.
pub struct HttpIdentityIntrospector {
    client: Client,
    endpoint: Url,
    issuer: String,
    audience: String,
    headers: Arc<dyn RequestHeaders>,
    max_token_bytes: usize,
    max_response_bytes: usize,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Audience {
    One(String),
    Many(Vec<String>),
}
impl Audience {
    fn contains(&self, audience: &str) -> bool {
        match self {
            Self::One(value) => value == audience,
            Self::Many(values) => values.iter().any(|value| value == audience),
        }
    }
}
#[derive(Deserialize)]
struct IntrospectionClaims {
    active: bool,
    iss: Option<String>,
    sub: Option<String>,
    aud: Option<Audience>,
    exp: Option<u64>,
    aequora_binding: Option<String>,
}
impl IntrospectionClaims {
    fn verify(
        self,
        issuer: &str,
        audience: &str,
        now_ms: u64,
    ) -> Result<ExternalIdentityAssertion, BoundCredentialError> {
        if !self.active
            || self.iss.as_deref() != Some(issuer)
            || !self
                .aud
                .as_ref()
                .is_some_and(|value| value.contains(audience))
        {
            return Err(BoundCredentialError::Invalid);
        }
        let expires_at_unix_ms = self
            .exp
            .and_then(|value| value.checked_mul(1000))
            .ok_or(BoundCredentialError::Invalid)?;
        if expires_at_unix_ms <= now_ms {
            return Err(BoundCredentialError::Expired);
        }
        let key = ExternalIdentityKey {
            issuer: issuer.into(),
            subject: self.sub.ok_or(BoundCredentialError::Invalid)?,
            audience: audience.into(),
            binding: self.aequora_binding.ok_or(BoundCredentialError::Invalid)?,
        };
        key.digest()?;
        Ok(ExternalIdentityAssertion {
            key,
            expires_at_unix_ms,
        })
    }
}

impl HttpIdentityIntrospector {
    /// Creates an explicit authenticated HTTPS introspection client. Redirects are disabled.
    ///
    /// # Errors
    /// Rejects invalid configuration, endpoints and client creation failures.
    pub fn new(
        client: ClientBuilder,
        endpoint: Url,
        issuer: String,
        audience: String,
        headers: Arc<dyn RequestHeaders>,
        limits: (usize, usize),
    ) -> Result<Self, BoundCredentialError> {
        let (max_token_bytes, max_response_bytes) = limits;
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
            || issuer.trim().is_empty()
            || audience.trim().is_empty()
            || issuer.len() > 512
            || audience.len() > 512
            || max_token_bytes == 0
            || max_response_bytes == 0
        {
            return Err(BoundCredentialError::Invalid);
        }
        let client = client
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|_| BoundCredentialError::Unavailable)?;
        Ok(Self {
            client,
            endpoint,
            issuer,
            audience,
            headers,
            max_token_bytes,
            max_response_bytes,
        })
    }
}
#[async_trait]
impl ExternalIdentityProvider for HttpIdentityIntrospector {
    async fn verify_external_bearer(
        &self,
        bearer: &str,
    ) -> Result<ExternalIdentityAssertion, BoundCredentialError> {
        if bearer.is_empty() || bearer.len() > self.max_token_bytes {
            return Err(BoundCredentialError::Invalid);
        }
        let headers = self
            .headers
            .headers()
            .map_err(|_| BoundCredentialError::Unavailable)?;
        let response = self
            .client
            .post(self.endpoint.clone())
            .headers(headers)
            .form(&[("token", bearer), ("token_type_hint", "access_token")])
            .send()
            .await
            .map_err(|_| BoundCredentialError::Unavailable)?;
        if !response.status().is_success() {
            return Err(BoundCredentialError::Unavailable);
        }
        let body = read_bounded(response, self.max_response_bytes)
            .await
            .map_err(|_| BoundCredentialError::Unavailable)?;
        let claims: IntrospectionClaims = aequora_codec::from_json(
            std::str::from_utf8(&body).map_err(|_| BoundCredentialError::Invalid)?,
        )
        .map_err(|_| BoundCredentialError::Invalid)?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|value| u64::try_from(value.as_millis()).ok())
            .ok_or(BoundCredentialError::Unavailable)?;
        claims.verify(&self.issuer, &self.audience, now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn claims() -> IntrospectionClaims {
        IntrospectionClaims {
            active: true,
            iss: Some("https://issuer.example".into()),
            sub: Some("user".into()),
            aud: Some(Audience::Many(vec!["aequora".into()])),
            exp: Some(30),
            aequora_binding: Some("device".into()),
        }
    }
    #[test]
    fn introspection_rejects_wrong_issuer_audience_expiry_and_binding() {
        let issuer = "https://issuer.example";
        assert!(claims().verify(issuer, "aequora", 10).is_ok());
        assert!(
            claims()
                .verify("https://wrong.example", "aequora", 10)
                .is_err()
        );
        assert!(claims().verify(issuer, "wrong", 10).is_err());
        assert!(claims().verify(issuer, "aequora", 30_000).is_err());
        let mut inactive = claims();
        inactive.active = false;
        assert!(inactive.verify(issuer, "aequora", 10).is_err());
        let mut missing = claims();
        missing.aequora_binding = None;
        assert!(missing.verify(issuer, "aequora", 10).is_err());
    }
}
