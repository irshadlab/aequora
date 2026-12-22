//! Authenticated HTTPS transport for explicitly registered remote metadata collectors.
use crate::{RequestHeaders, read_bounded};
use aequora_diagnostics::{
    DiagnosticError, DiagnosticProvider, DiagnosticRequest, DiagnosticSection, DiagnosticSectionId,
    RemoteDiagnosticRequest, RemoteDiagnosticResponse,
};
use async_trait::async_trait;
use http::{HeaderValue, header::CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, Url, redirect};
use std::{sync::Arc, time::Duration};

pub struct HttpDiagnosticGateway {
    client: Client,
    endpoint: Url,
    headers: Arc<dyn RequestHeaders>,
    limits: (usize, usize),
}
impl HttpDiagnosticGateway {
    /// # Errors
    /// Rejects unsafe URLs, timeouts and resource limits.
    pub fn new(
        client: ClientBuilder,
        endpoint: &Url,
        headers: Arc<dyn RequestHeaders>,
        limits: (usize, usize),
        timeout: Duration,
    ) -> Result<Self, DiagnosticError> {
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
            || endpoint.query().is_some()
            || limits.0 == 0
            || limits.1 == 0
            || timeout.is_zero()
        {
            return Err(DiagnosticError::InvalidLimits);
        }
        let endpoint = endpoint
            .join("/diagnostics/v1/collect-section")
            .map_err(|_| DiagnosticError::InvalidLimits)?;
        let client = client
            .redirect(redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|_| unavailable())?;
        Ok(Self {
            client,
            endpoint,
            headers,
            limits,
        })
    }
}
fn unavailable() -> DiagnosticError {
    DiagnosticError::Provider("remote diagnostic collector unavailable".into())
}
#[async_trait]
impl DiagnosticProvider for HttpDiagnosticGateway {
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        let query = RemoteDiagnosticRequest {
            request: request.clone(),
            section,
        };
        query.verify()?;
        let body = aequora_codec::to_json(&query).map_err(|_| unavailable())?;
        if body.len() > self.limits.0 {
            return Err(DiagnosticError::LimitExceeded("remote diagnostic request"));
        }
        let mut headers = self.headers.headers().map_err(|_| unavailable())?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let response = self
            .client
            .post(self.endpoint.clone())
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| unavailable())?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                != Some("application/json")
        {
            return Err(unavailable());
        }
        let max_bytes = self
            .limits
            .1
            .min(usize::try_from(request.policy.max_bytes).unwrap_or(usize::MAX));
        let bytes = read_bounded(response, max_bytes)
            .await
            .map_err(|_| unavailable())?;
        let response: RemoteDiagnosticResponse =
            aequora_codec::from_json(std::str::from_utf8(&bytes).map_err(|_| unavailable())?)
                .map_err(|_| unavailable())?;
        response.verify_against(&query)?;
        Ok(response.evidence)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_diagnostics::{DiagnosticPolicy, DiagnosticSelector, IncidentId};
    use aequora_types::{OperationId, TenantId};
    #[tokio::test]
    async fn remote_collector_rejects_unsafe_endpoint_and_unbounded_query_before_network()
    -> Result<(), Box<dyn std::error::Error>> {
        let headers = Arc::new(crate::NoRequestHeaders);
        for endpoint in [
            "http://example.test",
            "https://user:password@example.test",
            "https://example.test?query=1",
        ] {
            assert!(
                HttpDiagnosticGateway::new(
                    Client::builder(),
                    &Url::parse(endpoint)?,
                    headers.clone(),
                    (8192, 8192),
                    Duration::from_secs(1)
                )
                .is_err()
            );
        }
        let gateway = HttpDiagnosticGateway::new(
            Client::builder(),
            &Url::parse("https://example.test")?,
            headers,
            (1, 8192),
            Duration::from_secs(1),
        )?;
        let request = DiagnosticRequest {
            tenant_id: TenantId::new(),
            incident_id: IncidentId::new(),
            selectors: vec![DiagnosticSelector::Operation(OperationId::new())],
            requested_sections: [DiagnosticSectionId::Trace].into(),
            boundary: None,
            policy: DiagnosticPolicy::support_minimal(),
        };
        assert!(matches!(
            gateway
                .diagnostics(&request, DiagnosticSectionId::Trace)
                .await,
            Err(DiagnosticError::LimitExceeded(_))
        ));
        assert!(
            gateway
                .diagnostics(&request, DiagnosticSectionId::Logs)
                .await
                .is_err()
        );
        Ok(())
    }
}
