//! HTTPS gateway for qualified, physically fenced external retention and key custody providers.
use crate::{RequestHeaders, read_bounded};
use aequora_authority::governance::{
    ExternalGovernanceDispatch, ExternalGovernanceProvider, ExternalGovernanceReceipt,
    ExternalGovernanceWork, GovernanceError, IncidentArtifactPreparer, IncidentOtherCopiesEvidence,
    IncidentOtherCopiesVerifier, IncidentSurfaceRemovalEvidence, IncidentSurfaceRemovalRequest,
    IncidentSurfaceRemovalVerifier, PreparedIncidentArtifact, RemoteIncidentPreparation,
    StorageSurfaceId,
};
use async_trait::async_trait;
use http::{HeaderValue, header::CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, Url, redirect};
use std::sync::Arc;

/// The provider must authenticate the caller and enforce the exact live fence
/// at the irreversible effect boundary. This adapter never retries ambiguous effects.
pub struct HttpGovernanceGateway {
    client: Client,
    execute_endpoint: Url,
    lookup_endpoint: Url,
    retention_endpoint: Url,
    surface_endpoint: Url,
    preparation_endpoint: Url,
    headers: Arc<dyn RequestHeaders>,
    limits: (usize, usize),
}
impl HttpGovernanceGateway {
    /// Configures a trusted HTTPS provider endpoint with explicit request/response bounds.
    ///
    /// # Errors
    /// Rejects invalid endpoint or client configuration.
    pub fn new(
        client: ClientBuilder,
        endpoint: &Url,
        headers: Arc<dyn RequestHeaders>,
        limits: (usize, usize),
    ) -> Result<Self, GovernanceError> {
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
            || limits.0 == 0
            || limits.1 == 0
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        let client = client
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        let execute_endpoint = endpoint
            .join("/governance/v1/execute-fenced")
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
        let lookup_endpoint = endpoint
            .join("/governance/v1/lookup-fenced")
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
        let retention_endpoint = endpoint
            .join("/governance/v1/verify-incident-other-copies")
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
        let surface_endpoint = endpoint
            .join("/governance/v1/verify-incident-surface")
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
        let preparation_endpoint = endpoint
            .join("/governance/v1/prepare-incident-artifact")
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
        Ok(Self {
            client,
            execute_endpoint,
            lookup_endpoint,
            retention_endpoint,
            surface_endpoint,
            preparation_endpoint,
            headers,
            limits,
        })
    }
}
impl HttpGovernanceGateway {
    async fn post<Reply: serde::de::DeserializeOwned>(
        &self,
        endpoint: &Url,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Reply, GovernanceError> {
        dispatch.digest()?;
        self.post_payload(endpoint, dispatch).await
    }

    async fn post_payload<Reply: serde::de::DeserializeOwned>(
        &self,
        endpoint: &Url,
        payload: &impl serde::Serialize,
    ) -> Result<Reply, GovernanceError> {
        let body =
            aequora_codec::to_json(payload).map_err(|_| GovernanceError::InvalidPurgePlan)?;
        if body.len() > self.limits.0 {
            return Err(GovernanceError::LimitExceeded);
        }
        let mut headers = self
            .headers
            .headers()
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let response = self
            .client
            .post(endpoint.clone())
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                != Some("application/json")
        {
            return Err(GovernanceError::ExternalEffectUnverified);
        }
        let bytes = read_bounded(response, self.limits.1)
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        aequora_codec::from_json(
            std::str::from_utf8(&bytes).map_err(|_| GovernanceError::ExternalEffectUnverified)?,
        )
        .map_err(|_| GovernanceError::ExternalEffectUnverified)
    }
}
#[async_trait]
impl ExternalGovernanceProvider for HttpGovernanceGateway {
    async fn lookup_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
        let receipt: Option<ExternalGovernanceReceipt> =
            self.post(&self.lookup_endpoint, dispatch).await?;
        if let Some(receipt) = &receipt {
            receipt.verify_against(dispatch)?;
        }
        Ok(receipt)
    }
    async fn execute_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, GovernanceError> {
        let receipt: ExternalGovernanceReceipt =
            self.post(&self.execute_endpoint, dispatch).await?;
        receipt.verify_against(dispatch)?;
        Ok(receipt)
    }
}

/// Reads independently durable external-copy evidence over the private provider plane.
#[async_trait]
impl IncidentOtherCopiesVerifier for HttpGovernanceGateway {
    async fn verify_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<IncidentOtherCopiesEvidence, GovernanceError> {
        if !matches!(
            dispatch.work,
            ExternalGovernanceWork::PurgeIncidentBundle(_)
        ) {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        let evidence: IncidentOtherCopiesEvidence =
            self.post(&self.retention_endpoint, dispatch).await?;
        evidence.verify_against(dispatch)?;
        Ok(evidence)
    }
}

/// Independent per-surface lookup transport. No request is sent for an invalid
/// surface or dispatch; the response must bind both exactly.
#[async_trait]
impl IncidentSurfaceRemovalVerifier for HttpGovernanceGateway {
    async fn verify_surface_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: StorageSurfaceId,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        let request = IncidentSurfaceRemovalRequest {
            dispatch: dispatch.clone(),
            surface,
        };
        request.verify()?;
        let evidence: IncidentSurfaceRemovalEvidence =
            self.post_payload(&self.surface_endpoint, &request).await?;
        evidence.verify_against(dispatch, surface)?;
        Ok(evidence)
    }
}

/// Collects a protected artifact from a separately hosted live-fenced assembler.
#[async_trait]
impl IncidentArtifactPreparer for HttpGovernanceGateway {
    async fn prepare(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<PreparedIncidentArtifact, GovernanceError> {
        if !matches!(
            dispatch.work,
            ExternalGovernanceWork::CreateIncidentBundle(_)
        ) {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        let response: RemoteIncidentPreparation =
            self.post(&self.preparation_endpoint, dispatch).await?;
        response.verify_against(dispatch)?;
        Ok(response.artifact)
    }
}
