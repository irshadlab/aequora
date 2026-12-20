//! Bounded HTTPS adapter to an independently authenticated promotion control plane.
use crate::{RequestHeaders, read_bounded};
use aequora_authority::{
    AuthorityRole, AuthorityRuntimeMode, PromotionOutcome,
    promotion_control::{
        CandidateVerificationReceipt, PhysicalFenceReceipt, PromotionApproval,
        PromotionControlError, PromotionControlProvider, TrafficSwitchReceipt,
        TrafficSwitchRequest,
    },
};
use async_trait::async_trait;
use http::{HeaderValue, header::CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, Url, redirect};
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;

/// Remote control plane owns physical fencing and monotonic routing. Each endpoint
/// must replay the same committed receipt for repeated requests, including lost replies.
pub struct HttpPromotionGateway {
    client: Client,
    endpoint: Url,
    headers: Arc<dyn RequestHeaders>,
    limits: (usize, usize),
}
impl HttpPromotionGateway {
    /// Creates an authenticated bounded HTTPS adapter with redirect following disabled.
    ///
    /// # Errors
    /// Rejects unsafe endpoints and invalid request/response bounds.
    pub fn new(
        client: ClientBuilder,
        endpoint: Url,
        headers: Arc<dyn RequestHeaders>,
        limits: (usize, usize),
    ) -> Result<Self, PromotionControlError> {
        if endpoint.scheme() != "https"
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.fragment().is_some()
            || endpoint.query().is_some()
            || limits.0 == 0
            || limits.1 == 0
        {
            return Err(PromotionControlError::Unverified);
        }
        let client = client
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|_| PromotionControlError::Unavailable)?;
        Ok(Self {
            client,
            endpoint,
            headers,
            limits,
        })
    }
    async fn post<T: Serialize, R: DeserializeOwned>(
        &self,
        path: &str,
        request: &T,
    ) -> Result<R, PromotionControlError> {
        let endpoint = self
            .endpoint
            .join(path)
            .map_err(|_| PromotionControlError::Unverified)?;
        let body =
            aequora_codec::to_json(request).map_err(|_| PromotionControlError::Unverified)?;
        if body.len() > self.limits.0 {
            return Err(PromotionControlError::Unverified);
        }
        let mut headers = self
            .headers
            .headers()
            .map_err(|_| PromotionControlError::Unavailable)?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let response = self
            .client
            .post(endpoint)
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| PromotionControlError::Unavailable)?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                != Some("application/json")
        {
            return Err(PromotionControlError::Unavailable);
        }
        let bytes = read_bounded(response, self.limits.1)
            .await
            .map_err(|_| PromotionControlError::Unavailable)?;
        aequora_codec::from_json(
            std::str::from_utf8(&bytes).map_err(|_| PromotionControlError::Unverified)?,
        )
        .map_err(|_| PromotionControlError::Unverified)
    }
}
#[async_trait]
impl PromotionControlProvider for HttpPromotionGateway {
    async fn fence_previous_writer(
        &self,
        approval: PromotionApproval,
    ) -> Result<PhysicalFenceReceipt, PromotionControlError> {
        if approval.operation_id.as_uuid().is_nil()
            || !approval.plan.request.manually_approved
            || approval.plan.evaluate().is_err()
        {
            return Err(PromotionControlError::Unverified);
        }
        let receipt: PhysicalFenceReceipt = self
            .post("/promotion/v1/fence-previous-writer", &approval)
            .await?;
        if receipt.operation_id != approval.operation_id
            || receipt.previous != approval.plan.current
            || receipt.evidence_digest == [0; 32]
        {
            return Err(PromotionControlError::Unverified);
        }
        Ok(receipt)
    }
    async fn verify_candidate(
        &self,
        candidate: PromotionOutcome,
    ) -> Result<CandidateVerificationReceipt, PromotionControlError> {
        let receipt: CandidateVerificationReceipt = self
            .post("/promotion/v1/verify-candidate", &candidate)
            .await?;
        if receipt.candidate != candidate
            || receipt.evidence_digest == [0; 32]
            || !receipt.verification.is_complete()
        {
            return Err(PromotionControlError::Unverified);
        }
        Ok(receipt)
    }
    async fn switch_traffic(
        &self,
        request: TrafficSwitchRequest,
    ) -> Result<TrafficSwitchReceipt, PromotionControlError> {
        if request.operation_id.as_uuid().is_nil()
            || request.serving.role != AuthorityRole::Primary
            || request.serving.runtime_mode != AuthorityRuntimeMode::Serving
        {
            return Err(PromotionControlError::Unverified);
        }
        let receipt: TrafficSwitchReceipt =
            self.post("/promotion/v1/switch-traffic", &request).await?;
        if receipt.operation_id != request.operation_id
            || receipt.serving != request.serving
            || receipt.evidence_digest == [0; 32]
        {
            return Err(PromotionControlError::Unverified);
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_authority::AuthorityState;
    use aequora_types::{AuthorityId, AuthorityInstanceId, OperationId};

    #[tokio::test]
    async fn promotion_gateway_rejects_unsafe_endpoints_and_nonserving_routes()
    -> Result<(), Box<dyn std::error::Error>> {
        for invalid in [
            "http://example.invalid",
            "https://user:secret@example.invalid",
            "https://example.invalid?token=value",
            "https://example.invalid#fragment",
        ] {
            assert!(
                HttpPromotionGateway::new(
                    Client::builder(),
                    Url::parse(invalid)?,
                    Arc::new(crate::NoRequestHeaders),
                    (1024, 1024)
                )
                .is_err()
            );
        }
        let gateway = HttpPromotionGateway::new(
            Client::builder(),
            Url::parse("https://example.invalid")?,
            Arc::new(crate::NoRequestHeaders),
            (1024, 1024),
        )?;
        let state = AuthorityState::new(
            AuthorityId::new(),
            AuthorityInstanceId::new(),
            AuthorityRole::Primary,
            1,
        );
        assert_eq!(
            gateway
                .switch_traffic(TrafficSwitchRequest {
                    operation_id: OperationId::new(),
                    serving: state
                })
                .await,
            Err(PromotionControlError::Unverified)
        );
        Ok(())
    }
}
