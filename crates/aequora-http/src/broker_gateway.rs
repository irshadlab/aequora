//! Explicit HTTP gateway adapter for a provider implementing durable broker attempt fencing.
use crate::{RequestHeaders, read_bounded};
use aequora_protocol::feed::{
    BrokerNonDeliveryProof, BrokerReceipt, FeedError, FencedBrokerAdapter, FencedBrokerAttempt,
    IntegrationEvent,
};
use async_trait::async_trait;
use http::{HeaderValue, header::CONTENT_TYPE};
use reqwest::{Client, ClientBuilder, Url, redirect};
use std::sync::Arc;

/// Provider gateway routes implement atomic fenced publication and permanent non-delivery
/// fencing. Responses must authenticate the exact attempt and durable receipt. Transport
/// failures remain ambiguous; this adapter never retries publication.
pub struct HttpFencedBrokerGateway {
    client: Client,
    publish: Url,
    fence: Url,
    headers: Arc<dyn RequestHeaders>,
    max_request_bytes: usize,
    max_response_bytes: usize,
}

impl HttpFencedBrokerGateway {
    /// Creates an HTTPS-only, nonredirecting gateway connection with explicit wire bounds.
    ///
    /// # Errors
    /// Rejects invalid URLs, zero limits and client configuration errors.
    pub fn new(
        client: ClientBuilder,
        base: &Url,
        headers: Arc<dyn RequestHeaders>,
        max_request_bytes: usize,
        max_response_bytes: usize,
    ) -> Result<Self, FeedError> {
        if base.scheme() != "https"
            || base.host_str().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || max_request_bytes == 0
            || max_response_bytes == 0
        {
            return Err(FeedError::InvalidRegistration(
                "invalid broker gateway endpoint or limits",
            ));
        }
        let publish = base
            .join("/feed/v1/publish-fenced")
            .map_err(|_| FeedError::InvalidRegistration("invalid broker gateway URL"))?;
        let fence = base
            .join("/feed/v1/fence-non-delivery")
            .map_err(|_| FeedError::InvalidRegistration("invalid broker gateway URL"))?;
        let client = client
            .redirect(redirect::Policy::none())
            .build()
            .map_err(|_| FeedError::StoreUnavailable)?;
        Ok(Self {
            client,
            publish,
            fence,
            headers,
            max_request_bytes,
            max_response_bytes,
        })
    }
    async fn post<Request: serde::Serialize + Sync, Reply: serde::de::DeserializeOwned>(
        &self,
        url: &Url,
        request: &Request,
    ) -> Result<Reply, FeedError> {
        let body =
            aequora_codec::to_json(request).map_err(|_| FeedError::BrokerPublicationNotDurable)?;
        if body.len() > self.max_request_bytes {
            return Err(FeedError::LimitExceeded("broker request"));
        }
        let mut headers = self
            .headers
            .headers()
            .map_err(|_| FeedError::StoreUnavailable)?;
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let response = self
            .client
            .post(url.clone())
            .headers(headers)
            .body(body)
            .send()
            .await
            .map_err(|_| FeedError::BrokerPublicationNotDurable)?;
        if !response.status().is_success()
            || response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                != Some("application/json")
        {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        let data = read_bounded(response, self.max_response_bytes)
            .await
            .map_err(|_| FeedError::BrokerPublicationNotDurable)?;
        aequora_codec::from_json(
            std::str::from_utf8(&data).map_err(|_| FeedError::BrokerPublicationNotDurable)?,
        )
        .map_err(|_| FeedError::BrokerPublicationNotDurable)
    }
}

#[async_trait]
impl FencedBrokerAdapter for HttpFencedBrokerGateway {
    async fn publish_fenced(
        &self,
        attempt: &FencedBrokerAttempt,
        events: &[IntegrationEvent],
    ) -> Result<BrokerReceipt, FeedError> {
        let (echo, receipt): (FencedBrokerAttempt, BrokerReceipt) =
            self.post(&self.publish, &(attempt, events)).await?;
        if echo != *attempt {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        receipt.validate(events)?;
        Ok(receipt)
    }
    async fn fence_non_delivery(
        &self,
        attempt: &FencedBrokerAttempt,
    ) -> Result<BrokerNonDeliveryProof, FeedError> {
        let proof: BrokerNonDeliveryProof = self.post(&self.fence, attempt).await?;
        if proof.attempt != *attempt || proof.evidence_id.trim().is_empty() {
            return Err(FeedError::BrokerPublicationNotDurable);
        }
        Ok(proof)
    }
}
