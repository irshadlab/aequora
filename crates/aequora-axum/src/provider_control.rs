//! Private control-plane routes matching the HTTPS governance and promotion gateways.
//! The application authenticates each request and the registered provider owns the
//! physical effect fence. This router is independent of the public sync router.
use aequora_authority::{
    AuthorityRole, AuthorityRuntimeMode, PromotionOutcome,
    governance::{
        ExternalGovernanceDispatch, ExternalGovernanceProvider, ExternalGovernanceWork,
        IncidentOtherCopiesVerifier, IncidentSurfaceRemovalRequest, IncidentSurfaceRemovalVerifier,
        LiveIncidentArtifactPreparer, RemoteIncidentPreparation, StorageSurfaceId,
    },
    promotion_control::{PromotionApproval, PromotionControlProvider, TrafficSwitchRequest},
};
use aequora_diagnostics::{
    DefaultDiagnosticSanitizer, DiagnosticProvider, DiagnosticSanitizer, DiagnosticSectionId,
    RemoteDiagnosticRequest, RemoteDiagnosticResponse,
};
use async_trait::async_trait;
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{
        HeaderMap, StatusCode,
        header::{CACHE_CONTROL, CONTENT_TYPE},
    },
    response::{IntoResponse, Response},
    routing::post,
};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};

/// A typed request to authorize against the caller's authenticated control-plane identity.
#[derive(Clone, Copy)]
pub enum ProviderControlRequest<'a> {
    ExecuteGovernance(&'a ExternalGovernanceDispatch),
    LookupGovernance(&'a ExternalGovernanceDispatch),
    VerifyIncidentOtherCopies(&'a ExternalGovernanceDispatch),
    VerifyIncidentSurface(&'a IncidentSurfaceRemovalRequest),
    FenceWriter(&'a PromotionApproval),
    VerifyCandidate(&'a PromotionOutcome),
    SwitchTraffic(&'a TrafficSwitchRequest),
    CollectDiagnostic(&'a RemoteDiagnosticRequest),
    PrepareIncidentArtifact(&'a ExternalGovernanceDispatch),
}

/// Deployment authentication and authorization for the private provider plane.
/// Authorization must bind the caller to the exact operation and requested action.
#[async_trait]
pub trait ProviderControlAuthorizer: Send + Sync {
    async fn authorize(&self, headers: &HeaderMap, request: ProviderControlRequest<'_>) -> bool;
}

/// Dedicated credential verifier for the provider plane. A sync/device bearer
/// is not implicitly a control-plane credential.
#[async_trait]
pub trait ProviderAdminCredentialVerifier: Send + Sync {
    async fn authenticate(
        &self,
        credential: &crate::PresentedCredential,
    ) -> Result<aequora_authority::admin::AdminPrincipal, crate::AuthenticationFailure>;
}

/// Exact operation authorization for authenticated provider service identities.
/// Deployment policy must check the current grant, independent approval and route.
#[async_trait]
pub trait ProviderGrantPolicy: Send + Sync {
    async fn permits(
        &self,
        principal: &aequora_authority::admin::AdminPrincipal,
        request: ProviderControlRequest<'_>,
    ) -> bool;
}

/// Bounded bearer authentication adapter for private control-plane routes.
pub struct BearerProviderControlAuthorizer {
    verifier: Arc<dyn ProviderAdminCredentialVerifier>,
    policy: Arc<dyn ProviderGrantPolicy>,
    max_credential_bytes: usize,
    authentication_timeout: Duration,
}

impl BearerProviderControlAuthorizer {
    /// # Errors
    /// Rejects invalid credential and authentication bounds.
    pub fn new(
        verifier: Arc<dyn ProviderAdminCredentialVerifier>,
        policy: Arc<dyn ProviderGrantPolicy>,
        max_credential_bytes: usize,
        authentication_timeout: Duration,
    ) -> Result<Self, StatusCode> {
        if max_credential_bytes == 0 || authentication_timeout.is_zero() {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(Self {
            verifier,
            policy,
            max_credential_bytes,
            authentication_timeout,
        })
    }
}

#[async_trait]
impl ProviderControlAuthorizer for BearerProviderControlAuthorizer {
    async fn authorize(&self, headers: &HeaderMap, request: ProviderControlRequest<'_>) -> bool {
        let mut values = headers.get_all(axum::http::header::AUTHORIZATION).iter();
        let Some(value) = values
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
        else {
            return false;
        };
        if values.next().is_some()
            || value.is_empty()
            || value.len() > self.max_credential_bytes
            || value.bytes().any(|b| b.is_ascii_whitespace())
        {
            return false;
        }
        let credential = crate::PresentedCredential::new(value);
        let Ok(Ok(principal)) = timeout(
            self.authentication_timeout,
            self.verifier.authenticate(&credential),
        )
        .await
        else {
            return false;
        };
        let Ok(now) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) else {
            return false;
        };
        let Ok(now) = u64::try_from(now.as_millis()) else {
            return false;
        };
        if principal.validate(now).is_err() {
            return false;
        }
        let tenant = match request {
            ProviderControlRequest::ExecuteGovernance(dispatch)
            | ProviderControlRequest::LookupGovernance(dispatch)
            | ProviderControlRequest::VerifyIncidentOtherCopies(dispatch)
            | ProviderControlRequest::PrepareIncidentArtifact(dispatch) => Some(dispatch.tenant),
            ProviderControlRequest::VerifyIncidentSurface(request) => Some(request.dispatch.tenant),
            ProviderControlRequest::CollectDiagnostic(query) => Some(query.request.tenant_id),
            _ => None,
        };
        if principal
            .tenant_scope
            .is_some_and(|scope| Some(scope) != tenant)
        {
            return false;
        }
        timeout(
            self.authentication_timeout,
            self.policy.permits(&principal, request),
        )
        .await
        .unwrap_or(false)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct ProviderControlConfig {
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub max_in_flight: usize,
    pub body_timeout: Duration,
}

#[derive(Clone)]
struct DiagnosticControl {
    tenant: aequora_types::TenantId,
    sections: std::collections::BTreeSet<DiagnosticSectionId>,
    provider: Arc<dyn DiagnosticProvider>,
    collection_timeout: Duration,
    ceiling: aequora_diagnostics::DiagnosticPolicy,
}

#[derive(Clone)]
struct ControlState {
    governance: Option<Arc<dyn ExternalGovernanceProvider>>,
    diagnostic: Option<DiagnosticControl>,
    artifact_preparer: Option<(Arc<dyn LiveIncidentArtifactPreparer>, Duration)>,
    retention: Option<Arc<dyn IncidentOtherCopiesVerifier>>,
    surface: Option<(StorageSurfaceId, Arc<dyn IncidentSurfaceRemovalVerifier>)>,
    promotion: Option<Arc<dyn PromotionControlProvider>>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
    slots: Arc<Semaphore>,
}

impl ControlState {
    fn new(
        config: ProviderControlConfig,
        authorizer: Arc<dyn ProviderControlAuthorizer>,
    ) -> Result<Self, StatusCode> {
        if config.max_request_bytes == 0
            || config.max_response_bytes == 0
            || config.max_in_flight == 0
            || config.max_in_flight > Semaphore::MAX_PERMITS
            || config.body_timeout.is_zero()
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        Ok(Self {
            governance: None,
            diagnostic: None,
            artifact_preparer: None,
            retention: None,
            surface: None,
            promotion: None,
            authorizer,
            config,
            slots: Arc::new(Semaphore::new(config.max_in_flight)),
        })
    }

    async fn read(
        &self,
        request: Request,
    ) -> Result<(HeaderMap, String, OwnedSemaphorePermit), StatusCode> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let (parts, body) = request.into_parts();
        if parts
            .headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            != Some("application/json")
        {
            return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
        }
        let bytes = timeout(
            self.config.body_timeout,
            to_bytes(body, self.config.max_request_bytes),
        )
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
        let text = String::from_utf8(bytes.to_vec()).map_err(|_| StatusCode::BAD_REQUEST)?;
        Ok((parts.headers, text, permit))
    }

    async fn authorize(
        &self,
        headers: &HeaderMap,
        request: ProviderControlRequest<'_>,
    ) -> Result<(), StatusCode> {
        if self.authorizer.authorize(headers, request).await {
            Ok(())
        } else {
            Err(StatusCode::FORBIDDEN)
        }
    }

    fn response(
        &self,
        json: Result<String, aequora_codec::CodecError>,
    ) -> Result<Response, StatusCode> {
        let json = json.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if json.len() > self.config.max_response_bytes {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        Ok((
            [
                (CONTENT_TYPE, "application/json"),
                (CACHE_CONTROL, "no-store"),
            ],
            json,
        )
            .into_response())
    }
}

/// Private bounded metadata collection, restricted to one tenant and an explicit section set.
/// # Errors
/// Rejects missing identities, sections or resource limits.
pub fn diagnostic_control_router(
    tenant: aequora_types::TenantId,
    sections: std::collections::BTreeSet<DiagnosticSectionId>,
    provider: Arc<dyn DiagnosticProvider>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
    collection_timeout: Duration,
    ceiling: aequora_diagnostics::DiagnosticPolicy,
) -> Result<Router, StatusCode> {
    if tenant.as_uuid().is_nil()
        || sections.is_empty()
        || collection_timeout.is_zero()
        || ceiling.validate(true).is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut state = ControlState::new(config, authorizer)?;
    state.diagnostic = Some(DiagnosticControl {
        tenant,
        sections,
        provider,
        collection_timeout,
        ceiling,
    });
    Ok(Router::new()
        .route("/diagnostics/v1/collect-section", post(collect_diagnostic))
        .with_state(state))
}

async fn collect_diagnostic(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let query: RemoteDiagnosticRequest =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    query.verify().map_err(|_| StatusCode::BAD_REQUEST)?;
    let provider = state
        .diagnostic
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    if provider.tenant != query.request.tenant_id || !provider.sections.contains(&query.section) {
        return Err(StatusCode::FORBIDDEN);
    }
    let policy = &query.request.policy;
    let ceiling = &provider.ceiling;
    if policy.max_bytes > ceiling.max_bytes
        || policy.max_records_per_section > ceiling.max_records_per_section
        || policy.max_time_window_ms > ceiling.max_time_window_ms
        || policy.max_files > ceiling.max_files
        || policy.max_archive_depth > ceiling.max_archive_depth
        || (policy.include_logs.is_included() && !ceiling.include_logs.is_included())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(&headers, ProviderControlRequest::CollectDiagnostic(&query))
        .await?;
    let section = timeout(
        provider.collection_timeout,
        provider.provider.diagnostics(&query.request, query.section),
    )
    .await
    .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let evidence = DefaultDiagnosticSanitizer
        .sanitize(section, &query.request.policy)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let response = RemoteDiagnosticResponse {
        query: query.clone(),
        evidence,
    };
    response
        .verify_against(&query)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let json = aequora_codec::to_json(&response).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if json.len() as u64 > query.request.policy.max_bytes {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    state.response(Ok(json))
}

/// Private preparation-only endpoint. The assembler must enforce live dispatch
/// checks; the returned encrypted artifact confers no publication authority.
/// # Errors
/// Rejects invalid request bounds or preparation timeout.
pub fn incident_preparation_control_router(
    preparer: Arc<dyn LiveIncidentArtifactPreparer>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
    preparation_timeout: Duration,
) -> Result<Router, StatusCode> {
    if preparation_timeout.is_zero() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut state = ControlState::new(config, authorizer)?;
    state.artifact_preparer = Some((preparer, preparation_timeout));
    Ok(Router::new()
        .route(
            "/governance/v1/prepare-incident-artifact",
            post(prepare_incident_artifact),
        )
        .with_state(state))
}
async fn prepare_incident_artifact(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let dispatch: ExternalGovernanceDispatch =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let digest = dispatch.digest().map_err(|_| StatusCode::BAD_REQUEST)?;
    if !matches!(
        dispatch.work,
        ExternalGovernanceWork::CreateIncidentBundle(_)
    ) {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(
            &headers,
            ProviderControlRequest::PrepareIncidentArtifact(&dispatch),
        )
        .await?;
    let (preparer, deadline) = state
        .artifact_preparer
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let artifact = timeout(*deadline, preparer.prepare(&dispatch))
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let response = RemoteIncidentPreparation {
        dispatch_digest: digest,
        artifact,
    };
    response
        .verify_against(&dispatch)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    state.response(aequora_codec::to_json(&response))
}

/// Mount only on a deployment-authenticated private HTTPS listener. The registered
/// provider must enforce the live physical fence and durable idempotency.
/// # Errors
/// Rejects invalid bounds.
pub fn governance_control_router(
    provider: Arc<dyn ExternalGovernanceProvider>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
) -> Result<Router, StatusCode> {
    let mut state = ControlState::new(config, authorizer)?;
    state.governance = Some(provider);
    Ok(Router::new()
        .route("/governance/v1/execute-fenced", post(execute_governance))
        .route("/governance/v1/lookup-fenced", post(lookup_governance))
        .with_state(state))
}

/// Private lookup-only retention evidence route. It grants no execution authority.
/// # Errors
/// Rejects invalid request bounds.
pub fn incident_retention_control_router(
    verifier: Arc<dyn IncidentOtherCopiesVerifier>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
) -> Result<Router, StatusCode> {
    let mut state = ControlState::new(config, authorizer)?;
    state.retention = Some(verifier);
    Ok(Router::new()
        .route(
            "/governance/v1/verify-incident-other-copies",
            post(verify_incident_other_copies),
        )
        .with_state(state))
}

async fn verify_incident_other_copies(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let dispatch: ExternalGovernanceDispatch =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    dispatch.digest().map_err(|_| StatusCode::BAD_REQUEST)?;
    if !matches!(
        dispatch.work,
        ExternalGovernanceWork::PurgeIncidentBundle(_)
    ) {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(
            &headers,
            ProviderControlRequest::VerifyIncidentOtherCopies(&dispatch),
        )
        .await?;
    let verifier = state
        .retention
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let evidence = verifier
        .verify_removed(&dispatch)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    evidence
        .verify_against(&dispatch)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    state.response(aequora_codec::to_json(&evidence))
}

/// Private deployment-bound surface lookup. A credential for one provider cannot
/// select another surface through this listener.
/// # Errors
/// Rejects invalid surface identity or request bounds.
pub fn incident_surface_control_router(
    surface: StorageSurfaceId,
    verifier: Arc<dyn IncidentSurfaceRemovalVerifier>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
) -> Result<Router, StatusCode> {
    if surface.get() == 0 {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut state = ControlState::new(config, authorizer)?;
    state.surface = Some((surface, verifier));
    Ok(Router::new()
        .route(
            "/governance/v1/verify-incident-surface",
            post(verify_incident_surface),
        )
        .with_state(state))
}

async fn verify_incident_surface(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let request: IncidentSurfaceRemovalRequest =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    request.verify().map_err(|_| StatusCode::BAD_REQUEST)?;
    let (surface, verifier) = state
        .surface
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    if request.surface != *surface {
        return Err(StatusCode::FORBIDDEN);
    }
    state
        .authorize(
            &headers,
            ProviderControlRequest::VerifyIncidentSurface(&request),
        )
        .await?;
    let evidence = verifier
        .verify_surface_removed(&request.dispatch, *surface)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    evidence
        .verify_against(&request.dispatch, *surface)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    state.response(aequora_codec::to_json(&evidence))
}

/// Mount only on a deployment-authenticated private HTTPS listener. The registered
/// provider must implement actual infrastructure fencing and monotonic traffic routing.
/// # Errors
/// Rejects invalid bounds.
pub fn promotion_control_router(
    provider: Arc<dyn PromotionControlProvider>,
    authorizer: Arc<dyn ProviderControlAuthorizer>,
    config: ProviderControlConfig,
) -> Result<Router, StatusCode> {
    let mut state = ControlState::new(config, authorizer)?;
    state.promotion = Some(provider);
    Ok(Router::new()
        .route("/promotion/v1/fence-previous-writer", post(fence_writer))
        .route("/promotion/v1/verify-candidate", post(verify_candidate))
        .route("/promotion/v1/switch-traffic", post(switch_traffic))
        .with_state(state))
}

async fn execute_governance(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let dispatch: ExternalGovernanceDispatch =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    dispatch.digest().map_err(|_| StatusCode::BAD_REQUEST)?;
    state
        .authorize(
            &headers,
            ProviderControlRequest::ExecuteGovernance(&dispatch),
        )
        .await?;
    let provider = state
        .governance
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let receipt = provider
        .execute_fenced(&dispatch)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    receipt
        .verify_against(&dispatch)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    state.response(aequora_codec::to_json(&receipt))
}

async fn lookup_governance(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let dispatch: ExternalGovernanceDispatch =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    dispatch.digest().map_err(|_| StatusCode::BAD_REQUEST)?;
    state
        .authorize(
            &headers,
            ProviderControlRequest::LookupGovernance(&dispatch),
        )
        .await?;
    let provider = state
        .governance
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let receipt = provider
        .lookup_fenced(&dispatch)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if let Some(receipt) = &receipt {
        receipt
            .verify_against(&dispatch)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    }
    state.response(aequora_codec::to_json(&receipt))
}

async fn fence_writer(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let approval: PromotionApproval =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if approval.operation_id.as_uuid().is_nil()
        || !approval.plan.request.manually_approved
        || approval.plan.evaluate().is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(&headers, ProviderControlRequest::FenceWriter(&approval))
        .await?;
    let provider = state
        .promotion
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let receipt = provider
        .fence_previous_writer(approval)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if receipt.operation_id != approval.operation_id
        || receipt.previous != approval.plan.current
        || receipt.evidence_digest == [0; 32]
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    state.response(aequora_codec::to_json(&receipt))
}

async fn verify_candidate(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let candidate: PromotionOutcome =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if candidate.state.authority_id != candidate.transition.authority_id
        || candidate.state.epoch != candidate.transition.new_epoch
        || candidate.state.fence_token != candidate.transition.fence_token
        || candidate.state.transition_id != candidate.transition.transition_id
        || candidate.state.role != AuthorityRole::Primary
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(
            &headers,
            ProviderControlRequest::VerifyCandidate(&candidate),
        )
        .await?;
    let provider = state
        .promotion
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let receipt = provider
        .verify_candidate(candidate)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if receipt.candidate != candidate
        || receipt.evidence_digest == [0; 32]
        || !receipt.verification.is_complete()
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    state.response(aequora_codec::to_json(&receipt))
}

async fn switch_traffic(
    State(state): State<ControlState>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (headers, body, _permit) = state.read(request).await?;
    let switch: TrafficSwitchRequest =
        aequora_codec::from_json(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    if switch.operation_id.as_uuid().is_nil()
        || switch.serving.role != AuthorityRole::Primary
        || switch.serving.runtime_mode != AuthorityRuntimeMode::Serving
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    state
        .authorize(&headers, ProviderControlRequest::SwitchTraffic(&switch))
        .await?;
    let provider = state
        .promotion
        .as_ref()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let receipt = provider
        .switch_traffic(switch)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if receipt.operation_id != switch.operation_id
        || receipt.serving != switch.serving
        || receipt.evidence_digest == [0; 32]
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    state.response(aequora_codec::to_json(&receipt))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_authority::{
        AuthorityPromotionPlan, AuthorityPromotionPolicy, AuthorityState, PromotionClass,
        PromotionEvidence, PromotionRequest, RecoveryVerification, TransitionReason,
        admin::AdminOperationId,
        governance::{
            ExternalGovernanceReceipt, ExternalGovernanceResult, ExternalGovernanceWork,
            GovernanceError, IncidentBundleCustodyReceipt, IncidentBundleCustodyRequest,
        },
        jobs::{FencingToken, JobLease, WorkerId},
        promotion_control::{
            CandidateVerificationReceipt, PhysicalFenceReceipt, PromotionControlError,
            TrafficSwitchReceipt,
        },
    };
    use aequora_types::{AuthorityId, AuthorityInstanceId, JobId, OperationId, Sequence, TenantId};
    use axum::body::Body;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tower::ServiceExt;

    struct Authorizer;
    #[async_trait]
    impl ProviderControlAuthorizer for Authorizer {
        async fn authorize(&self, headers: &HeaderMap, _: ProviderControlRequest<'_>) -> bool {
            headers
                .get("authorization")
                .is_some_and(|value| value == "Bearer fixture")
        }
    }
    struct ScopedVerifier(aequora_authority::admin::AdminPrincipal);
    #[async_trait]
    impl ProviderAdminCredentialVerifier for ScopedVerifier {
        async fn authenticate(
            &self,
            credential: &crate::PresentedCredential,
        ) -> Result<aequora_authority::admin::AdminPrincipal, crate::AuthenticationFailure>
        {
            if credential.expose_for_authentication() == "fixture" {
                Ok(self.0.clone())
            } else {
                Err(crate::AuthenticationFailure::Invalid)
            }
        }
    }
    struct ExactGrant;
    #[async_trait]
    impl ProviderGrantPolicy for ExactGrant {
        async fn permits(
            &self,
            _: &aequora_authority::admin::AdminPrincipal,
            request: ProviderControlRequest<'_>,
        ) -> bool {
            matches!(request, ProviderControlRequest::LookupGovernance(_))
        }
    }

    struct DiagnosticFixture(AtomicUsize);
    #[async_trait]
    impl DiagnosticProvider for DiagnosticFixture {
        async fn diagnostics(
            &self,
            _: &aequora_diagnostics::DiagnosticRequest,
            id: DiagnosticSectionId,
        ) -> Result<aequora_diagnostics::DiagnosticSection, aequora_diagnostics::DiagnosticError>
        {
            use aequora_diagnostics::{
                ClassifiedValue, DataClassification, DiagnosticRecord, DiagnosticSection,
                DiagnosticValue, EvidenceConfidence,
            };
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(DiagnosticSection {
                id,
                schema_version: 1,
                confidence: EvidenceConfidence::Derived,
                truncated_records: 0,
                records: vec![DiagnosticRecord {
                    kind: "fixture".into(),
                    confidence: EvidenceConfidence::Derived,
                    fields: [(
                        "secret".into(),
                        ClassifiedValue {
                            classification: DataClassification::Secret,
                            value: DiagnosticValue::Text("secret fixture".into()),
                        },
                    )]
                    .into(),
                }],
            })
        }
    }
    #[tokio::test]
    async fn remote_diagnostic_route_binds_tenant_section_policy_and_sanitizes()
    -> Result<(), Box<dyn std::error::Error>> {
        use aequora_diagnostics::{
            DataInclusion, DiagnosticPolicy, DiagnosticRequest, DiagnosticSelector,
            DiagnosticValue, IncidentId,
        };
        let tenant = TenantId::new();
        let provider = Arc::new(DiagnosticFixture(AtomicUsize::new(0)));
        let router = diagnostic_control_router(
            tenant,
            [DiagnosticSectionId::Trace].into(),
            provider.clone(),
            Arc::new(Authorizer),
            config(),
            Duration::from_secs(1),
            DiagnosticPolicy::support_minimal(),
        )
        .map_err(|s| s.to_string())?;
        let query = RemoteDiagnosticRequest {
            request: DiagnosticRequest {
                tenant_id: tenant,
                incident_id: IncidentId::new(),
                selectors: vec![DiagnosticSelector::Operation(OperationId::new())],
                requested_sections: [DiagnosticSectionId::Trace].into(),
                boundary: None,
                policy: DiagnosticPolicy::support_minimal(),
            },
            section: DiagnosticSectionId::Trace,
        };
        let path = "/diagnostics/v1/collect-section";
        assert_eq!(
            post_json(&router, path, aequora_codec::to_json(&query)?, false)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        let mut foreign = query.clone();
        foreign.request.tenant_id = TenantId::new();
        assert_eq!(
            post_json(&router, path, aequora_codec::to_json(&foreign)?, true)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        let mut unsafe_query = query.clone();
        unsafe_query.request.policy.include_payloads = DataInclusion::Included;
        assert_eq!(
            post_json(&router, path, aequora_codec::to_json(&unsafe_query)?, true)
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );
        let mut over_limit = query.clone();
        over_limit.request.policy.max_records_per_section += 1;
        assert_eq!(
            post_json(&router, path, aequora_codec::to_json(&over_limit)?, true)
                .await?
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(provider.0.load(Ordering::SeqCst), 0);
        let response = post_json(&router, path, aequora_codec::to_json(&query)?, true).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let bytes = to_bytes(response.into_body(), 8192).await?;
        let result: RemoteDiagnosticResponse =
            aequora_codec::from_json(std::str::from_utf8(&bytes)?)?;
        result.verify_against(&query)?;
        assert!(result.verify_against(&foreign).is_err());
        assert_eq!(
            result.evidence.records[0].fields["secret"].value,
            DiagnosticValue::Redacted
        );
        assert_eq!(provider.0.load(Ordering::SeqCst), 1);
        Ok(())
    }

    #[derive(Default)]
    struct GovernanceFixture {
        executions: AtomicUsize,
        lookups: AtomicUsize,
        corrupt_receipt: std::sync::atomic::AtomicBool,
    }
    #[async_trait]
    impl ExternalGovernanceProvider for GovernanceFixture {
        async fn execute_fenced(
            &self,
            dispatch: &ExternalGovernanceDispatch,
        ) -> Result<ExternalGovernanceReceipt, GovernanceError> {
            self.executions.fetch_add(1, Ordering::SeqCst);
            let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
                return Err(GovernanceError::InvalidPurgePlan);
            };
            Ok(ExternalGovernanceReceipt {
                dispatch_digest: if self.corrupt_receipt.load(Ordering::SeqCst) {
                    [0; 32]
                } else {
                    dispatch.digest()?
                },
                evidence_digest: [1; 32],
                result: ExternalGovernanceResult::CreateIncidentBundle(Box::new(
                    IncidentBundleCustodyReceipt {
                        tenant_id: request.tenant_id,
                        incident_id: request.incident_id,
                        bundle_id: request.bundle_id,
                        plan_digest: request.plan_digest,
                        object_digest: [2; 32],
                        ciphertext_digest: [3; 32],
                        manifest_digest: [4; 32],
                        recipient_key_digest: request.recipient_key_digest,
                        sanitization_digest: [5; 32],
                        signature_digest: None,
                        ciphertext_bytes: 16,
                        completed_at_unix_ms: 2,
                        expires_at_unix_ms: request.expires_at_unix_ms,
                    },
                )),
            })
        }
        async fn lookup_fenced(
            &self,
            _: &ExternalGovernanceDispatch,
        ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }
    fn config() -> ProviderControlConfig {
        ProviderControlConfig {
            max_request_bytes: 8192,
            max_response_bytes: 8192,
            max_in_flight: 2,
            body_timeout: Duration::from_secs(2),
        }
    }
    async fn post_json(
        router: &Router,
        path: &str,
        payload: String,
        authorized: bool,
    ) -> Result<Response, Box<dyn std::error::Error>> {
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header(CONTENT_TYPE, "application/json")
            .header(
                "authorization",
                if authorized {
                    "Bearer fixture"
                } else {
                    "Bearer denied"
                },
            )
            .body(Body::from(payload))?;
        Ok(router.clone().oneshot(request).await?)
    }
    struct SurfaceFixture {
        calls: AtomicUsize,
        wrong_surface: std::sync::atomic::AtomicBool,
        remaining: std::sync::atomic::AtomicBool,
    }
    #[async_trait]
    impl aequora_authority::governance::IncidentSurfaceRemovalVerifier for SurfaceFixture {
        async fn verify_surface_removed(
            &self,
            dispatch: &ExternalGovernanceDispatch,
            surface: aequora_authority::governance::StorageSurfaceId,
        ) -> Result<aequora_authority::governance::IncidentSurfaceRemovalEvidence, GovernanceError>
        {
            use aequora_authority::governance::{
                IncidentOtherCopiesEvidence, IncidentSurfaceRemovalEvidence, StorageSurfaceId,
            };
            self.calls.fetch_add(1, Ordering::SeqCst);
            let ExternalGovernanceWork::PurgeIncidentBundle(request) = dispatch.work else {
                return Err(GovernanceError::InvalidPurgePlan);
            };
            Ok(IncidentSurfaceRemovalEvidence {
                surface: if self.wrong_surface.load(Ordering::SeqCst) {
                    StorageSurfaceId::new(99)?
                } else {
                    surface
                },
                evidence: IncidentOtherCopiesEvidence {
                    request,
                    dispatch_digest: dispatch.digest()?,
                    remaining_other_registered_copies: u32::from(
                        self.remaining.load(Ordering::SeqCst),
                    ),
                    verification_digest: [7; 32],
                },
            })
        }
    }
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn retention_inventory_and_private_lookup_require_all_exact_surfaces()
    -> Result<(), Box<dyn std::error::Error>> {
        use aequora_authority::governance::{
            IncidentBundlePurgeRequest, IncidentRetentionInventory, IncidentSurfaceRemovalVerifier,
            StorageSurfaceId,
        };
        let operation = AdminOperationId::new();
        let tenant = TenantId::new();
        let dispatch = ExternalGovernanceDispatch {
            operation_id: operation,
            tenant,
            stage_digest: [1; 32],
            action_digest: [2; 32],
            governance_revision: 1,
            lease: JobLease {
                job_id: JobId::from_uuid(operation.as_uuid()),
                worker_id: WorkerId::new(),
                fencing_token: FencingToken::INITIAL,
                expires_at_unix_ms: 100,
            },
            work: ExternalGovernanceWork::PurgeIncidentBundle(IncidentBundlePurgeRequest {
                tenant_id: tenant,
                custody_operation_id: AdminOperationId::new(),
                bundle_id: OperationId::new().as_uuid(),
                object_digest: [3; 32],
                custody_receipt_digest: [4; 32],
                expires_at_unix_ms: 10,
            }),
        };
        let first = StorageSurfaceId::new(1)?;
        let second = StorageSurfaceId::new(2)?;
        let fixture = Arc::new(SurfaceFixture {
            calls: AtomicUsize::new(0),
            wrong_surface: false.into(),
            remaining: false.into(),
        });
        let verifier: Arc<dyn IncidentSurfaceRemovalVerifier> = fixture.clone();
        let required = [first, second].into();
        assert!(IncidentRetentionInventory::new(&required, [(first, verifier.clone())]).is_err());
        assert!(
            IncidentRetentionInventory::new(
                &required,
                [(first, verifier.clone()), (first, verifier.clone())]
            )
            .is_err()
        );
        let inventory = Arc::new(IncidentRetentionInventory::new(
            &required,
            [(second, verifier.clone()), (first, verifier)],
        )?);
        let coverage = inventory.verify_coverage(&dispatch).await?;
        assert_eq!(
            coverage
                .iter()
                .map(|receipt| receipt.surface)
                .collect::<Vec<_>>(),
            vec![first, second]
        );
        let evidence = inventory.verify_removed(&dispatch).await?;
        assert_eq!(inventory.verify_removed(&dispatch).await?, evidence);
        let router = incident_retention_control_router(inventory, Arc::new(Authorizer), config())
            .map_err(|status| status.to_string())?;
        let path = "/governance/v1/verify-incident-other-copies";
        let payload = aequora_codec::to_json(&dispatch)?;
        let calls = fixture.calls.load(Ordering::SeqCst);
        assert_eq!(
            post_json(&router, path, payload.clone(), false)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), calls);
        assert_eq!(
            post_json(&router, path, payload.clone(), true)
                .await?
                .status(),
            StatusCode::OK
        );
        fixture.wrong_surface.store(true, Ordering::SeqCst);
        assert_eq!(
            post_json(&router, path, payload.clone(), true)
                .await?
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        fixture.wrong_surface.store(false, Ordering::SeqCst);
        fixture.remaining.store(true, Ordering::SeqCst);
        assert_eq!(
            post_json(&router, path, payload, true).await?.status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        fixture.remaining.store(false, Ordering::SeqCst);
        let surface_router =
            incident_surface_control_router(first, fixture.clone(), Arc::new(Authorizer), config())
                .map_err(|status| status.to_string())?;
        let path = "/governance/v1/verify-incident-surface";
        let wrong = IncidentSurfaceRemovalRequest {
            dispatch: dispatch.clone(),
            surface: second,
        };
        let calls = fixture.calls.load(Ordering::SeqCst);
        assert_eq!(
            post_json(&surface_router, path, aequora_codec::to_json(&wrong)?, true)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), calls);
        let right = IncidentSurfaceRemovalRequest {
            dispatch,
            surface: first,
        };
        let payload = aequora_codec::to_json(&right)?;
        assert_eq!(
            post_json(&surface_router, path, payload.clone(), false)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(fixture.calls.load(Ordering::SeqCst), calls);
        assert_eq!(
            post_json(&surface_router, path, payload.clone(), true)
                .await?
                .status(),
            StatusCode::OK
        );
        fixture.wrong_surface.store(true, Ordering::SeqCst);
        assert_eq!(
            post_json(&surface_router, path, payload, true)
                .await?
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        Ok(())
    }
    struct PreparationFixture(AtomicUsize);
    #[async_trait]
    impl aequora_authority::governance::IncidentArtifactPreparer for PreparationFixture {
        async fn prepare(
            &self,
            dispatch: &ExternalGovernanceDispatch,
        ) -> Result<aequora_authority::governance::PreparedIncidentArtifact, GovernanceError>
        {
            use aequora_authority::governance::PreparedIncidentArtifact;
            self.0.fetch_add(1, Ordering::SeqCst);
            let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
                return Err(GovernanceError::InvalidPurgePlan);
            };
            let bytes = aequora_codec::encode_artifact_payload(
                &(
                    1_u16,
                    vec![1_u8, 2, 3],
                    [8_u8; 32],
                    "fixture-key",
                    Option::<String>::None,
                    Option::<Vec<u8>>::None,
                ),
                request.max_bytes,
            )
            .map_err(|_| GovernanceError::InvalidPurgePlan)?;
            Ok(PreparedIncidentArtifact {
                request: (**request).clone(),
                bytes,
                manifest_digest: [2; 32],
                sanitization_digest: [3; 32],
            })
        }
    }
    impl LiveIncidentArtifactPreparer for PreparationFixture {}

    async fn verify_preparation_route(
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let source = Arc::new(PreparationFixture(AtomicUsize::new(0)));
        let router = incident_preparation_control_router(
            source.clone(),
            Arc::new(Authorizer),
            config(),
            Duration::from_secs(1),
        )
        .map_err(|s| s.to_string())?;
        let path = "/governance/v1/prepare-incident-artifact";
        let payload = aequora_codec::to_json(dispatch)?;
        assert_eq!(
            post_json(&router, path, payload.clone(), false)
                .await?
                .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(source.0.load(Ordering::SeqCst), 0);
        let response = post_json(&router, path, payload, true).await?;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 8192).await?;
        let prepared: RemoteIncidentPreparation =
            aequora_codec::from_json(std::str::from_utf8(&bytes)?)?;
        prepared.verify_against(dispatch)?;
        let mut unrelated = dispatch.clone();
        unrelated.action_digest = [9; 32];
        assert!(prepared.verify_against(&unrelated).is_err());
        assert_eq!(source.0.load(Ordering::SeqCst), 1);
        Ok(())
    }
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn governance_control_authenticates_bounds_and_separates_lookup_from_execution()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = Arc::new(GovernanceFixture::default());
        let router = governance_control_router(provider.clone(), Arc::new(Authorizer), config())
            .map_err(|status| status.to_string())?;
        let operation = AdminOperationId::new();
        let plan = b"abc".to_vec();
        let tenant = TenantId::new();
        let request = IncidentBundleCustodyRequest {
            tenant_id: tenant,
            incident_id: OperationId::new().as_uuid(),
            bundle_id: OperationId::new().as_uuid(),
            plan_digest: [
                0x64, 0x37, 0xb3, 0xac, 0x38, 0x46, 0x51, 0x33, 0xff, 0xb6, 0x3b, 0x75, 0x27, 0x3a,
                0x8d, 0xb5, 0x48, 0xc5, 0x58, 0x46, 0x5d, 0x79, 0xdb, 0x03, 0xfd, 0x35, 0x9c, 0x6c,
                0xd5, 0xbd, 0x9d, 0x85,
            ],
            plan,
            recipient_key_digest: [7; 32],
            signature_required: false,
            max_bytes: 1024,
            requested_at_unix_ms: 1,
            expires_at_unix_ms: 100,
        };
        let mut dispatch = ExternalGovernanceDispatch {
            operation_id: operation,
            tenant,
            stage_digest: [1; 32],
            action_digest: [2; 32],
            governance_revision: 1,
            lease: JobLease {
                job_id: JobId::from_uuid(operation.as_uuid()),
                worker_id: WorkerId::new(),
                fencing_token: FencingToken::INITIAL,
                expires_at_unix_ms: 100,
            },
            work: ExternalGovernanceWork::CreateIncidentBundle(Box::new(request)),
        };
        verify_preparation_route(&dispatch).await?;
        let payload = aequora_codec::to_json(&dispatch)?;
        assert_eq!(
            post_json(
                &router,
                "/governance/v1/execute-fenced",
                payload.clone(),
                false
            )
            .await?
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_json(
                &router,
                "/governance/v1/execute-fenced",
                "x".repeat(8193),
                true
            )
            .await?
            .status(),
            StatusCode::PAYLOAD_TOO_LARGE
        );
        let lookup = post_json(
            &router,
            "/governance/v1/lookup-fenced",
            payload.clone(),
            true,
        )
        .await?;
        assert_eq!(lookup.status(), StatusCode::OK);
        assert_eq!(to_bytes(lookup.into_body(), 8192).await?, "null");
        assert_eq!(provider.executions.load(Ordering::SeqCst), 0);
        let reply = post_json(&router, "/governance/v1/execute-fenced", payload, true).await?;
        assert_eq!(reply.status(), StatusCode::OK);
        let bytes = to_bytes(reply.into_body(), 8192).await?;
        let receipt: ExternalGovernanceReceipt =
            aequora_codec::from_json(std::str::from_utf8(&bytes)?)?;
        receipt.verify_against(&dispatch)?;
        let now = u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis(),
        )?;
        let principal = aequora_authority::admin::AdminPrincipal {
            principal_id: "fixture-control".into(),
            tenant_scope: Some(tenant),
            permissions: std::collections::BTreeSet::new(),
            assurance: aequora_authority::admin::AssuranceLevel::Mfa,
            authenticated_at_unix_ms: now,
            expires_at_unix_ms: now + 60_000,
            break_glass_session_id: None,
        };
        let bearer = BearerProviderControlAuthorizer::new(
            Arc::new(ScopedVerifier(principal)),
            Arc::new(ExactGrant),
            64,
            Duration::from_secs(1),
        )
        .map_err(|status| status.to_string())?;
        let mut headers = HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fixture"),
        );
        assert!(
            bearer
                .authorize(
                    &headers,
                    ProviderControlRequest::LookupGovernance(&dispatch)
                )
                .await
        );
        assert!(
            !bearer
                .authorize(
                    &headers,
                    ProviderControlRequest::ExecuteGovernance(&dispatch)
                )
                .await
        );
        let mut wrong = dispatch.clone();
        wrong.tenant = TenantId::new();
        assert!(
            !bearer
                .authorize(&headers, ProviderControlRequest::LookupGovernance(&wrong))
                .await
        );
        headers.append(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_static("Bearer fixture"),
        );
        assert!(
            !bearer
                .authorize(
                    &headers,
                    ProviderControlRequest::LookupGovernance(&dispatch)
                )
                .await
        );
        provider.corrupt_receipt.store(true, Ordering::SeqCst);
        let malformed_receipt = post_json(
            &router,
            "/governance/v1/execute-fenced",
            aequora_codec::to_json(&dispatch)?,
            true,
        )
        .await?;
        assert_eq!(malformed_receipt.status(), StatusCode::SERVICE_UNAVAILABLE);
        dispatch.stage_digest = [0; 32];
        assert_eq!(
            post_json(
                &router,
                "/governance/v1/execute-fenced",
                aequora_codec::to_json(&dispatch)?,
                true
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(provider.executions.load(Ordering::SeqCst), 2);
        assert_eq!(provider.lookups.load(Ordering::SeqCst), 1);
        Ok(())
    }

    struct PromotionFixture {
        calls: AtomicUsize,
    }
    #[async_trait]
    impl PromotionControlProvider for PromotionFixture {
        async fn fence_previous_writer(
            &self,
            approval: PromotionApproval,
        ) -> Result<PhysicalFenceReceipt, PromotionControlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(PhysicalFenceReceipt {
                operation_id: approval.operation_id,
                previous: approval.plan.current,
                evidence_digest: [1; 32],
            })
        }
        async fn verify_candidate(
            &self,
            candidate: PromotionOutcome,
        ) -> Result<CandidateVerificationReceipt, PromotionControlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(CandidateVerificationReceipt {
                candidate,
                evidence_digest: [2; 32],
                verification: RecoveryVerification {
                    authority_metadata_valid: true,
                    journal_consistent: true,
                    operation_ledger_consistent: true,
                    audit_chain_valid: true,
                    governance_reconciled: true,
                    scope_metadata_valid: true,
                    snapshot_strategy_ready: true,
                    side_effect_status_known: true,
                    external_epoch_valid: true,
                },
            })
        }
        async fn switch_traffic(
            &self,
            request: TrafficSwitchRequest,
        ) -> Result<TrafficSwitchReceipt, PromotionControlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(TrafficSwitchReceipt {
                operation_id: request.operation_id,
                serving: request.serving,
                evidence_digest: [3; 32],
            })
        }
    }
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn promotion_control_checks_approval_and_serving_route()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = Arc::new(PromotionFixture {
            calls: AtomicUsize::new(0),
        });
        let router = promotion_control_router(provider.clone(), Arc::new(Authorizer), config())
            .map_err(|status| status.to_string())?;
        let current = AuthorityState::new(
            AuthorityId::new(),
            AuthorityInstanceId::new(),
            AuthorityRole::Standby,
            1,
        );
        let mut approval = PromotionApproval {
            operation_id: OperationId::new(),
            expected_witness_epoch: current.epoch,
            plan: AuthorityPromotionPlan {
                current,
                policy: AuthorityPromotionPolicy::default(),
                old_final_sequence: Some(Sequence(0)),
                new_base_sequence: Sequence(0),
                request: PromotionRequest {
                    class: PromotionClass::LosslessContinuation,
                    reason: TransitionReason::StandbyPromotion,
                    allow_data_loss: false,
                    manually_approved: true,
                    new_instance_id: AuthorityInstanceId::new(),
                    created_at_unix_ms: 2,
                    evidence: PromotionEvidence {
                        old_primary_externally_fenced: true,
                        replication_lag: Some(0),
                        journal_continuity: true,
                        operation_ledger_continuity: true,
                        audit_continuity: true,
                        authority_metadata_continuity: true,
                        scope_metadata_continuity: true,
                        snapshot_catalog_consistent: true,
                        governance_reconciled: true,
                        side_effect_status_known: true,
                    },
                },
            },
        };
        let candidate = approval.plan.evaluate()?;
        let mut invalid = candidate;
        invalid.state.authority_id = AuthorityId::new();
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/verify-candidate",
                aequora_codec::to_json(&invalid)?,
                true
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );

        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/fence-previous-writer",
                aequora_codec::to_json(&approval)?,
                true
            )
            .await?
            .status(),
            StatusCode::OK
        );
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/verify-candidate",
                aequora_codec::to_json(&candidate)?,
                true
            )
            .await?
            .status(),
            StatusCode::OK
        );
        let mut switch = TrafficSwitchRequest {
            operation_id: approval.operation_id,
            serving: candidate.state,
        };
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/switch-traffic",
                aequora_codec::to_json(&switch)?,
                true
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );
        switch.serving.runtime_mode = AuthorityRuntimeMode::Serving;
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/switch-traffic",
                aequora_codec::to_json(&switch)?,
                false
            )
            .await?
            .status(),
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/switch-traffic",
                aequora_codec::to_json(&switch)?,
                true
            )
            .await?
            .status(),
            StatusCode::OK
        );
        approval.plan.request.manually_approved = false;
        assert_eq!(
            post_json(
                &router,
                "/promotion/v1/fence-previous-writer",
                aequora_codec::to_json(&approval)?,
                true
            )
            .await?
            .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
        Ok(())
    }
}
