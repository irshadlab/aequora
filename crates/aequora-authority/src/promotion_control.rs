//! Portable contracts for independently authenticated promotion control planes.
use crate::{AuthorityPromotionPlan, AuthorityState, PromotionOutcome, RecoveryVerification};
use aequora_types::{AuthorityEpoch, OperationId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Host-approved promotion input. Replay requires the original operation ID, baseline and plan.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PromotionApproval {
    pub operation_id: OperationId,
    pub expected_witness_epoch: AuthorityEpoch,
    pub plan: AuthorityPromotionPlan,
}

/// Proof of physical fencing for the exact previous writer.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PhysicalFenceReceipt {
    pub operation_id: OperationId,
    pub previous: AuthorityState,
    pub evidence_digest: [u8; 32],
}

/// Proof of a monotonic traffic route to the exact activated authority.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrafficSwitchReceipt {
    pub operation_id: OperationId,
    pub serving: AuthorityState,
    pub evidence_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TrafficSwitchRequest {
    pub operation_id: OperationId,
    pub serving: AuthorityState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CandidateVerificationReceipt {
    pub candidate: PromotionOutcome,
    pub verification: RecoveryVerification,
    pub evidence_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum PromotionControlError {
    #[error("promotion control provider unavailable or response ambiguous")]
    Unavailable,
    #[error("promotion control receipt does not establish the requested postcondition")]
    Unverified,
}

/// The control provider authenticates the approval, fences actual infrastructure, and
/// enforces monotonic routing and idempotent replay even after a response is lost.
#[async_trait]
pub trait PromotionControlProvider: Send + Sync {
    async fn fence_previous_writer(
        &self,
        approval: PromotionApproval,
    ) -> Result<PhysicalFenceReceipt, PromotionControlError>;
    async fn verify_candidate(
        &self,
        candidate: PromotionOutcome,
    ) -> Result<CandidateVerificationReceipt, PromotionControlError>;
    async fn switch_traffic(
        &self,
        request: TrafficSwitchRequest,
    ) -> Result<TrafficSwitchReceipt, PromotionControlError>;
}
