//! Secret-free provider dispatch and receipt contract for reviewed external governance.
use super::{
    GovernanceError, GovernanceJobState, KeyDestructionReceipt, KeyDestructionRequest, PurgePlan,
    PurgeVerificationReport,
};
use crate::{admin::AdminOperationId, jobs::JobLease};
use aequora_types::TenantId;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceWork {
    DestroyKey(KeyDestructionRequest),
    Retention(PurgePlan),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExternalGovernanceDispatch {
    pub operation_id: AdminOperationId,
    pub tenant: TenantId,
    pub stage_digest: [u8; 32],
    pub action_digest: [u8; 32],
    pub governance_revision: u64,
    pub lease: JobLease,
    pub work: ExternalGovernanceWork,
}
impl ExternalGovernanceDispatch {
    /// Verifies the exact secret-free reviewed dispatch and computes its canonical digest.
    pub fn digest(&self) -> Result<[u8; 32], GovernanceError> {
        if self.operation_id.as_uuid().is_nil()
            || self.tenant.as_uuid().is_nil()
            || self.stage_digest == [0; 32]
            || self.action_digest == [0; 32]
            || self.governance_revision == 0
            || self.lease.job_id.as_uuid() != self.operation_id.as_uuid()
            || self.lease.worker_id.as_uuid().is_nil()
            || self.lease.expires_at_unix_ms == 0
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        match &self.work {
            ExternalGovernanceWork::DestroyKey(request) if request.tenant_id == self.tenant => {
                request
                    .verify()
                    .map_err(|_| GovernanceError::InvalidPurgePlan)?;
            }
            ExternalGovernanceWork::Retention(plan)
                if plan.tenant_id == self.tenant && plan.may_execute() => {}
            _ => return Err(GovernanceError::InvalidPurgePlan),
        }
        Ok(*blake3::hash(&postcard::to_stdvec(self)?).as_bytes())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceResult {
    DestroyKey(KeyDestructionReceipt),
    Retention(PurgeVerificationReport),
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExternalGovernanceReceipt {
    pub dispatch_digest: [u8; 32],
    pub evidence_digest: [u8; 32],
    pub result: ExternalGovernanceResult,
}
impl ExternalGovernanceReceipt {
    /// Rejects unrelated, partial or unproven provider evidence.
    pub fn verify_against(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(), GovernanceError> {
        if self.dispatch_digest != dispatch.digest()? || self.evidence_digest == [0; 32] {
            return Err(GovernanceError::DigestMismatch);
        }
        match (&dispatch.work, &self.result) {
            (
                ExternalGovernanceWork::DestroyKey(request),
                ExternalGovernanceResult::DestroyKey(receipt),
            ) => receipt
                .verify_against(*request)
                .map_err(|_| GovernanceError::DigestMismatch),
            (
                ExternalGovernanceWork::Retention(plan),
                ExternalGovernanceResult::Retention(report),
            ) if report.purge_id == plan.purge_id
                && report
                    .stores
                    .iter()
                    .all(|store| plan.required_surfaces.contains(&store.surface))
                && report.state(&plan.required_surfaces)? == GovernanceJobState::Completed =>
            {
                Ok(())
            }
            _ => Err(GovernanceError::InvalidPurgePlan),
        }
    }
}

/// Provider owns physical fencing of irreversible effects, including stale/delayed requests.
/// Exact administrative work replay returns durable evidence. A mere dispatch is not sufficient
/// authorization: the provider must atomically check the live governance and worker fence.
#[async_trait]
pub trait ExternalGovernanceProvider: Send + Sync {
    /// Reads receipt evidence for an already committed provider attempt. It must
    /// have no irreversible effect, even if the original attempt never executed.
    async fn lookup_fenced(
        &self,
        _dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
        Err(GovernanceError::ExternalEffectUnverified)
    }
    async fn execute_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, GovernanceError>;
}
