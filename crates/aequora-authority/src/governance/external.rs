//! Secret-free provider dispatch and receipt contract for reviewed external governance.
use super::{
    GovernanceError, GovernanceJobState, KeyDestructionReceipt, KeyDestructionRequest, PurgePlan,
    PurgeVerificationReport,
};
use crate::{admin::AdminOperationId, jobs::JobLease};
use aequora_types::TenantId;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Reviewed signing key transition. The provider must compare the live registry
/// digest and atomically publish the transition while preventing further old-key signing.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyTransition {
    pub tenant_id: TenantId,
    pub previous_key: Uuid,
    pub successor_key: Uuid,
    pub expected_registry_digest: [u8; 32],
    pub requested_at_unix_ms: u64,
    pub revocation: Option<SigningKeyRevocation>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyRevocation {
    pub reason_code: u32,
    pub compromise_time_unix_ms: Option<u64>,
}
impl SigningKeyTransition {
    /// Validates identities and the action-specific compromise metadata.
    ///
    /// # Errors
    /// Returns an error for an invalid transition or inconsistent revocation metadata.
    pub fn verify(self, revoking: bool) -> Result<(), GovernanceError> {
        if self.tenant_id.as_uuid().is_nil()
            || self.previous_key.is_nil()
            || self.successor_key.is_nil()
            || self.previous_key == self.successor_key
            || self.expected_registry_digest == [0; 32]
            || self.requested_at_unix_ms == 0
            || self.revocation.is_some() != revoking
            || self.revocation.is_some_and(|metadata| {
                metadata.reason_code == 0
                    || metadata
                        .compromise_time_unix_ms
                        .is_some_and(|time| time == 0 || time > self.requested_at_unix_ms)
            })
        {
            return Err(GovernanceError::InvalidPurgePlan);
        }
        Ok(())
    }
}

/// Exact provider evidence for rotation or compromise revocation. The predecessor's
/// published public metadata must be retained, and the successor must be active.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SigningKeyTransitionReceipt {
    pub transition: SigningKeyTransition,
    pub published_registry_digest: [u8; 32],
    pub predecessor_metadata_digest: [u8; 32],
    pub successor_public_key_digest: [u8; 32],
    pub completed_at_unix_ms: u64,
}
impl SigningKeyTransitionReceipt {
    fn verify_against(self, request: SigningKeyTransition) -> Result<(), GovernanceError> {
        if self.transition != request
            || self.completed_at_unix_ms < request.requested_at_unix_ms
            || self.published_registry_digest == [0; 32]
            || self.published_registry_digest == request.expected_registry_digest
            || self.predecessor_metadata_digest == [0; 32]
            || self.successor_public_key_digest == [0; 32]
        {
            return Err(GovernanceError::DigestMismatch);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceWork {
    DestroyKey(KeyDestructionRequest),
    Retention(PurgePlan),
    RotateSigningKey(SigningKeyTransition),
    RevokeSigningKey(SigningKeyTransition),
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
            ExternalGovernanceWork::RotateSigningKey(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify(false)?;
            }
            ExternalGovernanceWork::RevokeSigningKey(request)
                if request.tenant_id == self.tenant =>
            {
                request.verify(true)?;
            }
            _ => return Err(GovernanceError::InvalidPurgePlan),
        }
        Ok(*blake3::hash(&postcard::to_stdvec(self)?).as_bytes())
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum ExternalGovernanceResult {
    DestroyKey(KeyDestructionReceipt),
    Retention(PurgeVerificationReport),
    RotateSigningKey(Box<SigningKeyTransitionReceipt>),
    RevokeSigningKey(Box<SigningKeyTransitionReceipt>),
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
            (
                ExternalGovernanceWork::RotateSigningKey(request),
                ExternalGovernanceResult::RotateSigningKey(receipt),
            )
            | (
                ExternalGovernanceWork::RevokeSigningKey(request),
                ExternalGovernanceResult::RevokeSigningKey(receipt),
            ) => receipt.verify_against(*request),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signing_transition_rejects_missing_compromise_metadata_and_unrelated_receipts()
    -> Result<(), GovernanceError> {
        let rotation = SigningKeyTransition {
            tenant_id: TenantId::new(),
            previous_key: Uuid::now_v7(),
            successor_key: Uuid::now_v7(),
            expected_registry_digest: [1; 32],
            requested_at_unix_ms: 10,
            revocation: None,
        };
        rotation.verify(false)?;
        assert!(rotation.verify(true).is_err());
        assert!(
            SigningKeyTransition {
                successor_key: rotation.previous_key,
                ..rotation
            }
            .verify(false)
            .is_err()
        );
        let revocation = SigningKeyTransition {
            revocation: Some(SigningKeyRevocation {
                reason_code: 1,
                compromise_time_unix_ms: Some(9),
            }),
            ..rotation
        };
        revocation.verify(true)?;
        assert!(revocation.verify(false).is_err());
        assert!(
            SigningKeyTransition {
                revocation: Some(SigningKeyRevocation {
                    reason_code: 1,
                    compromise_time_unix_ms: Some(11)
                }),
                ..revocation
            }
            .verify(true)
            .is_err()
        );
        let receipt = SigningKeyTransitionReceipt {
            transition: revocation,
            published_registry_digest: [2; 32],
            predecessor_metadata_digest: [3; 32],
            successor_public_key_digest: [4; 32],
            completed_at_unix_ms: 10,
        };
        receipt.verify_against(revocation)?;
        assert!(receipt.verify_against(rotation).is_err());
        assert!(
            SigningKeyTransitionReceipt {
                published_registry_digest: revocation.expected_registry_digest,
                ..receipt
            }
            .verify_against(revocation)
            .is_err()
        );
        assert!(
            SigningKeyTransitionReceipt {
                completed_at_unix_ms: 9,
                ..receipt
            }
            .verify_against(revocation)
            .is_err()
        );
        Ok(())
    }
}
