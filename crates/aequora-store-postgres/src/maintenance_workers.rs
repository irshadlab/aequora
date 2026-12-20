//! Fenced job-handler adapters for reviewed snapshot builds and integrity scans.

use crate::{
    SqlxPostgresBackend,
    admin_store::{IntegrityScanRequest, SnapshotBuildRequest},
};
use aequora_authority::{
    AuthorityCommitContext,
    jobs::{
        ErrorClass, FencedUpdate, JobCheckpoint, JobDescriptor, JobError, JobHandler,
        JobHandlerContext, JobPayloadRef, JobRegistry, JobRunOutcome, JobState, WorkerId,
    },
};
use aequora_protocol::Partition;
use aequora_store::{StoreError, StoreErrorKind};
use async_trait::async_trait;
use std::sync::Arc;

/// Registers both deployment-assigned maintenance job descriptors atomically.
///
/// # Errors
/// Rejects duplicate kinds, invalid descriptors and external-effect job contracts.
pub fn register_maintenance_jobs(
    registry: &mut JobRegistry,
    snapshot: JobDescriptor,
    integrity: JobDescriptor,
) -> Result<(), JobError> {
    if snapshot.requires_external_idempotency || integrity.requires_external_idempotency {
        return Err(JobError::InvalidDescriptor);
    }
    let mut updated = registry.clone();
    updated.register(snapshot)?;
    updated.register(integrity)?;
    *registry = updated;
    Ok(())
}

/// Host resolves the exact opaque partition selectors bound by the reviewed request.
#[async_trait]
pub trait SnapshotPartitionResolver: Send + Sync {
    async fn partitions(
        &self,
        request: &SnapshotBuildRequest,
    ) -> Result<Vec<Partition>, StoreError>;
}

pub struct SnapshotBuildHandler {
    pub backend: Arc<SqlxPostgresBackend>,
    pub authority: AuthorityCommitContext,
    pub worker_id: WorkerId,
    pub partitions: Arc<dyn SnapshotPartitionResolver>,
}

pub struct IntegrityScanHandler {
    pub backend: Arc<SqlxPostgresBackend>,
    pub authority: AuthorityCommitContext,
    pub worker_id: WorkerId,
}

fn update(context: &JobHandlerContext, worker_id: WorkerId) -> FencedUpdate {
    FencedUpdate {
        job_id: context.job_id,
        worker_id,
        fencing_token: context.fence,
        expected_state: JobState::Running,
        // SQLx revalidates using database time after acquiring the job lock.
        now_unix_ms: 0,
    }
}

fn outcome<T>(result: Result<T, StoreError>) -> JobRunOutcome {
    match result {
        Ok(_) => JobRunOutcome::Completed { result: None },
        Err(error) => JobRunOutcome::Retryable {
            error: match error.kind {
                StoreErrorKind::Transient => ErrorClass::InfrastructureTransient,
                StoreErrorKind::Permanent => ErrorClass::InvariantViolation,
            },
            retry_after_ms: None,
        },
    }
}

fn decode_request<T: serde::de::DeserializeOwned>(
    context: &JobHandlerContext,
    payload: &JobPayloadRef,
    checkpoint: Option<&JobCheckpoint>,
) -> Result<T, JobError> {
    if context.cancellation_requested || checkpoint.is_some() {
        return Err(JobError::InvalidReference);
    }
    let JobPayloadRef::Inline(bytes) = payload else {
        return Err(JobError::InvalidReference);
    };
    postcard::from_bytes(bytes).map_err(|_| JobError::InvalidReference)
}

#[async_trait]
impl JobHandler for SnapshotBuildHandler {
    async fn run(
        &self,
        context: &JobHandlerContext,
        payload: &JobPayloadRef,
        checkpoint: Option<&JobCheckpoint>,
    ) -> Result<JobRunOutcome, JobError> {
        let request: SnapshotBuildRequest = decode_request(context, payload, checkpoint)?;
        if request.tenant != context.tenant_id
            || request.authority_id != self.authority.authority_id
            || request.authority_epoch != self.authority.epoch
        {
            return Err(JobError::InvalidReference);
        }
        let partitions = match self.partitions.partitions(&request).await {
            Ok(partitions) => partitions,
            Err(error) => return Ok(outcome::<()>(Err(error))),
        };
        Ok(outcome(
            self.backend
                .run_scheduled_snapshot(
                    self.authority,
                    update(context, self.worker_id),
                    &partitions,
                )
                .await,
        ))
    }
}

#[async_trait]
impl JobHandler for IntegrityScanHandler {
    async fn run(
        &self,
        context: &JobHandlerContext,
        payload: &JobPayloadRef,
        checkpoint: Option<&JobCheckpoint>,
    ) -> Result<JobRunOutcome, JobError> {
        let request: IntegrityScanRequest = decode_request(context, payload, checkpoint)?;
        if request.tenant != context.tenant_id
            || request.authority_id != self.authority.authority_id
            || request.authority_epoch != self.authority.epoch
        {
            return Err(JobError::InvalidReference);
        }
        Ok(outcome(
            self.backend
                .run_scheduled_integrity_scan(self.authority, update(context, self.worker_id))
                .await,
        ))
    }
}
