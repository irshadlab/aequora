//! Server-facing polling, bounded dispatch, status, and admin contracts for durable work.

#![allow(clippy::missing_errors_doc)]

use aequora_authority::jobs::{
    AdminAction, ClaimRequest, ClaimedJob, ConcurrencyClass, ErrorClass, FencedExternalJobHandler,
    FencedUpdate, JobDescriptor, JobError, JobExecutionRegionPolicy, JobHandler, JobHandlerContext,
    JobKind, JobRegistry, JobRunOutcome, JobState, JobStatus, JobStore, JobStoreError,
    MAX_CLAIM_BATCH, WorkerCapability, WorkerId,
};
use aequora_types::{JobId, RegionId, TenantId};
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn};
use std::task::Poll;
use std::time::{Duration, Instant};
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct JobWorkerConfig {
    pub worker_id: WorkerId,
    pub capabilities: BTreeSet<WorkerCapability>,
    pub allowed_regions: BTreeSet<RegionId>,
    pub lease_duration_ms: u64,
    pub maximum_claim_batch: usize,
    pub class_concurrency: BTreeMap<ConcurrencyClass, usize>,
    pub idle_backoff_ms: u64,
    pub failure_backoff_ms: u64,
}
impl JobWorkerConfig {
    pub fn verify(&self) -> Result<(), JobServerError> {
        if self.lease_duration_ms == 0
            || self.maximum_claim_batch == 0
            || self.maximum_claim_batch > MAX_CLAIM_BATCH
            || self.idle_backoff_ms == 0
            || self.failure_backoff_ms == 0
            || self.class_concurrency.values().any(|limit| *limit == 0)
        {
            return Err(JobServerError::InvalidWorkerConfig);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum WorkerShutdown {
    #[default]
    Running,
    StopClaiming,
    Forced,
}

/// Plans and executes bounded attempts using the host's runtime and the durable store.
pub struct JobWorkerPlanner<'a> {
    registry: &'a JobRegistry,
    config: &'a JobWorkerConfig,
}
impl<'a> JobWorkerPlanner<'a> {
    pub fn new(
        registry: &'a JobRegistry,
        config: &'a JobWorkerConfig,
    ) -> Result<Self, JobServerError> {
        config.verify()?;
        Ok(Self { registry, config })
    }

    #[must_use]
    pub fn claim_request(
        &self,
        now_unix_ms: u64,
        available_permits: usize,
    ) -> Option<ClaimRequest> {
        let limit = available_permits.min(self.config.maximum_claim_batch);
        (limit > 0).then(|| ClaimRequest {
            worker_id: self.config.worker_id,
            supported_kinds: self.registry.supported_kinds(),
            capabilities: self.config.capabilities.clone(),
            allowed_regions: self.config.allowed_regions.clone(),
            now_unix_ms,
            lease_duration_ms: self.config.lease_duration_ms,
            limit,
        })
    }

    pub fn verify_claims(&self, claims: &[ClaimedJob]) -> Result<(), JobServerError> {
        if claims.len() > self.config.maximum_claim_batch {
            return Err(JobServerError::AdapterExceededClaimLimit);
        }
        for claim in claims {
            let descriptor = self
                .registry
                .descriptor(claim.job.kind)
                .ok_or(JobServerError::UnknownClaimedKind(claim.job.kind))?;
            if !descriptor
                .required_capabilities
                .is_subset(&self.config.capabilities)
            {
                return Err(JobServerError::MissingCapability);
            }
            if claim.lease.worker_id != self.config.worker_id {
                return Err(JobServerError::ForeignLease);
            }
            if !descriptor
                .payload_versions
                .contains(&claim.job.payload_schema_version)
            {
                return Err(JobServerError::InvalidClaimedJob);
            }
        }
        Ok(())
    }

    /// Makes one bounded poll against the durable store using permits reserved by the caller.
    /// Work claimed during polling stays durable if the caller stops or validation fails.
    pub async fn poll(
        &self,
        store: &(impl JobStore + ?Sized),
        shutdown: WorkerShutdown,
        now_unix_ms: u64,
        available_permits: usize,
    ) -> Result<Vec<ClaimedJob>, JobServerError> {
        if shutdown != WorkerShutdown::Running {
            return Ok(Vec::new());
        }
        let Some(request) = self.claim_request(now_unix_ms, available_permits) else {
            return Ok(Vec::new());
        };
        request.verify()?;
        let limit = request.limit;
        let claims = store.claim_ready(request).await?;
        self.verify_polled_claims(&claims, limit, now_unix_ms)?;
        Ok(claims)
    }

    /// Executes one attempt while the host holds a permit for its concurrency class.
    /// The supplied timer must be a cancellation-safe, monotonic delay. The host owns
    /// loop backoff and shutdown signals. Handlers with external delivery requirements
    /// use their provider-specific execution path.
    pub async fn run_one_local<F: Future<Output = ()>>(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: LocalJobHandler<'_>,
        shutdown: WorkerShutdown,
        now_unix_ms: u64,
        class_permits: usize,
        delay: impl FnOnce(Duration) -> F,
    ) -> Result<Option<JobId>, JobServerError> {
        self.run_one_registered(
            store,
            RegisteredHandler::Local(handler),
            shutdown,
            now_unix_ms,
            class_permits,
            delay,
        )
        .await
    }

    /// Executes one registered external attempt. Cancellation or a timeout
    /// leaves any ambiguous effect to the provider's durable receipt recovery.
    pub async fn run_one_external<F: Future<Output = ()>>(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: ExternalJobHandler<'_>,
        shutdown: WorkerShutdown,
        now_unix_ms: u64,
        class_permits: usize,
        delay: impl FnOnce(Duration) -> F,
    ) -> Result<Option<JobId>, JobServerError> {
        self.run_one_registered(
            store,
            RegisteredHandler::External(handler),
            shutdown,
            now_unix_ms,
            class_permits,
            delay,
        )
        .await
    }

    async fn run_one_registered<F: Future<Output = ()>>(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: RegisteredHandler<'_>,
        shutdown: WorkerShutdown,
        now_unix_ms: u64,
        class_permits: usize,
        delay: impl FnOnce(Duration) -> F,
    ) -> Result<Option<JobId>, JobServerError> {
        if shutdown != WorkerShutdown::Running || class_permits == 0 {
            return Ok(None);
        }
        let Some(descriptor) = self.registered_descriptor(handler.kind(), handler.external())?
        else {
            return Ok(None);
        };
        let started = Instant::now();
        let mut request = self
            .claim_request(now_unix_ms, 1)
            .ok_or(JobServerError::InvalidWorkerConfig)?;
        request.supported_kinds = [handler.kind()].into();
        let mut claims = store.claim_ready(request).await?;
        self.verify_polled_claims(&claims, 1, elapsed_wall_ms(now_unix_ms, started))?;
        let Some(claim) = claims.pop() else {
            return Ok(None);
        };
        if claim.job.kind != handler.kind() {
            return Err(JobServerError::InvalidClaimedJob);
        }
        let wall_now = elapsed_wall_ms(now_unix_ms, started);
        let budget = Duration::from_millis(
            claim
                .job
                .deadline_unix_ms
                .unwrap_or(u64::MAX)
                .min(claim.lease.expires_at_unix_ms)
                .saturating_sub(wall_now)
                .min(descriptor.attempt_timeout_ms),
        )
        .min(
            Duration::from_millis(self.config.lease_duration_ms).saturating_sub(started.elapsed()),
        );
        if budget.is_zero() {
            return Err(JobServerError::InvalidClaimedJob);
        }
        let outcome =
            run_registered_attempt(handler.handler(), &claim, budget, handler.external(), delay)
                .await?;
        store
            .finish(
                FencedUpdate {
                    job_id: claim.job.job_id,
                    worker_id: claim.lease.worker_id,
                    fencing_token: claim.lease.fencing_token,
                    expected_state: JobState::Running,
                    now_unix_ms: elapsed_wall_ms(now_unix_ms, started),
                },
                outcome,
            )
            .await?;
        Ok(Some(claim.job.job_id))
    }

    /// Polls one registered local handler until the host stops claims or a permanent error occurs.
    ///
    /// Shutdown is checked before each claim. Once started, an attempt can finish within its
    /// existing lease and timeout budget. Store unavailability and lost fences back off without
    /// modifying the durable claim. All other errors are returned for the host to handle.
    pub async fn run_local_worker(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: LocalJobHandler<'_>,
        host: &impl LocalJobWorkerHost,
    ) -> Result<(), JobServerError> {
        self.run_registered_worker(store, RegisteredHandler::Local(handler), host)
            .await
    }

    /// Runs a provider-fenced worker using the same runtime capacity and shutdown
    /// admission as local jobs. Only descriptors requiring external idempotency
    /// may use this entry point.
    pub async fn run_external_worker(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: ExternalJobHandler<'_>,
        host: &impl LocalJobWorkerHost,
    ) -> Result<(), JobServerError> {
        self.run_registered_worker(store, RegisteredHandler::External(handler), host)
            .await
    }

    async fn run_registered_worker(
        &self,
        store: &(impl JobStore + ?Sized),
        handler: RegisteredHandler<'_>,
        host: &impl LocalJobWorkerHost,
    ) -> Result<(), JobServerError> {
        let class = self
            .registered_descriptor(handler.kind(), handler.external())?
            .ok_or(JobServerError::InvalidWorkerConfig)?
            .concurrency_class;
        let idle = Duration::from_millis(self.config.idle_backoff_ms);
        let failure = Duration::from_millis(self.config.failure_backoff_ms);
        while host.shutdown() == WorkerShutdown::Running {
            let Some(permit) = host.try_reserve(class) else {
                host.wait_to_poll(idle).await;
                continue;
            };
            let shutdown = host.shutdown();
            if shutdown != WorkerShutdown::Running {
                return Ok(());
            }
            let attempt = self
                .run_one_registered(store, handler, shutdown, host.now_unix_ms(), 1, |budget| {
                    host.sleep(budget)
                })
                .await;
            drop(permit);
            match attempt {
                Ok(Some(_)) => {}
                Ok(None) => host.wait_to_poll(idle).await,
                Err(JobServerError::Store(
                    JobStoreError::Unavailable
                    | JobStoreError::LeaseLost
                    | JobStoreError::StaleFence,
                )) => host.sleep(failure).await,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn registered_descriptor(
        &self,
        kind: JobKind,
        external: bool,
    ) -> Result<Option<&JobDescriptor>, JobServerError> {
        let descriptor = self
            .registry
            .descriptor(kind)
            .ok_or(JobServerError::UnknownClaimedKind(kind))?;
        if descriptor.requires_external_idempotency != external {
            return Err(if external {
                JobServerError::InvalidWorkerConfig
            } else {
                JobServerError::ExternalHandlerRequired
            });
        }
        if !self
            .config
            .class_concurrency
            .contains_key(&descriptor.concurrency_class)
        {
            return Ok(None);
        }
        if !descriptor
            .required_capabilities
            .is_subset(&self.config.capabilities)
        {
            return Err(JobServerError::MissingCapability);
        }
        Ok(Some(descriptor))
    }

    fn verify_polled_claims(
        &self,
        claims: &[ClaimedJob],
        limit: usize,
        now_unix_ms: u64,
    ) -> Result<(), JobServerError> {
        if claims.len() > limit {
            return Err(JobServerError::AdapterExceededClaimLimit);
        }
        self.verify_claims(claims)?;
        let mut claimed_jobs = BTreeSet::new();
        for claim in claims {
            let job = &claim.job;
            job.verify()?;
            if job.state != JobState::Running
                || job.job_id != claim.lease.job_id
                || claim.lease.fencing_token.get() == 0
                || !claim.lease.is_current_at(now_unix_ms)
                || !claimed_jobs.insert(job.job_id)
                || matches!(job.region_policy, JobExecutionRegionPolicy::SpecificRegion(region)
                    if !self.config.allowed_regions.contains(&region))
            {
                return Err(JobServerError::InvalidClaimedJob);
            }
        }
        Ok(())
    }
}

/// A host-supplied local handler bound to one registered kind.
#[derive(Clone, Copy)]
pub struct LocalJobHandler<'a> {
    pub kind: JobKind,
    pub handler: &'a dyn JobHandler,
}

/// A provider-fenced handler bound to its dedicated registered job kind.
#[derive(Clone, Copy)]
pub struct ExternalJobHandler<'a> {
    pub kind: JobKind,
    pub handler: &'a dyn FencedExternalJobHandler,
}

#[derive(Clone, Copy)]
enum RegisteredHandler<'a> {
    Local(LocalJobHandler<'a>),
    External(ExternalJobHandler<'a>),
}

impl<'a> RegisteredHandler<'a> {
    fn kind(self) -> JobKind {
        match self {
            Self::Local(handler) => handler.kind,
            Self::External(handler) => handler.kind,
        }
    }
    fn external(self) -> bool {
        matches!(self, Self::External(_))
    }
    fn handler(self) -> &'a dyn JobHandler {
        match self {
            Self::Local(handler) => handler.handler,
            Self::External(handler) => handler.handler,
        }
    }
}

/// Runtime hooks for a local worker. The host shares class capacity across its workers.
pub trait LocalJobWorkerHost: Sync {
    /// An owned permit that releases its reservation when dropped.
    type Permit: Send;

    fn shutdown(&self) -> WorkerShutdown;
    fn now_unix_ms(&self) -> u64;
    fn try_reserve(&self, class: ConcurrencyClass) -> Option<Self::Permit>;

    /// A cancellation-safe monotonic timer that runs for the full duration.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;

    /// Waits for a wake hint, a shutdown signal, or the fallback poll interval.
    /// A wake hint only triggers another fenced store poll.
    fn wait_to_poll(&self, interval: Duration) -> impl Future<Output = ()> + Send;
}

fn elapsed_wall_ms(initial: u64, started: Instant) -> u64 {
    initial.saturating_add(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX))
}

async fn run_registered_attempt<F: Future<Output = ()>>(
    handler: &dyn JobHandler,
    claim: &ClaimedJob,
    budget: Duration,
    external: bool,
    delay: impl FnOnce(Duration) -> F,
) -> Result<JobRunOutcome, JobError> {
    let context = JobHandlerContext {
        job_id: claim.job.job_id,
        tenant_id: claim.job.tenant_id,
        attempt: claim.job.attempt_count,
        fence: claim.lease.fencing_token,
        correlation_id: claim.job.lineage.correlation_id,
        caused_by: claim.job.lineage.caused_by,
        cancellation_requested: false,
    };
    let mut attempt =
        std::pin::pin!(handler.run(&context, &claim.job.payload, claim.job.checkpoint.as_ref(),));
    let mut timeout = std::pin::pin!(delay(budget));
    poll_fn(|cx| {
        if timeout.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(JobRunOutcome::Retryable {
                error: if external {
                    ErrorClass::ProviderTransient
                } else {
                    ErrorClass::InfrastructureTransient
                },
                retry_after_ms: None,
            }));
        }
        attempt.as_mut().poll(cx)
    })
    .await
}

#[async_trait]
pub trait JobAccessPolicy: Send + Sync {
    async fn can_view(&self, tenant_id: TenantId, job_id: JobId) -> bool;
    async fn can_admin(&self, tenant_id: TenantId, job_id: JobId, action: AdminAction) -> bool;
}

pub struct JobAdminService<S, P> {
    store: S,
    policy: P,
}
impl<S, P> JobAdminService<S, P> {
    #[must_use]
    pub const fn new(store: S, policy: P) -> Self {
        Self { store, policy }
    }
}
impl<S, P> JobAdminService<S, P>
where
    S: JobStore,
    P: JobAccessPolicy,
{
    pub async fn status(
        &self,
        tenant_id: TenantId,
        job_id: JobId,
    ) -> Result<JobStatus, JobServerError> {
        if !self.policy.can_view(tenant_id, job_id).await {
            return Err(JobServerError::Forbidden);
        }
        Ok(self.store.status(job_id, tenant_id).await?)
    }

    pub async fn apply(
        &self,
        tenant_id: TenantId,
        job_id: JobId,
        action: AdminAction,
        reason_code: u32,
    ) -> Result<(), JobServerError> {
        if !self.policy.can_admin(tenant_id, job_id, action).await {
            return Err(JobServerError::Forbidden);
        }
        self.store
            .admin_transition(job_id, tenant_id, action, reason_code)
            .await?;
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum JobServerError {
    #[error("job worker configuration is invalid")]
    InvalidWorkerConfig,
    #[error("job store returned more work than the bounded claim request")]
    AdapterExceededClaimLimit,
    #[error("job store returned unknown kind {0:?}")]
    UnknownClaimedKind(JobKind),
    #[error("worker lacks a capability required by the claimed job")]
    MissingCapability,
    #[error("job store returned a lease owned by another worker")]
    ForeignLease,
    #[error("job store returned an invalid running job or lease")]
    InvalidClaimedJob,
    #[error("job requires a provider-specific handler and reconciliation policy")]
    ExternalHandlerRequired,
    #[error("job action is not authorized")]
    Forbidden,
    #[error("job store failed: {0}")]
    Store(#[from] JobStoreError),
    #[error("job contract failed validation: {0}")]
    Contract(#[from] JobError),
}
