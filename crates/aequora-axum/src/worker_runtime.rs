//! Tokio host for the existing bounded, lease-fenced local job planner.
use aequora_authority::jobs::ConcurrencyClass;
use aequora_server::jobs::{LocalJobWorkerHost, WorkerShutdown};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

/// Shares concurrency-class permits across local workers and observes a host shutdown signal.
pub struct TokioJobWorkerHost {
    classes: BTreeMap<ConcurrencyClass, Arc<Semaphore>>,
    shutdown: watch::Receiver<WorkerShutdown>,
    group_stop: Option<watch::Receiver<WorkerShutdown>>,
}

impl TokioJobWorkerHost {
    /// Creates one host capacity registry. Unregistered classes cannot claim work.
    #[must_use]
    pub fn new(
        capacities: BTreeMap<ConcurrencyClass, NonZeroUsize>,
        shutdown: watch::Receiver<WorkerShutdown>,
    ) -> Self {
        Self {
            classes: capacities
                .into_iter()
                .map(|(kind, count)| {
                    (
                        kind,
                        Arc::new(Semaphore::new(count.get().min(Semaphore::MAX_PERMITS))),
                    )
                })
                .collect(),
            shutdown,
            group_stop: None,
        }
    }
}

impl LocalJobWorkerHost for TokioJobWorkerHost {
    type Permit = OwnedSemaphorePermit;
    fn shutdown(&self) -> WorkerShutdown {
        if self.shutdown.has_changed().is_err() {
            return WorkerShutdown::StopClaiming;
        }
        let shutdown = *self.shutdown.borrow();
        if shutdown != WorkerShutdown::Running {
            return shutdown;
        }
        if let Some(group_stop) = &self.group_stop {
            if group_stop.has_changed().is_err() {
                return WorkerShutdown::StopClaiming;
            }
            return *group_stop.borrow();
        }
        WorkerShutdown::Running
    }
    fn now_unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|value| u64::try_from(value.as_millis()).ok())
            .unwrap_or(0)
    }
    fn try_reserve(&self, class: ConcurrencyClass) -> Option<Self::Permit> {
        if self.shutdown() != WorkerShutdown::Running {
            return None;
        }
        self.classes.get(&class)?.clone().try_acquire_owned().ok()
    }
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }
    async fn wait_to_poll(&self, interval: Duration) {
        let mut shutdown = self.shutdown.clone();
        if self.shutdown() != WorkerShutdown::Running {
            return;
        }
        if let Some(mut group_stop) = self.group_stop.clone() {
            tokio::select! {()=tokio::time::sleep(interval)=>{},_=shutdown.changed()=>{},_=group_stop.changed()=>{}}
        } else {
            tokio::select! {()=tokio::time::sleep(interval)=>{},_=shutdown.changed()=>{}}
        }
    }
}

/// Owned registrations for a single runtime worker group.
#[derive(Default)]
pub struct TokioWorkerGroup {
    handlers: BTreeMap<aequora_authority::jobs::JobKind, TokioRegisteredHandler>,
}

#[derive(Clone)]
enum TokioRegisteredHandler {
    Local(Arc<dyn aequora_authority::jobs::JobHandler>),
    External(Arc<dyn aequora_authority::jobs::FencedExternalJobHandler>),
}
impl TokioRegisteredHandler {
    fn external(&self) -> bool {
        matches!(self, Self::External(_))
    }
}

impl TokioWorkerGroup {
    /// # Errors
    /// Rejects duplicate job-kind registration.
    pub fn register_local(
        &mut self,
        kind: aequora_authority::jobs::JobKind,
        handler: Arc<dyn aequora_authority::jobs::JobHandler>,
    ) -> Result<(), aequora_server::jobs::JobServerError> {
        self.register(kind, TokioRegisteredHandler::Local(handler))
    }
    /// # Errors
    /// Rejects duplicate job-kind registration.
    pub fn register_external(
        &mut self,
        kind: aequora_authority::jobs::JobKind,
        handler: Arc<dyn aequora_authority::jobs::FencedExternalJobHandler>,
    ) -> Result<(), aequora_server::jobs::JobServerError> {
        self.register(kind, TokioRegisteredHandler::External(handler))
    }
    fn register(
        &mut self,
        kind: aequora_authority::jobs::JobKind,
        handler: TokioRegisteredHandler,
    ) -> Result<(), aequora_server::jobs::JobServerError> {
        if self.handlers.contains_key(&kind) {
            return Err(aequora_server::jobs::JobServerError::InvalidWorkerConfig);
        }
        self.handlers.insert(kind, handler);
        Ok(())
    }

    fn validate(
        &self,
        registry: &aequora_authority::jobs::JobRegistry,
        config: &aequora_server::jobs::JobWorkerConfig,
    ) -> Result<(), aequora_server::jobs::JobServerError> {
        use aequora_server::jobs::JobServerError;
        config.verify()?;
        if self.handlers.is_empty() {
            return Err(JobServerError::InvalidWorkerConfig);
        }
        for (kind, handler) in &self.handlers {
            let descriptor = registry
                .descriptor(*kind)
                .ok_or(JobServerError::UnknownClaimedKind(*kind))?;
            if descriptor.requires_external_idempotency != handler.external() {
                return Err(JobServerError::InvalidWorkerConfig);
            }
            if !config
                .class_concurrency
                .contains_key(&descriptor.concurrency_class)
            {
                return Err(JobServerError::InvalidWorkerConfig);
            }
            if !descriptor
                .required_capabilities
                .is_subset(&config.capabilities)
            {
                return Err(JobServerError::MissingCapability);
            }
        }
        Ok(())
    }

    /// Runs registered local and provider-fenced workers with one shared capacity
    /// table. All registrations are validated before the first claim. An external
    /// stop signal or permanent worker failure stops new claims and drains the
    /// already-started bounded attempts.
    ///
    /// # Errors
    /// Returns the first worker/configuration error or task join failure.
    pub async fn run(
        &self,
        registry: Arc<aequora_authority::jobs::JobRegistry>,
        config: Arc<aequora_server::jobs::JobWorkerConfig>,
        store: Arc<dyn aequora_authority::jobs::JobStore>,
        mut shutdown: watch::Receiver<WorkerShutdown>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use aequora_server::jobs::{ExternalJobHandler, JobWorkerPlanner, LocalJobHandler};
        self.validate(&registry, &config)?;
        if shutdown.has_changed().is_err() || *shutdown.borrow() != WorkerShutdown::Running {
            return Ok(());
        }
        let capacities = config
            .class_concurrency
            .iter()
            .filter_map(|(class, count)| NonZeroUsize::new(*count).map(|count| (*class, count)))
            .collect();
        let (stop, receiver) = watch::channel(WorkerShutdown::Running);
        let mut host = TokioJobWorkerHost::new(capacities, shutdown.clone());
        host.group_stop = Some(receiver);
        let host = Arc::new(host);
        let mut tasks = tokio::task::JoinSet::new();
        for (kind, handler) in &self.handlers {
            let kind = *kind;
            let handler = handler.clone();
            let registry = registry.clone();
            let config = config.clone();
            let store = store.clone();
            let host = host.clone();
            tasks.spawn(async move {
                let planner = JobWorkerPlanner::new(&registry, &config)?;
                match handler {
                    TokioRegisteredHandler::Local(handler) => {
                        planner
                            .run_local_worker(
                                store.as_ref(),
                                LocalJobHandler {
                                    kind,
                                    handler: handler.as_ref(),
                                },
                                host.as_ref(),
                            )
                            .await
                    }
                    TokioRegisteredHandler::External(handler) => {
                        planner
                            .run_external_worker(
                                store.as_ref(),
                                ExternalJobHandler {
                                    kind,
                                    handler: handler.as_ref(),
                                },
                                host.as_ref(),
                            )
                            .await
                    }
                }
            });
        }
        let mut stopping = false;
        let mut failure: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        while !tasks.is_empty() {
            tokio::select! {
                changed=shutdown.changed(), if !stopping => {
                    if changed.is_err() || *shutdown.borrow()!=WorkerShutdown::Running {
                        stopping=true;
                        stop.send_replace(WorkerShutdown::StopClaiming);
                    }
                }
                result=tasks.join_next()=> {
                    match result {
                        Some(Ok(Ok(()))) | None => {}
                        Some(Ok(Err(error))) => { if failure.is_none(){ failure=Some(Box::new(error)); } }
                        Some(Err(error)) => { if failure.is_none(){ failure=Some(Box::new(error)); } }
                    }
                    stopping=true;
                    stop.send_replace(WorkerShutdown::StopClaiming);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct Handler;
    #[async_trait::async_trait]
    impl aequora_authority::jobs::JobHandler for Handler {
        async fn run(
            &self,
            _: &aequora_authority::jobs::JobHandlerContext,
            _: &aequora_authority::jobs::JobPayloadRef,
            _: Option<&aequora_authority::jobs::JobCheckpoint>,
        ) -> Result<aequora_authority::jobs::JobRunOutcome, aequora_authority::jobs::JobError>
        {
            Ok(aequora_authority::jobs::JobRunOutcome::Completed { result: None })
        }
    }
    impl aequora_authority::jobs::FencedExternalJobHandler for Handler {}

    #[test]
    fn worker_group_rejects_duplicate_and_mismatched_handlers_before_claiming()
    -> Result<(), Box<dyn std::error::Error>> {
        use aequora_authority::jobs::{
            ErrorClass, JitterPolicy, JobDescriptor, JobKind, JobPayloadSchemaVersion, JobRegistry,
            RetryPolicy, WorkerId,
        };
        use aequora_server::jobs::JobWorkerConfig;
        let local = JobKind::new(1)?;
        let external = JobKind::new(2)?;
        let descriptor = JobDescriptor {
            kind: local,
            payload_versions: [JobPayloadSchemaVersion::new(1)?].into(),
            retry_policy: RetryPolicy {
                max_attempts: Some(3),
                base_delay_ms: 10,
                max_delay_ms: 100,
                jitter: JitterPolicy::Full,
                retryable_errors: [ErrorClass::InfrastructureTransient].into(),
            },
            attempt_timeout_ms: 100,
            concurrency_class: ConcurrencyClass::DatabaseLight,
            required_capabilities: std::collections::BTreeSet::new(),
            requires_external_idempotency: false,
        };
        let mut registry = JobRegistry::new();
        registry.register(descriptor.clone())?;
        registry.register(JobDescriptor {
            kind: external,
            requires_external_idempotency: true,
            ..descriptor
        })?;
        let config = JobWorkerConfig {
            worker_id: WorkerId::new(),
            capabilities: std::collections::BTreeSet::new(),
            allowed_regions: std::collections::BTreeSet::new(),
            lease_duration_ms: 1000,
            maximum_claim_batch: 1,
            class_concurrency: [(ConcurrencyClass::DatabaseLight, 1)].into(),
            idle_backoff_ms: 10,
            failure_backoff_ms: 10,
        };
        let mut invalid = TokioWorkerGroup::default();
        invalid.register_local(external, Arc::new(Handler))?;
        assert!(invalid.validate(&registry, &config).is_err());
        let mut group = TokioWorkerGroup::default();
        group.register_local(local, Arc::new(Handler))?;
        group.register_external(external, Arc::new(Handler))?;
        assert!(group.register_local(external, Arc::new(Handler)).is_err());
        group.validate(&registry, &config)?;
        let mut no_capacity = config.clone();
        no_capacity.class_concurrency.clear();
        assert!(group.validate(&registry, &no_capacity).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn shared_class_capacity_and_shutdown_stop_claims() {
        let (sender, receiver) = watch::channel(WorkerShutdown::Running);
        let host = TokioJobWorkerHost::new(
            [(ConcurrencyClass::DatabaseLight, NonZeroUsize::MIN)].into(),
            receiver,
        );
        let permit = host
            .try_reserve(ConcurrencyClass::DatabaseLight)
            .unwrap_or_else(|| panic!("permit missing"));
        assert!(host.try_reserve(ConcurrencyClass::DatabaseLight).is_none());
        assert!(host.try_reserve(ConcurrencyClass::CpuHeavy).is_none());
        drop(permit);
        assert!(host.try_reserve(ConcurrencyClass::DatabaseLight).is_some());
        sender
            .send(WorkerShutdown::StopClaiming)
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(host.shutdown(), WorkerShutdown::StopClaiming);
        assert!(host.try_reserve(ConcurrencyClass::DatabaseLight).is_none());
        tokio::time::timeout(
            Duration::from_millis(20),
            host.wait_to_poll(Duration::from_secs(1)),
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    }
}
