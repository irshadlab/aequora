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
        }
    }
}

impl LocalJobWorkerHost for TokioJobWorkerHost {
    type Permit = OwnedSemaphorePermit;
    fn shutdown(&self) -> WorkerShutdown {
        if self.shutdown.has_changed().is_err() {
            return WorkerShutdown::StopClaiming;
        }
        *self.shutdown.borrow()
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
        tokio::select! {()=tokio::time::sleep(interval)=>{},_=shutdown.changed()=>{}}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
