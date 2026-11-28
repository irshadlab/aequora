//! Host-side pressure sampling for the shared authority admission controller.

use aequora_authority::admission::{HierarchicalAdmission, LoadSignals};
use std::{future::Future, num::NonZeroU64, time::Duration};
use tokio::time::{Instant, MissedTickBehavior, interval};

/// Samples host pressure immediately and then at the configured cadence until shutdown.
///
/// Pass the same admission controller used by the exchange service. The signal source
/// should return promptly from local or cached observations. Returning `None` preserves
/// the current load state. Missed ticks are skipped to avoid a burst of outdated samples.
/// Use the same monotonic origin for all observations of a controller, including after a
/// sampler restart. Run only one sampler per controller.
pub async fn run_load_sampler(
    admission: &HierarchicalAdmission,
    origin: Instant,
    interval_ms: NonZeroU64,
    mut sample: impl FnMut() -> Option<LoadSignals>,
    shutdown: impl Future<Output = ()>,
) {
    let mut cadence = interval(Duration::from_millis(interval_ms.get()));
    cadence.set_missed_tick_behavior(MissedTickBehavior::Skip);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => return,
            _ = cadence.tick() => {
                if let Some(signals) = sample() {
                    let now_ms = u64::try_from(origin.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let _ = admission.observe_load(now_ms, signals);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_authority::admission::{AdmissionPolicy, LoadState};
    use std::future::ready;
    use tokio::{sync::oneshot, time::timeout};

    #[tokio::test]
    async fn sampler_updates_shared_state_and_skips_missing_samples()
    -> Result<(), Box<dyn std::error::Error>> {
        let admission = HierarchicalAdmission::new(AdmissionPolicy::default())?;
        let origin = Instant::now();
        let cadence = NonZeroU64::new(60_000).ok_or("zero cadence")?;
        let high = LoadSignals {
            database: 1_000,
            ..LoadSignals::default()
        };
        for signals in [Some(high), None] {
            let (sender, receiver) = oneshot::channel();
            let mut sender = Some(sender);
            timeout(
                Duration::from_secs(1),
                run_load_sampler(
                    &admission,
                    origin,
                    cadence,
                    || {
                        if let Some(sender) = sender.take() {
                            let _ = sender.send(());
                        }
                        signals
                    },
                    async {
                        let _ = receiver.await;
                    },
                ),
            )
            .await?;
            assert_eq!(admission.snapshot().load_state, LoadState::Elevated);
            admission.set_load_state(LoadState::Elevated);
        }
        run_load_sampler(
            &admission,
            origin,
            cadence,
            || panic!("sampled during shutdown"),
            ready(()),
        )
        .await;
        Ok(())
    }
}
