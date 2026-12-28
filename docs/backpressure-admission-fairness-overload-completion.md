# Part 18 backpressure, admission, fairness, and overload

The governing specification is [Part 18](../sys-arch/18-backpressure-admission-fairness-overload.md).

## Stable contracts and implemented behavior

- `aequora_authority::admission::HierarchicalAdmission::try_admit` checks request shape, load
  state, global/tenant/class ceilings, and resource budgets. `AdmissionPermit` releases the
  counters on drop. Reserved slots fit the effective global ceiling in class priority order.
  Classes shed by the current load state have no reservation for new work. Work already admitted
  continues to count against the effective ceiling until its permit drops.
- `FairQueue` bounds total, class, and tenant occupancy and combines weighted class rotation
  with aging. `LoadStateTracker` implements hysteresis, and `BrownoutPolicy` preserves required
  security checks. Axum limits pre-body admission, bytes, and request duration. The server checks
  admitted work before entering the authoritative transaction.
- `AequoraConfig::admission_controller` builds the shared controller from strict RON settings.
  Hosts pass the same controller to `AdmittedExchangeService` and feed normalized observations
  to `HierarchicalAdmission::observe_load`. Hysteresis and admission use one shared state.
- `SqlxPostgresBackend::pool_pressure_permille` samples busy slots against configured pool
  capacity without querying the database. Hosts can feed the sample into `LoadSignals::database`.
- `aequora_axum::admission::run_load_sampler` polls a host-supplied pressure source at the
  configured cadence and applies samples to the shared controller. It preserves load state
  when observations are unavailable, skips missed ticks, and exits on the host's shutdown
  signal. The host supplies a common monotonic clock origin for sampler restarts.
- `FairQueue::dispatch` reserves capacity before removing work. Failed reservations preserve
  order and accounting, and another tenant or class can still dispatch. Hosts use
  `HierarchicalAdmission::try_admit_optional` for explicitly optional work and hold the
  returned permit through execution. Durable discovery and intent stay in the owning store.
- Queue and permit byte accounting reject overflows even at the largest configured budget.

## Executable evidence

- `cargo test -p aequora-authority admission` exercises permit release, tenant fairness,
  reconnect saturation and recovery, queue aging, and load shedding, including
  `critical_load_reserves_only_admissible_capacity_in_priority_order`.
- `pressure_samples_shed_and_restore_work_on_the_shared_controller` verifies dwell time,
  shedding, and recovery. `admission_controller_uses_configured_pressure_thresholds` verifies
  that configured thresholds reach the controller.
- Admission tests cover same-class tenant saturation, brownout deferral and recovery, and
  queue byte overflow. `postgres_live::authoritative_transaction_snapshot_and_compaction_are_real`
  samples a real half-full and saturated pool before the transaction contract.
- `cargo test -p aequora-axum --lib` and `cargo xtask check axum-server` cover transport
  admission and bounded request handling. The stable invariant registry contains
  `AEQ-INV-LOAD001`–`LOAD009`. Part 39 conformance evidence covers the HTTP integration.
- `sampler_updates_shared_state_and_skips_missing_samples` exercises live state updates,
  unavailable samples, and shutdown before sampling.

## Remaining / Left & Environment Gates

**Repository and host integration.** The Axum sampling loop, PostgreSQL pool signal and
permit-backed worker queue dispatch are available. Hosts choose the sampling cadence,
compose system pressure sources beyond the pool, and own durable discovery and execution for
their background, blob, and snapshot workers.

**Environment.** Validate configured limits and workload fairness with production-shaped mixed
traffic, connection surges, slow consumers, storage/pool saturation, and soak runs.

## December 27 signed host admission

Six unpaced clients over 16 hot keys triggered `Overloaded` with a one-second retry hint. The 45-second run observed 75 transport retries and 2,892 scheduler deferrals. The otherwise equivalent `--interval-ms 125` run observed zero of each. Per-device pacing measures a minimum start interval, caps the last sleep at the stop time and avoids catch-up bursts. The adapter retained its admission limits throughout. Reproduce the pair in [Part 47](benchmarking-capacity-planning-completion.md#december-27-signed-host-admission). The saturated zero-retry objective remains unmet (AEQ-INV-LOAD001–009).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The same hot-key profile that exceeded the unpaced admission allowance ran for 300 seconds with six clients paced at 125 ms, four operations per batch, 16 shared keys and one adversarial client. All 10,986 adversarial requests were refused. Zero transient faults, zero unhandled errors, zero dropped latency samples and 27,726 explicit conflicts were observed. The prior saturated run remains failed under its original zero-retry policy. See [workload evidence](benchmarking-capacity-planning-completion.md#december-27-provider-custody-and-recovery) for thresholds. Production admission headroom remains a deployment gate.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The paced six-client run rejected 11,280 of 11,280 adversarial attempts, drained pending work and recorded all 14,531 successful exchange samples. Admission control for longer synthetic runs includes the final drain budget. The local target and unpaced retry failure are recorded in [Part 47](benchmarking-capacity-planning-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-LOAD001). Production load shape, overload recovery and tenant-specific thresholds require fleet evidence.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)
