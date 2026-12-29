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

## Managed credentials and bounded load

`TenantAdmission` in [realworld_stress](../crates/aequora/examples/realworld_stress.rs) takes a shared permit before reserving the next tenant exchange. The permit spans the outbox check, local batch and exchange. The client releases it before sleeping. A waiting client whose offer window closes skips new work. A device with queued operations drains through the same limiter and pacer using the original IDs. The separate hostile traffic generator continues independently.

`outstanding_work_is_bounded_before_pacing_and_drain_has_no_offer_deadline` covers saturation, deadline expiry, drain and permit release. `tenant_pacing_has_one_shared_deadline_and_no_backlog_burst` covers rate scheduling. In the eight-client unpaced control the admission counter and transport both recorded 187 rate denials. A retry-free qualification failed even though every offered operation eventually completed. See [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) for the paced evidence and environment gates. Server policy and transaction semantics are independent of the optional client control.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

[realworld_stress](../crates/aequora/examples/realworld_stress.rs) accepts `--respect-admission` to pace a shared tenant at 56 exchanges/s with at most two outstanding exchanges, bounded by client count. Mixing this preset with either explicit control fails input validation. `TenantAdmission::acquire` holds a semaphore permit before consuming a single governor token. All legitimate clients share this budget through final drain. Missed slots expire. Adversarial offers use a distinct tenant.

The 40-second eight-client [control pair](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) observed 220 rate denials in the raw case and zero under the preset. The server retains its rate and burst settings. Multiple generators sharing a tenant must divide its budget. Fleet capacity and production fairness remain open (AEQ-INV-LOAD001–009).

## ARM64 host qualification

On the [ARM64 host](benchmarking-capacity-planning-completion.md#arm64-host-qualification), `TenantAdmission` at 56 exchanges/s and two concurrent permits acknowledged 8,440 operations in the requested 40-second profile. The raw control acknowledged 10,084. Both recorded zero rate denials. The raw control averaged about 62.4 exchanges/s. The earlier listener counters and the two failed local saturation runs remain the evidence for overload. Compare the actual offered exchange rate, client retries and listener denials before accepting an unpaced run. Fleet-wide coordination across generators and target tenant pressure remain open (AEQ-INV-LOAD001–009).
