# Part 46 observability completion

Governing specification is [Part 46](../sys-arch/46-observability-metrics-tracing-logging-slos-alerting-production-telemetry-architecture.md).

Part 46 extends `aequora-observability` with a vendor-neutral production contract rather than
binding core synchronization to a collector or monitoring product. Stable metric identities and
closed attribute keys prevent unbounded labels. Structured fields are classified and sanitized
before retention. Request, trace, correlation, and operation identities remain separate.

The bounded queue uses non-blocking admission, priority-aware eviction, finite batches, and
self-metrics. Export failure drops telemetry only; it cannot roll back Tx A, Tx B, Tx C, or hold an
authority transaction. `NoopMetrics` and disabled/local-only export modes preserve zero-telemetry
operation.

Sampling policy always retains critical security hints, can retain errors/slow traces, and rejects
sensitive remote traces. Monotonic timers measure latency. SLO eligibility distinguishes accepted
and infrastructure outcomes from validation, authorization, conflicts, and business decisions.
Stable alert definitions require owner, actionable condition, bounded grouping, and runbook.
`AequoraConfig` carries and validates `ObservabilityConfig`, so the same bounded production defaults
participate in strict RON parsing and every named deployment profile.

Reference assets under `deploy/observability` provide validated SLO/alert catalogs, five initial
dashboards, Prometheus-compatible rules, collector guidance, and runbooks. The operational CLI
provides bounded summary/metric-catalog output and explicitly falls back from expired traces to the
durable ledger, journal, audit, jobs, and authority metadata.

## Executable evidence

The optional `aequora-server/prometheus` feature provides
`aequora_server::prometheus::PrometheusMetrics`. Register a shared instance through the existing
observer hooks and serve its `render()` result with `PrometheusMetrics::CONTENT_TYPE` from a
host-controlled scrape endpoint. The observer records server exchange and bootstrap outcomes and
durations. It also accepts catalog observations through `MetricsSink`, checks the series budget,
and aggregates latency in fixed-memory buckets.

`aequora_observability::BoundedTelemetryQueue` and `SloCatalog` own the bounded queue and SLO
definitions. `observability_production_contracts` and `cargo xtask check observability` exercise
the production telemetry contracts. `ObservabilityFull` (83) binds tests 144–153 to
`AEQ-INV-OBS001`–`OBS010`.

## Remaining / Left & Environment Gates

**Repository and host integration.** The host chooses the scrape endpoint, trace and log exporters,
metric retention, SLO values, and alert delivery. Checked-in catalog and dashboard assets provide
the integration contract.

**Environment.** Validate live telemetry delivery and redaction, capacity and failure isolation
under the destination's actual resource limits, plus alert routing and operator response.

## December 27 provider custody and recovery

The workload sample schema retains separate scheduler, local store and transport retry counts. The provider probe logs only elapsed time, sample count and aggregate latency. In the isolated 300-second run, samples every minute observed 14 database sessions including the sampler, with 5,488, 10,885, 16,526, 22,141 and 27,744 journal events. Database size went from 24,622,783 bytes at minute one to 68,671,167 at minute five. The observations include functional verification and background database activity. They do not isolate per-event storage cost. Production dashboards, provider audit correlation, alerts and hour-scale trend acceptance remain open.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The worker and collector send `READY=1`, `WATCHDOG=1` and `STOPPING=1` to the local service manager. Tests cover ordering, owner PID checks and manager loss. A real PostgreSQL drill exercised both binaries. These signals cover serving-loop progress. The fleet owner must still monitor successful claims, request outcomes, expiry, replacement and alert escalation. See [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-OBS001). The user manager recorded advancing heartbeats for both admitted processes and a restart counter of one for the killed worker.

The same signed roles exercised actual watchdog updates in a temporary manager. Production fleet telemetry and role renewal still require operator acceptance. See [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 47](benchmarking-capacity-planning-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The loopback JSON now names each acknowledgement, conflict and permanent rejection counter. The manager drill confirmed watchdog progression under fresh worker and collector PIDs. Production alerts must still correlate admission failures, staging deadlines, drain time and workload tails across the fleet. See [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The release run retained exchange samples, acknowledgement and conflict counts, separate retry classes and database deltas. A listener can drain cleanly even when the zero-transient gate fails. Keep the eight-client retry and the overload result in the qualification record. Alert deployment across hosts still requires rollout evidence. See [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 45](deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The stress host prints aggregate global admission, tenant concurrency, tenant request rate, handler deadline and body timeout counters on drain. With one hot tenant, 11 rate denials matched the workload transport retries. The per-run figures are in [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks). The deployment controller needs independent alarms for staged identity review failures on each real host. See [Part 45](deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Scope locks and load qualification

`SqlxPostgresBackend::with_commit_failure_observer` emits a `PostgresCommitFailure` for each failed adapter-owned Tx B attempt. [The loopback authority](../crates/aequora/examples/realworld_server.rs) counts failures and emits `postgres_tx_b_failure` via the `aequora_stress` tracing target. Capture stderr and drain the server after each trial. Match synthetic tenant, scope, operation and correlation IDs across attempts. The event carries phase, SQLSTATE when available, attempt number, retry decision and elapsed milliseconds. Errors already reduced to a store error can report `none`. The formatter filters unrelated targets. Statements, payloads, credentials and raw database messages are excluded.

The `--require-clean-commits` option checks the total failure count at graceful shutdown. A recovered timeout produced one event, a successful client result and an unsuccessful listener exit. A forced 4.1-second hold yielded three `scope_sequence` events with the same four IDs and code `55P03`. Only attempts one and two had `retrying=true`. Keep IDs out of metric labels. Use `scope_sequence_retries()` for aggregate pressure. The older isolated eight-client storage response has no matching trace. Production export, access control, retention and alert routing remain operator gates (AEQ-INV-OBS001–010). [Trial record](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification)

## ARM64 host qualification

The [host trial](benchmarking-capacity-planning-completion.md#arm64-host-qualification) correlated admission counters, generator JSON and the drained `postgres_tx_b_failures` count. One interrupted process lacked a JSON verdict. The harness excluded it. Across the four completed runs the listener observer saw no failed attempts. Checks at two-second intervals compared both neighboring service identities, restart totals and active states against the baseline. This exercises host failure attribution under AEQ-INV-OBS001–010. Customer SLOs and actual pager acknowledgement require the monitored deployment.

The [ARM64 collector](deployment-topologies-completion.md#arm64-host-qualification) passed `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` on a fresh loopback authority. It rejected a substituted credential during live renewal and returned ready with the replacement. The operator still owns destination approval, production bearer custody and alert acknowledgement.
