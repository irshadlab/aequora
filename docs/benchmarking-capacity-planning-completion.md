# Part 47 benchmarking and capacity-planning completion

Governing specification is [Part 47](../sys-arch/47-benchmarking-performance-regression-capacity-planning-workload-modeling-scalability-testing-production-sizing-architecture.md).

The Part 47 architecture is implemented as three neutral layers. `aequora-workload` owns seeded,
versioned, bounded workload descriptions and the eight recommended v1 scenario artifacts.
`aequora_testkit::benchkit` owns immutable run manifests, correctness profiles, tail-latency and resource
results, compatibility-aware regression decisions, production-target guards, and capacity
estimates whose evidence is explicitly measured, interpolated, extrapolated, or unknown.
`aequora_testkit::loadgen` owns bounded stateful virtual clients, visible offered/admitted/accepted/rejected
accounting, and an incremental correctness oracle. Runtime adapters can drive actual HTTP,
PostgreSQL, SQLite, Stoolap, device, multi-node, or network-emulation runs without coupling those
products to the reusable contracts.

The implementation deliberately publishes no capacity number. The CLI reports `Unknown` and
`Not Yet Certified` until an environment-bound result bundle exists; even a measured estimate is
not marked certified by the reusable estimator. Production execution is denied unless a host
supplies an allowlist, rate cap, isolated tenant, and operator confirmation.

Executable evidence includes `AEQ-INV-BENCH001` through `AEQ-INV-BENCH010`, the
`BenchmarkingFull` conformance profile and tests 154–163, the Part 47 testkit contract, and
`cargo xtask check benchmarking`. The architecture gate verifies the eight workload
files, neutral dependency boundary, CLI safety behavior, registry parity, focused unit tests, and
conformance/invariant coverage.

Dedicated PostgreSQL/Neon scalability, soak, failure-degraded, real-device mobile, multi-region,
air-gapped hardware, flamegraph, heap, and release-capacity runs remain environment-bound evidence.
They cannot truthfully be manufactured by a repository-only test. Their results fit the implemented
manifest and result schemas and may be attached to Part 30 certification only after execution in a
controlled environment.

The December 20, 2026 continuation passed `cargo xtask check benchmarking` and
`cargo xtask check performance` after the reviewed governance and promotion
changes. Fresh PostgreSQL integration tests and the real Stoolap HTTP pairing
also passed. These are functional and workload-contract checks. Production
throughput, saturation and soak measurements remain open for the intended deployment.

On December 21, 2026, `cargo xtask check benchmarking` and
`cargo xtask check performance` passed after migrations 76–78 and the related
admin/provider changes. The functional PostgreSQL and Stoolap contracts and
local physical PITR drill passed too. Production offered-load campaigns,
throughput, saturation, soak and certified capacity measurements remain open.

December 22 benchmarking and performance gates passed after scoped classification and retention lookup changes. Fresh hosted authority qualification (324.70 s), attendance journal/snapshot coverage (112.28 s) and Stoolap lost-reply pairing (86.95 s) are functional suite elapsed times, with migration and setup included. Production workload throughput, capacity saturation and soak acceptance remain deployment gates.

## December 22 bounded attendance workload

The ignored `attendance_classification_bounded_workload` example fixture runs through normal PostgreSQL authority commits, bounded classification pages and verified snapshot publication. The local sequential 256-event attendance workload committed 256 operations in 1.300 s (about 197 operations/s), classified two 128-event pages in 0.522 s (about 490 events/s), and created/classified the verified snapshot in 0.041 s. Repeating the workload for 32 rounds on a fresh disposable PostgreSQL database completed 8,192 commits, 8,192 journal classifications and 32 verified snapshots in 47.77 s with zero failed rounds. The disposable repeat database was removed. These are local synthetic measurements, with production workload and sustained soak qualification still open. Reproduce one round with `AEQUORA_TEST_POSTGRES_URL` pointing to a disposable local database and `cargo test --locked -p aequora --features postgres,stoolap,testkit --example school_erp attendance_classification_bounded_workload -- --ignored --nocapture`.

Environment fingerprint for the synthetic workload: local x86_64 Intel Core i3-1115G4, 2 physical cores / 4 threads, 7.5 GiB RAM, PostgreSQL 18.7 on loopback, Rust 1.99.1 debug test profile, pool size 2, single sequential client. Concurrent build/verification tasks ran on the host; no production sizing or resource-isolation claim is made.

All repository benchmarking/performance, architecture, database-neutrality and focused correctness gates passed. Hosted custody and Stoolap pairing elapsed times (429.74 s and 77.71 s) measure functional qualification including setup, with production throughput and long soak remaining external gates.

## December 26 repeated attendance run

A fresh disposable PostgreSQL 18.7 loopback run completed 74 consecutive attendance rounds in 121.71 seconds, with 18,944 authority commits, 18,944 journal classifications, 74 verified snapshots and zero failed rounds. The single-client debug workload is a bounded integration run. Production saturation, soak duration and acceptance thresholds remain deployment gates. The run used the existing ignored school ERP workload in a fresh database, stopping after 120 seconds at a completed round or 128 rounds, whichever came first. The database was removed.

## December 26 runtime qualification

[realworld_server](../crates/aequora/examples/realworld_server.rs) accepts `AEQUORA_STRESS_POSTGRES_URL=postgresql://127.0.0.1:PORT/aequora_stress_disposable` for loopback testing against a dedicated migrated, initialized serving authority. Use `PGUSER` for the local role and the same fresh `AEQUORA_STRESS_AUTH_KEY_HEX` in both processes. Omission selects ephemeral memory. Build with `postgres,axum,http-client,stoolap,testkit`.

Set `HOST=127.0.0.1` and `PORT=48446` for this example. Local debug `realworld_stress --url http://127.0.0.1:48446 --duration 180 --concurrency 6 --batch-size 8 --adversarial-clients 1` ran for 180.89 s with 3,694 exchanges, 29,552 operations, zero errors, zero conflicts and all 4,790 adversarial requests rejected. Throughput was 163.37 operations/s. Exchange latency p50/p95/p99 was 242.00/423.47/631.61 ms with zero dropped samples. The loopback listener drained cleanly. This synthetic workload used independent keys and in-memory Stoolap clients. Production contention, network, durability, duration, tail budgets and release-mode capacity remain open (`AEQ-INV-BENCH001`–`010`).

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

The [loopback harness](../crates/aequora/examples/realworld_stress.rs) accepts `--qualify MIN_OPERATIONS_PER_SECOND MAX_P99_MS`. Build both examples as in the December 26 record. Start the server with the explicit disposable database URL, provide the same freshly generated authentication key to the workers and set `--url` to the listener. The policy requires functional verification, acknowledgements, full-duration measurement, complete successful exchange samples, zero unhandled or transient failures, and rejection of all attempted adversarial requests. Configured adversarial workers must produce traffic. JSON schema `aequora.loopback.v1` records the policy, observations and verdict before threshold rejection. Throughput counts acknowledged operations. Latency measures successful exchanges. Conflict, deferral and retry counts are separate. Only acknowledgements enter throughput. Conflicts are a separate disposition. See the subsequent independent database checks. All runs below used the isolated local PostgreSQL authority, synthetic data, in-memory Stoolap clients and one adversarial client. The figures use debug builds.

| Requested seconds | Clients × batch | Hot keys | Minimum interval per client | Acknowledged | Operations/s | p99 ms | Transient | Result |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 300 | 8 × 8 | 0 | Unpaced | 56,296 | 186.52 | 812.17 | 0 | Pass |
| 45 | 6 × 4 | 16 | Unpaced | 6,016 | 129.30 | 137.61 | 2,967 | Fail |
| 45 | 6 × 4 | 16 | 125 ms | 4,206 | 93.15 | 165.56 | 0 | Pass |
| 90 | 8 × 8 | 0 | 125 ms | 16,104 | 177.80 | 813.60 | 0 | Pass |

Reproduce the contention pair with `--duration 45 --concurrency 6 --batch-size 4 --hot-keys 16 --adversarial-clients 1 --qualify 10 4000`, then add `--interval-ms 125`. The scheduler and transport diagnostics informed the pacing trial. Only pacing differed between the two 45-second cases. The eight-client runs used `--qualify 60 3000`. The 301.83-second observation contained 7,037 exchanges and rejected all 7,110 attacks. The paced contention run recorded 4,190 conflicts and rejected all 1,765 attacks. The paced eight-client run rejected 2,194/2,194. No samples were dropped. These thresholds apply to this local experiment. The December 26 harness had a 300-second ceiling. Pending work includes hour-scale soak, regional load and production capacity open (AEQ-INV-BENCH001–010).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

**Hot-key trial.** The local PostgreSQL writer and six in-memory Stoolap clients exercised a 16-key working set, batch size four, minimum interval 125 ms, and one adversarial client. Run `realworld_stress --duration 300 --concurrency 6 --batch-size 4 --hot-keys 16 --adversarial-clients 1 --interval-ms 125 --qualify 10 4000` against the previously described loopback SQL harness.

| Sample | Observed result |
| --- | --- |
| Elapsed, throughput | 300.895 s including drain, 27,742 acknowledged operations, 92.20 operations/s |
| Successful exchanges | 13,867 samples, zero dropped |
| Exchange latency | p50 47.286 ms, p95 86.918 ms, p99 173.024 ms |
| Conflicts | 27,726 reported separately. Throughput measures acknowledgements. |
| Retry and drain | Zero unhandled errors, zero transport, scheduler and store retries, clean server shutdown |
| Adversarial traffic | 10,986 of 10,986 rejected |

The independent service trial `six_clients_complete_a_bounded_provider_run` completed 6,000 Ed25519 signatures with one shared TLS client and six asynchronous callers. It used the active pinned version after disabling the earlier version. Every response verified. The run took 33.045 s, about 181.57 signatures/s. Per-request p50, p95 and p99 were 33.404, 47.131 and 58.697 ms. The endpoint and load generator shared one machine. These two experiments ran separately.

The unpaced hot-key retry failure still counts against saturation qualification. Production sign-service quotas, target hardware, independent load generation, real key distribution, sustained mixed workloads, failover under load and the owner’s accepted thresholds remain outstanding (AEQ-INV-BENCH001–010).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

`HarnessConfig::validate_soak` admits loopback trials up to 3,600 seconds. Beyond 300 seconds, supply positive pacing and qualification thresholds and run functional verification. The harness rejects duplicate durations and projected sample loss. Each client's budget includes the ceiling of duration over interval and all 20 drain attempts. The existing 200,000-sample cap and final outbox drain still apply. `extended_runs_require_pacing_and_complete_sample_capacity` admits six clients at 125 ms for an hour and rejects seven. The older 300-second ceiling describes the preceding revision.

The local debug run used a disposable PostgreSQL writer and six in-memory Stoolap clients on one machine. The command was `realworld_stress --duration 360 --concurrency 6 --batch-size 4 --hot-keys 16 --adversarial-clients 1 --interval-ms 125 --qualify 10 4000` with a private loopback URL. It passed in 361.128 s including drain. All 14,531 successful exchanges had latency samples. p50, p95 and p99 were 60.796, 183.476 and 318.136 ms. The engine acknowledged 29,070 operations at 80.50/s and reported 29,054 conflicts separately. The adversarial client made 11,280 attempts, all rejected. Errors, transient failures, dropped samples and transport, scheduler and store retries were zero. The listener drained and exited 0. Other builds were active on this host.

**Remaining and environment gates.** The hour limit has configuration coverage. The executed six-minute run uses a conflict-heavy synthetic workload. The earlier unpaced failure remains relevant. Production acceptance requires representative mutation rates, physical storage, network conditions, tail budgets, saturation, sustained duration and recovery on the release build (AEQ-INV-BENCH001).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

[realworld_stress](../crates/aequora/examples/realworld_stress.rs) records each successful provisional submission as one offer. It records acknowledgements, rejections and conflicts separately from `engine.run_once()`. The server assigns each result to one category in `crates/aequora-server/src/lib.rs`. Acknowledgements include safe retries. The earlier 29,070 acknowledgements and 29,054 conflicts were separate counts.

With `--qualify MIN_ACK_PER_SECOND MAX_P99_MS`, the harness additionally requires zero permanent rejections and exact reconciliation of outcome counts to offers after drain. Existing functional, duration, sample, fault and attack checks apply. Optional `--max-conflict-bps N` accepts one integer from 0 to 10000 and requires qualification. The gate compares conflicts × 10000 with offers × N using u128. The v1 JSON adds offered, acknowledged, rejected and maximum_conflict_bps. The operations field retains acknowledgement semantics. The aggregate check alone cannot identify a missing ID offset by a duplicate.

### Disposable PostgreSQL and Stoolap measurements

A local debug build used the existing loopback server with a dedicated PostgreSQL writer, shared fresh authentication material and ephemeral Stoolap clients. Every row used one adversarial client, functional verification, a 4000 ms p99 limit and batches of fresh IDs except for the explicitly shared keys. The durations include final drain. The workload excludes functional setup.

| Requested seconds / clients × batch / interval | Offered | Acknowledged | Conflicts | Acks/s | p50 / p95 / p99 exchange ms | Blocked / attempted |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| 420 / 8 × 4 / 250 ms | 50,752 | 50,752 | 0 | 120.52 | 79.869 / 286.400 / 412.782 | 13,606 / 13,606 |
| 40 / 6 × 4 / 125 ms, 16 hot keys | 7,352 | 3,684 | 3,668 | 91.10 | 33.786 / 132.166 / 179.636 | 1,518 / 1,518 |
| 25 / 4 × 8 / unpaced | 6,000 | 6,000 | 0 | 238.03 | 108.908 / 157.060 / 257.268 | 914 / 914 |

Use the existing SQL setup and `--adversarial-clients 1` with these arguments in order.

```text
--duration 420 --concurrency 8 --batch-size 4 --interval-ms 250 --qualify 20 4000 --max-conflict-bps 0
--duration 40 --concurrency 6 --batch-size 4 --hot-keys 16 --interval-ms 125 --qualify 5 4000 --max-conflict-bps 5000
--duration 25 --concurrency 4 --batch-size 8 --qualify 10 4000 --max-conflict-bps 0
```

Wall times were 421.125, 40.440 and 25.207 s. All 12,688, 1,838 and 750 exchanges had samples. All three runs had zero errors, transient failures, retries, permanent rejections and dropped samples. The listeners exited cleanly. Conflicts accounted for 49.89% of hot-key offers. A 50% limit was chosen for this synthetic contention case.

Before and after each run, a separate PostgreSQL reader counted `aequora_applied_operations`, `aequora_sync_events`, `aequora_audit_log` and the applied/event join on tenant, scope and operation with matching version and sequence. Each count increased by 50,753, 3,685 and 6,001 respectively, including one functional write per run. A six-second probe also matched 576 acknowledgements plus one setup write. No other application writer shared the workload database.

**Remaining.** The paced run used the same machine as the listener and other builds. Independent generators, actual production mix, target storage, tail budgets, sustained release soak and failure under peak load require fleet evidence. The earlier unpaced hot-key failure remains open. The unpaced run above used independent keys (AEQ-INV-BENCH001–010).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

Built the listener and clients with `cargo build --release --locked --offline -p aequora --features postgres,axum,http-client,stoolap,testkit --example realworld_server --example realworld_stress`. A private disposable PostgreSQL writer accepted requests over loopback from the release server. The in-memory Stoolap clients used fresh synthetic inputs. The paced, unpaced and contention clients all ran functional admission first. The qualification policy requires zero transient faults, complete exchange samples, zero rejected legitimate offers and full adversarial refusal. Thresholds were set before each run.

| Profile | Seconds including drain | Offers | Acknowledged | Conflicts | Ack/s | Exchange p99 ms | Disposition |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Eight clients, four operations every 200 ms | 481.429 | 76,164 | 76,164 | 0 | 158.20 | 105.560 | Failed, one transient storage response and transport retry |
| Six clients, four operations every 250 ms | 390.709 | 37,196 | 37,196 | 0 | 95.20 | 138.582 | Passed, all 9,299 exchanges sampled, 18,022 adversarial attempts denied |
| Six clients, 16 shared keys | 45.159 | 8,568 | 4,292 | 4,276 | 95.04 | 31.040 | Passed within 5,000 basis points |
| Four clients, unpaced batch of eight | 20.876 | 11,232 | 11,232 | 0 | 538.03 | 134.874 | Failed, 525 transient errors with 513 scheduler and 12 transport retries |
| Four clients, eight operations every 150 ms | 30.393 | 6,304 | 6,304 | 0 | 207.41 | 218.823 | Passed, 788 samples and 1,373 adversarial attempts denied |
| Three clients, forced zero conflict limit | 8.021 | 600 | 308 | 292 | 38.40 | 109.507 | Expected refusal despite adequate rate and latency |

Use one `--adversarial-clients 1` flag per trial. Each line below is a separate set of arguments to the stress executable with a private loopback `--url`. Server setup, functional checks, outcome meanings and the four independent SQL counts appear in the preceding section.

```text
--duration 480 --concurrency 8 --batch-size 4 --interval-ms 200 --qualify 40 2000 --max-conflict-bps 0
--duration 390 --concurrency 6 --batch-size 4 --interval-ms 250 --qualify 40 2000 --max-conflict-bps 0
--duration 45 --concurrency 6 --batch-size 4 --hot-keys 16 --interval-ms 125 --qualify 10 2000 --max-conflict-bps 5000
--duration 20 --concurrency 4 --batch-size 8 --qualify 30 2000 --max-conflict-bps 0
--duration 30 --concurrency 4 --batch-size 8 --interval-ms 150 --qualify 30 2000 --max-conflict-bps 0
--duration 8 --concurrency 3 --batch-size 4 --hot-keys 16 --interval-ms 160 --qualify 5 4000 --max-conflict-bps 0
```

The six-client paced profile recorded p50 11.278 ms and p95 50.664 ms. No retries, error, sample loss or legitimate rejection occurred in that profile. All six listeners drained cleanly. Each profile's SQL deltas matched the acknowledgements plus a setup write. The additional count joined applied operations and events on tenant, scope and operation with matching sequence and entity version. The short unpaced run returned an overload signal with a one-second retry hint. The paced retry used the same batch size at a reduced offered rate. It did not replace the failed run. Two additional post-promotion application workloads are in [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

**Remaining.** A repeatable retry-free envelope for the eight-client and unpaced profiles remains open. The loopback generator and authority shared one machine with other activity. A production claim requires a signed target build, separate generators, production datasets and network shape, owner-defined duration and budgets, an extended soak, and failure injection under sustained traffic (AEQ-INV-BENCH001–010).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The [release listener](../crates/aequora/examples/realworld_server.rs) reports absolute admission counts after drain. Its configured policy allows 64 exchanges per second with a 128-exchange tenant burst. The [generator](../crates/aequora/examples/realworld_stress.rs) reports typed overloads, deadline and storage errors, retry hints and the requested tenant budget. Every legitimate device shares one pacing deadline. It covers initial work, SDK retries and final drain. Expired slots never accumulate into catch-up traffic. The adversarial identity uses a separate tenant. The original gates continue to require a functional check, no transient errors, complete latency samples, reconciled offers, bounded p99 and successful adversarial rejection.

All runs below used optimized binaries, loopback HTTP, synthetic tasks and the private PostgreSQL writer with local Stoolap stores. An exchange may carry multiple operations. Timings include drain.

| Profile | Acknowledgements | Conflicts | Acks/s | Exchange p99 ms | Transport and scheduler retries | Verdict |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| Four clients × 8 unpaced, 20 s, baseline | 11,216 | 0 | 556.79 | 50.73 | 39 and 1,882 | Failed |
| Same workload with admission counters | 11,264 | 0 | 555.44 | 133.24 | 11 and 520 | Failed |
| Four clients × 8, shared 56/s, 20 s | 8,328 | 0 | 413.29 | 87.45 | 0 and 0 | Passed |
| Same 56/s policy repeated | 8,464 | 0 | 418.28 | 31.33 | 0 and 0 | Passed |
| Eight clients × 4, 200 ms, 480 s, baseline | 75,636 | 0 | 157.17 | 244.32 | 0 and 0 | Passed |
| Same 480 s workload with counters | 76,372 | 0 | 158.73 | 51.40 | 0 and 0 | Passed |
| Eight clients × 6, 32 hot keys, 320 s | 38,068 | 38,036 | 118.64 | 98.99 | 0 and 0 | Passed |

**Reproduction.** Use the preceding release build, credential and listener procedure. Repeat each command with a private loopback target.

```text
--duration 20 --concurrency 4 --batch-size 8 --adversarial-clients 1 --qualify 30 2000 --max-conflict-bps 0
--duration 20 --concurrency 4 --batch-size 8 --adversarial-clients 1 --qualify 30 2000 --max-conflict-bps 0 --tenant-exchanges-per-second 56
--duration 480 --concurrency 8 --batch-size 4 --interval-ms 200 --adversarial-clients 1 --qualify 40 2000 --max-conflict-bps 0
--duration 320 --concurrency 8 --batch-size 6 --hot-keys 32 --interval-ms 200 --adversarial-clients 2 --tenant-exchanges-per-second 52 --qualify 40 2000 --max-conflict-bps 5000
```

**Failure analysis.** The unpaced repeat completed 1,408 exchanges and the listener counted 11 tenant rate refusals with zero concurrency or timeout denials. The 11 transport retries were followed by 520 SDK scheduler deferrals. The first overload had a one-second retry hint. The admission envelope for 20 seconds at an initially full bucket is 128 + 20 × 64 = 1,408. Treat this profile as an overload regression. A strict zero-retry target must specify offered load within the host budget. The two 56/s runs passed at a lower offered rate. Neither run changed the server defaults, error policy, original IDs or throughput floors.

Both original eight-client trials passed in the tenant pacing batch. The previous isolated storage failure did not recur. Its exact cause remains undetermined because the original record lacks a database error code. Both 480 s runs blocked all adversarial attempts (20,490 and 22,391). The first mixed trial was interrupted during a session change. The full repeat blocked 29,095 attempts and passed the 50% conflict ceiling. The harness uses one functional write per measured run. Readback matched the expected SQL deltas for the five passing instrumented runs. Closing counts of operations, events, audit rows and the exact operation/event join were 250,311 each. The total includes the original fixture, functional verification writes and the interrupted mixed run. The seven complete profiles accounted for 229,348 measured acknowledgements.

The on-host qualification covers these measured release profiles. Signed target hardware, independent generators, an owner-approved duration and load shape, production tenant mix and sustained regional fault injection remain open (AEQ-INV-BENCH001–010).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

[realworld_stress](../crates/aequora/examples/realworld_stress.rs) accepts `--max-in-flight N` once, with `1 ≤ N ≤ --concurrency`. Omission permits the configured number of clients. `TenantAdmission::acquire` combines concurrency control with [Part 18](backpressure-admission-fairness-overload-completion.md#managed-credentials-and-bounded-load). The client reports `max_in_flight` and `participating_clients`. Qualification requires all legitimate clients to complete a successful exchange admitted during the offer window. A drain-only exchange cannot satisfy this check. Use the same participation-aware client on each generator. Queueing for a permit or rate slot reduces achieved throughput. Exchange p99 begins at sync execution and excludes the admission wait. The duration includes final drain.

**Reproduction.** Build the release examples and prepare the disposable database as above. With the server and client on the same machine, supply the private loopback listener via `--url` and use the following arguments. The threshold is a local experiment. It has no production service-level approval.

```text
--duration 600 --concurrency 12 --batch-size 4 --interval-ms 250 --adversarial-clients 1 --tenant-exchanges-per-second 48 --max-in-flight 2 --qualify 100 2000 --max-conflict-bps 0
```

| Profile | Acknowledged | Operations/s | Exchange p99 ms | Result |
| --- | ---: | ---: | ---: | --- |
| Twelve clients, no in-flight cap, 360 s | 64,044 | 177.19 | 282.25 | Failed with four storage responses |
| Eight clients, unpaced, 40 s | 10,740 | 257.46 | 199.65 | Failed with 187 rate-limit responses |
| Twelve clients, cap two, 360 s | 64,240 | 177.61 | 64.42 | Passed the aggregate policy |
| Twelve clients, cap one, 180 s | 28,960 | 159.77 | 70.24 | Passed the aggregate policy |
| Twelve clients, cap two, 600 s | 91,288 | 150.51 | 123.29 | Passed the aggregate policy |
| Twelve clients, cap two, 60 s, rebuilt client | 10,776 | 178.62 | 63.10 | Passed with 12 of 12 participating |
| Twelve clients, cap two, 600 s, final client | 101,520 | 168.25 | 107.08 | Passed with 12 of 12 participating |

The first five profiles used the aggregate policy before the participation change. The last two qualifying runs used the release client with the participation check. The twelve-client profiles used the common settings above with the indicated duration and cap. The eight-client control used the default unpaced interval, one adversarial client, a batch of four and zero allowed conflicts. Keep its failed verdict. The earlier intermittent eight-client response lacks its own database trace. The new twelve-client storage failure has separate [Part 37](postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) evidence.

**Ten-minute repeat.** On a fresh authority the 600-second test took 606.519 seconds including final reconciliation. The client recorded 22,822 exchange latencies, including the final drain. p50 was 9.86 ms and p95 was 77.84 ms. The harness acknowledged every offer and recorded no conflicts, dropped samples, storage or admission faults, retries or errors. It blocked 26,497 of 26,497 adversarial requests. Four database counts agreed. The listener reported zero global, tenant, rate, deadline and body-timeout denials.

**Final client.** A one-second run at one exchange per second admitted one client out of twelve and ended before the minimum measurement duration. It exited unsuccessfully despite four acknowledged operations. The unit test `qualification_requires_complete_samples_and_real_attack_traffic` isolates the participation check with complete duration and a valid attack sample. The 60-second repeat took 60.328 seconds, recorded 2,694 exchanges, blocked 2,799 of 2,799 adversarial requests and passed without conflicts or retries. All twelve clients completed an exchange during the measured workload. The final JSON showed `participating_clients=12`, `passed=true` and identical offer and acknowledgement counts.

**Ten-minute repeat with per-client admission.** The final release binary used the exact command above on a second fresh synthetic authority. All 12 legitimate clients made progress. The client recorded 101,520 offers, 101,520 acknowledgements, 25,380 completed exchanges, 25,380 samples, 0 conflicts and 0 transient errors in 603.400 seconds. Exchange p50, p95 and p99 were 12.07, 54.15 and 107.08 ms. The server rejected 26,836 of 26,836 adversarial attempts. Local architecture and CLI builds ran concurrently. [Reconciliation](postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) records the durable counts. The qualification used the same 100 operations/s floor, 2,000 ms p99 ceiling, complete samples and zero allowed conflicts.

**Production gate.** These synthetic same-host PostgreSQL and in-memory Stoolap measurements use a closed-loop generator. Other builds ran on the same machine. Independent generators, signed hardware and storage, real tenant skew, an approved duration, failover under load and repeated target-scale release results remain necessary for `AEQ-INV-BENCH001`–`BENCH010`.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

The [release client](../crates/aequora/examples/realworld_stress.rs) and [SQL listener](../crates/aequora/examples/realworld_server.rs) ran on one host against disposable PostgreSQL. Each profile used one adversarial client, four operations per exchange, a zero-conflict limit and a 2,000 ms exchange p99 ceiling. All offered operations were acknowledged, every client participated and all adversarial offers were blocked. These are individual local runs (AEQ-INV-BENCH001–010).

| Legitimate clients | Requested window | Shared exchanges/s | Outstanding limit | Acknowledged | Ops/s | p99 ms | Blocked attacks | Result |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 8 raw | 40 s | unrestricted | 8 | 10,636 | 263.91 | 71.17 | 1,867 | Failed, 220 rate denials |
| 8 respecting admission | 40 s | 56 | 2 | 7,836 | 194.83 | 95.70 | 1,821 | Passed |
| 8 respecting admission, listener gate enabled | 40 s | 56 | 2 | 7,920 | 196.91 | 88.71 | 1,827 | Passed |
| 12 with permits | 360 s | 48 | 2 | 62,916 | 174.06 | 82.16 | 16,369 | Passed |
| 12 without a permit cap | 360 s | 48 | 12 | 60,616 | 167.08 | 543.05 | 14,959 | Passed |

**Reproduction.** Prepare the disposable authority described above. Use a fresh listener per profile and capture stderr. Supply the private loopback URL. The first line exercises saturation and the second enables client pacing. The twelve-client lines use the same interval and tenant budget.

```text
--duration 40 --concurrency 8 --batch-size 4 --adversarial-clients 1 --qualify 50 2000 --max-conflict-bps 0
--duration 40 --concurrency 8 --batch-size 4 --adversarial-clients 1 --qualify 50 2000 --max-conflict-bps 0 --respect-admission
--duration 360 --concurrency 12 --batch-size 4 --interval-ms 250 --adversarial-clients 1 --tenant-exchanges-per-second 48 --qualify 100 2000 --max-conflict-bps 0 --max-in-flight 2
--duration 360 --concurrency 12 --batch-size 4 --interval-ms 250 --adversarial-clients 1 --tenant-exchanges-per-second 48 --qualify 100 2000 --max-conflict-bps 0
```

**Verdict.** Require client success, complete samples, zero conflicts, zero transient outcomes and a clean listener drain. Start the dedicated SQL listener with `--require-clean-commits`, send SIGTERM after the client exits, and require server exit zero and `postgres_tx_b_failures=0`. A missing shutdown record leaves the trial unverified. The first two eight-device trials and both twelve-device trials used the observer before the exit check was added. Their captured stderr showed zero `postgres_tx_b_failure` events. The final eight-device repeat exercised the exit check. For the raw trial the listener independently counted 220 rate denials, matching 220 transport retries. The scheduler also deferred 10,735 times. This run failed despite successful drain. The eight-device and twelve-device original failures above retain their verdicts.

**SQL reconciliation.** Counts of applied operations, sync events, audit records and their exact identity/version/sequence join matched after every run. The uncapped repeat on a fresh authority had 60,618 in each, including the seed and functional probe. Exchange latency excludes the wait for pacing. The permit cap bounds work queued behind one scope head. These results cover same-host contention. Repeat at approved duration and scale on the target fleet with separate generators and verify database lock waits, tenant mixes and replica lag.

**Fault controls.** Hold the active tenant/scope row in `aequora_scope_sequences` using `SELECT … FOR UPDATE` from a separate connection after the sequence reaches 12. Keep the test workload on one scope, release via rollback and capture [Tx B events](observability-production-telemetry-completion.md#scope-locks-and-load-qualification). With one device at 250 ms, a 4.1 s hold exhausted three one-second lock waits. The client observed a storage fault and transport retry, then drained 212 operations. Ledger, journal, audit and join counts ended at 214 including setup. The client failed qualification. [Atomicity evidence](postgresql-neon-authority-completion.md#scope-locks-and-load-qualification) records the rollback and duplicate checks.

A fresh authority with a 1.25-second hold recorded one `55P03` and one full replay. The client acknowledged 260/260, counted zero transient errors and exited successfully. All four SQL counts reached 262 including setup. The listener recorded `postgres_tx_b_failures=1` and exited with code one. The combined verdict is **failed**. The clean eight-client repeat showed zero at both boundaries. Use a fresh disposable authority or target the exact active key. A preliminary hold with two existing scopes produced zero timeouts and provided no contention evidence.

## ARM64 host qualification

The supplied ARM64 Linux host ran a synthetic PostgreSQL 18 authority and Stoolap clients built from `42c6625`. Both the listener and generator used loopback. The two existing application services provided a restart guard. The supervisor checked their active state, PIDs, restart counts, available memory and disk during each trial. A health change aborted the workload.

| Trial | Acknowledged | Ops/s | p99 ms | Rate denials | Failed Tx B attempts | Verdict |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Eight, 40 s with shared pacing | 8,440 | 208.90 | 18.706 | 0 | 0 | Pass |
| Eight, 40 s raw | 10,084 | 249.52 | 225.183 | 0 | 0 | Pass |
| Twelve, 360 s, 48 exchanges/s with twelve permits | 65,420 | 180.64 | 105.481 | 0 | 0 | Pass |
| Twelve, 360 s, 48 exchanges/s with two permits | 65,508 | 180.89 | 43.345 | 0 | 0 | Pass |

Use the four [qualification profiles](#scope-locks-and-load-qualification) with `--require-clean-commits` for every server. Capture both exit codes after drain. Run each profile with a fresh authentication key, a single tenant and four operations per exchange. Each database starts with one seed. Functional verification adds one operation per complete profile. Check operation, event, audit and exact joined counts after each drain. A load generator running on the database CPU shares its processing budget. The evidence describes one host with pinned processes, one adversarial client and synthetic records (AEQ-INV-BENCH001–010).

The paced run rejected all 1,867 attacks and the raw run rejected all 1,641. Both showed zero scheduler, transport and store retries. The raw generator completed 2,521 exchanges in just over 40 seconds, averaging about 62.4/s. The prior local raw run recorded 220 rate denials and the earlier one recorded 187. Keep those failures. A generator whose responses slow down naturally offers fewer exchanges. The raw pass alone gives no assurance that a faster generator will stay inside the 64/s budget.

**Interrupted run.** The first run used a 1,500 MiB virtual address limit per process. The first twelve-client generator exited on allocation failure and produced no verdict. Its listener recorded zero failed Tx B attempts at shutdown. The two fresh profiles used a new cluster, a 4 GiB address ceiling, two allocator arenas and a combined server and client resident-memory stop at 1,550,000 KiB. The first trial’s partial data is excluded. Reported peak RSS sums two-second samples for the server and generator. PostgreSQL runs as a separate process.

**Contention.** The twelve-client profiles each used a 250 ms per-device floor. They rejected 16,310 and 16,409 adversarial requests respectively, covering every attempt. Peak combined RSS was 1,162,896 and 1,163,220 KiB. In 66 five-second samples of the uncapped rerun, one sample caught a backend waiting for a lock. All 73 samples of the two-permit run had zero lock waiters. Peak observed connections were 16 and seven. Both server counters and structured attempt traces recorded zero retries. Limiting concurrency reduced exchange p99 by 58.9% with similar throughput. Five-second sampling can miss short waits.

**Recovery.** The two eight-client runs reconciled against 8,442 and then 18,527 records in each query. The restarted twelve-client series reconciled against 65,422 and 130,931. Check applied operation, sync event, audit and exact operation/event/audit join counts. The join uses tenant, operation, entity type, entity ID, entity version, scope and server sequence. Cold PostgreSQL startup and a separate logical restore both returned 130,931 for all four queries. This tests index and record agreement on the same server.

**Remaining.** The old isolated eight-client response has no matching trace. A target workload needs approved throughput, tail limits, duration, equipment and representative tenant distribution. Independent generators and a sustained soak remain open. See [deployment evidence](deployment-topologies-completion.md#arm64-host-qualification) and the [tracker](../plan.md#arm64-host-qualification).
