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
