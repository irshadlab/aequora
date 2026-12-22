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
