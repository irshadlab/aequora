# Part 48 testkit, verification, fault injection, and quality-gate completion

Governing specification is [Part 48](../sys-arch/48-testkit-verification-fault-injection-property-model-integration-e2e-release-quality-gates-architecture.md).

Part 48 is implemented by extending the existing neutral verification layers instead of creating
parallel substitutes. `aequora-testkit` now exposes a seeded `TestContext`, simulated wall and
monotonic clocks, deterministic test-only identifiers, a one-shot fault schedule covering the
Tx A/B/C and migration/snapshot boundaries, reviewed golden-fixture digests, and bounded RON test
profiles. Production crates have no normal dependency on testkit; the public facade keeps its
legacy `testkit` feature spelling as an empty example compatibility switch backed by a
dev-dependency.

`aequora_adapter_sdk::certification::verification` owns the database-, runtime-, and transport-neutral release
contracts: profile-specific required suites, evidence-bound gate results, release-blocking
decisions, explicit expiring waivers, seeded verification reports, and typed invariant-to-test
coverage maps. The existing `aequora_testkit::model` remains the executable semantic oracle and continues
to provide bounded exploration plus versioned RON failure-trace replay. The CLI now validates
quality manifests and reports and accepts `verify replay` as the architecture spelling for model
trace reproduction.

Executable evidence includes `AEQ-INV-VERIFY001` through `AEQ-INV-VERIFY010`, conformance profile
`VerificationFull` and tests 164–173, the four bounded configurations under `config/test/`, the
Part 48 quality-gate fixture and contract suite, and `cargo xtask check verification`.
The structural gate also exercises the existing property, model, Tx/fault, bootstrap, scope,
tenant-isolation, tombstone, ambiguous-commit, CLI, registry, and invariant suites.

Real PostgreSQL/Neon services, hard process kills against physical SQLite/Stoolap filesystems,
mobile devices, cross-platform runners, long fuzz campaigns, HA/failover, load/soak, backup/PITR,
air-gapped hardware, and release-candidate artifact qualification remain environment-bound
evidence. The implemented manifests represent those results explicitly; they are never reported
as passed merely because repository-only tests succeeded.

## December 27 provider custody and recovery

`cargo test --offline --locked -p aequora-http --features custody --lib` runs the offline admission, version-floor, strict verification, inventory and transport tests including the existing HTTP listener cases. `cargo xtask check security` now includes the offline custody subset. The opt-in tests require disposable endpoints and raw, independent pins. Run the following only in a private qualification environment.

1. Start an isolated TLS Transit mount at `/v1/transit`. Generate non-exportable Ed25519 key `aequora-scan`, then rotate once. Supply `AEQUORA_TEST_TRANSIT_ORIGIN`, `AEQUORA_TEST_TRANSIT_CA` (PEM path), `AEQUORA_TEST_TRANSIT_TOKEN_FILE` (private file holding the exact sign-only token with no newline) and `AEQUORA_TEST_TRANSIT_PIN_1` and `AEQUORA_TEST_TRANSIT_PIN_2` (standard Base64 public keys). Select one version at a time in `AEQUORA_TEST_TRANSIT_VERSION`. The signer test exercises the exact version twice, wrong credentials and wrong local pin.
2. Create two fresh, private, empty HTTPS fixture roots. Supply `AEQUORA_TEST_LEDGER_CA` and the pairs `AEQUORA_TEST_ARCHIVE_LEDGER`, `AEQUORA_TEST_ARCHIVE_DIRECTORY`, `AEQUORA_TEST_REPLICA_LEDGER`, `AEQUORA_TEST_REPLICA_DIRECTORY`. Use distinct origins of the form `https://127.0.0.1:PORT`. Serve GET and exclusive PUT under the paths in [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery). The test deliberately replaces, damages and removes files inside both fixture trees. Use trusted disposable directories, no aliases, no deployed data. The lab used two TLS listeners with atomic exclusive create, first-write flush and fsync, 201 for success and 412 for duplicates.
3. Set the disposable provider’s minimum signing version to 2 only after both versions and the two-ledger tests pass. The version-floor test must deny v1 explicitly and allow v2. Run the load trial with version 2. Revoke the scoped credentials, shut down the disposable services and dispose of their temporary storage.

```sh
cargo test --locked -p aequora-http --features custody --lib live_transit_signs_exact_version -- --ignored
# Repeat the preceding command with the other pinned version.
cargo test --locked -p aequora-http --features custody --lib two_independent_signed_receipts -- --ignored
# After raising the signing floor, select the pinned v2 credential.
cargo test --locked -p aequora-http --features custody --lib disabled_version_cannot_silently_upgrade -- --ignored
cargo test --locked -p aequora-http --features custody --lib six_clients_complete -- --ignored --nocapture
```

All four opt-in cases passed against disposable loopback endpoints. The receipt trial used synthetic deletion evidence, real provider signatures and two distinct TLS origins. Service tenant isolation, deletion of provider-held objects, hardware-backed keys and fleet acceptance need operator evidence.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The `diagnostics` check runs four Linux file-provider regressions in `incident_custody::file_surface::tests`. The `deployment` check protects both service templates. The `benchmarking` check runs `extended_runs_require_pacing_and_complete_sample_capacity`. The focused example suites require local Unix socket access for manager disconnect, heartbeat ordering and PID routing. They passed 14 cases with the two separately selected database tests excluded from that group.

For the physical drill use a new disposable Linux PostgreSQL database. Set `AEQUORA_TEST_POSTGRES_RUNTIME_URL`, use a private temporary root, and set `AEQUORA_TEST_RETENTION_SECOND_ROOT` to a directory on a second local device. `FileCopies::register` compares device IDs when requested. Run `cargo test -p aequora-store-postgres --locked --test postgres_jobs native_job_store_preserves_atomicity_dependencies_and_leases -- --exact --nocapture`. The fixture skips when its connection variable is absent. Inspect the active result with a read-only SQL check.

```sql
SELECT count(*), count(protected_bytes),
       (SELECT count(*) FROM aequora_incident_custody_purges)
FROM aequora_incident_custody_artifacts
```

Expected and observed on the isolated authority was `1|0|1`. The registered root directories are temporary. The fixture checks body removal and receipt-only coverage before cleanup. Run held, failover, crash, backup, rotation and restore drills on actual infrastructure before release (AEQ-INV-VERIFY001 and the incident retention and deployment suites).

The ignored `neon_fenced_incident_custody_and_purge_are_real` case uses separate direct and pooled endpoints on a private branch and synthetic database. `AEQUORA_TEST_NEON_RETENTION_MS` chooses a preauthorized test fixture interval in the range 180,000–600,000 ms. The default is 180,000. At 420,000 the test still validates access before expiry, waits for actual expiry and acquires a separate purge lease capped at 180,000 ms. An expired copy request returned Forbidden in the first trial. Preserve that timing as a negative result. Validate the effect and durable SQL data together. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

`AEQUORA_TEST_NEON_DIRECT_URL` and `AEQUORA_TEST_NEON_POOLED_URL` must refer to a single private synthetic database. Run exact ignored `neon_pooled_runtime_and_direct_migration_endpoints_are_real` and `neon_fenced_incident_custody_and_purge_are_real` tests in `postgres_live` and `postgres_jobs` respectively. The accepted custody trial used `AEQUORA_TEST_NEON_RETENTION_MS=420000`. The three-minute trial expired during preparation and failed authorization. Keep that failure in the capacity evidence. The local fixture validates the original short schedule. The hosted setting chooses a reviewed retention window in advance. The application still checks database time, completed custody, actor, active holds and the current dispatch and fencing token. Parts 37 and 38 record the hosted outcomes.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The benchmarking gate selects `qualification_accounts_for_every_offer_and_bounds_conflicts`. The deployment gate selects `renewal_requires_a_full_startup_window_for_both_grants`. Both examples retain their existing negative cases. The signed process tests used separate temporary PostgreSQL databases for each role. The first worker test caught reuse of the initialized collector database. The isolated retry passed the original assertion. PostgreSQL classification, jobs and epoch witness checks ran with explicit disposable URLs. See [Part 14](data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load), [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load). Production approval, provider and duration gates remain open.

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The deployment gate includes staged unit checks, independent trust-anchor paths and `approval_evidence_changes_with_route_source_identity_or_payload`. The custody gate runs the rollover, inventory and signer domain tests. Nine custody cases and four school example cases passed. Both ignored school PostgreSQL tests were also explicitly run with a dedicated database. Four opt-in custody tests ran serially against ephemeral HTTPS fixtures, including read-only rollover reconciliation. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 15](cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials). The release drills kept both qualification failures. See [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials). Production fixture and regional acceptance remain environment gates.

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The deployment gate selects the signed route and renewal marker checks. The benchmarking gate selects `tenant_pacing_has_one_shared_deadline_and_no_backlog_burst`. The security gate includes the custody credential guards. Four loopback qualification gates and the credential separation test ran explicitly against disposable TLS endpoints. Both release examples passed their ten focused cases plus the new task review case. Fresh live PostgreSQL runs exercised task classification and an independent epoch witness. For failed stress profiles and hosted gates see [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The updated trace example uses registered `AEQ-INV-001` for idempotent authority. `randomized_reports_require_seed_and_stable_unique_test_ids` verifies a report fixture. `lost_response_after_commit_retries_to_the_same_logical_effect` independently verifies retry behavior. The four focused model, property, synchronization and gate suites passed all 44 tests.

The new stress-client tests exercise shared capacity, paced deadlines, complete sample accounting and participant coverage in [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load). The bounded workload rejected the deliberately under-served run. Role tests reject metadata that can redirect trust. The role and provider evidence is in [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load) and [Part 15](cryptographic-integrity-key-management-e2e-completion.md#managed-credentials-and-bounded-load). The PostgreSQL witness tests supplied both private URLs, and the classification suites used fresh authorities as described in [Part 14](data-governance-retention-erasure-completion.md#managed-credentials-and-bounded-load). The release gate must still collect externally authenticated evidence on the intended topology.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

[postgres_live](../crates/aequora-store-postgres/tests/postgres_live.rs) exercises `verify_advisory_lock_retry` and `verify_scope_sequence_retry` inside `authoritative_transaction_snapshot_and_compaction_are_real`. Use a dedicated disposable authority via `AEQUORA_TEST_POSTGRES_URL` and run `cargo test -p aequora-store-postgres --test postgres_live authoritative_transaction_snapshot_and_compaction_are_real`. The integration test returns early when the variable is absent. Check the actual database setup before crediting the run.

Use [the qualification procedure](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) for the independent listener and generator verdicts. The client tests cover ambiguous controls, shared token replenishment, expired offers, drain behavior and participation. The local drills exercise AEQ-INV-VERIFY001–010. Keep the original failed profiles and the forced contention case in the evidence. Long target soaks remain a release gate.

## ARM64 host qualification

The [ARM64 qualification](benchmarking-capacity-planning-completion.md#arm64-host-qualification) checked both process statuses, all client participation, complete adversarial rejection, exact database deltas, lock traces and a failed generator control. The live worker and collector tests each targeted their own disposable authority. The [domain trials](data-governance-retention-erasure-completion.md#arm64-host-qualification) used three additional databases. Keep each test process's one-pass assertion because a missing URL can bypass some test paths. Run `cargo xtask check verification` on the build host (AEQ-INV-VERIFY001–010). The remaining release campaign needs operator workloads, prolonged faults and independent artifact attestation.
