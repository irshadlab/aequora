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
