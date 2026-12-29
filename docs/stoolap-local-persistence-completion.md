# Part 38 Stoolap local persistence completion

The governing authority is
[`sys-arch/38-stoolap-embedded-local-replica-client-persistence-architecture.md`](../sys-arch/38-stoolap-embedded-local-replica-client-persistence-architecture.md).
This report records executable repository evidence and does not replace that design.

## Implemented scope

| Requirement | Executable evidence |
|---|---|
| Tx A and domain bridge | `StoolapDatabase::transact_local_mutation` joins application-owned domain work, outbox insertion, canonical payload digest, and commit in one physical transaction. Fault tests prove rollback before commit. |
| Tx C and cursor safety | Reconciliation applies authoritative entities and application projections, deduplicates events, records ACK/rejection/conflict outcomes, validates authority identity/epoch, and advances the cursor in one transaction. Existing fault injection proves all effects roll back together. |
| Identity and clone safety | Migration 0007 persists distinct local-store/device identities, store and binding generations, schema/build metadata, and explicit compare-and-swap device rebinding. Restore policy fails closed when binding generation or secure-key state differs. |
| Durable outbox claims | `claim_operations` selects a bounded eligible batch atomically under a required coordinator fence; a separately named API requires an explicit single-process host guarantee. Claims record owner/time, mark `ever_sent`, and bind retries to the canonical BLAKE3 semantic digest. Stale claims return to retry without changing `OperationId` or payload. |
| Bootstrap, repair, scheduler, and blobs | Durable metadata tables cover bootstrap phases, snapshot staging verification, integrity checkpoints, repair progress, restart-safe scheduler policy, outbox dependencies, entity sidecars, and external blob accounting. Large collections remain bounded by caller limits and streaming metadata. |
| Fencing | Existing durable lease/store-generation support protects claim, reconciliation, snapshot, repair, compaction, rebase, and scope transitions. Stale coordinator tests exercise takeover and rejection. |
| Storage pressure and health | Typed storage classes and preflight decisions allow only reconstructable/evictable reclamation and surface `StorageCritical` when critical Tx A cannot fit. Structured health preserves damaged state and reports readiness rather than deleting it. |
| Migrations and recovery | Checksummed, contiguous migrations reject drift and newer unsupported formats. Open initializes identity and scheduler state, backfills old outbox digests, recovers staged work through existing durable APIs, and never performs destructive downgrade. |
| Adapter boundary and alternatives | Stoolap types remain in `aequora-store-stoolap`; neutral store, protocol, domain, and adapter SDK crates do not depend on the driver. Part 42 now implements the independent SQLite reference adapter and exercises the same public local-store contract. |
| Profiles and invariants | `StoolapLocalCore`, `StoolapDesktopLocalFull`, and `StoolapMobileLocalFull`, conformance tests 69–78, and `AEQ-INV-STOOLAP001`–`010` are registered in canonical RON and generated Rust/Markdown snapshots. |
| Structural gate | `cargo xtask check stoolap-local-persistence` verifies module ownership, DDL/contracts, neutral dependency boundaries, invariants/registry parity, focused tests, public adapter contracts, and registry integrity. CI runs the gate. |

Migration 0008 adds atomic integrity repair receipts and exact request replay.
The [Part 03 report](anti-entropy-self-repair-completion.md#verified-replica-repairs-and-historical-completion)
records the proof-bound repair entry point and persistent recovery test. Migration
0009 adds atomic remote post-repair evidence, bound to the exact action and authority
manifest, and durable replay across cursor advancement.

Migration 0010 persists exact snapshot installation receipts in the same
transaction as the final page, projection and cursor. Incomplete or failed
installation creates no receipt; historical successful evidence survives restart.
The [Part 24 rebootstrap executor](operational-control-plane-admin-api-completion.md#reviewed-device-scope-rebootstrap)
uses the device-authenticated receipt to clear an authority recovery fence.

## Verification contract

The embedded adapter pins [Stoolap 0.5.2](https://github.com/stoolap/stoolap/releases/tag/v0.5.2)
from crates.io and enables its parallel engine feature. The workspace requires Rust 1.100. Its stricter SQL and recovery rules are covered by the adapter's Tx A,
Tx C, durable outbox replay, fencing, migration, and backup/restore checks.

Engine files are upgraded in one direction. Keep a cold copy of the full database directory
before opening existing files with 0.5.2. Preserve the upgraded directory during a rollback.
It holds any local intents written after the backup. Drain those intents through normal sync
from the upgraded store before resuming writes from the cold copy. The Aequora schema migration
ledger remains at revision 7. [Upstream on-disk upgrade notes](https://github.com/stoolap/stoolap/releases/tag/v0.5.0).

The focused architecture gate is:

```bash
cargo xtask check stoolap-local-persistence
```

Repository completion also requires formatting, strict Clippy, Rust 1.88 all-target/all-feature
checking, warning-denied Rustdoc, locked/offline workspace tests, Guppy workspace architecture,
database-neutrality, registry verification, and diff hygiene.

## Platform-bound evidence

The repository exercises real Stoolap behavior on the host, including persistence/reopen,
migrations, transaction rollback, reconciliation, snapshot activation, fencing, repair, bounded
claims, and reference-store differential outcomes. Linux, Windows, macOS, Android, and iOS support
claims remain separate environment-bound certification artifacts; this repository-only run does
not claim unexecuted target certification or platform secure-key integration.

## Completed verification

Stoolap 0.5.2 passed all 30 adapter library tests on Rust 1.100.1. The local PostgreSQL 18.7
pairing also passed `stoolap_client_to_postgres_authority_over_http_is_real` with SQLx 0.9.1.
The hosted Neon qualification below records the previous engine release.

The PostgreSQL pairing suite uses a file-backed Stoolap client and replaces the first successful
HTTP response with a transient failure. It checks that the original outbox item remains retryable
after reopening, retries its original operation ID, and verifies the terminal result and cursor
after a second reopen. PostgreSQL must retain exactly one journal event for the operation.
The same contract runs against Neon in the
[hosted qualification job](postgresql-neon-authority-completion.md#hosted-neon-qualification),
using Stoolap 0.5.1 and the same five features.
`stoolap_client_to_neon_authority_over_http_is_real` passed against a disposable hosted
Neon database migrated through revision 40.

Verified on 2026-11-28 for the Stoolap 0.5.1 upgrade:

- `cargo test --locked -p aequora-store-stoolap` passed all 28 adapter tests.
- `cargo +1.88.0 check --workspace --all-targets --all-features --locked` passed.
- An isolated upgrade probe used the previous adapter and Stoolap 0.4.0 to commit a domain row
  and pending outbox operation together. The current adapter reopened the same directory twice
  with Stoolap 0.5.1 and recovered the exact row and original pending operation each time.
- `aequora/tests/database_neutrality_live.rs::stoolap_client_to_postgres_authority_over_http_is_real`
  passed with Stoolap 0.5.1 against a disposable PostgreSQL cluster.

Verified on 2026-09-01 with `CARGO_BUILD_JOBS=1`:

- the focused Part 38 architecture gate and real Stoolap contract/fault/reopen tests;
- the locked/offline all-feature workspace test suite;
- strict workspace Clippy with warnings denied;
- Rust 1.87 all-target/all-feature checking and warning-denied workspace Rustdoc;
- Guppy boundaries and workspace architecture (22 rules, 86 crates, 9 layers);
- all four database-neutral composition profiles; and
- formatting, generated registry integrity, and diff hygiene.

The first sandboxed workspace test attempt could not bind the HTTP loopback listener. The permitted
rerun passed; this was an execution-environment restriction rather than a source failure.
On December 20, 2026, the live `database_neutrality_live::stoolap_client_to_postgres_authority_over_http_is_real` contract passed again against disposable PostgreSQL through migration 75, using `axum,http-client,postgres,stoolap,testkit`. It verifies the lost reply after Tx B, durable Stoolap outbox replay and Tx C acknowledgement/cursor persistence after reopen. The hosted Neon pairing also passed again (83.57 s) on the disposable database through migration 75. The PostgreSQL authority report records the corresponding direct/pooled authority qualification.

On December 21, 2026 the live Stoolap-to-PostgreSQL HTTP lost-reply pairing
passed again through migration 78. The hosted Neon pairing passed through the same migration (136.42 s) and the disposable database was removed. The same five-feature profile preserves
atomic outbox recovery and Tx C cursor persistence after reopen.

## Snapshot timeline safety

`StoolapDatabase::stage_snapshot` checks both the installed and staged scope cursor. The final
transaction clears obsolete applied markers above the activated boundary so a newer epoch can
reuse sequence numbers. `snapshot_epoch_switch_releases_obsolete_applied_sequences` covers
same-epoch rollback rejection and reconciliation of the first sequence after promotion.

The local PostgreSQL migration 79 / Stoolap 0.5.1 HTTP lost-reply pairing passed again using the same five-feature profile. The hosted Neon pairing passed through migration 79 (78.86 s) and the disposable database was removed.

The local Stoolap 0.5.1/PostgreSQL migration 79 HTTP lost-reply pairing passed again after domain-handler routing and protected diagnostic evidence assembly changes.
The hosted Neon pairing passed again through migration 79 (78.33 s), and the disposable qualification database was removed.

The local PostgreSQL migration 80 and Stoolap 0.5.1 HTTP lost-reply pairing passed.
The hosted Neon migration 80 pairing passed on retry (82.33 s) with unchanged correctness assertions and added failure diagnostics. The disposable hosted database was removed.

The fresh hosted Neon direct migration/pooled runtime test passed through migration 80 (336.57 s), including typed journal/snapshot classification. The hosted Stoolap 0.5.1 HTTP lost-reply pairing passed (87.55 s). The disposable database was removed. Hosted PITR and production qualification remain open.

December 22 local Stoolap 0.5.1 HTTP lost-reply pairing with PostgreSQL authority passed (0.67 s) after scoped historical classification and distributed retention lookup changes.

Fresh disposable hosted Neon direct migration/pooled runtime through migration 80 passed (324.70 s). The same database passed the real attendance subject-coverage test through direct/pooled endpoints (112.28 s), including scope-filtered journal/snapshot publication, exact replay and rejection of changed coverage, and Stoolap 0.5.1 HTTP lost-reply pairing (86.95 s). The disposable database was removed. Hosted point-in-time restore was attempted at the management-plane authentication boundary. The installed Neon CLI profile returned `invalid_grant` for its stored OAuth session, preventing project/branch discovery and disposable restore-branch creation. SQL credentials remained valid. Reauthentication is required for hosted PITR; no production branch was modified.

Local Stoolap 0.5.1 HTTP lost-reply pairing passed (0.74 s) after the new private diagnostic and preparation routes.

Hosted Neon `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 (429.74 s), including direct migrations, pooled runtime and the new live-fenced preparation adapter. Hosted Stoolap 0.5.1 lost-reply HTTP pairing passed (77.71 s). The disposable hosted database was removed. Physical external-copy proof used a fixture; live separate storage and KMS/retention provider qualification remain open. Management authentication blocked that attempt. The subsequent [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed point-in-time recovery.

## December 26 runtime qualification

`database_neutrality_live::stoolap_client_to_postgres_authority_over_http_is_real` passed in 0.96 s on a fresh local authority. The timed workload used Stoolap 0.5.1 in-memory databases behind `ClientSyncEngine`. The lost-reply case separately reopened durable state across Tx B retry and Tx C completion (`AEQ-INV-STOOLAP001`–`010`). Hosted pairing and physical-device acceptance still require successful reruns.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

The loopback load generator checks for pending, sending and retry states before offering another device batch. The final drain uses the same exchange, conflict and latency accounting and retries queued operations with bounded delays. The qualification test rejects missing samples and incomplete adversarial traffic. The paced 16-key run completed 4,206 acknowledgements with zero transient errors. Device endurance still requires physical persistent clients (AEQ-INV-STOOLAP001–010).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

Six in-memory Stoolap 0.5.1 engines ran the 300-second synthetic hot-key workload with a dedicated PostgreSQL writer. Every successful exchange had a latency sample. All workers drained their active outboxes before termination. The journal grew by 27,742 acknowledgements during the measured workload. The control client also completed the functional check. The dropped-reply and persistent desktop recovery records remain separate from the in-memory qualification. See [the workload profile](benchmarking-capacity-planning-completion.md#december-27-provider-custody-and-recovery). Durable deployment-specific device and filesystem soak remains open.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

Six in-memory Stoolap clients ran for 361.128 seconds including outbox drain. Conflicts, successful exchanges and acknowledgements are counted separately. The local run observed zero transient failures or store retries. Durable-device endurance remains open. See [Part 47](benchmarking-capacity-planning-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-STOOLAP001).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

The ignored `stoolap_client_to_neon_authority_over_http_is_real` case completed lost-response recovery in 77.09 seconds on the initial trial, 85.42 seconds on the fresh drill writer and 110.73 seconds via the recovered route. The database authority, snapshot target and replay evidence are recorded in [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Signed attendance pages, receipt rotation and release trials

Release-profile, in-memory Stoolap clients exercised normal HTTP exchanges against PostgreSQL. A six-client paced workload drained 37,196 acknowledged operations. A shorter shared-key workload acknowledged 4,292 with 4,276 separate conflicts. Target-device endurance and production capacity remain outstanding. See [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## ARM64 host qualification

[The ARM64 trial](benchmarking-capacity-planning-completion.md#arm64-host-qualification) used in-memory `StoolapDatabase` per legitimate device. A separate `database_neutrality_live` executable ran `stoolap_client_to_postgres_authority_over_http_is_real` with an explicit fresh authority URL on the supplied server. The test exercises reply loss, reopening the pending operation with the same ID and reconciliation after Tx C. This extends AEQ-INV-STOOLAP001–010 to a Linux ARM64 host. Physical device power-loss and target filesystem coverage remain open.

The first ARM64 test executable attempted to create its client store under the compile host’s Cargo output tree. [The live test](../crates/aequora/tests/database_neutrality_live.rs) now creates its private temporary directory on the executing host. The locally rebuilt binary passed on the supplied host with the database URL explicitly assigned.
