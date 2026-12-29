# Part 37 PostgreSQL/Neon authority completion

The governing authority is
[`sys-arch/37-postgresql-neon-authoritative-adapter-detailed-architecture.md`](../sys-arch/37-postgresql-neon-authoritative-adapter-detailed-architecture.md).
This report records executable repository evidence and does not replace that design.

## Implemented scope

| Requirement | Executable evidence |
|---|---|
| Authority transaction | `PostgresCommitHook` joins application domain work to entity/version, transactional timeline allocation, journal, digest-bound ledger outcome, required audit, and durable side-effect intent insertion in one SQL transaction. Deterministic serialization/deadlock retries are bounded. |
| Ledger and duplicate races | Transaction-scoped operation locking and the `(tenant_id, operation_id)` primary key serialize races. The ledger stores canonical digest, operation kind/schema, handler version, outcome bytes, sequence, status, and creation time. Changed digest/kind fails permanently. |
| Journal and versioning | Tenant/scope timeline rows allocate cursor sequence transactionally, so aborts roll allocation back. Entity locks plus exact version transitions implement compare-and-swap. Reads are tenant/scope bounded. |
| Side effects | `PostgresCommitHookOutcome::with_side_effect_intents` inserts retry-stable jobs inside Tx B. `PostgresSideEffectWriter` adds a typed intent record whose deferred constraint binds publication to the operation ledger transaction. [Part 23](background-jobs-durable-workflows-side-effects-completion.md) records the store and its live evidence. |
| Migration and pool safety | Checksummed migrations 0005 through 0078 add durable work tables, provider execution fences, pending-intent and workflow timer indexes, queued provider result commands, durable admin and policy history, scoped change-feed cursors, recovery receipts, staged rebuild progress, reviewed retention renewals, durable workflow event and timer delivery, archive compaction requirements, and reviewed broker receipts, fenced retry proofs, and audited historical dispositions and epoch attestation receipts, compaction anchors, feed partitions, scope groups, reviewed partition cutovers, durable drain barriers, ordered cross-scope projection, ordered compaction boundaries, archive order evidence, ordered broker recovery, quarantine rebuild evidence, emergency and general maintenance write fencing, exact job admin receipts, lookup-only reconciliation, dynamic-policy admin receipts, deadline-safe lookup fencing, device-revocation receipts, and tenant access receipts and admission triggers, and snapshot publication verification roots and receipts, logical expiry receipts, and durable snapshot build, integrity scan and reviewed device-bound integrity repair jobs, tenant-wide and selector-specific legal holds, compatibility publication, bounded audit exports and reviewed export-copy purge and regional drain, device-scope rebootstrap and scope-generation installation receipts, and distinct subject/class/matter hold selectors, opaque credential and scope membership records, and subject classification history, historical subject coverage, snapshot export custody, external identity bindings, promotion host receipts, reviewed governance work, verified archive subject coverage, audited incident-bundle custody access and reviewed promotion admin dispatch under the migration advisory lock. Typed pool, transaction, and journal configuration validates nonzero bounds. Runtime connections apply statement, lock, and idle-in-transaction timeouts. Neon uses verified TLS plus separate pooled runtime/direct migration endpoints. |
| Device, retention, snapshot, and archive metadata | Monotonic device bindings and retention leases are persisted with explicit tenant/scope keys. Compaction is capped by active acknowledgements and requires a published bootstrap path. Snapshot publication and immutable archive-range metadata are represented without placing large attachments in journal rows. |
| Restore and readiness | `record_restore_epoch_transition` accepts only a strictly increasing `RestoredTimeline` transition. Structured readiness checks reachability, writer state, exact schema, critical timeouts, and initialized authority metadata. |
| Observability | Lock-free payload-free metrics cover pool wait, transaction/cursor latency, committed journal work, duplicate rates, and serialization/deadlock retries; safe snapshots can be exported by the deployment observability backend. |
| Profiles and invariants | `PostgresAuthorityFull` and `NeonOperationalProfile`, conformance tests 59–68, and `AEQ-INV-PG001`–`010` are registered in canonical RON and generated Rust/Markdown snapshots. |
| Structural gate | `cargo xtask check postgres-authority` verifies module ownership, DDL/contracts, neutral dependency boundaries, invariants/registry parity, focused tests, and registry integrity. CI runs the gate, the local PostgreSQL job, and a separately dispatched hosted Neon job. |

## Verification contract

The witness-backed restore path is covered by `postgres_epoch_witness`. PostgreSQL Tx B
holds the checked authority row through the commit. A restored candidate stays in read-only
verification until `complete_restore_recovery` verifies the matching transition against the
external witness and commits the activation. `epoch_witness::prepare_restore_promotion` makes
preparation retryable across the separate witness and candidate databases.
See the [Part 16 report](authority-failover-timeline-epochs-fork-detection-completion.md).

The focused architecture gate is:

```bash
cargo xtask check postgres-authority
```

Repository completion also requires formatting, strict Clippy, Rust 1.88 all-target/all-feature
checking, warning-denied Rustdoc, locked/offline workspace tests, Guppy workspace architecture,
database-neutrality, registry verification, and diff hygiene.

## Completed verification

On December 18, 2026, the live PostgreSQL contract, the transaction-local timeout test, and
the Stoolap 0.5.1 lost-reply recovery test passed on a disposable PostgreSQL database. Explicitly
selected Neon tests failed as expected with missing or blank qualification URLs.

Verified on 2026-09-01:

- the focused Part 37 architecture gate, including its contract and registry checks;
- the locked/offline all-target, all-feature workspace test suite with loopback access enabled;
- strict workspace Clippy with warnings denied;
- Rust 1.87 workspace checking and warning-denied workspace Rustdoc;
- Guppy boundaries and workspace architecture (22 rules, 86 crates, 9 layers);
- all four database-neutral composition profiles; and
- formatting and generated registry integrity.

The first sandboxed workspace test attempt could not bind loopback ports. The permitted rerun passed;
this was an execution-environment restriction rather than a product failure.

## Hosted Neon qualification

`SqlxPostgresBackend::connect_neon_with_config` requires the matching pooled and direct endpoint
hostnames and the same database before it can run migrations. The roles may differ. Both connections
use verified TLS, and the migration pool closes before the runtime pool opens.
`SqlxPostgresBackend::begin_authority_transaction` applies the configured statement, lock, and
idle-in-transaction timeouts inside the transactions it opens for Tx B, authority transitions,
snapshot creation, integrity capture, authority journal compaction, and readiness and health
probes. The direct PostgreSQL pool retains its session defaults. Use role or database defaults for
timeouts on standalone queries and transactions the deployment opens through the pooled connection.
[Neon connection pooling](https://neon.com/docs/connect/connection-pooling)

Run the CI workflow with `qualify_neon` enabled. Set `AEQUORA_TEST_NEON_DIRECT_URL` and
`AEQUORA_TEST_NEON_POOLED_URL` as secrets for the same disposable test database on an authorized
Neon branch. The tests apply migrations and write fixture data. The job fails on absent or empty
credentials. The same suites can be explicitly selected with the credentials in the environment.

```sh
cargo test --locked -p aequora-store-postgres --test postgres_live neon_pooled_runtime_and_direct_migration_endpoints_are_real -- --ignored --exact
cargo test --locked -p aequora --test database_neutrality_live --no-default-features --features axum,http-client,postgres,stoolap,testkit stoolap_client_to_neon_authority_over_http_is_real -- --ignored --exact
```

`neon_rejects_mismatched_endpoint_pairs_before_migration` checks the endpoint contract without
network access. `pooled_authority_timeouts_are_transaction_local` uses PostgreSQL to check all
three timeouts, the repeatable-read isolation and read-only mode, and restoration of settings
when the transaction ends.

Both hosted endpoints accepted authenticated queries and the direct endpoint installed the
schema in a disposable database. The hosted authority test subsequently hit a PostgreSQL
lock timeout in the shared authority contract. A fresh-database rerun through migration 40
failed at the same boundary. The independent
`stoolap_client_to_neon_authority_over_http_is_real` test passed against a fresh disposable
database migrated through revision 40.

The original advisory-lock policy treats SQLSTATE `55P03` from the operation or entity advisory lock as bounded
contention. This occurs before handler invocation and durable writes. The adapter explicitly
rolls back and retries with the original operation identity, reacquiring the authority fence
and rechecking the ledger. The [scope sequence extension](#scope-locks-and-load-qualification) also covers the journal-head allocation statement. Caller-owned
transactions propagate the storage error. Transaction timeouts and the configured attempt cap
are preserved. `PostgresMetrics::advisory_lock_retries` exposes a payload-free counter;
`postgres_live` holds an operation lock until that counter records a retry and verifies the
original operation applies once. The hosted authority contract subsequently passed through
migration 40 on a fresh disposable Neon database, using the direct endpoint for migrations
and the pooled endpoint for runtime.

The hosted authority suite passed again through migration 48 on a disposable database.
The direct endpoint applied the schema and the pooled endpoint passed the advisory-lock
retry, shared authority contract, snapshot, compaction, and rollback checks.
`stoolap_client_to_neon_authority_over_http_is_real` also passed lost-reply recovery
against the same migration revision. Local `postgres_feed` covers the maintenance
transition and emergency fence. Hosted maintenance operations and production
qualification remain deployment gates. The hosted authority and Stoolap lost-reply contracts
passed again through migration 49 on a disposable database. The job admin and worker admission
contracts passed on isolated local PostgreSQL. Migrations 50 and 51 add the lookup-only
provider marker and dynamic-policy receipts; their local integration suites exercise
the new contracts. The hosted authority and Stoolap lost-reply contracts passed again through migration 51 on a disposable database.
Migrations 52 and 53 implement deadline-safe lookup fencing and device revocation.
The hosted authority and Stoolap lost-reply contracts passed again through migration 53 on a disposable database. The overdue reconciliation and device revocation contracts passed locally. Both hosted authority and Stoolap lost-reply contracts passed again through migration 75 on a disposable database, using the direct migration and pooled runtime endpoints. Local PostgreSQL additionally verifies scheduled builds, logical expiry, and migration 58 bounded integrity scans with durable recovery receipts. The bounded scan partition-data export rechecks the authority fence, reviewed resource limits, scope head and committed digest tree before returning selected canonical partitions. Local PostgreSQL additionally verifies migration 59 reviewed remote repair dispatch and authenticated receipt recovery. Local PostgreSQL verifies migrations 60–61 legal hold enforcement and compatibility publication/recovery. Local PostgreSQL verifies migrations 62–64 selector-based retention, bounded audit export and hold-aware copy purge. Local PostgreSQL verifies migration 65 regional admission drains, exact recovery, and host-bound worker exclusion. Local PostgreSQL verifies migration 66 reviewed rebootstrap fencing and installation receipt recovery. Local PostgreSQL verifies migration 67 scope-generation fencing, per-binding installation floors and exact recovery. Local PostgreSQL verifies migration 68 subject, class and legal-matter hold creation, reviewed release, exact recovery, and conservative retention. Local PostgreSQL verifies migrations 69–70 access admission, scope projection, subject classification and bounded verified snapshot export. Local PostgreSQL verifies migrations 71–75 historical subject coverage, reviewed snapshot export custody and purge, external identity binding, simulated promotion host receipts, and reviewed domain erasure and external governance work. Local PostgreSQL verifies the snapshot publication root and corruption rejection. The December 20 local PostgreSQL 18 verification ran five live tests across `postgres_jobs`, `postgres_feed` and `postgres_epoch_witness`, including reviewed signing-key rotation/revocation, bounded historical gap scans, provider lost-reply polling and portable promotion-control receipt validation. A disposable `pg_dump`/`pg_restore` drill matched row counts and SHA-256 digests for `aequora_applied_operations` (8), `aequora_audit_log` (8), `aequora_sync_events` (8), `aequora_runtime_jobs` (32), `aequora_governance_work_stages` (5), `aequora_governance_work_executions` (5), `aequora_governance_provider_attempts` (4), and `aequora_admin_operations` (20). The hosted `neon_pooled_runtime_and_direct_migration_endpoints_are_real` and `stoolap_client_to_neon_authority_over_http_is_real` tests passed again on December 20, 2026 on a disposable database through migration 75, in 278.04 s and 83.57 s respectively. Hosted PITR and production load/soak are still pending. Local PostgreSQL verifies tenant admission, recovery receipts and the maintenance evidence reader.

## Remaining / Left & Environment Gates

**Repository and host integration.** Deployment-owned physical fencing and switchover,
and independent witness provisioning are tracked in the
[Part 16 report](authority-failover-timeline-epochs-fork-detection-completion.md).

**Environment.** The hosted CI job requires the disposable Neon database and its two endpoint
URLs. Cold start, connection churn, branch migration rehearsal, and restore and epoch drills
still need operational evidence from the deployment.

The checked-in live suite runs automatically against PostgreSQL 18 when
`AEQUORA_TEST_POSTGRES_URL` is present. It exercises migrations, Tx B behavior, duplicate and
payload-mismatch handling, snapshot boundaries, compaction, and rollback after an injected
mid-transaction SQL failure.

On November 27, 2026, `postgres_live::authoritative_transaction_snapshot_and_compaction_are_real`
passed on a disposable PostgreSQL 18.7 cluster. The fixture exercises concurrent idempotency,
version races, and Tx B rollback while keeping exact single-commit journal and snapshot checks.
Hosted Neon deployment evidence remains open.

The witness and restore suite passed locally on two disposable PostgreSQL 18.7 clusters.
CI provisions separate test databases for the witness and candidate. Production still requires
an independently managed witness outside the authority recovery boundary.

`stoolap_client_to_postgres_authority_over_http_is_real` also passed against a disposable
PostgreSQL 18.7 database. The fixture initializes or loads the durable authority and uses
that identity and fence for the HTTP server.

On December 21, 2026 the hosted `neon_pooled_runtime_and_direct_migration_endpoints_are_real` test passed through migration 78 (251.86 s). The hosted `stoolap_client_to_neon_authority_over_http_is_real` passed again through migration 78 (136.42 s) on a disposable database, which was removed. Local PostgreSQL live tests cover archive coverage, reviewed encryption-key rotation and rewrap, protected diagnostic custody and expiry purge, and the normal/forced promotion admin flow. A disposable physical PostgreSQL 18 `pg_basebackup` and WAL named-restore-point drill kept the pre-target marker and excluded the post-target marker. Row counts and SHA-256 digests matched for `aequora_governance_work_executions` (9), `aequora_governance_provider_attempts` (8), `aequora_incident_bundle_access` (1), `aequora_applied_operations` (8), `aequora_audit_log` (8), `aequora_archive_subject_coverage` (1), `aequora_admin_promotion_stages` (2), `aequora_admin_promotion_executions` (2) and `aequora_promotion_host_receipts` (3). Hosted PITR, physical fencing, production throughput and soak remain deployment gates.

Migration 79 adds tenant-scoped incident and bundle metadata with audited access and receipt-atomic custody/purge projections. The PostgreSQL adapter supplies bounded physical artifact storage, four metadata-only diagnostic sections, verified retained-event classification and a lease-fenced domain erasure polling pass. See the [diagnostics report](diagnostics-forensics-reproducible-incident-bundles-completion.md) and [governance report](data-governance-retention-erasure-completion.md). Application-specific classification and handlers, external provider and worker deployment, physical fencing and switchover, production load/soak and hosted PITR remain open.

Migration 79 local PostgreSQL jobs/feed and Stoolap 0.5.1 HTTP lost-reply pairing passed. A physical PostgreSQL 18 named-point WAL recovery matched seven registry, governance, ledger and audit table counts and row digests and preserved only the pre-target marker. Hosted PITR and production restore qualification remain open.

The hosted `neon_pooled_runtime_and_direct_migration_endpoints_are_real` test passed through migration 79 on a disposable database (273.80 s). The hosted `stoolap_client_to_neon_authority_over_http_is_real` pairing passed through migration 79 (78.86 s). The disposable database was removed.

The hosted direct/pooled migration 79 test passed again (261.78 s), now also
checking tenant-bound Scope diagnostic reads and physical immutable
PostgreSQL artifact publication, digest metadata, range reads, namespace
isolation, conflicting replay and deletion on the disposable database.
The hosted Stoolap HTTP lost-reply pairing passed (78.33 s). The disposable
hosted database was removed. Hosted restore-point/PITR qualification remains
a management-plane environment gate.

Migration 80 adds authority-local fenced incident custody and guarded purge.
The hosted direct/pooled migration 80 and additional Outbox, Crypto and
Compatibility collector/object adapter qualification passed (264.47 s).
The local PostgreSQL physical base-backup/WAL named-point drill matched
nine table counts and SHA-256 row digests, including the new custody
artifact and purge receipt (one each), with only the pre-target marker
retained. Hosted PITR remains a management-plane qualification.

A local migration 79-to-80 upgrade on a disposable database with existing incident data preserved row counts and SHA-256 digests in five incident/governance tables.

The dedicated hosted incident custody/purge retry reached two completed jobs,
two durable provider attempts, one custody artifact and one purge receipt,
with the local protected bytes removed. Direct database verification
confirmed these postconditions. The first fixture expired before dispatch;
the retry used a longer test review and lease lifetime without changing the
database-time fence. The retry process output was interrupted, so completion
is recorded from durable database evidence.

The independent hosted Stoolap HTTP lost-reply pairing passed through migration 80 (82.33 s) on retry after an earlier pre-interruption failure. The test retained the required interruption and cursor/outbox assertions and reports unexpected exchange status. The disposable hosted database was removed.

The December 21 private provider and typed historical-classification batch passed `postgres_live` on local PostgreSQL and `neon_pooled_runtime_and_direct_migration_endpoints_are_real` on a fresh disposable hosted database through migration 80 (336.57 s). The hosted fixture classified exact typed journal identity and verified snapshot root before compaction. Hosted management-plane PITR, production fencing and throughput remain deployment gates.

The fresh hosted Neon direct migration/pooled runtime test passed through migration 80 (336.57 s), including typed journal/snapshot classification. The hosted Stoolap 0.5.1 HTTP lost-reply pairing passed (87.55 s). The disposable database was removed. Hosted PITR and production qualification remain open.

## December 22, 2026 scoped classification restore evidence

Local `postgres_live` passed through migration 80 with scope-filtered snapshot classification, exact replay and end-of-scan checks. The school ERP live fixture published exact student and teacher coverage through journal and snapshot page entry points and rejected changed coverage. A disposable PostgreSQL logical `pg_dump`/`pg_restore` drill preserved counts and exact SHA-256 row digests for journal subject coverage (5), snapshot subject coverage (5), publication roots (8), applied operations (17), audit rows (17), retained sync events (14), and durable side-effect jobs (15). The restored database was removed. The hosted CLI management session was rejected by Neon with `invalid_grant`; management-plane reauthentication is required for a disposable hosted PITR drill.

The dump and restored database produced the same canonical sorted JSON-row SHA-256 values:

| Table | Rows | SHA-256 |
| --- | ---: | --- |
| `aequora_journal_subject_coverage` | 5 | `f3434d1bd82e44c3daf3a59984fa962acfb781456c899c2c7781c43fc1148651` |
| `aequora_snapshot_subject_coverage` | 5 | `ad84ae81471befe62baba98b7bc8578758e44b9ff3c0fc7868cecd999b86680b` |
| `aequora_snapshot_publication_roots` | 8 | `aa565f30cd497682f33c1d54e169ee61bbcd60b08d6c7568c760aa6bc1d297ee` |
| `aequora_applied_operations` | 17 | `e64136b26c6ec51bbe44913b0faa93b46728b910d5e13347e36734d3c998f76d` |
| `aequora_audit_log` | 17 | `ec7ce1072687e65d60e72b0de9ffd58e0af82da34522df2fd8100fe04df9bc4d` |
| `aequora_sync_events` | 14 | `047812f1865fa55c54963302943d6d83eaae679ce03b3c0ccbaae3b5295bf782` |
| `aequora_side_effect_jobs` | 15 | `011bd3677d349be89eee6fdf25b6f0733b015de9bc1b3248db3e4e86c49e5a90` |

Fresh disposable hosted Neon direct migration/pooled runtime through migration 80 passed (324.70 s). The same database passed the real attendance subject-coverage test through direct/pooled endpoints (112.28 s), including scope-filtered journal/snapshot publication, exact replay and rejection of changed coverage, and Stoolap 0.5.1 HTTP lost-reply pairing (86.95 s). The disposable database was removed. Hosted point-in-time restore was attempted at the management-plane authentication boundary. The installed Neon CLI profile returned `invalid_grant` for its stored OAuth session, preventing project/branch discovery and disposable restore-branch creation. SQL credentials remained valid. Reauthentication is required for hosted PITR; no production branch was modified.

## External preparation fence and bounded workload

Axum and diagnostics library suites (26 tests), HTTP library suite (8 tests), fresh local `postgres_jobs` (24.53 s) and Stoolap 0.5.1 local HTTP lost-reply pairing (0.74 s) passed. The initial reused job database returned `UnsafeOperation`; a fresh disposable database passed the same unchanged correctness assertions. Strict Clippy and formatting passed. The local sequential 256-event attendance workload committed 256 operations in 1.300 s (about 197 operations/s), classified two 128-event pages in 0.522 s (about 490 events/s), and created/classified the verified snapshot in 0.041 s. Repeating the workload for 32 rounds on a fresh disposable PostgreSQL database completed 8,192 commits, 8,192 journal classifications and 32 verified snapshots in 47.77 s with zero failed rounds. The disposable repeat database was removed. These are local synthetic measurements, with production workload and sustained soak qualification still open. The stored Neon management session again returned `invalid_grant`; hosted PITR requires reauthentication.

Fresh hosted `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 in 429.74 s with direct migrations and pooled runtime. The new preparation wrapper checked the persisted live authority/worker/governance fence before and after assembly; the physical local custody and guarded purge receipt path passed. The external-copy proof remains a fixture, and production KMS/retention providers and physical separate-artifact fencing require deployment qualification.

Hosted Neon `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 (429.74 s), including direct migrations, pooled runtime and the new live-fenced preparation adapter. Hosted Stoolap 0.5.1 lost-reply HTTP pairing passed (77.71 s). The disposable hosted database was removed. Physical external-copy proof used a fixture; live separate storage and KMS/retention provider qualification remain open. Management authentication blocked that attempt. The subsequent [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed point-in-time recovery.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

The December 26 hosted rerun was interrupted after endpoint connection refusals and a stalled test. The recovered December 22 disposable database had one protected artifact, one attempt and zero purge receipts before the rerun. The database was removed after the stalled run. The new verification hook has fresh local coverage only. Earlier hosted migration 80 qualification remains historical. Management access again returned `invalid_grant`, blocking hosted PITR.

## December 26 runtime qualification

`SqlxPostgresBackend::open_existing_runtime` opens a bounded pool against an explicit migrated endpoint and checks the migration ledger. Remote connections require full TLS verification. Neon pooler connections use transaction pooling. Hosts supply runtime-only credentials with access to the ledger and relevant application tables. The three host examples use this path. The live registration fixture rejected the empty database before migration. `postgres_live` passed locally in 1.39 s (`AEQ-INV-PG001`–`010`).

The Neon rerun reached migration 80. Direct and pooled custody timed out, then failed on retry. Pairing hit DNS and idle-transaction failures. The reviewed task fixture stalled for over 13 minutes. The disposable database was dropped. The [next drill](#fenced-file-retention-and-supervised-hosts) records the subsequent live requalification.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

After the [local switchover](authority-failover-timeline-epochs-fork-detection-completion.md#december-27-signed-host-admission), the PostgreSQL jobs fixture passed in 24.45 s. It left one artifact row, zero protected bodies and one purge receipt. A custom-format dump after purge restored into a fresh database in a single transaction. The source and restore matched on custody operation ID, receipt digest, purge operation and dispatch digest. The body was absent on both. Dump, fresh database creation, restore and comparison took 0.581 s. Pre-purge backup erasure, independent provider retention and hosted point-in-time restore need separate evidence. The management session still returned `invalid_grant`.

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

A new disposable PostgreSQL writer supplied a physical streaming backup before exercise of the authority custody jobs. `pg_verifybackup` validated that image. The explicitly enabled `native_job_store_preserves_atomicity_dependencies_and_leases` case passed in 24.20 seconds and left exactly one custody record, zero protected bodies and one purge receipt. The drill committed one marker, created a named restore point after purge, then committed a second marker and switched WAL.

After the source archived the segment containing the later commit, a separate data directory replayed the archive to the named point and paused in recovery. The source had two markers and the restored node had one. Custody operation, object and provider receipt digests matched byte for byte. Body and purge counts remained 1/0/1 (total, populated, purges). The 0.305 seconds measured startup of the prepared restore, replay, pause and comparison. Backup creation, archival delay and operator routing were outside that timing. The data, archive and restore directories belonged only to the trial and were retired.

**Hosted recovery.** A read-only management request returned `invalid_grant`. [OAuth 2.0 §5.2](https://www.rfc-editor.org/rfc/rfc6749#section-5.2) defines a grant/refresh credential failure. [Neon plan limits](https://neon.com/docs/introduction/plans) describe project compute suspension on exhaustion. At that point the management session needed renewal to inspect the recoverable window. Repeat on an isolated restored branch and exercise direct schema validation, pooled Tx B, lost-reply replay, post-purge verification and cutover before hosted acceptance. The later [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) records direct and pooled verification.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The disposable Linux run of `native_job_store_preserves_atomicity_dependencies_and_leases` used PostgreSQL 18.7 with two file slots under separate device IDs. Both slots required approved protected input and a verified live purge. `verify_fenced_custody_purge` refused a partial inventory, checked repeated removal against the original proof, committed the SQL effect and replayed the stored result. Independent SQL returned one artifact, zero protected bodies and one purge. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) for storage assumptions and [Part 48](testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) for the opt-in commands (AEQ-INV-PG001).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

A newly migrated authority ran in a dedicated disposable database on a managed child. Launch `postgres_live::neon_pooled_runtime_and_direct_migration_endpoints_are_real` with direct and pooled endpoints for the same drill database. The authority suite passed in 285.20 seconds after an earlier cold run reached a harness timeout. Part 38's hosted HTTP lost-reply exercise passed twice, including 85.42 seconds on the drill writer. The available project reported 21,600 seconds of history. Management, provisioning and SQL admission worked during this drill. The previous authentication error can be retired from the current gate list. The project usage balance was outside the measurements.

| Check | Observation |
| --- | --- |
| Expiry and replay | The original 180-second artifact window ended before the remote reviewed read. The request returned Forbidden. The next drill used a separate fixture with 420,000 ms of custody from request creation. Destruction still waited for actual expiry and a freshly reviewed, lease-fenced purge. |
| Physical slots | `neon_fenced_incident_custody_and_purge_are_real` passed in 801.03 s. PostgreSQL ran on Neon. The host's registered Linux file copies occupied two different filesystem devices. |
| SQL postconditions | A new reader counted one custody artifact, zero protected bodies, one purge receipt and two provider attempts. The reviewed purge retained its receipt. |
| Restore boundary | Write an early marker and commit. Capture a timestamp from the authority clock. Commit a later marker. The original test writer saw both through its pool. The time-selected child returned only the early marker through its direct and pooled endpoints. |
| Evidence comparison | Compare custody operation ID, object digest, custody receipt digest, purge operation ID, dispatch digest, provider receipt digest and external evidence digest in operation order. Exact values matched on direct and pooled reads. Each returned the same counts, including zero protected bytes. |
| Write isolation | A unique pooled recovery write appeared on direct readback. The original drill writer excluded it. The writer fence and traffic exercise are recorded in [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-PG001–010). |

Automatic expiry on the trial writer initially prevented child creation. The operator removed expiry only on that temporary parent and configured the recovery child for automatic expiry. The provider accepted the point-in-time request for the synthetic branch. Its API creation request took 8.27 seconds. That measurement ends at control-plane acceptance. Production requires the approved recovery objective, backup inventory, all old access paths, driver pool convergence and a recovery officer's sign-off. The [hosted qualification steps](#hosted-neon-qualification) and [Part 48](testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) identify direct and pooled fixture inputs.

**Follow-up and disposal.** The restored HTTP replay succeeded. A separate direct and pooled authority suite result on that route could not be confirmed. A later attempt to reproduce it timed out at SQL admission after 165 seconds. The management API still worked. The recovery child expired and the operator deleted the isolated trial writer. A fresh branch listing confirmed both trial branches absent and the original branch present.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The workload drained with matching database deltas for applied IDs, journal, audit and their applied/event join across paced, contended and unpaced offers. Two local physical switchovers also passed with a separate marker database. All three `postgres_epoch_witness` cases used dedicated temporary databases. See [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load). A regional writer handoff under live traffic and hosted authority retest on the recovery target remain deployment gates.

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

Signed journal and snapshot coverage now use the PostgreSQL shared authority lock and two checks of the database clock for every retained source. A stale instance or an invalid admission window left both surfaces uncovered. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

Local physical replication, replay and release traffic succeeded twice. The old database stopped admitting sessions before promotion. Three durable SQL tables each held 137,746 rows after the workload and return. These are synthetic local trials. The separate managed authority rerun on the recovery endpoint remains unconfirmed. See [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

An independent loopback PostgreSQL witness and a separate candidate database completed the three live epoch tests. Durable traffic receipt count was three. The timed workload reruns used the local disposable PostgreSQL server. Confirmed applications, journal events, audit entries and operation/event joins matched at 250,311 rows before shutdown. This includes setup and one interrupted workload. Hosted endpoint qualification and provider-run recovery still require deployment evidence. See [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The release tests used the PostgreSQL writer on a private port. For the ten-minute two-slot trial an independent connection read the four counters in a single statement. Applied operations, sync events, audit records and a join on tenant, scope, operation ID, sequence and entity version all moved from 1 to 91,290. The increase covers 91,288 measured operations and one functional check. The final client validation on another database reached 10,783 on every count. See [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) for the workload and [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) for witness tests.

**Cold reconciliation.** The second ten-minute run used an independently initialized PostgreSQL writer. The four counts were 1 before admission and 101,522 after drain, including one setup operation and one functional probe. Following a clean shutdown, the same disposable data directory reopened with TCP disabled and read-only transactions by default. The three-way join below returned the same total. For the measured tenant, all 101,520 operation IDs and sequence numbers were distinct. The durable history ran from 1 through 101,520, matching the stored scope head. The audit identified twelve distinct devices with 8,456 to 8,464 operations per device, mean 8,460. The two one-operation scopes also matched their heads. The drill verifies clean local restart. Physical loss, corruption and point-in-time recovery have separate acceptance procedures.

Use an isolated synthetic authority with untrimmed history. In PostgreSQL run this query after shutdown and read-only restart. Compare the grouped result to the independently measured counts. A join alone can omit unmatched rows.

```sql
WITH checked AS (
    SELECT e.tenant_id, e.scope_id, e.sequence, e.operation_id, a.device_id
    FROM aequora_applied_operations AS o
    JOIN aequora_sync_events AS e USING (tenant_id, scope_id, operation_id, entity_version)
    JOIN aequora_audit_log AS a USING (tenant_id, operation_id, entity_type, entity_id, entity_version)
    WHERE o.server_sequence = e.sequence
)
SELECT count(*) AS joined, min(c.sequence) AS first_sequence,
       max(c.sequence) AS last_sequence, count(DISTINCT c.sequence) AS positions,
       count(DISTINCT c.operation_id) AS unique_operations,
       count(DISTINCT c.device_id) AS devices, h.sequence AS head
FROM checked AS c JOIN aequora_scope_sequences AS h USING (tenant_id, scope_id)
GROUP BY c.tenant_id, c.scope_id, h.sequence
ORDER BY joined DESC
```

**Failure evidence.** The earlier twelve-client run recorded four transport storage faults alongside four PostgreSQL `55P03` lock timeouts on `aequora_scope_sequences`. Only the new trial has this correlation. The separate capped ten-minute test observed zero storage faults. The benchmark applies client admission before offering work. No SQL sequence reservation, idempotency or transaction path changed. The earlier hosted recovery endpoint retest and production pool and failover acceptance still need authenticated target access.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

In [the PostgreSQL adapter](../crates/aequora-store-postgres/src/lib.rs), `SqlxPostgresBackend::commit_operation` recognizes SQLSTATE `55P03` at the blocking scope sequence upsert in `persist_commit_in_transaction`. This statement runs after the application hook. The adapter must successfully roll back the entire Tx B before replay. The next attempt rechecks the authority, operation digest, lineage and entity version under the same `OperationId`. The original three-attempt default includes the first attempt. `PostgresMetrics::scope_sequence_retries` counts actual replays at this site.

Caller-owned transactions return the failure to their owner. The general SQLSTATE classifier still treats lock refusal as transient. Only the two existing advisory lock sites and the blocking sequence statement opt into this policy. An ambiguous commit still requires ledger resolution. The authority allocates the journal sequence inside Tx B. Hooks must keep durable effects in the supplied transaction.

The live [PostgreSQL contract](../crates/aequora-store-postgres/tests/postgres_live.rs) forced contention at both lock sites. `verify_scope_sequence_retry` blocked a new scope key until the first rollback was observed. Replay returned sequence one. A duplicate returned the same event and sequence. SQL found one ledger entry, one event, one audit row, one side-effect job and a scope head of one. See [the failure events](observability-production-telemetry-completion.md#scope-locks-and-load-qualification) and [load profiles](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification). This is local evidence for AEQ-INV-PG001–010. Hosted lock latency, pool behavior and regional failover require separate qualification.

## ARM64 host qualification

The [four load trials](benchmarking-capacity-planning-completion.md#arm64-host-qualification) checked PostgreSQL 18 on ARM64. One six-minute run removed the in-flight limit, the second used two permits. Both listeners drained with zero failed PostgreSQL attempts and the journal sequence matched each applied outcome. An orderly stop and restart retained the four reconciled counts. A logical restore to a new database independently reproduced all four counts. This exercises the ledger and transactional journal within AEQ-INV-PG001–010. Managed point-in-time recovery, fresh Neon replay on the restored branch and physical isolation of the old writer remain separate acceptance gates.
