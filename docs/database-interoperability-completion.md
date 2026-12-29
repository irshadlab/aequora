# `database-interoperability.md` implementation completion

Governing specification is [database-interoperability.md](../database-interoperability.md).

This is the implementation record for the 200-section universal database architecture. The
architecture document remains normative. This record distinguishes the preferred domain-operation
mode from optional generic-record, legacy CDC, and database-migration tooling.

## Section map

| Sections | Area | Current evidence | Status |
|---|---|---|---|
| 1–8 | universal architecture and canonical data plane | `OperationEnvelope`, `SyncRequest`, `SyncResponse`, and store/transport traits contain no database schema or SQL | Implemented |
| 9–16 | canonical values and database capabilities | opaque domain payloads plus exact canonical values, typed IDs, transaction declarations, snapshots, and capability flags | Implemented |
| 17–22 | adapter roles and local/authority contracts | `AdapterRole`, `LocalStore`, `AuthoritativeStore`, `TransactionCapabilityProvider`, and independent wrapper adapters | Implemented |
| 23–43 | schema/type mapping and database-pair shapes | application handlers map operations; `aequora_types::schema` and `aequora_types::mapping` validate explicit record-mode maps; `CanonicalValueConverter` and golden fixtures certify adapter conversions without pair-specific protocol logic | Implemented at the reusable boundary |
| 44–49 | certification, manifest, startup negotiation | `AdapterTier`, `AdapterManifest`, `AdapterRequirements`, and `ProductionAdapterPair`; built-in manifests fail closed | Implemented |
| 50–67 | native optimization, CDC, snapshots, projections, store migration | native Stoolap/PostgreSQL implementations, staged snapshots, and projection hooks exist | Core snapshot/projection path implemented. Concrete CDC and cross-engine local cutover deferred. |
| 68–79 | adapter SDK, transactions, types, query/repository independence | narrow async traits, application transaction hooks, normalized errors, opaque payloads | Implemented for domain mode |
| 80–91 | generic CRUD, schema registry, field IDs, mapping validation | stable entity/field IDs, validated schema registry, physical schema revision, explicit field/type mapping and loss policy | Schema/mapping implemented; generic CRUD intentionally remains adapter/application-owned |
| 92–123 | source/sink roles, feeds, conformance, roundtrips, export/import | `CanonicalRecordSource`/`CanonicalRecordSink`, bounded paging, resumable idempotent staging, atomic publication contract, schema-identified chunks, tamper/root verification, and executable source-to-sink roundtrip | Implemented at the reusable boundary |
| 124–150 | discovery, support priority, health, errors, runtime registries | statically linked manifests, payload-free CLI doctor/inspect/pair verification, database health checks, retry classification, Stoolap local and PostgreSQL authority | Static adapter catalog implemented. Runtime multi-store registry deferred to an explicit later scope. |
| 151–176 | modular stores, performance, serialization, support matrices | independent crates, bounded batches, prepared PostgreSQL queries, Postcard/RON/JSON boundaries, and machine-readable `inspect adapters` output generated from manifests | Implemented where current adapters apply |
| 177–200 | ecosystem layout, selection, migration/repair tooling, support strategy | explicit schema/mapping/migration modules, verified export artifacts, source/sink orchestration, static dispatch, custom adapter contracts, Stoolap/PostgreSQL path, and CLI artifact verification | Implemented at the reusable boundary |

## Built-in support matrix

| Adapter | Local | Authority | Tier | Tested database | Snapshot role | Manifest |
|---|---:|---:|---|---|---|---|
| Stoolap | Yes | No | Full production | 0.5.1 | Sink | `STOOLAP_ADAPTER_MANIFEST` |
| SQLite | Yes | No | Full production capability declaration | Bundled SQLite 3.46 | Sink | `SQLITE_ADAPTER_MANIFEST` |
| PostgreSQL | No | Yes | Full production | 18 | Source | `POSTGRES_ADAPTER_MANIFEST` |
| TestKit in-memory | Reference only | Reference only | Not production | process memory | Both | Test-only semantics |

[Part 42](sqlite-local-adapter-completion.md) records SQLite target-specific certification.
The declared capabilities and tested engine version come from the adapter manifest. A production
certification claim requires real-engine evidence for the target and capability profile.
PostgreSQL uses database-neutral authority traits for jobs, workflows, and typed side effects.
The same adapter persists fixed-interval schedules and materializes their child jobs atomically.
[Part 23](background-jobs-durable-workflows-side-effects-completion.md) records the adapter
contracts and PostgreSQL test evidence.

The same support data is generated directly from the built-in manifests with:

```bash
cargo run -q -p aequora-cli -- inspect adapters
```

`inspect adapter sqlite` exposes the same manifest, `verify pair sqlite postgresql` checks
its local role and PostgreSQL's authority role, and `doctor adapters` validates both local
pairings. `cargo test -p aequora-cli --lib sqlite_is_inspectable_and_verifies_only_as_the_local_role`
covers the named adapter, valid pairing, and reversed-role rejection.

## Remaining / Left & Environment Gates

The active pairing uses Stoolap on the client and PostgreSQL as authority. The live CI lane
selects only its required features and verifies recovery from a lost HTTP response across both
storage engines.

**Repository and host integration.** Concrete record conversion, consistent snapshot
selection, and atomic target publication are necessarily implemented by each application adapter
because Aequora does not know its business tables. Adapter authors use `CanonicalValueConverter`,
golden `ConversionFixture` values, `CanonicalRecordSource`, and `CanonicalRecordSink`; the shared
orchestration rejects invalid paging, schema drift, tampering, incomplete staging, and undeclared
conversion loss.

`aequora verify export` is deliberately offline and credential-free. Opening a live database,
choosing application records, resetting an authority timeline, or overwriting a target requires an
explicit host command around a concrete source/sink. Built-in health APIs can be exposed by that
host after it supplies connections. No generic CLI command guesses mappings or accepts database
credentials on Aequora's behalf.

Concrete CDC bridges, an end-to-end cross-engine local store cutover, a runtime multi-store
registry, graph mapping, generic CRUD, and automatic semantic mapping remain deferred.
The Part 09 and Part 26 contracts cover CDC catch-up and fenced migration planning.
See [Part 09](bulk-import-export-seed-migration-completion.md) and [Part 26](legacy-application-compatibility-incremental-adoption-completion.md).

**Environment.** Run the configured direct/pooled database contracts and certify mapping fidelity,
target capacity, backup/restore, and cutover using the engines and datasets in scope.

## Verification

```bash
cargo test -p aequora-store -p aequora-store-sqlite -p aequora-store-stoolap -p aequora-store-postgres --lib
cargo test -p aequora-types -p aequora-authority -p aequora-cli
cargo check -p aequora --all-features --all-targets
cargo run -q -p aequora-dev -- check
cargo xtask check database-neutrality
```

The self-hosted PostgreSQL and hosted Neon jobs run the same Stoolap recovery contract.
See the [hosted qualification commands](postgresql-neon-authority-completion.md#hosted-neon-qualification)
for the required Neon endpoint pair.

The November 28, 2026 verification passed
`stoolap_client_to_postgres_authority_over_http_is_real` with Stoolap 0.5.1 and an isolated
local PostgreSQL authority. The same Stoolap recovery contract passed on hosted Neon with
pooled runtime and direct migration endpoints. Both hosted contracts passed again
through schema revision 75. Stoolap schema revision 8 adds proof-bound repair and durable receipt replay, with bounded PostgreSQL partition export from the exact verified scan boundary. Migration 59 adds reviewed remote repair dispatch and receipt verification for authenticated devices; Stoolap revision 9 commits action-bound remote repair evidence atomically. Migrations 60–61 add tenant-wide legal hold and reviewed compatibility publication contracts. Migrations 62–64 add selector-specific holds and reviewed audit export/copy purge. PostgreSQL revision 66 and Stoolap revision 10 add device-scope recovery fencing and atomic installation receipts. PostgreSQL revision 67 adds reviewed scope-generation fences and per-binding installation floors. Revision 68 adds exact subject, class and matter legal holds with conservative retention. Opt-in authenticated HTTP installation receipt delivery uses the same binding and scope authorization boundary. Deployment acceptance is tracked in the [Part 37 report](postgresql-neon-authority-completion.md).
See the [Part 38 verification record](stoolap-local-persistence-completion.md#completed-verification).

PostgreSQL migrations 69–70 add digest-only credentials, exact scope membership projections and versioned subject classification. Verified canonical snapshot export, classified erasure planning, verified key destruction dispatch, fenced maintenance job handlers and graceful TCP shutdown are available. Domain mutation and custody adapters, deployed worker composition, broker/provider integration, production fencing and switchover qualification remain open.

Migrations 71–75 add exact historical subject coverage, audited snapshot export custody and reviewed purge, external identity bindings, promotion host receipts and lease-fenced reviewed governance jobs. Domain erasure receipts commit within Tx B. The HTTPS provider gateways and Tokio worker host are available; physical provider fencing, custody, application command mappings, deployment scheduling and production qualification remain open. The December 20 batch adds bounded historical classification discovery, domain command-envelope construction and receipt recovery, reviewed signing-key rotation/revocation, dedicated governance worker polling with lookup-only reconciliation, and the portable HTTPS promotion-control adapter. Five live local PostgreSQL tests passed across jobs, feed and epoch witness. The Stoolap-to-PostgreSQL HTTP lost-reply contract also passed again. Hosted Neon direct/pooled authority and Stoolap lost-reply qualification passed on a disposable database through migration 75. A disposable logical backup and restore matched the row counts and digests of eight ledger, journal, audit, job, admin and governance tables. Physical provider qualification, domain classification/handlers, encryption-key lifecycle, deployed scheduling, production PITR and load/soak remain open.

The December 21 continuation adds migrations 76–78 for verified archive coverage, audited protected incident-bundle access and reviewed normal/forced promotion execution. The migration 75 provider contract now covers encryption rotation/rewrap and incident bundle custody and hold-aware expiry purge, while the domain erasure worker submits exact mapped commands through the application authority pipeline. Local PostgreSQL jobs/feed/epoch-witness suites and a physical WAL PITR drill passed. The hosted Neon direct/pooled authority and Stoolap HTTP lost-reply contracts both passed through migration 78. The disposable qualification database was removed. Actual domain classification/handlers, protected artifact storage/expiry, provider physical fencing, deployed worker scheduling, production throughput, soak and hosted PITR remain open.

Migration 79 adds tenant-scoped incident and bundle metadata with audited access and receipt-atomic custody/purge projections. The PostgreSQL adapter supplies bounded physical artifact storage, four metadata-only diagnostic sections, verified retained-event classification and a lease-fenced domain erasure polling pass. See the [diagnostics report](diagnostics-forensics-reproducible-incident-bundles-completion.md) and [governance report](data-governance-retention-erasure-completion.md). Application-specific classification and handlers, external provider and worker deployment, physical fencing and switchover, production load/soak and hosted PITR remain open.

Migration 79 local PostgreSQL jobs/feed and Stoolap 0.5.1 HTTP lost-reply pairing passed. A physical PostgreSQL 18 named-point WAL recovery matched seven registry, governance, ledger and audit table counts and row digests and preserved only the pre-target marker. Hosted Neon direct/pooled authority (273.80 s) and Stoolap lost-reply pairing (78.86 s) passed through migration 79. The disposable hosted database was removed. Hosted PITR and production restore qualification remain open.

The application integration continuation adds exact domain-handler routing, bounded retained journal classification pages, Scope/Authority/Integrity diagnostic collectors and authorized protected evidence assembly with immutable object read-back. Existing Tx B receipt and consumer cursor boundaries are preserved. See the [governance report](data-governance-retention-erasure-completion.md) and [diagnostics report](diagnostics-forensics-reproducible-incident-bundles-completion.md). Actual application mappings, live fenced provider custody integration, production deployment and hosted PITR remain open.

The hosted Neon direct/pooled authority and physical artifact qualification passed on migration 79 (261.78 s), followed by hosted Stoolap lost-reply pairing (78.33 s). The disposable hosted database was removed.

Migration 80 adds a fenced authority-local protected incident custody and
guarded removal provider with atomic receipt persistence, audited encrypted
reads, additional metadata collectors, and owned provider/domain runtime
handler registration. The existing authority transaction fence, OperationId
receipt and consumer cursor contracts are preserved. External physical-copy
retention, separate artifact-provider fencing, deployed application mappings,
provider custody, production load/soak and hosted PITR remain open. See the
[diagnostics report](diagnostics-forensics-reproducible-incident-bundles-completion.md)
and [jobs report](background-jobs-durable-workflows-side-effects-completion.md).

Migration 80 local jobs/feed, normal-runtime handlers and Stoolap lost-reply pairing passed. A physical PostgreSQL named-point restore matched nine table row counts and digests, including the custody and purge records, and excluded the post-target marker. Hosted Neon direct/pooled migration 80 and diagnostic/object qualification passed (264.47 s).

Hosted migration 80 custody and guarded purge postconditions were verified directly from the durable database (two completed jobs, two attempts, one custody artifact and one purge receipt, local protected bytes removed). The hosted Stoolap pairing passed on retry (82.33 s); the disposable database was removed. Production physical-copy and KMS evidence remains deployment-owned.

## December 21, 2026 host integration reconciliation

Private provider ingress, fenced external worker groups, typed historical classification and bounded tenant diagnostic collectors extend the tracked contracts. Focused local Axum, diagnostics, job workflow, PostgreSQL jobs/feed/live and Stoolap HTTP pairing passed. Journal coverage checks source identity in the governance transaction; these paths preserve existing transaction, cursor, outbox and operation identity boundaries. See [plan.md](../plan.md) and the linked Part 14, 16, 23, 24 and 25 reports. Application mappings, deployed-data classification, production provider custody and KMS/retention evidence, worker deployment, physical fencing and switchover, load/soak and hosted PITR remain open. SQLite remains on hold.

The fresh hosted Neon direct migration/pooled runtime test passed through migration 80 (336.57 s), including typed journal/snapshot classification. The hosted Stoolap 0.5.1 HTTP lost-reply pairing passed (87.55 s). The disposable database was removed. Hosted PITR and production qualification remain open.

## December 22, 2026 classification and retention reconciliation

Bounded snapshot classification pages reuse exact source-root verification and immutable coverage publication. The school ERP attendance reference maps both subject-bearing fields and rejects unknown history; its PostgreSQL/Neon commands require explicit tenant, scope, profile and scan position. Independently authorized HTTPS retention lookups require exact per-surface evidence for every registered external surface before local purge. The isolated replay collector serves only bounded derived, request-bound metadata. See [plan.md](../plan.md) and its Part 14, 24 and 25 links. Additional business schemas, production classification, actual provider fences and KMS/physical retention evidence, deployed workers, production throughput/soak and hosted management-plane PITR remain open. SQLite remains on hold.

Local Axum (11), diagnostics (14), HTTP (7), live PostgreSQL scoped classification and attendance exact coverage, and Stoolap HTTP lost-reply pairing passed. A disposable PostgreSQL logical `pg_dump`/`pg_restore` drill preserved counts and exact SHA-256 row digests for journal subject coverage (5), snapshot subject coverage (5), publication roots (8), applied operations (17), audit rows (17), retained sync events (14), and durable side-effect jobs (15). The restored database was removed. Hosted PITR requires an authenticated Neon management session.

Fresh disposable hosted Neon direct migration/pooled runtime through migration 80 passed (324.70 s). The same database passed the real attendance subject-coverage test through direct/pooled endpoints (112.28 s), including scope-filtered journal/snapshot publication, exact replay and rejection of changed coverage, and Stoolap 0.5.1 HTTP lost-reply pairing (86.95 s). The disposable database was removed. Hosted point-in-time restore was attempted at the management-plane authentication boundary. The installed Neon CLI profile returned `invalid_grant` for its stored OAuth session, preventing project/branch discovery and disposable restore-branch creation. SQL credentials remained valid. Reauthentication is required for hosted PITR; no production branch was modified.

## External diagnostic and protected preparation integration

Exact metadata-only remote collection and independently authorized encrypted preparation ingress are available. The PostgreSQL preparation adapter revalidates the persisted live attempt before and after assembly, and custody still checks the fence at physical commit. See [plan.md](../plan.md) and Parts 14, 24 and 25. Actual domain mappings, deployment-specific telemetry and external physical effect providers, KMS/retention, worker deployment, physical fencing/switchover, production load/soak and hosted PITR remain open. The Neon management session again returned `invalid_grant`. SQLite remains on hold.

Axum and diagnostics library suites (26 tests), HTTP library suite (8 tests), fresh local `postgres_jobs` (24.53 s) and Stoolap 0.5.1 local HTTP lost-reply pairing (0.74 s) passed. The initial reused job database returned `UnsafeOperation`; a fresh disposable database passed the same unchanged correctness assertions. Strict Clippy and formatting passed. The local sequential 256-event attendance workload committed 256 operations in 1.300 s (about 197 operations/s), classified two 128-event pages in 0.522 s (about 490 events/s), and created/classified the verified snapshot in 0.041 s. Repeating the workload for 32 rounds on a fresh disposable PostgreSQL database completed 8,192 commits, 8,192 journal classifications and 32 verified snapshots in 47.77 s with zero failed rounds. The disposable repeat database was removed. These are local synthetic measurements, with production workload and sustained soak qualification still open.

Hosted Neon `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 (429.74 s), including direct migrations, pooled runtime and the new live-fenced preparation adapter. Hosted Stoolap 0.5.1 lost-reply HTTP pairing passed (77.71 s). The disposable hosted database was removed. Physical external-copy proof used a fixture; live separate storage and KMS/retention provider qualification remain open. Management authentication blocked that attempt. The subsequent [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed point-in-time recovery.

## Independent protection verification and coordinated worker deployment

Bounded exact protected artifact decoding and independent recipient, decrypted archive, signature, reviewed plan, manifest, inventory and sanitized-section verification are available before physical custody. The authority still revalidates the live transaction fence at effect commit. `WorkerDeployment::serve` couples HTTP draining with worker admission and waits for both to drain. See [plan.md](../plan.md) and affected reports. Actual application mappings, deployed telemetry, qualified KMS/retention and separate physical effect providers, infrastructure switchover, production workloads and hosted management-plane PITR remain open; SQLite remains on hold.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

The December 26 hosted rerun was interrupted after endpoint connection refusals and a stalled test. The recovered December 22 disposable database had one protected artifact, one attempt and zero purge receipts before the rerun. The database was removed after the stalled run. The new verification hook has fresh local coverage only. Earlier hosted migration 80 qualification remains historical. Management access again returned `invalid_grant`, blocking hosted PITR.

## December 26 runtime qualification

Stoolap 0.5.1 and local PostgreSQL passed the real HTTP lost-reply test. Six clients sent 29,552 operations over 3,694 HTTP exchanges in the measured 180.89-second interval. The latest Neon rerun failed during resolution and transaction processing. The hosted pairing still needs a clean run.

[Evidence and outstanding gates](../plan.md#december-26-runtime-qualification)

## December 27 signed host admission

The local PostgreSQL and Stoolap workload emitted complete latency samples and counted transport, storage and scheduler retries. The paced six-client hot-key and eight-client independent-key runs passed. Unpaced contention failed the zero-retry objective. Hosted Neon recovery and provider acceptance remain open.

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The PostgreSQL writer and six Stoolap 0.5.1 clients ran a 300-second local hot-key workload with 27,742 acknowledgements and zero transient retries. A separate physical backup was verified and restored via archived WAL to a named point. The managed Neon restore and lost-reply rerun remain blocked by distinct management and prior SQL failures. See [recovery evidence](postgresql-neon-authority-completion.md#december-27-provider-custody-and-recovery).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The PostgreSQL storage host implements the existing inventory and verifier interfaces. Its Linux file effects stay inside the PostgreSQL adapter. A real hosted writer passed the authority suite. Lost-reply replay across the Stoolap HTTP route passed on the initial drill and again on the restored child. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 38](stoolap-local-persistence-completion.md#fenced-file-retention-and-supervised-hosts). Actual domain maps, storage policy and device endurance need operator evidence.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The PostgreSQL workload used memory-backed Stoolap clients on loopback. All three workload profiles passed count reconciliation after drain. Target device, real mapping review and production release acceptance remain open. See [Part 14](data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The release HTTP exercises used PostgreSQL and in-memory Stoolap. Each return route reconciled 960 acknowledgements plus one functional write in the durable SQL counts. The attendance host expects an initialized writer and uses runtime credentials for preview and execution. Production mappings and target certification require reviewer evidence. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The release workload used ephemeral Stoolap clients, a loopback authority and PostgreSQL persistence. The pacing control is scoped to the synthetic harness. The task example needs an existing runtime endpoint during review and publication. Application owners still need to review their own records. See [Part 14](data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The test harness uses the existing Stoolap client and PostgreSQL authority. `TenantAdmission` controls when the device can start work. Pending operation identifiers survive retries and drain. Independent SQL counts in [Part 37](postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) reconciled the measured histories. Target-side interoperation still requires the approved pooler, storage and service policies. SQLite remains on hold.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
