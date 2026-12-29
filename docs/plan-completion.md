# Aequora implementation completion audit

[plan.md](../plan.md#implementation-status) is the active tier-by-tier index for the 49 numbered
specifications and the three root specifications. It links each specification to its dedicated
report and tracks remaining implementation, host integrations, and target acceptance.

Parts [01](formal-correctness-completion.md), [16](authority-failover-timeline-epochs-fork-detection-completion.md),
and [18](backpressure-admission-fairness-overload-completion.md) now have dedicated reports.
[Part 40](dioxus-client-integration-completion.md) is archived. The active release scope is defined
by [Part 50](v1-productization-ga-completion.md) and the checked-in v1 manifests.

The historical section ranges below identify the original implementation audit. The dated
verification record documents that revision.

The November 27, 2026 audit ran the focused tier gates, the formal/invariant TestKit suites,
the archived Part 40 gate, the official adapter library suites, and the loopback PostgreSQL
authority case. Deployment evidence remains tracked in the individual reports and
[plan.md](../plan.md#open-environment-and-release-gates).

The November 28, 2026 update raised the workspace minimum to Rust 1.88 and verified the
[Stoolap 0.5.1 adapter and on-disk upgrade](stoolap-local-persistence-completion.md).
[Part 28](multi-consumer-change-feed-completion.md) added strict archive segment verification.
[Part 49](supply-chain-governance-completion.md) refreshed both lockfiles against RustSec
and records the open bundled SQLite advisory.
[Part 16](authority-failover-timeline-epochs-fork-detection-completion.md) added serialized
witness reservations. [Part 18](backpressure-admission-fairness-overload-completion.md) added
an Axum load sampler for the shared admission controller.
[Part 23](background-jobs-durable-workflows-side-effects-completion.md) added a local worker
loop and bounded schedule and outbox passes. [Part 24](operational-control-plane-admin-api-completion.md)
added atomic recovery of verified admin completion and its audit event.
[Part 23](background-jobs-durable-workflows-side-effects-completion.md) also records durable
workflow event receipts and delayed jobs in the same transaction as their transitions.
[Part 28](multi-consumer-change-feed-completion.md) added reviewed staging for large initial
feed snapshots, with cursor installation gated on publication.
The Part 23 and Part 28 reports also record durable timer delivery and reviewed pin renewal.
[Part 28](multi-consumer-change-feed-completion.md) records governed internal archive publication,
atomic archive checkpoints, and exact broker receipt validation.
It also records exact-boundary archive reads and the verified archive compaction gate.
The internal replay path now applies archive batches through the transactional feed checkpoint.
The PostgreSQL broker outbox records minimized checkpoint handoffs, delivery attempts,
and reconciled receipts. Prior-epoch confirmation records the independently reviewed
receipt and approval evidence together under the current authority fence.
Reviewed current-epoch retry holds the original head and records immutable provider proof
that the old attempt accepted zero events and can never accept a delayed request.
Reviewed prior-epoch disposition retains the original outbox intent and independently
approved skip decision for best-effort publications with verified non-delivery.
The epoch continuation path verifies paged journal prefixes across a durable authority
transition before rebinding the cursor at the same sequence. Compaction preserves the
proof at the journal floor in the same transaction as deletion.
Eligible PostgreSQL feed checkpoints extend and commit the proof with the cursor.
Single-scope per-entity partitions use independent durable cursors and one immutable routing set.
Unordered groups register multiple same-tenant scopes atomically and retain independent offsets.
Bounded archive passes publish and checkpoint one segment, compact within a requested
boundary, and stop replay at the hot journal.

[Part 23](background-jobs-durable-workflows-side-effects-completion.md) records the live
PostgreSQL 18 verification for jobs, workflows, recurring schedule materialization, and typed
side effects in Tx B, plus bounded local and provider attempts, reconciliation, and result
operation identity. Host integrations remain tracked in [plan.md](../plan.md#open-repository-and-host-integration).

[Part 24](operational-control-plane-admin-api-completion.md) records PostgreSQL admin plan,
approval, audit, maintenance execution, and reviewed emergency write fencing at Tx B.
ReadOnly and Recovery also block new PostgreSQL canonical writes. Maintenance and
scope-feed pause and resume use durable recovery receipts. PostgreSQL stops new job claims
during maintenance, with exact receipts for job cancellation, quarantine and guarded retry.
Lookup-only provider reconciliation and planned dynamic-policy updates and rollback have
durable recovery receipts. Expired business deadlines permit only reviewed lookup-only
recovery; registered device revocation also fences Tx B. Tenant read-only and suspension fence Tx B and new job claims. The maintenance
controller accepts generation-bound durable evidence. Durable snapshot scheduling, reviewed logical expiry and publication roots support
verified admin receipts and interrupted completion recovery. Migration 58 provides bounded scheduled integrity scans with exact durable result receipts and recovery. Host device credential validation,
request and connection drain, provider lookup routing,
runtime policy propagation, additional admin executors, and their recovery evidence remain open.

Stoolap migration 8 adds proof-bound replica repair and durable exact-request receipt recovery. Migration 59 adds reviewed device-bound remote admin repair dispatch and authenticated completion verification. Stoolap migration 9 stores the shared remote receipt atomically and replays it after cursor advancement. Client transport and credential enforcement remain open.

Migrations 60–61 add tenant-wide legal hold creation/release with retention fences and reviewed compatibility publication with immutable fleet-bound receipts. Migrations 62–64 add entity/time holds and bounded audit export with reviewed expired-copy purge. Precise subject/classification membership, domain erasure, external storage enforcement and runtime fleet integration remain open.

Migration 65 adds durable non-writer regional drain admission, immutable recovery receipts, router and replica-guard exclusion, and region-pinned and host-bound worker claim fencing. Physical connection drain and deployment propagation remain open.

Migration 66 and Stoolap revision 10 add device-scope forced rebootstrap admission and atomic installation receipts. Migration 67 adds reviewed scope-generation recovery barriers and durable per-binding installation floors. Migration 68 adds exact subject, class and legal-matter holds with conservative retention. Opt-in authenticated HTTP receipt delivery, binding-aware admission, regional HTTP drain and a host-driven cutover polling loop are available. Concrete credential verification, membership projection, deployed polling and physical shutdown remain open.

Reviewed PostgreSQL feed cutovers persist the scheduled poll with the source drain.
The host can resume it after interruption and recover admin completion from its receipt.

[Part 28](multi-consumer-change-feed-completion.md) records PostgreSQL scope feeds,
reviewed resets, staged rebuilds, and time-bounded retention pins. Ordered cross-scope
checkpoints can stage minimized broker publications while merging archived and retained
events. Dispatch waits for durable receipt evidence before advancing to the next position.
A fenced provider can retry the same position after approved permanent non-delivery evidence.
An independently reviewed, drained route can retain its native scope offsets across a direct epoch transition. Witnessed rollover verifies an externally retained source digest against retained or verified archived scope tips. A compacted successor prefix needs contiguous verified archive coverage through the journal floor. An exact reviewed prior-epoch receipt can resolve an ambiguous send before rollover. Eligible best-effort routes also support reviewed disposition backed by publication-wide non-delivery evidence.
Reviewed archive repair, proven snapshot rebuild, and independently reviewed best-effort disposition can resolve a compacted quarantine while preserving its history.

| Sections | Requirement area | Current evidence | Status / remaining proof |
|---|---|---|---|
| 1–9 | Architecture, authority, objects, layout, dependency direction | Split core/client/server/transport/adapter crates plus four-profile database-neutrality policy | Implemented |
| 10–16 | UUIDv7 IDs, envelopes, entity refs, idempotency, journal, outbox | `aequora-types`, `aequora-protocol`, store capabilities, retry tests | Implemented |
| 17–19 | Atomic local transaction and capability-based adapters | `StoolapDatabase::transact_local_mutation` and real MVCC rollback/commit test | Implemented |
| 20–24 | Client/server/Axum architecture and validation pipeline | `ClientSyncEngine`, `SyncServer`, framed Axum routes, validated request wrapper | Implemented |
| 25–29 | Structural/business/conflict validation and compile-time execution flow | Protocol limits, typed handlers, `IncomingOperation` through `ExecutableOperation` flow | Implemented |
| 30–42 | Exchange DTOs, cursors, ledger, crash recovery, versions, HLC | Framed request/response, exact cursor-completeness checks, complete terminal-result validation, atomic reconciliation, HLC tests | Implemented |
| 43–47 | Conflict strategies, financial safety boundary, deletes, tombstone GC | Policy registry, explicit timestamped LWW, guarded `FinancialOperation` tests, field/CRDT mergers, tombstones, retention planner | Implemented |
| 48–52 | Snapshot bootstrap, consistency, partial sync, partitions | Snapshot-first new-client onboarding, resumable/streaming pages, atomic final install, scope authorization/policies | Implemented |
| 53–59 | Dependency DAG, Guppy, and Tokio/Rayon split | `SmallVec` dependencies, O(V+E) planner, thresholded dedicated Rayon batch planning and parallel hashing, plus Guppy Cargo boundaries | Implemented |
| 60–71 | Postcard/RON/JSON, framing, capabilities, compression, integrity | `AEQ1` frame/checksum, append-only wire discriminants, matched frame/DTO versions, bounded negotiated HTTP/QUIC zstd in both directions, diagnostic RON/JSON | Implemented |
| 72–76 | Authentication boundary, authorization, tenant isolation, atomic server transaction | Connection-derived `AuthContext`, typed authorization, failpoints, and a live PostgreSQL 18 atomic transaction | Implemented |
| 77 | PostgreSQL adapter | Concrete `SqlxPostgresBackend`, migration, transaction, journal, snapshot, compaction, audit, adapter contracts, and current-revision PostgreSQL 18 live tests | Implemented |
| 78 | Stoolap adapter | Concrete `StoolapDatabase`, versioned local schema, atomic domain/outbox API, reconciliation, conflict and snapshot storage, persistent real-engine tests | Implemented |
| 79–81 | Domain integration and typed/dynamic operation registry | Typed registry, erased dispatcher, schema migration windows | Implemented |
| 82–87 | Reconciliation, accepted/modified/rejected results, conflict inbox | Atomic reconciler, terminal outbox states, durable generic conflict inbox | Implemented |
| 88–99 | Error taxonomy, retry/backoff, state machine, batching, HTTP/Axum | Typed retries, mutation debounce/max-wait, operation and exact framed-byte batch ceilings, adaptive RON tuning, bounded Reqwest/Axum transport | Implemented |
| 100–101 | Attachment/blob architecture | BLAKE3 refs/manifests plus bounded atomic reference-store publication and incomplete-upload tests | Implemented |
| 102–106 | Threat model, resource limits, bounded wire types, serialization/database safety | Runtime and decoder allocation limits, client-side advertised response/snapshot enforcement, and no raw SQL DTO | Implemented |
| 107–109 | Observability, trace context, metrics | Correlated observers, exact transport bytes, retry count, scoped journal lag, client gauges, validation/execution/database timings | Implemented |
| 110–115 | RON config, feature flags, builders, coordinator and UI notification | Strict conversions through client/server/HTTP/Axum/QUIC/compute/coordinator, dependency-gated adapters, type-state builders, status/health watches | Implemented |
| 116–117 | Local-first reads and atomic local writes | Real Stoolap transaction API/test and runnable local repository example | Implemented |
| 118–123 | ERP examples, concurrent/same-field conflicts, referential integrity and IDs | Runnable typed attendance flow plus field-merge and UUID tests | Implemented |
| 124–125 | Database and domain schema migrations | Checksummed PostgreSQL and Stoolap ledgers, serialized server migration, crash-replay-safe local DDL, and typed payload migration windows | Implemented |
| 126–127 | Old clients and forced resynchronization | Append-only protocol enum proof, compatibility windows, typed upgrade directive, cursor-floor resync and automatic bootstrap | Implemented |
| 128 | Safe compaction | Conservative watermark planner, persistent journal floor, ledger-preservation tests | Implemented |
| 129 | Sync journal versus permanent audit log | Separate `AuditLog` capability/schema, atomic audit commit, and compaction-preservation tests | Implemented |
| 130–131 | Testkit and deterministic simulation | In-memory stores, clocks, transports, simulator, and reusable local/authority adapter conformance contracts | Implemented |
| 132 | Property invariants | Generated idempotency, cursor, outbox, applied-event, convergence, version, merge, and compaction properties | Implemented |
| 133 | Fuzzing | Four libFuzzer targets plus 128-run smoke execution for each | Implemented |
| 134 | Failure injection | Ten authoritative transaction failpoints including audit, plus lost-response and transport failures | Implemented |
| 135 | Model-based testing | 64 generated two-client histories compared with a reference authority | Implemented |
| 136–138 | Independent benchmarks, targets, memory strategy | Criterion harness executed across ten pipeline measurements; `SmallVec` and bounded decode allocations | Implemented |
| 139–143 | Async/locking/aggregate and internal/client pipelines | No global async-held mutex; database atomic boundaries; explicit processing and reconciliation phases | Implemented by architecture and tests |
| 144 | Proposed crate responsibilities | Every proposed crate exists, plus focused config/HTTP/QUIC/CRDT/partition/routing crates | Implemented |
| 145–152 | Actual ERP integration, data flow, server-originated changes, command bus reuse | Runnable typed Stoolap attendance flow and tested journal-safe server command path | Implemented |
| 153–156 | Domain semantics, SQL boundary, dependencies, dependency isolation | Raw SQL absent; adapters isolated; default facade excludes Axum/Reqwest/database crates | Implemented |
| 157–160 | Phase 1–4 features | All named phase features have corresponding crates and direct tests | Implemented |
| 161 | Recommended first API | Constructors and type-state client/server builders | Implemented |
| 162 | Thirteen permanent invariants | Named property/integration tests, guarded financial policy, persistent Stoolap proof, and current-revision live PostgreSQL proof | Implemented |
| 163–165 | Architecture diagrams and final project guidance | The applicable `sys-arch/` specifications, README guidance, runnable examples, and this evidence matrix | Implemented |
| 166 | Phase 5 production operational resilience | Shared Axum admission permits, exchange/bootstrap deadlines, `Retry-After`, split liveness/readiness, async application probes, strict RON mapping, payload-free metrics, and deterministic saturation/timeout/readiness tests | Implemented |
| 167 | Phase 6 graceful draining and zero-downtime lifecycle | Race-free `ServerLifecycle`, exact admitted count, irreversible draining, readiness short-circuit, transient new-work rejection, bounded typed drain outcomes, RON deadline, metrics, and concurrency tests | Implemented |
| 168 | Phase 7 multi-tenant fair admission | Authenticated pre-body tenant admission, atomic global/tenant counts, bounded idle-counter cleanup, distinct transient `429`, strict RON relationships, payload-free metric, and deterministic noisy-neighbor isolation test | Implemented |
| 169 | Phase 8 authenticated tenant request-rate limiting | Per-tenant token buckets before body decoding, configurable sustained/burst limits, bounded inactive state with safe eviction, transient `429`, payload-free metric, strict RON mapping, and deterministic refill/isolation/retention tests | Implemented |
| 170 | Phase 9 bounded HTTP body ingestion | Deadline- and byte-bounded custom Axum body extraction after admission, transient `408`, permanent `413`, automatic permit release, strict RON mapping, payload-free metrics, and adversarial slow/oversized stream tests | Implemented |
| 171 | Phase 10 Part 18 overload architecture | Runtime-neutral hierarchical admission, resource permits, request-shape limits, bounded fair queues, load hysteresis, security-preserving brownout, transport/server integration, and `AEQ-INV-LOAD001` through `LOAD009` | Implemented |
| 172 | Phase 11 Part 19 performance and memory architecture | Runtime-neutral profiles/budgets, `Bytes` and borrowed codec boundaries, header-first rejection, bounded CPU submission, streaming snapshot/blob APIs, paged UI state, hot-query contracts, fixed workloads, attributed regression reports, and `AEQ-INV-PERF001` through `PERF009` | Implemented |
| 173 | Phase 12 Part 20 resource-constrained client architecture | Platform-neutral device context, four validated profiles, resource admission and scheduler caps, protected eviction/preflight, durable checkpoints, lifecycle hooks, coarse negotiation, fault-profile contracts, and `AEQ-INV-CLIENT001` through `CLIENT009` | Implemented |
| 174 | Phase 13 Part 21 protocol negotiation and compatibility governance | Runtime-neutral `aequora_protocol::compat`, independent version domains, bounded server-selected negotiation, fail-closed required capabilities, stable registry IDs, retry-only/upcaster contracts, read-only grace, fleet-aware feature gates, golden hello fixture, compatibility CLI, and `AEQ-INV-COMP001` through `COMP009` | Implemented |

## Release gates

Completion requires all of the following from the final workspace state:

```text
cargo fmt --all -- --check
cargo run -p aequora-dev --locked -- check
cargo xtask check database-neutrality
cargo xtask check performance
cargo xtask check client-resource
cargo xtask check compatibility
cargo +1.88.0 check --workspace --all-targets --all-features --offline
cargo check --workspace --all-targets --all-features --offline
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-features --offline
RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --all-features --no-deps --offline
cargo check --manifest-path fuzz/Cargo.toml --bins --offline
cargo bench -p aequora-testkit --bench core_pipeline --no-run --offline
cargo package --workspace --no-verify --allow-dirty --locked --offline
cargo run -p aequora --example in_process --features testkit --offline
cargo run -p aequora --example school_erp --features stoolap,testkit --offline
```

The PostgreSQL gate runs when `AEQUORA_TEST_POSTGRES_URL` is set. The
[hosted Neon qualification job](postgresql-neon-authority-completion.md#hosted-neon-qualification)
requires both endpoint URLs and runs the authoritative transaction and Stoolap pairing tests
against that database. Stoolap real-engine tests run in the normal all-feature workspace suite.
The PostgreSQL witness and candidate CI databases also exercise
[retryable authority promotion](authority-failover-timeline-epochs-fork-detection-completion.md#postgresql-promotion-orchestration).

## Historical verification record

Verified from the 2026-08-11 source state:

- formatting, Rust 1.87 all-target/all-feature checking, stable strict Clippy, rustdoc warnings,
  Guppy boundaries, database-neutrality profiles, fuzz-target builds, benchmark build, packaging,
  both runnable examples, and `git diff --check` passed;
- the complete all-feature workspace suite passed, including 27 sync invariants, seven generated
  properties, the model-based history test, compressed HTTP and QUIC loopback tests, and real
  persistent Stoolap transactions;
- the added adversarial tests prove exact cursor completeness, complete terminal operation
  results, framed push/response byte ceilings, snapshot-first onboarding, mutation debounce,
  retry/journal-lag metrics, append-only conflict-policy wire discriminants, pre-body admission
  saturation, permit release after cancellation, authoritative execution deadlines, independent
  liveness/readiness semantics, and bounded dependency probes;
- Phase 5 operational failures return explicit transient `503`/`504` responses with
  `Retry-After`; strict RON rejects zero operational bounds, maps valid bounds into Axum, and
  payload-free metrics count overloads, deadlines, readiness checks, and readiness failures;
- Phase 6 proves that drain admission cannot race past a zero in-flight observation, dependency
  probes stop after draining, admitted work can finish, deadlines return the exact remaining count,
  and lifecycle gauges/outcomes remain payload-free;
- Phase 7 proves that a saturated tenant receives `429` without preventing another tenant from
  using remaining global capacity, both counts release on permit drop, idle tenant counters are
  removed, and the overload metric contains no tenant identifier;
- Phase 8 proves burst exhaustion and monotonic capped refill, rejects rate excess before decoding,
  preserves another tenant's capacity, never evicts an active bucket, removes expired inactive
  state, bounds tracked buckets, and keeps `429` transient in the HTTP client;
- Phase 9 proves a never-ending body reaches bounded `408` without service execution, releases its
  permit for a valid retry and drain, rejects streamed wire overflow with permanent `413`, and
  records both ingestion failures without body or identity data;
- the historical implementation reconciliation recorded in `docs/next-completion.md` and `ACID.md`
  adds explicit adapter durability declarations,
  concurrent duplicate/version-race conformance, bounded PostgreSQL deadlock/serialization retry,
  real rollback/restart/snapshot-install proofs, transaction metrics, and durable due-only client
  retry scheduling through Stoolap schema revision 2;
- the database-neutrality gate compiled and inspected custom/custom, Stoolap/custom,
  custom/PostgreSQL, and Stoolap/PostgreSQL feature profiles without cross-adapter leakage; and
- all 26 publishable crates plus the non-publishable `aequora-dev` utility produced package
  archives in dependency order.

The current revision was also verified against a fresh disposable PostgreSQL 18.4 server on
2026-08-11. The two adapter tests passed transaction atomicity, schema/migration-ledger,
snapshot/compaction, and adapter-contract coverage. The two facade integration tests passed the
database-neutral persistent Stoolap client through HTTP/Axum to PostgreSQL, including the
bidirectional server-originated-change path. The server was then shut down and its two inspected
temporary data/socket directories were removed. Neon pooled/direct URLs were unset, so only the
Neon-specific live branch remains an environment-conditional CI gate rather than being falsely
reported as executed.

The workspace MSRV is Rust 1.88. The lockfile intentionally holds transitive Stoolap, URL/ICU, and
SQLx dependencies to versions that compile at that baseline.

`.github/workflows/ci.yml` reproduces these gates in independent stable, MSRV, live PostgreSQL, and
artifact jobs with read-only repository permissions and per-job timeouts.

PostgreSQL migrations 69–70 add digest-only credentials, exact scope membership projections and versioned subject classification. Verified canonical snapshot export, classified erasure planning, verified key destruction dispatch, fenced maintenance job handlers and graceful TCP shutdown are available. Domain mutation and custody adapters, deployed worker composition, broker/provider integration, production fencing and switchover qualification remain open.

Migrations 71–75 add exact historical subject coverage, audited snapshot export custody and reviewed purge, external identity bindings, promotion host receipts and lease-fenced reviewed governance jobs. Domain erasure receipts commit within Tx B. The HTTPS provider gateways and Tokio worker host are available; physical provider fencing, custody, application command mappings, deployment scheduling and production qualification remain open. The December 20 batch adds bounded historical classification discovery, domain command-envelope construction and receipt recovery, reviewed signing-key rotation/revocation, dedicated governance worker polling with lookup-only reconciliation, and the portable HTTPS promotion-control adapter. Five live local PostgreSQL tests passed across jobs, feed and epoch witness. Hosted Neon direct/pooled authority and Stoolap lost-reply tests passed again through migration 75. A disposable logical backup and restore matched the row counts and digests of eight ledger, journal, audit, job, admin and governance tables. Physical provider qualification, domain classification/handlers, encryption-key lifecycle, deployed scheduling, production PITR and load/soak remain open.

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

Parts 14, 16, 23, 25, 37, 38, 39, 45 and 47 have fresh local evidence. The worker recovered its admin receipt after a single claim. The HTTP collector rejected an unrelated incident and signaled a partial inventory. The task workload published coverage for 29,552 reviewed synthetic events across 231 pages and replayed each page with zero gaps. Local physical replication, promotion, connection switching and separate-tablespace custody were exercised.

The hosted rerun reached migration 80 but failed custody and lost-reply checks. The hosted task test was terminated after a stall. Neon confirmed the disposable database was dropped. The subsequent [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed point-in-time recovery. Independent providers, fleet acceptance and production workloads remain outstanding.

[Evidence and outstanding gates](../plan.md#december-26-runtime-qualification)

## December 27 signed host admission

Signed task publication, role-specific collector and integrity worker registration, writer checks, process drain and credential-backed unit definitions are available. Local PostgreSQL streaming promotion preserved 124,605 events. Two signed pages classified 256 synthetic task events and replayed without extra receipts. A post-purge logical restore preserved custody evidence and the empty body. Six clients with 16 hot keys passed at a 125 ms interval. The unpaced trial failed the zero-transient policy. Production registration, real data, independent providers, regional traffic, sustained release workloads and hosted PITR remain open.

The strict host example suites passed ten tests. Three separate database fixtures passed on the promoted node, followed by the native job and governance fixture. The independent provider and regional acceptance gates require host evidence.

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The opt-in HTTP custody feature verifies pinned Transit signing and closed signed evidence for incident copies. Independent sign-only roles delivered receipts to the PostgreSQL worker, loopback collector and synthetic task publication path. A new local PostgreSQL PITR drill matched exact post-purge evidence and excluded a subsequent write. The five-minute paced contention run and six-client signer qualification passed. The environment still needs approved customer inventory, deployed fleet supervision, independent storage effect fencing, production provider controls, longer saturation and recovery exercises, regional cutover and hosted management access. Static unit verification and disposable TLS fixtures supply local evidence.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

Local PostgreSQL exercised live review and removal of two registered files on separate Linux filesystems. A signed worker and collector reported readiness and watchdog progress to the Linux user manager. The collector exited on expiry and a terminated worker restarted once. The mixed Stoolap workload ran for 361.128 seconds, including drain, at 80.50 acknowledged operations/s. The signed host, capacity and physical copy results appear in [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts), [Part 47](benchmarking-capacity-planning-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts).

Hosted Neon accepted direct migrations, pooled execution, custody, held-copy removal after expiry, point-in-time recovery, old database connection exclusion and client replay on an isolated recovered endpoint. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#fenced-file-retention-and-supervised-hosts).

**Open release work.** Certify the individual's release role and deployed image, production data inventory, authorized domain classifications, provider key ownership, object version and backup retention, removal from external replicas, release-mode sustained load and regional continuity. Deployed proofs must bind the actual binaries, reviewed manifests and operator policy.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The local manager exercised both signed role replacements including rejection of a mismatched approval key. Database drills covered admission denial, old-session termination, WAL catch-up, two physical promotions and return routing. The authority witness ran separately. The paced workload acknowledged 50,752 independent offers with zero conflicts and verified PostgreSQL count deltas. The reviewed example mapping refused foreign tenants and malformed historical records. See [Part 14](data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load), [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load).

**Remaining.** Review real domain mappings and retention rules with authorized owners. Measure independent key custody, fleet deployment, regional fencing and route rollback under load, hosted recovery authority checks and release-scale sustained performance.

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The attendance example now requires a reviewed inventory for both journal and snapshot coverage. A dedicated Transit approval role signed one synthetic page. Staged manager units admitted both candidate registrations and refused substitutions. A previous receipt key can reconcile a matching durable object during a bounded drain. Two physical PostgreSQL handoffs each accepted 960 release operations through the application. The paced release run above 95 acknowledgements/s passed. The eight-client and unpaced runs exceeded the retry budget. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 15](cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 45](deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

**Still required.** Obtain domain-owner sign-off for deployed schemas, fleet rollout and independent signing and retention evidence. Exercise regional writer fencing, promotion review and traffic restoration together. Qualify the sustained release workload on the actual target and retain the failed profiles for regression.

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The eight-client paced release profile passed twice. The four-client unpaced failure reproduced under the tenant admission limit. Two additional runs passed with explicit pacing at 56 exchanges per second. A 320-second mixed profile passed. See [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks).

The task example now signs the specific page, source identity and writer generation. Reissue authorizations with the current request command. Both renewal watchers exercised healthy, incorrect and restored signatures. The evidence writer and lookup identity passed independent HTTPS permission checks. The epoch witness ran on a separate disposable PostgreSQL instance. See [Part 14](data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks), [Part 15](cryptographic-integrity-key-management-e2e-completion.md#tenant-pacing-and-staged-approval-checks), [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#tenant-pacing-and-staged-approval-checks), [Part 45](deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks).

**Acceptance pending.** Owners must approve real inventories, role bindings and target-fleet changes. Provider signing, storage, regional routing, extended soak on production hardware and measured regional recovery need independently collected evidence. The two unpaced runs remain failed. The prior individual storage response has no definitive original trace.

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The active index contains 49 numbered parts and three root specifications. The numbered specifications reference 421 distinct registered IDs after correction of two illustrative references. Ten historic IDs remain assigned to archived Part 40. Parts 04, 32 and 33 now link the exact registry ranges. [Part 26](legacy-application-compatibility-incremental-adoption-completion.md#managed-credentials-and-bounded-load) and [Part 41](cli-developer-toolchain-completion.md#managed-credentials-and-bounded-load) now check the typed legacy route and preserve read-only inspection of cutover evidence. Part 40 is archived. The [deployment report](deployment-topologies-completion.md#managed-credentials-and-bounded-load) gives the credential migration and interrupted-approval recovery procedure. The worker, collector and reviewer use manager-selected paths. A user manager admitted both temporary serving roles with self-contained database credentials. The physical read rehearsal compared identity and committed counts in both directions. [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) records the independent witness tests. The authority changes used the existing promotion machinery.

The two-slot load trial acknowledged 91,288 operations in 606.519 seconds. The final harness requires every configured client to participate. All twelve passed both the one-minute and ten-minute repeats. [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) retains the uncapped storage and unpaced rate-limit failures. [Part 50](v1-productization-ga-completion.md#managed-credentials-and-bounded-load) tracks the release boundary. Hosted recovery, authorized customer data, fleet access, independent provider qualification and regional production operation still need external evidence.

Both authority runs qualified locally. The final client admitted 12 of 12 devices and acknowledged all 101,520 measured operations in 603.400 seconds. After shutdown and cold restart the receipt, event and audit identities reconciled. The per-device spread was eight operations. Owner sign-off on target hardware and duration, the full customer workload, regional handoff and recovery remain production criteria. See [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) for both release profiles.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

The [plan](../plan.md#scope-locks-and-load-qualification) links bounded whole-transaction replay, shared HTTP pacing and per-attempt diagnostics. In the twelve-device rerun, 60,616 operations completed without an in-flight cap. The two-permit run acknowledged 62,916. Both had complete participation and zero observed retries. A single forced replay let the client finish successfully while the authority correctly failed its exit check. Eight devices passed with shared admission. The raw overload trial failed with 220 rate denials. The older isolated response remains unattributed. See [the results and forced lock controls](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification). Release acceptance still requires operator evidence for the sustained workload and restored deployment.

## ARM64 host qualification

The [tracker](../plan.md#arm64-host-qualification) links the deployment, job, privacy, observability, authority, local storage, verification and release reports. The host verified twelve installed file digests and checked seven service-manager templates. Fixture approval replacement succeeded for both roles with rejection controls. Both eight-device and both twelve-device trials passed. The uncapped twelve-device rerun recorded zero lock timeouts and zero transient responses. The restored authority matched all 130,931 ledger entries. See [trial results](benchmarking-capacity-planning-completion.md#arm64-host-qualification) and [acceptance gates](v1-productization-ga-completion.md#arm64-host-qualification).
