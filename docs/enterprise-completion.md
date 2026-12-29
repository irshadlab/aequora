# `enterprise.md` implementation completion

Governing specification is [enterprise.md](../enterprise.md).

This matrix reconciles the 120 architecture sections in `enterprise.md` with the implemented
Aequora workspace. It distinguishes reusable framework behavior from application integration and
real-infrastructure acceptance. The [implementation plan](../plan.md) tracks remaining work.
The [v1 product scope](v1-productization-ga-completion.md) selects PostgreSQL, SQLite, and Axum
with HTTPS from the database-neutral SDK composition options.

## Section map

| Sections | Enterprise area | Current implementation or resolved ownership | Status |
|---|---|---|---|
| 1–4 | objectives, principles, deployment profiles, topology | Database-neutral composition supports development, small-production, enterprise, private-network, and intermittent-network shapes without changing the kernel; named profiles are typed values in `aequora-config` | Implemented |
| 5–8 | runtime bootstrap, layered configuration, secrets | Host applications own process bootstrap and secret providers; strict RON parsing rejects unknown/unsafe values, profiles supply safe defaults, and `Secret<T>` redacts diagnostics and deliberately has no serialization surface | Implemented at the framework boundary |
| 9–12 | binaries, containers, systemd, Kubernetes | Aequora publishes composable Rust crates and does not impose a server binary or orchestrator; application packaging, ingress, process supervision, and pod policy are deployment artifacts | Host/deployment-owned by design |
| 13–18 | health, graceful shutdown, rollout, migrations | Axum exposes separate live/ready probes, bounded readiness, irreversible draining, in-flight accounting, and deadline outcomes; Stoolap and PostgreSQL use checksummed migration ledgers and PostgreSQL uses transaction-scoped advisory locking | Implemented; rollout execution is deployment acceptance |
| 19–27 | protocol upgrades, HA, pools, replicas, optional infrastructure, external effects | Independent protocol/schema compatibility, typed upgrade responses, stateless exchange nodes, bounded PostgreSQL pools, database-neutral adapters, and atomic authoritative transactions are implemented; replica routing and application notification outboxes remain host policy | Implemented at the library boundary |
| 28–34 | SLOs, health indicators, telemetry, alerts | Payload-free client/server/transport/transaction metrics, phase timings, durable queue/conflict health, request correlation, structured tracing hooks, overload/readiness/drain metrics, and bounded-cardinality guidance are present | Implemented; SLO values and alert delivery are operator-owned |
| 35–45 | security, identity boundary, tenants, rate/resource limits, bounded compute | Authentication is injected before body processing; identities and scopes are revalidated; global/per-tenant admission and rate buckets are bounded; wire/decompression/field limits and a dedicated Rayon pool prevent untrusted allocation and CPU starvation | Implemented |
| 46–60 | client/server ergonomics, bootstrap, resync, pending work, conflict UX, mobile, hints, snapshots | Builders and typed configs compose the client/server; atomic local mutation/outbox and reconciliation, durable retry deadlines, conflict inbox, automatic snapshot bootstrap, staged hash-checked install, adaptive batching, and optional push hints are implemented | Implemented |
| 61–67 | blobs, backup/PITR, disaster and client recovery | A separate resumable hash-verified blob contract avoids database coupling; scope identity and typed resync protect restored timelines; durable outbox/snapshot primitives support client recovery | Framework implemented; backup/PITR and restore drills are deployment acceptance |
| 68–71 | admin plane, CLI, maintenance, operational errors | Store/schema/lifecycle/metrics APIs provide read-only diagnostic inputs; `MaintenanceService` enforces `Normal`, `ReadOnly`, and `SyncPaused` before execution; stable payload-free `AEQ-*` codes cross HTTP and QUIC | Implemented at the framework boundary; authenticated UI/CLI is host-owned |
| 72–81 | scale, journal retention, devices, modular monolith, workers and jobs | Stateless nodes, scoped journal paging/retention floors, typed inactive-device resync, adapter-neutral transactions, and idempotent operation IDs support modular deployment and application-owned workers | Implemented at the reusable boundary |
| 82–88 | supply chain, release artifacts, staging, canary, blue/green, rollback, CI gates | Locked dependencies, formatting, strict Clippy, all-target/all-feature checks, tests, rustdoc, fuzz/benchmark builds, packaging, MSRV, Guppy, database-neutrality, PostgreSQL, and composed Stoolap-to-PostgreSQL CI gates exist | Repository gates implemented; signing, SBOM, scans, promotion and rollout evidence are distribution-owned |
| 89–96 | runbooks, outage/conflict investigation, chaos, soak, load, herd control | Typed errors, stable IDs, fault injection, deterministic simulation, model/property tests, bounded backoff with jitter, admission/load shedding, and benchmark harnesses supply the executable foundation | Framework implemented; environment runbooks, soak and capacity results are deployment acceptance |
| 97–107 | promotion, reproducibility, licensing, retention, offboarding, capacity, DB security/timeouts/namespaces | Cargo.lock and release profiles support repeatable builds; application data ownership keeps retention/offboarding outside sync metadata; bounded deadlines/pools and prefixed Aequora metadata isolate operational state | Implemented where framework-owned; governance and infrastructure policy remain host-owned |
| 108–110 | supportability, support bundle, documentation | Stable request/operation/session/device/tenant/cursor types, operational codes, schema status, lifecycle state, and payload-free metrics form a sanitized support-data API; architecture, ACID, protocol, tutorial, adapter, and completion docs cover the library | Implemented at the framework boundary; bundle packaging is host-owned |
| 111–120 | production/release checklists, golden paths, architecture and guarantees | CI and reusable contracts prove repository invariants; the golden client/server composition is runnable in examples and live environment-gated suites; production-only checks remain explicitly unclaimed | Repository scope complete; production acceptance remains mandatory |

## Implemented enterprise controls

The framework supplies the following controls.

- `DeploymentProfile` supplies validated `Development`, `SmallProduction`, `Enterprise`, and
  `HighLatencyNetwork` defaults without selecting a database or transport;
- `Secret<T>` makes redaction the default and cannot be accidentally serialized into RON;
- `MaintenanceController` and `MaintenanceService` enforce `Normal`, `ReadOnly`, and `SyncPaused`
  before domain execution, so rejected writes stay durably pending with their existing operation IDs;
- `OperationalErrorCode` supplies stable `AEQ-*` categories, emitted as
  `x-aequora-error-code` over HTTP and inside typed QUIC transport errors while retaining transient
  versus permanent retry classification.

## Remaining / Left & Environment Gates

### Repository and host composition

The deploying application composes the operation registry, a concrete database adapter,
`aequora_config::AequoraConfig`, secret and identity providers, the Axum listener, and telemetry.
`aequora_server::admin` and `aequora_authority::admin` provide private control-plane contracts.
PostgreSQL provides durable action audit, operation and approval records, maintenance-state CAS,
and policy history and rollback. Canonical writes and new job claims consult the durable
maintenance fence. The job admin executor commits cancellation, quarantine and guarded retry
with exact recovery receipts. Lookup-only provider reconciliation and planned dynamic-policy
updates and rollback also commit durable admin receipts. Reviewed lookup-only
reconciliation works beyond the original business deadline. Registered device revocation
commits an exact receipt and fences new authoritative writes. Tenant read-only and
suspension fence canonical writes and new job claims, with exact admin receipts.
The maintenance controller accepts coherent generation-bound runtime evidence.
Snapshot scheduling, logical expiry and publication verification commit exact recovery
evidence; the host retains credential and session enforcement.
Hosts supply
authentication/authorization, the private listener, concrete provider routing and lookup
qualification, runtime policy application, and additional subsystem executors.
PostgreSQL provides durable job, workflow, recurring schedule, and typed side-effect stores.
The local worker can poll under host-provided class permits. PostgreSQL can materialize one
bounded schedule pass, project committed side-effect intents into jobs, and record workflow
event receipts, timer jobs, and timer delivery receipts with their respective transitions. Provider recovery
honors the recorded ambiguity policy. Verified interrupted admin completion and its audit event
commit together under the authority fence. PostgreSQL internal change-feed projections can commit their effects and
offsets together, recover through reviewed reset plans and staged rebuilds, and pin journal retention for a
bounded period. `PostgresFeedStore::checkpoint_broker_outbox` queues minimized publications
with their feed checkpoint. `publish_next_broker_outbox` holds later exports behind an
ambiguous attempt until the host supplies the exact broker receipt. Prior-epoch confirmation
records the independently approved receipt under the active authority fence. Reviewed retry
requires a broker that can permanently fence the original attempt before accepting any events.
Prior-epoch best-effort skips retain the exact approved decision and original publication.
Opted-in consumers can continue across a direct authority transition with a verified
journal prefix, including a prefix covered by a transactional compaction anchor.
Eligible feed checkpoints record the next attestation in the same transaction.
Per-entity consumers can partition one scope with independent leases and checkpoints.
Unordered groups can also deliver across explicitly registered scopes within one tenant.
PostgreSQL migration 58 adds bounded scheduled integrity scans and durable completion evidence. Host runtime composition,
concrete provider and broker adapters, receipt lookup, result commands, and application
projectors still require integration. See [Part 23](background-jobs-durable-workflows-side-effects-completion.md),
[Part 24](operational-control-plane-admin-api-completion.md), and [Part 28](multi-consumer-change-feed-completion.md).

Stoolap migration 8 preserves an exact local integrity repair receipt across restart. Migration 59 implements server-side device-bound repair dispatch and authenticated remote completion verification. Stoolap migration 9 commits the post-repair evidence with the replica update and replays it after cursor advancement. Concrete credential enforcement and device transport remain host integration work.

PostgreSQL migrations 60–61 provide tenant-wide legal hold enforcement on repository retention paths and exact fleet-bound compatibility publication recovery. Migrations 62–64 add entity/time range hold enforcement and bounded audit metadata export with reviewed expired-copy purge. Precise subject/classification membership, domain erasure, qualified external retention and runtime fleet observation/reload remain open.

Migration 65 implements durable non-writer regional routing, region-pinned and host-bound worker admission drains with exact administrative completion receipts. Deployment enforcement and physical drain remain open.

PostgreSQL migration 66 and Stoolap revision 10 implement reviewed device-scope rebootstrap fencing and durable exact installation evidence. Migration 67 adds reviewed scope-generation barriers and per-binding installation floors. Migration 68 adds exact subject, class and legal-matter holds with conservative retention. Opt-in authenticated HTTP receipt delivery, binding-aware admission, regional HTTP drain and a host-driven cutover polling loop are available. Concrete credential verification, membership projection, deployed polling and physical shutdown remain open.

### Production evidence

Repository tests cannot prove external TLS termination, a cloud secret reference, Neon capacity,
backup retention, a restore time objective, a telemetry exporter, or a safe traffic shift. Those
are mandatory per-deployment release gates. The absence of credentials or infrastructure means
"not exercised", never "passed".

## Verification contract

The focused gates are `cargo xtask check axum-server`, `cargo xtask check configuration`,
`cargo xtask check deployment`, and `cargo xtask check observability`.
`AEQ-INV-LOAD001`–`LOAD009` cover admission, with Axum conformance IDs 79–88 and
`AEQ-INV-AXUM001`–`AXUM010` covering integration behavior.

The repository verification baseline is sequential and resource-bounded:

```bash
cargo fmt --all -- --check
CARGO_BUILD_JOBS=1 cargo check --workspace --all-targets --all-features --locked
CARGO_BUILD_JOBS=1 cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
CARGO_BUILD_JOBS=1 cargo test --workspace --all-features --locked
RUSTDOCFLAGS=-Dwarnings CARGO_BUILD_JOBS=1 cargo doc --workspace --all-features --no-deps --locked
cargo run -q -p aequora-dev -- check
cargo xtask check database-neutrality
```

Live PostgreSQL/Neon, backup/restore, TLS, capacity, staging, canary, rolling-upgrade, rollback,
chaos, and soak gates are additional and require the actual target environment.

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

The runnable integrity worker consumes a host-reviewed descriptor. The private evidence collector accepts one scoped incident grant. The task classifier requires an exact review of retained text and principals. All three passed locally on a disposable PostgreSQL authority. The host must supply approved business mappings, deployed inventories, grant issuance, worker supervision, independent artifact custody, qualified retention and key services and regional recovery evidence.

[Evidence and outstanding gates](../plan.md#december-26-runtime-qualification)

## December 27 signed host admission

Signed task publication, role-specific collector and integrity worker registration, writer checks, process drain and credential-backed unit definitions are available. Local PostgreSQL streaming promotion preserved 124,605 events. Two signed pages classified 256 synthetic task events and replayed without extra receipts. A post-purge logical restore preserved custody evidence and the empty body. Six clients with 16 hot keys passed at a 125 ms interval. The unpaced trial failed the zero-transient policy. Production registration, real data, independent providers, regional traffic, sustained release workloads and hosted PITR remain open.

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

Host admission and staged checks now consume bounded credential metadata through [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load). The reviewer handoff and external receipt trials are in [Part 15](cryptographic-integrity-key-management-e2e-completion.md#managed-credentials-and-bounded-load) and [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#managed-credentials-and-bounded-load). The witness and standby exercise in [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) used a local replica. The operational owner still owes independent role custody, authorized production inventory review, policy rollout, regional router and recovery evidence and sustained capacity sign-off. [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) retains both unsuccessful load profiles.

Both authority runs qualified locally. The final client admitted 12 of 12 devices and acknowledged all 101,520 measured operations in 603.400 seconds. After shutdown and cold restart the receipt, event and audit identities reconciled. The per-device spread was eight operations. Owner sign-off on target hardware and duration, the full customer workload, regional handoff and recovery remain production criteria. See [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) for both release profiles.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
