# Part 50 v1 productization and GA-readiness completion

The governing authority is
[`sys-arch/50-aequora-v1-scope-productization-milestones-production-readiness-release-candidate-ga-long-term-evolution-architecture.md`](../sys-arch/50-aequora-v1-scope-productization-milestones-production-readiness-release-candidate-ga-long-term-evolution-architecture.md).
This report records executable repository contracts; it does not declare the current development
snapshot generally available.

## Executable productization contracts

- `aequora-release::productization` owns the frozen v1 product scope, categorical support
  maturity, target-bound claims, S0-S4 defects, owned risk records, supported-upgrade state,
  M0-M11 milestone evidence, the standard subsystem readiness review, and fail-closed GA decisions.
- `release/v1-scope.ron` fixes the critical production path to a Rust SDK, Postcard over HTTPS,
  Axum, a single logical PostgreSQL authority, and SQLite as the required official local adapter path.
  [Stoolap 0.5.1](stoolap-local-persistence-completion.md) remains conditional on platform conformance.
  Additional authority databases, transports, consensus, P2P authority, generic CRDTs, and runtime
  plugins remain explicit non-goals.
- `GaReadinessManifest::evaluate` requires all fourteen GA evidence categories, no open tracked
  risk, no open S0/S1 or correctness/security-critical defect, all M0-M11 evidence-backed
  milestones, at least one supported upgrade and subsystem review, and identical RC/promoted
  digests. Validation and eligibility are separate so a truthful incomplete snapshot remains
  machine-readable without becoming releasable.
- Completed milestones require code, tests, documentation, migration state, and verification
  reports. `Ready` and `ReadyWithLimitations` claims require evidence from the claimed target or
  profile; no aggregate numeric score can conceal a missing category.
- The standalone release tool and main CLI validate the scope and readiness manifests. The main
  CLI also exposes `aequora version --verbose` and `aequora compatibility check` for separate
  version-axis and compatibility diagnostics.

## Registered evidence and enforcement

`AEQ-INV-GA001` through `AEQ-INV-GA010` are registered in `aequora_types::invariants` and the durable
registry. `GeneralAvailabilityFull` binds conformance test IDs 184 through 193 to those invariants.
The focused testkit suite verifies the frozen storage/transport path, conditional Stoolap status,
the deliberately blocked development readiness snapshot, and registry parity.

`cargo xtask check productization` enforces required artifacts, invariant parity,
neutral release dependencies, CLI diagnostics, registry freshness, and focused Rust contracts. CI
runs that gate after Parts 48 and 49.

## Remaining / Left & Environment Gates

Stoolap 0.5.1 is the active local store for the PostgreSQL and Neon pairing. The local PostgreSQL
CI job and separately dispatched [hosted Neon job](postgresql-neon-authority-completion.md#hosted-neon-qualification)
exercise a lost reply after Tx B and durable Tx C after resubmission. The hosted Stoolap
recovery and Neon authority contracts passed. Deployment qualification and Stoolap platform
certification remain environment gates for release claims.
The [witnessed promotion test](authority-failover-timeline-epochs-fork-detection-completion.md#postgresql-promotion-orchestration)
covers local replay after an interrupted promotion. Release acceptance still requires a restore
drill on the intended infrastructure.

**Repository.** `release/v1-readiness.ron` records development readiness. It records
repository evidence and explicit limitations, keeps unresolved risk areas owned, leaves M0-M11
release evidence unclaimed, supplies no fictional upgrade/production-review artifacts, and uses
different placeholder candidate/promotion digests. Its expected decision is `eligible=false`.

**Environment and release acceptance.** An RC/GA decision requires exact-artifact evidence from protected release systems,
real PostgreSQL and declared Tier 1 target campaigns, production workload capacity and soak
results, upgrade/restore/incident exercises, signing custody, vulnerability response, support
ownership, pilot evidence, and approval of the release-specific known-issues set. These are
release/deployment inputs and are never inferred from repository architecture.

[Part 40](dioxus-client-integration-completion.md) is archived outside the frozen product
components. Its registry identities are retained for historical compatibility.
The [implementation plan](../plan.md#implementation-status) tracks the active parts and root
specifications. [ACID](acid-compliance.md), [interoperability](database-interoperability-completion.md),
and [enterprise](enterprise-completion.md) record their respective target acceptance criteria.
[Part 23](background-jobs-durable-workflows-side-effects-completion.md) records local live
PostgreSQL store and recurring schedule evidence, bounded local attempts, fenced provider
dispatch and reconciliation, and the outstanding host integrations and provider qualification.
[Part 24](operational-control-plane-admin-api-completion.md) records durable PostgreSQL admin
storage, reviewed emergency write fencing at Tx B, and recovery from committed
maintenance receipts. ReadOnly and Recovery also block new PostgreSQL canonical
writes. PostgreSQL stops new job claims during maintenance and records receipts
for cancellation, quarantine and guarded retry. Host request and connection drain,
concrete provider lookup integration, runtime policy application, additional admin executors,
and deployment acceptance remain open. Lookup-only reconciliation and planned policy
updates and rollback commit exact recovery receipts. Migration 52 preserves the original
business deadline for dispatch while allowing reviewed lookup-only recovery. Migration 53
adds registered-device revocation fencing and recovery receipts. Migration 54 adds
tenant admission controls and receipts. Migrations 55–57 add snapshot publication roots, verification and expiry receipts, and
durable scheduled builds. Migration 58 adds bounded integrity scan jobs and receipt-backed recovery. The host can apply coherent maintenance
evidence to the runtime controller.
Stoolap migration 8 adds verified replica repair and historical completion receipts. Migration 59 adds server-side reviewed device-bound dispatch and authenticated result verification. Stoolap migration 9 persists remote post-repair evidence atomically. Credential enforcement and device transport remain open.
Migrations 60–61 add durable tenant-wide legal holds and reviewed fleet-bound compatibility publication. Migrations 62–64 add selector-specific retention and audited bounded export with reviewed expired-copy purge. Physical retention and deployed fleet observation/reload remain open.
Migration 65 implements reviewed regional drain admission and durable recovery; deployment propagation and physical connection drain remain open.
Migration 66 and Stoolap revision 10 add reviewed device-scope recovery fences and durable installation receipts. Migration 67 adds reviewed scope-generation barriers and per-binding installation floors. Migration 68 adds exact subject, class and legal-matter holds with conservative retention. Opt-in authenticated HTTP receipt delivery, binding-aware admission, regional HTTP drain and a host-driven cutover polling loop are available. Concrete credential verification, membership projection, deployed polling and physical shutdown remain open.
[Part 28](multi-consumer-change-feed-completion.md) records atomic PostgreSQL feed checkpoints,
reviewed resets, resumable rebuilds, retention pins, archive replay and compaction, and
durable broker receipts including independently reviewed prior-epoch confirmation and fenced
retry for current-epoch attempts with verified non-delivery, reviewed historical disposition,
and paged epoch continuation with compaction anchors, automatic checkpoint attestations,
per-entity partitioning within a scope, unordered same-tenant scope groups, and ordered
cross-scope broker handoff over archived and retained events with reviewed same-epoch fenced
retry, prior-epoch receipt recovery and best-effort disposition, and reviewed rollover
of drained routes, including source-tip verification when the evidence is retained. Reviewed cutovers also have durable polling reservations. Reviewed archive repair, rebuild evidence, or best-effort disposition can resolve compacted
quarantines. Production throughput,
deployed poll scheduling, and broker qualification remain open.
The [supply-chain report](supply-chain-governance-completion.md) records the current lockfile
audit and the open bundled SQLite advisory.

## Verification contract

The focused gate is:

```bash
cargo xtask check productization
```

Repository-wide completion additionally requires formatting, strict Clippy, Rust 1.88 MSRV,
warning-denied Rustdoc, locked/offline workspace tests, Guppy workspace policy,
database-neutrality profiles, registry generation/verification, and diff hygiene.

## Completed verification

Validated on 2026-09-09 with `CARGO_BUILD_JOBS=1`: the focused Part 50 architecture gate; all-
feature workspace tests and doctests; strict all-target/all-feature Clippy; Rust 1.87 all-target/
all-feature checking; warning-denied workspace Rustdoc; Guppy/workspace boundaries;
database-neutral custom, Stoolap, SQLite, PostgreSQL, and combined profiles; regenerated Rust and
Markdown registry snapshots; formatting; and diff hygiene all passed. The semantic index was
refreshed with 18 new or changed documents and a focused query returned the Part 50 specification,
implementation contracts, CLI requirement, and GA evidence rules.

PostgreSQL migrations 69–70 add digest-only credentials, exact scope membership projections and versioned subject classification. Verified canonical snapshot export, classified erasure planning, verified key destruction dispatch, fenced maintenance job handlers and graceful TCP shutdown are available. Domain mutation and custody adapters, deployed worker composition, broker/provider integration, production fencing and switchover qualification remain open.

Migrations 71–75 add exact historical subject coverage, audited snapshot export custody and reviewed purge, external identity bindings, promotion host receipts and lease-fenced reviewed governance jobs. Domain erasure receipts commit within Tx B. The HTTPS provider gateways and Tokio worker host are available; physical provider fencing, custody, application command mappings, deployment scheduling and production qualification remain open. The December 20 batch adds bounded historical classification discovery, domain command-envelope construction and receipt recovery, reviewed signing-key rotation/revocation, dedicated governance worker polling with lookup-only reconciliation, and the portable HTTPS promotion-control adapter. Five live local PostgreSQL tests passed across jobs, feed and epoch witness. The hosted Neon authority and Stoolap lost-reply integration tests passed again through migration 75. A disposable logical backup and restore matched the row counts and digests of eight ledger, journal, audit, job, admin and governance tables. Physical provider qualification, domain classification/handlers, encryption-key lifecycle, deployed scheduling, production PITR and load/soak remain open.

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

The examples, six-client PostgreSQL and Stoolap run and isolated streaming promotion supply local engineering evidence. Release acceptance still requires a deployed inventory, qualified independent providers, supervised workers and collectors, infrastructure fencing and regional switchover, approved production load and soak thresholds, and hosted PITR. The latest direct and pooled Neon checks remain incomplete.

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

**Open release work.** Certify the individual's release role and deployed image, production data inventory, authorized domain classifications, provider key ownership, object version and backup retention, removal from external replicas, release-mode sustained load and regional continuity. Deployed proofs must bind the actual binaries, reviewed manifests and operator policy. The release owner still needs digest-bound approval and pilot acceptance (AEQ-INV-GA001–010).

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

The release-review example now cites `AEQ-INV-001` for operation identity together with `AEQ-INV-PG002` and `AEQ-INV-VERIFY005`. The executable identifiers remain stable. See [Part 48](testkit-verification-quality-gates-completion.md#managed-credentials-and-bounded-load) for the test mapping.

**Release decision.** The repository supplies host admission, independent review, receipt checks and workload evidence for the profiles in [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load) and [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load). The local trial recovered the read path and exercised the writer contract separately under [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load). The failed rate and storage profiles still count as failures. The passing profiles used different admission policies. Release owners must select the operating envelope and supply the required target evidence.

**Acceptance still open.** Domain owners must sign real tenant inventories. Operations must document controlled identity issuance, fleet renewal and rollback. Independent signing, receipt storage and retention services need actual policy and custody evidence. Regional writer isolation and traffic restoration, hosted recovery, target-hardware capacity, release-scale endurance and the existing device and distribution gates remain outstanding.

Both authority runs qualified locally. The final client admitted 12 of 12 devices and acknowledged all 101,520 measured operations in 603.400 seconds. After shutdown and cold restart the receipt, event and audit identities reconciled. The per-device spread was eight operations. Owner sign-off on target hardware and duration, the full customer workload, regional handoff and recovery remain production criteria. See [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) for both release profiles.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

For AEQ-INV-GA001–010, retain the [paced, uncapped and saturation records](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) with both client and authority exit statuses. All twelve devices completed both 360-second profiles without observed retry. The raw eight-device trial failed. A dedicated disposable authority running `--require-clean-commits` checks failed commit attempts at graceful shutdown. A clean client JSON alone cannot sign off on storage replay. Release workload approval, independent target soak, hosted recovery and signed candidate evidence remain outstanding. [Tracker](../plan.md#scope-locks-and-load-qualification)

## ARM64 host qualification

Release evidence for AEQ-INV-GA001–010 now includes the [operator-host package](deployment-topologies-completion.md#arm64-host-qualification), [two role transitions](background-jobs-durable-workflows-side-effects-completion.md#arm64-host-qualification), [measured controls](benchmarking-capacity-planning-completion.md#arm64-host-qualification) and [three application fixtures](data-governance-retention-erasure-completion.md#arm64-host-qualification). The [tracker](../plan.md#arm64-host-qualification) records the interruption, the recovered tests and outstanding approvals. GA still needs a signed candidate, independently owned fixture mappings for actual customer data, isolated recovery targets, planned regional rollback and operator acceptance of sustained target-scale load.
