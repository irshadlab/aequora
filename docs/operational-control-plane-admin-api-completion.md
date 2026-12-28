# Part 24 operational control plane and admin API completion

## Implemented scope

The reusable implementation of
[`sys-arch/24-operational-control-plane-admin-api.md`](../sys-arch/24-operational-control-plane-admin-api.md)
is centered on the runtime-, transport-, authentication-vendor-, and database-neutral
`aequora_authority::admin` module.

Delivered contracts include:

- stable `AdminOperationId`, `PlanId`, `ApprovalId`, `MaintenanceId`, and
  `BreakGlassSessionId` identities;
- numeric permission and action registries, generic assurance levels, tenant-scoped principals,
  bounded reasons, step-up freshness, and distinct force actions;
- typed authority, job, snapshot, integrity, governance, compatibility, crypto, regional,
  maintenance, tenant, device, scope, export, diagnostics, and configuration commands;
- server-side authorization, actor-bound idempotency digests, exact plan digests, safety snapshots,
  expiry/staleness checks, second-person approvals, and verified-completion enforcement;
- `AdminStore::decide_approval` atomically compares and transitions the awaiting approval
  and operation. `InMemoryAdminStore` implements it under one lock. One approver can acquire
  execution. Authorized replays return the current record, and the approval audit event identifies
  the deciding approver;
- `aequora_store_postgres::admin_store::PostgresAdminStore` implements `AdminStore`,
  `AdminAuditSink`, and `MaintenanceStateStore` on the authority pool. It compares the
  complete pending approval and operation under row locks, rechecks plan and approval
  expiry against database time, and commits the decision as a pair. Mutating writes hold
  the database authority fence. Execution requires committed audit evidence, and approval
  events are bound to the persisted approver;
- PostgreSQL maintenance state uses generation compare-and-swap. The same adapter's
  `update_dynamic_policy` and `rollback_dynamic_policy` append digest-checked generations,
  preserving prior history and the actor for each change;
- durable-store, subsystem-executor, and Part 13 audit boundaries, plus a concurrency-safe
  reference store for conformance and embedding;
- maintenance-state and dynamic-policy generation compare-and-swap with bounded rollback;
- typed admin queries/read models for authority, jobs, snapshots, integrity, governance,
  compatibility, public crypto metadata, regions, health, runtime diagnostics, and operations;
- stable machine error codes and HTTP-status guidance without an HTTP dependency;
- fail-closed private-listener policy, strong-auth/permission-registry validation, restrictive
  browser-session policy, API version, capability, and wire-format contracts;
- a thin `aequora-server::admin` facade that does not couple sync requests to control-plane
  availability, and read-only `aequora admin` capability, policy, and action inspection commands;
- `AEQ-INV-ADMIN001` through `AEQ-INV-ADMIN009` in the normative invariant registry.

`PostgresAdminStore::recover_verified_completion` binds recovery to current authorization
and an existing executing audit record. The application verifies the exact original
operation or linked job from durable subsystem evidence. The store compares the observed
record under lock and atomically commits completion and a recovery-operator audit event.
Recovery never invokes the action executor.

Long-running operations return or retain a `JobId`; application integrations implement
`AdminCommandExecutor` by delegating to the existing authority, Part 23 job, snapshot, integrity,
governance, compatibility, crypto, region, and domain-operation services. There is intentionally
no direct SQL, metadata-row mutation, private-key response type, or public admin listener in the
reusable core.

## Executable evidence

The repository contains:

- unit scenarios for no-auth/wrong-permission and tenant scope, actor-bound idempotency, changed
  payload rejection, plan expiry/staleness, staleness after an approval delay, separation of
  duties, postcondition verification, dynamic-config CAS/rollback, maintenance CAS, listener
  fail-closed behavior, and stable error mappings;
- `crates/aequora-testkit/tests/admin_control_plane_contracts.rs`, proving the server-facing plan
  and guarded execution path;
- `destructive_action_requires_exact_plan_and_second_person_approval` in
  `aequora_authority::admin::tests`, checking one executor call and one deciding-approver
  audit event after competing and replayed approvals;
- `postgres_admin_persists_approval_audit_and_fences_execution` in the `postgres_admin`
  live suite covers concurrent approvals, replay, reopen, stale authority, maintenance
  compare-and-swap, dynamic policy writer contention and rollback, missing audit evidence,
  and authorized interrupted completion with audit and idempotent replay.
  PostgreSQL CI runs it on a dedicated database;
- `cargo xtask check admin`, checking neutral dependencies, required integration
  surfaces, private-key type exclusion, and all nine Part 24 invariant identifiers;
- CI execution of the architecture script, focused crate/contracts, and CLI capability discovery.

The final implementation run passed formatting, the focused Part 24 script and tests, all other
listed architecture scripts, all four database-neutral profiles, workspace all-target/all-feature
check, strict workspace Clippy, the full all-feature workspace test suite, and rustdoc with warnings
denied. Guppy reported 19 boundary rules across 56 workspace crates. The full test run was repeated
outside the filesystem/network sandbox because the sandbox forbids the `aequora-http` loopback
socket; the exact loopback test and then the complete workspace suite passed there. The refreshed
RAG/GraphRAG index processed all 334 repository files.

### PostgreSQL feed pause and resume

`PostgresAdminStore` implements `AdminCommandExecutor` for `PauseConsumer` and
`ResumeConsumer` on its scope feed. `feed_consumer_status_target` binds the tenant,
consumer, authority epoch, and registration revision. Execution checks the exact
executing action and durable execution audit, rejects a stale revision, and applies
the shared feed status transition. The status, lease revocation, and completion
receipt commit together. The cursor is preserved.

Migration 45 records the revision and action receipt. `recover_feed_consumer_status`
verifies the original receipt even when the consumer subsequently changes status.
The live `postgres_feed` test covers stale targets, lease revocation, interruption
after pause, resume, and exact admin recovery.

### PostgreSQL maintenance state execution

`PostgresAdminStore` executes `SetMaintenanceMode` against the durable maintenance
singleton. `maintenance_target` binds the target to the current authority, epoch, and
generation. The executor checks the exact executing action, its live plan, and the
execution audit before applying the generation transition. Migration 46 commits the
updated state and the original action's result receipt together.
`recover_maintenance_completion` verifies that receipt after interruption, including
after a later maintenance change. `postgres_admin` covers stale planning, exact replay,
and recovery after a later generation is installed.

### PostgreSQL emergency write fencing

Migration 47 adds the authority write fence and records its state in the maintenance
receipt. `PostgresAdminStore` executes `EmergencyStopWrites` through the same
generation-bound target as `SetMaintenanceMode`. It requires the exact executing
action, a live plan, and committed approval and execution audit evidence. The
emergency latch, `ReadOnly` maintenance state, and action receipt commit together.

`prepare_commit_in_transaction` holds a shared lock on the latch until Tx B ends.
The stop waits for admitted writers and blocks new canonical writes, including
caller-owned publication transactions. Previously committed `OperationId` replays
still return their ledger result. A later planned `SetMaintenanceMode(Normal)`
releases the latch. `recover_maintenance_completion` verifies the original
emergency receipt even after that release.

The live `postgres_feed` suite exercises the concurrent stop, blocked writes,
duplicate replay, interrupted completion recovery, and explicit release via
`postgres_feed_commits_canonical_effect_and_offset_together`. `postgres_admin` and
`cargo xtask check admin` cover the approval, audit, and execution contracts
identified by `AEQ-INV-ADMIN001` through `AEQ-INV-ADMIN009`.

### PostgreSQL maintenance policy and recovery dispatch

Migration 48 backfills the existing maintenance record onto the Tx B fence row.
`initialize_maintenance`, `compare_and_swap`, and the reviewed maintenance executor
update the record and fence together. `check_maintenance_write_fence` blocks new
canonical writes in ReadOnly and Recovery. Committed operation replays remain
available. The explicit emergency latch still requires a planned return to Normal
through the admin executor. The live `postgres_feed` suite checks ReadOnly admission
and release alongside emergency fencing.

`PostgresAdminStore::recover_postgres_completion` selects the receipt verifier for
maintenance, emergency stop, scope-feed pause or resume, and reviewed feed actions
with subsystem receipts. It uses the existing authorization, execution audit, and
exact evidence checks. The live `postgres_feed` suite covers receipt dispatch and
rejection when feed projection evidence does not match.

### PostgreSQL job admin execution and worker admission

Migration 49 adds `aequora_admin_job_receipts`. `PostgresAdminStore::job_admin_target`
binds job identity, tenant, authority epoch and the exact stored job state digest.
The executor validates the target under the job lock, checks the executing action
and audit, runs the existing `job_store::admin_transition`, and commits the
receipt with the transition. `CancelJob` requests cooperative cancellation for
running jobs. Its receipt proves the cancellation request transition.
`QuarantineJob` uses the existing lease and attempt fencing. `RetryJob` accepts failed jobs with a matching current host descriptor,
no stored or current external idempotency requirement, and no linked side-effect
intent. The host supplies the active job registry through `with_job_registry`;
missing registry evidence blocks retry. The lower-level PostgreSQL job transition
uses the same guard. External or ambiguous work is routed through lookup-only reconciliation
when the job and provider evidence qualify.
`recover_postgres_completion` verifies the exact job receipt even after the job
changes again.

`PostgresJobStore::claim_ready` holds the shared maintenance fence through claim
commit. Non-Normal modes and the emergency latch stop new claims; existing leased
jobs retain their normal fenced completion path. `postgres_jobs::native_job_store_preserves_atomicity_dependencies_and_leases`
checks Drain, completion of an admitted claim, resumed admission, interrupted admin
receipt recovery, stale targets, cancellation, quarantine and rejection of unsafe
external retry and retry without a current registry. The Part 23 and Part 24 gates check `AEQ-INV-JOB001` through
`AEQ-INV-JOB009` and `AEQ-INV-ADMIN001` through `AEQ-INV-ADMIN009`.

### PostgreSQL provider reconciliation and dynamic-policy execution

Migration 50 binds `ReconcileJob` to the exact failed or quarantined job and uncertain
provider intent, execution, and fence evidence through `job_reconciliation_target`.
The executor locks intent before job, schedules a new fenced lease, and commits the
admin receipt and `lookup_only_by` marker in the same transaction. The receipt proves
the scheduling action. `PostgresSideEffectStore::run_provider` checks that marker,
requires provider lookup capability and uses the existing idempotency key and reference.
A negative, unavailable, or inconclusive lookup stays ambiguous. No dispatch or generic
execution-state CAS can bypass the lookup-only marker. Confirmed results use the existing
deterministic result-operation route. Migration 52 allows reviewed lookup-only work
after its original business deadline while retaining that deadline and the normal
lease, attempt timeout, and authority fences. The claim requires a reviewed retry
override and a current external-effect descriptor. The database requires an advanced
lookup revision on writes to marked execution rows, rejecting older writer SQL.
The `postgres_jobs` suite exercises interruption, receipt recovery,
failed and quarantined jobs, overdue lookup-only claims with the original deadline,
rejected legacy writer SQL, unsupported providers, negative lookup, and confirmed result
replay.

Migration 51 adds `aequora_admin_policy_receipts`. `dynamic_policy_target` binds
the authority, epoch, and expected policy generation. `UpdateDynamicConfig` and
`RollbackDynamicConfig` verify the exact executing action, live plan, and execution
audit. The existing append-only generation CAS and receipt commit together.
`recover_postgres_completion` verifies the historical generation, actor, and policy
against the committed command. The live `postgres_admin` suite covers an interrupted
update, stale target, replay, planned rollback, and recovery after a later generation
is installed. The admin and jobs architecture gates verify the existing
`AEQ-INV-ADMIN001` through `AEQ-INV-ADMIN009` and `AEQ-INV-JOB001` through
`AEQ-INV-JOB009` identifiers.

### PostgreSQL device revocation

Migration 53 adds `aequora_admin_device_receipts` and guards device reactivation.
`PostgresAdminStore::device_revocation_target` binds the authority, epoch, tenant,
device, generation and exact binding digest. `RevokeDevice` verifies the live plan
and execution audit, then commits revoked status, an incremented binding generation
and the action receipt together. The receipt supports historical recovery through
`recover_postgres_completion`, including after a newer binding is installed.

The Tx B maintenance fence query also holds a shared lock on a registered device
binding. Revocation waits for admitted writes. New writes require an active matching
actor binding when a device is registered; duplicate operation results remain
idempotent. Existing adapters can still use their host-supplied authentication for
devices without a registered record. A revoked binding cannot be reactivated at the
same or an older generation. The `postgres_feed` suite exercises concurrent
revocation, committed replay, blocked fresh writes, rejected stale reactivation,
newer binding installation and historical admin recovery. The host can use
`SqlxPostgresBackend::device_binding_is_active` to validate the current binding
generation after credential authentication. Deployed credential verification and
session termination remain open.

### PostgreSQL tenant access and runtime maintenance propagation

Migration 54 adds generation-bound tenant access state and immutable admin receipts.
`PostgresAdminStore::tenant_access_target` binds the authority, epoch, tenant and
current access generation. `SetTenantReadOnly` toggles operational read-only
admission and `SuspendTenant` requires the live reviewed plan. A suspended tenant
cannot be reactivated by a read-only toggle. Each action advances the shared
admission fence and commits its tenant state and recovery receipt together.
Tx B and job claims hold the shared fence through commit. Read-only and suspended
tenants reject new canonical writes and unclassified job claims; previously
admitted work retains its existing transaction or lease. Database triggers also
reject blocked ledger inserts and new leases from earlier writer implementations.
Other tenants remain eligible. Hosts can read `SqlxPostgresBackend::tenant_access_mode`
for authorization and read routing. Read-only access leaves reads available.

`SqlxPostgresBackend::runtime_maintenance_state` reads the coherent persisted
maintenance generation and emergency latch. `MaintenanceController::apply_admin_state`
maps Drain to SyncPaused and ReadOnly/Recovery to ReadOnly, preserves stricter local
admission, and rejects stale or conflicting generations. The server maintenance
tests exercise that propagation contract. The PostgreSQL feed and job suites
exercise tenant fencing, exact interrupted-action recovery, isolation, job claim
admission and rejection of earlier writer SQL.

The host still needs to poll the durable maintenance evidence, enforce tenant
authorization, coordinate connection and admin admission, readiness and shutdown,
and apply the remaining durable dynamic policies to its runtime.
Provider-specific routing and lookup qualification require deployment evidence.
Physical fencing and traffic switchover remain open.

### Snapshot publication verification

Migration 55 records a canonical publication root in the snapshot creation transaction.
The root binds tenant, snapshot identity, scope, cursor, authority timeline, ordered
entity identity/version, payload digest and tombstone state. The adapter scans
bounded 256-row batches with PostgreSQL payload hashes. `VerifySnapshot` uses
`PostgresAdminStore::snapshot_verification_target` to bind the original root and
authority epoch, recomputes it in one repeatable-read transaction, and commits an
exact receipt only after verification. `recover_postgres_completion` recovers the
historical receipt. Snapshots lacking an original publication root require trusted
replacement evidence or a new snapshot. Production-scale verification remains open.

### Snapshot scheduling and logical expiry

Migration 56 adds exact `ExpireSnapshot` receipts. The independently approved
plan binds the authority epoch, tenant and snapshot publication state. The executor
holds the same scope-floor lock used by compaction and feed recovery, checks the
legal-hold policy, pending bootstrap references and active staged rebuild plans,
and preserves another published bootstrap path on the same timeline whenever
the journal floor is nonzero. The action retires the snapshot without deleting
its content or publication root. New page reads reject retired snapshots. Recovery
verifies the committed expiry receipt. The local PostgreSQL feed suite checks
last-path rejection, reviewed retirement, interrupted completion recovery and
successful reads from the replacement.

Migration 57 adds a durable `BuildSnapshot` request with its Part 23 job.
`PostgresAdminStore::snapshot_build_target` binds tenant, scope, authority epoch,
host-registered job kind/version, retention class and partition digest.
The executor inserts the deterministic job and exact request in one authority
transaction. `SqlxPostgresBackend::run_scheduled_snapshot` validates the current
worker lease and exact partition selection. It uses the ordinary snapshot
materialization and publication root logic and commits the result snapshot
identity and sequence with the snapshot. A retry returns the same result, and
the admin recovery verifier requires the durable publication result before
completing the action. The local PostgreSQL jobs suite checks queued execution,
rejected premature recovery, mismatched partitions, replay and completion.
Hosts register the job kind, poll the worker, supply the reviewed partitions
and finish the leased job. Physical deletion and external object lifecycle
remain subject to governance and deployment policy.

`SqlxPostgresBackend::registered_sync_identity_is_allowed` checks credential binding
generation and tenant suspension together. The host still supplies credential
authentication and invokes the check. `AuthContext::from_validated_security` requires
an active device, including when the authentication policy accepts verification-only
credentials for other functions.

### PostgreSQL integrity scan scheduling and recovery

Migration 58 records the reviewed `ScanIntegrity` request and its deterministic Part 23
job. `IntegrityScanRequest` and `PostgresAdminStore::integrity_scan_target` bind the
tenant, scope, authority epoch, registered job kind/version, retention class, hash
generation, partition scheme and entity/payload limits.
`SqlxPostgresBackend::run_scheduled_integrity_scan` validates the authority and live
job fence, captures the current canonical head in a repeatable-read transaction,
checks entity and payload bounds before materialization, and commits the digest tree
and exact result receipt together. Retry returns the same committed result.
`integrity_scan_result` reads the verified tenant-bound result for an authorized host.
Admin completion recovery requires the committed, structurally verified receipt.
The live `postgres_jobs::native_job_store_preserves_atomicity_dependencies_and_leases`
suite exercises the payload limit, premature recovery rejection, replay, tenant
isolation and receipt-backed completion. Part 03 invariants AEQ-INV-AE001–AE005
continue to govern integrity evidence and repair safety. Hosts register/poll the
worker and authorize result access and any subsequent repair.

PostgreSQL provides `integrity_scan_partition_data` for authorized export from a completed scan at its exact current boundary. The jobs suite verifies content and cross-tenant/duplicate-selection rejection. For the Stoolap replica boundary, the [Part 03 report](anti-entropy-self-repair-completion.md#verified-replica-repairs-and-historical-completion)
records verified affected-partition repair and exact local receipt recovery.
### PostgreSQL device-bound integrity repair dispatch and completion

Migration 59 adds `aequora_admin_integrity_repairs`. `IntegrityRepairRequest`
binds a completed scan, immutable entity repair plan, tenant, actor, device,
binding generation and registered Part 23 job. `PostgresAdminStore::integrity_repair_target`
and the `RepairIntegrity` executor enforce a live exact plan and atomically enqueue
the job and dispatch record. `remote_integrity_repair_dispatch` requires the host's
authenticated identity and authorized scope, the active database device binding,
tenant admission, a current authority and live job lease. It exports complete
affected partitions in the same repeatable-read transaction and rechecks the
committed scan boundary and tree. `record_remote_integrity_repair` validates the
same identity and checks `IntegrityRepairReceipt` against the exact action digest,
repair ID, boundary, generation and affected partition roots. The first receipt is
immutable and exact replay succeeds. `recover_postgres_completion` requires the
durable receipt and its digest. The live PostgreSQL jobs suite exercises planning,
premature recovery, wrong device/generation/scope, malformed evidence, exact
replay and completion (AEQ-INV-ADMIN001–ADMIN009 and AEQ-INV-AE001–AE005).

The transport host still authenticates credentials and authorizes the scope on
each request, routes the dispatch to Stoolap, calls `StoolapDatabase::repair_remote_integrity` and submits the returned
`RemoteIntegrityRepairReceipt` via the authenticated response. Stoolap migration 9
commits post-repair roots and the action binding in the repair transaction, then
replays the same receipt even after the local cursor advances. The authenticated
`remote_integrity_repair_manifest` read and local `remote_integrity_repair_receipt`
lookup allow a lost completion response to be recovered without re-exporting
obsolete canonical payload data. The receipt represents
an authenticated device report. Independent device attestation and concrete transport
qualification remain deployment responsibilities.

### PostgreSQL tenant-wide legal holds

Migration 60 implements `CreateLegalHold` and independently approved
`ReleaseLegalHold` using `PostgresAdminStore::legal_hold_target`. The reviewed target
binds the tenant, stable hold identity and governance generation. The executor
records creation/release actor, database time and exact action receipt with the
generation update; a released hold cannot be recreated. The shared tenant retention
fence serializes hold transitions against `compact_scope_journal` (including
archive-backed compaction) and logical snapshot expiry. Multiple active holds
remain independently effective; resolving one does not release another.
`recover_postgres_completion` verifies immutable historical creation or release
receipts. The live `postgres_feed` suite exercises interrupted execution,
independent holds, tenant isolation and blocked compaction/expiry under
AEQ-INV-GOV001–GOV009 and AEQ-INV-ADMIN001–ADMIN009.
Migration 62 extends the reviewed target to exact entity and authoritative
database-ingestion time-range selectors through `legal_hold_selector_target`.
Entity holds preserve the first matching journal event and all later events
in that scope, preserving a contiguous prefix. Time-range holds use a
database-generated ingestion timestamp; legacy events with unknown ingestion
time remain protected. Entity-containing snapshots cannot expire, and time-range
holds conservatively retain tenant snapshots because their per-version ingestion
provenance is unavailable. The shared tenant fence and committed scope head
bound prevent a concurrent Tx B from introducing a held event below the
compaction cutoff. The live `postgres_feed` suite covers matching and nonmatching
scopes, exact time ranges, legacy timestamps, selector-bound release and recovery.
Subject, data-class and legal-matter classification and external object, backup
and key retention remain host integration work.

### PostgreSQL compatibility policy publication

Migration 61 implements `UpdateCompatibility`. The host records its authenticated
fleet observation using `observe_compatibility_fleet`.
`stage_compatibility_policy` validates the typed policy against the stable registry
and common serving capabilities, then binds the candidate and fleet digests to
a generation- and authority-bound command. The executor rechecks the exact
live plan, current generation and observed fleet, atomically appends the policy
publication receipt and advances the head. `current_compatibility_policy`
loads the published policy and rejects a recorded fleet that cannot support it.
Receipt recovery remains valid after later publications. The live `postgres_admin`
suite exercises changed fleet observations, incomplete fleet rejection,
interrupted publication, replay and historical recovery.
The deployment supplies fleet observation authentication, runtime policy reload,
admission sequencing and signing.

### Bounded audit metadata export and reviewed export-copy purge

Migration 63 implements `CreateExport` for payload-free authoritative audit
metadata via `AuditExportRequest` and `PostgresAdminStore::audit_export_target`.
The executor captures a bounded visible audit-offset range (up to 1024
records and 1 MiB) with the exact action digest and database-time expiry
(maximum 24 hours). It rejects future upper offsets and oversized requests
instead of silently truncating. `read_audit_export` requires current authorization
and the original authenticated principal and records successful access.
Historical completion recovery verifies the immutable artifact digest.

Migration 64 implements `ExecuteGovernancePlan` for the explicit expired
audit-export copy target. `audit_export_purge_target` binds the original
artifact digest and governance revision to a reviewed independently approved
plan. The executor holds the shared tenant retention fence, rejects active
tenant/time holds or entity holds matching exported records, and atomically
removes the visible export copy while retaining its digest, access history
and exact purge receipt. It preserves the underlying authoritative audit
records. The live `postgres_feed` suite covers oversize rejection, tenant and
principal isolation, expiry, access evidence, hold-blocked purge, interrupted
completion and exact replay. These contracts apply only to the registered
PostgreSQL export copy, with physical database pages, backups, downloaded
copies and full data-subject export/erasure still requiring host integration.

### Reviewed regional drain admission

Migration 65 implements `DrainRegion` through `PostgresAdminStore::observe_region_topology`, `region_drain_target` and `regional_drain_policy`. The authenticated deployment supplies the current writer region and known regional topology; the executor rejects the writer, unknown regions and stale generations, validates the live plan, and atomically records the drain and exact receipt. The authority write fence serializes the transition with new job claims. Region-pinned jobs cannot acquire new leases in drained regions. Hosts bind worker adapters using `PostgresJobStore::with_worker_region`, which also fences claims for unpinned jobs in a drained worker region. Existing leases remain governed by their original fences.
`RegionalRouter::apply_drain_policy` and `ServerRegionalReadGuard::apply_drain_policy` exclude drained replicas even after refreshed health observations, rejecting regressing policy. Topology refresh preserves drained regions. `recover_postgres_completion` verifies the exact immutable receipt after interruption. The PostgreSQL admin/jobs suites and `regional_contracts` cover these paths.
The completed admin action establishes durable admission exclusion. Credentialed topology observation, propagation to serving processes, physical connection drain and authenticated worker-region binding remain deployment responsibilities.

### Reviewed device-scope rebootstrap

PostgreSQL migration 66 implements `ForceRebootstrap` with a reviewed device
binding, scope and authority timeline through `device_rebootstrap_target`.
The executor takes the authority admission fence, binds a minimum committed
scope head and records the immutable requirement and action receipt. A stale
authority or binding requirement can be superseded by a new reviewed request.
Exact recovery history survives supersession. The `ChangeJournal::device_rebootstrap_pending`
capability causes the normal server exchange to return a typed resync directive;
Tx B rejects new commits from that device/scope while retaining ledger duplicate
replay. The normal bootstrap path retains scope authorization and cursor rules.

Stoolap migration 10 commits `SnapshotInstallationReceipt` with the final
snapshot projection and cursor, preserving the pending outbox. The paged and
streaming client bootstrap paths invoke the optional transport
`snapshot_installed` hook after durable installation. An authenticated host
uses `device_rebootstrap_requirement` and `confirm_device_rebootstrap` to submit
the exact installation evidence. Confirmation revalidates the registered
binding, authority, snapshot publication, scope, freshness and retained floor,
then durably clears the fence. Changed receipt replay fails. A previous
authority/binding cannot clear a superseded request. The live PostgreSQL feed
test covers interrupted admin completion, scope-specific write fencing,
duplicate preservation, old-snapshot and wrong-device rejection, and exact
confirmation replay. Stoolap tests cover partial/failed installation and
historical receipt recovery across restart.

The opt-in authenticated HTTP endpoint and PostgreSQL installation sink are available. Concrete credential validation and application scope authorization remain host integration work. The existing wire message IDs remain
unchanged. Dynamic membership projection remains application-owned.

### Reviewed scope-generation recovery barrier

PostgreSQL migration 67 implements `BumpScopeGeneration` through
`PostgresAdminStore::scope_generation_target` and the independently approved
admin execution path. Each immutable generation binds the reviewed action,
authority timeline and minimum committed scope head under the shared authority
admission fence. Tx B rejects fresh writes for each device binding until its
installation is verified, preserving exact OperationId replay. The normal
server exchange requests resync while the barrier is pending.
`scope_generation_requirement` and `confirm_scope_generation` validate the
authenticated device, current active binding, generation, snapshot publication,
freshness, authority and cursor. Confirmation persists the exact installation
receipt and digest. `ChangeJournal::scope_recovery_floor` supplies the
per-device minimum cursor to the server, which rejects a cursor behind the
verified installation. The existing V1 wire and journal sequence remain intact.
An authority transition requires a fresh reviewed generation where prior
evidence cannot qualify. Other scopes are unaffected.

The live `postgres_feed` suite exercises interrupted admin completion and
receipt recovery, duplicate replay, unknown and second device isolation,
stale snapshot and wrong authentication rejection, exact confirmation replay,
corrupted receipt rejection and successive generation fencing. The existing
`scope_contracts` and admin gates cover scope and execution invariants
(`AEQ-INV-ADMIN001`–`AEQ-INV-ADMIN009`). Hosts still supply authoritative membership projection and register the authenticated recovery transport.

### Authenticated recovery transport and runtime admission

`aequora_axum::router_with_recovery` enables the bounded
`/sync/v1/snapshot-installed` JSON endpoint using the existing optional codec
and a generation-bearing `BoundSyncIdentity`. Its credential verifier is
followed by `SyncBindingAuthorizer`, implemented by `SqlxPostgresBackend`
using the current registered tenant/device/actor binding. It checks the exact
authenticated scope through `ScopeAuthorizer`, passes the receipt to
`PostgresInstallationSink` on the blocking executor and retains the listener
admission permit until that work completes. The sink reuses the existing
device and scope-generation recovery confirmations. `HttpTransport::with_installation_receipts`
opts into this endpoint; the stable framed message registry is unchanged.

Migration 68 supports exact subject, class and matter legal-hold creation,
reviewed release and receipt recovery, conservatively retaining affected tenant
artifacts pending authoritative classification. `RegionalHttpDrain::apply`
closes listener admission after a trusted monotonic regional drain observation.
`PostgresFeedStore::run_scheduled_partition_cutovers` drives the existing
database-time due queue with host-provided cadence and shutdown.

Executable evidence includes `postgres_feed`, the HTTP
`authenticated_recovery_receipts_enforce_identity_scope_and_binding` test and
`regional_drain_observation_closes_listener_admission_monotonically`.
Concrete credential validation, membership projection, external retention,
deployed polling and connection shutdown remain integration work.

### PostgreSQL access and classified maintenance integration

Migration 69 implements digest-only opaque bearer credentials and atomic
scope-membership projection replacement. Migration 70 provides monotonic
subject classification with exact graph digests. The database-neutral
`ErasurePlan::from_subject_graph` validates explicit per-object actions;
application Tx B effects, historical artifact coverage and erasure completion
verification remain open. `export_published_snapshot` creates a bounded
canonical artifact from a verified snapshot; the host authorizes access
and registers export-copy custody. `register_maintenance_jobs`,
`SnapshotBuildHandler` and `IntegrityScanHandler` compose existing
lease-fenced workers. `serve_with_lifecycle` integrates regional HTTP
drain with actual graceful TCP shutdown. `destroy_verified_key` verifies
provider request and receipt identity; durable key admin execution and
external key custody remain open.

### Reviewed erasure, key and export execution

Migrations 71–75 add historical subject coverage, snapshot export custody,
external identity bindings, promotion host receipts and reviewed governance
work. `reviewed_governance_target` stores exact staged work and normal
independent approval enqueues a durable job. Domain erasure authorizes its
exact classified command within Tx B and commits a completion receipt with
the ledger. External work commits a provider attempt before I/O and verifies
an exact provider receipt under the current job lease. Earlier provider attempts can be paged for lookup-only recovery. The HTTPS identity,
broker and external-governance gateway adapters and Tokio worker host are
available. Actual domain command handlers, current physical provider fencing,
credential custody, external retention and production integration remain open.

The reviewed governance executor now supports `RotateKey` and `RevokeKey`
with independent review, exact signing-key transition metadata, distinct
permissions and durable provider receipts. `recover_reviewed_domain_erasure`
verifies committed Tx B evidence directly. `run_reviewed_external_governance`
and `poll_reviewed_external_governance_once` reconcile lost replies through
lookup-only provider calls and use the existing exact administrative completion
verifier. The `postgres_jobs` live test covers rotation, revocation, retention,
destruction, mapping validation and fenced recovery (`AEQ-INV-ADMIN001`–`ADMIN009`).
Migration 77 adds `incident_bundle_work` and authenticated, expiry-bound
`read_incident_bundle_custody`. The independently reviewed `CreateIncidentBundle`
executor retains exact protected provider evidence and audits metadata access.
`incident_bundle_purge_work` stages an independently reviewed, hold-aware expiry
purge of that exact custody object and verifies the complete removal receipt.
Migration 78 adds global independently reviewed `PromoteAuthority` and
`ForcePromoteAuthority` actions. `start_reviewed_promotion` commits the job
fence before I/O, `resume_reviewed_promotion` resumes via the witness-backed
host, and exact promotion proof permits recovery on the activated authority.
Existing `ReconcileJob` supports positive promotion receipts and prior reviewed
external governance attempts; only lookup/verified completion follows that
reconciliation. `postgres_jobs` and `postgres_epoch_witness` cover the new
paths (`AEQ-INV-ADMIN001`–`ADMIN009`). Actual provider adapters, application
domain handlers, object access/deletion and deployed worker polling remain open.

### PostgreSQL incident registry and domain worker polling

Migration 79 projects the verified custody and purge receipts into the
tenant-scoped `PostgresIncidentRegistry` inside the receipt transaction.
`reconcile_incident_registry` verifies prior completed work and reconstructs
registry metadata with current authorization. Registry reads and state
transitions are audited. `poll_reviewed_domain_erasure_once` completes a
dedicated claimed job only after the exact authoritative operation receipt is
verified. The live `postgres_jobs` suite exercises these paths.

The `DomainErasureRouter` supplies exact tenant/scope/entity-type/operation-kind
registration for the reviewed erasure worker, while
`ServerDiagnosticCollector::prepare_artifact` and
`PreparedDiagnosticArtifact::publish` provide authorized reviewed RON manifest and hash inventory assembly,
key-bound encrypted storage and verified immutable object evidence. The actual provider must still
verify the live dispatch fence and persist the full custody receipt.

### Fenced incident provider (migration 80)

`PostgresIncidentCustodyProvider` commits the locally registered protected
artifact and exact provider receipt under the existing authority, job and
tenant governance fence. It supports audited encrypted artifact reads and
lookup-only receipt recovery. Local expiry removal requires independently
verified other-copy evidence, then commits object removal and the purge
receipt together. The completion verifier requires the actual local durable
receipt, including for purge. `ReviewedExternalGovernanceHandler` and
`ReviewedDomainErasureHandler` integrate these jobs with the normal runtime.

## Private provider control-plane ingress

`aequora_axum::provider_control` supplies private governance and promotion routers matching the existing HTTP gateways. The two governance routes separately authorize execute and lookup. The three promotion routes authorize fence, candidate verification and traffic switch independently, validate approved promotion identity and receipt consistency, and reject an invalid candidate or non-serving primary. `BearerProviderControlAuthorizer` delegates credential verification and exact grants to the host, checks tenant scope, requires a global promotion principal and rejects ambiguous headers. `ProviderControlConfig` bounds body size, response size, request-body time and concurrency. The Axum library suite verifies denial, malformed and oversized input, distinct lookup authority, receipt and candidate validation, and valid dispatch. Deployment must configure private listener, credential verifier, grant policy and physically fenced providers.

## December 22 private retention evidence ingress

`incident_retention_control_router` provides `/governance/v1/verify-incident-other-copies` and `incident_surface_control_router` provides `/governance/v1/verify-incident-surface`. Each accepts only an exact reviewed purge dispatch, requires an independently authorized lookup grant and verifies the returned evidence. The surface listener binds the configured surface and rejects a different requested surface before provider access. The bearer authorizer enforces the dispatch tenant; the ordinary governance execution grant is separate. `HttpGovernanceGateway` implements the matching lookup-only provider traits with bounded HTTPS requests and responses. Axum library test `retention_inventory_and_private_lookup_require_all_exact_surfaces` exercises authorization, missing and duplicate surface coverage, wrong surface and incomplete evidence (`AEQ-INV-ADMIN001`–`ADMIN009`). Physical provider qualification and deployment remain required.

## External collector and preparation ingress

Private `diagnostic_control_router` and `incident_preparation_control_router` register `/diagnostics/v1/collect-section` and `/governance/v1/prepare-incident-artifact` with independent `ProviderControlRequest` grants. `BearerProviderControlAuthorizer` checks the exact tenant for both. Collection bounds include policy ceiling and explicit timeout; preparation requires a `LiveIncidentArtifactPreparer`. Exact sanitized section or dispatch-bound encrypted envelope evidence is verified before response. Axum and HTTP contract tests cover untrusted inputs and mismatched evidence. Live PostgreSQL preparation checks the same durable governance and job fence used by physical custody. Deployment requires actual authenticated private listener and provider configuration (`AEQ-INV-ADMIN001`–`ADMIN009`).

## Remaining / Left & Environment Gates

**Repository and host integration.** An application still supplies the identity provider or mTLS verifier, concrete RBAC
or ABAC mapping, subsystem executors, private listener configuration and network
policy, remaining Axum JSON routes/OpenAPI, CSRF/CORS middleware, telemetry/alerts, and CLI transport
credentials. Those choices are intentionally outside a database-neutral library and must satisfy
the fail-closed contracts before mutating endpoints are enabled.
Hosts compose the PostgreSQL store as both store and audit sink and invoke the synchronous
service on a blocking executor via `AdminBlockingRuntime`.
`PostgresAdminStore::recover_feed_completion` covers reviewed resets, retention pin renewals,
partition cutovers, broker receipt, retry and disposition actions, drained and witnessed epoch rollover,
and quarantine disposition and archive repair. It
reconstructs the exact reviewed target from the committed subsystem receipt. Recovery checks
the actor, execution audit, and postcondition and commits completion and audit together.
`postgres_feed` interrupts an action after the reset commits, rejects mismatched projection
evidence, then recovers from the restored receipt. The suite also interrupts prior-epoch
broker receipt recovery, quarantine disposition, and archive repair after their receipts commit and recovers
the admin records idempotently. Other subsystems still supply their own
verifiers. A reviewed partition cutover can atomically schedule polling when it arms the
drain. A restarted worker can finish it. Admin completion requires the committed cutover receipt.
Live policy application and audit export and retention integration remain open.

**Environment.** Qualify the private listener, identity and privilege policy, durable audit retention,
and action recovery against the deployed admin executors.

Independent `IncidentProtectionVerifier` and the PostgreSQL custody verification hook reject malformed, unapproved or cryptographically unverified protected artifacts before the final live-fenced physical transaction. Approved external physical custody providers and qualified KMS access remain deployment responsibilities.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

## December 27 provider custody and recovery

`SignedRetentionSurface` provides external-copy evidence through the existing closed inventory. Its signed proof is strictly linked to the original governed dispatch and lease. A changed fencing token, revision, missing provider or retained copy blocks acceptance. The PostgreSQL admin executor still owns the final live effect check, conditional body removal and durable result. Lookups cannot request a second purge. The local jobs fixture and post-removal WAL recovery passed separately from the TLS receipt drill. The production operator must still attest the external provider's actual effect and all storage coverage. See [signed inventory](diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery) (AEQ-INV-ADMIN001–009).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

`FileIncidentSurface::remove_fenced` runs from the storage owner's authenticated blocking executor. `validate_live_dispatch` checks authority, review, legal hold, job and exact stored attempt. The owner rechecks the lease after intent persistence and after removal. The read-only verifier cannot start a purge. The live two-surface case rejected changed fencing tokens, altered actions and governance revisions and then replayed the committed result. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-ADMIN001). Provider-side authorization, retained backups and key disposal require individual qualification.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

Hosted custody passed using two separately registered Linux file slots and a private PostgreSQL writer. The recovery reader compared the protected-body count and exact purge and custody fields. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)
