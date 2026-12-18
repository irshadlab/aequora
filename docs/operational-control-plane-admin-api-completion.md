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

The service host still applies this durable configuration to its runtime maintenance
gate. Immediate emergency write fencing and deployed propagation are open.

## Remaining / Left & Environment Gates

**Repository and host integration.** An application still supplies the identity provider or mTLS verifier, concrete RBAC
or ABAC mapping, subsystem executors, private listener and network
policy, optional Axum JSON routes/OpenAPI, CSRF/CORS middleware, telemetry/alerts, and CLI transport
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
