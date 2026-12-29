# Part 23 completion: background jobs, durable workflows, and side effects

The governing specification is
[`sys-arch/23-background-jobs-durable-workflows-side-effects.md`](../sys-arch/23-background-jobs-durable-workflows-side-effects.md).
The implementation is split into database-neutral `aequora_authority::jobs`, `aequora_authority::workflow`, and
`aequora_authority::side_effects` modules, with bounded server orchestration in `aequora_server::jobs`.

## Executable scope

| Requirement | Evidence |
|---|---|
| Durable jobs | Typed job identity/kind/state/payload records, bounded inline payloads and checkpoints, `JobStore`, status/admin contracts, and notification-independent claim requests |
| Claims and fencing | Monotonic `FencingToken`, worker-owned expiring `JobLease`, compare-and-swap `FencedUpdate`, and executable stale-worker validation |
| Retry and bulkheads | Typed error taxonomy, bounded exponential backoff with mandatory jitter, provider retry-after, concurrency classes, worker capabilities, bounded claim batches, and server-side permit-aware planning |
| Dependencies and timers | Bounded acyclic dependency validation, durable `next_run_at`, recurring schedules, missed-occurrence policy, and deterministic unique occurrence identity |
| Durable workflows | Versioned workflow records, optimistic row versions, deterministic event transitions, bounded checkpoints/fan-out, explicit compensation actions, and atomic workflow-plus-child-job transaction contracts |
| Side-effect outbox | Immutable typed intent with operation/tenant/correlation lineage, payload digest, stable external idempotency key, and an authoritative-transaction write trait |
| Provider ambiguity | Explicit external outcomes, provider capability certification, reconcile/same-key/manual/suppress policies, and provider reconciliation contracts |
| Authoritative result path | `AuthoritativeResultOperation` and `AuthoritativeOperationSink` require provider results that affect business state to re-enter the authoritative handler pipeline |
| Epoch and region recovery | Authority-epoch recovery actions and authority-only/allowed/specific-region placement policies |
| Governance | Retention class, PII/legal-hold metadata, subject/artifact references, and side-effect retention metadata cover pending jobs and external intents |
| Operations | Tenant-authorized status/admin service, supported-kind/capability-aware claiming, bounded polling inputs, graceful stop-claiming state, and stable diagnostic invariant entries |
| Correctness registry | `AEQ-INV-JOB001` through `AEQ-INV-JOB009` in the workspace invariant registry |
| PostgreSQL job store | `aequora_store_postgres::job_store::PostgresJobStore` implements `JobStore`. Its transaction-scoped insert validates tenant, epoch, and dependency lineage. Claims use a bounded indexed poll with row locking, append attempt records, and fence updates with database time. Expired work with ambiguous external delivery is quarantined. |
| PostgreSQL workflow store | `aequora_store_postgres::workflow_store::PostgresWorkflowStore::apply_with_jobs` commits the workflow version, event, checkpoint, and action record with all child jobs. Invalid child lineage or any failed child insert rolls the batch back. |
| PostgreSQL recurring schedules | `aequora_store_postgres::schedule_store::PostgresScheduleStore` uses database time to plan fixed-interval occurrences. It commits the next-run cursor, deterministic `OccurrenceId` records, and child jobs together. A paused schedule invalidates outstanding observations. |
| PostgreSQL typed side-effect store | `aequora_store_postgres::side_effect_store::PostgresSideEffectWriter` binds immutable intents to the operation ledger in Tx B. `PostgresSideEffectStore::materialize_job` records a single durable job projection. Provider execution records use a live job lease and expected-state compare-and-swap. |
| Tx B hook and local worker | `PostgresCommitHookOutcome::with_typed_side_effect_intents` validates tenant, operation, and correlation lineage on the normal commit path. `JobWorkerPlanner::run_one_local` claims one job for a host-held class permit, enforces an attempt timeout within the claim window, and finishes through the durable lease fence. |
| PostgreSQL provider worker | `PostgresSideEffectStore::pending_intents` pages unprojected intents by tenant. `run_provider` records the attempt fence before sending and verifies the same live lease before recording the outcome. Lookup never dispatches. A reviewed new lease may resend under the original key only when the immutable intent policy and certified provider capability allow it. |
| Result operation publication | `PostgresSideEffectStore::publish_provider_result` accepts a durable confirmed success or failure and derives command lineage from the intent. `AuthoritativeResultOperation::operation_id` supplies the same identity on every retry through the host's normal authority ledger. |

`aequora_server::jobs::JobWorkerPlanner::poll` performs one bounded claim against a supplied
`JobStore`. It skips polling during shutdown or when the caller has reserved zero permits.
Returned claims must match the actual batch limit and pass lease, payload version, capability,
worker, and region checks. Failed validation leaves recovery to the durable store's lease policy.
`JobRegistry::register` preserves the existing descriptor on duplicate registration.

`JobWorkerPlanner::run_local_worker` uses `LocalJobWorkerHost` for class permits, the clock,
timers, wake hints, and shutdown. It stops claiming on shutdown and lets an in-flight attempt
finish within its existing budget. Unavailable storage and lost leases or fences back off before
another poll. `PostgresScheduleStore::materialize_due` runs one bounded scheduler pass.
`PostgresSideEffectStore::project_pending_jobs` projects one tenant's bounded page of committed
intents through the existing fenced transaction. The job factories run outside the transaction
and perform no external effects.

`PostgresWorkflowStore::apply_event_once` accepts a stable delivery `OperationId` scoped
to the tenant and workflow. Migration 0015 stores the event digest and exact committed result
with the transition and child jobs. Exact retries return the saved result even after later
transitions. Changed events under the same identity are rejected. PostgreSQL requires a
workflow-linked pending job with the exact due time for every `WaitUntil` action.
Migration 0018 binds newly armed timer jobs to their exact workflow version and action number.
`PostgresWorkflowStore::deliver_completed_timer` checks the tenant, durable job completion,
and database time before constructing `TimerFired`. It commits the resulting transition
and the timer's delivery receipt together. Replays return the original result. The planner
receives the arming version to decide whether later workflow state superseded the timer.
Generic event submission rejects `TimerFired`. Timer jobs created before migration 0018
require host reconciliation because their exact arming links cannot be recovered from
the earlier records.

`PostgresWorkflowStore::ready_timer_jobs` lets a host discover due, completed timer jobs without
a delivery receipt. Migration 0029 indexes pending timers. Reads are tenant-scoped and bounded
to 64 items, sorted by due time and job ID. A host starts each polling round from the beginning
so jobs that completed behind a previous page are picked up. The `postgres_jobs` suite checks
readiness before and after job completion, tenant isolation, page boundaries, disappearance
after delivery, and idempotent delivery by competing workers.
`PostgresWorkflowStore::deliver_ready_timer_page` composes discovery with fenced timer
delivery. Each timer commits independently. A planner failure leaves that timer pending and
returns an error for that item, allowing the rest of the page to continue.

`PostgresSideEffectStore::queue_provider_result` records the exact authoritative command for a
confirmed provider outcome in migration 0030's result queue. A repeated queue request must
agree with the original command. `deliver_provider_result_page` submits at most 64 commands
per tenant through `AuthoritativeOperationSink` and marks a command submitted only after
success. After a lost reply, retry sends the stored payload and the same
`AuthoritativeResultOperation::operation_id` through Tx B. The live `postgres_jobs` suite
checks replay after an ambiguous sink reply and rejection of a changed command.

For a fixed interval, `RunImmediately` materializes the oldest due instant and coalescing uses
the latest due instant. `Skip` advances a backlog without materializing it. `RunAll` consumes
the oldest due instants in bounded batches of at most 64, keeping the remainder durable.
The host resolves the first UTC instant and supplies business-local calendar and daylight-saving
policy when needed.

### PostgreSQL worker admission and admin transition evidence

`PostgresJobStore::claim_ready` checks the authority maintenance fence in the same
transaction as lease acquisition. Drain and other maintenance modes block new
claims while existing workers can finish under their current leases.
`PostgresAdminStore::job_admin_target` and `recover_postgres_completion` provide
state-bound cancellation, quarantine, guarded retry, and exact receipt recovery
through migration 49. The `postgres_jobs` live suite verifies these paths. See
[Part 24](operational-control-plane-admin-api-completion.md#postgresql-job-admin-execution-and-worker-admission).
Migration 50 adds an exact `ReconcileJob` target and lookup-only marker for
failed or quarantined uncertain provider work. The existing fenced provider runner
requires lookup capability and preserves ambiguity after negative or untrusted results.
The live `postgres_jobs` suite verifies this route and the deterministic result handoff.
Migration 52 admits an explicitly reviewed lookup-only lease even after the original
business deadline. The original deadline remains intact; only the lease-bounded lookup
can proceed. Marked intent execution updates require the new database lookup revision.
The integration suite covers overdue claims, rejected legacy writer SQL and confirmed
recovery. Hosts still supply provider routing, lookup and result command integration,
and admission outside PostgreSQL claims.

Migration 54 also fences new job claims for read-only and suspended tenants while
preserving existing leases. The PostgreSQL job suite exercises tenant isolation,
release of read-only admission, and rejection of earlier job-writer SQL.

Migration 57 schedules snapshot builds as durable Part 23 jobs with a host-registered
kind and deterministic job identity. The PostgreSQL jobs suite verifies exact
partition binding, replay and receipt-backed admin completion.

Migration 58 also schedules reviewed integrity scans. The worker binds the exact
request and lease to the canonical digest tree and commits a durable result receipt.
The live PostgreSQL jobs suite verifies bounds, replay and admin recovery.
`maintenance_workers::register_maintenance_jobs` atomically registers the
two host-selected local descriptors. `SnapshotBuildHandler` and
`IntegrityScanHandler` execute through the current worker ID, fencing token
and existing database-time lease checks. Snapshot partition resolution is
supplied by `SnapshotPartitionResolver` and validated against the reviewed
digest. The handlers publish through the existing durable result transactions;
the normal job planner finishes the lease. `postgres_jobs` exercises these
handlers and replays the original result. Deployed worker composition and
polling remain required.

Migration 65 adds durable region-pinned and host-bound worker claim exclusion through the reviewed regional drain operation. Existing leases keep their original fencing. See [Part 24](operational-control-plane-admin-api-completion.md#reviewed-regional-drain-admission).

## Runtime worker host

`aequora_axum::worker_runtime::TokioJobWorkerHost` implements the existing
local worker runtime hooks with shared bounded class capacity, monotonic
timers, wall-clock observations and an explicit shutdown channel. Migration
75 registers reviewed governance work with the existing durable job store
and requires external-idempotency descriptors for irreversible provider work.
Domain erasure receipts are atomic with Tx B. The `postgres_jobs` suite exercises review, claim, receipt and completion, and the Axum worker runtime test checks shared capacity and shutdown. Deployment still composes
workers, provider credentials, tenant discovery and application commands.

`register_reviewed_governance_jobs` registers dedicated local erasure and
external provider kinds atomically. `poll_reviewed_external_governance_once`
claims one dedicated external job, persists its first attempt before I/O,
verifies receipts under the current lease, and schedules lookup-only recovery
through the registered retry policy after an ambiguous reply. Confirmed durable
receipts complete without another provider call. The live `postgres_jobs` test
exercises a lost reply across two distinct leased attempts and the durable
completion verifier (`AEQ-INV-JOB001`–`JOB009`). Host process registration,
provider credentials and polling cadence remain deployment-specific.

The domain-erasure application worker maps and submits the exact reviewed
command and verifies its committed Tx B receipt even after lost replies. The
external governance worker also handles encryption-key rotation/rewrap and
incident-bundle custody. `ReconcileJob` can now bind exact immutable prior
reviewed governance attempts or a positive promotion receipt to a quarantined
job fingerprint, releasing it for lookup-only/receipt-only work. The normal
lease and retry contracts still govern claims and completion. `postgres_jobs`
and `postgres_epoch_witness` are the executable evidence.

The `DomainErasureRouter` registers exact tenant, scope, entity-type and
operation-kind application mappings and executors for
`poll_reviewed_domain_erasure_once`. Live `postgres_jobs` checks duplicate
route rejection and the routed worker's exact Tx B receipt completion.
Physical worker registration and deployed polling remain host integrations.

### Reviewed governance runtime registration

`ReviewedExternalGovernanceHandler` and `ReviewedDomainErasureHandler`
implement the normal durable `JobHandler` contract. They validate the
stored job, payload, tenant, attempt and lineage using a live lease. The
existing runtime finishes the returned outcome under its fence.
`ExternalGovernanceRouter` binds a concrete provider to the existing
external work variant and verifies each returned receipt; missing or
duplicate registrations fail. `DomainErasureRouter::register_owned` allows
application handlers to be retained by the runtime. Live `postgres_jobs`
exercises owned routing and receipt-only recovery through these handlers.
Actual deployment registration, scheduling and provider credentials remain
host integrations.

## Registered fenced external workers

`aequora_authority::jobs::FencedExternalJobHandler` defines record-before-effect and lookup-only recovery obligations. `aequora_server::jobs::JobWorkerPlanner::{run_one_external,run_external_worker}` uses the existing fenced claim and outcome path, with ambiguous external timeouts classified as `ProviderTransient`. `ReviewedExternalGovernanceHandler` implements this contract. `aequora_axum::worker_runtime::TokioWorkerGroup` validates owned registrations, shares execution-class capacity, stops new claims on shutdown or worker failure and drains admitted work. `job_workflow_side_effect_contracts` tests external completion, timeout and worker polling; Axum tests cover registration and capacity. Actual worker process deployment, tenant discovery and provider idempotency qualification remain host-owned.

## Separately hosted encrypted preparation

The reviewed external governance worker can use `HttpGovernanceGateway` as `IncidentArtifactPreparer` through the private preparation route. `PostgresFencedIncidentPreparer` checks the exact persisted live attempt, current authority, governance revision and database-time lease both before and after the assembler runs. The adapter does not publish anything. The original custody provider still validates the live fence before its physical receipt/bytes transaction. The fresh `postgres_jobs` test exercises normal preparation and the revision-race refusal. Deployed polling, provider credentials and physical external effects remain environment-owned (`AEQ-INV-JOB001`–`JOB009`).

## Coordinated worker and HTTP deployment lifecycle

`aequora_axum::worker_runtime::WorkerDeployment::serve` validates all registered local and external worker kinds, capabilities and shared capacity before serving HTTP or claiming jobs. It composes the existing `TokioWorkerGroup` and `serve_with_lifecycle`: host shutdown, regional drain, listener termination and worker termination stop both admission paths and await already admitted work. The worker host directly checks the irreversible listener lifecycle before reservation; pre-drained and immediately stopped deployments claim no work. `deployed_listener_and_worker_stop_together_on_regional_drain` exercises a real loopback listener and a store fixture with observable claims, verifies socket closure and absence of later claims. Deployment supplies the production store, registry, credentials and process scheduling. No job lease, transaction or idempotency contract changes (`AEQ-INV-JOB001`–`JOB009`).

## Remaining / Left & Environment Gates

**Repository and host integration.** The host configures the worker group, polling cadence and
tenant discovery, authenticated workflow event sources, provider adapters and bulkheads, tenant
and provider routing, and concrete result command mapping and submission through its authority
operation pipeline. Expired external jobs
remain quarantined until released through the reviewed admin path.
The workflow store rejects transition actions that would emit an authoritative operation
until that pipeline is wired into the transition. Existing hook-produced jobs continue to be
recorded in `aequora_side_effect_jobs` inside Tx B.

Application handlers own job kinds, payload schemas, business cancellation semantics, workflow
versions, authoritative result operations, retention policy values, provider allowlists, and admin
authorization. The reusable safety contracts and failure models run in the focused suite.

**Environment.** Qualify provider idempotency and ambiguous delivery, and measure worker
recovery and capacity against the deployed stores and providers.

## Verification

`local_worker_waits_for_capacity_and_drains_its_fenced_attempt` covers waiting without capacity,
a bounded claim, fenced completion, and stop-claiming. The `postgres_jobs` suite exercises
scheduler factory failure, competing scheduler passes, and provider job projection from a
committed intent before provider execution.
The same suite covers rollback for a child timer with the wrong due time, concurrent delivery
of one workflow event, replay after the workflow advances, and refusal of a changed event.
It also covers incomplete and cross-tenant timer refusal, fenced job completion, and concurrent
delivery of one timer event.

```text
CARGO_BUILD_JOBS=1 cargo test -p aequora-authority
CARGO_BUILD_JOBS=1 cargo test -p aequora-testkit --test job_workflow_side_effect_contracts
AEQUORA_TEST_POSTGRES_RUNTIME_URL=<disposable-postgresql-url> cargo test -p aequora-store-postgres --test postgres_jobs
CARGO_BUILD_JOBS=1 cargo clippy -p aequora-authority -p aequora-server --all-targets -- -D warnings
cargo xtask check jobs
cargo run -q -p aequora-dev -- check
cargo xtask check database-neutrality
```

The focused suite covers lease expiry/reclaim fencing (including generated stale tokens), cyclic
dependencies, provider timeout ambiguity, stable-key idempotent retry, retry backoff, workflow
compensation, duplicate recurring schedulers, authority-epoch recovery, and governance coverage.
It also runs `worker_poll_stops_claiming_and_rejects_overclaim_or_invalid_leases` and
`duplicate_job_registration_preserves_the_original_contract` and
`worker_executes_local_attempts_with_permits_timeout_and_fence`.

The CI PostgreSQL 18 job runs `native_job_store_preserves_atomicity_dependencies_and_leases`
against a dedicated database. It covers insertion rollback, dependency and tenant checks,
concurrent claims, mixed payload versions, stale-worker rejection, workflow and child rollback,
schedule cursor rollback and duplicate scheduler contention, Tx B hook publication, duplicate
operation handling, single job projection, provider outcome fencing, same-lease dispatch races,
lookup without auto-resend after a missing receipt, stable-key retry, and result identity replay. The same case passed
locally on PostgreSQL 18. The adapter unit test `recurring_backlog_respects_missed_policies`
covers all four fixed-interval backlog policies and overflow rejection.

Hosted Neon `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 (429.74 s), including direct migrations, pooled runtime and the new live-fenced preparation adapter. Hosted Stoolap 0.5.1 lost-reply HTTP pairing passed (77.71 s). The disposable hosted database was removed. Physical external-copy proof used a fixture; live separate storage and KMS/retention provider qualification remain open. Management authentication blocked that attempt. The subsequent [hosted drill](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed point-in-time recovery.

## December 26 shared host drain

The Axum loopback fixture exercised coordinated worker and listener drain and refusal to claim on pre-drained and immediately stopped startup. Listener errors also begin draining and wait for admitted work. See [worker registration and verification](background-jobs-durable-workflows-side-effects-completion.md#coordinated-worker-and-http-deployment-lifecycle). Physical infrastructure switchover and production process registration remain deployment gates.

## December 26 runtime qualification

[postgres_workers](../crates/aequora/examples/postgres_workers.rs) binds a local `IntegrityScanHandler` to one reviewed job kind. Use the `postgres,axum` example with a private `AEQUORA_WORKER_RUNTIME_URL`. Supply `--check FILE AUTHORITY_UUID INSTANCE_UUID EPOCH REGION` to validate without claiming, then `--run` with the same arguments to poll. FILE is the trusted registry’s canonical Postcard `JobDescriptor` for this scan only (16 KiB maximum, payload v1, no external effects or required capabilities, attempt timeout 1–300000 ms). Admission verifies the serving database identity and limits claims to the selected region and one job at a time. SIGINT and Unix SIGTERM stop new claims and drain admitted work.

`registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` passed with a fresh local PostgreSQL authority, including rejection before schema initialization, a single successful claim and recovery of the completed admin receipt. `admission_refuses_foreign_effect_capabilities_schema_and_trailing_data` rejected trailing bytes, unsupported versions and external effects (`AEQ-INV-JOB001`–`009`). Fleet registration, a trusted descriptor distribution channel and supervision remain host responsibilities.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

`postgres_workers --example-descriptor` writes the example scan descriptor in canonical Postcard to standard output. Check that its kind and payload version match the deployed operator registry. Generate a request with `--request FILE AUTHORITY INSTANCE EPOCH REGION`. Use the resulting bytes only when the operator registry assigns kind 3 to the same scan. Use an explicit production descriptor for a different allocation. The reviewed registration covers the exact bytes and ordered route arguments. Configure [the signature pin](cryptographic-integrity-key-management-e2e-completion.md#december-27-signed-host-admission) and run the existing `--check` and `--run` modes. Preflight verifies the write endpoint, authority instance, epoch, region and registration without claiming work. Expiry starts claim shutdown and allows admitted work to drain.

Unit tests covered route, input, interval and role substitution. Binary drills refused a changed region and standby endpoint, then passed preflight against the promoted PostgreSQL server. SIGTERM drained the active process. `registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` passed again after promotion. See the [service registration](deployment-topologies-completion.md#december-27-signed-host-admission). Fleet rollout and non-integrity job roles require application configuration (AEQ-INV-JOB001–009).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The worker preflight accepted a detached provider signature on the reviewed integrity descriptor, authority, instance, epoch, region and validity window. The independent process refused changed input and an occupied staging file. The role-scoped token failed after revocation. The server loaded the runtime URL separately and checked writer admission. The live fixture used the job identity and descriptor from a disposable local PostgreSQL authority. See [role installation](deployment-topologies-completion.md#december-27-provider-custody-and-recovery). Deployed scans still require a real operator registry, supervisor and reviewed routing (AEQ-INV-JOB001–009).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The explicitly selected local PostgreSQL case `registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` passed on a new loopback database. The separate process drill admitted the signed worker and drained it on SIGTERM. A Linux storage handler rejects a forged token and rechecks the held lease after the filesystem sync. Retry converged on the same proof for both registered copies. Operator renewal and supervised job assignment remain open. See the [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) evidence (AEQ-INV-JOB001). The follow-up user-manager drill exercised abrupt worker exit and automatic restart with a fresh PID. Preflight ran again for the replacement.

[Verification and outstanding production gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

Worker `--check-renewal` validates its descriptor and current writer without claiming a job. The replacement then starts with independent admission. The ignored `registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` passed on a fresh database. A first fixture invocation used a database already initialized by the collector and correctly failed the empty-schema assertion. Separate empty databases allowed both live examples to pass. Fourteen tests passed across both binaries. Fleet discovery, renewal scheduling and long-running provider approvals still require a deployment owner. See [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The static worker renewal unit checks the candidate registration, runtime and reviewed descriptor without claiming a job or changing the active service. Retention retry under a draining key can only read back existing evidence under the original operation and lease. The fleet owner still controls activation, provider lease continuity and admission to the next generation. See [Part 45](deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The worker renewal watcher invokes only its role-specific staged check when the delivery controller updates the marker. The active job lease, job identity and receipt paths keep their original checks. The repository offers a preflight trigger. Operators own signing, promotion and active deadline monitoring. See [Part 45](deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

[postgres_workers](../crates/aequora/examples/postgres_workers.rs) uses the role-specific registration credential for both serving and renewal. The fixed worker route orders authority, instance, epoch and region independently of file order. It checks the active registration and authority before running the reviewed scan. `route_has_fixed_order_and_required_role_fields` and `registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` cover metadata and job execution. The local user manager admitted the approved service. Invalid renewal evidence was rejected during a separate live check. See [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load) for credential staging. Production worker assignment, scheduling, credential refresh and fleet-wide supervision need deployment evidence.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## ARM64 host qualification

On the [ARM64 host](deployment-topologies-completion.md#arm64-host-qualification), `registered_worker_claims_a_reviewed_scan_and_commits_its_receipt` passed with a fresh disposable writer. The [worker](../crates/aequora/examples/postgres_workers.rs) then ran under the user service manager, rejected an invalid staged signature, checked a valid replacement while serving, stopped, reloaded credentials at restart and signaled readiness. This exercises AEQ-INV-JOB001–009 for synthetic integrity work. Production registration needs approved selectors, renewals from the fleet signer and host incident routing.
