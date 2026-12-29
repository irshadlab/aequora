# Part 16 authority failover, epochs, and fork detection

The governing specification is [Part 16](../sys-arch/16-authority-failover-timeline-epochs-fork-detection.md).

## Stable contracts and implemented behavior

- `aequora_authority::AuthorityController` validates writer roles, fence tokens, epoch rollback,
  and recovery mode. `AuthorityPromotionPlan::evaluate` applies promotion policy.
  Lossless promotion preserves the epoch while rotating the fence. Lossy and restored timelines
  require explicit approval and a new epoch. `compare_checkpoints` detects same-epoch divergence.
- `aequora_store_postgres::SqlxPostgresBackend` implements PostgreSQL authority state and
  `record_restore_epoch_transition`. The PostgreSQL write transaction validates authority
  context before publishing. Client exchange checks the returned cursor timeline before
  reconciliation. Stoolap records the highest trusted epoch across scopes. SQLite checks the
  installed cursor for the target scope.
- `aequora_store::validate_snapshot_cursor` checks the installed boundary inside both local
  adapter transactions. Resume requires the same snapshot ID, offset, and cursor. On activation
  the adapter discards applied markers above the installed boundary so the first events in a
  newer epoch can reuse sequence numbers. The cursor and replica state commit together.
- The CLI evaluates `authority readiness`, `authority promote`, `authority verify`, and
  `authority fork-check` using supplied evidence. Promotion planning and infrastructure cutover
  have separate owners.
- `AuthorityController::with_epoch_registry` connects a host-supplied `ExternalEpochRegistry`
  to startup, exchange, bootstrap, write admission, pre-commit checks, and recovery completion.
  A configured witness must corroborate the authority's exact epoch. A missing or expired witness
  observation blocks serving. Before an epoch-changing promotion, the host records the approved
  epoch with the witness. Promotion still requires the existing fence and approval evidence.
- `aequora_store_postgres::epoch_witness` provides a monotonic, synchronously committed
  witness table on a separate control-plane pool. `PostgresEpochWitness::refresh` publishes an
  expiring, authority-bound view for request handling. Failed refreshes invalidate the view
  while preserving its process-local high-water mark.
- `epoch_witness::reserve_next_epoch` serializes approved epoch allocations on the witness
  authority row. It commits the new high-water mark and the reservation's stable `OperationId`
  together. Exact retries recover the same epoch while it remains current. A changed baseline,
  competing operation with a stale baseline, or superseded reservation fails closed.
- `AuthorityController::promote_to_recorded_epoch` supports backups restored multiple epochs
  behind the witness. `SqlxPostgresBackend::record_restore_epoch_transition` persists the new
  fence and manifest in read-only verification mode. `complete_restore_recovery` uses the
  matching witness and a database compare-and-swap to enable writes after verification.
- PostgreSQL Tx B holds a shared lock on the checked authority row until transaction end.
  An initialized authority requires a commit context. A concurrent promotion waits for already
  admitted transactions and stale contexts fail before applying effects.

## Executable evidence

- `aequora-testkit --test authority_contracts` covers promotion classes, old-primary rejection,
  rollback, unresolved side effects, recovery gating, cursor binding, and same-epoch divergence.
- `aequora_testkit::model` checks lossless continuity and ambiguous operations across lossy
  promotion. `sync_invariants` covers stale-timeline writes before mutation. Stoolap's
  `durable_authority_trust_rejects_epoch_rollback_and_identity_change` covers durable rollback.
  `snapshot_epoch_switch_releases_obsolete_applied_sequences` (Stoolap) and
  `snapshot_activation_preserves_the_trusted_cursor_and_staged_boundary` (SQLite) cover
  snapshot activation and sequence reuse without losing pending intent.
- `AEQ-INV-AUTH001`–`AUTH009` and `AEQ-INV-010` own the timeline obligations.
  Storage conformance test 5, `AuthorityFencing`, binds `AEQ-INV-AUTH001`.
- `external_witness_fences_stale_instances_and_requires_recorded_promotion` covers missing
  witness data, an unrecorded epoch, stale writer context, and verified recovery on the new epoch.
- `server_rejects_exchange_and_bootstrap_from_a_rolled_back_authority` checks both server
  entry points and verifies that the rejected exchange produces no authoritative effect.
- `postgres_epoch_witness` verifies monotonic updates, reopening the witness, fail-closed refresh,
  multi-epoch restore, durable recovery, and a PostgreSQL lock conflict while Tx B is open.
  `witness_reservations_are_serialized_and_replay_safe` covers competing operation IDs, replay
  after reopening, and rejection of changed inputs and superseded reservations. The restore
  case uses the reserved epoch through the normal recovery and transaction fences. All three
  tests passed against two disposable PostgreSQL clusters on November 28, 2026.

## PostgreSQL promotion orchestration

`epoch_witness::prepare_promotion` accepts a `PromotionApproval` for any promotion class.
Lossless continuation and proven-continuous authority migration retain the epoch and reserve the
next fence. Potential data loss, restore, and migration with unproven continuity reserve a newer
epoch and require explicit loss acknowledgement. The witness binds the approval operation ID and
baseline to the exact plan. A reserved same-epoch fence excludes competing approvals even when
the first candidate write fails.

The candidate compares the full expected authority state and commits the new fence and immutable
manifest together in read-only verification mode. `epoch_witness::activate_promotion` checks
the current witness receipt, the exact candidate transition, and the full recovery verification
before enabling writes. The existing restore-specific preparation and activation APIs remain
available. A retry uses the original approval, epoch, and transition identity.

Run `epoch_witness::install` against the existing witness before using this orchestration API.
The migration preserves existing reservations. When starting same-epoch orchestration on an
authority without a promotion receipt, the host confirms the exact incumbent fence as part of
its continuity checks.

**Executable evidence.** `postgres_epoch_witness::witnessed_restore_keeps_the_database_fence_through_tx_b`
exercises all promotion classes, including both migration paths. It injects candidate writes
that fail after witness reservation and checks exact retry, competing same-epoch approval
rejection, full verification before activation, and rejection of stale writer tokens. The
existing CI PostgreSQL job supplies the witness and candidate database URLs.

## Host promotion orchestration

Migration 74 and `epoch_witness::orchestrate_promotion` bind the exact
approval and activation timestamp to a physical fence receipt, witnessed
candidate preparation, recovery verification, activation and a monotonic
traffic-switch receipt. Changed approvals and wrong proof identities fail.
Switchover holds the current witness reservation and rechecks the candidate
before and after host routing. `PromotionHost` requires idempotent physical
fencing and a route update conditional on its monotonic authority fence,
including delayed requests. The simulated host in
`postgres_epoch_witness` exercises failure and replay; real infrastructure
fencing, traffic routing and PITR drills remain external.

`aequora_authority::promotion_control::PromotionControlProvider` defines portable
serialized approval and proof contracts. The PostgreSQL `ProviderPromotionHost`
adapter accepts only the exact candidate with complete recovery verification,
and `aequora_http::promotion_gateway::HttpPromotionGateway` supplies bounded
HTTPS routes for fencing, candidate verification and traffic switching. The
existing `PromotionApproval`, `PhysicalFenceReceipt` and `TrafficSwitchReceipt`
remain available through the PostgreSQL namespace. The live
`postgres_epoch_witness` suite verifies invalid fence, candidate and switch
proofs and exact replay through the adapter. A local logical PostgreSQL backup
and restore of the governance runtime also matched row counts and digests for
eight checked tables. Production control-plane endpoints must authenticate the
approval, physically exclude old writes and make routing monotonic. Hosted
PITR, physical failover and independent witness custody remain environment gates.

## Reviewed normal and forced promotion administration

Migration 78 adds `PromotionAdminRequest`, `reviewed_promotion_target` and the
normal `PromoteAuthority`/`ForcePromoteAuthority` executor. The global target
binds the exact approval and current writer; independent approval enqueues a
dedicated job. `start_reviewed_promotion` persists the dispatch under a live
lease. `resume_reviewed_promotion` resumes only that dispatch, including after
the writer changes. The existing independent witness and monotonic host
protocol fence superseded approvals. `finish_reviewed_promotion_job` and
`recover_postgres_completion` verify exact durable physical-fence, transition
and traffic-switch receipts. Receipt-bound `ReconcileJob` permits recovery of
an expired, quarantined promotion job on the activated authority without
reissuing the promotion. The live `postgres_epoch_witness` suite exercises
normal and forced review, dispatch, retries and completion. The local physical
WAL PITR exercise restores an exact named point and verifies nine durable-table
digests; production independent witness and physical routing/PITR still require
deployment qualification.

## Promotion provider ingress

`aequora_axum::provider_control` implements the private HTTP routes for `HttpPromotionGateway`: `fence-previous-writer`, `verify-candidate`, `switch-traffic`. Each requires separately authorized global administrative authority, an approved plan and consistent transition identity. Switch requires serving-primary evidence and matching receipt. Axum library tests cover valid dispatch and refusal before provider effects. Physical fencing, durable provider-side receipts and monotonic traffic routing still require deployment-specific implementation and qualification.

## Remaining / Left & Environment Gates

**Repository and host integration.** The host owns approval authentication, physical fencing,
switchover and traffic routing, independent witness deployment, and its refresh schedule and
credential policy. SQLite store-wide epoch trust is on hold.

**Environment.** Run the old-writer fence, restore/PITR, rollback-witness, ambiguous-ACK recovery,
and fork-quarantine drills against the intended infrastructure. The [Part 17 report](multi-region-read-single-writer-global-completion.md)
covers routing after the writer assignment changes.

## December 26 runtime qualification

Two isolated local physical PostgreSQL clusters exercised a streaming standby with a committed marker. The standby reached the source WAL position in recovery. After a fast source stop, `pg_isready` confirmed no listener. Standby promotion enabled writes. An atomic libpq service-file replacement routed a new connection to the promoted node, which returned markers 1 and 2 after a second commit. Both clusters were retired. This drill covered database operations only. Live Aequora authority epochs, infrastructure isolation across restarts, regional traffic routing and hosted PITR require end-to-end deployment evidence (`AEQ-INV-AUTH001`–`009`).

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

A physical streaming standby rejected the signed worker’s writer preflight. Both nodes had replayed the chosen flush LSN and exposed 124,605 synthetic events. The operator drained the worker, stopped the source, checked the unavailable listener and moved the stopped data directory out of its startup path. After promotion, atomic runtime credential replacement routed a fresh signed preflight to the new writer in 0.562 s from the start of shutdown. The promoted store exposed the same event count. A fresh worker, collector and task publication fixture then passed.

The drill used a single local host, one logical authority and its existing instance and epoch. Regional network partition, independently durable source fencing, application epoch promotion, witness recovery and live fleet traffic still need a full exercise (AEQ-INV-AUTH001–009).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

A named point-in-time recovery replayed the committed WAL prefix from before the custody jobs through a post-purge boundary. A later marker was present only on the original cluster. The recovered server remained paused in read-only recovery and accepted no traffic. Digest and zero-body checks passed on the copy. A production restore still requires the approved timeline decision, writer fencing, target identity, new serving epoch, registry checks and routing rehearsal. See [the PostgreSQL recovery drill](postgresql-neon-authority-completion.md#december-27-provider-custody-and-recovery).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The promotion rehearsal targeted two synthetic Neon children in one region. A test writer held an existing backend with an observed PID. A separate control connection stopped new admission with `ALLOW_CONNECTIONS false` on that test database and explicitly terminated only its active sessions. The delayed insert failed on the old socket. Fresh direct and pooled admissions failed, and the session inventory returned zero. A write through the recovery pool and direct readback passed in 31.58 seconds from the first fence call. The timing includes verification queries and endpoint round trips.

The restored writer then passed `stoolap_client_to_neon_authority_over_http_is_real` in 110.73 seconds. The test used synthetic traffic and the existing Aequora runtime on the restored child. The synthetic prior writer remained fenced during the switch. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) for the restore vector and earlier qualification. The production operator must independently exercise timeline and epoch review, an external fencing witness, all writer admission paths, stale DNS and long-lived sessions, key routing, regional failure and safe fallback under realistic load. See the prior local streaming test for physical standby promotion (AEQ-INV-AUTH001–009 and AEQ-INV-010).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

Two **local** PostgreSQL handoffs used a private marker database, separate PostgreSQL processes, streaming replication and an atomic libpq service-file update. In each handoff the standby refused writes, the source disabled admission to the drill database, and a control connection terminated the observed backend. A delayed write on that socket failed. A fresh service connection failed before handoff. The standby replayed through the source flush LSN. The operator fast-stopped the source and checked its listener was absent before promoting the replica. The promoted database still denied admission until explicitly enabled. The stale route remained unavailable until atomic replacement.

The first promoted node returned markers 1 and 2 on timeline 2. A fresh base backup of this node supplied the return standby. After fencing the second writer, the returned route committed marker 3 on timeline 3. Final readback contained exactly 1, 2 and 3. Observed times from first admission change through the first routed commit were 0.445 and 0.460 s. A setup attempt with a copied socket lock failed before promotion. The successful trial placed the private socket directories outside the data roots.

Separate PostgreSQL databases ran all three `postgres_epoch_witness` cases, including `witnessed_restore_keeps_the_database_fence_through_tx_b`. They exercise monotonic witness updates, concurrent replay, stale writer denial, the recovery journal check and post-activation writes. The marker drill tested physical routing independently of this application suite. A real regional test must bind provider fencing, witness approval, confirmed epoch and route receipts to the same operation, cover every ingress, survive an old host restart and measure loss and recovery against approved targets (AEQ-INV-AUTH001–009).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The attendance classification route binds authority, writer instance, epoch and fence. A concurrent authority transition waits behind the shared writer lock during reviewed publication. The live PostgreSQL test denied entry with a foreign instance. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

Two disposable physical handoffs exercised the release binaries against a real PostgreSQL and Stoolap workload. The harness checked the data directory for this trial before it changed admission. A private streaming clone used `pg_basebackup -R`, `pg_verifybackup` and a distinct loopback port. The source database refused new sessions. A previously identified backend was terminated and its open connection failed. The primary reported zero remaining sessions in that database. The replica reached or passed the source flush LSN before fast shutdown of the writer. The old listener was down before promotion. The promoted writer still refused the workload database until routing was explicitly admitted.

The service switched its writer URL to the new port. On each newly promoted writer the release `realworld_server` and four clients ran for 12 seconds with four operations per batch, a 200 ms interval and zero permitted conflicts. The first switch acknowledged 960 operations in 12.017 s. The replacement then seeded a new return replica. The second switch acknowledged 960 in 12.016 s. Both servers drained successfully. Independent SQL counts rose by 961 per route including one functional write. The counts matched before any application traffic on the return replica. It was on timeline 3. Time from admission change through the second verified SQL readback was 0.566 s, excluding application launch. Final applied, event and audit row counts each reached 137,746. See [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) for the preceding applied/event checks.

**Test boundary.** This was physical routing of a synthetic PostgreSQL database on one machine. The old source stayed offline. Return used a replica reseeded from the active node, retaining the same logical application identity. The previous witness tests remain separate. This trial did not change authority metadata, invoke a regional epoch transition or redirect production connections. The operator must demonstrate coordinated provider isolation across restarts, witness approval, stale-client and pool convergence, external traffic reversal and accepted recovery objectives in the same regional exercise (AEQ-INV-AUTH001–009).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

Three live `postgres_epoch_witness` tests used a new PostgreSQL cluster for the witness and a separate newly initialized recovery database in the trial writer. The cases checked live-controller fencing, reservation serialization, restore through the authority commit transaction, invalid physical fence, incomplete recovery and incorrect traffic response, then replay of a successful operation. A separate reader counted three durable traffic receipts. The test adapter simulated external infrastructure callbacks. Each process used a different private data directory and port. The two servers shared a physical host. The additional writer and return-route component drills are in the preceding record.

For production, the control-plane owner must capture the same operation, tenant authority, writer generation and receipt digests at the independent witness, hardware isolation point and actual traffic controller. Confirm that the old writer stays fenced through restart and the return path uses the last accepted timeline. Regional traffic and provider failure evidence still require a monitored change window (AEQ-INV-AUTH001–009).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The [PostgreSQL epoch witness suite](../crates/aequora-store-postgres/tests/postgres_epoch_witness.rs) passed all three cases using explicit `AEQUORA_TEST_POSTGRES_WITNESS_URL` and `AEQUORA_TEST_POSTGRES_RECOVERY_URL` settings on separate local PostgreSQL processes. `witnessed_restore_keeps_the_database_fence_through_tx_b` exercises writer fencing, retry identity and the authority lock. Its promotion provider is simulated.

For a separate physical read check, the recovery node seeded a standby. Reconciliation compared authority and instance identity, epoch and operation, event and audit counts. The writer was stopped before the read route changed. Restoration of the original route followed standby shutdown. The trial retained a single writable authority throughout. Production infrastructure still needs authenticated physical fence and switch receipts bound to the exact operation, an independent witness and a validated recovery time. See [Part 17](multi-region-read-single-writer-global-completion.md#managed-credentials-and-bounded-load).

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
