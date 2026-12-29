# ACID compliance evidence

Governing specification is [ACID.md](../ACID.md).

This document maps the requirements in `ACID.md` to executable Aequora contracts and built-in
adapter behavior. It is an implementation record, not a replacement for the architecture.

## Compliance scope

Aequora guarantees local ACID plus durable intent, at-least-once delivery with a stable
`OperationId`, authoritative ACID, and local reconciliation ACID. It does not claim a distributed
transaction spanning an offline client and server.

The library owns three boundaries:

1. local domain mutation plus outbox insertion;
2. authoritative entity/version plus journal, operation result, and audit evidence;
3. local authoritative changes plus applied-event markers, terminal outbox state, conflicts, and
   cursor advancement.

Application finance tables and application-triggered external effects remain application-owned.
They comply only when the application places balanced ledger writes or a side-effect outbox in its
own domain transaction. Aequora does not claim finance compliance merely because sync metadata is
atomic.

## Explicit adapter declaration

`aequora-store` exposes `TransactionCapabilityProvider`, `TransactionCapabilities`,
`AcidComplianceLevel`, and `DurabilityMode`. A method-trait implementation alone is no longer
treated as evidence of production durability.

| Adapter | Declared level | Durable boundaries |
|---|---|---|
| `SQLiteDatabase` | `FullLocal` | local mutation + outbox, reconciliation + cursor, staged snapshot activation |
| `StoolapDatabase` / `StoolapStore` | `FullLocal` | local mutation + outbox; reconciliation + cursor; checksummed migrations |
| `SqlxPostgresBackend` / `PostgresStore` | `FullAuthoritative` | authoritative commit; concurrent idempotency; consistent snapshots; checksummed migrations |
| testkit in-memory stores | `Reference` / `Volatile` | deterministic semantic and fault testing only |

The shared adapter contracts reject internally inconsistent declarations and reject a local or
authoritative adapter that omits a required boundary flag.

## Architecture requirement map

| `ACID.md` area | Implementation evidence | Status |
|---|---|---|
| 1–9: ACID model and no distributed 2PC | `LocalStore`, `AuthoritativeStore`, `SyncTransport`, durable outbox replay, operation ledger, and reconciliation are independent boundaries | Implemented |
| 10–17: local mutation + outbox | `StoolapDatabase::transact_local_mutation` runs the application callback and encoded outbox insert in one native transaction; rollback and commit paths are real-engine tested | Implemented |
| 18–29: authoritative state + journal + ledger | `OperationLedger::commit_operation`; PostgreSQL and the reference store commit entity, version, scope sequence, journal event, operation result, and audit record together | Implemented |
| 30–39: client reconciliation + cursor | `ReconciliationStore::reconcile`; Stoolap writes entities/tombstones, applied markers, terminal results, conflicts, and cursor in one transaction, with cursor last | Implemented |
| 40–47: transaction ownership and failures | Adapter methods own transaction lifetime; error, cancellation, and dropped transaction paths cannot expose partial state; network/external work is outside these methods | Implemented |
| 48–63: consistency and isolation | tenant-aware keys, non-zero/version checks, scoped unique constraints, entity locks, exact version compare, and single-transaction final checks | Implemented |
| 64–80: idempotency and concurrency | tenant + operation unique ledger; operation advisory lock before entity lock; sequential and concurrent duplicate tests; exact-one journal/audit assertions | Implemented |
| 81–95: retries, batching, and dependencies | same `OperationId` is retained across transport retry; PostgreSQL retries the complete transaction within a default three-attempt budget for SQLSTATE `40001` or `40P01`, and for `55P03` from the two pre-write advisory locks or the scope sequence upsert after explicit rollback; dependency DAGs are validated before effects | Implemented |
| 96–113: conflicts, tombstones, snapshots, compaction | atomic manual conflict CAS, durable tombstones, repeatable-read PostgreSQL snapshot capture, staged atomic Stoolap install, watermark-bounded journal compaction | Implemented |
| 114–129: migrations, payload versions, and recovery | ordered checksummed migration ledgers; schema readiness gates; operation payload schema version; replayable `Sending`; durable retry deadline/attempt; persistent snapshot progress | Implemented |
| 130–145: durability and adapter conformance | explicit durability mode and compliance level; real persistent Stoolap restart proof; shared local/authority suites; live PostgreSQL/Neon gate | Implemented; live hosted runs remain environment-gated |
| 146–158: ACK, validation, and transaction duration | ACK means durable authoritative result; response loss reuses ledger result; structural/authorization/CPU work precedes commit; CAS-sensitive checks remain inside commit | Implemented |
| 159–165: database patterns and health | parameterized SQL, constraints, `FOR UPDATE`, advisory locking, repeatable-read snapshots, no-op write/read transaction diagnostics, explicit rollback, and migration-aware readiness | Implemented |
| 166–171: observability and repair | transaction commit/rollback/failure/dedup counters; payload-free tracing categories; inspection remains read-only; compaction cannot delete ledger/audit evidence | Implemented |
| 172–177: production checklist and final rules | capability declarations, shared contracts, real-engine rollback/restart tests, policy gates, and CI live-database branches | Implemented within the sync-core scope described above |

## Concurrency and invariant backstops

- `CommitOperation::has_valid_version_transition` requires creation at version 1 and every later
  mutation to advance exactly one. Both built-in authoritative stores reject invalid transitions
  before mutation, and the public contract verifies that rejection leaves no entity, ledger,
  journal, or audit residue.
- PostgreSQL obtains an advisory lock for `(tenant, operation_id)` before the entity advisory lock.
  The fixed operation-then-entity order serializes malformed replays and absent-row creation races
  without a lock-order cycle.
- PostgreSQL checks the emergency and maintenance write fence after the duplicate lookup and
  before the Tx B commit hook. The lock stays held through transaction end, so a maintenance
  transition waits for admitted writes. Registered device bindings are also held through Tx B, so revocation cannot race an
  admitted write. Blocked writes leave the original operation identity
  available for retry after release. The live `postgres_feed` suite verifies both direct and
  caller-owned Tx B paths. [Part 24 completion report](operational-control-plane-admin-api-completion.md#postgresql-maintenance-policy-and-recovery-dispatch)
- The PostgreSQL primary/unique keys independently enforce tenant-scoped entity identity,
  operation identity, journal sequence, audit operation identity, and snapshot page identity.
- The shared authoritative contract runs two calls with one fresh operation concurrently and
  requires exactly one `Applied` plus one identical `Duplicate`. It separately races two fresh
  operations creating one entity and requires one `Applied`, one `VersionChanged`, and no loser
  ledger/journal/audit state.
- Stoolap conflict resolution uses a compare-and-set update (`resolved = 0`) and rejects a missing
  or already resolved record.

Tenant access transitions hold the authority write fence exclusively and advance its
row version. Canonical Tx B and job claim transactions hold the shared fence through
commit. Database triggers fence blocked tenant ledger inserts and new leases, while
committed operation replays retain their original results.

Migration 75 reserves the deterministic OperationId for reviewed domain erasure before
approval. The normal Tx B gate checks the approved stage, exact command digest,
entity version, current classification, exact job causation and live worker lease while retaining the
tenant governance lock. The completion receipt commits with the domain mutation,
journal, ledger and audit evidence in the same transaction. Existing duplicate
ledger replay precedes the new authorization gate, so later hold and lease changes
do not erase an already committed result. `postgres_jobs` exercises unapproved,
unclaimed, changed-payload, committed and duplicate attempts. External provider
dispatch and receipt transactions grant no Tx A, Tx B or Tx C cursor authority. The reviewed command-envelope builder checks the exact payload digest and binds the job causation; active-job recovery verifies the committed receipt without applying the command again. A local logical PostgreSQL backup and restore matched the journal, operation ledger, audit log, jobs and reviewed governance evidence row digests. Production PITR remains an environment gate.

## Failure and recovery evidence

The Stoolap-to-PostgreSQL HTTP suite exercises an interrupted exchange after
Tx B. It checks retry across a local reopen, one authoritative journal event,
and the acknowledged result and cursor after Tx C and a second reopen.

The reusable/reference suite and built-in adapter tests cover:

- every authoritative failpoint before/after entity, journal, ledger, audit, and final commit;
- commit succeeded but response was lost, followed by retry of the same operation ID;
- reconciliation replay of the same authoritative event;
- a Stoolap failure at final cursor conversion after entity/ACK/applied-marker work was staged,
  proving all staged reconciliation work rolls back;
- persistent Stoolap reopen while an outbox item is `Sending`, proving it remains replayable;
- persistent retry attempt/deadline metadata, due-only selection, and reopen before/after release;
- persistent reopen after reconciliation, proving ACK state, applied marker, entity, and cursor
  survive together;
- PostgreSQL mid-transaction failure after entity/sequence work is staged, with live-gate checks
  that entity, operation result, journal, and audit remain absent;
- PostgreSQL typed side-effect intents must be published with their ledger entry in Tx B. The
  live `postgres_jobs` suite verifies commit-hook rollback, duplicate operation replay, and
  rejection of late intent attachment. [Part 23 evidence](background-jobs-durable-workflows-side-effects-completion.md).
- consistent snapshot capture and staged, resumable local snapshot installation;
- version races, concurrent duplicate delivery, cursor regression, invalid cursor completeness,
  dependency cycles, tombstone replay, and safe compaction.

## Operational evidence

`SqlxPostgresBackend::health_check` verifies connectivity, exact migration history, transaction
start, no-op journal/ledger write permission, cursor metadata access, and explicit rollback without
changing domain rows. `StoolapDatabase::health_check` verifies schema history and transaction
access to outbox, applied-event, and cursor tables, then drops the uncommitted probe transaction.

`MetricEvent::ServerTransaction` and `MetricsSnapshot` expose payload-free totals for committed
operations, version-race rollbacks, persistence failures, and dedup hits. Existing client retry,
journal lag, readiness, deadline, overload, and lifecycle metrics cover the surrounding delivery
and recovery path.

## Remaining / Left & Environment Gates

**Repository and application scope.** The shared adapter contracts map to `AEQ-INV-001`,
`AEQ-INV-002`, `AEQ-INV-003`, `AEQ-INV-004`, and storage conformance IDs 1–4.
`aequora-store-sqlite` exercises Tx A reopen and Tx C rollback in
`tx_a_commits_domain_and_outbox_together_and_survives_reopen` and
`tx_c_rolls_back_authoritative_state_outcome_and_cursor_together`.
Application finance and effect integrations must prove their own transaction participation.
The protocol supports per-operation commits, with the following limits.

- A request batch is not advertised as one transaction. Each operation is independently atomic.
  Dependency ordering does not imply group rollback.
- Cross-client/server two-phase commit is not implemented or claimed.
- Savepoints and caller-owned nested database transactions are not exposed through core traits.
- HTTP success is not the source of truth; the operation ledger is.
- Cache, notification, and wall-clock/HLC ordering are never authoritative commit evidence.
- Finance balancing, payment-provider idempotency, and email/webhook/job outboxes must be enforced
  by the application schema and application compliance tests when those features exist.

## Required verification

The ACID implementation is part of the normal release gates:

```text
cargo test --workspace --all-features --offline
cargo run -q -p aequora-dev --locked -- check
cargo xtask check database-neutrality
```

**Environment.** The PostgreSQL suite runs when `AEQUORA_TEST_POSTGRES_URL` is set. The
[hosted Neon qualification job](postgresql-neon-authority-completion.md#hosted-neon-qualification)
explicitly selects the Neon Tx B and Stoolap recovery tests and requires both endpoint URLs.

### November 27, 2026 verification

The authoritative `postgres_live` case passed on a fresh loopback PostgreSQL 18.7 cluster.
The TestKit concurrency fixtures now give distinct operations distinct journal event IDs.
The live test uses separate journals for the shared concurrency contracts and single-commit
snapshot/compaction checks, preserving exact cursor, audit, and journal assertions.

### November 28, 2026 verification

The Stoolap 0.5.1 verification exercised Tx A and Tx C rollback, durable replay, and reopening
an existing 0.4.0 database with the original pending operation and committed domain row.
See the [Part 38 verification record](stoolap-local-persistence-completion.md#completed-verification).

The December 21 continuation retains the normal Tx B path for `run_reviewed_domain_erasure` and requires its exact committed receipt after an ambiguous response. Archive classification changes governance revision only, never a feed or client cursor. Reviewed promotion dispatch and external custody jobs commit durable authorization/attempt evidence before physical effects. A local WAL point-in-time restore preserved the exact ledger, audit and reviewed-work table digests at a named recovery point. Production PITR and physical provider fencing remain environment gates.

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

The PostgreSQL authority transaction, snapshot and compaction fixture passed with the retained-coverage diagnostic. The integrity worker finished in one attempt and recovered its admin receipt. Reviewed task coverage was published per event with source revalidation. The local lost-reply HTTP test reopened the Stoolap outbox for retry and confirmed Tx C recovery. Hosted repetition remains open.

[Evidence and outstanding gates](../plan.md#december-26-runtime-qualification)

## December 27 signed host admission

The signed host reads the reviewed bytes once, checks the exact approval route, rechecks expiry before each publication and uses the existing evidence transaction. Cursor and principal substitution failed before publication. A repeat of each reviewed page preserved the exact row count. The promoted PostgreSQL authority also passed the worker receipt and incident purge fixtures.

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

Exact evidence retrieval and witness publication are outside the authority write transaction. A signature alone cannot delete a retained body. The PostgreSQL provider still checks the live reviewed dispatch and lease in the final transaction, removes exact protected bytes conditionally and commits the administrative receipt with the postcondition evidence. A named post-purge restore point retained the exact receipt digest and no protected body. The later marker was excluded. Independent providers must separately qualify the destructive effect. See [copy evidence](diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The retention host records its own intent, performs a conditional filesystem effect and stores a durable receipt. PostgreSQL reacquires the authority and exact job lease before local removal and commits the SQL purge with its custody evidence. Independent unlinks can survive transaction failure. A retry reconciles that effect under live review. Two real file surfaces passed the SQL job flow. Tx A, Tx B, Tx C, OperationId replay, cursor and outbox contracts retain their existing boundaries. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

The authority verified SQL transaction effects and replay on Neon. The lost-response test through the pooled endpoint passed before and after hosted recovery. The restore returned the exact source purge receipt fields and zero protected bytes. Physical unlink has a separate durable intent and removal record. Lookup replay protects a failed SQL acknowledgement. Snapshot erasure, replica inventories and production rollback need deployment witnesses. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 38](stoolap-local-persistence-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

An independent PostgreSQL read compared applied operations, events, matching version/sequence joins and audit counts after three drained workloads. Each count increased by the acknowledgement count plus one setup write. Aggregate reconciliation in the stress example supplements the existing Tx A/B/C and retry tests. The physical routing exercise and separate witness tests still require coordinated regional verification. See [Part 47](benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

After release runs against a disposable PostgreSQL writer, each of two physical promotions exposed the expected prior durable counts. Applied operations, journal events, audit entries and a version/sequence join all advanced by 961 per new route. This includes one setup write each. The existing application path handled command identity, sync reconciliation and publication. The signed coverage example uses the existing retained-classification transactions. Review occurs before publication. A page can require a rescan after a partial failure. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials). Regional recovery and workload-specific production evidence remain open.

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

Signed journal and snapshot review now carries the writer fence and signed interval into reviewed task publication. Client pacing applies before offers and during drain. Queued retries retain their original identity, and no artificial acknowledgement is created. The physical SQL counts and separate witness trial are recorded in [Part 14](data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks), [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks). Production failover under measured load remains open.

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The capped twelve-client trials in [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) used the real PostgreSQL authority. The independent durable counts in [Part 37](postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) checked applied operations against journal positions, versions and audit counts. The scope’s measured storage timeout still fails a zero-retry profile. The admission cap sits outside the transaction path. Existing operation identity, Tx A/B/C, cursor advancement and outbox handling remain governed by the adapter tests above. After a cold restart, the final trial also reconciled 101,520 distinct operations across twelve devices with a gap-free journal, an exact scope head and matching audit identity. The witness and route trials in [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) exercised the writer boundary on one host. Distributed and hosted acceptance still require the target deployments.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

The [adapter retry contract](postgresql-neon-authority-completion.md#scope-locks-and-load-qualification) covers the sequence write after domain work. The disposable PostgreSQL test observed a full rollback followed by one committed operation, event, audit entry and side-effect intent. Duplicate submission preserved the acknowledgement (AEQ-INV-001). A failed rollback prevents replay under the contention exception. The client gate runs before the exchange. Tx A intent, Tx C cursor advancement and outbox acknowledgement retain their existing boundaries. The [forced timeout](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) disqualifies a run even when replay later drains every offer.
