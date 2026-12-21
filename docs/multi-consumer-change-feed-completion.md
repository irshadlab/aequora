# Part 28 multi-consumer change-feed completion

Detailed design authority remains
[`sys-arch/28-multi-consumer-change-feed-architecture.md`](../sys-arch/28-multi-consumer-change-feed-architecture.md).
This document records implementation locations and verification only.

## Implementation map

- `aequora_protocol::feed` provides stable consumer/group/worker/partition IDs and numeric kinds/versions;
  independent authority-bound cursors; registration and lifecycle; server-controlled tenant filters;
  bounded batches; deterministic projector and dedup contracts; durable-effect-before-ACK; fenced
  leases; ordering/partitioning; lag; floor/epoch recovery; quarantine; reset/rebuild plans; archive
  and batch integrity; minimized external integration events; broker and storage traits; governance
  surfaces; admin/incident views; and `AEQ-INV-FEED001` through `AEQ-INV-FEED009`.
- `aequora_protocol::journal::CompactionInputs` includes the slowest justified `PinJournal` consumer without
  allowing ordinary rebuildable consumers to pin history forever.
- `config/change-feed.ron` is a validated search-consumer example. The facade, CLI, testkit, Guppy
  rule, structural gate, and CI expose and enforce the implementation without selecting PostgreSQL,
  Stoolap, Tokio, or a broker in the core.
- `docs/change-feed-event-contract.md` defines the current visibility and compatibility boundary.
  Side-effect consumers materialize Part 23 jobs; governance/storage adapters register derived copies.
- `aequora_store_postgres::feed_store::PostgresFeedStore` implements `ChangeFeedSource`
  and `ConsumerStore` for internal consumers bound to one authorized tenant and sync scope.
  Migration 0010 persists the registration, independent epoch-bound cursor, lease fence,
  and quarantine records. The source joins operation kind from the ledger and bounds the
  journal prefix by row and byte limits before fetching payloads.
  `transition_status` persists reviewed lifecycle changes and revokes the existing
  lease while preserving the offset.
- `PostgresFeedStore::checkpoint_with` re-reads the claimed journal prefix under a
  repeatable-read snapshot and checks the stored cursor, exact lease, and canonical batch.
  `PostgresFeedProjection::apply` receives the same SQL transaction that writes the offset.
  The lease is checked again against database time before commit. The neutral checkpoint
  method advances filtered-only prefixes. A matching event requires the transaction callback.
- `bootstrap_snapshot` installs a rebuildable projection from a retained snapshot and
  publishes its initial offset in the same SQL transaction. It checks tenant, scope, authority,
  epoch, snapshot cursor, journal floor, and the first retained event in the tail. Snapshot
  projection supports entity-type filters and rejects event-history filters.
- `reset_with_snapshot` accepts a paused or failed consumer and requires an exact
  `AdminCommand::ResetConsumer` target built by `snapshot_reset_target`. The target binds the
  plan, previous cursor, snapshot and optional projection digest to the durable two-person
  approval and execution audit. The SQL replacement, cursor, and migration 0011 recovery
  receipt commit together. Replaying that receipt returns the recorded cursor without running
  the replacement again. The consumer stays paused for explicit resume.
- `begin_staged_rebuild`, `stage_rebuild_page`, and `finish_staged_rebuild` handle reviewed
  rebuilds beyond the atomic snapshot size limits. Migration 0014 stores a single exact
  plan and byte-bounded source-page progress per consumer. Application shadow writes and
  page progress commit together. The projection, cursor and receipt become visible in the
  final transaction. `abort_staged_rebuild` discards the shadow state while retaining the
  previous cursor and leaves the consumer paused. A durable cancellation prevents the same
  plan from restarting through either snapshot rebuild entry point.
- `PostgresFeedStore::stage_rebuild_batch` resumes an exact reviewed plan and processes at most
  16 pages per worker pass. Each page retains its independent transaction and offset check.
  The active projection and cursor stay unchanged until separate verified publication.
- `PostgresFeedStore::prepare_staged_bootstrap` uses migration 0016 to bind an initial
  snapshot-and-tail consumer to one verified snapshot. Registration reserves the consumer ID
  while the installed cursor is unavailable. The consumer cannot claim work, skip history,
  or resume before publication. The reviewed rebuild publishes the shadow projection,
  installed cursor, and receipt together. Cancellation keeps the consumer unavailable.
- `reset_for_replay` uses `PostgresFeedReplayProjection::rewind` to restore the local effect
  baseline at the exact retained boundary in the current epoch. The adapter verifies both
  cursor and applied-through position before committing the rewind and recovery receipt.
  `reset_skip_to_current` is limited to authorized best-effort consumers. A changed journal
  head observed at execution invalidates the review. Entries appended after that observation
  remain available in the tail. Both paths bind approval and replay to the exact boundary.
  Recovery holds the scope floor lock so compaction cannot remove the verified tail before commit.
- PostgreSQL compaction caps its safe boundary at the smallest cursor of an unexpired,
  reviewed `PinJournal` consumer in the scope. Registering a pin and advancing the floor
  serialize on the same scope row. The configured pin age sets a database-time deadline.
  Disabling the consumer releases the pin. If history is lost after expiry, the consumer
  reports `PinnedHistoryLost` and keeps its cursor.
- `PostgresFeedStore::retention_pin_boundary` supplies evidence for an exact renewal review.
  `RetentionPinRenewal::admin_target` binds the tenant, scope, cursor, old expiry, and
  proposed expiry to a two-person admin action. `renew_retention_pin` holds the scope
  floor lock, enforces the configured age with database time, and commits the new expiry
  with a migration 0017 receipt. Exact replay returns the recorded expiry without
  extending it. A cursor below the retained floor cannot be pinned again.
- `PostgresFeedStore::prepare_archive` reads one bounded, unfiltered canonical scope
  prefix for a governed internal consumer. `PreparedFeedArchive::publish` writes a
  content-addressed immutable object through the adapter SDK `ObjectStore` and verifies
  its metadata and bytes. `checkpoint_archive` commits the verified receipt and cursor
  together through the existing checkpoint transaction. Migration 0019 binds the receipt
  to the consumer, epoch and boundary. `read_archived_prefix` verifies the object again,
  including the scope, event digests and original residency policy.
- `PostgresFeedStore::read_next_archived_prefix` reads one verified segment starting at
  the exact caller-supplied boundary. A gap or overlap requires explicit recovery.
  The reader leaves consumer cursors unchanged.
- `PostgresFeedStore::replay_archived_prefix` lets a lagging internal consumer in the
  same scope and authority epoch apply a verified archive prefix. It rechecks the durable
  receipt and the target's lease, applies the target's filters and batch limits, and reads
  up to the hot journal floor. Projection writes and cursor advancement share the ordinary
  checkpoint transaction. The host can resume hot scanning once the consumer reaches the floor.
  `replay_next_archived_prefix` discovers the next candidate receipt for the caller's boundary
  before applying the same replay checks.
- `PostgresFeedStore::require_archive_for_compaction` installs a scope requirement bound
  to its archive consumer and residency policy. Migration 0020 makes ordinary compaction
  preserve protected scopes. `compact_archived_journal` verifies the object outside the
  database transaction, then rechecks the durable receipt, current authority fence, and
  contiguous coverage under the scope floor lock. Published snapshots, leases, retention
  pins, and legal hold still cap deletion.
- `archive_next_prefix` checks the source lease and publishes one bounded immutable
  object before committing its receipt and cursor. `compact_next_archived_prefix`
  chooses the first receipt above the persisted floor and caps deletion at the
  caller's requested position. `replay_next_archived_prefix` stops at the hot
  journal and reports a missing receipt below the floor as a recovery gap.
- `BrokerReceipt::validate` requires a durable receipt for exactly the distinct nonzero
  event IDs sent to the broker. Partial, duplicate, and overinclusive receipts are rejected.
- Migration 0021 and `PostgresFeedStore::checkpoint_broker_outbox` bind a dedicated internal
  consumer to one broker destination. The exact canonical source boundary and its bounded,
  minimized outbound events commit with the checkpoint. Later ordinary checkpoints require
  a matching handoff. `publish_next_broker_outbox` records the attempt before lower-priority
  rows can run and calls the broker outside the database transaction.
- `pending_broker_outbox` exposes the unresolved head for reconciliation.
  `confirm_broker_outbox` stores the exact verified receipt. Ambiguous attempts remain durable,
  block subsequent publications, and are never automatically resent. Exact confirmation
  replay preserves the original receipt.
- Migration 0022 lets `PostgresFeedStore::pending_broker_outbox` expose a prior-epoch
  head for review. `BrokerOutboxRecovery::admin_target` binds the tenant, original cursor,
  destination, manifest and exact receipt to an independently approved admin operation.
  `PostgresFeedStore::recover_broker_outbox` records the receipt and approval digest together
  under the current authority fence. It leaves the consumer cursor unchanged and performs no delivery.
- Migration 0023 adds attempt IDs and durable retry reviews. Hosts implementing
  `FencedBrokerAdapter` call `publish_next_fenced_broker_outbox` and reconcile the exact
  `pending_fenced_broker_attempt`. `BrokerRetryReview::admin_target` binds the provider proof
  and attempt to an independent review. `authorize_fenced_broker_retry` atomically saves the
  proof and arms one retry after the broker permanently fences the original ID with zero
  accepted events. Replacement uses a fresh ID for the same manifest and body. Exact review
  replay, legacy dispatch, and stale confirmations cannot cause delivery or cursor movement.
- Migration 0024 adds `BrokerOutboxDisposition` and
  `PostgresFeedStore::dispose_prior_broker_outbox`. The exact independently approved decision
  binds the historical head, tenant, destination, minimized manifest, reason and evidence.
  The consumer must declare `BestEffort` retention, `SkipWithAudit` failure policy and
  `can_skip_history`. The head must be durably unattempted or match a provider-fenced
  attempt with zero accepted events. The transaction records the review alongside the preserved
  outbox intent and removes that row from pending delivery without advancing the cursor.
  A retry approved before the epoch changed remains inspectable for historical disposition.
- Migration 0025 adds `PostgresFeedStore::attest_feed_epoch_boundary` and
  `continue_feed_epoch` for `ConsumerEpochRecoveryPolicy::ContinueIfMapped`. The attestation
  binds the exact source cursor and registration to a digest of the complete unfiltered scope
  prefix, including the recorded operation kind. Continuation checks the direct authority
  transition, recomputes the proof after restore and verifies the first unread event belongs
  to the active epoch if a tail exists. The cursor keeps its original sequence. Its new epoch,
  old lease revocation, and the idempotent mapping receipt commit together. An eligible worker
  claim performs the same check and records the new lease within that transaction. This path applies
  to projections restored with the feed store that can continue at the proven boundary.
- Migration 0026 versions the proof. New attestations extend a scope-bound rolling digest
  in pages of up to 512 events and 8 MiB of payload, with a single oversized event processed
  in its own page. The total prefix can span any number of pages. PostgreSQL hashes event
  metadata and payloads in the database. `compact_scope_journal` stores the exact rolling
  digest at the new floor in the same transaction as floor advancement and deletion.
  Continuation extends that anchor over the retained suffix and checks the original
  attestation. Ordinary and archive-gated compaction use the same path.
- `apply_projection_checkpoint` extends a version 2 attestation for opted-in consumers
  from genesis, a matching compaction floor, or a proof at the exact previous cursor.
  It hashes the newly checkpointed unfiltered rows and commits the proof with the
  projection and cursor. Version 2 continuation seeds the new epoch at the proved
  boundary. Use `attest_feed_epoch_boundary` to seed an existing retained cursor when
  no incremental proof is available.
- Migration 0027 adds `PostgresFeedStore::register_partitioned` and
  `partition_cursor`. An immutable ordered set of 2–64 per-entity partitions shares
  one authorized tenant and scope. Each member has its own consumer identity, lease,
  checkpoint and optional retention pin. Hot scans, canonical acknowledgements, archive
  replay and snapshot rebuilds use the same entity routing. Scanned offsets include
  events routed to other members. Epoch attestations bind the persisted membership
  and order. Whole-scope archives use a dedicated unpartitioned source.
- Migration 0028 adds `PostgresFeedStore::register_scope_group` and
  `scope_group_cursors`. A group atomically registers 2–64 explicitly bound scope
  members for one authorized tenant. Each member uses the standard lease, scan and
  atomic checkpoint APIs. Cross-scope delivery requires `Unordered` because member
  sequences belong to independent journals.

## Online per-entity partition cutover

Migration 0031 adds reviewed cutover receipts. Migration 0032 adds a durable drain barrier.
`PostgresFeedStore::arm_repartition_drain` verifies the exact approval, attaches the
checkpoint to every source member, and reports the number of workers still behind it. Ordinary
scans stop at that boundary, and checkpoint submission rejects a batch prefetched past it.
`PostgresFeedStore::poll_partition_cutover` arms or observes the drain in one bounded pass and
commits the cutover once all source cursors reach the boundary. The drain applies in the reviewed
authority epoch until the approval expires. At cutover, all old
members must have committed that exact checkpoint in the same authority timeline. The
replacement roster must fit the original concurrency limit and keeps the source filter,
projection version, and delivery policy. The host submits the target from
`PostgresFeedRepartitionPlan::admin_target` as a reviewed `AdminCommand::ResetConsumer`.

`PostgresFeedStore::repartition_at_checkpoint` locks the source members and retention floor.
One transaction creates the replacement cursors at the checkpoint, revokes the old leases,
retires the old consumers, transfers any pins at their earliest existing expiry, moves
eligible quarantine work to the replacement routing, and runs the host's
`PostgresFeedPartitionCutover::transfer` SQL projection hook. The old routing and
receipts remain in history. An exact retry returns the original replacement cursors, and
`PostgresAdminStore::recover_feed_completion` can use the committed receipt after interruption.

The quarantine handoff revalidates each pending record against the retained journal by scope,
epoch, sequence, event ID, payload digest, and source partition. The replacement receives a
pending record. The original records and any terminal decisions stay with the retired members.
An unresolved record at or below the checkpoint, an unavailable journal event, or more than 256
source quarantine records requires separate recovery before cutover.

`postgres_feed` exercises a two-to-three partition cutover with one event above the checkpoint.
It verifies ordinary scan caps, rejection of prefetched acknowledgements, drain progress,
rollback on projection failure, receipt replay, lease revocation, pin deadline preservation,
and quarantine handoff to exactly one replacement member.

### Durable cutover polling

`PostgresFeedStore::schedule_partition_cutover` saves the exact independently reviewed
plan in the transaction that arms the source drain. Migration 44 adds the durable
schedule and due index. `poll_next_scheduled_partition_cutover` reserves one due plan
using database time and row locking, then calls the existing bounded poll. A worker
interruption or failed transfer leaves the plan eligible after its reservation.
Completed and expired plans are excluded. A poll revalidates the approval and
authority fence before committing a cutover.

`postgres_feed` verifies idempotent admission, drain progress, transfer rollback,
interruption of admin execution, successful polling by a reopened store, and admin
completion from the committed cutover receipt. `run_scheduled_partition_cutovers` drives that due queue until the host cadence/shutdown callback stops. The host still supplies cadence, projection callback, worker registration and completion reviewer.

## Ordered PostgreSQL scope projection

Migration 0033 assigns an ordinal to each bound journal insertion in the transaction that
publishes it. PostgreSQL serializes the ordinal allocation per tenant and authority epoch.
The deferred trigger keeps uncommitted events invisible and rolls back the ordinal with Tx B.
Scope sequences and original event identifiers remain intact. Epoch changes require a fresh
reviewed starting point for ordered consumers.

`PostgresFeedStore::register_ordered_scopes` starts a best-effort internal projection at
the current committed heads of two to 64 explicitly selected scopes in one tenant.
`project_ordered_scopes` applies a bounded prefix through `PostgresOrderedScopeProjection`
and commits the ordered position and inspected scope offsets in the same transaction.
`ordered_scope_position` supports restart and ambiguous-reply recovery. A stale position
or any lost scope prefix blocks projection. `register_ordered_scopes_from` accepts a
timeline-bound `OrderedHistoryBoundary` for replay from zero or after an explicitly authorized
position. Migration 0034 preserves the timeline and ordinal of a scope's last compacted
event in the same transaction as the floor advance and deletion. A new consumer can start at
or after that proven ordinal if every event in the remaining scope suffix is numbered in the
requested epoch. An older floor without evidence, or a requested position before the floor,
requires recovery. The per-tenant ordinal still needs deployed throughput qualification.

`postgres_feed` inserts an event in one transaction, commits another scope first, then
checks the observed commit order, projection rollback, successful retry, duplicate suppression,
historical replay from zero and selected positions, rejection before a compaction floor, and
replay from the exact preserved floor after a no-op compaction.

Migration 0035 records the ordered positions of a fully numbered archive segment in the same
transaction as its archive receipt. `PostgresFeedStore::read_ordered_archived_prefix` verifies
the object against that receipt and pairs deleted events with their original ordered positions
and scope sequences. The original archive object format remains readable through the ordinary
archive API. Receipts without complete order evidence fail the ordered read.
`verify_ordered_archive` loads a verified fragment before opening the checkpoint
transaction. `project_ordered_scopes_with_archives` rechecks the receipt and its ordinals
against the database in that transaction. For each scope below its retention floor, the caller
supplies a fragment covering its next unread event. If any fragment ends below its scope's
floor, the merge stops at the earliest such boundary. It respects the journal batch limits
and advances the ordered and per-scope
cursors with the SQL projection in one commit. Missing or mismatched evidence leaves the cursor
unchanged. The consumer can return to ordinary journal reads after reaching all floors.

`PostgresFeedStore::project_ordered_scopes_from_archives` supplies the lookup and checkpoint
in one poll. The host provides trusted scope-to-source bindings, residency policy, object
store, and total object-byte budget. The poll finds the first committed receipt ending after
each lagging scope's offset. It verifies that receipt covers the next unread sequence,
including when the previous poll ended inside the same object. Object reads finish before
the checkpoint transaction, which rechecks the receipt, ordinal evidence, floors, and cursor.
A missing binding, receipt gap, budget exhaustion, or concurrent cursor change leaves the
checkpoint unchanged.

`postgres_feed` uses automatic lookup across two compacted scopes and a live scope. It checks
a missing source binding, a read budget failure, rollback after a projection write, resumed
lookup within an existing object, and the return to live replay. Fragments with incomplete
or uncaptured ordinals, creating a historical consumer below an unproven floor, and deployed
poll scheduling remain open.

### Ordered broker handoff

`PostgresFeedStore::register_ordered_broker_scopes` binds a tenant, authority epoch,
scope set, external visibility policy, and destination to a dedicated cursor.
`checkpoint_ordered_broker_outbox` uses the same bounded journal and archive merge as the SQL
projection. It commits one minimized publication per selected event with the ordered cursor
and native scope offsets. A mapping error rolls back the entire checkpoint and its outbox rows.
An ordinary SQL projection cannot move a broker cursor. Migration 36 adds the route, outbox,
and pending-head index.

`publish_next_ordered_broker_outbox` commits the oldest unresolved position's attempt marker
before calling `BrokerAdapter`. At most one ordered event is in flight per consumer. The broker
must durably accept the exact event before a later position can start.
`pending_ordered_broker_outbox` exposes the head for trusted receipt lookup.
`confirm_ordered_broker_outbox` checks exact acceptance and supports idempotent receipt replay.
The destination must preserve accepted order on its delivery surface. An ambiguous attempt
blocks the stream until positive receipt evidence is available.

For a destination that implements `FencedBrokerAdapter`,
`publish_next_fenced_ordered_broker_outbox` commits a fresh attempt ID before provider I/O.
`pending_fenced_ordered_broker_attempt` exposes the attempt for reconciliation.
`authorize_fenced_ordered_broker_retry` requires independently approved proof of permanent
non-delivery for that exact attempt, under `BrokerRetryReview::ordered_admin_target`.
Migration 37 stores the attempt and review evidence. The retry keeps the original position
and manifest. Exact review replay cannot authorize another send, and stale attempt receipts
cannot resolve the head. Part 24 can recover admin completion from the committed review.

`postgres_feed` exercises mixed archive and journal ordering, rollback after a partial
outbox write, projection and destination isolation, blocked delivery after a lost response,
exact receipt reconciliation before later positions, and reviewed fenced retry with
replacement-attempt confirmation and stale-receipt rejection. The path exercises cursor binding,
durable effects, compacted replay, minimized visibility, and ordered dispatch
(`AEQ-INV-FEED001`, `AEQ-INV-FEED002`, `AEQ-INV-FEED005`, `AEQ-INV-FEED006`,
and `AEQ-INV-FEED007`).

### Reviewed epoch rollover

`PostgresFeedStore::continue_ordered_broker_epoch` uses `OrderedBrokerRollover` to bind
independent approval to the exact source cursor, target epoch, tenant, and destination.
It requires a direct recorded transition with matching final and base sequences,
`ContinueIfMapped` policy, a drained outbox, and each selected scope caught up to the
transition. A gap, a lost replay floor, or an unread old-epoch event blocks rollover.
The review must check pre-promotion checkpoint and destination evidence.

Migration 38 adds epoch-qualified outbox positions and immutable rollover receipts.
The new epoch starts at ordinal zero while retaining native scope offsets and old broker
receipts. Exact review replay returns the initial target without resetting later progress.
`postgres_feed` exercises a real authority transition, rejection of pending publications
and unread old-epoch events, successful reviewed continuation, and reuse of an ordinal
in the new epoch.

`attest_ordered_broker_prefix` captures a bounded digest of the exact source checkpoint,
destination, registration, scope offsets, and event identities and payload digests at the
scope tips. The source must be caught up on all selected scopes. The host captures the
digest after draining writers and retains it outside the database being promoted.

If a tip coincides with its compaction floor, `attest_ordered_broker_prefix_with_archives`
and `continue_ordered_broker_epoch_with_prefix_and_archives` accept a verified fragment
from the source epoch covering that exact event. The transaction rechecks the committed
archive receipt, and the archived tip produces the same digest as the original journal row.
Independent approval binds that digest, and the existing delivery and transition checks
still apply. If the old offset is below the successor floor, verified successor-epoch
fragments must cover every native sequence from the old offset through the floor.
The final archived ordinal must match the committed floor anchor. The rollover preserves
the old native offset so the regular ordered reader can replay that prefix. Missing tip
evidence, archive gaps, or an inconsistent floor block rollover.

`postgres_feed` verifies digest equality before and after compaction, refusal when the
fragment is absent or the digest differs, witnessed rollover below the successor floor,
and replay of the compacted successor event after rollover.

### Prior-epoch broker receipt recovery

After a direct epoch transition, `pending_prior_ordered_broker_outbox` exposes the
oldest unresolved publication and its stored provider attempt ID.
`recover_prior_ordered_broker_outbox` validates independently reviewed positive acceptance
against the original event, manifest, attempt, destination, and both epochs.
Migration 39 records the receipt and its review evidence atomically. This recovery moves
no cursor and performs no broker I/O. A drained route can then use reviewed rollover.
Exact receipt-review replay remains valid after rollover in the same active epoch.

`postgres_feed` covers receipt recovery after an ambiguous send, wrong-attempt rejection,
admin completion recovery after interruption, rollover, and exact replay.

### Audited prior-epoch broker disposition

`PostgresFeedStore::dispose_prior_ordered_broker_outbox` can resolve a historical head
for a best-effort consumer with `SkipWithAudit` and skip permission. Independent review
binds the exact route, epochs, manifest, observed attempt, reason, and provider evidence.
The evidence must show zero acceptance and a permanent fence for the entire publication,
including attempts absent from a restored database. A row whose attempt marker is missing
does not establish non-delivery.

Migration 41 preserves the publication and review, records a terminal disposition without
sending or advancing the cursor, and lets an otherwise eligible route roll over. Part 24
can recover admin completion from the committed disposition. `postgres_feed` covers
policy refusal, required approval, exact replay, and rollover after disposition.

### Quarantine resolution after journal compaction

`PostgresFeedStore::resolve_quarantine_from_rebuild` associates an exact quarantine record
with an approved snapshot rebuild receipt for the same consumer. The rebuilt cursor must cover
the event in its original epoch, and the installed projection digest must match the reviewed
digest. Migration 40 records source epoch evidence on newly verified quarantine writes and
preserves the rebuild receipt link when marking the record `ResolvedByRebuild`.
Recovery leaves the consumer cursor untouched. The terminal record remains available for audit
and partition cutover can proceed past it. Records with unknown epoch or missing rebuild proof
still require intervention. `postgres_feed` compacts the quarantined journal event,
rejects a missing rebuild receipt, and verifies exact retry and an unchanged cursor
(`AEQ-INV-FEED002` and `AEQ-INV-FEED005`).

### Audited disposition for compacted quarantine

`PostgresFeedStore::dispose_compacted_quarantine` lets a best-effort consumer configured
for `SkipWithAudit` and authorized to skip history resolve one already-checkpointed,
compacted record. `QuarantineDisposition` binds independent admin approval to the exact
record, tenant, scope, authority epoch, and reason. Unknown epoch evidence, a changed
record, or a record past the current checkpoint blocks the operation. Migration 42
preserves the original record and review, marks the quarantine `IgnoredWithAudit`,
and records the admin receipt without changing the cursor. Retaining the terminal record
lets reviewed cutovers recognize the disposition.

`postgres_feed` exercises actual compaction, refusal before compaction and without
authorization, changed-record rejection, and recovery from an interruption after commit
(`AEQ-INV-FEED002`, `AEQ-INV-FEED005`, and `AEQ-INV-FEED008`).

### Reviewed repair using an archived quarantine event

`PostgresFeedStore::repair_compacted_quarantine` binds independent approval to the paused
consumer checkpoint, original quarantine, and exact archive boundary. It verifies governed
archive bytes, matches the event identity and digest, checks scope and partition ownership,
and rechecks the durable archive receipt inside the repair transaction.
`PostgresQuarantineRepair` applies the host's local SQL repair using the original event
identity. The host must reconcile any existing effect and preserve newer projection state.

Migration 43 commits the repair receipt with the SQL effect and preserves the original
quarantine record. Partition cutover treats the receipt as terminal, and Part 24 can recover
admin completion without calling the repair again. The repair leaves the cursor unchanged.
`postgres_feed` exercises archive compaction, approval and digest checks, rollback after
a repair write, interrupted admin completion, and exact replay without an object read
(`AEQ-INV-FEED002` and `AEQ-INV-FEED005`).

## Fenced broker gateway and worker

`HttpFencedBrokerGateway` implements the existing `FencedBrokerAdapter`
over a bounded, nonredirecting HTTPS gateway. Publication responses must
echo the exact attempt and acknowledge every event durably. A non-delivery
proof must bind that attempt and a nonempty provider evidence ID.
`run_fenced_ordered_broker_worker` stops on ambiguous delivery without
advancing another position or implicitly retrying. The PostgreSQL feed
regression exercises ambiguous dispatch via the worker. Actual broker-side
permanent fencing, provider credentials and throughput evidence remain
deployment qualification.

## Archive subject coverage

Migration 76 stores complete trusted classification of an exact verified
archive segment. `publish_archived_subject_coverage` uses `ArchiveSubjectClassifier`
on the full bounded object and checks its committed receipt under the tenant
governance lock. `read_archived_subject_coverage` revalidates the archived bytes
and immutable coverage digest. `postgres_feed` verifies classification after
prefix compaction, exact replay, conflicting coverage rejection and corruption
rejection. The coverage permits no cursor advance or retention bypass. Actual
subject policy, physical archive retention and object provider qualification
remain deployment/application work.

### PostgreSQL physical archive objects

The concrete `aequora_store_postgres::object_store::PostgresObjectStore`
implements the existing immutable, bounded `ObjectStore` contract using a
dedicated artifact database and explicit namespace. Its exact bytes/digest
replay, scoped range/list reads and scoped deletion support archive objects
without weakening the consumer checkpoint or retention boundary. The live `postgres_feed` suite publishes the same prepared archive to the
physical adapter and verifies replay after source compaction. External
storage, physical retention authorization and production capacity qualification
remain deployment-specific.

## Remaining / Left & Environment Gates

PostgreSQL admin recovery verifies the original reviewed target using the committed snapshot,
replay, skip, retention pin, cutover, or single-scope broker receipt. The broker recovery path
recognizes reviewed prior-epoch confirmation, fenced retry authorization, and historical
disposition. This uses historical execution evidence, so later cursor movement does not
trigger the subsystem action again.
[Part 24 admin report](operational-control-plane-admin-api-completion.md)

**Repository and adapter integration.** Applications supply trusted authorization, scope bindings,
and SQL projection hooks. Initial atomic snapshot bootstrap is bounded to 2,048 entities
and 16 MiB. Larger initial bootstraps use the same reviewed staged path as rebuilds.
Each page is bounded to 256 rows and 4 MiB, with shadow
storage and atomic pointer publication supplied by the application. Host job scheduling around
the bounded rebuild pass,
pre-numbering ordered replay, multi-tenant groups, deployed scheduling for the durable drain and cutover poll,
recovery of quarantines without verified archive and repair evidence, proven rebuild coverage, or an eligible reviewed disposition, and deployment integration for retention
reviews remain open.
Scopes whose prefix was deleted before a
floor anchor was recorded require reviewed recovery. Version 1 attestations remain readable
with their original retained-prefix limits. Refresh them in the source epoch to use floor
anchors. A missing or mismatched proof requires an existing reviewed recovery path. Broker
hosts provide authorized event minimization, real destination adapters, timeouts, and receipt
lookup. Broker retry requires a destination that can atomically and durably exclude acceptance
before fencing the old ID. Legacy attempted rows can only be confirmed with positive delivery
evidence. Prior-epoch publications without an approved terminal disposition remain durable and
block later publication. Destinations and reviewers must supply exact evidence when a previous
attempt may have reached the broker. The internal archive API requires a host-authorized immutable
object store, retention policy, and residency controls. Host scheduling for archive replay
and compaction remains open. Rollover without a positive receipt or reviewed publication-wide non-delivery evidence remains blocked. An unproven source prefix or changed transition boundary still requires recovery. External delivery uses the minimized
integration-event contract. Recovery can replace state from a verified snapshot in the
current epoch of the same authority.

**Environment.** Verify tenant residency, live partition/recovery, consumer SLOs, and the
10–100-consumer load campaign against the deployed store, replicas, and any brokers. Qualify
broker fencing under delayed requests, partial delivery and lost responses on each deployed
adapter that opts into retries.

## Verification record

The PostgreSQL archive cases exercise the publication pass after an earlier
immutable write, reject a stale lease and a corrupt object, compact one segment
in two bounded steps, and check that missing archive evidence leaves the replay
cursor unchanged.

`verify_pin_renewal` exercises review, exact replay, compaction with the renewed pin, and
refusal after compaction removes required history.

`FeedArchiveSegment::verify` checks actual payload bytes, unique event IDs, complete sequence
coverage, and the expected epoch in addition to the manifest digest.
`archive_requires_canonical_complete_ordered_events` covers tampering and malformed ranges.
`postgres_feed` exercises archive publication through an in-process `ObjectStore` test
double, PostgreSQL receipt visibility, retry of an existing immutable object, replay checks,
residency mismatch, and corrupt-object refusal. The same suite exercises protected compaction
without proof, rejection of corrupt objects, compaction and repeat execution from a verified
prefix, and archive replay after hot-journal deletion. The replay case covers a filtered
prefix, stale leases, cross-scope refusal, projection rollback and return to the hot feed.
The protocol regression
`broker_receipt_requires_exactly_the_published_events` covers duplicate, missing and extra IDs.
The live PostgreSQL broker outbox case uses a test broker and checks canonical enqueue,
refusal of ordinary checkpoints after route adoption, rejected cross-tenant events and
wrong destinations, ambiguous-delivery preservation across reopen, receipt reconciliation,
and release of the next publication in order.
`verify_prior_epoch_recovery` exercises a persisted authority transition, inspection of the
historical head, refusal of direct dispatch and confirmation, independent approval through
`AdminService`, altered-review refusal, and exact replay with the original cursor preserved.
The fenced retry case in `feed_broker_retry_cases.rs` covers provider fencing, approval and exact
replay, prevention of legacy dispatch, rejection of stale and altered receipts, and same-manifest
retry with a fresh attempt ID. It uses an in-process broker with real PostgreSQL persistence.
The historical disposition cases in `feed_broker_disposition_cases.rs` exercise both evidence
paths after a persisted epoch transition. They verify rejection of an uncertain legacy
attempt and a protected consumer, inspection of an approved retry across the transition,
independent approval, exact replay, altered-review refusal,
cursor preservation and retention of the original payload and decision.
The epoch continuation cases in `feed_epoch_mapping_cases.rs` cover a persisted transition,
refusal of a changed prefix, an unattested boundary and an unread old-epoch tail, revocation
of the old lease, successful checkpointing in the new epoch, and an idempotent mapping replay.
The large-prefix case attests 530 events totaling more than 8 MiB, compares the proof
before and after compaction, compacts again, and resumes at the same sequence in the new
epoch. A scope with a missing floor anchor is refused.
The same suite verifies rollback leaves no automatic attestation, matches the
checkpoint-built proof to a full attestation, and extends the proof after continuation.
`feed_partition_cases.rs` verifies atomic group registration, refusal of global
ordering and identity collisions, durable routing after reopen, per-entity order,
partition cursor isolation, and refusal of a forged cross-partition acknowledgement.
`feed_partition_snapshot_cases.rs` verifies that a reviewed snapshot replacement
receives only the entities assigned to its partition.
`feed_scope_group_cases.rs` verifies atomic registration rollback, ordering-policy
refusal, tenant-scoped discovery, durable bindings after reopen, and independent
processing of two scopes with overlapping sequence numbers.

The PostgreSQL CI job runs `postgres_feed_commits_canonical_effect_and_offset_together` with
`AEQUORA_TEST_POSTGRES_FEED_URL` against a dedicated database. It covers tenant and scope
isolation, filtered cursor advancement, SQL byte limits, forged batches, stale leases,
effect/offset rollback, replay, reopen, pause/resume fencing, and retention-floor refusal. The neutral contracts
remain checked against `AEQ-INV-FEED001` through `AEQ-INV-FEED009`.
The same live suite runs snapshot-and-tail bootstrap, rejects a wrong-scope snapshot, and checks
rollback of initial registration and projection writes. It exercises the real admin approval
flow for a rebuild, rejects an altered reviewed plan, and checks projection rollback and
idempotent recovery receipt replay.
The suite also verifies rollback of a replay rewind that reports the wrong baseline,
rejection of a changed skip boundary, exact receipt replay, and compaction before and
after pin expiry.
The staged case verifies a 2,051-entity rebuild across durable pages. It covers reopen and
resume, a failed page, a stale page offset, early publish refusal, rollback when the projection
digest differs from the approved digest, and durable cancellation.

Verified on 2026-08-29 from the combined Part 27/28 working tree:

- 9 focused feed tests and 5 cross-crate contracts passed, including filtered cursor progress,
  durable ACK, duplicate identity, floor/epoch recovery, ordering, cross-tenant visibility, archive,
  governance, retention compaction, invariant registry, and destructive reset authorization;
- workspace all-target/all-feature Clippy passed with warnings denied;
- 429 sandbox-compatible all-feature tests passed with one ignored; the non-socket HTTP and QUIC
  tests passed separately, while their loopback tests remain unavailable under sandbox socket policy;
- rustdoc passed across the workspace with warnings denied;
- the change-feed architecture gate, 22-rule/61-crate Guppy boundary check, all four database-neutral
  profiles, locked standalone fuzz build, formatting, and diff hygiene passed.
