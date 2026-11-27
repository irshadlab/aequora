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

## Remaining / Left & Environment Gates

**Repository and adapter integration.** Applications supply trusted authorization, scope bindings,
and SQL projection hooks. Atomic snapshot work is bounded to 2,048 entities and 16 MiB.
Staged rebuilds for larger snapshots, automatic cursor mapping across epochs, partitioned and
cross-scope delivery, retention-review renewal tooling, broker receipt integration, and archive
storage remain open. Recovery can replace state from a verified snapshot in the
current epoch of the same authority. Archived and external event delivery still use the minimized
integration-event contract.

**Environment.** Verify tenant residency, live partition/recovery, consumer SLOs, and the
10–100-consumer load campaign against the deployed store, replicas, and any brokers.

## Verification record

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
