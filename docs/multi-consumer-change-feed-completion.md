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

## Remaining / Left & Environment Gates

**Repository and adapter integration.** Applications supply trusted authorization, scope bindings,
and SQL projection hooks. The PostgreSQL slice supports same-scope internal delivery from a
retained, epoch-bound start or an explicitly authorized current head. Snapshot bootstrap,
durable reset and rebuild, cursor mapping across epochs, partitioned and cross-scope delivery,
retention pins, broker receipt integration, and archive storage remain open. The adapter stops
at a retention or epoch boundary and requires reviewed recovery. Archived and external event
delivery still use the minimized integration-event contract.

**Environment.** Verify tenant residency, live partition/recovery, consumer SLOs, and the
10–100-consumer load campaign against the deployed store, replicas, and any brokers.

## Verification record

The PostgreSQL CI job runs `postgres_feed_commits_canonical_effect_and_offset_together` with
`AEQUORA_TEST_POSTGRES_FEED_URL` against a dedicated database. It covers tenant and scope
isolation, filtered cursor advancement, SQL byte limits, forged batches, stale leases,
effect/offset rollback, replay, reopen, pause/resume fencing, and retention-floor refusal. The neutral contracts
remain checked against `AEQ-INV-FEED001` through `AEQ-INV-FEED009`.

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
