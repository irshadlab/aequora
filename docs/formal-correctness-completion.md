# Part 01 formal correctness and deterministic verification

The governing specification is [Part 01](../sys-arch/01-formal-correctness.md).

## Stable contracts and implemented behavior

- `aequora_types::invariants::InvariantId` owns `AEQ-INV-001` through `AEQ-INV-010`.
  The IDs cover authoritative idempotency, Tx A intent, Tx B publication, Tx C cursor safety,
  monotonic versions, authorization, retry preservation, reconciliation, tombstones, and timelines.
- `aequora_testkit::model::Model` models separate client, authority, and network state.
  `explore` checks bounded interleavings, including duplicate delivery and lost responses.
  `FailureTrace::replay` checks the version and initial state digest before replaying the
  trace. The CLI exposes `verify model` and `verify trace`.
- `aequora-client` uses a single-flight reservation checked with Loom. The shared
  `aequora_testkit::contracts` adapter suites check atomic storage behavior outside the model.

## Executable evidence

[`InvariantId::IdempotentAuthority`](../crates/aequora-types/src/invariants/mod.rs#L1318) is `AEQ-INV-001`.
The [reference model](../crates/aequora-testkit/src/model.rs#L806) counts journal effects per committed operation.
The [ambiguous-reply contract](../crates/aequora-testkit/tests/sync_invariants.rs#L1269)
retries the original operation after a lost response. Parts 48 and 50 now cite this ID for
retry safety. `AEQ-INV-003` independently requires complete Tx B publication. The run of `model_based`,
`property_invariants`, `sync_invariants` and `verification_quality_gates` passed all 44 tests.

- `aequora-testkit`: `model_based`, `property_invariants`, `sync_invariants`, and model unit tests.
- `aequora-client`: `loom_single_flight_reservation_never_has_two_owners`.
- Storage conformance IDs 1–4 cover local intent atomicity, authoritative publication atomicity,
  authoritative idempotency, and cursor safety. The common contract is exercised by the
  in-memory reference and official adapters. See the [ACID report](acid-compliance.md) for
  concrete adapter commands and [Part 48](testkit-verification-quality-gates-completion.md)
  for the verification profiles and fault schedules.

## Remaining / Left & Environment Gates

**Repository.** The checked-in explorer and property generators establish bounded evidence.
Additional interleavings and larger campaigns extend coverage under Part 48.

**Environment.** Live PostgreSQL/Neon, real process kills on supported filesystems, and extended
fault campaigns require their target infrastructure and separate execution records.

## Scope locks and load qualification

The [live Tx B contract](postgresql-neon-authority-completion.md#scope-locks-and-load-qualification) holds the scope key past the transaction lock timeout. After replay and duplicate submission, the journal starts at sequence one and SQL counts exactly one operation and one effect. The [negative control](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) also exercises the bounded failure branch. This tests `AEQ-INV-001` under an injected schedule. Exhaustive schedules and regional faults remain beyond the local trial.
