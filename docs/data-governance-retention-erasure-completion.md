# Part 14 Data Governance, Retention, Legal Hold, and Erasure Completion

Governing specification is [Part 14](../sys-arch/14-data-governance-retention-erasure.md).

Part 14 is implemented at Aequora's database-neutral reusable boundary. Core plans and verifies
lifecycle transitions; applications choose legal policy and adapters execute destructive work.

## Repository guarantees

| Requirement | Evidence |
|---|---|
| Policy | Non-zero retention classes/versions, minimum/maximum windows, explicit deletion modes, legal-hold eligibility, and archive-before-delete rules validate fail closed. |
| Holds | `LegalHold` has tenant, selector, reason, actor, time, and immutable active/released metadata; active holds block normal purge. |
| Subject discovery | `DataSubjectResolver` and bounded `DataSubjectGraph` classify owned, referenced, shared, derived, and audit-only records without inferring ownership from foreign keys. |
| Erasure | Integrity-bound `ErasurePlan` records subject, policy, correlation, deterministic actions, irreversible boundaries, and explicit blockers. Required/shared evidence is minimized or retained rather than silently deleted. |
| Sync safety | Tombstone evaluation requires active clients beyond deletion, bootstrap-safe `JournalFloor`, no hold, and a retained identity guard. Retired clients below the floor must rebootstrap. |
| Ledger safety | `OperationLedgerPolicy` rejects retry horizons shorter than legitimate offline retry and exposes an ancient-operation cutoff. |
| Governed copies | Snapshots, blobs, exports, replay/import/repair artifacts, archives, and backups use opaque copy references bound to registered storage surfaces. |
| Offboarding/restore | Tenant lifecycle removes writes before purge; restore cannot serve until holds and all required erasures/revocations are reconciled. |
| Client purge | Stable `PurgeDirective`/`PurgeAck` model idempotent cleanup; failed sensitive purge has a restricted state. |
| Stores | Registry, capability, adapter, and verification contracts require every configured required surface to verify before completion. |
| Operations | Purge plans distinguish dry-run, approval, separation of duties, required surfaces, irreversible action digest, and a non-nil canonical administrative audit identity. CLI verification is read-only. |
| Observability | Payload-free governance counters and tracing cover candidates, purges, holds, blocked erasure/restore, partial completion, and verification without subject or storage identifiers. |
| Invariants/tests | `AEQ-INV-GOV001`–`GOV009`, properties, legal-hold/restore tests, partial-surface failure, offboarding fencing, and watermark tests run in CI. |

## PostgreSQL tenant-wide legal holds

Migration 60 and the [Part 24 admin executor](operational-control-plane-admin-api-completion.md#postgresql-tenant-wide-legal-holds)
persist tenant-wide hold creation, independently approved release and exact
historical receipts. A shared tenant fence prevents journal compaction and logical
snapshot expiry while any hold is active. `postgres_feed` exercises overlapping
holds, tenant isolation, interrupted create/release and retention enforcement.
Migration 62 extends retention enforcement to exact entity and ingestion
time-range selectors. Legacy events without ingestion time remain protected,
and time-range holds preserve snapshots conservatively. Migration 63 provides
a bounded, expiring audit metadata export with restricted audited access.
Migration 64 adds independently approved removal of an expired export copy,
subject to the same tenant and selector hold fence. Its digest and completion
receipt survive logical removal. Migration 68 persists exact subject, data-class and legal-matter selectors under
the same tenant governance revision and reviewed release contract. Their
canonical selector payload is checked against the original action receipt,
including after interrupted execution. Without complete application
classification, each selector conservatively retains all potentially affected
tenant journal prefixes, snapshots and audit-export copies. The live
`postgres_feed` suite verifies creation, exact release and interruption
recovery, hold-aware compaction and expiry, and the full bounded custom
selector text range. Precise subject/classification and legal-matter
membership, domain erasure, registered external surfaces and physical deletion
remain open.

## Versioned subject classification and erasure planning

PostgreSQL migration 70 implements `SqlxPostgresBackend::publish_subject_classification`
and `subject_classification`. A trusted classifier submits an explicit
`SubjectClassification` graph with a monotonic generation. The tenant/subject
head and immutable graph history bind the exact canonical bytes and digest.
Changed replay, stale generations, missing or corrupt evidence fail closed; a
different tenant cannot read the subject graph. This records application-owned
classification without inferring ownership from foreign keys. Historical
journal, snapshot and export classification completeness still needs verified
coverage before narrowing the conservative migration 68 retention fences.

`ErasurePlan::from_subject_graph` requires an exact `SubjectErasureRequest`
and one decision per classified object. Deterministic action IDs bind the
request, policy, classification generation, object and action. Shared and
referenced objects cannot be hard-deleted by the planner, and field
pseudonymization must use classified fields. Required domain effects still
need reviewed application commands through Tx B and surface-specific
verification. The `postgres_feed` suite verifies monotonic classification
and isolation; `governance_contracts` verifies complete decisions,
deterministic planning and shared-data protection under
`AEQ-INV-GOV001`–`AEQ-INV-GOV009`.

## External retention verification

`GovernanceRegistry` now preserves the existing surface on duplicate
registration and checks governed-copy kind against the declared data class.
`PurgeVerificationReport::state_for_approved_plan` checks the exact approved
purge identity and inclusion of all registered required surfaces before
evaluating completion. Duplicate receipts, unregistered surfaces and empty
required coverage cannot establish completion. `governance_contracts`
exercises these cases. Physical external retention adapters and independent
provider evidence remain open.

## Host and adapter responsibilities

Applications own legal durations, classification/subject relations, hold authorization,
pseudonym rules, approvals, and administrative audit declarations. Adapters own bounded idempotent
deletion, checkpoints, reachability checks, archives/objects, key destruction, local restricted
mode, backup reconciliation, and verification. Unknown copies and malicious offline devices cannot
be proven erased; completion covers registered surfaces and honest clients.

Part 15 supplies cryptographic mechanics. Part 23 supplies production durable governance workers.
