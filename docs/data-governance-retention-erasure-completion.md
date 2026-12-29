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

## Historical subject coverage and reviewed erasure work

Migration 71 records complete, immutable subject membership for a retained
journal event identified by tenant, scope, sequence, event ID and payload
SHA-256, or an exact published snapshot root. The subject set is canonical and
digest-checked. The writer holds the same tenant governance fence as retention.
A held subject matches its historical artifact, and an absent or corrupted
coverage record continues to protect the artifact. Classification cannot be
silently rewritten. Snapshot expiry rechecks the publication root when relying
on classification. Class, matter and still-unclassified export coverage remains
conservative.

Migration 75 stages exact `GovernanceWorkSpec` records and accepts the
independently approved `ExecuteGovernancePlan` into a durable job.
`DomainErasureBinding` derives a stable OperationId and binds a classified
delete or pseudonymization action to the application command digest, expected
entity version, actor, device and scope. The command lineage names the approved job as its direct cause. The normal Tx B preparation checks
current classification, tenant governance revision, absence of holds, approved
operation and current job lease before mutation. The erasure receipt commits
with the ledger, journal, audit and domain effect. Exact OperationId replay
survives later hold or job changes. Domain handler mappings and external
surface discovery remain application-owned.

External retention work uses persisted provider attempts and exact
`ExternalGovernanceReceipt` verification against the approved stage and
required surfaces. The HTTPS `HttpGovernanceGateway` forwards the fenced
dispatch and rejects ambiguous or incomplete evidence. Persisted earlier attempts can be paged for lookup-only reconciliation after a governance change; the gateway has a separate no-effect lookup route. The live PostgreSQL `postgres_feed` and `postgres_jobs` suites cover immutable classification, corrupted-root rejection, staged/unclaimed erasure rejection, exact Tx B completion and durable provider evidence. Actual irreversible
effects require the provider to enforce current physical governance and worker
fences, including delayed requests. External retention providers and historical
classification of all deployed data remain qualification gates.

## Bounded classification discovery and erasure recovery

`SqlxPostgresBackend::scan_journal_classification_gaps` and
`scan_snapshot_classification_gaps` page at most 512 retained events or 128
published snapshots per pass. The last scanned source position advances even
when a page contains only covered artifacts. Gaps expose exact event/payload
digests or snapshot publication-root metadata, including a missing root.
The scans are diagnostic; only the existing trusted complete-classification
publication and root verification paths can establish coverage. Already compacted
artifacts still require verified archive evidence and application classification.
`DomainErasureBinding::mapped_operation` builds the authenticated server command
shape with stable OperationId, expected version, payload digest and reviewed job
causation. `recover_reviewed_domain_erasure` revalidates the immutable Tx B
receipt against ledger and audit under the active job fence. The application
supplies the registered handler and command bytes for each classified action.
`run_reviewed_external_governance` and `poll_reviewed_external_governance_once`
record an initial provider attempt, reconcile uncertain effects through lookup,
and complete only after a verified receipt. The local `postgres_feed` and
`postgres_jobs` suites exercise bounded gaps, mapping mismatch, lost replies and
receipt recovery (`AEQ-INV-GOV001`–`GOV009`). Physical retention providers,
classification of deployed historical/archive data and multi-surface erasure
execution remain open.

## Verified archived classification and domain worker execution

Migration 76 stores exact archive receipt-bound subject coverage in
`aequora_archive_subject_coverage`. `ArchiveSubjectClassifier` receives the
complete verified bounded segment. `publish_archived_subject_coverage` and
`read_archived_subject_coverage` reverify archive bytes, receipt, tenant, scope
and classification digest, including after compaction. Conflicting coverage
and corrupted objects fail. Publication increments the tenant governance
revision without moving a consumer cursor. `DomainErasureApplication` and
`run_reviewed_domain_erasure` compose a registered application mapping with
its normal authenticated command pipeline and verify the Tx B receipt, even
when the command response is lost. Live `postgres_feed` and `postgres_jobs`
exercise these contracts (`AEQ-INV-GOV001`–`GOV009`).

Reviewed incident-bundle expiry purge checks the exact completed custody receipt, database time and the tenant governance hold fence, with positive provider removal evidence required.

`HistoricalJournalClassifier` and `classify_retained_journal_event` now load
only the exact verified and byte-bounded retained artifact, pass it to the
trusted application classifier, and recheck its source in the governance
publication transaction. `poll_reviewed_domain_erasure_once` claims one
dedicated job, invokes the application command worker and finishes only after
the exact Tx B receipt is recovered. The PostgreSQL object adapter supplies
physical storage for bounded immutable artifacts.

### Application handler registration and classification pages

`DomainErasureRouter` registers application-owned mappings and authenticated
executors by exact tenant, scope, entity type and operation kind. Both mapping
and command execution resolve the same route; duplicates and unknown routes
fail. The live `postgres_jobs` erasure polling fixture completes through the
router with the existing exact Tx B receipt and lost-reply recovery.

`classify_retained_journal_page` performs a bounded retained-source scan,
classifies each uncovered verified event and returns a scan position only
after the complete page is processed. Failed passes restart from the prior
position; coverage publication remains immutable and no consumer checkpoint
moves. Live `postgres_feed` checks repeated page classification and conflicting
coverage (`AEQ-INV-GOV001`–`GOV009`).

Migration 80 adds authority-local custody and guarded removal. The existing
hold and governance revision fence serializes publication and deletion.
`IncidentOtherCopiesVerifier` must establish complete evidence for the
other registered storage surfaces before local protected bytes can be
removed. The local provider cannot certify physical backup or key custody.
The owned domain-erasure router and normal runtime handler maintain the
exact Tx B receipt boundary.

### Bounded retained snapshot classification

`HistoricalSnapshotClassifier` and `classify_retained_snapshot` classify all
entities in an explicitly bounded published snapshot, including tombstones,
under a repeatable-read source view. The count and payload-byte bounds are
checked before loading canonical bytes; the publication root is verified
before classification and reverified in the existing governance publication
transaction. Deduplicated subject coverage is published only after the
complete snapshot has been inspected. Exact replay succeeds and a changed
root or invalid bound fails. Live `postgres_feed` covers the snapshot
classifier and conflicting coverage (`AEQ-INV-GOV001`–`GOV009`).

## Typed historical classification dispatch

`aequora_store_postgres::historical_classification` provides `HistoricalJournalEvent`, `HistoricalEntityClassifier` and `HistoricalClassificationRouter` with exact tenant, scope and entity-type routes. `HistoricalJournalClassifier::classify_event` and `HistoricalSnapshotClassifier::classify_in_scope` preserve existing classifier compatibility. Journal coverage publication rechecks operation, entity, version, change kind and payload under the governance transaction; snapshot publication rechecks the verified root and passes its scope to classification. Missing routes fail closed. The `postgres_feed` and `postgres_live` suites exercise typed classification, root-bound snapshot coverage and replay. Both local and hosted Neon `postgres_live` passed (hosted 336.57 s) through migration 80. Actual deployment-specific subject and domain mappings remain application-owned.

## December 22 attendance classification and retained snapshot passes

`SqlxPostgresBackend::classify_retained_snapshot_page` scans bounded published snapshot gaps, requires a verified publication root and publishes complete coverage using the existing snapshot transaction. The scan position returns only after every uncovered snapshot succeeds; earlier immutable coverage can be replayed safely and no consumer cursor changes. The `postgres_live` suite exercises initial classification, repeated page traversal and end of scan. The existing `school_erp` example now registers `AttendanceSubjectClassifier` on the exact tenant, scope and attendance entity type (20). It decodes the canonical `MarkAttendance` schema with no trailing bytes, verifies student/entity identity and non-nil teacher identity, and returns both subjects. Unknown entity types, malformed input, unsupported tombstones and changed bindings fail closed. Its opt-in journal and snapshot commands run one bounded page with an explicit tenant, scope and scan position, separate runtime/migration URLs and explicit `postgres` or `neon` profile. Snapshot passes filter the selected scope before pagination, so other scopes are independent; unknown routes within the selected scope block the pass. The unit and live local and hosted Neon example tests cover the exact schema and both publication paths, including refusal of a changed subject set after coverage commits. The hosted `postgres_live` and school ERP coverage tests passed through migration 80 (324.70 s and 112.28 s). A disposable PostgreSQL logical `pg_dump`/`pg_restore` drill preserved counts and exact SHA-256 row digests for journal subject coverage (5), snapshot subject coverage (5), publication roots (8), applied operations (17), audit rows (17), retained sync events (14), and durable side-effect jobs (15). The restored database was removed. Existing `AEQ-INV-GOV001`–`GOV009` remain governing contracts. Production mappings and historical coverage for other applications require their registered domain handlers.

## Separately hosted incident preparation

The `PostgresFencedIncidentPreparer` validates the exact pending provider attempt and current governance and worker fence before and after preparation. `RemoteIncidentPreparation` binds the encrypted envelope to the dispatch digest, and the HTTPS gateway and private listener independently authorize preparation. The local physical provider continues to recheck the live fence at effect commit. No new database migration or registry identifier is required. The existing custody and revision-race tests exercise the wrapper and preserve the no-artifact/no-receipt condition after a governance revision change (`AEQ-INV-GOV001`–`GOV009`). Separate physical publication and deletion providers require their own qualified atomic fencing.

## Remaining / Left & Environment Gates

**Repository and application remaining.** Concrete business-domain mapping and
field handlers, classification of deployed data, and protected retention
orchestration are still required. **Environment gates.** Qualify archived object
retention, actual subject coverage and provider-side erasure on deployed data.

## Host and adapter responsibilities

Applications own legal durations, classification/subject relations, hold authorization,
pseudonym rules, approvals, and administrative audit declarations. Adapters own bounded idempotent
deletion, checkpoints, reachability checks, archives/objects, key destruction, local restricted
mode, backup reconciliation, and verification. Unknown copies and malicious offline devices cannot
be proven erased; completion covers registered surfaces and honest clients.

Part 15 supplies cryptographic mechanics. Part 23 supplies production durable governance workers.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

## December 26 runtime qualification

[TaskReview](../crates/aequora/examples/support/task_coverage.rs) routes the example’s entity type 10 by tenant and scope. It checks canonical Postcard task identity, priority, status and text bounds, then emits the entity, assignee and reviewed additional principals. Unknown payloads, unsupported deletes, missing roots and ambiguous inventories block publication.

Build the `aequora` example `realworld_server` with `postgres,axum,testkit` and supply `AEQUORA_TASK_RUNTIME_URL` privately. Run one of `--task-preview-journal`, `--task-preview-snapshots`, `--task-publish-journal` or `--task-publish-snapshots` followed by tenant UUID, scope UUID, exclusive cursor and protected inventory path. Begin at sequence `0` or snapshot `start`. A review file contains one row per exact retained payload. The digest is BLAKE3 hex over the original bytes. Review title and notes explicitly and restrict write access to approved reviewers.

```text
task-v1 TENANT_UUID SCOPE_UUID DIGEST no-additional-principals
task-v1 TENANT_UUID SCOPE_UUID DIGEST principals ACTOR_UUID [ACTOR_UUID ...]
```

`SqlxPostgresBackend::preview_journal_subjects` and `preview_snapshot_subjects` evaluate evidence without publishing. Review the counts before publishing the same page. Publication re-evaluates and rechecks each event or root in the existing publication transaction. Retry a failed page at its original position. Only use the returned scan position after success. Rescan from the beginning to find subsequent gaps. Pages cover up to 128 events or eight snapshots with a 2,048-entity and 8 MiB limit per snapshot. Scan positions are independent of sync acknowledgements.

Local PostgreSQL passed `reviewed_task_coverage_previews_then_publishes_exact_subjects` and `task_review_refuses_unknown_text_history_identities_and_trailing_bytes` under `AEQ-INV-GOV001`–`009`. The six-client scope was independently checked against the task generator’s exact synthetic title pattern, allowed states and fixed notes before generating its scoped inventory. All 29,552 digests were distinct. Every one of 231 pages passed preview, publication and immediate zero-gap replay. A scoped SQL count confirmed 29,552 coverage rows. Host schemas, review authority and deployed coverage still require host evidence.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

Publication now requires a signed decision on the [task inventory](../crates/aequora/examples/support/task_coverage.rs). Configure the [host approval settings](cryptographic-integrity-key-management-e2e-completion.md#december-27-signed-host-admission). Previews require only the deployment identity and runtime URL. With the existing tenant, scope, cursor and file arguments, use `--task-request-journal` or `--task-request-snapshots` to rebuild the current page on the runtime endpoint and emit its review request. Have the reviewer compare the text disposition and every additional principal with the text in the source application. After subject review and signature installation, invoke the corresponding `--task-publish-*` mode. Protect the write-capable runtime role separately from preview operators. The signed request binds inventory bytes, page identity and the writer generation. Use the page-scoped instructions below. Preserve the spelling of the cursor and file line endings.

`review_backend` checks authority identity. Publication also checks writer readiness. Each artifact requires time left on the grant before the existing source-bound transaction begins. After expiry, review the remaining gaps and use a new grant. Existing publication remains idempotent per source. The application’s synthetic task generator supplied two pages of 128 distinct payloads. Verified titles and notes used the generator's exact text. Preview held the count constant. A different cursor and substituted text decision were rejected. The first publication and replay produced 128 coverage rows. After physical promotion a second page and replay brought the total to 256. The application owner still supplies production subjects and approves historical text (AEQ-INV-GOV001–009).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The synthetic application reviewed a fresh page of 128 exact tasks from the paced workload. Each payload was checked against the generator's title and note patterns before principal review. The `task-review` signer used an independent sign-only Transit token. `realworld_server --task-publish-journal` moved the coverage count from zero to 128 and replay preserved 128. An operator-supplied change to the original file failed approval. No production records were read. Designate the tenant’s authorized human reviewer, provision the role-specific trust pin, review text and mappings, and reconcile every retained page and snapshot (AEQ-INV-GOV001–009). See [host registration](deployment-topologies-completion.md#december-27-provider-custody-and-recovery).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The Linux storage owner can copy protected incident bytes and execute the exact reviewed expiry purge. The existing legal-hold and scope checks run under live database locks before unlink. Every registered storage slot needs positive evidence. A changed lease or mismatched protected body blocks acceptance. Local tests covered two filesystem identities and post-unlink recovery. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 48](testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-GOV001). Approved business classifications, restore policy, all backup inventories and key destruction evidence remain operator gates.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

Hosted custody passed using two separately registered Linux file slots and a private PostgreSQL writer. The recovery reader compared the protected-body count and exact purge and custody fields. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

[school_erp::classification_tests](../crates/aequora/examples/school_erp.rs) now submits the same serialized attendance entry through both journal and snapshot classification under foreign tenants, foreign scopes and unregistered entity types. It also checks empty, oversized and truncated input. The valid path still resolves the student entity and teacher actor. `attendance_classifies_both_subjects_and_refuses_unknown_history`, `attendance_classification_publishes_real_journal_and_snapshot_coverage` and `attendance_classification_bounded_workload` passed with an explicit local PostgreSQL URL and one test thread. The bounded case used 256 events. This is a synthetic source (AEQ-INV-GOV001–009).

The live disposable `native_job_store_preserves_atomicity_dependencies_and_leases` case exercised reviewed custody, expiry and removal including the registered local file copies. The owner still needs field-level review, purpose and retention approval for actual deployments, signed inventory of all retained copies, independent backup deletion and provider audit. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The [attendance review commands](../crates/aequora/examples/support/attendance_review.rs) use the existing `AttendanceSubjectClassifier` for both journal and snapshot coverage. The canonical attendance row maps the student to its entity and the teacher to a principal. Day and presence are attributes. A tombstone, payload with trailing bytes, wrong entity type, missing identity or unrecognized mapping fails the whole preview. An owner must check the actual schema, off-record references and retention obligations before deployment (AEQ-INV-GOV001–009).

**Migration for operators.** The existing `--classify-attendance-journal` and `--classify-attendance-snapshots` commands now require detached approval. The classifier opens an initialized runtime database. Provision schema and identity separately. Supply `AEQUORA_APPROVED_AUTHORITY` and either a service-manager `runtime-url` credential or `AEQUORA_SCHOOL_RUNTIME_DATABASE_URL`. The previous school migration URL and profile are no longer command inputs. The runtime role must be allowed to preview and publish coverage.

1. Build `school_erp` with `postgres,stoolap,testkit`. Run `school_erp --preview-attendance-journal TENANT SCOPE 0` or `school_erp --preview-attendance-snapshots TENANT SCOPE start`. Save stdout exactly in a private file. The scan cursor is on stderr. A page checks up to 128 journal entries or eight snapshots. Snapshot preview verifies the publication root with limits of 2,048 entities and 8 MiB per snapshot. Inspect the mapping and review the referenced immutable sources independently. Treat identifiers and payload digests as sensitive metadata.
2. Set `AEQUORA_APPROVED_FROM_MS` and `AEQUORA_APPROVED_UNTIL_MS` to reviewed Unix millisecond times within one day. Use the same arguments with `--request-attendance-journal` or `--request-attendance-snapshots`. The worker rebuilds the inventory in scan order. The signed input binds the mapping version, tenant, scope, source, starting cursor, writer instance, epoch and fence token plus each event sequence, event ID and payload hash or each snapshot ID and publication root. Empty pages print their cursor on preview and refuse signing.
3. Give the independent operator the inventory and request. Require the trusted route from the deployment register, including the authority prefix. Verify and sign under the dedicated `attendance-review` role described in [Part 15](cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials). The host uses `AEQUORA_APPROVER_KEY_FILE` for a separately provisioned 32-byte public pin and `AEQUORA_APPROVAL_FILE` for the 64-byte detached signature.
4. Run the corresponding classify command with identical arguments and times. It preflights the page again, verifies the signature, rechecks database state and readiness, and requires write authorization before publication. The app checks the grant before each record. The approved coverage transaction locks the reviewed serving primary with the existing writer fence, checks the signed interval against PostgreSQL wall time, repeats the immutable source checks and checks time again immediately before commit. Failed admission rolls the transaction back. Earlier records can commit if a later record fails. Rescan from the same position, review the remaining gaps, and use a fresh signature when the page changes. Only advance the operator's scan position after successful output. No application sync cursor changes here.

**Publication fence.** [CoverageAdmission](../crates/aequora-store-postgres/src/historical_classification.rs) carries the verified host interval and authority write context to `classify_retained_journal_event_under_approval` and `classify_retained_snapshot_under_approval`. The server obtains the primary's shared row lock before the tenant lock. It holds the writer stable through commit. The end time is exclusive. These fields alone grant no mapping rights. Keep the pinned review and mapping checks in the host. A partial page issues no final cursor. The application owns persisted scan position.

**Executable evidence.** `approval_evidence_changes_with_route_source_identity_or_payload` checks cursor context, sequence, event ID, payload digest, empty-page and snapshot substitutions. Both live PostgreSQL example tests passed against an initialized disposable authority. The journal and snapshot paths refused a changed writer instance, an expired interval and an interval in the future. Both gaps remained available immediately afterward. A disposable attendance commit and snapshot each showed one gap. Wrong pin, writer, expired window, cursor substitution and cross-source approval failed. Exact signed pages published both surfaces. Empty-page retries refused publication. After two more isolated application tests and a further Transit-signed journal publication, the synthetic database held 259 journal and four snapshot coverage rows. These totals include separate fixture tenants. Real mapping approval is still the owner's decision.

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

[TaskReview](../crates/aequora/examples/support/task_coverage.rs) now applies the attendance writer and approval-window checks to reviewed tasks. Exact payload decisions for titles, notes and principals still require the mapping owner. Preview and request require the configured authority and existing PostgreSQL runtime. Legacy approvals use a different route. Generate a fresh request before publishing.

1. Run the task preview with the previously reviewed tenant, scope and original inventory file. Use position `0` for the journal or `start` for snapshots. Supply a canonical decimal sequence or lowercase snapshot UUID when continuing. Preview emits the reviewed source lines and `source_digest` to stderr. Protect those identifiers as review data.
2. Independently compare the retained sources and reviewed text inventory. The journal page hashes lines of the form `event SEQUENCE EVENT_ID PAYLOAD_SHA256`. The snapshot page uses `snapshot SNAPSHOT_ID PUBLICATION_ROOT`. Each line ends in LF. The BLAKE3 digest covers the full ordered, uncovered page. Scope, event and root changes require a fresh review.
3. Use the same position and file with `--task-request-journal` or `--task-request-snapshots`. On the independent reviewer host, compare the expected `AUTHORITY/--task-publish-SOURCE/TENANT/SCOPE/CURSOR/INSTANCE/EPOCH/FENCE/SOURCE_DIGEST` route, the actual application schema, reviewer role and interval. Verify the inventory separately. Apply the detached signature only to the corresponding reviewed file.
4. The publish command verifies the signature, admits a ready writer and checks the grant before each operation. The retained journal and snapshot methods use `CoverageAdmission` under the writer lock and database clock. An expired or changed page needs fresh review. A failed tail permits earlier source transactions to have committed. Re-preview the original position before advancing. No sync cursor or user operation ID changes.

`task_authorization_follows_one_page_and_writer_generation` varies page contents, writer and cursor. The live disposable PostgreSQL test `reviewed_task_coverage_previews_then_publishes_exact_subjects` passed. It checks the classification adapter and subject inventory. The page authorization checks have separate example tests (AEQ-INV-GOV001–009). The two example domains use synthetic identities. Business owners must review actual fields, free text, historical schemas, appropriate actors, legal purpose and complete coverage before approving a customer inventory. See [Part 15](cryptographic-integrity-key-management-e2e-completion.md#tenant-pacing-and-staged-approval-checks) and [Part 48](testkit-verification-quality-gates-completion.md#tenant-pacing-and-staged-approval-checks).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

The disposable PostgreSQL tests `reviewed_task_coverage_previews_then_publishes_exact_subjects` and `attendance_classification_publishes_real_journal_and_snapshot_coverage` exercised two example models. Each ran against its own generated database. Reviewers can use the [managed policy format](deployment-topologies-completion.md#managed-credentials-and-bounded-load) to bind a page request to its independently reviewed input. Receipt verification for an external incident copy uses [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#managed-credentials-and-bounded-load).

**Owner gate.** For each deployed application, the authorized owner must associate the tenant, scope, schema version, journal and snapshot boundaries, reviewed subject mappings, legal holds and exact page route with an approval under its pinned role. Unreviewed records and external deletion without verified evidence remain blocked. The example inventories only exercise the repository path for `AEQ-INV-GOV001`–`GOV009`.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## ARM64 host qualification

[ARM64 host checks](deployment-topologies-completion.md#arm64-host-qualification) used three independent disposable PostgreSQL databases. The local build included the `postgres` feature. The target ran these exact tests with configured test URLs, with one passing test required from each invocation.

- `attendance_classification_publishes_real_journal_and_snapshot_coverage` checks the teacher and student mapping across both surfaces and rejects unclassified input. [School application](../crates/aequora/examples/school_erp.rs)
- `attendance_classification_bounded_workload` exercises 256 authority commits, 256 journal classifications and a verified snapshot on the host.
- `reviewed_task_coverage_previews_then_publishes_exact_subjects` exercises preview and publication under the task classifier. [Task reviewer](../crates/aequora/examples/support/task_coverage.rs)

For AEQ-INV-GOV001–009, production still requires owners to reconcile deployed schema versions, free-text subjects, identity history and deletions against the actual inventory. Customer erasure execution requires approved mappings, a governed target and provider receipts.
