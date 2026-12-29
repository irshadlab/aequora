# Part 25 diagnostics, forensics, and reproducible incident bundles completion

## Implemented scope

The reusable implementation of
[`sys-arch/25-diagnostics-forensics-reproducible-incident-bundles.md`](../sys-arch/25-diagnostics-forensics-reproducible-incident-bundles.md)
is centered on the runtime-, transport-, archive-, cryptography-provider-, and database-neutral
`aequora-diagnostics` crate.

Delivered contracts include:

- UUIDv7 incident, bundle, and diagnostic-event identities; typed incident classes and bounded
  operation, entity, scope, device, job, and time selectors;
- operation, entity, scope, device, authority, and job forensic views with explicit evidence
  confidence, plus deterministic operation explanation and root-cause confidence;
- a client ring bounded simultaneously by event count, estimated bytes, and age, with typed and
  size-limited details;
- support-minimal, support-standard, forensic, and guarded developer policies with explicit file,
  record, byte, time-window, archive-depth, payload, log, encryption, and signing choices;
- classification-aware sanitization that always redacts secrets and digests restricted/personal
  values unless a stronger policy explicitly permits their inclusion;
- versioned manifests, runtime/build/adapter/protocol/schema/capability inventories, canonical
  timelines, explicit missing sections, sequence/epoch boundaries, retention/legal-hold decisions,
  and temporary incident/bundle registry contracts;
- preflight bundle plans bound by a deterministic plan digest, completeness declarations, a
  canonical BLAKE3 hash inventory, safe relative-path validation, and archive-bomb/link bounds;
- provider-neutral encryption, signing, and signature-verification boundaries that expose key IDs
  but never private-key material;
- isolated metadata/protocol/domain/full-simulation replay contracts, handler/digest mismatch
  reporting, capture-only side-effect intents, production-attachment rejection, and deterministic
  fault-script minimization;
- thin client and tenant-authorized server collection integrations, read-only CLI inspection and
  explanation, and `AEQ-INV-DIAG001` through `AEQ-INV-DIAG009` in the normative registry.

## Executable evidence

The repository contains unit scenarios for three-dimensional ring eviction, secret/PII
sanitization, path traversal and archive bombs, changed-file hash failure, explicit partial
collection, commit-with-lost-response explanation, protection requirements, production replay
rejection, minimization, and retention. The cross-crate test proves tenant authorization and
sanitization at the server boundary.

`cargo xtask check diagnostics` checks the neutral dependency boundary, required
client/server/CLI/testkit surfaces, absence of private-key types, and all nine invariant IDs. CI
runs the structural gate, focused core and integration tests, and read-only CLI capability output.

The final implementation run passed formatting, all eight architecture scripts including the new
Part 25 gate, all four database-neutral composition profiles, workspace all-target/all-feature
check, strict workspace Clippy, the complete all-feature workspace test suite, and rustdoc with
warnings denied. Guppy reported 20 boundary rules across 57 workspace crates. The sandboxed test
run reached the existing HTTP loopback test and was denied permission to bind; the complete suite
was then rerun with local-listener permission and passed.

## Durable protected incident custody

`incident_bundle_work` validates the production `BundlePlan` and binds its
full encoded request, including selectors, policy, sections and boundary.
Independently approved `CreateIncidentBundle` uses the existing reviewed
external governance job and persisted provider-attempt machinery.
`IncidentBundleCustodyReceipt` requires exact incident/bundle IDs, plan digest,
immutable object and encrypted artifact digests, manifest/sanitization proof,
recipient binding, signature requirement, byte bound and expiry. Recovery
revalidates the prior attempted dispatch and exact provider receipt.
Migration 77 adds `aequora_incident_bundle_access`. `read_incident_bundle_custody`
returns completed protected custody metadata to the authenticated original
requestor and audits successful access before expiry. The qualified provider must enforce actual protected collection, storage, read and deletion.
`incident_bundle_purge_work` stages an independently reviewed expiry purge
against the exact original completed custody receipt. The PostgreSQL executor
checks database time, original object identity, receipt digest and current
legal hold fence before dispatch. `IncidentBundlePurgeReceipt` binds verified
physical removal, zero remaining registered copies and deletion evidence.
The diagnostics architecture gate now checks the exact typed CLI route, stable incident command spelling/subcommands, executable CLI read-only explanation and `diagnostic_incident_contracts`. PostgreSQL reuses the existing workspace `aequora-diagnostics` crate to validate the complete plan at the storage boundary; Guppy checks the inward dependency without introducing an external dependency.

The live `postgres_jobs` suite covers lost response, receipt recovery, early
purge rejection, expired access denial, reviewed purge and access authorization, and the local WAL PITR drill preserves access
and receipt records (`AEQ-INV-DIAG001`–`DIAG009`).

## PostgreSQL registry and physical metadata providers

Migration 79 adds `aequora_incident_records`, `aequora_incident_bundle_records`
and `aequora_incident_registry_audit`. `PostgresIncidentRegistry` binds the
neutral `IncidentRegistry` to an authenticated tenant and current database-time
authorization. Incident states advance monotonically; bundle metadata cannot
assert custody independently. Reviewed custody dispatch projects Collecting;
the exact committed custody and purge receipts project Ready and Expired in
the receipt transaction. Historical custody can be reconciled under current
authorization. Registry reads and state changes record actor and record digest.

`PostgresDiagnosticProvider` exposes bounded Journal, Ledger, Audit and Job
metadata for supported explicit selectors. Reads use a repeatable-read,
read-only transaction, restrict the tenant, digest sensitive identifiers and
omit canonical payloads. Journal, ledger and audit honor an optional requested
epoch/sequence boundary. Historical job metadata is refused. The bounded
record-overflow indicator reports at least one omitted row.

`PostgresObjectStore` is a concrete namespaced immutable artifact adapter
with exact digest and byte replay, bounded range and prefix reads, and
namespace-scoped deletion. Hosts install it on an explicitly configured
artifact database and authorize retention through the governing provider.

Local `postgres_jobs` and `postgres_feed` exercise custody projection, denied
unverified terminal metadata, expiry, exact diagnostic selector and boundary
reads, artifact digest replay, range bounds and namespace isolation. A physical
WAL named-point recovery matched the incident, bundle and registry audit row
counts (1, 1, 7) and SHA-256 row digests. These checks extend
`AEQ-INV-DIAG001`–`DIAG009`.

## Authorized protected evidence assembly

`PostgresDiagnosticProvider` additionally exposes the current scope journal
tip and retained floor, current authority role/epoch/fence for a tenant-owned
scope, and the receipt-presence and job state of a tenant-bound integrity scan.
These current-state collectors reject historical boundaries. They return no
payload, scan result body or credential material.

`ServerDiagnosticCollector::prepare_artifact` recomputes the reviewed
`BundlePlan`, matches the exact encoded reviewed custody request, recipient fingerprint,
protection policy and expiry, invokes the application's authorization hook,
collects and sanitizes every requested section, and rejects wrong section IDs,
undeclared sensitivity and truncated evidence. The existing codec's
`encode_artifact_payload` sizes and bounds the versioned Postcard evidence
and protected envelopes before allocation, without assigning a protocol
message ID. The server uses the existing codec RON feature to assemble
`manifest.ron`, `hashes.ron`, and bounded `metadata/evidence.postcard` files
with complete section declarations, exact file digests and verified optional
or required signatures. `protect_bundle` rejects empty ciphertext and signatures
and honors explicitly requested optional signatures. Both inventory and outer
plaintext signatures are checked before publication.

`PreparedDiagnosticArtifact::publish` reauthorizes the export, uses an
immutable tenant/bundle storage key, checks object metadata and verifies
bounded exact range read-back against the prepared ciphertext envelope.
Exact retry uses the same prepared bytes. The returned `ArtifactStorageEvidence` binds the manifest, sanitization,
ciphertext, signature and stored-object digests. The host still binds that
evidence and durable provider receipt to a live reviewed dispatch;
storage publication alone cannot complete admin work or authorize purge.

Executable evidence includes `aequora-server::diagnostics::tests`,
`aequora-codec::tests::artifact_encoding_checks_size_before_serialization_buffer`,
the diagnostic library suite and live `postgres_feed` and `postgres_jobs`, plus
the hosted Neon `postgres_live` qualification of Scope and the physical object adapter
(`AEQ-INV-DIAG001`–`DIAG009`).

## Fenced PostgreSQL custody and guarded removal (migration 80)

`PreparedDiagnosticArtifact::into_incident_artifact` transfers the protected
envelope to the trusted `IncidentArtifactPreparer` boundary.
`PreparedIncidentArtifact::custody_evidence` checks the exact reviewed request,
bounded envelope framing, ciphertext and signature metadata and derives the
object digest and custody evidence. The authenticated assembler remains
responsible for verifying the manifest, sanitization and cryptographic providers.

For a deployment registering the authority database as the incident artifact
surface, `PostgresIncidentCustodyProvider` checks the recorded provider attempt,
current authority, worker lease, approved stage and governance revision before
collection and rechecks them before and after publication. Migration 80 stores
the encrypted object and exact provider receipt in
`aequora_incident_custody_artifacts` in a single transaction. A lost reply
recovers by lookup without re-running collection. The admin receipt verifier
rejects conflicting evidence for the local surface.

`read_fenced_incident_artifact` verifies the original authenticated requestor,
completed receipt, expiry and object digest under the same transaction as the
access audit. A bounded read fails closed on corruption or expiry.

Reviewed local removal requires `IncidentOtherCopiesVerifier` to verify
independently durable physical retention evidence for other registered surfaces,
including applicable backup/key custody. A missing verifier or remaining copies
blocks the effect. The provider clears the local protected bytes and stores
the exact external evidence and purge receipt in
`aequora_incident_custody_purges` atomically, preserving metadata and historical
receipt recovery. This establishes removal from the live SQL surface; physical
backup/WAL or key destruction qualification is a deployment responsibility.
An unrelated provider cannot attest removal of a locally stored object.

The PostgreSQL diagnostic provider adds metadata-only authority-side-effect
Outbox, device-binding Crypto and current Compatibility sections. They use
explicit operation, device and scope selectors, respectively, and reject
historical boundaries. They expose no job payload, public key or fleet record.

Executable evidence includes `postgres_jobs` (real fenced custody, lost-reply
lookup, denied unqualified purge, exact external proof, guarded deletion and
audited read and a governance-revision race between preparation and publication with no committed artifact), `postgres_live` (collector and physical storage checks), and
the diagnostic/server/authority tests (`AEQ-INV-DIAG001`–`DIAG009`).
The local physical WAL named-point restore matches incident custody and purge receipt digests and preserves the purge tombstone. The separately configured artifact database still requires its own qualified
physical fence and receipt implementation.

## Bounded tenant-local evidence collectors

`aequora_diagnostics::local_evidence` supplies `DiagnosticProviderRouter`, `TenantFlightRecorder` and `TenantRuntimeInventory`. Exact section routing rejects missing or mismatched providers and duplicate registrations. The flight recorder collects structured traces and authorized structured errors, sanitizes before retention, limits age and record count, and checks tenant, time, scope and operation selectors. Current runtime inventory is explicitly registered per scope, bounded and validated. These collectors reject unsupported historical boundaries. Library tests cover tenant/scope isolation, log permissions, redaction, truncation and invalid routing. Deployment must supply actual instrumentation and qualified physical custody providers.

## December 22 replay metadata and distributed retention verification

`aequora_diagnostics::local_evidence::TenantReplayEvidence` registers bounded incident reports generated by `replay_in_sandbox`, rejecting production-connected sandboxes, conflicting requests, missing historical boundaries, excess fault count/delay and concurrent replay. It stores only derived plan/outcome consistency and simulated-effect count metadata, bound to the exact request. Collection is lookup-only and enforces tenant, incident, selector, policy and source-boundary equality. The diagnostics library test `replay_evidence_is_isolated_bounded_and_bound_to_exact_incident` covers refusal, exact retrieval, isolated execution, capacity and no replay on collection (`AEQ-INV-DIAG001`–`DIAG009`).

`aequora_authority::governance::IncidentRetentionInventory` requires a complete explicit inventory of registered external storage surfaces with one verifier each. It rejects missing or duplicate registrations, wrong surface, wrong dispatch and remaining copies, and computes a deterministic domain-separated digest of canonical-order positive evidence. `IncidentSurfaceRemovalRequest` and `IncidentSurfaceRemovalEvidence` bind each lookup to the exact reviewed purge and surface. `HttpGovernanceGateway` implements `IncidentOtherCopiesVerifier` and `IncidentSurfaceRemovalVerifier` with private HTTPS endpoints, matching `incident_retention_control_router` and listener-bound `incident_surface_control_router` in Axum. This supports independent backup, archive and key-surface receipt lookups before authority-local removal using the existing migration 80 `with_other_copies_verifier` hook. Axum test `retention_inventory_and_private_lookup_require_all_exact_surfaces` verifies complete coverage, no lookup before authorization, foreign surface refusal, exact response and incomplete evidence refusal. The host must register the actual surface inventory, qualified physical deletion/KMS evidence and independently fenced artifact publication and removal providers.

## External diagnostic collection and separately hosted preparation

`aequora_diagnostics::{RemoteDiagnosticRequest,RemoteDiagnosticResponse}` defines a metadata-only external collector request with exact tenant, incident, selector, section, source boundary and policy binding. Raw payload/audit-value inclusion and unrequested logs fail closed. `HttpDiagnosticGateway` implements `DiagnosticProvider` with bounded HTTPS requests, responses and timeout, no redirects, and validates the returned exact query and sanitized result. `diagnostic_control_router` independently authorizes collection and binds its configured tenant and section inventory, policy ceiling, concurrency and collection timeout. It sanitizes before response and refuses oversized or unrelated evidence. Tests `remote_diagnostic_route_binds_tenant_section_policy_and_sanitizes` and `remote_collector_rejects_unsafe_endpoint_and_unbounded_query_before_network` cover authorization, policy refusal, exact binding and secret redaction.

`RemoteIncidentPreparation` binds a structurally validated protected envelope to the exact reviewed dispatch digest. `incident_preparation_control_router` accepts only `LiveIncidentArtifactPreparer` with a distinct preparation grant. `HttpGovernanceGateway` implements `IncidentArtifactPreparer` for a separately hosted assembler. `PostgresFencedIncidentPreparer` verifies the current durable attempt, governance revision, authority and database-time worker lease before and after collection; the existing `PostgresIncidentCustodyProvider` still independently validates the fence before committing physical authority-local bytes and the durable receipt. The private preparation route cannot confer physical effect authority. Fresh local `postgres_jobs` custody and revision-race fixtures and hosted `neon_fenced_incident_custody_and_purge_are_real` (429.74 s through migration 80) exercise the preparation adapter. Qualified separate physical storage and KMS, actual external telemetry registration and independently fenced external publication/deletion remain deployment-owned (`AEQ-INV-DIAG001`–`DIAG009`).

## Independent verification before physical custody

`aequora_server::diagnostics::IncidentProtectionVerifier` implements `aequora_authority::governance::IncidentArtifactVerifier` using an application-qualified `IncidentBundleDecryptor` and optional `BundleSignatureVerifier`. It verifies the protected envelope and actual recipient-key fingerprint, bounded authenticated plaintext digest, outer signature, exact reviewed `BundlePlan`, archive file inventory and per-file digest, manifest identity and chronology, inner inventory signature, and complete sanitized diagnostic sections. `aequora_codec::decode_artifact_payload` rejects oversized or trailing bytes and `from_ron` reads manifest and inventory metadata. The server fixture verifies valid unsigned/signed bundles, rejects wrong recipient, altered manifest/sanitization digest, missing verifier and changed outer signature. The PostgreSQL `PostgresIncidentCustodyProvider::with_artifact_verifier` hook invokes independent verification before acquiring the final physical-effect transaction, then revalidates the live fence and atomically stores exact bytes/receipt. Existing trusted local preparation callers retain their compatibility path. The live `postgres_jobs` fixture refuses a rejected verification without writing a custody receipt, then confirms exact replay after a successful verification. Deployments must provide an authenticated KMS decryptor, trusted signing-key verifier and physical external effect fences; fixture cryptography provides executable contract evidence (`AEQ-INV-DIAG001`–`DIAG009`).

## Remaining / Left & Environment Gates

**Repository and application integration remaining.** Additional diagnostic
sections, observability indexes, authenticated admin routes, archive
streaming/extraction, separate artifact-provider integration, qualified external retention,
support upload/merge transport, historical handler artifacts and sandbox
stores/providers.

**Deployment gates.** Qualify the configured artifact database, governance
authorization, physical retention and deletion, KMS or recipient encryption,
signing custody, and production telemetry. Collection must stay bounded,
sanitize before publication, audit sensitive access and never attach replay to
production authority, clients or side-effect providers.

Hosted migration 80 verified the authority-local custody and guarded removal
postconditions directly on the disposable database: two completed jobs, two
provider attempts, one artifact record and one purge receipt, with protected
bytes removed from the live SQL surface. The external-copy verifier was a
qualification fixture; production backup, key and other-copy evidence remains
deployment-owned.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

The December 26 hosted rerun was interrupted after endpoint connection refusals and a stalled test. The recovered December 22 disposable database had one protected artifact, one attempt and zero purge receipts before the rerun. The database was removed after the stalled run. The new verification hook has fresh local coverage only. Earlier hosted migration 80 qualification remains historical. Management access again returned `invalid_grant`, blocking hosted PITR.

## December 26 runtime qualification

`PostgresDiagnosticProvider::diagnostics` serves the scope-only Integrity section as `retained-subject-coverage-sample`. A single tenant-bound query checks the first 128 retained events and eight published snapshots per scope against exact payload digests, publication roots and subject digests. The next row marks the sample incomplete. Counters include journal and snapshot gaps and missing roots. A partial sample contributes to `truncated_records`, preventing its acceptance as a complete incident inventory.

The live `postgres_live::authoritative_transaction_snapshot_and_compaction_are_real` case verified scope counters and cross-tenant refusal. `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` passed over HTTP with 129 events (`AEQ-INV-DIAG001`–`009`). Use Part 14 scans for exhaustive review. External service deployment and remote retention qualification remain open.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

The signed [collector registration](axum-server-integration-completion.md#december-27-signed-host-admission) passed the incident-bound collector test again on the promoted server. The [post-purge restore](postgresql-neon-authority-completion.md#december-27-signed-host-admission) preserved custody and purge evidence. Independent provider deletion, other copies and qualified retention remain open.

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The `custody` feature provides [signed provider receipts](../crates/aequora-http/src/custody/retention.rs) for independent storage surfaces. They implement the existing authority inventory contract for AEQ-INV-DIAG001–009.

1. A qualified operator fences its own physical effect and records durable deletion evidence. `SignedSurfaceReceipt::observe` performs a read-only lookup through `IncidentSurfaceRemovalVerifier`. It checks the dispatch, surface, expiry, current lease, zero remaining copies and nonzero evidence digest before signing. It rechecks time after lookup and signing. The signature binds the key ID, observation time, exact removal evidence and canonical dispatch digest, including the token, reviewed revision and original custody identity.
2. `SignedRetentionSurface::publish_once` verifies the statement before issuing an HTTPS PUT to `/v1/retention/incident/{surface_number}/{lowercase_dispatch_digest}` with `If-None-Match: *`. A 201 or 412 requires independent GET readback. The stored winner must verify and match the same underlying evidence. A lost response permits lookup at the same path. A stale attempt cannot substitute another attempt’s proof. Supply writer credentials only to the witness.
3. Give the authority a separate GET-only client per surface. `signed_inventory` rejects a missing or duplicate surface, a reused HTTPS origin, duplicate key IDs or identical key bytes. Pass the returned inventory via `PostgresIncidentCustodyProvider::with_other_copies_verifier`. A quorum or empty response cannot stand in for the full required inventory. SQL retains its own live lease, review and expiry checks before changing custody bytes and recording the purge.

**Observed.** The dual HTTPS test signed two evidence records using real Transit calls. Reissuing unchanged evidence returned the first statement without rewriting its bytes. A second valid signature with a conflicting verification digest failed. Fencing-token replacement, cross-surface substitution, a 16,385-byte body and a missing record all blocked verification. The live test uses a fixture provider for copy counts. It exercises physical receipt files and independent reads. Immutable remote retention, physical blob fencing, backup and key-service deletion still need provider-specific drills. Archived copies must have their own inventory entries and independently operated witnesses. Policy and WAL recovery must remain covered after a restore. See [fixture inputs](testkit-verification-quality-gates-completion.md#december-27-provider-custody-and-recovery).

**Receipt service contract.** The provider grants create-only publication with GET access to a trusted witness process. The authority has read-only access. Each request path ends with the numeric surface ID and 64 lowercase hexadecimal characters of the validated dispatch digest. The provider must implement atomic create-if-absent and durable readback. Keep the full original signed JSON in independently protected custody for the review period. Avoid endpoint aliases. The inventory validates distinct pins and origins. Ownership and administrative independence require additional host evidence.

The verifier checks request identity, key ID, observation time, absence of other copies and the verification digest. Verification uses the existing canonical encoding and the `AEQUORA:INCIDENT-SURFACE-REMOVAL:v1` domain. The two HTTPS origins accepted exclusive creation and denied attempts to overwrite the durable winner. A conflicting, valid provider-signed statement failed even when submitted under the same dispatch. Fenced removal of objects, WAL segments and key copies must still be proven by each real provider before publication.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

`aequora_store_postgres::admin_store::FileIncidentSurface` owns a Linux filesystem copy of an already protected incident artifact. The storage operator provisions a private directory tree at `ROOT/<numeric surface>/<custody operation UUID>`. Use the provider account as owner and set mode 0700 on each directory. Use a stable dedicated local mount with private ancestors, exclusive storage-owner writes, directory locks, atomic rename and durable directory sync. Register every copy in the required `IncidentRetentionInventory` before enabling replication. Route each real backup, archive, replica and key store to its own verifier.

1. Run `replicate` on the owner's blocking executor. It checks the original administrator, receipt, tenant, expiry and byte limit in the existing authority read path. The owner creates the protected file exclusively, verifies its digest and syncs the file and directory. Repeated identical submissions converge. An existing marker permanently closes admission.
2. Only the authenticated effect worker calls `remove_fenced`. Acquire the private slot lock, validate the authority, review, current job, revision and hold under PostgreSQL locks, then hash the actual body. Persist a checksummed intent bound to the surface, exact custody request and dispatch. Recheck the database clock and worker lease before unlink. Sync the directory and rename the intent into the removal receipt. Recheck the lease before returning evidence.
3. Retry an interrupted effect with a reviewed live dispatch for the same target. The locked slot reconciles preparation, unlink and re-attestation. Unknown files, a missing intent and receipt, digest mismatch, links, a forged lease or changed review block the flow. Quarantine torn records for operator investigation. Keep the durable marker across restarts and restores.
4. `IncidentSurfaceRemovalVerifier::verify_surface_removed` runs as a lookup on the Tokio blocking pool. It locks the slot and requires the single exact durable receipt. Use this interface with the existing inventory or the independently signed witness path. Keep destructive calls out of the lookup route. `PostgresIncidentCustodyProvider::with_other_copies_verifier` requires complete coverage before the authority-local effect.

The Linux run registered two copies on separate local filesystem device IDs. The test denied a foreign principal, altered actions, revisions and fences, refused incomplete coverage, retried each provider, checked removal on disk and verified the durable SQL purge. The library exercises crash recovery, contention, corrupted receipts and resurrected files. See [Part 48](testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-DIAG001).

**Remaining and environment gates.** This provider covers the registered directory entry on cooperative, private Linux storage. Erasure of snapshots, media blocks, WAL, backups, open descriptors and provider keys requires independent operator evidence. The storage owner must enforce the closed inventory through restores. A networked storage service needs its own authenticated execution channel, live fence and durable conditional operation. A plain checksum detects damage and relies on trusted ownership. Use the separate signed witness for external publication.



**Effect and lookup wiring.** The storage worker holds the directory lock across review, deletion and reconciliation. Run the destructive step once on each registered surface before dispatching the SQL cleanup. `IncidentRetentionInventory::verify_coverage` gathers fresh per-surface proof. The independent HTTP receipt publication path can wrap this lookup through its existing surface verifier interface. Operator approval must bind the expected mount, custody operation, installed role and complete inventory. Inspect external backups separately.

Hosted custody passed using two separately registered Linux file slots and a private PostgreSQL writer. The recovery reader compared the protected-body count and exact purge and custody fields. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The collector can stage a replacement on the active loopback address. A changed pin rejected admission, then the matching signed grant passed. Normal preflight failed on the occupied port. After drain, the reviewed listener started and the watchdog advanced. The ignored `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` and PostgreSQL `native_job_store_preserves_atomicity_dependencies_and_leases` both passed with disposable databases. Review actual incident scopes, immutable storage and backup retention independently. See [Part 14](data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load) and [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

[SignedRetentionSurface](../crates/aequora-http/src/custody/retention.rs) verifies versioned incident-copy receipts on one registered HTTPS origin. For planned rotation, create the new registration and call `with_previous_witness(old_id, old_pin, cutover_ms, retire_ms)`. Use immutable version-specific IDs. Zero cutover, reversed or empty windows, nil identities, ambiguous pins and repeated schedules are denied. `signed_inventory` rejects reuse of current or draining identifiers and public keys across registered surfaces.

An old signed observation must precede cutover and the verifier must still be inside the drain period. The old issuer cannot publish. `publish_once` retrieves the original by dispatch digest and compares the signed digest before returning verified evidence. A new writer still uses conditional create, independent readback and verification of the returned receipt. Existing object identity, purge time, signature, lease and dispatch fences still apply. Withdrawal of a compromised previous pin must take precedence over retry availability.

**Evidence.** Nine custody tests passed. The planned rollover suite checks strict boundaries and independent inventory pins. Four opt-in tests also ran against three loopback HTTPS listeners with a disposable signing fixture and separate archive and replica directories. The new `retired_writer_reconciles_an_immutable_receipt_without_creating_another` exercise saw GET 404 on an absent prior receipt, PUT 201 from the original registration, two successful reads, PUT 412 on attempted replacement and two more successful reads. The original statement remained authoritative. The inventory suite refused swapped, corrupt, oversized and missing copies. This reconciles witness evidence under AEQ-INV-DIAG001–009. The TLS fixture signs synthetic observations. Provider-enforced deletion, holds, media destruction and independent audit of real replicas remain open. See [Part 15](cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

[SignedRetentionSurface](../crates/aequora-http/src/custody/retention.rs) now supports distinct credentials for creating and checking a signed receipt. Pass GET-only credentials to `new` and pass provider-only credentials per call to `publish_with_writer`. The adapter uses the writer only for conditional PUT. Durable readback, conflict resolution and reconciliation with a retired witness use the registered lookup identity. The existing `publish_once` API retains its shared-identity contract. Use a separate provider ACL for each role.

Requests to the same pinned origin refuse ambiguous, repeated or empty bearer and cookie headers, overrides of the authority, range, conditional request headers, body encoding and framing. The adapter marks bearer and cookie values sensitive and requires cache revalidation with `no-cache, no-store`. A blocked, partial, missing, stale or unverifiable read cannot authorize removal. The lease must still hold after credential refresh. Rollovers continue to bind the exact dispatch, immutable observation digest and receipt key.

`provider_credentials_cannot_substitute_method_preconditions_or_request_ranges` and the opt-in `receipt_writer_is_never_used_for_authority_readback` cover these paths. An isolated TLS endpoint refused a reader PUT with 403, accepted the dedicated conditional writer PUT with 201, returned 200 to the independent reader, refused replacement with 412 and returned the original on subsequent reads. The stored writer identity was refused GET with 403. The two-version and inventory drills in [Part 15](cryptographic-integrity-key-management-e2e-completion.md#tenant-pacing-and-staged-approval-checks) provide complementary checks. The provider must still establish actual object deletion and held-copy policy with independent review. The test ledger stored synthetic receipts (AEQ-INV-DIAG001–009).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

`SignedRetentionSurface::endpoint` in [the HTTP custody adapter](../crates/aequora-http/src/custody/retention.rs) rejects credential-supplied method tunneling, alternate URL and forwarding fields, connection negotiation and proxy credentials. Both the create-only request and the authority’s independent readback use this admission path. Existing lease, dispatch digest, conditional creation and signed readback checks remain mandatory.

**Evidence.** `provider_credentials_cannot_substitute_method_preconditions_or_request_ranges` covers the twelve additional fields. The disposable TLS ledger exercises `two_independent_signed_receipts_gate_external_copy_acceptance`, `retired_writer_reconciles_an_immutable_receipt_without_creating_another` and `receipt_writer_is_never_used_for_authority_readback`. The live collector fixture also checks incident separation and partial diagnostic coverage. Production custodians still owe independent store identities, durable retention policy, physical deletion and audit evidence for `AEQ-INV-DIAG001`–`DIAG009`.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
