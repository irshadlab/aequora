# Part 27 security threat model and abuse resistance completion

The detailed authority is
[`sys-arch/27-security-threat-model-abuse-resistance.md`](../sys-arch/27-security-threat-model-abuse-resistance.md).
This file records implementation locations and verification without duplicating that design.

## Implementation map

- `aequora-security` is the runtime-, transport-, provider-, and database-neutral boundary for
  validated authentication evidence, tenant/resource binding, safe security profiles, bounded
  protocol/compression/upload/archive shapes, SSRF-safe resolved egress, replay/payload binding,
  authority rollback, secret redaction/zeroization, side-effect safety, typed events/errors/metrics,
  assets, attacker classes, trust boundaries, and the ten Part 27 invariants.
- `AuthContext::from_validated_security` is the explicit bridge into authoritative sync execution;
  it cannot construct sync identity without the policy-validated active device binding.
  The PostgreSQL admin adapter commits reviewed revocation and advances the binding
  generation. `SqlxPostgresBackend::device_binding_is_active` supplies the host with
  exact active-binding evidence, and Tx B rejects new writes from a revoked registered
  binding. Deployed credential validation and live-session termination remain host
  integration. See [Part 24](operational-control-plane-admin-api-completion.md#postgresql-device-revocation).
- PostgreSQL migration 66 binds reviewed forced rebootstrap to the exact device, scope and active authority timeline; new Tx B commits stay fenced until authenticated installation evidence clears the requirement. Stoolap revision 10 commits historical installation evidence atomically. See [Part 24](operational-control-plane-admin-api-completion.md#reviewed-device-scope-rebootstrap).
- The shared invariant registry contains `AEQ-INV-SEC001` through `AEQ-INV-SEC010`, each with a
  model assertion, property/regression test, adapter contract, and payload-free diagnostic metric.
- `config/security.ron` is a fail-closed Standard example. Enterprise and HighAssurance constructors
  add internal mTLS, signed artifacts, hardware-backed assurance, and two-person destructive approval
  as specified. Profiles are not certifications.
- `docs/security-threat-matrix.md`, `docs/security-runbooks.md`, `docs/security-ownership.md`, and
  `SECURITY.md` maintain the threat register, incident response, review ownership, release checklist,
  and private disclosure path.
- `cargo xtask check security`, the testkit abuse suite, the CLI `security` commands, the
  Guppy dependency rule, and CI keep the architecture enforceable.

Deployment evidence remains deployment-owned for TLS termination, mTLS/workload identity, private
admin networking, DB roles/RLS, KMS and object ACLs, backup/crash-dump protection, SIEM/alert routing,
secret/advisory scanners, DAST, SBOM/provenance, malware scanning, and penetration testing. Core APIs
model and require these controls where applicable without claiming that an arbitrary deployment has
enabled them.

PostgreSQL tenant access controls also fence new canonical writes and job claims.
The host reads current tenant access for authorization and read routing. Deployed
identity policy and live session management remain host integration.

The sync identity bridge rejects verification-only devices. The PostgreSQL registered
identity query combines current binding and tenant suspension checks for authenticated
host credentials. The recovery-enabled Axum router checks authenticated binding generation and tenant status through `SyncBindingAuthorizer` before admitting requests. Deployed credential verification and session enforcement remain open.

## PostgreSQL opaque bearer credentials

Migration 69 adds `opaque_credential_digest`,
`register_opaque_credential`, `revoke_opaque_credential` and
`BoundCredentialVerifier` on `SqlxPostgresBackend`. Only a derived digest
of a host-generated 256-bit opaque token is persisted. Verification checks
database-time expiry, irrevocable revocation, active exact binding and
tenant suspension. `BoundCredentialAdapter` connects the verifier to the
recovery-enabled Axum router, which checks scope membership on exchange, bootstrap and receipt delivery. The live `postgres_feed` suite verifies
credential replay, rejected expiry, revocation and rebinding.
Host secure token issuance, distribution/rotation, external identity
provider integration and production session qualification remain.

## External identity introspection

Migration 73 persists digest-only external provider identity bindings with
monotonic policy generation and exact active device and tenant checks.
`ExternalBoundCredentialVerifier` composes a trusted provider with the
PostgreSQL resolver. `HttpIdentityIntrospector` uses a nonredirecting HTTPS
token introspection endpoint and requires the expected issuer/audience,
subject, provider-authenticated device binding and unexpired token. The
recovery-enabled Axum router uses the same generation-aware admission.
The `postgres_feed` suite verifies external binding publication, revocation, expired assertions and audience mismatch; the HTTP introspection unit tests reject invalid or incomplete claims. Concrete issuer credentials, secure provisioning and real session
qualification remain deployment gates.

## Verification record

Verified on 2026-08-29 from the final working tree:

- focused `aequora-security`, invariant, executor, CLI, and testkit abuse contracts passed;
- strict all-workspace/all-target/all-feature Clippy passed with warnings denied;
- the architecture script, example-policy validation, 21-rule/60-crate Guppy check, and all four
  database-neutrality profiles passed;
- the sandbox-compatible all-feature workspace suite passed 415 tests with one ignored test;
- the HTTP and QUIC suites each passed their non-network test but their loopback test could not open
  a socket under this sandbox (`Operation not permitted`), an environmental limitation rather than
  a security assertion failure; and
- formatting and diff hygiene passed before handoff.

The later PostgreSQL device-revocation batch passed the focused security gate with
the current typed CLI dispatcher and executable example-policy validation. The
local PostgreSQL feed suite verified the registered-device fence, binding generation
checks, and revocation recovery.

## December 27 provider custody and recovery

The custody feature rejects HTTP, embedded credentials, unsafe origins, ambiguous key paths, duplicate credentials, unsafe pins and unexpected versions. The adapter limits connection setup to three seconds, total HTTP time to ten seconds and successful responses to 16 KiB. It disables redirects, redacts credentials, and verifies provider output strictly against pinned Ed25519 keys. `cargo xtask check security` now includes the offline custody contracts. The TLS provider cases remain explicitly enabled environmental checks. Trusted host configuration still owns endpoint selection, egress policy, independent identity and access revocation.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The Linux retention owner uses descriptor-relative no-follow access, owner and link checks, exact byte limits, a nonblocking directory lock and a checksummed effect record. The role has exclusive write access under trusted parents. `aliases_substitutions_and_unknown_copies_block_evidence` exercises links, extra entries and digest substitution. Both service units constrain manager notification to the primary process. Operator-controlled namespaces, authorization pins, deployed ingress and trusted receipt custody remain release gates. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-SEC001).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)
