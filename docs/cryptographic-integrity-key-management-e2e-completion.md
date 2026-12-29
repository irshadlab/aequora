# Part 15 Cryptographic Integrity, Key Management, and Protected Payload Completion

Governing specification is [Part 15](../sys-arch/15-cryptographic-integrity-key-management-e2e.md).

Part 15 is implemented at Aequora's database-neutral reusable boundary. The framework owns
canonical cryptographic composition and verification; deployments own credentials, authorization,
provider custody, platform secure storage, and recovery operations.

## Repository guarantees

| Requirement | Evidence |
|---|---|
| Layer separation | Transport TLS remains outside aequora_security::crypto; typed digest, signature, artifact trust, application-level encryption, and opaque E2E contracts are separate APIs. |
| Canonical hashing | Length-framed BLAKE3 domain separation and non-interchangeable digest newtypes cover snapshots, operations, audit checkpoints, blobs, artifacts, registries, ciphertext, and plaintext. |
| Artifact authenticity | SignedArtifactManifest, SignedCheckpoint, TrustContext, and fail-closed verification bind artifact type, format, policy, tenant, content digest, purpose, key, and signing time. |
| Signing providers | KeyProvider separates private-key custody from public metadata. Ed25519 secrets are non-serializable, redacted, and zeroized. The in-memory provider is explicitly test/development-only. |
| Purpose separation | Signing and encryption purposes are disjoint; provider calls reject purpose substitution and inactive keys. |
| Registry and rotation | Root-signed complete KeyRegistryManifest generations reject rollback, duplicates, invalid lifecycle metadata, and multiple active keys per tenant/purpose. Immutable key IDs and verification-only/history rules preserve old artifacts. |
| Revocation | New use requires Active; verification evaluates signature time against validity, revocation, and known compromise metadata. Destroyed keys never verify or decrypt. |
| Device operations | Canonical signed-operation input includes retry-stable semantic fields and excludes volatile trace metadata. Device registry, device/session binding hooks, key validity, signature checks, and operation digest support ledger immutability. Authentication and authorization remain mandatory host steps. |
| Tenant encryption | XChaCha20-Poly1305 uses a fresh OS-generated 192-bit nonce and canonical AAD binding tenant, purpose, resource, field, and schema. Ciphertext and optional plaintext digests remain distinct. |
| Exports and archives | Argon2id derives one-time export keys from non-empty passphrases and random salts. Snapshot, export, replay, and audit archive purposes are distinct and reuse the envelope API. |
| E2E boundary | ProtectedDomainPolicy rejects client-managed opaque payloads whenever validation, merge, search, scoping, analytics, or content authorization needs plaintext. Key epochs and envelope structure are explicit; group ratchets remain application protocols. |
| Governance | KeyReferenceIndex, KeyDestructionEvidence, KeyDestructionRequest, and CryptoKeyStore prevent a false erasure claim while usable backup/recovery copies or plaintext caches remain. Required ciphertext blocks ordinary cleanup; explicit authorized erasure is separately classified. |
| Audit/replay | Secret-free lifecycle events expose key ID, purpose, status event, time, and authorization digest for canonical audit declarations. Artifact and operation envelopes serialize only public metadata/signatures/ciphertext, never private keys or DEKs. |
| Policy/configuration | Versioned digest/signature/encryption allowlists and required/preferred/disabled policy are part of AequoraConfig. Required capability checks reject silent snapshot/device-signature downgrade. |
| Provider composition | AequoraCrypto::builder() validates policy and required signer availability while KMS/HSM/platform implementations remain optional adapters. |
| Observability | Payload-free counters cover artifact verification, signature/decrypt failures, rotation, revocation, policy rejection, and highest accepted registry generation without key-ID labels. |
| Operations | aequora-dev crypto policy shows the safe default; crypto registry-verify verifies a root-and-registry RON bundle without exposing secrets. |
| Invariants/tests | AEQ-INV-CRYPTO001 through CRYPTO009, deterministic vectors, property tests, tamper/cross-tenant/rotation/revocation/key-loss tests, a testkit contract, and a fuzz decoder are in CI. |

## Exact constructions

Canonical values use postcard. Every digest starts with AEQUORA:DOMAIN-DIGEST:v1, followed by
little-endian lengths and the explicit versioned domain string and bytes. Artifact signatures cover
the canonical unsigned manifest under AEQUORA:SIGNED-ARTIFACT-MANIFEST:v1. Device signatures cover
the semantic operation under AEQUORA:SIGNED-OP:v1; transport trace ID is deliberately excluded.
Encryption authenticates postcard (aad_version, AssociatedData) and stores nonce, algorithm,
immutable key ID, ciphertext digest, and optional plaintext digest.

## Verified key destruction dispatch

`aequora_security::crypto::destroy_verified_key` checks the existing
`KeyDestructionRequest` safety and authorization evidence before invoking
`CryptoKeyStore::destroy_for_erasure`. The provider contract requires
idempotent replay of an exact request. `KeyDestructionReceipt::verify_against`
requires the same tenant, key, authorization digest and safety decision and a
non-regressing destruction timestamp. `crypto_contracts` verifies that
retained recovery wraps block dispatch and mismatched completion evidence is
rejected. Physical key custody, current copy inventory, durable reviewed
administrative execution, KMS/HSM adapters and production destruction
evidence remain open.

## Durable reviewed key destruction

The secret-free `key_lifecycle` module is available without optional
cryptographic algorithms, preserving the existing crypto feature's public
reexports and canonical digest representation. PostgreSQL migration 75 binds
a verified `KeyDestructionRequest` to independently approved `DestroyKey`
work and an external-idempotency job descriptor. The exact provider attempt
is committed before I/O. Lookup-only reconciliation of earlier attempts remains available after a governance change. An authenticated provider receipt must bind that
attempt, the authorized request, safety decision and chronology. The
`HttpGovernanceGateway` is available for a qualified provider. The live `postgres_jobs` suite exercises an approved destruction dispatch, exact attempt lookup and receipt replay, and rejection of unrelated evidence. Physical key
inventory, KMS/HSM credentials, irreversible provider fencing, encryption key rotation/rewrap and independent provider evidence remain open.

## Reviewed signing-key rotation and revocation

`aequora_authority::governance::SigningKeyTransition` binds the tenant,
predecessor and successor identities, expected registry digest and request
time. Revocation additionally requires a reason and validates optional known
compromise time. `RotateKey` and `RevokeKey` retain their existing permission
IDs and require independent approval. `PostgresAdminStore` stages them through
migration 75 governance work, and validates distinct rotation or revocation
receipt variants including changed registry digest, predecessor metadata,
successor public-key digest and completion chronology. The qualified provider
must preserve historical verification metadata, stop predecessor signing,
publish the new active key and enforce revocation policy. The `postgres_jobs`
suite exercises both admin paths, provider lost-reply lookup, exact receipt
replay and recovery (`AEQ-INV-CRYPTO001`–`CRYPTO009`). Encryption-key rotation,
rewrapping, production key publication/custody, propagation and provider-side
fence qualification remain open.

## Reviewed encryption-key rotation and rewrapping

`EncryptionKeyTransition` supports data-key rotation and exact inventory-bound
rewrap under the existing independently approved `RotateKey` command and
migration 75 durable provider-attempt contract. `EncryptionKeyTransitionReceipt`
binds the exact key identities and registry precondition, published registry,
predecessor custody, successor metadata and complete verified wrap count. A
rewrap must publish a distinct resulting inventory digest. Rotation and rewrap
have separate typed modes; predecessor custody is preserved for a separate
destruction review. `postgres_jobs` covers both durable execution and lost-reply
receipt recovery. The authority unit tests reject partial inventory and invalid
custody evidence (`AEQ-INV-CRYPTO001`–`CRYPTO009`).

**Repository and environment gates.** Concrete KMS/HSM/keystore rewrapping,
provider-side atomic fencing, actual inventory discovery, production key
propagation and cryptographic custody qualification remain host/provider work.

The diagnostic `protect_bundle` and `verify_bundle` contracts now reject
empty ciphertext/signatures, sign explicitly requested optional signatures
and verify any signature declared by the manifest. Reviewed diagnostic assembly
binds the approved recipient fingerprint, RON manifest, hash inventory and
outer protected evidence. The diagnostic library and server tests exercise
this provider-neutral contract; actual KMS and signing custody remain provider
qualification gates. See the [incident-bundle report](diagnostics-forensics-reproducible-incident-bundles-completion.md).

## Host and provider responsibilities

Applications still authenticate sessions, authorize every operation/artifact request, classify E2E
domains, register domain data classes, emit canonical business-audit events, choose retention,
approve erasure, and protect local client keys. Production providers must implement workload
identity, KMS/HSM/keystore access policy, rate limits, outage behavior, rotation scheduling,
backups, recovery, separation of duties, and destructive-operation authorization.

Production acceptance must verify provider-specific nonce/key generation, native audit delivery,
KMS outage behavior, backup/restore with keys, revocation propagation, provider-side destruction of
all wraps/copies, external checkpoint anchoring, and platform secure storage. Those checks cannot be
truthfully claimed by a database-neutral library without deployment credentials and infrastructure.

## December 26 independent custody verification

The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys. The approved recipient fingerprint, authenticated plaintext, inner and outer signatures when present, inventory, reviewed plan and sanitized sections are checked before the final PostgreSQL effect fence. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#independent-verification-before-physical-custody). Separate physical artifact publication, provider retention and KMS qualification remain open.

## December 27 signed host admission

The example [host registration verifier](../crates/aequora/examples/support/registration.rs) uses the workspace Ed25519 provider's strict verification for an operator approval. Host configuration supplies the trusted public key and deployment identity separately. Set `AEQUORA_APPROVED_AUTHORITY`, `AEQUORA_APPROVED_FROM_MS` and `AEQUORA_APPROVED_UNTIL_MS`. Issue times are positive Unix milliseconds. The inclusive start and exclusive end span at most 24 hours.

Use each role’s request command and review the full route and BLAKE3 digest against the intended original input. The signer must independently check the authority, route, time interval and digest against the original bytes. A request alone provides no reviewer identity. Sign the exact ASCII output including the terminating line feed with Ed25519. The command accepts a raw public key via `AEQUORA_APPROVER_KEY_FILE` and a raw signature via `AEQUORA_APPROVAL_FILE`. Each role should have a separately provisioned, administrator-controlled key pin. An operator with control of the binary, pins or service configuration controls this trust boundary.

```text
aequora-host-v1 ROLE AUTHORITY_UUID/ROUTE ISSUED_MS UNTIL_MS INPUT_BLAKE3_HEX
```

For the worker the approver signs a route containing the textual authority, instance, epoch and region joined by slashes under `integrity-worker`. For the collector the approver signs the parsed socket address for `collector`. Task review binds the publication mode, tenant, scope and exclusive scan position under `task-review`. The authority UUID prefixes each route. A reviewer must validate the descriptor, grant or inventory that generated the digest before signing.

The existing workspace `ed25519-dalek` dependency supplies detached verification in the example targets. `serde_json` encodes the loopback report. Both are development dependencies. `registration_is_bound_to_role_route_input_and_interval` covers substitutions, malformed material, another key and inactive intervals. Disposable signing fixtures exercised the actual commands. The grant is replayable within its approved route and window. Short lifetimes bound registration. The host owns key issuance, revocation, trusted time, production KMS testing and audit retention (AEQ-INV-CRYPTO001–009).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The opt-in [Transit adapter](../crates/aequora-http/src/custody.rs) implements `aequora_security::crypto::KeyProvider` through `TransitSigner`. Supply the approved HTTPS origin, trusted TLS configuration, a rotating credential source, immutable provider name and `TransitBinding`. The binding fixes application key ID, purpose, positive provider version and 32-byte Ed25519 pin. The host checks registry status, validity and revocation before exposing a binding. The transport verifies the returned version and Ed25519 signature against the original digest. A new provider key version requires a new binding. An inactive version never upgrades implicitly.

`TransitApprover` uses a separate namespace for the three reviewed host roles. It reconstructs the signed message from the independently supplied route, issue and expiry times and input digest. It compares every byte and checks the validity interval on both sides of the provider call. The [operator executable](../crates/aequora-http/examples/transit_review.rs) compares against the actual reviewed file and outputs exactly 64 bytes. Use a separately pinned role key, sign-only credentials and the [deployment procedure](deployment-topologies-completion.md#december-27-provider-custody-and-recovery).

**Evidence.** Disposable OpenBao 2.6.2 over TLS exercised Ed25519 Transit with non-exportable test keys. Both versions 1 and 2 signed the requested digest. An invalid token, another public key, and use of version 1 after setting the minimum signing version to 2 failed. Version 2 still signed. Every signature was verified locally. OpenBao returned HTTP 500 with a specific version-floor refusal. The adapter recognizes only that explicit diagnostic as denial on this status. Other 500s fail as provider unavailability. Tests include `response_requires_exact_version_key_signature_and_digest`, `only_explicit_key_version_refusal_is_classified_as_a_policy_denial` and `disabled_version_cannot_silently_upgrade` (AEQ-INV-CRYPTO001–009).

**Environment.** The temporary engine was in development mode and the signing role lacked export and rotation rights. The owner still needs production IAM, independent pins and custody, audit export, provider HA, revocation propagation, backup and recovery, actual key destruction, tenant encryption and rewrapping acceptance. Review the [OpenBao Transit contract](https://openbao.org/api-docs/secret/transit/) and the [Transit signing API](https://developer.hashicorp.com/vault/api-docs/secret/transit) for provider qualification.

**Installation.** Enable `aequora-http/custody` on the trusted host. Bind one name under the default Transit mount to one nonzero application key ID, purpose, immutable version and raw Ed25519 public key. The role can only update `transit/sign/NAME`. Its `RequestHeaders` source fetches the short-lived token for each attempt. The operator owns registry policy, activation, revocation and rotation. Verification uses an independently pinned public key.

Before raising the minimum signing version, check both pins and version-specific signing through the overlap window. Disable v1 for new operations, then require an explicit denial on v1 and a verified signature on v2. Preserve the retired verification pin for historical evidence where permitted. Three distinct role keys under `host-approval-ROLE` signed exact reviewed inputs over HTTPS. After credential revocation, a new request failed for each role. Development-mode Transit and the two ledger origins were temporary fixtures.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

Host preflight and serving consumed independent, short-lived synthetic approval material under real service supervision. Reviewers remain separate from worker and collector credentials. Filesystem deletion receipts bind the object and dispatch under a checksum. A deployment requiring signed readback must supply the registered independent signer, pinned verification policy and trusted transport described in the [Transit drill](#december-27-provider-custody-and-recovery). The deployment owner still needs managed-key policy history, independent deletion witnesses, expiry enforcement for backup keys and a witnessed recovery trial (AEQ-INV-CRYPTO001–009). See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) and [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts).

Verified the exact custody evidence after a managed restore. The restored body was absent. Independent key inventory, snapshot retention and release provider approval remain open. See [Part 37](postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

The signed service exercise rotated the detached approval keys for two temporary roles. A signature validated against the wrong generation's pin was denied. A fresh reviewed key and matching signature passed. Seven adapter tests under `aequora-http/custody` passed. Four fixture-dependent provider cases were ignored in this run. Local signing used disposable test material. Production key custody, reviewer separation, revocation, audit export, provider disaster recovery and provider control over retained key versions require independent qualification. See [Part 45](deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

The [reviewer example](../crates/aequora-http/examples/transit_review.rs) and `TransitApprover` accept a dedicated `attendance-review` role. Require a sign-only identity for `host-approval-attendance-review` and an independently registered public pin and immutable version. The inventory limit is 32,768 bytes. The reviewer supplies the approved route, interval and original evidence independently. The signature domain differs from task review, collection and worker admission.

On the isolated reviewer host set `AEQUORA_APPROVER_KEY_FILE`, `AEQUORA_TRANSIT_ORIGIN`, `AEQUORA_TRANSIT_VERSION`, `AEQUORA_TRANSIT_TOKEN_FILE` and, for a private CA, `AEQUORA_TRANSIT_CA_FILE`. Use a fresh private `AEQUORA_REVIEW_OUTPUT` location. Run `transit_review attendance-review AUTHORITY/ROUTE FROM_MS UNTIL_MS REVIEWED_FILE REQUEST`. Verify the exact source register, the authorized reviewer and its version and the detached response before separately promoting the staged file. The host only needs verification material. See [Part 14](data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) for the page format.

A local TLS Transit-compatible fixture used two disposable Ed25519 versions. The independent reviewer rejected modified input and another role before contacting the fixture, obtained a version-two signature and refused to replace the staged signature on retry. PostgreSQL accepted the exact approval and refused the already covered page. Exact-version verification, token denial, pin mismatch and refusal below a configured signing floor passed. This rehearsal used locally generated software keys. No external key owner or production signing identity took part.

`SignedRetentionSurface::with_previous_witness` binds exactly one old ID, pin, cutover and retirement time. Signatures still bind dispatch, object, signer and observation time. The current pin starts at cutover. The earlier pin is read-only during drain. Keep the reviewed schedule in place through the drain, pre-stage the new writer at the issuer and revoke old signing permission at cutover. Remove the old pin immediately on compromise. Never trust a witness-supplied time to resolve suspected key loss. [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) describes retry and readback. Independent production KMS ACLs, audit custody, revocation, deletion, backups and cross-region recovery need provider evidence (AEQ-INV-CRYPTO001–009).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The [Transit binding](../crates/aequora-http/src/custody.rs) and the [retention verifier](../crates/aequora-http/src/custody/retention.rs) ran five explicit HTTPS tests with fresh local fixture certificates. Signing version and pin, denial below the new signing floor, immutable retention readback, ledger quorum and read/create access isolation passed. Use the offline unit gate and run the ignored cases separately against expendable fixtures.

For `receipt_writer_is_never_used_for_authority_readback`, supply `AEQUORA_TEST_SPLIT_LEDGER` with a dedicated HTTPS origin on 127.0.0.1, `AEQUORA_TEST_LEDGER_CA` and separate `AEQUORA_TEST_LEDGER_READER_FILE` and `AEQUORA_TEST_LEDGER_WRITER_FILE` paths for private raw bearer bytes. Authorize create-only PUT for the writer and GET for the reader. Keep the version-two Transit test binding and its trust pin separate. The non-ignored cases reject unsafe request overrides. See [Part 25](diagnostics-forensics-reproducible-incident-bundles-completion.md#tenant-pacing-and-staged-approval-checks) for method-level results and [Part 14](data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks) for task signing.

The TLS fixture used disposable signers with local policy enforcement. Independent operator custody, service IAM records, third-party audit and durable backup and retention evidence require actual providers. Production tenant data was outside this trial (AEQ-INV-CRYPTO001–009).

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

[Managed review](../crates/aequora-http/examples/transit_review.rs) checks the independently supplied request and input against a fixed policy before signing. The reviewer uses manager credentials for both worker and collector. `stage_signature` publishes a complete decision with an exclusive pending file and a create-only hard link. `interrupted_or_concurrent_approvals_preserve_the_first_decision` covers an incomplete pending record and a second attempted publication. See [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load) for recovery.

**Evidence.** The disposable TLS signer exercised both host roles. The six opt-in custody tests covered a pinned version, denial of a disabled older version, independent inventories, retired-key reconciliation, writer/reader separation and six clients signing 6,000 inputs. These runs used a locally controlled TLS fixture with generated keys. Production `AEQ-INV-CRYPTO001`–`CRYPTO009` acceptance needs issuer-owned key access, rotation and revocation records, independent audit evidence and verified recovery.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
