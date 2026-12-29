# Part 43 configuration, secrets, runtime policy, and feature flags completion

The governing authority is
[`sys-arch/43-configuration-secrets-environment-profiles-runtime-policy-feature-flags-architecture.md`](../sys-arch/43-configuration-secrets-environment-profiles-runtime-policy-feature-flags-architecture.md).
This report records executable repository evidence and does not replace that design.

## Implemented scope

| Requirement | Executable evidence |
|---|---|
| Typed configuration and profiles | `aequora-config` retains its existing runtime mappings and adds a strict Part 43 deployment schema, closed environment enum, current schema version, checked `RawDeploymentConfig -> ValidatedDeploymentConfig -> EffectiveConfig` typestate, cross-field validation, and production/staging fail-closed rules. Durable authority, device, and store-generation identities are absent from the editable schema. |
| Deterministic source precedence | `ConfigLoader` applies compiled defaults, base RON, environment RON, typed environment overrides, CLI overrides, and runtime policy in fixed order independent of builder call order. Effective fields carry non-secret source provenance. Unknown RON fields and unknown `AEQUORA_` overrides fail closed. |
| Secret boundary | `aequora_security::secrets` defines serializable references, async provider-neutral resolution, environment/OS/external provider composition, Unix mounted-file permission enforcement, rotation classes, and non-serializable zeroizing secret byte/string wrappers whose diagnostics are always redacted. The `aequora-config` generic `Secret<T>` delegates storage and zeroization to Secrecy for values implementing `Zeroize`. Ownership transfer through `into_inner` additionally requires `Default`. |
| Runtime policy and atomic reload | `aequora_security::policy` provides bounded batch/worker/duration types, mutability and change classes, semantic digests, immutable policy snapshots, monotonic generations, field-specific safe merge rules, and atomic whole-`Arc` publication. Invalid and restart-required reloads retain the previous generation. |
| Feature rollout | `aequora_security::feature_flags` separates Cargo compilation from runtime activation, validates safety classes, requires migration/capability evidence for semantic changes, requires differential evidence for compatible paths, rejects security-policy experimentation, and uses stable BLAKE3 assignment over feature, tenant, and rollout generation. Offline cache expiry/generation checks fail disabled. |
| Entitlement and policy authority | Feature decisions consume authoritative entitlements but never create them. Policy merge uses minimum, required-wins, and allowlist intersection rather than generic last-write-wins. |
| Adapter isolation | Logical PostgreSQL/Neon and SQLite/Stoolap selection is typed while credentials remain `SecretRef` values. Startup validation checks declared atomicity and snapshot capabilities and never silently downgrades. The policy, feature flag and secret definitions live in the engine-independent security crate. |
| CLI and documentation metadata | `aequora config check`, `effective`, `explain`, and `diff` validate without service startup, emit sanitized effective state, describe typed setting metadata, and classify reload/restart/forbidden/security-sensitive changes. `CONFIGURATION_REFERENCE` is the documentation source. |
| Tests, invariants, and conformance | Unit and testkit suites cover parsing, strict unknown fields, validation, precedence, production safety, redaction, provider failure, migration, capability rejection, policy merge, failed reload preservation, concurrent coherent reads, deterministic rollout, and entitlement separation. `AEQ-INV-CONFIG001`–`010`, conformance tests 114–123, and the `ConfigurationRuntimeFull` profile are registered and generated. |
| Structural gate | `cargo xtask check configuration` verifies crate/symbol presence, invariant parity, neutral dependencies, absence of correctness-disabling switches, focused tests, registry parity, CLI validation, and effective-output redaction. CI executes it. |

The PostgreSQL Part 24 admin adapter appends reviewed dynamic configuration updates
and rollbacks with generation CAS and same-transaction recovery receipts. The host
validates and applies durable policy through the runtime policy layer. Signed policy
delivery and deployed propagation remain open. See
[Part 24](operational-control-plane-admin-api-completion.md#postgresql-provider-reconciliation-and-dynamic-policy-execution).

The runtime maintenance bridge reads coherent PostgreSQL maintenance and emergency
latch evidence. `MaintenanceController::apply_admin_state` rejects stale or conflicting
generations and preserves stricter local admission. Deployment still supplies polling
and applies the other durable dynamic policies.

## Verification contract

The focused gate is:

```bash
cargo xtask check configuration
```

Repository completion also requires formatting, strict Clippy, Rust 1.88 all-target/all-feature
checking, warning-denied Rustdoc, locked/offline workspace tests, Guppy boundaries,
database-neutrality, registry generation/verification, and diff hygiene.

## Deployment responsibility

The repository proves the provider boundary, permission checks available on the test host, typed
rotation classification, redaction, and fail-closed behavior. A concrete application must still
register its Android/iOS/Windows/macOS/Linux or cloud secret provider, apply deployment filesystem
and process policy, and bind any remotely distributed policy to its authenticated control plane.
No external configuration service is required.

## Completed verification

Verified on 2026-09-07 with `CARGO_BUILD_JOBS=1`:

- the focused Part 43 gate, including configuration, secret, runtime-policy, feature-policy,
  testkit, invariant, conformance, registry, CLI validation, and CLI redaction tests;
- locked/offline all-feature workspace tests, after granting the existing loopback HTTP test the
  required local bind permission;
- strict workspace Clippy and all-target/all-feature checking;
- Rust 1.87 all-target/all-feature checking and warning-denied workspace Rustdoc;
- Guppy/workspace boundaries (22 rules, 94 crates, 9 layers, 12 isolated dependencies);
- database-neutral custom, Stoolap, SQLite, PostgreSQL, and combined profiles; and
- registry Rust/Markdown generation and verification, formatting, and diff hygiene.

The first sandboxed workspace test attempt failed only because the existing `aequora-http`
loopback listener received `Operation not permitted`; the permitted rerun passed. The semantic
retrieval refresh downloaded its model and indexed the new Part 43 configuration code, but its
full GraphRAG scan was stopped after prolonged processing to preserve bounded laptop resources.
This does not affect source, build, or test verification. Environment-bound production secret
stores and signed remote policy distribution remain application/deployment evidence and are not
fabricated by this repository.

## December 27 provider custody and recovery

For standalone use without `CREDENTIALS_DIRECTORY`, `transit_review` consumes `AEQUORA_TRANSIT_TOKEN_FILE` (up to 4,096 bytes), `AEQUORA_APPROVER_KEY_FILE` (32 raw bytes), `AEQUORA_TRANSIT_ORIGIN`, `AEQUORA_TRANSIT_VERSION` and an optional private PEM root through `AEQUORA_TRANSIT_CA_FILE`. A configured CA replaces the default trust store. The reviewer disables proxies. `AEQUORA_REVIEW_OUTPUT` selects create-new plus sync for the signature. Without that option the caller receives the binary signature on stdout. Existing staging files must be independently processed before reuse.

The [unit](../deploy/systemd/aequora-review@.service) uses separate service-manager credentials for the token, pin, CA, original material and request. Three TLS-backed role trials refused altered input and existing output paths. Revoked credentials failed. Pin and approval file provisioning, renewal and access logs must be protected by an independent operator.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

Worker and collector admission use service-manager credentials, detached host approval and the current PostgreSQL writer. Linux `Supervision` accepts the manager-supplied absolute or abstract datagram route. The host requires a positive watchdog interval and honors a supplied process identity. Preflight never starts the notification loop. The signed collector stopped on grant expiry. Surface ownership, credential rotation and renewal cadence need deployment policy. See [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-CONFIG001). Both host binaries received fresh per-role credentials from a real systemd user manager. Renewing a request requires a reviewed credential rotation and a new preflight.

[Verification and outstanding production gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Managed credentials and bounded load

`managed::Settings::load` in the PostgreSQL examples reads the manager's registration credential. `Review::managed` in [transit_review](../crates/aequora-http/examples/transit_review.rs) extracts the five policy fields listed in [Part 45](deployment-topologies-completion.md#managed-credentials-and-bounded-load). The managed reviewer binds the original, request, provider token, CA and trusted role pin to manager-selected names, with output under `STATE_DIRECTORY`. Keep the trusted route and HTTPS origin under independent operator control. Only the role assignment and reviewed business input vary per approval.

`staged_files_cannot_select_trust_or_process_environment` and `managed_policy_cannot_redirect_provider_credentials_or_review_output` exercise duplicate fields, path substitutions and process-variable injection. A runtime trial with a modified input and a redirected token path made zero provider calls for those requests. The systemd template supplies the role as its only argument. The standalone command retains the explicit operator inputs described above. Secret issuance and the integrity of the deployed role registry require owner verification.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)
