# Part 39 Axum server integration completion

The governing authority is
[`sys-arch/39-axum-server-integration-middleware-architecture.md`](../sys-arch/39-axum-server-integration-middleware-architecture.md).
This report records executable repository evidence and does not replace that design.

## Implemented surface

| Requirement | Executable evidence |
|---|---|
| Thin transport boundary | `aequora-axum` depends on `ExchangeService` and canonical protocol/core types. `aequora-server`, `aequora-authority`, and `aequora-store` have no Axum, Tower, HTTP request, or bearer-header dependency. |
| Public routes | The router owns `POST /sync/v1/exchange`, `POST /sync/v1/bootstrap`, `GET /sync/v1/health`, and canonical `GET /sync/v1/ready`. Compatibility aliases `/sync/v1/health/live` and `/sync/v1/health/ready` remain available. |
| Authentication | `HttpAuthenticator` consumes a bounded, debug-redacted `PresentedCredential` and returns only `AuthContext`. Authentication runs before admission and body decode. Existing host middleware can continue injecting `Extension<AuthContext>` during migration. |
| Identity binding | Server core validates session, operation, tenant, actor, device, and scope claims against the authenticated context before authoritative execution. Raw authorization headers are not passed into that boundary. |
| Bounded request pipeline | `DefaultBodyLimit`, incremental framed-body reads, header-declared length checks, receive deadline, compressed and decompressed byte limits, codec collection limits, server protocol limits, and server memory budgets reject work before expensive execution. |
| Admission and overload | Global in-flight, per-tenant in-flight, per-tenant token bucket, bounded tenant tracking, request deadline, readiness deadline, and `Retry-After` mapping prevent unbounded task and pool queues. Permits release on completion, cancellation, decode failure, or timeout. |
| Error and response safety | `ApiErrorEnvelope` returns stable `OperationalErrorCode`, retry hint, sanitized message, and `RequestId`. All public responses receive `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, and `x-request-id`. Provider, SQL, topology, credential, and stack details are not returned. |
| Compression and framing | Framed Postcard is explicit as `application/vnd.aequora.postcard`; zstd response compression requires negotiated client capability. Wire and decompressed limits are independent. |
| Health and shutdown | Liveness is independent of external providers. An application-owned bounded `ReadinessProbe` controls readiness. `ServerLifecycle` atomically enters draining, rejects new sync work, waits for admitted work with a deadline, and exposes exact drain outcome. |
| Horizontal scaling and delivery | Router state is correctness-stateless. Durable authority and `OperationId` idempotency remain below HTTP, so disconnect, retry, node restart, scaling, or replacement does not create another logical effect or authority epoch. |
| Bootstrap and live hints | Bootstrap uses a distinct framed request/response kind and bounded page semantics. WebSocket/SSE routes remain an application composition concern over `aequora-live`; they are advisory only and normal cursor exchange remains authoritative. |
| Admin and browser policy | The public router contains no admin route. Applications compose the Part 24 control plane on a separate router/listener. CORS and cookie-CSRF policy are deployment-owned and must use explicit origins; the native bearer sync router does not enable permissive CORS. |
| Invariants and certification | `AEQ-INV-AXUM001`–`010`, `AxumServerFull`, and conformance tests 79–88 are present in the invariant registry, canonical RON registry, and generated Rust/Markdown snapshots. |
| Structural enforcement | `cargo xtask check axum-server` verifies artifacts, routes, limits, symbols, invariant parity, transport-neutral dependency direction, focused tests, and registry integrity. CI runs this gate. |

## Request order and deployment boundary

The executable extractor order is request identity, authentication, global/tenant/rate admission,
bounded body receive, framed decompression/decode, protocol validation, and server-core execution.
Response construction adds stable error semantics, retry information, correlation, cache prevention,
and security headers.

Production hosts terminate TLS either directly or at a trusted ingress. `aequora-axum` does not
interpret `X-Forwarded-*` from arbitrary clients. A trusted ingress must strip untrusted forwarded
metadata before application-specific connection classification. Incoming `x-request-id` is ignored
by default and is accepted only when `trust_request_id_header` is explicitly enabled behind such an
ingress. TLS configuration, allowed hosts, explicit browser origins, cookie CSRF controls, and a
private admin listener remain deployment policy rather than synchronization semantics.

## Verification contract

The focused gate is:

```bash
cargo xtask check axum-server
```

Repository completion also requires formatting, strict Clippy, Rust 1.88 all-target/all-feature
checking, warning-denied Rustdoc, locked/offline workspace tests, Guppy workspace architecture,
database-neutrality, registry verification, and diff hygiene.

Live PostgreSQL/Neon end-to-end flows, slowloris behavior at the selected TLS/proxy, browser
CORS/CSRF policy, rolling mixed-version deployment, fuzzing, load/capacity targets, and disconnect
timing around a real database commit remain environment-bound acceptance evidence. The repository
does not claim those unexecuted deployment results.

## Completed verification

Verified on 2026-09-01 with `CARGO_BUILD_JOBS=1`:

- the focused Part 39 architecture gate, Axum route/auth/limit/lifecycle tests, and registry gate;
- the complete locked/offline all-feature workspace suite after permitting its localhost HTTP test;
- strict workspace Clippy with warnings denied;
- Rust 1.87 all-target/all-feature checking and warning-denied workspace Rustdoc;
- Guppy and workspace boundaries (22 rules, 86 crates, 9 layers), plus all database-neutral
  composition profiles; and
- formatting, generated registry integrity, and diff hygiene.

The initial sandboxed workspace suite could not bind its HTTP loopback listener; the exact test and
the complete permitted rerun passed. The post-refactor semantic index refresh was attempted with a
writable temporary model cache, but was stopped at 85/537 files when GraphRAG processing became
resource-intensive; no repository-wide index-freshness claim is made.

## Private diagnostic and encrypted preparation transport

`provider_control::diagnostic_control_router` binds one tenant, an explicit section set and collection-policy ceiling, with independent authenticated collection grants, request/response/concurrency and collection-time limits. It sanitizes evidence before sending the exact request-bound response. `incident_preparation_control_router` accepts only live-fenced assemblers and distinguishes preparation authorization from effect execution. `HttpDiagnosticGateway` and `HttpGovernanceGateway` match these private HTTPS endpoints. Axum and diagnostics libraries passed 26 tests; HTTP passed 8 tests. Actual private TLS listener, external collectors, and physical external custody provider integration remain deployment gates.

## Shared worker and listener lifecycle

`WorkerDeployment::serve` validates registrations before startup, connects the HTTP lifecycle and job admission, stops both on host shutdown, regional drain or task failure, and waits for both paths to drain. `TokioJobWorkerHost` directly observes the lifecycle before worker reservations. Local loopback regression exercises live regional drain, pre-drained startup and immediately ready host shutdown. Production process configuration and infrastructure drain/fencing qualification remain deployment gates.

## December 26 shared host drain

The Axum loopback fixture exercised coordinated worker and listener drain and refusal to claim on pre-drained and immediately stopped startup. Listener errors also begin draining and wait for admitted work. See [worker registration and verification](background-jobs-durable-workflows-side-effects-completion.md#coordinated-worker-and-http-deployment-lifecycle). Physical infrastructure switchover and production process registration remain deployment gates.

## December 26 runtime qualification

Build [postgres_collector](../crates/aequora/examples/postgres_collector.rs) with `postgres,axum`. Set `AEQUORA_COLLECTOR_RUNTIME_URL`, an explicit loopback socket in `AEQUORA_COLLECTOR_LOOPBACK`, and a private `AEQUORA_COLLECTOR_GRANT_FILE`. Its single grant uses this format.

```text
collector-v1 TENANT_UUID SCOPE_UUID INCIDENT_UUID SECTION EXPIRES_UNIX_MS TOKEN_DIGEST
```

Select one of `scope`, `integrity`, `authority` or `compatibility`. Generate 32 random bytes and hex encode them. Store the BLAKE3 digest of the exact 64 ASCII characters in the grant. Send the token through one Bearer header to `/diagnostics/v1/collect-section`. The grant binds the complete minimal-support request, expires within 15 minutes and closes admission at expiry. Use private authenticated ingress for remote access.

`expired_duplicate_and_substituted_grants_are_rejected` and `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` passed, including nil identity rejection and a real loopback request (`AEQ-INV-AXUM001`–`010`). Fleet ingress, grant issuance and network isolation need deployment qualification.

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).

## December 27 signed host admission

`postgres_collector --request` emits the exact authorization request bound to the authority, normalized loopback socket and grant file. Use the [review policy](cryptographic-integrity-key-management-e2e-completion.md#december-27-signed-host-admission) with `--check` for writer readiness and a test bind. `--run` rechecks the scope, endpoint, grant and signature. The earlier of grant or approval expiry closes admission. Unix SIGTERM also requests graceful shutdown.

The local signed service rejected substitution of the loopback port and a worker signature, bound a real socket, and closed it at expiry. Explicit SIGTERM closed the listener on the promoted endpoint. [Service configuration](deployment-topologies-completion.md#december-27-signed-host-admission) still needs the deployed proxy and role policy (AEQ-INV-AXUM001–010).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The loopback collector accepted a detached Ed25519 grant signed by the separate Transit reviewer for the exact incident input and listener. Mutation, credential revocation and staging collisions failed. The operator process receives the key pin independently and installs the detached output before starting `postgres_collector --check`. The KMS test exercised admission only. The actual private ingress, mutual authentication, authorized incident workflow and supervision need fleet acceptance. See [reviewer unit](deployment-topologies-completion.md#december-27-provider-custody-and-recovery).

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

`postgres_collector` announces readiness after loopback bind and signed admission, rechecks expiry after setup and routes manager failure through the same graceful shutdown path as grant expiration. Live expiry sent STOPPING and exited cleanly. Host ingress, supervised deployment and target drain deadlines require operator acceptance. The explicitly selected `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` passed on PostgreSQL and a real local listener in 0.57 s. See [Part 45](deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) (AEQ-INV-AXUM001). The manager observed heartbeats before expiry. The separate partial-coverage test was explicitly enabled and passed.

The real hosted HTTP reply-loss regression also passed in 110.73 seconds at the recovery endpoint. See [Part 38](stoolap-local-persistence-completion.md#fenced-file-retention-and-supervised-hosts).

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Managed credentials and bounded load

The [collector](../crates/aequora/examples/postgres_collector.rs) reads its signed listener and incident grant from a manager-provided snapshot. `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` passed on disposable PostgreSQL. `deployed_listener_and_worker_stop_together_on_regional_drain` passed in the Axum gate with a local socket. The capped workload in [Part 47](benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) blocked every synthetic adversarial attempt. Production collector access, transport authentication, network isolation and regional traffic admission need target testing.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## Scope locks and load qualification

`aequora_axum::TenantExchangeBudget` uses the same governor quota calculation as `TenantRateBucket` with a single token for synthetic offers. `try_admit` returns the remaining wait on denial. HTTP overload handling remains authoritative. The [control pair](benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) matched 220 client overloads to 220 tenant rate denials and separately observed zero on the bounded run. The listener gate includes the deployed listener and worker drain test. Production listener policy and fleet admission still require target measurements.
