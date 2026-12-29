# Aequora Sync

[![CI](https://github.com/irshadali5/aequora/actions/workflows/ci.yml/badge.svg)](https://github.com/irshadali5/aequora/actions/workflows/ci.yml)
[![Rust 1.100+](https://img.shields.io/badge/MSRV-1.100.0-blue.svg)](https://www.rust-lang.org)
[![Edition 2024](https://img.shields.io/badge/edition-2024-orange.svg)](https://doc.rust-lang.org/edition-guide/rust-2024/index.html)
[![MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE-MIT)
[![Workspace](https://img.shields.io/badge/workspace-35%20crates-purple.svg)](crates/)
[![Architecture Wiki](https://img.shields.io/badge/architecture-50%20part%20wiki-brightgreen.svg)](wiki/Home.md)

Aequora is a database-neutral, server-authoritative, local-first synchronization engine written in
Rust. It synchronizes typed domain operations and authoritative state transitions—not SQL,
database pages, or vendor-specific write-ahead logs.

Use it to build software that accepts writes offline, reconciles safely after reconnecting, and
keeps application authorization and business rules at the authoritative server.

> Current release line: `0.2.0` · MSRV: Rust `1.100` · Edition: `2024`

---

## About

**Aequora** is built from first principles to solve the fundamental tensions of distributed,
offline-capable systems: how to provide instant local mutations without sacrificing centralized
authorization, formal data consistency, or database portability.

### Key Architectural Tenets

- **Local-First with Authoritative Server**: Clients execute local ACID transactions immediately with
  zero network latency. When connectivity resumes, the server evaluates domain authorization,
  executes business validation, resolves conflicts via deterministic policies, and produces an
  authoritative linear event stream.
- **Database Neutrality**: Zero coupling to vendor-specific database engines or WAL formats. Local
  embedded persistence (Stoolap, SQLite, or custom) and authoritative cloud backends (PostgreSQL,
  Neon, CockroachDB, or custom) interact strictly through strongly-typed capability contracts.
- **Formal Invariants & Correctness**: Every state transition is bounded by an executable invariant
  registry, verified via model checking, and validated under high-fault deterministic simulation.
- **Industrial-Grade Resilience**: Built-in anti-entropy range Merkle tree exchange, local offline
  operation log compaction, resumable snapshot bootstrap, and tamper-evident cryptographic provenance.

### When to Use Aequora

- **Offline-First Applications**: Mobile, desktop, and embedded applications where users must create
  and modify data without an active network connection.
- **Multi-Tenant SaaS & Enterprise ERP**: Collaborative systems where business rules, compliance,
  and permissions must be enforced by a trusted central authority rather than client peer-to-peer code.
- **Edge & Distributed Deployments**: Edge gateways and branch offices that operate autonomously
  during WAN outages and reconcile deterministically upon link restoration.
- **Audit-Critical & Regulated Workflows**: Financial, medical, and legal platforms requiring
  tamper-evident audit chains, zero-knowledge payload encryption, and verifiable data governance.

---

## Topics & Key Concepts

### Core Subject Areas

- **Formal Correctness & Causality**: Executable invariant registries, state machine model checking,
  Lamport clocks, hybrid logical timestamps (HLC), dependency DAGs, and causal cut consistency.
- **Anti-Entropy & Self-Repair**: Range-based Merkle tree exchange, state fingerprinting, divergence
  detection, and automatic self-repair protocols.
- **Local Coordination & Unified Storage**: Multi-process lock election across browser tabs/processes,
  offline operation queue compaction, timeline rebasing, Stoolap embedded storage, SQLite local replicas,
  and storage adapter SDK contracts with pluggable encryption and backup suites.
- **Platform Runtimes & OS Integration**: Native mobile runtimes for Android and iOS, desktop runtimes
  for Linux, Windows, and macOS, and background sync agents via IPC (with legacy Dioxus integration
  archived under [`archive/aequora-dioxus`](archive/aequora-dioxus/Cargo.toml)).
- **Transport & Networking**: AEQ1 binary framed Postcard codec over HTTPS (Axum) and multiplexed
  QUIC streams (Quinn), with adaptive rate limiting, token-bucket admission, and pre-body admission control.
- **Snapshot & Bulk Interoperability**: Resumable streaming snapshots, cold-replica bootstrap,
  out-of-band artifact transfer, and canonical schema migration mappings.
- **Audit, Governance & Security**: Tamper-evident cryptographic audit logs, envelope encryption,
  asymmetric key rotation, GDPR/CCPA erasure cascades, and Byzantine abuse resistance.
- **Scale, Performance & Embedded**: SIMD acceleration, memory-mapped ring buffers, zero-copy
  protocol framing, multi-region single-writer topologies, and resource-constrained client profiles.
- **Protocol Governance & Workflows**: Runtime protocol negotiation, schema registries, transactional
  outbox patterns, and durable distributed sagas.
- **Developer Toolchain & Configuration**: Unified developer CLI (`aequora` in `aequora-cli`), trace verification,
  database adapter inspection, and strict secret-free RON configuration with out-of-band secrets,
  runtime policy engines, and dynamic feature flags.
- **Operations, Telemetry & Quality Gates**: Hermetic packaging, cryptographic artifact signing,
  production topologies (HA, multi-region, air-gapped), distributed tracing, Prometheus metrics,
  and fault-injection verification gates.

---

## Why Aequora?

Offline mutation is easy. Correct recovery is not.

A synchronization system must survive the client crashing after a local write, the server
committing before its response is lost, two devices updating the same entity version, interrupted
snapshot installation, schema upgrades, journal compaction, and transient network failure.

Aequora makes those failure boundaries explicit:

```text
1. client transaction
   optimistic local state + durable outbox operation

2. at-least-once delivery
   stable OperationId across retries

3. authoritative transaction
   entity + version + journal + operation result + audit

4. client reconciliation transaction
   changes + applied markers + terminal outbox state + conflicts + cursor
```

Every root action also receives a retry-stable `CorrelationId`. The authority allocates a distinct
`EventId`, records the direct `LineageRef`, and returns the same identity and lineage on retry.
Derived events and durable jobs inherit correlation only after client identity claims have been
matched to the authenticated server context.

The result is local ACID plus durable eventual convergence. Aequora does not pretend an offline
client and a remote authority share a distributed transaction.

## Architecture

Local persistence, authoritative persistence, and transport are independent composition axes:

```text
┌──────────────────────────┐
│ Application domain       │
│ typed commands + policy  │
└────────────┬─────────────┘
             │
     ┌───────▼────────┐      ┌──────────────────┐      ┌────────────────────┐
     │ LocalStore     │      │ SyncTransport    │      │ AuthoritativeStore │
     │                │─────▶│                  │─────▶│                    │
     │ Stoolap/custom │◀─────│ HTTP/QUIC/custom │◀─────│ PostgreSQL/custom  │
     └────────────────┘      └──────────────────┘      └────────────────────┘
```

The built-in production acceptance topology is:

```text
Stoolap client
    │
    │ AEQ1 framed Postcard over HTTPS
    ▼
Axum gateway
    │
    ▼
Neon pooled PostgreSQL authority
    └── direct Neon endpoint for migrations
```

That topology is an integration profile, not a protocol dependency. A custom adapter can replace
either database without rewriting the client/server engine or wire protocol.

## Core guarantees

- Atomic local application mutation and outbox insertion in compliant local adapters.
- Stable `OperationId` idempotency across response loss and retry.
- Atomic authoritative entity, version, sequence, journal, result-ledger, and audit commit.
- Exact optimistic version transitions and deterministic conflict policy selection.
- Atomic local reconciliation with cursor advancement last.
- Durable retry attempt/deadline state and replayable `Sending` recovery.
- Consistent, resumable snapshot bootstrap with atomic final installation.
- Monotonic scoped cursors, retained-floor resynchronization, and safe compaction watermarks.
- Bounded operation count, frame bytes, decompressed bytes, snapshots, dependencies, and scopes.
- Authenticated pre-body global/per-tenant admission, rate limiting, and execution deadlines.
- Database capability declarations and reusable local/authority compliance contracts.
- Payload-free metrics and tracing across client, transport, server, and transaction boundaries.

## Deliberate boundaries

- A request batch is not one atomic business transaction; each operation is independently atomic.
- Dependency ordering does not imply group rollback.
- Cross-client/server two-phase commit is neither implemented nor claimed.
- HTTP success is not the source of truth; the durable operation ledger is.
- Authentication credentials, TLS, database secrets, backup policy, and restoration remain owned by
  the host application.
- Finance balancing and external-effect outboxes must be enforced in the application's own domain
  transaction and tests.
- SQLite, Redb, document stores, and other databases require a real custom adapter and compliance
  proof; they are not built-in merely because the protocol is database-neutral.

## Quick start

### Requirements

```bash
rustup toolchain install 1.100.0 --profile minimal
rustup override set 1.100.0
```

Use the GitHub source directly:

```toml
[dependencies]
aequora = { git = "https://github.com/irshadali5/aequora", features = ["stoolap", "http-client"] }
```

When consuming a published `0.1.x` release, replace `git` with `version = "0.1"`.

### Run the verified examples

The minimum deterministic flow uses an in-memory client, authority, and transport:

```bash
cargo run -p aequora --example in_process --features testkit --locked
```

The ERP example performs an optimistic offline write and outbox append in one real Stoolap
transaction, then executes and reconciles it through a typed server handler:

```bash
cargo run -p aequora --example school_erp --features stoolap,testkit --locked
```

Expected output:

```text
offline attendance accepted and reconciled at sequence 1
```

Read the [complete tutorial](TUTORIAL.md) to build the same vertical slice step by step.

Additional runnable examples in `crates/aequora/examples/`:

| Example | Required features | Purpose |
|---|---|---|
| `postgres_collector` | `postgres,axum` | PostgreSQL-backed collector service (loads managed credentials via `CREDENTIALS_DIRECTORY` / systemd `LoadCredential`) |
| `postgres_workers` | `postgres,axum` | PostgreSQL-backed worker service (loads managed credentials) |
| `realworld_server` | `axum,testkit` | Real-world HTTP sync server harness (supports `--require-clean-commits` when `AEQUORA_STRESS_POSTGRES_URL` is set) |
| `realworld_stress` | `axum,http-client,stoolap,testkit` | Bounded-concurrency stress/load client (supports `--respect-admission` pacing) |

Run the real-world distributed simulation and containerized chaos suites:

```bash
# In-process distributed simulation (10 mission-critical scenarios)
cargo test -p aequora-testkit --test real_world_simulation -- --nocapture

# Containerized high-load stress & chaos test suite (Podman / Kubernetes)
cargo xtask chaos
```

### Minimal in-process assembly

```rust,no_run
use aequora_authority::executor::AuthContext;
use aequora_client::{ClientConfig, ClientSyncEngine};
use aequora_protocol::clock::TestClock;
use aequora_protocol::conflict::RejectConflicts;
use aequora_protocol::SessionMetadata;
use aequora_server::{ExchangeService, SyncServer};
use aequora_testkit::{
    AllowAllExecutor, InMemoryAuthoritativeStore, InMemoryLocalStore, InProcessTransport,
};
use aequora_types::{ActorId, DeviceId, NodeId, SessionId, SyncScopeId, TenantId};
use std::sync::Arc;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let tenant = TenantId::new();
let actor = ActorId::new();
let device = DeviceId::new();
let scope = SyncScopeId::new();
let session = SessionMetadata {
    session_id: SessionId::new(),
    device_id: device,
    actor_id: actor,
    tenant_id: tenant,
    scope_id: scope,
    partitions: Vec::new(),
};
let auth = AuthContext {
    actor_id: actor,
    tenant_id: tenant,
    device_id: device,
};

let authority = InMemoryAuthoritativeStore::default();
let service: Arc<dyn ExchangeService> = Arc::new(SyncServer::new(
    Arc::new(authority),
    Arc::new(AllowAllExecutor),
    Arc::new(RejectConflicts),
    Arc::new(TestClock::new(NodeId::new(), 1_000)),
));
let engine = ClientSyncEngine::new(
    InMemoryLocalStore::default(),
    InProcessTransport::new(service, auth),
    ClientConfig::new(session),
);

let outcome = engine.run_once().await?;
assert_eq!(outcome.acknowledged, 0);
# Ok(())
# }
```

This demonstrates assembly. The runnable examples also create and synchronize a real operation.

## Feature profiles

Select each deployment axis independently:

| Feature / Crate | Integration | Primary types |
|---|---|---|
| `aequora` (core) | Stable public client/server facade | `AequoraClient`, `AequoraServer`, `DomainRegistry` |
| `stoolap` | Embedded local/client persistence | `StoolapDatabase`, `StoolapStore` |
| `sqlite` | Portable embedded local/client persistence | `SQLiteDatabase`, `SQLiteConfig` |
| `postgres` | PostgreSQL or Neon authority | `SqlxPostgresBackend`, `PostgresStore` |
| `axum` | HTTP server gateway | `router_with_lifecycle`, `ServerLifecycle` |
| `http-client` | Bounded Reqwest transport | `HttpTransport`, `RequestHeaders` |
| `macros` | Derive macros for aggregates & operations | `#[derive(AequoraAggregate)]`, `#[derive(AequoraOperation)]` |
| `testkit` | Deterministic reference components | in-memory stores and adapter contracts |
| `aequora-quic` | Quinn request/snapshot/hint transport | `QuicTransport`, `QuicServer` |
| `aequora-mobile` | Android and iOS platform contracts | `runtime::MobileCoordinator`, `bindings::MobileBinding` |
| `aequora-desktop` | Desktop lifecycle and IPC agent mode | `runtime::DesktopCoordinator`, `agent::AgentSession` |
| `aequora-config` | Strict validated RON configuration | `AequoraConfig`, `DeploymentProfile`, `OperationalConfig` |
| `aequora-observability` | Structured payload-free tracing & metrics | `TracingObserver`, `AtomicMetrics`, `MetricsSnapshot` |

Recommended dependencies:

```toml
# Native desktop client (Stoolap)
aequora = { version = "0.1", features = ["stoolap", "http-client"] }

# Portable mobile/desktop client (SQLite)
aequora = { version = "0.1", features = ["sqlite", "http-client"] }

# Authority server (PostgreSQL/Neon)
aequora = { version = "0.1", features = ["postgres", "axum"] }

# End-to-end integration tests
aequora = { version = "0.1", features = ["stoolap", "postgres", "axum", "http-client", "testkit"] }
```

In `crates/aequora/Cargo.toml`, the `axum`, `http-client`, `postgres`, `sqlite`, and `stoolap`
features are compatibility switches for integration examples; application code should prefer
adding the owning adapter or integration crate directly.

The database-neutrality gate compiles custom/custom, Stoolap/custom, SQLite/custom,
custom/PostgreSQL, Stoolap/PostgreSQL, and SQLite/PostgreSQL profiles to prevent cross-adapter
leakage.

## Production components

### Stoolap client

`StoolapDatabase` owns checksummed local migrations, the durable outbox/retry schedule,
reconciliation, conflict inbox, cursors, and staged snapshot installation. Application repositories
use its native transaction to commit optimistic state and the outbox operation together.

```rust,no_run
use aequora_store_stoolap::{StoolapDatabase, StoolapStore};

# fn open() -> Result<(), Box<dyn std::error::Error>> {
let backend = StoolapDatabase::open("file:///var/lib/my-app/client")?;
backend.health_check()?;
let local_store = StoolapStore::new(backend);
# Ok(())
# }
```

### SQLite client

`SQLiteDatabase` is the official portable desktop/Android/iOS replica. Production open enforces
WAL, foreign keys, normal synchronous durability, and a bounded busy timeout. Application domain
writes join the outbox through `transact_local_mutation`; authoritative projections and cursors
join Tx C through `SQLiteProjectionHook`.

```rust,no_run
use aequora_store_sqlite::{SQLiteConfig, SQLiteDatabase, SQLitePlatform};

# fn open() -> Result<(), Box<dyn std::error::Error>> {
let config = SQLiteConfig::production(
    "/var/lib/my-app/client.sqlite3",
    SQLitePlatform::Desktop,
);
let backend = SQLiteDatabase::open(config)?;
assert!(backend.health()?.ready);
# Ok(())
# }
```

### PostgreSQL and Neon authority

```rust,no_run
use aequora_store_postgres::{PostgresPoolConfig, PostgresStore, SqlxPostgresBackend};

# async fn connect() -> Result<(), Box<dyn std::error::Error>> {
let url = std::env::var("DATABASE_URL")?;
let backend = SqlxPostgresBackend::connect_with_config(
    &url,
    PostgresPoolConfig::new(10),
)
.await?;
backend.health_check().await?;
let authority = PostgresStore::new(backend);
# Ok(())
# }
```

For Neon, use a pooled runtime endpoint and a direct migration endpoint:

```rust,no_run
# use aequora_store_postgres::SqlxPostgresBackend;
# async fn connect() -> Result<(), Box<dyn std::error::Error>> {
let backend = SqlxPostgresBackend::connect_neon(
    &std::env::var("NEON_POOLED_DATABASE_URL")?,
    &std::env::var("NEON_DIRECT_DATABASE_URL")?,
    10,
)
.await?;
# Ok(())
# }
```

The Neon constructor enforces certificate/hostname verification and scale-to-zero-friendly pooling.
`aequora-store-postgres` retries `55P03` scope sequence upsert contention after rollback and emits
correlated failed Tx B observability metrics.

### Axum/HTTP boundary

The Axum integration exposes:

```text
POST /sync/v1/exchange            bounded incremental push/pull
POST /sync/v1/bootstrap           resumable snapshot bootstrap
POST /sync/v1/snapshot-installed  snapshot install confirmation (when recovery is enabled)
GET  /sync/v1/health              compatibility liveness alias
GET  /sync/v1/health/live         process liveness
GET  /sync/v1/ready               readiness alias
GET  /sync/v1/health/ready        bounded dependency readiness
```

The host application must authenticate JWT/session/mTLS credentials and insert a verified
`AuthContext` before these routes. Aequora then enforces tenant admission, rate limits, body and
decompression bounds, request deadlines, readiness, and graceful draining.

## Strict runtime configuration

`AequoraConfig` parses secret-free RON with `deny_unknown_fields`, non-zero bounds, and cross-field
validation. The same configuration maps into client, server, HTTP, QUIC, compute, and coordinator
settings.

```ron
(
    protocol: (minimum_version: 1, version: 1),
    push: (
        max_operations: 128,
        max_bytes: 1048576,
        max_wait_ms: 150,
    ),
    pull: (max_events: 1024, max_bytes: 4194304),
    retry: (
        max_attempts: 5,
        initial_ms: 500,
        max_ms: 30000,
        multiplier: 2,
        jitter_percent: 20,
        max_exchanges_per_sync: 1024,
    ),
    coordinator: (
        channel_capacity: 32,
        periodic_interval_ms: Some(30000),
        sync_on_start: true,
    ),
    operational: (
        max_in_flight_requests: 256,
        max_in_flight_per_tenant: 64,
        tenant_requests_per_second: 64,
        tenant_request_burst: 128,
        max_rate_limit_tenants: 4096,
        rate_limit_idle_timeout_ms: 300000,
        body_read_timeout_ms: 15000,
        request_timeout_ms: 30000,
        readiness_timeout_ms: 2000,
        drain_timeout_ms: 30000,
        retry_after_seconds: 1,
    ),
)
```

Database URLs, access tokens, and TLS keys do not belong in this object.

### Storage Adapter SDK & Cross-Platform Engine

Aequora decouples storage engines through `aequora-adapter-sdk` and `aequora-store`. The store crate defines transactional outbox contracts and exposes `storage_core`, `storage_profile`, `storage_maintenance`, `storage_backup`, `storage_encryption`, `storage_conformance`, and `blob_store` as public modules.

### Mobile & Desktop Runtimes

- **Mobile runtime**. `aequora-mobile` provides lifecycle, scheduling, and binding contracts with target-gated Android and iOS modules.
- **Desktop runtime**. `aequora-desktop` provides lifecycle, agent IPC, signed updates, and target-gated Linux, Windows, and macOS modules.

The Dioxus integration is archived under
[`archive/aequora-dioxus`](archive/aequora-dioxus/Cargo.toml).

### Configuration, Secrets, Policy & Feature Flags

`aequora-config` (via `Secret<T>` and Part 43 policy schemas) pairs with `aequora-security`
(via `RuntimePolicy`) to enforce:
- Secret-free RON configuration schemas validated at compile/boot time.
- Isolated out-of-band secret resolution (environment, file, or cloud secret managers).
- Dynamic tenant admission policies and feature flag evaluations without modifying application code.

### Benchmarking, Workload Modeling & Capacity Headroom

- **Workload Modeling (`aequora-workload`)**: Formal workload specifications, scenario definitions, arrival processes, and synthetic datasets.
- **Reproducible Benchmarking (`aequora_testkit::benchkit`)**: Immutable benchmark run manifests, hardware/environment fingerprinting, regression comparisons, and capacity headroom estimators.
- **Load Generation (`aequora_testkit::loadgen`)**: High-throughput synthetic load generation, virtual client orchestrators, and correctness assertions under concurrency.

### Supply Chain Security & Deployment Topologies

- **Supply Chain Governance (`aequora-supply-chain`)**: Automated SBOM generation (`RON` / CycloneDX), dependency license verification, capability-based risk scoring, and tamper-evident release provenance.
- **Deployment Topologies (`aequora-deployment`)**: Production deployment manifests and topology profiles for single-node, high-availability, multi-region, edge, and air-gapped operations. The systemd service units under `deploy/systemd/` use `LoadCredential` for managed credential delivery.

## Workspace map

The workspace contains 35 crates strictly bounded into 9 architectural layers managed via `aequora-dev`. The functional architecture layers are:

| Layer | Crates | Count | Description |
|---|---|:---:|---|
| **Foundation** | `aequora-workload`, `aequora-compute`, `aequora-macros`, `aequora-types` | 4 | Identifiers, schemas, invariants, scheduling, coordination, and workload specifications. |
| **Protocol Contracts** | `aequora-authority`, `aequora-codec`, `aequora-observability`, `aequora-protocol`, `aequora-registry`, `aequora-security` | 6 | AEQ1 wire types, codec and transport contracts, authority execution, security, and the durable registry. |
| **Domain Execution** | `aequora-release`, `aequora-diagnostics`, `aequora-supply-chain` | 3 | Conflict policies, change feeds, storage metadata, release signing, and supply-chain governance. |
| **Storage Contracts** | `aequora-adapter-sdk`, `aequora-profile`, `aequora-store` | 3 | Persistence, adapters, consistency profiles, and certification. |
| **Sync Engines** | `aequora-client`, `aequora-live`, `aequora-server` | 3 | Local-first client and authoritative server runtimes, bootstrap, live hints, and CRDTs. |
| **Physical Adapters** | `aequora-store-postgres`, `aequora-store-sqlite`, `aequora-store-stoolap` | 3 | Official persistence implementations: embedded Stoolap replica, portable SQLite replica, and enterprise PostgreSQL/Neon authority. |
| **Integration Platform** | `aequora-axum`, `aequora-config`, `aequora-deployment`, `aequora-desktop`, `aequora-http`, `aequora-legacy-api`, `aequora-mobile`, `aequora-quic` | 8 | Gateways, deployment and configuration, and desktop and mobile runtimes. |
| **Applications** | `aequora`, `aequora-cli` | 2 | Public Rust SDK facade and developer CLI, including the registry command. |
| **Tooling & Verification** | `xtask`, `aequora-dev`, `aequora-testkit` | 3 | Architecture policy checks, simulation, model verification, load generation, and benchmarking. |

The CLI package provides both `aequora` and `aequora-registry`. Run registry verification with
`cargo run -p aequora-cli --bin aequora-registry -- verify .`. Test tools live under
`aequora_testkit::{model, loadgen, benchkit, certification}`.

Run `cargo run -q -p aequora-dev -- summary` for the live workspace graph,
`cargo run -q -p aequora-dev -- graph aequora-client` for one crate's dependency direction, or
`cargo run -q -p aequora-dev -- architecture check` / `architecture map` for layer policy checks
and the declared dependency map.
Use `cargo run -q -p aequora-dev -- coordination|scheduler|scope|live explain` (and `status` where
supported) for runtime contract diagnostics.
Use `cargo run -q -p aequora-dev -- profile list`, `profile explain <kind>`, `profile verify
<manifest.ron>`, or `profile compare <old.ron> <new.ron>` for profile governance.
Use `cargo run -q -p aequora-dev -- replay explain`, `replay verify <bundle.ron>`, or `replay
inspect <bundle.ron>` for payload-free deterministic replay diagnostics.
Use `cargo run -q -p aequora-dev -- audit explain`, `audit verify <chain.ron>`, or `audit
inspect <chain.ron>` for payload-free audit architecture and chain-integrity diagnostics.
Use `cargo run -q -p aequora-dev -- governance explain` or `governance verify
<erasure-plan.ron>` for read-only lifecycle diagnostics.
Use `cargo run -q -p aequora-dev -- crypto policy` or `crypto registry-verify
<root-and-registry.ron>` for secret-free cryptographic policy and trust diagnostics.
Use `cargo run -q -p aequora-dev -- performance explain`, `performance profile <name>`,
`performance workload-verify <workload.ron>`, or `performance compare <baseline.ron>
<candidate.ron>` for Part 19 memory budgets and reproducible regression diagnostics.
Part 20 resource policy is available under `aequora_client::resources` (and re-exported in
`aequora_client::prelude`); applications select a
`ClientResourceProfile`, feed coarse platform signals through `PlatformResourceMonitor`, and retain
durable work while admission reduces or defers bounded units.
Part 21 compatibility policy is available under `aequora_protocol::compat`; the runtime-neutral
negotiator selects a server-governed session profile, rejects security/semantic downgrades, and
keeps protocol, authority epoch, operation schema, snapshot schema, and local-store versions
independent. Use `aequora compat show`, `compat matrix`, `compat deprecated`, `compat check-client`,
or `compat registry` for read-only release diagnostics.

Payload-free built-in adapter diagnostics are available without database credentials:

```bash
cargo run -q -p aequora-cli -- doctor adapters
cargo run -q -p aequora-cli -- inspect adapters
cargo run -q -p aequora-cli -- inspect adapter stoolap
cargo run -q -p aequora-cli -- inspect adapter sqlite
cargo run -q -p aequora-cli -- verify pair stoolap postgresql
cargo run -q -p aequora-cli -- verify pair sqlite postgresql
cargo run -q -p aequora-cli -- verify export ./export.postcard ./schema.ron
cargo run -q -p aequora-cli -- verify model
cargo run -q -p aequora-cli -- verify trace ./failure.ron
cargo run -q -p aequora-cli -- compat registry
cargo run -q -p aequora-cli -- bench list
cargo run -q -p aequora-cli -- load run ./workload.ron
cargo run -q -p aequora-cli -- capacity estimate ./workload.ron
cargo run -q -p aequora-cli -- supply-chain summary ./policy.ron
cargo run -q -p aequora-cli -- init ./my-aequora-client client
```

## Verification

Cargo defaults to `.cargo/tmp` for temporary files on hosts that use `TMPDIR`. An explicitly
set `TMPDIR` takes precedence.

Repository automation runs through `cargo xtask`. Use `cargo xtask check list` to
list gates, `cargo xtask check <name>` to run one, and `cargo xtask check all` to run
the full suite. Gate rules are in [architecture/checks](architecture/checks).
The database matrix, chaos scenarios, and publish allowlist also use RON.

```bash
cargo xtask publish --plan
cargo xtask supply-chain
cargo xtask rag query "authoritative transaction idempotency"
```

The normal release gates are:

```bash
cargo fmt --all -- --check
cargo +1.100.0 check --workspace --all-targets --all-features --locked
cargo run -q -p aequora-dev --locked -- check
cargo xtask check database-neutrality
cargo xtask check performance
cargo xtask check client-resource
cargo xtask check benchmarking
cargo xtask check supply-chain
cargo xtask check deployment
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-features --locked
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo bench -p aequora-testkit --bench core_pipeline --no-run --locked
cargo package --workspace --no-verify --locked
git diff --check
```

The live PostgreSQL/Neon suites run only when their URLs are configured:

```bash
AEQUORA_TEST_POSTGRES_URL='postgres://...' \
    cargo test -p aequora-store-postgres --test postgres_live --locked

AEQUORA_TEST_POSTGRES_URL='postgres://...' \
    cargo test -p aequora --test database_neutrality_live --all-features --locked
```

Neon requires both `AEQUORA_TEST_NEON_POOLED_URL` and `AEQUORA_TEST_NEON_DIRECT_URL`. A test that
skips because these variables are absent is not a current live-database proof.

CI also builds all fuzz targets, the Criterion harness, all runnable examples, and every
publishable package.

## Local retrieval-first developer workflow

The repository includes RTK, semantic RAG, Octocode configuration, and Guppy dependency checks to
keep automated development context bounded:

```bash
# Index after material refactors
cargo xtask rag index

# Retrieve architectural or semantic context
cargo xtask rag query "authoritative transaction idempotency"

# Find exact identifiers or policy strings
rtk rg "TransactionCapabilityProvider" crates

# Inspect dependency direction
cargo run -q -p aequora-dev -- graph aequora-store-postgres

# Enforce architecture
cargo run -q -p aequora-dev -- check
```

See [Local AI context](docs/local-ai-context.md), [AGENTS.md](AGENTS.md), and [RTK.md](RTK.md).
The local RAG index and Octocode cache are ignored; only their portable scripts/configuration are
versioned.

## Project status

The repository-owned implementation described by the `sys-arch/` specifications, `plan.md`,
`ACID.md`, and `enterprise.md` is present in
code, migrations, public contracts, real Stoolap tests, deterministic simulations, model/property
tests, HTTP/QUIC integration tests, and environment-gated PostgreSQL/Neon suites.

Production acceptance remains deployment-specific. Before calling a deployment complete, run the
live database suites with real credentials and prove TLS, backup restoration, capacity, monitoring,
and graceful rollout/drain against the actual infrastructure.

## License

Licensed under the [MIT License](LICENSE-MIT).
