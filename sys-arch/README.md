# Aequora System Architecture Wiki

Welcome to the **Aequora System Architecture Wiki**. This repository contains 49 active numbered architecture specifications for the Aequora distributed synchronization engine across 11 architectural tiers.

---

The [retention and supervision evidence](../plan.md#fenced-file-retention-and-supervised-hosts) covers physical copies, service readiness, load and hosted qualification.
The [rotation and load record](../plan.md#credential-rotation-writer-fencing-and-measured-load) documents staged host credentials, PostgreSQL writer fencing, return routing and independent workload readback.
The [signed coverage and release trials](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials) include authority-scoped approval, retention pin rollover, static fleet preflight units, application routing and the paced and unpaced release results.
The [provider and recovery record](../plan.md#december-27-provider-custody-and-recovery) links the signed approvals, receipt checks and restore drill.
The [host admission and cutover record](../plan.md#december-27-signed-host-admission-and-cutover) records earlier deployments and capacity limits.
The [implementation plan](../plan.md#implementation-status) maps every active part to its report
The [scope contention and load record](../plan.md#scope-locks-and-load-qualification) tracks the PostgreSQL replay contract, shared tenant budget, correlated Tx B failures and local qualification results.
The [ARM64 host record](../plan.md#arm64-host-qualification) covers grant replacement, domain fixtures, authority restore and four qualifying load runs on the supplied host.
The [managed credential and load results](../plan.md#managed-credentials-and-bounded-load) cover service admission, physical read-route reversal, CLI verification and PostgreSQL load with cold reconciliation.
The [tenant pacing and staged approval results](../plan.md#tenant-pacing-and-staged-approval-checks) cover task review, provider credentials, credential delivery, witness checks and the original release profiles.
and remaining work. Specification checklists describe acceptance criteria. The root specifications are [ACID](../ACID.md),
[database interoperability](../database-interoperability.md), and [enterprise](../enterprise.md). Their reports are [ACID compliance](../docs/acid-compliance.md), [database interoperability](../docs/database-interoperability-completion.md), and [enterprise completion](../docs/enterprise-completion.md).

## 📑 Table of Contents

### 🧩 Tier 1: Core Foundations & Correctness
*Formal invariants, causal event lineage, anti-entropy self-repair, and offline queue compaction.*

- **[Part 01: Formal Correctness, Invariants, Model Checking, and Deterministic Simulation](01-formal-correctness.md)**  
  Executable invariant registry, state machine model checking, fault injection, and deterministic simulation harness. [Implementation evidence and remaining integrations](../docs/formal-correctness-completion.md).
- **[Part 02: Causality, Dependency, Provenance, and Event Lineage Architecture](02-causality-provenance-lineage.md)**  
  Lamport clocks, hybrid logical timestamps (HLC), dependency DAGs, causal cut consistency, and lineage tracking. [Implementation evidence and remaining integrations](../docs/causality-provenance-completion.md).
- **[Part 03: Anti-Entropy, Integrity Verification, Divergence Detection, and Self-Repair](03-anti-entropy-self-repair.md)**  
  Merkle tree range exchange, cryptographic state fingerprints, divergence resolution, and continuous self-repair protocols. [Implementation evidence and remaining integrations](../docs/anti-entropy-self-repair-completion.md).
- **[Part 04: Offline Operation Compaction, Coalescing, Rebase, and Queue Optimization](04-offline-compaction-rebase.md)**  
  Local operation log compaction, redundant write coalescing, timeline rebasing, and queue footprint minimization. [Implementation evidence and remaining integrations](../docs/offline-compaction-rebase-completion.md).

---

### 🔄 Tier 2: Local Coordination & Scheduling
*Multi-process coordinator election, QoS adaptive scheduling, dynamic dataset scopes, and live push.*

- **[Part 05: Local Multi-Process, Multi-Window, and Coordinator Election Architecture](05-local-multiprocess-coordination.md)**  
  Shared storage locking, single-coordinator election across tabs/processes, IPC notification channels, and leader failover. [Implementation evidence and remaining integrations](../docs/local-multiprocess-coordination-completion.md).
- **[Part 06: Adaptive Sync Scheduler and Quality-of-Service Architecture](06-adaptive-sync-scheduler-qos.md)**  
  Priority queuing, dynamic rate adaptation, battery/network-aware sync policies, and latency-vs-throughput trade-offs. [Implementation evidence and remaining integrations](../docs/adaptive-sync-scheduler-qos-completion.md).
- **[Part 07: Subscription, Scope, Filter, and Dynamic Dataset Architecture](07-subscription-scope-dynamic-dataset.md)**  
  Partial sync subscriptions, parameterized view filters, dynamic scope expansion, and authorization boundary enforcement. [Implementation evidence and remaining integrations](../docs/subscription-scope-dynamic-dataset-completion.md).
- **[Part 08: Live Sync, Push Hints, Presence, and Near-Real-Time Delivery Architecture](08-live-sync-push-presence.md)**  
  WebSocket/QUIC live push notifications, ephemeral presence indicators, fast invalidation hints, and fallback mechanisms. [Implementation evidence and remaining integrations](../docs/live-sync-push-presence-completion.md).

---

### ⚡ Tier 3: Data Transfer & Execution
*Bulk migration, streaming snapshots, operation consistency profiles, and deterministic replay.*

- **[Part 09: Bulk Import, Export, Seed, and Initial Migration Architecture](09-bulk-import-export-seed-migration.md)**  
  High-throughput batch ingest, transactional seeding, legacy dataset migration, and baseline verification. [Implementation evidence and remaining integrations](../docs/bulk-import-export-seed-migration-completion.md).
- **[Part 10: Large Snapshot, Streaming Bootstrap, and Resumable Transfer Architecture](10-large-snapshot-streaming-bootstrap.md)**  
  Chunked snapshot transmission, out-of-band artifact transfer, resumable streaming, and cold-replica bootstrap. [Implementation evidence and remaining integrations](../docs/large-snapshot-streaming-bootstrap-completion.md).
- **[Part 11: Operation Semantics, Aggregate Policies, and Consistency Profiles](11-operation-semantics-consistency-profiles.md)**  
  CRDT vs operational transformation semantics, multi-key transaction boundaries, and customizable consistency profiles. [Implementation evidence and remaining integrations](../docs/operation-semantics-consistency-profiles-completion.md).
- **[Part 12: Deterministic Domain Execution, Replay, and Reproducibility Architecture](12-deterministic-execution-replay.md)**  
  Hermetic domain handlers, recorded input replay, time-travel debugging, and bit-identical verification. [Implementation evidence and remaining integrations](../docs/deterministic-execution-replay-completion.md).

---

### 🔐 Tier 4: Audit, Governance & Security
*Data provenance, retention/erasure lifecycle, end-to-end cryptographic encryption, and failover.*

- **[Part 13: Data Provenance, Auditability, and Explainability Architecture](13-data-provenance-auditability-explainability.md)**  
  Tamper-evident audit logs, cryptographic signatures, historical state explainability, and actor attribution. [Implementation evidence and remaining integrations](../docs/data-provenance-auditability-explainability-completion.md).
- **[Part 14: Data Governance, Retention, Legal Hold, Erasure, and Lifecycle Architecture](14-data-governance-retention-erasure.md)**  
  GDPR/CCPA right-to-be-forgotten erasure cascades, legal hold fences, tombstone expiration, and typed tenant/scope/entity historical classification and bounded snapshot passes. [Implementation evidence and remaining integrations](../docs/data-governance-retention-erasure-completion.md).
- **[Part 15: Cryptographic Integrity, Key Management, Signed Artifacts, and E2E Payload Protection](15-cryptographic-integrity-key-management-e2e.md)**  
  Zero-knowledge payload encryption, envelope encryption, asymmetric key rotation, and signed transaction envelopes. [Implementation evidence and remaining integrations](../docs/cryptographic-integrity-key-management-e2e-completion.md).
- **[Part 16: Authority Failover, Timeline Epochs, Fork Detection, and Disaster Promotion](16-authority-failover-timeline-epochs-fork-detection.md)**  
  Authoritative epoch transitions, split-brain fork prevention, and reviewed normal/forced promotion dispatch, durable control-plane receipts and private provider ingress for physical fencing, candidate verification and routing. [Implementation evidence and remaining integrations](../docs/authority-failover-timeline-epochs-fork-detection-completion.md).

---

### 🚀 Tier 5: Scale & High Performance
*Multi-region topologies, backpressure flow control, memory zero-copy boundaries, and embedded clients.*

- **[Part 17: Multi-Region Read Architecture and Future Single-Writer Global Deployment](17-multi-region-read-single-writer-global.md)**  
  Edge read replicas, asynchronous authority replication, global routing, and geographic latency optimization. [Implementation evidence and remaining integrations](../docs/multi-region-read-single-writer-global-completion.md).
- **[Part 18: Backpressure, Admission Control, Fairness, and Overload Architecture](18-backpressure-admission-fairness-overload.md)**  
  Token bucket rate limiting, adaptive load shedding, fair-share multi-tenant quotas, and memory watermark throttling. [Implementation evidence and remaining integrations](../docs/backpressure-admission-fairness-overload-completion.md).
- **[Part 19: Performance Engineering, Memory Architecture, and Zero-Copy Boundaries](19-performance-engineering-memory-architecture.md)**  
  SIMD acceleration, memory-mapped ring buffers, arena allocation, zero-copy protocol framing, and cache efficiency. [Implementation evidence and remaining integrations](../docs/performance-engineering-memory-architecture-completion.md).
- **[Part 20: Resource-Constrained Client Architecture](20-resource-constrained-client-architecture.md)**  
  Wasm/embedded footprints, low-power sleep modes, storage budget eviction, and mobile memory constraints. [Implementation evidence and remaining integrations](../docs/resource-constrained-client-architecture-completion.md).

---

### 🛠️ Tier 6: Protocols, Metadata & Workflows
*Protocol evolution, metadata persistence, durable workflows, and administrative control.*

- **[Part 21: Protocol Negotiation, Compatibility Governance, and Evolution Architecture](21-protocol-negotiation-compatibility-governance.md)**  
  Schema version handshakes, backward/forward protocol compatibility, semantic feature flags, and deprecation cycles. [Implementation evidence and remaining integrations](../docs/protocol-negotiation-compatibility-governance-completion.md).
- **[Part 22: Sync Metadata Schema and Internal Persistence Specification](22-sync-metadata-schema-internal-persistence.md)**  
  Database storage schemas, indexes, change-log tables, state vector representations, and database neutrality. [Implementation evidence and remaining integrations](../docs/sync-metadata-schema-internal-persistence-completion.md).
- **[Part 23: Background Jobs, Durable Workflows, and Side-Effect Engine Architecture](23-background-jobs-durable-workflows-side-effects.md)**  
  Transactional outbox patterns, idempotent task execution, recurring schedules, external webhook triggers, and durable saga workflows. [PostgreSQL worker registration, polling and lookup-only recovery](../docs/background-jobs-durable-workflows-side-effects-completion.md).
- **[Part 24: Operational Control Plane and Admin API Architecture](24-operational-control-plane-admin-api.md)**  
  Cluster topology management, client session inspection, live configuration toggles, and metrics endpoints. [Durable PostgreSQL admin evidence](../docs/operational-control-plane-admin-api-completion.md).

---

### 🔍 Tier 7: Diagnostics, Governance & Conformance
*Reproducible diagnostics, legacy migration, threat models, change feeds, schema governance, and certification.*

- **[Part 25: Diagnostics, Forensics, and Reproducible Incident Bundle Architecture](25-diagnostics-forensics-reproducible-incident-bundles.md)**  
  Bounded tenant flight-recorder, runtime, isolated replay and independently authorized external metadata evidence, sanitized incident bundle export, deterministic post-mortem replay, and crash dumps. [Implementation evidence and remaining integrations](../docs/diagnostics-forensics-reproducible-incident-bundles-completion.md).
- **[Part 26: Legacy Application Compatibility and Incremental Adoption Architecture](26-legacy-application-compatibility-incremental-adoption.md)**  
  Dual-write bridge adapters, legacy SQL interception, shadow mode sync, and zero-downtime migration paths. [Implementation evidence and remaining integrations](../docs/legacy-application-compatibility-incremental-adoption-completion.md).
- **[Part 27: Dedicated Security Threat Model and Abuse Resistance Architecture](27-security-threat-model-abuse-resistance.md)**  
  Threat vectors, Byzantine fault mitigations, rate exhaustion defenses, Sybil protections, and penetration test guidelines. [Implementation evidence and remaining integrations](../docs/security-threat-model-abuse-resistance-completion.md).
- **[Part 28: Multi-Consumer Change Feed Architecture](28-multi-consumer-change-feed-architecture.md)**  
  Consumer offsets, transactional projections, verified archive classification and replay, and ordered cross-scope broker handoff. [Implementation evidence and remaining integrations](../docs/multi-consumer-change-feed-completion.md).
- **[Part 29: Schema, Operation Registry, and Developer Governance Architecture](29-schema-operation-registry-developer-governance.md)**  
  Schema registry contracts, automated linting, CI/CD breaking change detection, and developer SDK tooling. [Implementation evidence and remaining integrations](../docs/schema-operation-registry-developer-governance-completion.md).
- **[Part 30: Certification, Conformance, and Ecosystem Architecture](30-certification-conformance-ecosystem-architecture.md)**  
  Automated compliance test suites, standard reference benchmarks, plug-in provider certification, and ecosystem packaging. [Implementation evidence and remaining integrations](../docs/certification-conformance-ecosystem-completion.md).

---

### 🧩 Tier 8: Platform, SDK & Concrete Integrations
*Reference crate boundaries, public SDKs, physical storage adapters, and production transport composition.*

- **[Part 31: Android and iOS Mobile Runtime Platform Architecture](31-android-ios-mobile-runtime-platform-architecture.md)**
  Mobile lifecycle, background scheduling, platform bridges, ABI stability, and constrained execution. [Implementation evidence and remaining integrations](../docs/android-ios-mobile-runtime-platform-completion.md).
- **[Part 32: Linux, Windows, and macOS Desktop Runtime Architecture](32-linux-windows-macos-desktop-runtime-architecture.md)**
  In-process and agent modes, IPC framing, lifecycle integration, upgrades, and platform isolation. [Implementation evidence and remaining integrations](../docs/linux-windows-macos-desktop-runtime-completion.md).
- **[Part 33: Cross-Platform Local Storage Architecture](33-cross-platform-local-storage-mobile-desktop-architecture.md)**
  Portable local persistence contracts, staging, clone safety, encryption, and platform certification. [Implementation evidence and remaining integrations](../docs/cross-platform-local-storage-completion.md).
- **[Part 34: Reference Implementation Workspace and Crate Boundaries](34-reference-implementation-workspace-crate-boundary-architecture.md)**
  Executable dependency direction, feature ownership, composition roots, and workspace governance. [Implementation evidence and remaining integrations](../docs/reference-implementation-workspace-boundaries-completion.md).
- **[Part 35: Public Rust API and SDK Stability Architecture](35-public-rust-api-sdk-stability-architecture.md)**
  Stable client/server APIs, extension points, cancellation semantics, and semver automation. [Implementation evidence and remaining integrations](../docs/public-rust-sdk-completion.md).
- **[Part 36: Storage Adapter SDK and Official Adapter Architecture](36-storage-adapter-sdk-official-adapter-architecture.md)**
  Neutral adapter contracts, capability manifests, conformance, and official support claims. [Implementation evidence and remaining integrations](../docs/storage-adapter-sdk-completion.md).
- **[Part 37: PostgreSQL and Neon Authoritative Adapter Architecture](37-postgresql-neon-authoritative-adapter-detailed-architecture.md)**
  Transactional authority, ledger, journal, restore epochs, retention, and
  [hosted Neon qualification](../docs/postgresql-neon-authority-completion.md#hosted-neon-qualification).
- **[Part 38: Stoolap Embedded Local Persistence Architecture](38-stoolap-embedded-local-replica-client-persistence-architecture.md)**
  Atomic local intent, reconciliation, recovery, fencing, storage pressure, and
  [PostgreSQL and Neon pairing evidence](../docs/stoolap-local-persistence-completion.md#completed-verification).
- **[Part 39: Axum Server Integration and Middleware Architecture](39-axum-server-integration-middleware-architecture.md)**
  Routes, authentication, bounded request processing, admission, errors, health, and graceful shutdown. [Implementation evidence and remaining integrations](../docs/axum-server-integration-completion.md).
- **Part 40 (removed).** [Archived Dioxus integration](../docs/dioxus-client-integration-completion.md).

---

### 🛠️ Tier 9: Developer Experience, Toolchain & Configuration Governance
*Developer CLI, local replica adapters, and strict runtime configuration.*

- **[Part 41: CLI, Developer Toolchain, Inspection, Verification, and Migration](41-cli-developer-toolchain-architecture.md)**  
  Developer toolchain, adapter inspection, schema verification, trace replay, and operational dev diagnostics. [Implementation evidence and remaining integrations](../docs/cli-developer-toolchain-completion.md).
- **[Part 42: SQLite Embedded Local Replica Adapter Architecture](42-sqlite-embedded-local-adapter-architecture.md)**  
  Official portable embedded replica for desktop, Android, and iOS implementing the unified storage contract. Further SQLite implementation is on hold. [Implementation evidence and remaining integrations](../docs/sqlite-local-adapter-completion.md).
- **[Part 43: Configuration, Secrets, Environment Profiles, Runtime Policy, and Feature-Flag Architecture](43-configuration-secrets-environment-profiles-runtime-policy-feature-flags-architecture.md)**  
  Strict secret-free RON configuration, out-of-band secret resolution, runtime policy engine, and feature flags. [Implementation evidence and remaining integrations](../docs/configuration-secrets-runtime-policy-feature-flags-completion.md).

---

### 🌐 Tier 10: Production Operations, Delivery & Observability
*Release packaging, production deployment topologies, comprehensive telemetry, and capacity planning.*

- **[Part 44: Packaging, Distribution, Release Engineering, Artifact Signing, and Update Channels](44-packaging-distribution-release-engineering-artifact-signing-update-channels-cross-platform-delivery-architecture.md)**  
  Hermetic packaging, cryptographic artifact signing, update channels, reproducible builds, and cross-platform delivery. [Implementation evidence and remaining integrations](../docs/packaging-distribution-release-engineering-completion.md).
- **[Part 45: Deployment Topologies, Single-Node, HA, Multi-Region, Edge, and Air-Gapped Environments](45-deployment-topologies-single-node-ha-multi-region-edge-enterprise-air-gapped-operational-environment-architecture.md)**  
  Single-node, high-availability, multi-region edge, enterprise, and air-gapped environment topologies. [Implementation evidence and remaining integrations](../docs/deployment-topologies-completion.md).
- **[Part 46: Observability Implementation, Metrics, Distributed Tracing, Logging, SLOs, and Alerting](46-observability-metrics-tracing-logging-slos-alerting-production-telemetry-architecture.md)**  
  Payload-free distributed tracing, Prometheus metrics, structured logging, service level objectives, and alerting. [Implementation evidence and remaining integrations](../docs/observability-production-telemetry-completion.md).
- **[Part 47: Benchmarking, Performance Regression, Capacity Planning, and Workload Modeling](47-benchmarking-performance-regression-capacity-planning-workload-modeling-scalability-testing-production-sizing-architecture.md)**  
  Standard workload modeling, performance regression suites, throughput sizing, and scalability boundaries. [Implementation evidence and remaining integrations](../docs/benchmarking-capacity-planning-completion.md).

---

### 🏆 Tier 11: Release Verification, Supply Chain & Productization
*Quality verification infrastructure, dependency risk governance, and GA production readiness.*

- **[Part 48: Testkit, Verification Infrastructure, Fault Injection, and Release Quality Gates](48-testkit-verification-fault-injection-property-model-integration-e2e-release-quality-gates-architecture.md)**  
  Verification infrastructure, fault injection harnesses, property and model checking, and release quality gates. [Implementation evidence and remaining integrations](../docs/testkit-verification-quality-gates-completion.md).
- **[Part 49: Licensing, Dependency Policy, Supply-Chain Security, Crate Governance, and SBOM](49-licensing-dependency-policy-supply-chain-security-crate-governance-sbom-reproducible-builds-third-party-risk-architecture.md)**  
  Third-party risk management, crate governance, license compliance, Software Bill of Materials, and reproducible builds. [Implementation evidence and remaining integrations](../docs/supply-chain-governance-completion.md).
- **[Part 50: Aequora v1 Scope, Productization Plan, Milestones, and GA Exit Criteria](50-aequora-v1-scope-productization-milestones-production-readiness-release-candidate-ga-long-term-evolution-architecture.md)**  
  Productization roadmap, milestone gates, release candidate checklist, GA criteria, and long-term evolution.

  Implementation evidence: [Part 50 completion report](../docs/v1-productization-ga-completion.md).
