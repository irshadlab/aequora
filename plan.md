# Aequora implementation plan

## Document ownership

The `sys-arch/` documents are the authoritative system-architecture and design specifications.
They contain the detailed protocol, data, security, performance, deployment, and operational
design. This file intentionally does not copy that design.

`plan.md` is limited to implementation sequencing, status, acceptance evidence, and repository
workflow. When architecture changes, update the applicable `sys-arch/*.md` document first; add
only a short status or link here.

Completion evidence lives in the relevant `docs/*-completion.md` reports. Those reports record
what is executable in this repository and which application or deployment responsibilities remain
outside the reusable core.

## Architecture authority index

| Part | Authoritative specification |
|---:|---|
| 01 | [Formal correctness](sys-arch/01-formal-correctness.md) |
| 02 | [Causality, provenance, and lineage](sys-arch/02-causality-provenance-lineage.md) |
| 03 | [Anti-entropy and self-repair](sys-arch/03-anti-entropy-self-repair.md) |
| 04 | [Offline compaction and rebase](sys-arch/04-offline-compaction-rebase.md) |
| 05 | [Local multiprocess coordination](sys-arch/05-local-multiprocess-coordination.md) |
| 06 | [Adaptive sync scheduler and QoS](sys-arch/06-adaptive-sync-scheduler-qos.md) |
| 07 | [Subscription scope and dynamic dataset](sys-arch/07-subscription-scope-dynamic-dataset.md) |
| 08 | [Live sync, push, and presence](sys-arch/08-live-sync-push-presence.md) |
| 09 | [Bulk import, export, seed, and migration](sys-arch/09-bulk-import-export-seed-migration.md) |
| 10 | [Large snapshot streaming and bootstrap](sys-arch/10-large-snapshot-streaming-bootstrap.md) |
| 11 | [Operation semantics and consistency profiles](sys-arch/11-operation-semantics-consistency-profiles.md) |
| 12 | [Deterministic execution and replay](sys-arch/12-deterministic-execution-replay.md) |
| 13 | [Data provenance, auditability, and explainability](sys-arch/13-data-provenance-auditability-explainability.md) |
| 14 | [Data governance, retention, and erasure](sys-arch/14-data-governance-retention-erasure.md) |
| 15 | [Cryptographic integrity, key management, and E2E](sys-arch/15-cryptographic-integrity-key-management-e2e.md) |
| 16 | [Authority failover, epochs, and fork detection](sys-arch/16-authority-failover-timeline-epochs-fork-detection.md) |
| 17 | [Multi-region reads and single-writer global architecture](sys-arch/17-multi-region-read-single-writer-global.md) |
| 18 | [Backpressure, admission, fairness, and overload](sys-arch/18-backpressure-admission-fairness-overload.md) |
| 19 | [Performance engineering and memory architecture](sys-arch/19-performance-engineering-memory-architecture.md) |
| 20 | [Resource-constrained client architecture](sys-arch/20-resource-constrained-client-architecture.md) |
| 21 | [Protocol negotiation and compatibility governance](sys-arch/21-protocol-negotiation-compatibility-governance.md) |
| 22 | [Sync metadata schema and internal persistence](sys-arch/22-sync-metadata-schema-internal-persistence.md) |
| 23 | [Background jobs, durable workflows, and side effects](sys-arch/23-background-jobs-durable-workflows-side-effects.md) |
| 24 | [Operational control plane and admin API](sys-arch/24-operational-control-plane-admin-api.md) |
| 25 | [Diagnostics, forensics, and incident bundles](sys-arch/25-diagnostics-forensics-reproducible-incident-bundles.md) |
| 26 | [Legacy application compatibility](sys-arch/26-legacy-application-compatibility-incremental-adoption.md) |
| 27 | [Security threat model and abuse resistance](sys-arch/27-security-threat-model-abuse-resistance.md) |
| 28 | [Multi-consumer change feed](sys-arch/28-multi-consumer-change-feed-architecture.md) |
| 29 | [Schema, operation registry, and developer governance](sys-arch/29-schema-operation-registry-developer-governance.md) |
| 30 | [Certification and conformance ecosystem](sys-arch/30-certification-conformance-ecosystem-architecture.md) |
| 31 | [Android and iOS mobile runtime platform architecture](sys-arch/31-android-ios-mobile-runtime-platform-architecture.md) |
| 32 | [Linux, Windows, and macOS desktop runtime architecture](sys-arch/32-linux-windows-macos-desktop-runtime-architecture.md) |
| 33 | [Cross-platform local storage architecture](sys-arch/33-cross-platform-local-storage-mobile-desktop-architecture.md) |
| 34 | [Reference implementation and workspace crate boundaries](sys-arch/34-reference-implementation-workspace-crate-boundary-architecture.md) |
| 35 | [Public Rust API and SDK stability](sys-arch/35-public-rust-api-sdk-stability-architecture.md) |
| 36 | [Storage adapter SDK and official adapter architecture](sys-arch/36-storage-adapter-sdk-official-adapter-architecture.md) |
| 37 | [PostgreSQL/Neon authoritative adapter](sys-arch/37-postgresql-neon-authoritative-adapter-detailed-architecture.md) |
| 38 | [Stoolap embedded local persistence](sys-arch/38-stoolap-embedded-local-replica-client-persistence-architecture.md) |
| 39 | [Axum server integration and middleware](sys-arch/39-axum-server-integration-middleware-architecture.md) |
| 40 | Removed from the active architecture. [Archive record](docs/dioxus-client-integration-completion.md). |
| 41 | [CLI and developer toolchain](sys-arch/41-cli-developer-toolchain-architecture.md) |
| 42 | [SQLite embedded local adapter](sys-arch/42-sqlite-embedded-local-adapter-architecture.md) |
| 43 | [Configuration, secrets, runtime policy, and feature flags](sys-arch/43-configuration-secrets-environment-profiles-runtime-policy-feature-flags-architecture.md) |
| 44 | [Packaging, distribution, and release engineering](sys-arch/44-packaging-distribution-release-engineering-artifact-signing-update-channels-cross-platform-delivery-architecture.md) |
| 45 | [Deployment topologies and operational environments](sys-arch/45-deployment-topologies-single-node-ha-multi-region-edge-enterprise-air-gapped-operational-environment-architecture.md) |
| 46 | [Observability, metrics, tracing, logging, SLOs, and alerts](sys-arch/46-observability-metrics-tracing-logging-slos-alerting-production-telemetry-architecture.md) |
| 47 | [Benchmarking, regression, capacity planning, and sizing](sys-arch/47-benchmarking-performance-regression-capacity-planning-workload-modeling-scalability-testing-production-sizing-architecture.md) |
| 48 | [Testkit, verification, fault injection, and release quality gates](sys-arch/48-testkit-verification-fault-injection-property-model-integration-e2e-release-quality-gates-architecture.md) |
| 49 | [Licensing, dependency policy, and supply-chain security](sys-arch/49-licensing-dependency-policy-supply-chain-security-crate-governance-sbom-reproducible-builds-third-party-risk-architecture.md) |
| 50 | [v1 scope, productization milestones, readiness, RC, and GA](sys-arch/50-aequora-v1-scope-productization-milestones-production-readiness-release-candidate-ga-long-term-evolution-architecture.md) |

## Implementation status

The index covers 49 active numbered specifications plus the three root specifications.
Part 40 remains reserved for the archived integration. The evidence column identifies local
contracts. Test names refer to `aequora-testkit` unless a package is named. Gate names refer
to `cargo xtask check <name>`. The linked reports describe target acceptance and record the
difference between framework behavior and completed integrations.

| Tier | Part | Report | Focused evidence | Status and remaining work |
|---:|---:|---|---|---|
| 1 | 01 | [Part 01](docs/formal-correctness-completion.md) | `model_based, property_invariants` | Bounded model coverage. Live adapter and extended fault campaigns remain. |
| 1 | 02 | [Part 02](docs/causality-provenance-completion.md) | `audit_contracts, sync_invariants` | Application lineage declarations and live authority persistence evidence. |
| 1 | 03 | [Part 03](docs/anti-entropy-self-repair-completion.md) | `integrity_contracts` | Bounded PostgreSQL scans have durable job receipts and verified partition export; Stoolap verifies affected partition data and records exact repair receipts. PostgreSQL dispatches reviewed repairs to authenticated device bindings and verifies immutable completion receipts; Stoolap records durable action-bound post-repair evidence across cursor advancement. Concrete credential/scope enforcement and client transport remain. |
| 1 | 04 | [Part 04](docs/offline-compaction-rebase-completion.md) | `property_invariants, sync_invariants` | Domain-specific merge equivalence and crash recovery on shipped stores. |
| 2 | 05 | [Part 05](docs/local-multiprocess-coordination-completion.md) | `coordination_contracts` | Process takeover on supported filesystems and OS targets. |
| 2 | 06 | [Part 06](docs/adaptive-sync-scheduler-qos-completion.md) | `scheduler_contracts` | Platform signal and wake-up integration. Device power and carrier tests. |
| 2 | 07 | [Part 07](docs/subscription-scope-dynamic-dataset-completion.md) | `scope_contracts` | Reviewed device-scope and scope-generation barriers fence new writes until verified installation for each device binding; opt-in authenticated HTTP receipt delivery is implemented; migration 69 atomically replaces exact device/scope partition grants and checks them during authorization. Domain membership discovery, host provisioning and revocation cleanup remain. |
| 2 | 08 | [Part 08](docs/live-sync-push-presence-completion.md) | `live_contracts` | Host WebSocket, SSE and push bindings. Live broker and reconnect acceptance. |
| 3 | 09 | [Part 09](docs/bulk-import-export-seed-migration-completion.md) | `migration_contracts` | Bounded canonical export from an exact verified PostgreSQL snapshot now supports a trusted domain mapper. Migration 72 adds audited canonical snapshot export custody, expiry and reviewed hold-aware purge. Concrete source/sink mappings, external export retention, CDC catch-up, cutover rehearsal and throughput remain. |
| 3 | 10 | [Part 10](docs/large-snapshot-streaming-bootstrap-completion.md) | `large_bootstrap_contracts` | Atomic Stoolap installation receipts and reviewed PostgreSQL rebootstrap fencing. Authenticated HTTP installation delivery is available; host registration, object storage, scoped views and large live bootstrap remain. |
| 3 | 11 | [Part 11](docs/operation-semantics-consistency-profiles-completion.md) | `profile_contracts` | Application profile registration and transaction certification by adapter. |
| 3 | 12 | [Part 12](docs/deterministic-execution-replay-completion.md) | `replay_contracts` | Host retained state, handlers and committer. Native restart and incident evidence. |
| 4 | 13 | [Part 13](docs/data-provenance-auditability-explainability-completion.md) | `audit_contracts` | Bounded PostgreSQL audit metadata exports have audited access and reviewed expired-copy purge. Deployment-specific indexes, archives, anchors, key rotation and restore chains remain. |
| 4 | 14 | [Part 14](docs/data-governance-retention-erasure-completion.md) | `governance_contracts` | PostgreSQL tenant, entity and time-range holds fence compaction and snapshot expiry, and reviewed expired audit-export copy purge has exact receipts. Subject, data-class and legal-matter selectors conservatively fence tenant artifacts with exact reviewed release. Migration 70 stores digest-bound subject graphs and classified erasure planning rejects shared deletion and unclassified fields. External retention verification rejects duplicate or unregistered evidence and binds the exact approved purge. Migration 71 supports complete source-bound journal and snapshot subject coverage; migration 75 stages reviewed erasure work, fences normal Tx B and records exact completion receipts. Bounded journal/snapshot gap scans, reviewed command envelope construction, Tx B receipt recovery, and provider execution/lookup polling are available. Migration 76 adds verified archive classification and immutable coverage after compaction; domain erasure now has an application mapping/authorized command worker with receipt-first replay recovery. Exact application handler routing, bounded retained journal classification pages and complete root-bound retained snapshot classification are available. Typed tenant/scope/entity classification routing rechecks exact journal identity and snapshot root before publication. Bounded snapshot classification passes and the reference school attendance mapping are available. Classification of deployed data, other concrete domain handlers and physical retention remain. [Recent evidence](docs/data-governance-retention-erasure-completion.md#managed-credentials-and-bounded-load) Task and attendance owner-review fixtures passed. Deployed inventories require authorized signatures. |
| 4 | 15 | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md) | `crypto_contracts` | Verified key-destruction dispatch rejects unsafe evidence and mismatched provider receipts. Migration 75 adds reviewed durable key-destruction jobs and provider attempt receipts without requiring crypto-provider features. Reviewed signing-key rotation and compromise revocation use distinct admin permissions, independent approval, exact registry-transition evidence and durable jobs. Reviewed encryption-key rotation and rewrap use exact registry and inventory evidence, complete wrap counts and predecessor custody receipts. Physical KMS/HSM/OS operations, live provider qualification and propagation remain. [Recent evidence](docs/cryptographic-integrity-key-management-e2e-completion.md#managed-credentials-and-bounded-load) Managed staging and local Transit tests passed. Independent custody remains open. |
| 4 | 16 | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md) | `authority_contracts`, `postgres_epoch_witness` | Two local physical handoffs and separate witness recovery passed. Regional integrated cutover remains. [Recent evidence](docs/authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) Real socket fencing and a separate witness were exercised locally. Production cutover needs infrastructure receipts. |
| 5 | 17 | [Part 17](docs/multi-region-read-single-writer-global-completion.md) | `regional_contracts` | Durable non-writer regional drain excludes replica routing, region-pinned job claims and all claims from host-bound drained workers. RegionalHttpDrain applies trusted policy to listener admission and serve_with_lifecycle closes TCP admission and drains connections. Split sync pull, deployed topology polling and physical drain qualification remain. [Recent evidence](docs/multi-region-read-single-writer-global-completion.md#managed-credentials-and-bounded-load) A local read-only route failed over and rolled back. Regional isolation remains open. |
| 5 | 18 | [Part 18](docs/backpressure-admission-fairness-overload-completion.md) | `aequora-authority admission`, `postgres_live`, `axum-server` | Axum load sampler, PostgreSQL pool pressure, permit-backed dispatch, and optional-work brownout implemented. Host pressure sources and worker execution remain. [Recent evidence](docs/backpressure-admission-fairness-overload-completion.md#managed-credentials-and-bounded-load) [Shared tenant budget](#scope-locks-and-load-qualification) passed locally. Unpaced admission still fails zero-retry qualification. |
| 5 | 19 | [Part 19](docs/performance-engineering-memory-architecture-completion.md) | `performance` | Target-specific memory, query plans and throughput baselines. |
| 5 | 20 | [Part 20](docs/resource-constrained-client-architecture-completion.md) | `client-resource` | Native service bridges. Device background, power and storage pressure evidence. |
| 6 | 21 | [Part 21](docs/protocol-negotiation-compatibility-governance-completion.md) | `compatibility` | PostgreSQL publishes reviewed typed policies with exact fleet evidence and recovery receipts. Authenticated fleet observation, runtime reload, signing and rollout remain. |
| 6 | 22 | [Part 22](docs/sync-metadata-schema-internal-persistence-completion.md) | `metadata` | Physical mappings and conformance for each declared adapter profile. |
| 6 | 23 | [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md) | `jobs`, `postgres_jobs` | Bounded timer delivery, durable provider result replay, and maintenance-fenced PostgreSQL job claims. Snapshot and integrity job handlers and atomic descriptor registration are available. TokioJobWorkerHost supplies shared class capacity, clock, cadence and shutdown. Dedicated governance job registration and bounded external claim/execute/lookup/finish polling are implemented. Approved domain erasure maps and submits through its application pipeline; quarantined external governance and promotion jobs support receipt/attempt-bound reconciliation. Owned local/external worker group registration, shared capacity and bounded draining are implemented. Deployed worker registration, cadence, external credentials and application handlers remain. [Recent evidence](docs/background-jobs-durable-workflows-side-effects-completion.md#managed-credentials-and-bounded-load) The user manager admitted a signed worker. Production job rights, workload and supervision require fleet evidence. |
| 6 | 24 | [Part 24](docs/operational-control-plane-admin-api-completion.md) | `admin`, `postgres_admin`, `postgres_feed`, `postgres_jobs` | PostgreSQL enforces Tx B and job-claim maintenance gates and executes cancellation, quarantine, guarded retry, lookup-only reconciliation beyond the business deadline, device revocation, reviewed device-scope rebootstrap, reviewed scope-generation bumps with per-binding snapshot installation and exact recovery, tenant read-only and suspension, snapshot scheduling, publication verification, logical expiry, bounded integrity scan scheduling and recovery, device-bound integrity repair dispatch and authenticated receipt verification, tenant-wide and selector-based hold creation and reviewed release, bounded audit export and reviewed expired-copy purge, fleet-bound compatibility publication, reviewed regional drain admission, and planned dynamic-policy updates and rollback with exact recovery receipts. Authenticated recovery transport and binding checks, conservative subject/class/matter holds and regional listener admission are available. PostgreSQL opaque credentials, scope membership projections and classified erasure planning are available. Migrations 71–75 add historical subject coverage, audited snapshot export custody, external identity binding, promotion orchestration receipts and reviewed governance jobs. Reviewed signing-key rotation/revocation and domain erasure receipt recovery are implemented. Migrations 77–78 implement reviewed incident-bundle custody/access auditing and normal/forced promotion admin dispatch and completion verification. Receipt-bound job reconciliation supports both promotion and reviewed governance work. Private provider ingress includes bounded requests and exact bearer grant authorization. Deployed connection drain, listener configuration, provider and domain authorization remain. |
| 7 | 25 | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md) | `diagnostics` | Reviewed removal of two Linux copies passed. Provider retention, backup inventory and KMS qualification remain open. [Recent evidence](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#managed-credentials-and-bounded-load) The signed receipt tests exercised separate reader and writer roles. Independent retention enforcement remains open. |
| 7 | 26 | [Part 26](docs/legacy-application-compatibility-incremental-adoption-completion.md) | `legacy` | [Typed CLI verification](docs/legacy-application-compatibility-incremental-adoption-completion.md#managed-credentials-and-bounded-load) and seven adoption contracts passed. Application CDC, route translation, ownership wiring and shadow cutover evidence remain. |
| 7 | 27 | [Part 27](docs/security-threat-model-abuse-resistance-completion.md) | `security` | Generation-bound HTTP credentials recheck current PostgreSQL device and tenant admission. Migration 69 adds a digest-only opaque bearer verifier with expiry, revocation and binding checks. Migration 73 adds exact external identity binding and HTTPS token introspection with issuer, audience, subject, device binding and expiry checks. Host provisioning/rotation, identity provider qualification, edge policy and production acceptance remain. |
| 7 | 28 | [Part 28](docs/multi-consumer-change-feed-completion.md) | `change-feed`, `postgres_feed` | PostgreSQL per-entity cutover durably drains source workers to the approved boundary and hands off quarantine work from the retained suffix. Ordered cross-scope SQL projection supports historical replay from complete numbered scopes or after a proven compaction floor. Verified archive fragments retain ordered positions, and a bounded poll can finish reviewed cutovers. A lagging ordered consumer can merge verified archive fragments with retained events. A bounded poll looks up committed archive receipts for lagging scopes. Reviewed cutovers have a durable due queue and host-driven polling loop that survive worker interruption. The ordered broker outbox stages minimized events atomically and blocks later positions pending exact head receipt evidence. An HTTPS fenced-broker gateway and ordered worker loop are available. Deployed scheduling, actual broker fencing and throughput qualification remain. |
| 7 | 29 | [Part 29](docs/schema-operation-registry-developer-governance-completion.md) | `registry` | Signed registry packages, hosted namespace allocation, macros and schema UI are deferred. |
| 7 | 30 | [Part 30](docs/certification-conformance-ecosystem-completion.md) | `certification` | Target-bound certificates, reviewer keys and publishing/revocation custody. |
| 8 | 31 | [Part 31](docs/android-ios-mobile-runtime-platform-completion.md) | `mobile` | Application OS bindings and physical Android/iOS target campaigns. |
| 8 | 32 | [Part 32](docs/linux-windows-macos-desktop-runtime-completion.md) | `desktop` | Application agent, IPC/OS adapters and signed install/update on supported targets. |
| 8 | 33 | [Part 33](docs/cross-platform-local-storage-completion.md) | `local-storage` | Target filesystem, process-kill, backup and keystore certification. |
| 8 | 34 | [Part 34](docs/reference-implementation-workspace-boundaries-completion.md) | `reference-implementation` | Current 35-crate graph governs local boundaries. Target acceptance is tracked by integration. |
| 8 | 35 | [Part 35](docs/public-rust-sdk-completion.md) | `public-sdk` | Released consumers and supported upgrade windows require artifact-specific evidence. |
| 8 | 36 | [Part 36](docs/storage-adapter-sdk-completion.md) | `storage-adapter-sdk` | Independent object store and other adapter integrations. Certify the real engine and capability profile. |
| 8 | 37 | [Part 37](docs/postgresql-neon-authority-completion.md) | `postgres-authority`, `postgres_live`, `postgres_epoch_witness` | Neon direct and pooled authority, custody and timestamp restore passed. The second authority run after restore remains unconfirmed. [Recent evidence](docs/postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) Local identity, version, sequence and audit counts reconciled. Hosted recovery retest remains open. |
| 8 | 38 | [Part 38](docs/stoolap-local-persistence-completion.md) | `stoolap-local-persistence`, `aequora::database_neutrality_live` | Hosted HTTP reply loss passed before and after restore. Physical device and fleet qualification remain open. |
| 8 | 39 | [Part 39](docs/axum-server-integration-completion.md) | `axum-server` | Host live routes, proxy/TLS and CORS/CSRF policy. Mixed-version and slow-client qualification. |
| 9 | 41 | [Part 41](docs/cli-developer-toolchain-completion.md) | `cli-toolchain, aequora-cli lib` | Clap generates shell completions and the top-level manual page. Advanced tooling, package delivery, and credential integration remain. |
| 9 | 42 | [Part 42](docs/sqlite-local-adapter-completion.md) | `sqlite-local-adapter, aequora-store-sqlite lib` | Windows, macOS, Android and iOS full-profile filesystem/device evidence. |
| 9 | 43 | [Part 43](docs/configuration-secrets-runtime-policy-feature-flags-completion.md) | `configuration` | Host secret providers, runtime application of durable policy, and signed remote policy delivery. [Recent evidence](docs/configuration-secrets-runtime-policy-feature-flags-completion.md#managed-credentials-and-bounded-load) Managed roles reject unknown and duplicate metadata before runtime admission. Production issuance remains open. |
| 10 | 44 | [Part 44](docs/packaging-distribution-release-engineering-completion.md) | `release` | Release signing custody, protected promotion, platform notarization and installation campaigns. |
| 10 | 45 | [Part 45](docs/deployment-topologies-completion.md) | `deployment` | [Recent evidence](docs/deployment-topologies-completion.md#managed-credentials-and-bounded-load) Seven unit files verified. Both signed roles started in a local user manager. Owner-controlled fleet activation and rollback remain open. |
| 10 | 46 | [Part 46](docs/observability-production-telemetry-completion.md) | `observability` | Worker and collector watchdog progress observed. Production alert delivery and telemetry review remain open. |
| 10 | 47 | [Part 47](docs/benchmarking-capacity-planning-completion.md) | `benchmarking` | [Recent evidence](docs/benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) Two concurrent exchanges passed the 600-second profile. The [uncapped repeat](#scope-locks-and-load-qualification) passed. Raw overload still fails. Target soak remains open. |
| 11 | 48 | [Part 48](docs/testkit-verification-quality-gates-completion.md) | `verification` | Long fuzz/fault campaigns, target runners and candidate artifact evidence. |
| 11 | 49 | [Part 49](docs/supply-chain-governance-completion.md) | `supply-chain` | Protected signing/provenance and independent reproducibility evidence. |
| 11 | 50 | [Part 50](docs/v1-productization-ga-completion.md) | `productization` | RC milestones, upgrade and subsystem evidence, pilots, release risks and digest-bound GA decision remain open. [Recent evidence](docs/v1-productization-ga-completion.md#managed-credentials-and-bounded-load) The signed deployment trial and local load evidence are linked. Target acceptance and the digest-bound release decision are open. |

| Root specification | Report | Repository boundary and remaining work |
|---|---|---|
| [ACID](ACID.md) | [Compliance](docs/acid-compliance.md) | Tx A/B/C and adapter atomicity are implemented. Distributed group atomicity is outside scope. Live certification and workload-specific recovery remain. |
| [Database interoperability](database-interoperability.md) | [Completion](docs/database-interoperability-completion.md) | Native domain sync and bounded record conversion are implemented. Generic CDC, cross-engine local-store cutover and a runtime multi-store registry are deferred. |
| [Enterprise](enterprise.md) | [Completion](docs/enterprise-completion.md) | Reusable controls, bounded local job attempts, and PostgreSQL durable job, workflow, schedule, and typed intent storage, maintenance-fenced claims, and job admin receipts are implemented. Host execution, provider, additional admin, and feed integration remain. Production approval requires target evidence. |

### Open repository and host integration

- The active pairing is Stoolap 0.5.1 local storage with self-hosted PostgreSQL or Neon authority.
  SQLite is on hold.
- The pairing test exercises a lost HTTP reply after Tx B, reopening the Stoolap outbox
  for retry, and reopening again after Tx C. CI selects the five features needed for the
  PostgreSQL lane and the separately dispatched Neon lane.
- Part 37 validates the Neon endpoint pair before migration and applies the authority transaction
  timeouts on the assigned backend inside each covered transaction. The
  [Neon qualification job](docs/postgresql-neon-authority-completion.md#hosted-neon-qualification)
  requires both test endpoints and exercises Tx B and the Stoolap recovery path.
- Part 16 provides PostgreSQL witness-backed orchestration for all promotion classes and a portable HTTPS control-plane adapter for physical fencing, candidate verification and traffic switching. The deployment still needs authenticated approvals, real fence/routing endpoints and independent witness provisioning. Part 18 still needs host-specific pressure sources
  and worker execution over the shared dispatch API.
- Part 23 provides a signed single-role integrity worker and a systemd unit. A Linux user manager supervised both signed roles in the [host drill](#fenced-file-retention-and-supervised-hosts). The production host still owns fleet renewal, supervision and tenant discovery,
  authenticated workflow event sources, concrete
  provider adapters and routing, and application command mappings for authoritative results.
  PostgreSQL provides bounded projection reads, fenced dispatch and reconciliation, and stable
  result operation identities. Dedicated external governance jobs have a bounded lease-fenced polling pass with lookup-only loss recovery. It exposes bounded timer delivery and an immutable queue for
  provider result commands.
- Part 24 executes PostgreSQL scope-feed pause and resume and recovers them from exact
  status receipts. It executes planned maintenance changes and independently approved
  emergency write stops. The PostgreSQL Tx B fence drains admitted writes, blocks new writes,
  and preserves committed operation replay. ReadOnly and Recovery also block new canonical
  writes. A common recovery entry point selects the exact receipt verifier for supported
  PostgreSQL actions including job cancellation, quarantine and guarded retry. PostgreSQL
  stops new job claims during maintenance and permits already leased attempts to finish.
  Reviewed uncertain provider work can schedule lookup-only reconciliation, and planned
  dynamic-policy changes and rollback have exact generation receipts. Concrete provider
  lookup/routing, snapshot and integrity worker registration/polling, physical retention, other subsystem executors and verifiers, host device credential/session
  and tenant authorization enforcement, deployed maintenance polling and connection drain,
  remaining runtime policy propagation, private listener
  composition, and real identity policy remain.
- Part 28 provides atomic PostgreSQL internal scope projections, reviewed resets, bounded staged
  rebuild passes, time-bounded retention pins and strict archive segment validation. Host shadow projector and job integration,
  pre-numbering ordered replay, multi-tenant groups, deployment polling for the durable reviewed drain and cutover schedule, recovery for quarantines without verified archive and repair evidence, proven rebuild coverage,
  or an eligible reviewed disposition,
  deployment integration for
  pin reviews and archive object storage, broker adapters
  and receipt lookup, and host scheduling for the bounded archive passes remain. The broker
  outbox supports independently reviewed prior-epoch receipts and retries of current-epoch
  attempts irreversibly fenced before delivery. Independently reviewed skips can resolve a
  historical best-effort head that never started or has exact provider fencing evidence.
  Historical attempts with unresolved delivery and consumers without skip permission remain
  blocked pending valid reconciliation. The cross-scope ordered outbox supports exact positive
  receipt recovery and reviewed fenced retry in the current epoch. A drained route can undergo reviewed epoch rollover
  at a proven transition boundary. A verified archived event supports reviewed local SQL repair of a compacted quarantine.
  Snapshot rebuild evidence and eligible audited disposition also resolve compacted quarantines without advancing the cursor.
  A reviewed positive receipt can drain a prior-epoch
  attempt before rollover. Best-effort routes with skip permission can also use audited disposition
  with provider proof of publication-wide non-delivery. Missing delivery evidence and unproven
  source prefixes remain open. A host can independently retain a digest of the drained
  source checkpoint and scope tips for witnessed rollover. Verified archive fragments can
  establish a compacted source-epoch tip. Rollover below the successor floor also requires
  a contiguous successor-epoch archive through the anchored floor.
  Part 24 can recover reviewed single-scope broker receipt, fenced retry, and disposition
  actions, ordered broker retry authorizations, and ordered rollover from immutable evidence. Production fencing
  adapter integration remains open.
- Generic CDC adapters, cross-engine local-store cutover, and the runtime multi-store registry
  remain deferred under the database interoperability spec. The per-part reports give the
  remaining host and optional feature boundaries.

### December 20, 2026 governance and promotion reconciliation

- **Part 14** `scan_journal_classification_gaps` and `scan_snapshot_classification_gaps` page retained artifacts with exact source identities and independent scan positions. Unavailable older archives and subject classification still require trusted domain evidence. `DomainErasureBinding::mapped_operation` constructs the exact normal server command envelope from a registered application mapping, and `recover_reviewed_domain_erasure` verifies its committed Tx B receipt without re-execution.
- **Parts 15, 23 and 24** `SigningKeyTransition` and `SigningKeyTransitionReceipt` support independently approved `RotateKey` and `RevokeKey`, including reason and optional known compromise time. The existing migration 75 stage/attempt/receipt format is extended with appended variants. `register_reviewed_governance_jobs`, `run_reviewed_external_governance` and `poll_reviewed_external_governance_once` cover retention, destruction, signing rotation and revocation. Ambiguous effects recover by lookup, and an existing verified receipt completes without another provider call. No new migration or registry ID is required.
- **Part 16** `PromotionControlProvider`, `ProviderPromotionHost` and `HttpPromotionGateway` carry the exact approval, physical-fence proof, candidate-verification proof and monotonic traffic-switch receipt. A real provider must enforce physical fencing and monotonic routing. The portable contracts preserve the existing PostgreSQL promotion receipt encoding.
- **Parts 37, 47 and 50 / root specs** fresh local PostgreSQL `postgres_jobs`, `postgres_feed` and `postgres_epoch_witness` ran five live tests with dedicated databases. The exact Stoolap-to-PostgreSQL HTTP lost-reply contract passed again using the five-feature CI pairing. A disposable PostgreSQL 18 logical `pg_dump`/`pg_restore` drill restored eight checked ledger, journal, audit, job, admin and governance tables with equal row counts and row digests. This establishes local backup readability and receipt preservation; production PITR, throughput, soak and independent witness custody remain environment gates. Hosted Neon direct migration/pooled authority (278.04 s) and Stoolap lost-reply pairing (83.57 s) both passed again on a disposable database through migration 75. Benchmarking and performance, focused strict Clippy and HTTP library tests passed.

### December 21, 2026 archive, key, incident and promotion reconciliation

- **Parts 14 and 28 / migration 76.** `ArchiveSubjectClassifier`, `publish_archived_subject_coverage` and `read_archived_subject_coverage` classify verified, bounded archive segments after source compaction and bind immutable coverage to the exact stored receipt, tenant and scope. Coverage replays match; conflicting coverage and corrupted objects fail. The governance revision changes without advancing a consumer or retention cursor. Actual subject classification and physical retention remain application/provider-owned.
- **Parts 14, 15 and 23.** `DomainErasureApplication` and `run_reviewed_domain_erasure` map an exact authorized command envelope, submit through the host's registered command executor and verify the Tx B receipt after a lost reply. `EncryptionKeyTransition` supports data-key rotation and exact-inventory rewrap. `EncryptionKeyTransitionReceipt` requires complete verified wrap counts, changed registry/inventory digests and retained predecessor custody. Physical KMS and application domain handlers remain.
- **Parts 24 and 25 / migration 77.** `incident_bundle_work` stages a production-validated exact diagnostic plan for independently approved `CreateIncidentBundle`. Protected-object evidence binds the object, ciphertext, manifest, recipient, sanitization, signature policy, byte bound and expiry. `read_incident_bundle_custody` verifies the exact completed receipt under current authorization and audits successful metadata access. `incident_bundle_purge_work` binds a reviewed expiry purge to the exact completed custody receipt; database time and legal holds fence dispatch, and complete provider removal evidence is required. At migration 77, artifact collection, protected object storage/read/delete providers and the general incident registry were still open. The migration 79 reconciliation below records the new registry and physical artifact adapter.
- **Parts 16, 23 and 24 / migration 78.** `PromotionAdminRequest` stages a global admin target for normal/forced promotion, verifies independent approval, queues a dedicated worker job and commits first dispatch under a live lease. `resume_reviewed_promotion` uses the independent witness and idempotent host after the writer transition. `finish_reviewed_promotion_job` and the admin completion verifier require exact durable fence, transition and switchover proof. Existing `ReconcileJob` can release quarantined promotion work with positive completion evidence or reviewed external governance work with exact committed provider-attempt evidence; subsequent execution is receipt/lookup-only. Deployment fencing, traffic routing, approvals and independent witness custody remain.
- **Parts 37, 47 and 50 / root specs.** Five live local PostgreSQL tests passed with migrations 76–78, including normal/forced promotion and receipt recovery. A physical PostgreSQL 18 base-backup and WAL named-restore-point drill preserved only the pre-target marker and matched row counts and SHA-256 digests for nine ledger, audit, archive coverage, incident access, governance and promotion tables, including nine governance execution and eight provider-attempt records after the final incident purge. Hosted Neon direct/pooled authority (251.86 s) and Stoolap HTTP lost-reply pairing (136.42 s) passed through migration 78; the disposable database was removed. Architecture boundaries, database-neutrality, admin, PostgreSQL authority, change-feed, jobs, security, strengthened diagnostics, benchmarking and performance gates passed, along with strict focused Clippy and four external-governance negative/positive contract tests. Production-scale throughput, soak, hosted PITR and physical failover remain environment gates.

### December 21, 2026 incident registry and artifact integration

- **Parts 24 and 25 / migration 79.** `PostgresIncidentRegistry` supplies durable tenant-scoped incident and bundle metadata, monotonic state transitions, authenticated read and mutation audit, and atomic custody and purge receipt projections. Historical receipts can be reconciled through the admin store.
- **Parts 25 and 28.** `PostgresDiagnosticProvider` supplies bounded Journal, Ledger, Audit and Job metadata. `PostgresObjectStore` provides digest-verified immutable artifact publication, exact range reads, bounded prefix listing and namespace-scoped deletion in a configured artifact database.
- **Parts 14 and 23.** `HistoricalJournalClassifier`, `classify_retained_journal_event` and `poll_reviewed_domain_erasure_once` supply verified retained source classification and lease-fenced domain erasure completion. Application mappings, classified deployed data, provider retention orchestration and runtime registration remain.

- **Local verification.** Disposable PostgreSQL 18 jobs/feed suites passed on migration 79, as did the Stoolap 0.5.1 HTTP lost-reply pairing. Physical base-backup and WAL recovery to a named point preserved the pre-target marker, excluded the post-target marker, and matched seven table counts and SHA-256 row digests, including incident records (1), bundle records (1), registry audit (7), reviewed governance executions (10), provider attempts (8), ledger (10) and audit (10). Production and hosted PITR still require deployment evidence. Architecture boundaries, database-neutrality, strict PostgreSQL Clippy, diagnostics, jobs, admin, change-feed, PostgreSQL authority, security, benchmarking and performance gates passed. The hosted direct/pooled authority test passed through migration 79 (273.80 s), as did the Stoolap HTTP lost-reply pairing (78.86 s). The disposable hosted database was removed.

### December 21, 2026 application routing and protected evidence assembly

- **Parts 14 and 23.** `DomainErasureRouter` binds application mappings and authenticated execution to the exact tenant, scope, entity type and operation kind. `classify_retained_journal_page` processes bounded verified gaps with replay-safe scan positions.
- **Part 25.** Three new PostgreSQL metadata collectors add Scope, Authority and Integrity. `prepare_artifact` binds the exact plan and authorization, collects complete sanitized sections and rejects wrong identities, undeclared sensitivity, truncation and oversized payloads. The existing codec provides bounded versioned artifact encoding. `PreparedDiagnosticArtifact::publish` reauthorizes immutable publication and verifies exact read-back. The reviewed custody request binds the RON manifest, hash inventory, sanitized evidence, recipient fingerprint, expiry and verified optional/required signatures. Publication supplies exact storage evidence. Physical cryptographic providers and live fenced custody-receipt integration remain.
- **Verification.** The diagnostic and codec library tests, fresh local PostgreSQL jobs/feed suites and local Stoolap 0.5.1 HTTP lost-reply pairing passed. No new authority migration or protocol ID is required. Hosted Neon direct migration/pooled runtime (261.78 s), including scope metadata and physical object-store exact replay, isolation and conflict checks, and hosted Stoolap lost-reply pairing (78.33 s) passed through migration 79. The disposable hosted database was removed. Prior local WAL PITR evidence remains recorded; hosted PITR requires management-plane restore access. The focused diagnostics, jobs, admin, change-feed, PostgreSQL authority, security, benchmarking, performance and supply-chain gates and strict Clippy passed.

### December 21, 2026 fenced incident custody and runtime registration

- **Parts 14, 23, 24 and 25 / migration 80.** The authority-local `PostgresIncidentCustodyProvider` validates the exact persisted attempt, current authority/lease, approved stage and governance revision before preparation and again during effect commit. Protected bytes and the exact receipt are stored atomically. Recovery reads durable evidence; the admin verifier rejects conflicting receipts. Bounded encrypted artifact reads check authorization, expiry and digest and audit successful access.
- **Part 25.** Guarded local expiry removal verifies independently durable external-copy evidence before clearing bytes, commits the evidence and purge receipt together, and preserves history. The provider cannot attest physical removal of backups, WAL or external surfaces without the host's qualified verifier. Added metadata collectors for authority-side-effect Outbox, device-key Crypto and current Compatibility.
- **Parts 14 and 23.** Owned domain route registration, exact external provider routing, and `ReviewedExternalGovernanceHandler` / `ReviewedDomainErasureHandler` connect reviewed work to the normal runtime job handler under durable context and lease validation. Application-specific mappings and actual worker process configuration remain.
- **Part 14.** `HistoricalSnapshotClassifier` and `classify_retained_snapshot` classify a complete snapshot under explicit entity/payload bounds and a repeatable-read verified publication root. Complete root-bound coverage is rechecked before publication; no consumer position moves.
- **Verification.** Live local PostgreSQL jobs/feed and local Stoolap lost-reply pairing passed through migration 80. The final local normal-runtime handler, custody and purge fixtures passed, including a governance revision change between preparation and publication with no committed artifact or receipt. Bounded snapshot classification and exact replay passed. The migration 79-to-80 upgrade on a previous disposable database preserved exact row digests in five incident and governance tables (two incidents, one bundle, ten registry audit records, ten executions and eight provider attempts). The physical migration 80 base-backup/WAL named-point restore preserved only the pre-target marker and matched nine SHA-256 row digests and table counts (including one custody artifact, one purge receipt, three incidents, two bundles, 14 registry audit records, 12 reviewed executions, 10 attempts, 10 ledger and 10 audit rows). The hosted direct migration/pooled runtime and additional metadata/object qualification passed (264.47 s). The first hosted custody fixture expired before dispatch (PlanStale); the retry used a longer test review and lease lifetime, retaining live database-time fencing. The disposable hosted database was checked directly and contained one custody artifact, one committed purge receipt, two completed jobs and two provider attempts, with the local protected bytes removed. The retry command output was interrupted, so the durable database evidence is recorded separately from test-run output. The independent hosted Stoolap 0.5.1 pairing then passed (82.33 s) after a transient pre-interruption failure; the same correctness assertions were retained with better failure diagnostics. The disposable hosted database was removed. Architecture boundaries, database-neutrality, strict Clippy, diagnostics, admin, jobs, change-feed, PostgreSQL authority, security, benchmarking and performance gates passed.

### December 21, 2026 private provider ingress, worker groups and typed evidence

- **Parts 16 and 24.** Private governance execute/lookup and promotion fence/verify/switch endpoints match the HTTP gateways, with exact authorization, tenant/global scope checks, receipt validation, and bounded request resources.
- **Parts 14 and 23.** External worker admission uses `FencedExternalJobHandler`, `JobWorkerPlanner` external execution and `TokioWorkerGroup` registrations, sharing class capacity and draining admitted work on shutdown. Ambiguous external timeouts remain retryable provider failures under the durable recovery contract.
- **Part 14.** `HistoricalClassificationRouter` dispatches journal and snapshot classification by tenant, scope and entity type. Journal event identity and verified snapshot root are checked before publication. Actual business-domain handlers and deployed-data coverage remain application-owned.
- **Part 25.** `DiagnosticProviderRouter`, `TenantFlightRecorder` and `TenantRuntimeInventory` add bounded, sanitized trace, structured error and current runtime evidence with tenant and scope validation. Additional external collectors and separately fenced artifact custody remain open.
- **Verification.** Axum (10), diagnostics (13), job workflow (15), local PostgreSQL feed/jobs/live and local Stoolap HTTP lost-reply pairing passed. Hosted Neon direct migration/pooled runtime passed with typed classification through migration 80 (336.57 s); hosted Stoolap 0.5.1 HTTP lost-reply pairing passed (87.55 s). The disposable database was removed. Strict Clippy, formatting, Guppy and database-neutrality, diagnostics, jobs, admin, change-feed, PostgreSQL authority, security, benchmarking and performance gates passed. No migration or stable registry changes. [Part 14](docs/data-governance-retention-erasure-completion.md), [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md), [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md), [Part 24](docs/operational-control-plane-admin-api-completion.md), [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md).

### December 22, 2026 attendance classification, replay and retention lookup

- **Part 14.** `AttendanceSubjectClassifier` maps actual canonical school ERP attendance records to the student entity and teacher principal. The explicit PostgreSQL/Neon reference commands process bounded journal or snapshot pages and reject unknown or malformed sources. `classify_retained_snapshot_page` requires a verified root and returns its scan position only after complete coverage writes. Snapshot passes independently filter the registered scope before pagination. Other application handlers, tombstone/legacy schemas and deployed-data coverage remain application-owned.
- **Parts 14, 24 and 25.** `IncidentRetentionInventory` and exact `IncidentSurfaceRemovalRequest`/`IncidentSurfaceRemovalEvidence` provide all-surface lookup verification and canonical evidence digest. The HTTPS gateway and private Axum aggregate and single-surface routes independently authorize lookup, bind tenant and surface and fail closed on incomplete evidence. Actual external physical custody and deletion fences, KMS and configured retention evidence remain deployment-owned.
- **Part 25.** `TenantReplayEvidence` adds bounded, tenant- and incident-bound derived replay metadata from a registered isolated sandbox. A diagnostic collection reads the exact report rather than running replay. Application historical handler artifacts, production instrumentation and other external evidence collectors remain.
- **Verification.** Axum (11), diagnostics (14), HTTP transport (7), reference attendance mapping, live exact attendance journal/snapshot coverage and local `postgres_live` scope-filtered snapshot pagination passed. Local Stoolap 0.5.1 HTTP lost-reply pairing passed (0.67 s). A disposable PostgreSQL logical `pg_dump`/`pg_restore` drill preserved counts and exact SHA-256 row digests for journal subject coverage (5), snapshot subject coverage (5), publication roots (8), applied operations (17), audit rows (17), retained sync events (14), and durable side-effect jobs (15). The restored database was removed. Fresh disposable hosted Neon direct migration/pooled runtime through migration 80 passed (324.70 s). The same database passed the real attendance subject-coverage test through direct/pooled endpoints (112.28 s), including scope-filtered journal/snapshot publication, exact replay and rejection of changed coverage, and Stoolap 0.5.1 HTTP lost-reply pairing (86.95 s). The disposable database was removed. Hosted point-in-time restore was attempted at the management-plane authentication boundary. The installed Neon CLI profile returned `invalid_grant` for its stored OAuth session, preventing project/branch discovery and disposable restore-branch creation. SQL credentials remained valid. Reauthentication is required for hosted PITR; no production branch was modified. Guppy, database-neutrality, diagnostics, governance contracts, jobs, admin, change-feed, PostgreSQL authority, security, benchmarking, performance, strict Clippy and formatting passed. All 49 active numbered specifications and three root specifications have direct completion-report links in `sys-arch/README.md` and `plan.md`. No migration or stable registry identifier changes. [Part 14](docs/data-governance-retention-erasure-completion.md), [Part 24](docs/operational-control-plane-admin-api-completion.md), [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md).

### December 22, 2026 external diagnostic collection and live-fenced preparation

- **Parts 14, 24, 25 and 39.** `RemoteDiagnosticRequest` and `RemoteDiagnosticResponse` bind metadata-only evidence to the exact authorized query. `HttpDiagnosticGateway` and private `diagnostic_control_router` provide authenticated tenant/section collection with policy ceilings, deadlines, request/response bounds, exact response identity and sanitization.
- **Parts 14, 23, 24, 25 and 39.** `RemoteIncidentPreparation`, `LiveIncidentArtifactPreparer`, `PostgresFencedIncidentPreparer`, private preparation ingress and `HttpGovernanceGateway` connect separately hosted encrypted artifact assembly to the existing authority-local custody path. The PostgreSQL wrapper checks the durable exact dispatch before and after assembly, and physical custody revalidates at commit. A remote preparation result supplies no effect authority. Separate physical storage, KMS and retention provider qualification remain.
- **Part 47.** The school ERP fixture adds an explicit bounded 256-event workload using normal authority commits, two journal classification pages and a verified snapshot. The local sequential 256-event attendance workload committed 256 operations in 1.300 s (about 197 operations/s), classified two 128-event pages in 0.522 s (about 490 events/s), and created/classified the verified snapshot in 0.041 s. Repeating the workload for 32 rounds on a fresh disposable PostgreSQL database completed 8,192 commits, 8,192 journal classifications and 32 verified snapshots in 47.77 s with zero failed rounds. The disposable repeat database was removed. These are local synthetic measurements, with production workload and sustained soak qualification still open.
- **Verification.** Axum and diagnostics library suites (26 tests), HTTP library suite (8 tests), fresh local `postgres_jobs` (24.53 s) and Stoolap 0.5.1 local HTTP lost-reply pairing (0.74 s) passed. The initial reused job database returned `UnsafeOperation`; a fresh disposable database passed the same unchanged correctness assertions. Strict Clippy and formatting passed. Guppy, database-neutrality, diagnostics, jobs, admin, PostgreSQL authority, security, change-feed, governance contracts, benchmarking and performance passed. Hosted Neon `neon_fenced_incident_custody_and_purge_are_real` passed through migration 80 (429.74 s), including direct migrations, pooled runtime and the new live-fenced preparation adapter. Hosted Stoolap 0.5.1 lost-reply HTTP pairing passed (77.71 s). The disposable hosted database was removed. Physical external-copy proof used a fixture; live separate storage and KMS/retention provider qualification remain open. That hosted PITR attempt was blocked by the Neon CLI `invalid_grant` management authentication failure. No new migration or external dependency version changes. The two integration crates add the existing workspace diagnostic contract dependency.

### December 22, 2026 independent artifact verification and coordinated deployment

- **Parts 14, 15, 24 and 25.** Bounded exact artifact decoding, authenticated recipient fingerprint/decryption, plaintext and both signature checks, exact reviewed plan/manifest binding, file inventory verification and complete sanitized evidence checks are implemented in `IncidentProtectionVerifier`. The PostgreSQL custody provider accepts an independent `IncidentArtifactVerifier` and checks it before revalidating the live effect fence and atomically publishing bytes/receipt. Actual KMS/decryption and signing providers, and separate external physical custody effect fencing remain deployment-owned.
- **Parts 17, 23, 39 and 45.** `WorkerDeployment::serve` composes validated local and external worker registration with the HTTP lifecycle. Host stop, regional drain or task failure coordinate shutdown and await admitted worker and HTTP work; already-drained or immediately stopped deployments do not claim. The worker host directly observes the irreversible lifecycle before reserving capacity. Production registration and infrastructure fencing/switchover remain environment gates.
- **Verification.** Server/codec library tests (13), fresh local PostgreSQL jobs/custody (24.71 s), Axum loopback library tests (13) and local Stoolap lost-reply pairing (0.67 s) passed; the independent verification fixture rejected an artifact without a committed custody receipt and verified replay after successful verification. No migration or external dependency changes.

### December 26, 2026 custody, runtime and sustained local qualification

- **Parts 14, 15, 24 and 25.** The December 26 verification rerun passed 28 Axum, codec and server library tests, including a live listener drain, signed/unsigned envelope checks, incorrect recipient and tampering refusal. Fresh local PostgreSQL jobs/custody passed in 25.41 s. Strict all-target Clippy passed. The independent verification hook is opt-in and requires a trusted authenticated decryption provider. The tests use fixture keys.
- **Parts 17, 23, 39 and 45.** The deployment entry point connects host stop and regional drain to HTTP and worker admission. Listener errors also trigger drain and await admitted work. Physical promotion and infrastructure operations require deployment controls.
- **Part 47.** A fresh disposable PostgreSQL 18.7 loopback run completed 74 consecutive attendance rounds in 121.71 seconds, with 18,944 authority commits, 18,944 journal classifications, 74 verified snapshots and zero failed rounds. The single-client debug workload is a bounded integration run. Production saturation, soak duration and acceptance thresholds remain deployment gates.

- **Environment and gates.** The December 26 hosted rerun was interrupted after endpoint connection refusals and a stalled test. The recovered December 22 disposable database had one protected artifact, one attempt and zero purge receipts before the rerun. The database was removed after the stalled run. The new verification hook has fresh local coverage only. Earlier hosted migration 80 qualification remains historical. Management access again returned `invalid_grant`, blocking hosted PITR. Architecture, database neutrality, diagnostics, jobs, admin, PostgreSQL authority, security, change feed, benchmarking, performance, cryptography and regional contracts, Axum and deployment checks passed. The loopback test required socket permission. Report links were checked across 49 active parts and three root specifications.

### December 26 runtime qualification

A fresh synthetic task scope had 29,552 contiguous retained events. Exact review of generated titles and notes preceded 231 bounded preview and publication pages. Repeating every publication returned zero gaps. SQL counted 29,552 coverage rows for that tenant and scope. Other data requires independent review.

- [Part 14](docs/data-governance-retention-erasure-completion.md) adds reviewed task principal mapping, read-only journal and snapshot previews, and exact publication. The example covers canonical task data. Each host owns the mapping and review of its actual retained data.
- [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md) adds integrity worker registration, preflight, claim, durable receipt recovery and stop-claiming on termination. [Part 37](docs/postgresql-neon-authority-completion.md) supplies the shared migrated runtime connection.
- [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md) adds bounded coverage counters and incomplete-inventory detection. [Part 39](docs/axum-server-integration-completion.md) adds expiring, incident-bound loopback collector admission. The three live examples passed on one fresh local PostgreSQL authority.
- [Parts 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md) and [45](docs/deployment-topologies-completion.md) exercised physical source shutdown, replication catch-up, standby promotion, client rerouting and custody on a separate filesystem. These local drills require regional repetition with application witnesses and real provider controls.
- [Part 38](docs/stoolap-local-persistence-completion.md) passed local lost-reply recovery. [Part 47](docs/benchmarking-capacity-planning-completion.md) measured 29,552 operations in 180.89 seconds against PostgreSQL with six Stoolap clients, zero errors and 4,790/4,790 adversarial requests rejected.
- **Hosted rerun.** Migration 80 was present. Custody timed out and the store was unavailable on retry. The client pairing encountered DNS failure and idle-in-transaction timeout. The task fixture stalled and was terminated. Neon confirmed removal of the disposable database. Management authentication returned `invalid_grant`. The later [hosted drill](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) used working management access.

### December 27 signed host admission and cutover

| Work | Evidence from the disposable PostgreSQL pair | Deployment decision |
| --- | --- | --- |
| 1. Task text decisions | [Part 14](docs/data-governance-retention-erasure-completion.md) binds canonical payload digests and scoped principal decisions to a signed review. | Supply real domain mappings and authorized reviewers. |
| 2. Journal approval and replay | Two pages of 128 reviewed synthetic events across a physical switchover. Read-only previews and exact replay left counts stable. Changed cursors and text decisions were refused. | Reconcile the host's deployed inventory, including historical snapshots. |
| 3. Approval and key custody | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md) verifies detached signatures, key pins, role, authority, route, input and time. Test keys were temporary. | Qualify signing, revocation and KMS custody. |
| 4. Worker registration | [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md) verifies a signed descriptor and serving identity before admission. A changed region was refused. | Supply the host job registry and a supervised fleet. |
| 5. Collector registration | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md) enforces signed incident grant, listener, authority and expiry. A substituted address and another role’s signature were refused. | Supply incident authorization, remote ingress and fleet registration. |
| 6. Deployment configuration | [Part 45](docs/deployment-topologies-completion.md) adds two verified systemd units with isolated credentials, startup checks and stop handling. Both binaries ran against local PostgreSQL. | Install and observe the units on approved service hosts. |
| 7. Standby fence | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md) refused worker preflight on a physical read-only standby. | Verify restart-resistant infrastructure fencing. |
| 8. Source shutdown and client switch | Drained the signed worker, stopped and isolated the old writer, promoted the replica and atomically replaced the runtime URL. All 124,605 synthetic events remained visible. | Exercise regional ingress, witnesses and provider fencing. |
| 9. Custody and recovery | [Part 37](docs/postgresql-neon-authority-completion.md) exercised the custody job on the promoted writer. A separate logical restore retained the receipt digest, purge dispatch and absence of protected bytes. | Qualify independent storage, historical copies, retention and PITR. |
| 10. Workload acceptance | [Part 47](docs/benchmarking-capacity-planning-completion.md) measures throughput, complete latency samples, retries, rejected adversarial traffic and explicit pass/fail criteria. | Establish release thresholds and production capacity. |
| 11. Hot-key overload | [Part 18](docs/backpressure-admission-fairness-overload-completion.md) recorded server overload and retry backoff. A 125 ms client interval passed the paced trial. Saturated contention still fails the zero-transient gate. | Measure the real workload and its supported admission envelope. |
| 12. Retry and drain | [Part 38](docs/stoolap-local-persistence-completion.md) retains pending intents during retries, measures the final drain and verifies an empty active outbox. | Run durable device and sustained production workloads. |

**Hosted status.** After the December 26 failures, the [hosted drill](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) passed direct and pooled authority checks and synthetic recovery. The [deployment report](docs/deployment-topologies-completion.md#december-27-signed-host-admission) specifies registration inputs.

**Verification.** Ten focused tests and three explicitly enabled PostgreSQL fixtures passed. The promoted node also passed the native job, custody and purge fixture (24.45 s). Both service templates passed static verification against the compiled executables. Strict Clippy, formatting, architecture, database neutrality, PostgreSQL, Stoolap, jobs, diagnostics, admin, Axum, deployment, benchmarking, performance and security gates passed. The SQLite workstream remains on hold.

### December 27 provider custody and recovery

| Item | Delivered and verified locally | Evidence |
| --- | --- | --- |
| 1. Remote signing | Implemented an opt-in Transit `KeyProvider` for approved Ed25519 purposes. Verified every response against the pinned version, digest and public key. | [15](docs/cryptographic-integrity-key-management-e2e-completion.md#december-27-provider-custody-and-recovery) |
| 2. Rotation | Both exact versions signed. After the provider raised its signing floor, v1 was denied and v2 remained usable. | [15](docs/cryptographic-integrity-key-management-e2e-completion.md#december-27-provider-custody-and-recovery) |
| 3. Transport policy | Restricted routing, token forwarding, credential substitution, redirects, response sizes and timeouts. Invalid credentials and a foreign pin failed. | [27](docs/security-threat-model-abuse-resistance-completion.md#december-27-provider-custody-and-recovery) |
| 4. Reviewer isolation | Added a detached reviewer executable and systemd template. Separate non-exportable keys and sign-only tokens served three roles. Revoking a role token stopped new signatures. | [43](docs/configuration-secrets-runtime-policy-feature-flags-completion.md#december-27-provider-custody-and-recovery), [45](docs/deployment-topologies-completion.md#december-27-provider-custody-and-recovery) |
| 5. Worker enrollment | The PostgreSQL worker accepted a KMS-reviewed descriptor and deployment identity. Changed input failed review. | [23](docs/background-jobs-durable-workflows-side-effects-completion.md#december-27-provider-custody-and-recovery) |
| 6. Collector enrollment | A KMS approval bound the diagnostic grant to its listener and authority. Collector preflight passed. | [39](docs/axum-server-integration-completion.md#december-27-provider-custody-and-recovery) |
| 7. Data review | Independently hashed a page of 128 synthetic events. The approved page published once. Replay preserved exactly 128 coverage rows. | [14](docs/data-governance-retention-erasure-completion.md#december-27-provider-custody-and-recovery) |
| 8. Receipt signing | The witness checks complete, current, zero-copy evidence before requesting a signature and checks the lease again afterwards. | [25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery) |
| 9. Receipt publication | Tested create-only HTTPS publication, independent readback, retry convergence and conflicting valid statements. | [25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery) |
| 10. Inventory closure | Required two TLS origins and distinct pinned witnesses. Changed fences, altered evidence, aliasing, missing receipts and oversized bodies were refused. | [25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#december-27-provider-custody-and-recovery) |
| 11. Key service load | Six concurrent clients completed 6,000 locally verified signatures in 33.045 s. The p99 was 58.697 ms. | [47](docs/benchmarking-capacity-planning-completion.md#december-27-provider-custody-and-recovery) |
| 12. Contention endurance | The 300-second paced hot-key case passed with 27,742 acknowledged operations and 27,726 conflicts reported separately. The unpaced admission limit remains visible. | [18](docs/backpressure-admission-fairness-overload-completion.md#december-27-provider-custody-and-recovery), [38](docs/stoolap-local-persistence-completion.md#december-27-provider-custody-and-recovery) |
| 13. Local PITR | Verified a physical backup, restored archived WAL to a named post-purge point and compared exact custody digests. The later marker stayed excluded. | [37](docs/postgresql-neon-authority-completion.md#december-27-provider-custody-and-recovery) |
| 14. Fleet packaging | Static service verification passed for the reviewer, worker and collector against local executables. | [45](docs/deployment-topologies-completion.md#december-27-provider-custody-and-recovery) |
| 15. Continuous verification | The security gate now exercises offline provider contracts. Disposable provider trials have explicit prerequisites. | [48](docs/testkit-verification-quality-gates-completion.md#december-27-provider-custody-and-recovery), [49](docs/supply-chain-governance-completion.md#december-27-provider-custody-and-recovery) |

**Qualification boundary.** OpenBao ran with an ephemeral in-memory backend. Two separately addressed TLS directories held real signed receipts on one host. Their underlying copy counts came from a controlled verifier fixture. The signed receipt interface cannot delete an artifact. A storage owner must enforce holds, fencing, conditional writes, non-resurrection and physical removal before reporting results. Long-running independent infrastructure, production signing operations and customer-domain review remain deployment gates.

**Earlier hosted recovery attempt.** Management access then returned `invalid_grant`. The local PITR was on a disposable self-hosted authority. The later [hosted drill](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) succeeded. Quota usage was unmeasured. See [Part 37](docs/postgresql-neon-authority-completion.md#december-27-provider-custody-and-recovery).

**Verification.** Fifteen HTTP library cases, 31 security library cases, eight authority governance cases and five contract cases passed. All four isolated service cases ran separately. Strict Clippy, API documentation, formatting, Guppy, database neutrality, security, jobs, admin, diagnostics, PostgreSQL authority, Axum server, deployment, benchmarking, performance, observability and supply-chain checks passed. See [qualification steps](docs/testkit-verification-quality-gates-completion.md#december-27-provider-custody-and-recovery).

### Open environment and release gates

- Supply production domain inventories, authorized principal mappings, role-specific trust pins, remote collector ingress and worker supervision, independently fenced artifact operations, qualified KMS and retention providers. Exercise production fencing, traffic handoff, hosted recovery and representative sustained workloads.

- Earlier hosted Neon authority and Stoolap lost-reply tests passed through migration 80. A subsequent hosted drill passed direct and pooled authority checks and recovered HTTP traffic. See [hosted evidence](#fenced-file-retention-and-supervised-hosts). Remaining deployed maintenance polling, tenant and device authorization, job admin, provider reconciliation, remaining policy propagation, and production qualification remain open.
  Qualify deployment-specific HA, failover, PITR, upgrades, and restore.
- Qualify deployed brokers for durable attempt fencing under delayed requests and lost responses.
- Exercise physical desktop/mobile devices and filesystems, air-gapped deployments, mixed load,
  capacity and soak on supported configurations.
- Supply independently verifiable signing, promotion, pilot and supported-upgrade evidence for the
  specific candidate. The [GA report](docs/v1-productization-ga-completion.md) tracks eligibility.

### November 28, 2026 reconciliation

- Part 38 now embeds Stoolap 0.5.1. The Rust 1.88 workspace check passed across all targets and
  features. The former 0.4.0 adapter's committed domain row and original pending operation both
  survived two reopens of a test database under 0.5.1.
- Part 28 now validates archive payload bytes, contiguous sequences, unique event IDs and the
  manifest epoch before a segment can be used for replay.
- Part 49 refreshes the workspace and fuzz lockfiles for the current RustSec findings. The
  bundled SQLite advisory remains on hold. Stoolap and the SPDX tooling still bring in Chrono.
  See the [supply-chain report](docs/supply-chain-governance-completion.md).
- Part 16 adds a durable PostgreSQL witness reservation keyed by the approval operation ID.
  Competing requests cannot allocate the same epoch. Exact retries recover the current reservation.
- Part 18 adds a shutdown-aware Axum sampler for the shared overload controller. It preserves
  the prior load state while observations are unavailable.
- Part 23 adds a permit-backed local worker loop and bounded PostgreSQL passes for recurring
  schedules and typed outbox projection.
- Part 24 adds an authority-fenced PostgreSQL path for recording verified interrupted completion
  and its audit event in the same transaction.
- Part 28 adds a bounded staging pass that resumes from a reviewed rebuild's committed offset.
- Part 23 adds PostgreSQL workflow event receipts and commits durable timed jobs with
  `WaitUntil` transitions.
- Part 28 adds reviewed staging for large initial feed snapshots. The consumer stays paused
  with no installed cursor until the snapshot projection and cursor publish together.
- Part 28 adds exact, audited retention pin renewal under the journal floor lock.
- Part 23 adds durable timer delivery keyed by the completed job and its arming transition.
- Part 28 adds governed internal archive publication and atomically records its receipt with the
  consumer checkpoint. Broker validation requires exactly the published event IDs.
- Part 28 adds exact-boundary archive reads and a durable per-scope archive compaction requirement.
- Part 28 adds transactional archive replay for lagging consumers in the same scope and epoch.
- Part 28 adds a durable PostgreSQL broker outbox, exact receipt reconciliation, and ordered
  publication that stops at an ambiguous attempt.
- Part 28 adds reviewed reconciliation of a prior-epoch broker receipt under the current
  authority fence. The approval and receipt commit together without advancing the cursor.
- Part 28 adds a reviewed retry for the current outbox head. Durable provider proof mus   show
  that the original attempt accepted zero events and can no longer accept delivery. An approval
  arms one new attempt without advancing the cursor or allowing legacy dispatch.
- Part 28 adds a reviewed historical broker disposition for best-effort consumers with audited
  skip permission. It retains the original publication and exact review under the active authority
  fence and preserves the cursor.
- Part 28 adds same-sequence continuation for an opted-in consumer across a direct, durable
  authority transition. It compares a pre-transition proof of the complete retained prefix
  before rebinding the cursor, revoking the old lease, and recording the mapping receipt  An eligible worker claim commits continuation and the fresh lease together.
- Part 28 adds paged epoch proofs and transactional compaction anchors. Older scopes
  compacted without an anchor still require reviewed recovery.
- Part 28 extends the epoch proof in each eligible PostgreSQL checkpoint transaction
  and carries version 2 proof into the new epoch. Existing retained cursors can seed
  automatic updates through an explicit attestation.
- Part 28 adds durable per-entity partition membership with independent PostgreSQL
  leases and checkpoints. Journal scans, archive replay, and reviewed rebuilds share
  the same routing order.
- Part 28 adds unordered cross-scope delivery within one tenant. Group registration
  is atomic and every scope keeps its independent journal boundary.
- Part 28 adds single-pass archive publication, bounded compaction from the
  persisted floor, and an explicit handoff from archive replay to the hot journal.
### November 27, 2026 reconciliation

- Added dedicated reports for Parts 01, 16, and 18 and repaired stale specification links and
  package references. All 52 active specification/report pairs resolve.
- Part 18 load shedding now allocates reservations only to eligible classes, within the reduced
  in-flight ceiling. Part 42's SQLite manifest now participates in CLI adapter discovery and pairing.
- SQLite and Stoolap now reject regressing snapshot cursors and mismatched resume boundaries.
  Snapshot activation clears stale applied markers above the installed cursor within Tx C.
- PostgreSQL 18.7 passed the live authority contract on an isolated cluster after the TestKit
  fixture assigned distinct event IDs to distinct operations and isolated the race journal from
  the single-commit checks. See the [ACID compliance report](docs/acid-compliance.md).
- PostgreSQL 18 also passed the live Part 23 store tests for rollback, dependency-scoped claims,
  worker fencing, workflow child publication, and typed side-effect intent publication in Tx B.
- Part 40 remains archived. Its verification gate reads the historical design and archive record.
  The v1 readiness snapshot still records an ineligible release candidate.

## Fenced file retention and supervised hosts

The following results cover disposable infrastructure and synthetic data. Earlier dated failures remain in the audit history.

| Completed work | Evidence | Scope |
| --- | --- | --- |
| Verified protected input and replicated two encrypted copies | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) | Separate Linux devices |
| Checked live authorization and refused incomplete inventories | [Part 24](docs/operational-control-plane-admin-api-completion.md#fenced-file-retention-and-supervised-hosts) | Reviewed PostgreSQL operation |
| Persisted removal intent, removed files and verified retries | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#fenced-file-retention-and-supervised-hosts) | Registered slots and crash recovery |
| Checked watchdog readiness, heartbeat and stopping | [Part 45](docs/deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) | Linux worker and collector |
| Exercised worker restart and collector expiry | [Part 45](docs/deployment-topologies-completion.md#fenced-file-retention-and-supervised-hosts) | Temporary user manager |
| Verified reviewed worker execution and partial collector coverage | [Part 48](docs/testkit-verification-quality-gates-completion.md#fenced-file-retention-and-supervised-hosts) | Isolated database and listener |
| Measured paced load, latency and adversarial rejection | [Part 47](docs/benchmarking-capacity-planning-completion.md#fenced-file-retention-and-supervised-hosts) | 361.128 s including drain, 29,070 acknowledgements and 29,054 separate conflicts |
| Ran hosted migrations and pooled authority checks | [Part 37](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) | Disposable Neon writer |
| Verified hosted retention, two attempts and one purge | [Part 37](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) | Seven-minute fixture, zero protected bodies |
| Restored between two committed markers and compared receipt digests | [Part 37](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) | Direct and pooled reads on the restored child |
| Fenced the existing session and denied new connections | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#fenced-file-retention-and-supervised-hosts) | Synthetic writer database |
| Verified recovery traffic and isolated write readback | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#fenced-file-retention-and-supervised-hosts) | 31.58 s from fence start |
| Repeated Stoolap HTTP reply-loss recovery after the switch | [Part 38](docs/stoolap-local-persistence-completion.md#fenced-file-retention-and-supervised-hosts) | 110.73 s on the restored child |
| Verified hosted cleanup | [Part 37](docs/postgresql-neon-authority-completion.md#fenced-file-retention-and-supervised-hosts) | Both drill branches absent, source present |

**Repository and application work.** Bind real domain inventories, classified fields, erasure handlers, tenant discovery and concrete provider routes to the deployment. Retain the prior short-window denial and the unpaced workload failure as regression evidence. The separate authority suite rerun after recovery remains unconfirmed. The repeat drill timed out during SQL admission.

**External qualification.** Authorized owners must review real mappings, install and renew roles across the fleet, qualify KMS and retention providers including snapshots and independent copies, demonstrate regional fencing and traffic rollback, and certify representative release throughput and soak. Management authentication succeeded during the drill. Project quota usage was unmeasured. See [Part 50](docs/v1-productization-ga-completion.md#fenced-file-retention-and-supervised-hosts).

## Credential rotation, writer fencing and measured load

| Completed item | Evidence | Result |
| --- | --- | --- |
| 1. Tenant and scope isolation | [Part 14](docs/data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load) | Rejected cross-boundary attendance records in journal and snapshot reads |
| 2. Historical schema validation | [Part 14](docs/data-governance-retention-erasure-completion.md#credential-rotation-writer-fencing-and-measured-load) | Refused wrong type, truncated, empty and oversized data. PostgreSQL coverage and the 256-event workload passed |
| 3. Worker renewal preflight | [Part 45](docs/deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) | Signed descriptor, authority, region and startup margin verified before replacement |
| 4. Collector renewal preflight | [Part 45](docs/deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) | Reviewed new grant while the existing listener kept the port |
| 5. Signer change | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#credential-rotation-writer-fencing-and-measured-load) | Wrong trusted key rejected for both roles |
| 6. Managed replacement | [Part 45](docs/deployment-topologies-completion.md#credential-rotation-writer-fencing-and-measured-load) | Two fresh PIDs and advancing watchdog timestamps |
| 7. Physical retention regression | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#credential-rotation-writer-fencing-and-measured-load) | Live reviewed PostgreSQL custody and Linux removal passed |
| 8. Witness and recovery verification | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load) | Three live PostgreSQL tests with explicit database URLs |
| 9. Writer admission fence | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load) | Existing connection terminated and fresh admission denied twice |
| 10. Switch and return | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load) | Timelines 2 and 3, three marker commits preserved after reseeding |
| 11. Workload qualification | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | Count reconciliation, permanent rejection checks and conflict budget |
| 12. Paced soak | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | 50,752 acknowledgements over 421.125 seconds with zero conflicts |
| 13. Hot-key contention | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | 3,684 acknowledgements and 3,668 conflicts out of 7,352 offers |
| 14. Unpaced load | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | 6,000 acknowledgements, 238.03/s for 25.207 seconds |
| 15. Durable readback | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | Four independent counts per trial matched acknowledgements plus setup |
| 16. Adversarial rejection | [Part 47](docs/benchmarking-capacity-planning-completion.md#credential-rotation-writer-fencing-and-measured-load) | All 16,038 attempts blocked across the three main runs |

**Repository and integration work.** The workload counts acknowledgements and conflicts separately. Safe retries can acknowledge prior effects. Check operation identities independently when certifying a deployment. Concrete deployment mappings, provider receipt adapters and integration of physical infrastructure and authority activation into a single observed cutover remain open.

**Environment gates.** Authorized review of actual classifications, fleet installation and renewal, production KMS and independent retention, cross-region isolation, hosted authority retest, safe traffic reversal under real client load, and production hardware throughput and soak require target access and operator approval. See [Part 50](docs/v1-productization-ga-completion.md#credential-rotation-writer-fencing-and-measured-load).

## Signed attendance pages, receipt rotation and release trials

Successful runs used temporary data and local processes. Failed release profiles stay in the capacity record. Acceptance for a production tenant, provider or fleet requires the independent owner.

| Qualified item | Report | Evidence |
| --- | --- | --- |
| 1. Attendance source mapping | [Part 14](docs/data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Bounded inventory binds the reviewed schema, role, source and route |
| 2. Journal approval | [Part 14](docs/data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | One uncovered synthetic event previewed and published |
| 3. Snapshot approval | [Part 14](docs/data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | One uncovered publication root reviewed and covered |
| 4. Approval substitution | [Part 14](docs/data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Mismatched authority, role, interval, cursor, pin and stale page rejected |
| 5. Versioned signing | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | TLS signing verified under an independent approval version and a pinned public key |
| 6. Operator review | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Changed evidence and wrong reviewer role refused before signing, staged output preserved |
| 7. Retention-key rotation | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Previous pin reconciled its immutable receipt, missing evidence refused |
| 8. Witness separation | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Old and new pin aliases rejected across storage surfaces |
| 9. Provider refusal | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Disabled signing version denied without fallback |
| 10. Fleet installation image | [Part 45](docs/deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Two release executables and four units verified in a private root |
| 11. Worker renewal | [Part 45](docs/deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Valid staged configuration, bad signature, pin mismatch and recovery exercised |
| 12. Collector renewal | [Part 45](docs/deployment-topologies-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Same four checks for staged loopback credentials |
| 13. Writer fence | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | New admission blocked and stale backend killed before both transitions |
| 14. Physical replay and promotion | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Flush LSN reached before stopping the prior writer and promoting the standby |
| 15. Return routing | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Freshly seeded return path on timeline 3, 960 release acknowledgements per route |
| 16. Sustained release profile | [Part 47](docs/benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | 37,196 acknowledgements over 390.709 s with zero retries |
| 17. Conflict controls | [Part 47](docs/benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | The hot-key run passed at 5,000 basis points. A zero-budget control refused 292 conflicts |
| 18. Burst pacing | [Part 47](docs/benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Four clients at 150 ms passed after unpaced overload |
| 19. Durable readback | [Part 37](docs/postgresql-neon-authority-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Applied operations, events and audit counts reached 137,746 on the returned writer |
| 20. Signed transaction admission | [Part 14](docs/data-governance-retention-erasure-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) | Journal and snapshot publication refused foreign writer identity, stale time and future time. Both gaps stayed open |

**Still open in the repository and applications.** Implement review for additional deployed schemas and application-specific providers. Investigate the one storage response in the eight-client release trial and the unpaced failure with 525 transient outcomes. Neither profile met its original gate. A trial with different pacing gives a separate data point. The existing separate hosted authority replay on the restored route remains unconfirmed.

**Requires deployment owners.** Sign off the actual mapping inventory. Approve live fleet changes and credential issuance. Demonstrate third-party IAM, revocation, custody, retention enforcement and restore. Combine witness-driven authorization with physical isolation, regional routing and failback under live traffic. Run a representative release soak on target-class infrastructure with agreed saturation limits, consistent offered load and independent clients. See [Part 50](docs/v1-productization-ga-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials).

## Tenant pacing and staged approval checks

| Trial | Evidence | Verified outcome |
| --- | --- | --- |
| 1. Journal reviewer binding | [Part 14](docs/data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks) | Page evidence covers immutable ordered operation boundaries |
| 2. Snapshot reviewer binding | [Part 14](docs/data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks) | Approved roots cover at most eight scoped gaps |
| 3. Writer continuity | [Part 14](docs/data-governance-retention-erasure-completion.md#tenant-pacing-and-staged-approval-checks) | Publication runs under the same serving instance, epoch, fence and approved time |
| 4. Provider version floor | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#tenant-pacing-and-staged-approval-checks) | Known-good signing version accepted and stale provider version refused |
| 5. Immutable receipt conflict | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#tenant-pacing-and-staged-approval-checks) | Conditional retry read the original receipt after HTTP 412 |
| 6. Independent ledger identities | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#tenant-pacing-and-staged-approval-checks) | Reader PUT denied and writer GET denied. Independent readback passed |
| 7. Registration delivery | [Part 45](docs/deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks) | Worker and collector file watchers installed and verified offline |
| 8. Worker renewal trigger | [Part 45](docs/deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks) | Valid signature, damaged signature and repaired candidate produced 0, 1 and 0 |
| 9. Collector renewal trigger | [Part 45](docs/deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks) | The staged listener repeated the same three-case outcome |
| 10. Fleet reversal | [Part 45](docs/deployment-topologies-completion.md#tenant-pacing-and-staged-approval-checks) | Private image reverted both serving and watcher enablement links |
| 11. Separate witness | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) | Live controller fencing and concurrent reservation trials passed |
| 12. Traffic replay | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) | Candidate retained three routed receipts with simulated provider callbacks |
| 13. Saturation diagnosis | [Part 47](docs/benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks) | All 11 transport retries in the instrumented failure matched rate denials |
| 14. Shared tenant budget | [Part 47](docs/benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks) | Two paced batch-eight trials passed above 413 acknowledgements/s |
| 15. Eight-client repeat | [Part 47](docs/benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks) | Both 480-second runs passed without retries |
| 16. Mixed-key soak | [Part 47](docs/benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks) | 76,104 offered, 38,068 acknowledged, 38,036 conflicts and 29,095 attack attempts blocked |
| 17. Durable reconciliation | [Part 37](docs/postgresql-neon-authority-completion.md#tenant-pacing-and-staged-approval-checks) | Four independent SQL counts reached 250,311 |

The follow-up [capacity and host checks](#managed-credentials-and-bounded-load) include a fresh lock trace. The older eight-client response remains unattributed.

## Managed credentials and bounded load

| Check | Evidence | Local result |
| --- | --- | --- |
| 1. Task inventory | [Part 14](docs/data-governance-retention-erasure-completion.md#managed-credentials-and-bounded-load) | Bound subject pages exercised on a disposable writer |
| 2. Attendance inventory | [Part 14](docs/data-governance-retention-erasure-completion.md#managed-credentials-and-bounded-load) | Journal and snapshot classification passed |
| 3. Reviewer input | [Part 43](docs/configuration-secrets-runtime-policy-feature-flags-completion.md#managed-credentials-and-bounded-load) | Five fixed fields, duplicate and path override refusals |
| 4. Reviewer handoff | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#managed-credentials-and-bounded-load) | Pending and final records cannot overwrite earlier decisions |
| 5. Signing | [Part 15](docs/cryptographic-integrity-key-management-e2e-completion.md#managed-credentials-and-bounded-load) | TLS pin and disabled-version tests plus 6,000 synthetic signatures |
| 6. External receipt storage | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#managed-credentials-and-bounded-load) | Separate reader and writer tested with create-only requests |
| 7. Receipt rotation | [Part 25](docs/diagnostics-forensics-reproducible-incident-bundles-completion.md#managed-credentials-and-bounded-load) | A retired signer can reconcile an existing receipt only |
| 8. Worker credential delivery | [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md#managed-credentials-and-bounded-load) | Signed serving admission, job claim and receipt checked |
| 9. Collector admission | [Part 39](docs/axum-server-integration-completion.md#managed-credentials-and-bounded-load) | Wrong incident refused, partial coverage marked |
| 10. Supervision | [Part 45](docs/deployment-topologies-completion.md#managed-credentials-and-bounded-load) | Seven local files verified, both transient roles reached readiness |
| 11. Renewal | [Part 45](docs/deployment-topologies-completion.md#managed-credentials-and-bounded-load) | Both invalid replacements rejected while the current role served |
| 12. Epoch fencing | [Part 16](docs/authority-failover-timeline-epochs-fork-detection-completion.md#managed-credentials-and-bounded-load) | All three PostgreSQL witness tests ran with private URLs |
| 13. Read cutover and reversal | [Part 17](docs/multi-region-read-single-writer-global-completion.md#managed-credentials-and-bounded-load) | Standby caught up, writer sockets closed and original read route recovered |
| 14. Rate saturation | [Part 18](docs/backpressure-admission-fairness-overload-completion.md#managed-credentials-and-bounded-load) | 187 rate denials in the failed unpaced profile |
| 15. Storage contention | [Part 37](docs/postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) | Four storage responses and four scope-sequence lock timeouts in one trial |
| 16. Bounded load | [Part 47](docs/benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) | Two simultaneous exchanges sustained 150.51 operations/s for 606.519 s |
| 17. Participation | [Part 47](docs/benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) | The final client reported 12 of 12 in the passing 60-second repeat |
| 18. Durable counts | [Part 37](docs/postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) | Applied, event, audit and identity/version/sequence join counts reached 91,290 |
| 19. Legacy route | [Part 26](docs/legacy-application-compatibility-incremental-adoption-completion.md#managed-credentials-and-bounded-load) | Typed dispatch and deterministic, read-only cutover checks passed |
| 20. Final load policy | [Part 47](docs/benchmarking-capacity-planning-completion.md#managed-credentials-and-bounded-load) | All 12 clients participated for the requested ten-minute profile, 168.25 ops/s and 107.08 ms p99 |
| 21. Cold PostgreSQL restart | [Part 37](docs/postgresql-neon-authority-completion.md#managed-credentials-and-bounded-load) | 101,520 unique workload operations, no gaps, device contributions between 8,456 and 8,464 |

**Specification audit.** The 49 active parts cite 421 distinct registered invariant IDs. The other ten IDs in the 431-entry registry belong to archived Part 40. The queue, desktop and storage reports now give their canonical ID ranges. The Part 48 and Part 50 examples cite `AEQ-INV-001` for idempotent authority. The [testkit report](docs/testkit-verification-quality-gates-completion.md#managed-credentials-and-bounded-load) distinguishes a reporting fixture from the behavioral regression. All 44 focused tests passed.

**Verification.** All 32 applicable named repository gates passed after the typed legacy gate update and the loopback rerun of `axum-server`. The workspace architecture and database-neutrality checks passed. The focused CLI, conformance, managed-host, PostgreSQL, load and HTTP suites are recorded in the linked reports. The dedicated SQLite adapter gate remains deferred. The active index matched 49 numbered specifications, 49 reports and three root pairs.

**Repository and local evidence.** The prior eight-client storage response lacks a historical SQL trace. Both unpaced saturation and the twelve-client storage failure remain recorded against their original profiles. The capped policy is available in the qualification client. The first ten-minute run preceded the per-client check. The final ten-minute repeat passed with all twelve clients and cold reconciliation. The earlier hosted recovery endpoint retest remains unconfirmed. The active database pairing and prior deferrals are listed under [open integration](#open-repository-and-host-integration).

**Production acceptance.** Owners must approve deployed mappings, worker identities and fleet renewal. Independent signing and retention services need custody evidence. Regional operators must document physical writer isolation and traffic reversal. The capacity owner must supply a workload, hardware, duration and thresholds for sustained production acceptance. See [Part 50](docs/v1-productization-ga-completion.md#managed-credentials-and-bounded-load).

## Scope locks and load qualification

| Scope | Evidence | Status |
| --- | --- | --- |
| Operation identity and rollback | [Part 01](docs/formal-correctness-completion.md#scope-locks-and-load-qualification), [Part 37](docs/postgresql-neon-authority-completion.md#scope-locks-and-load-qualification), [ACID](docs/acid-compliance.md#scope-locks-and-load-qualification) | Forced journal contention, one committed sequence and one durable effect |
| Client pacing and HTTP admission | [Part 18](docs/backpressure-admission-fairness-overload-completion.md#scope-locks-and-load-qualification), [Part 39](docs/axum-server-integration-completion.md#scope-locks-and-load-qualification) | Eight devices under one tenant budget passed. Raw saturation failed. |
| Failed Tx B correlation and gate | [Part 46](docs/observability-production-telemetry-completion.md#scope-locks-and-load-qualification), [Part 48](docs/testkit-verification-quality-gates-completion.md#scope-locks-and-load-qualification), [Part 49](docs/supply-chain-governance-completion.md#scope-locks-and-load-qualification) | Real lock timeout traced with operation, tenant, scope, correlation ID and SQLSTATE |
| Release profiles and limits | [Part 47](docs/benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification), [Part 50](docs/v1-productization-ga-completion.md#scope-locks-and-load-qualification) | Both twelve-device repeats passed locally. Fleet soak remains open. |

**Local results.** With four operations per batch, the uncapped twelve-device repeat reached 167.08 operations/s and 543.05 ms p99. Two concurrent exchanges reached 174.06 operations/s and 82.16 ms p99. Both used a shared 48/s budget for 360 seconds. All clients participated. Neither showed a client retry or a failed adapter-owned Tx B attempt. A 40-second eight-device run with `--respect-admission` passed at 194.83 operations/s. The final eight-client repeat passed at 196.91 operations/s with the listener’s `--require-clean-commits` check. A recovered lock timeout failed that check after the client reported 260 successful operations.

**Remaining in the repository.** The earlier eight-client fault has no historical SQLSTATE. The raw eight-client run still misses the zero-retry requirement with 220 rate denials. The prior 187 denials and four uncapped storage timeouts remain failed observations. The [contention evidence](docs/benchmarking-capacity-planning-completion.md#scope-locks-and-load-qualification) documents the offer controls and fault drill. The [deployment backlog](#open-repository-and-host-integration) remains tracked here.

**External evidence.** Repeat on the target authority with independent generators, approved hardware, tenant distribution and duration. Production soak, regional handoff and the restored hosted authority replay need owner evidence.

## ARM64 host qualification

The operator-supplied ARM64 machine ran a private synthetic load qualification. The verified runtime package is available under `~/.local/share/aequora/qualification/arm64-9c18a21e2d69` for the SSH account. Use the [deployment report](docs/deployment-topologies-completion.md#arm64-host-qualification) for the manifest, unit scope and startup boundaries.

| Host check | Verdict | Report |
| --- | --- | --- |
| Local ARM64 release build, transfer, integrity and seven unit checks | Passed | [Part 45](docs/deployment-topologies-completion.md#arm64-host-qualification) |
| Worker registration, execution and receipt | Passed with a new fixture DB | [Part 23](docs/background-jobs-durable-workflows-side-effects-completion.md#arm64-host-qualification) |
| Worker replacement signature, rejection and restart | Passed after repairing the test controller | [Part 45](docs/deployment-topologies-completion.md#arm64-host-qualification) |
| Collector incident filtering and partial evidence | Passed | [Part 46](docs/observability-production-telemetry-completion.md#arm64-host-qualification) |
| Collector replacement signature, rejection and restart | Passed | [Part 45](docs/deployment-topologies-completion.md#arm64-host-qualification) |
| Attendance journal and snapshot subjects | Passed | [Part 14](docs/data-governance-retention-erasure-completion.md#arm64-host-qualification) |
| Bounded classification | 256 commits and 256 classifications | [Part 14](docs/data-governance-retention-erasure-completion.md#arm64-host-qualification) |
| Task subject preview and publication | Passed | [Part 14](docs/data-governance-retention-erasure-completion.md#arm64-host-qualification) |
| Eight clients raw and paced | Both passed, pacing reduced p99 from 225.18 to 18.71 ms | [Part 18](docs/backpressure-admission-fairness-overload-completion.md#arm64-host-qualification) |
| Twelve clients with and without a two-exchange ceiling | 65,508 and 65,420 acknowledgements with zero client retries and zero failed Tx B attempts | [Part 47](docs/benchmarking-capacity-planning-completion.md#arm64-host-qualification) |
| Process health, rejection and transaction correlation | Stable adjacent services and zero denials on legitimate runs | [Part 46](docs/observability-production-telemetry-completion.md#arm64-host-qualification) |
| PostgreSQL restart and logical restore | All four counts reached 130,931 twice | [Part 37](docs/postgresql-neon-authority-completion.md#arm64-host-qualification) |
| Stoolap recovery on actual ARM64 Linux | Passed after runtime temp directory repair | [Part 38](docs/stoolap-local-persistence-completion.md#arm64-host-qualification) |
| Live authority test selection and both exit codes | Passed for four complete profiles | [Part 48](docs/testkit-verification-quality-gates-completion.md#arm64-host-qualification) |

**Repository follow-up.** The [host load failures and reruns](docs/benchmarking-capacity-planning-completion.md#arm64-host-qualification) retain the two historic failures, the interrupted allocation run and the retry verdicts. The earlier isolated eight-client storage fault still lacks a historical trace. Tenant pacing and an in-flight bound are both executable. A hardware change can shift the achieved request rate.

**Deployment and ownership.** Test inputs used synthetic subjects and short-lived fixture signatures. Real schema coverage and approval, fleet enrollment and continuous renewal, provider custody and retention proof, physical regional fences, route reversal, hosted authority recovery and an approved sustained workload remain operator gates. The deployed package is a private qualification build. Public listener activation requires application-specific credentials and routing. [Release decision](docs/v1-productization-ga-completion.md#arm64-host-qualification)

## Implementation workflow

For each future part:

1. Retrieve the relevant specification sections and verify the corresponding workspace contracts.
2. Add or update the implementation and its focused tests.
3. Add a concise evidence row or completion report; do not copy the specification into this plan.
4. Run the repository architecture, dependency-direction, database-neutrality, formatting, and
   relevant workspace gates.
5. Refresh the retrieval index after each audit batch and before claiming repository-wide coverage.

## Required repository gates

Run the bounded, offline-friendly checks with one Cargo build job when memory is constrained:

```text
cargo fmt --all -- --check
cargo run -q -p aequora-dev -- check
cargo xtask check database-neutrality
cargo xtask check performance
cargo xtask check client-resource
cargo xtask check protocol
cargo xtask check compatibility
cargo xtask check metadata
cargo xtask check jobs
cargo xtask check admin
cargo xtask check diagnostics
cargo xtask check legacy
cargo xtask check security
cargo xtask check change-feed
cargo xtask check registry
cargo xtask check certification
cargo xtask check mobile
cargo xtask check desktop
cargo xtask check local-storage
cargo xtask check reference-implementation
cargo xtask check public-sdk
cargo xtask check storage-adapter-sdk
cargo xtask check postgres-authority
cargo xtask check stoolap-local-persistence
cargo xtask check axum-server
cargo xtask check cli-toolchain
cargo xtask check sqlite-local-adapter
cargo xtask check configuration
cargo xtask check release
cargo xtask check deployment
cargo xtask check observability
cargo xtask check benchmarking
cargo xtask check verification
cargo xtask check supply-chain
cargo xtask check productization

cargo check --workspace --all-targets --all-features --locked --offline
cargo clippy --workspace --all-targets --all-features --locked --offline -- -D warnings
cargo test --workspace --all-features --locked --offline
RUSTDOCFLAGS=-Dwarnings cargo doc --workspace --all-features --no-deps --locked --offline
```

Deployment-specific PostgreSQL, Neon, mobile, soak, capacity, and production benchmark gates are
reported as environment-dependent evidence rather than represented as universal architecture
claims in this plan.

## Change policy

Architecture prose belongs in exactly one numbered `sys-arch` specification. This plan may link to
that prose, summarize implementation status, or record a decision needed to schedule work, but it
must not reproduce the design. Completion reports may cite both the specification and executable
evidence without becoming a second design source.
