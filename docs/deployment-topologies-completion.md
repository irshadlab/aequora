# Part 45 deployment topology completion

Governing specification is [Part 45](../sys-arch/45-deployment-topologies-single-node-ha-multi-region-edge-enterprise-air-gapped-operational-environment-architecture.md).

Part 45 is implemented by `aequora-deployment`, a secret-free descriptor and validation crate that
keeps deployment choices separate from synchronization semantics. It provides topology profiles,
single-writer scope validation, production and air-gap readiness, connection and timeout budgets,
regional consistency routing, failover epoch decisions, and deterministic fleet-drift diagnostics.

`aequora doctor deployment <descriptor.ron>` validates a bounded descriptor without connecting to
infrastructure or printing secrets. Reference assets cover local, OCI, systemd, Kubernetes, and
air-gapped operation. The restore/promotion and rolling-upgrade runbooks make epoch continuity,
fencing, immutable promotion, and migration ownership explicit.

The implementation is intentionally free of SQL drivers, cloud SDKs, container/Kubernetes clients,
Redis, Kafka, NATS, service-mesh APIs, and runtime transports. PostgreSQL remains the authoritative
writer; SQLite and Stoolap remain client-local adapters.


## Executable evidence

`aequora_deployment::DeploymentDescriptor::validate` checks configuration and topology budgets.
`cargo xtask check deployment` runs the `deployment_topology_contracts` suite and validates
reference assets. `DeploymentTopologyFull` (82) binds tests 134–143 to
`AEQ-INV-DEPLOY001`–`DEPLOY010`.

## Remaining / Left & Environment Gates

**Repository and host integration.** The host owns topology provisioning, database and ingress
credential binding, health propagation, and the cutover executor called by the restore runbook.
The [restore and promotion runbook](../deploy/runbooks/restore-and-promotion.md) connects the host's
physical fencing and traffic routing steps to the repository's witnessed preparation and activation
APIs.

**Environment.** Qualify HA, regional lag and failover, edge interruption, DNS/TLS and
upgrade/rollback on the intended topology. Air-gapped acceptance requires isolated target
hardware, an offline artifact set and an actual restore drill.

## December 26 shared host drain

The Axum loopback fixture exercised coordinated worker and listener drain and refusal to claim on pre-drained and immediately stopped startup. Listener errors also begin draining and wait for admitted work. See [worker registration and verification](background-jobs-durable-workflows-side-effects-completion.md#coordinated-worker-and-http-deployment-lifecycle). Physical infrastructure switchover and production process registration remain deployment gates.

## December 26 runtime qualification

The isolated physical streaming drill stopped the writer, verified the lost listener, promoted the caught-up standby and switched a fresh client connection. A separate custody drill moved the protected artifact relation into a dedicated PostgreSQL tablespace on another filesystem. The relation path and distinct device IDs were verified. `native_job_store_preserves_atomicity_dependencies_and_leases` passed in 24.23 s, leaving one artifact record, zero protected bodies and one purge receipt. The tablespace shared the database transaction and fencing authority. Independent object-provider fencing, replica destruction, KMS qualification and regional switchover remain deployment gates (`AEQ-INV-DEPLOY001`–`010`).

See the [batch record and outstanding gates](../plan.md#december-26-runtime-qualification).
