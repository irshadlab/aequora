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

## December 27 signed host admission

The [worker unit](../deploy/systemd/aequora-worker.service) and [collector unit](../deploy/systemd/aequora-collector.service) use dynamic users, protected filesystems, service-manager credentials and separate registration checks before startup. Build both examples with `cargo build --release --locked -p aequora --features postgres,axum --example postgres_workers --example postgres_collector`. Install the executables in `/usr/libexec/aequora/` on an approved Linux host with systemd credential support.

Under `/etc/aequora/worker` or `/etc/aequora/collector`, provision the following files from trusted host configuration. Keep each directory private to the service manager. Set the public key independently of the submitting operator.

| File | Expected contents |
| --- | --- |
| `runtime-url` | Role-specific PostgreSQL runtime URL, up to 8,192 bytes. The host delivers this via `LoadCredential`. Supplying the role’s development URL variable as well fails admission. |
| `registration.env` | `AEQUORA_APPROVED_AUTHORITY` (authority UUID), `AEQUORA_APPROVED_FROM_MS` and `AEQUORA_APPROVED_UNTIL_MS` (Unix milliseconds), plus the role inputs below. |
| `approver.ed25519` | Independently pinned 32-byte raw public key for the role. |
| `approval.sig` | Detached 64-byte Ed25519 signature of the exact request including its final LF. |
| `scan.postcard` or `grant` | Reviewed worker descriptor or incident grant, respectively. |

Install the role-specific files before enabling the units. Leave `AEQUORA_WORKER_RUNTIME_URL` and `AEQUORA_COLLECTOR_RUNTIME_URL` unset when systemd supplies the credential.

In the worker environment set `AUTHORITY`, `INSTANCE`, `EPOCH` and `REGION` per [Part 23](background-jobs-durable-workflows-side-effects-completion.md#december-27-signed-host-admission). In the collector environment set `AEQUORA_COLLECTOR_LOOPBACK` as in [Part 39](axum-server-integration-completion.md#december-27-signed-host-admission). Stage complete, reviewed files before starting the matching unit. Unit preflight uses `--check`. The active process verifies its inputs again. Refresh approval by replacing the reviewed credentials and deliberately restarting the role. Pay attention to renewal intervals. Expiry stops service and calls for a new approval.

Local evidence included separate signed launches with service-manager style credential directories, an actual PostgreSQL writer, real process termination signals, and `systemd-analyze verify` on both templates with the executable prefix pointed at local binaries. The service manager still needs installation, access policy, monitoring and well-timed renewal on the target fleet (AEQ-INV-DEPLOY001–010).

See [local verification and production gates](../plan.md#december-27-signed-host-admission-and-cutover).

## December 27 provider custody and recovery

The [independent reviewer unit](../deploy/systemd/aequora-review@.service) runs once per externally authorized decision. All three role templates passed `systemd-analyze verify` with the executable directory set to the local binaries. Each role’s detached signature passed local host admission on PostgreSQL. The installation boundary is the system manager on the operator’s separately protected approval host.

Build with `cargo build --release --locked -p aequora-http --features custody --example transit_review`. Install `transit_review` in `/usr/libexec/aequora/`. For each role use an independent Transit key named `host-approval-ROLE` with its own short-lived credential allowed only to sign with that exact key. Provision the corresponding pin to the host through a separate trusted channel.

| Reviewer input | Definition |
| --- | --- |
| `/etc/aequora/reviews/ROLE/policy.env` | `AEQUORA_TRANSIT_ORIGIN` (bare HTTPS origin), `AEQUORA_TRANSIT_VERSION` (pinned positive version), `REVIEWED_ROUTE` (trusted authority-prefixed route), `AEQUORA_APPROVED_FROM_MS` and `AEQUORA_APPROVED_UNTIL_MS`. |
| `approver.ed25519` and `transit-ca.pem` | The reviewed 32-byte raw public pin and the provider CA in PEM format. |
| `transit-token` | Short-lived role-specific signing credential. Provision inside the private role directory. |
| `request` and `reviewed` | Exact request bytes including the trailing newline, and the independently reviewed task file, collector grant or canonical worker descriptor. |

Use instances `aequora-review@integrity-worker.service`, `aequora-review@collector.service` or `aequora-review@task-review.service`. Start a single approved instance after the approver checks both the original evidence and the requested route. The unit stages a new signature under `/var/lib/aequora-review-ROLE/approval.sig`. The application must receive the verified signature through the deployment operator's promotion process. Archive the finished decision separately before the next review. An occupied output path causes refusal. The reviewer never holds a database URL. The worker and collector have separate runtime credentials.

For a manual review use `transit_review ROLE AUTHORITY/ROUTE ISSUED_MS UNTIL_MS REVIEWED_FILE REQUEST`. The credential variables are defined in [Part 43](configuration-secrets-runtime-policy-feature-flags-completion.md#december-27-provider-custody-and-recovery). Operation requires an approved operator station, a production role registry, trusted policies, managed keys, staged rollout and supervised operation. No unit was installed into a system manager during the drill.

**Approval routes.** Set `REVIEWED_ROUTE` from a protected independent registry. The worker uses `AUTHORITY/AUTHORITY/INSTANCE/EPOCH/REGION` because the host prefixes the four checked arguments with the approved authority. The collector uses `AUTHORITY/IP:PORT` with the exact canonical loopback listener. The task operator uses `AUTHORITY/--task-publish-journal/TENANT/SCOPE/CURSOR` or its snapshot counterpart. Compare the entire original inventory to independent business evidence. Preserve the request’s trailing newline and exact file bytes. The detached approval is delivered outside the reviewer workflow by the deployment operator.

The reviewer must be isolated from both runtime roles. The qualification used live role-specific TLS signing, raw pins, three signed command admissions and a private staging file. The fleet owner must still promote each approved role, configure expirations and supply process-manager evidence.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)
