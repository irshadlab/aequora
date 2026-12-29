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

In the worker’s `registration.env`, set `AUTHORITY`, `INSTANCE`, `EPOCH` and `REGION` per [Part 23](background-jobs-durable-workflows-side-effects-completion.md#december-27-signed-host-admission). In the collector’s `registration.env`, set `AEQUORA_COLLECTOR_LOOPBACK` as in [Part 39](axum-server-integration-completion.md#december-27-signed-host-admission). Stage complete, reviewed files before starting the matching unit. Unit preflight uses `--check`. The active process verifies its inputs again. Refresh approval by replacing the reviewed credentials and deliberately restarting the role. Pay attention to renewal intervals. Expiry stops service and calls for a new approval.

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

For a manual review outside service-manager credential mode use `transit_review ROLE AUTHORITY/ROUTE ISSUED_MS UNTIL_MS REVIEWED_FILE REQUEST`. The credential variables are defined in [Part 43](configuration-secrets-runtime-policy-feature-flags-completion.md#december-27-provider-custody-and-recovery). Operation requires an approved operator station, a production role registry, trusted policies, managed keys, staged rollout and supervised operation. No unit was installed into a system manager during the drill.

**Approval routes.** Set `REVIEWED_ROUTE` from a protected independent registry. The worker uses `AUTHORITY/AUTHORITY/INSTANCE/EPOCH/REGION` because the host prefixes the four checked arguments with the approved authority. The collector uses `AUTHORITY/IP:PORT` with the exact canonical loopback listener. The task operator uses `AUTHORITY/--task-publish-journal/TENANT/SCOPE/CURSOR` or its snapshot counterpart. Compare the entire original inventory to independent business evidence. Preserve the request’s trailing newline and exact file bytes. The detached approval is delivered outside the reviewer workflow by the deployment operator.

The reviewer must be isolated from both runtime roles. The qualification used live role-specific TLS signing, raw pins, three signed command admissions and a private staging file. The fleet owner must still promote each approved role, configure expirations and supply process-manager evidence.

[Verification and outstanding production gates](../plan.md#december-27-provider-custody-and-recovery)

## Fenced file retention and supervised hosts

The Linux hosts share [service notifications](../crates/aequora/examples/support/supervision.rs). `postgres_workers` announces readiness after signed admission, writer identity and handler validation. `postgres_collector` validates the grant and binds its loopback listener before announcing readiness. Both recheck approval time after startup work. The manager receives `READY=1` only in serving mode. The same runtime sends `WATCHDOG=1` halfway through the configured period and sends `STOPPING=1` when it begins draining. Manager loss closes admission. The signal measures runtime liveness. Claims and diagnostics retain their own authorization and provider checks.

Use the paired units and binaries together. Both units set `Type=notify`, `NotifyAccess=main`, a 60-second startup deadline, a 45-second watchdog, up to three starts per 120 seconds and a 360-second stop timeout. A clean credential expiry exits successfully. The fleet owner schedules renewal and explicit restart with new reviewed inputs before expiry. Watch for admission failures, missed heartbeats and start-limit exhaustion.

`systemd-analyze verify` passed for all three units using local executable paths. A private Unix datagram listener observed two signed processes with separate credentials against a disposable PostgreSQL writer. Preflight emitted no readiness event. Both processes became ready and emitted two watchdog notifications under a 400 ms test timeout. Worker SIGTERM and collector grant expiry each produced a stopping notification and exit 0. Tests also exercise the abstract socket and listener disappearance. The release requires the target system manager. Target systemd installation, credential renewal and alert delivery remain operator gates (AEQ-INV-DEPLOY001).

A Linux user-level systemd manager loaded two temporary services with `LoadCredential`, startup checks, a private reviewed authority, independent synthetic role approvals, `Type=notify`, main-process notification access and a three-second watchdog. Both reached active/running and advanced their manager-owned watchdog timestamp under the same PID. Killing the disposable worker caused one restart. The manager observed a fresh PID and the replacement passed preflight again. The collector exited at approval expiry. Both temporary units were stopped and garbage collected. The qualification used debug binaries, a short restart delay and the user manager's absolute credential directory. The production templates use dynamic users, protected system paths, `%d` and a 45-second watchdog.

The live PostgreSQL worker claimed a reviewed integrity scan and committed its receipt. `live_external_collector_refuses_wrong_incident_and_marks_partial_coverage` refused cross-incident access over loopback. Credential injection, keepalive, draining and restart have process evidence on one Linux host. Host-image signature, reviewer separation on fleet hardware, renewal, manager activation on boot and cross-node rollout require the target environment.

The managed test database accepted traffic on the restored route only after the prior writer denied new direct and pooled sessions and the old live session failed. See [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#fenced-file-retention-and-supervised-hosts) for the test boundary.

[Verification and deployment gates](../plan.md#fenced-file-retention-and-supervised-hosts)

## Credential rotation, writer fencing and measured load

Both [worker](../crates/aequora/examples/postgres_workers.rs) and [collector](../crates/aequora/examples/postgres_collector.rs) accept `--check-renewal` with the same reviewed inputs as `--check`. The worker still requires the descriptor and authority, instance, epoch and region. The collector checks the loopback address and builds the reviewed route while the serving listener holds the port. It skips binding only in renewal mode. Startup checks and serving mode still require the real bind. The staging commands exit before readiness, claims or requests.

Stage reviewed inputs in a separate private credential generation. Use the independently trusted pin and actual runtime identity. Run renewal validation against the writer while the original unit serves. `Registration::check_renewal` requires an active signed interval and more than 60 seconds left after database checks, including the collector grant deadline. This reserves one startup timeout. Allow for actual drain, distribution and approval delays separately. Keep the existing unit serving on preflight failure. Restart with the reviewed generation, require the normal `--check`, wait for a new ready PID and verify advancing watchdog timestamps. Keep secrets in credentials. A staged approval cannot authorize another route or relax the limit on a signed grant.

A Linux user manager launched both signed roles against disposable PostgreSQL. In each role, the next signature under the earlier public key failed. An independently staged replacement pin and signed input passed. The serving PID stayed active during staging. The occupied collector port refused normal preflight while renewal validation succeeded. After stopping each previous unit, the replacement started with a fresh PID and advanced its watchdog timestamp under a three-second watchdog. Both replacements stopped and all temporary units were retired. `renewal_requires_a_full_startup_window_for_both_grants` tests the start, equality, expiry and shorter-role boundaries.

**Remaining.** This temporary test used generated identities and local manager credentials. An operator must protect the pin distribution channel, review real assignments, provision system units at boot, supervise credential deadlines and demonstrate multi-node rollout and rollback. See [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#credential-rotation-writer-fencing-and-measured-load) for the separate routing exercise (AEQ-INV-DEPLOY001).

[Qualification record and open gates](../plan.md#credential-rotation-writer-fencing-and-measured-load)

## Signed attendance pages, receipt rotation and release trials

[Worker renewal](../deploy/systemd/aequora-worker-renewal.service) and [collector renewal](../deploy/systemd/aequora-collector-renewal.service) are static oneshot services with a 60-second deadline. Each runs `--check-renewal` on the same executable used for serving. The service manager takes the approver pin from the active role's trusted directory. The staged directory supplies the proposed registration, database credential, signature and workload file. The unit retains dynamic users, private devices and temporary files, read-only system paths, a restrictive umask and an empty capability bounding set.

### Fleet admission and rollback procedure

1. Install the qualified binaries in `/usr/libexec/aequora/`. Install the two serving services, both renewal services and both path watchers in the system unit search path. Install the reviewer template on the independent approval host. Run `systemd-analyze verify` on the target image. Enable the two regular services. The renewal units have no boot activation target.
2. Place each reviewed generation in a root-controlled directory. Under `/etc/aequora/worker/staged/` stage `registration.env`, `runtime-url`, `approval.sig` and `scan.postcard`. For the collector stage `grant` instead of the descriptor under `/etc/aequora/collector/staged/`. Keep each role's `approver.ed25519` in its trusted parent. Treat `registration.env` as a fixed set of assignments delivered by `LoadCredential`. Provision `runtime-url` from the trusted deployment controller. The staged generation must never select the approver pin.
3. Start `aequora-worker-renewal.service` and `aequora-collector-renewal.service` separately. Check successful exit. Failure leaves the serving credentials in place. Hold the generation immutable through review and rollout. Reject a staged change of trust root through this channel.
4. After owner approval, drain a single node, switch its reviewed credential generation atomically, restart the serving unit and check admission, PID, watchdog, grant time and routing. Normal start repeats checks and collector bind. On failure keep traffic drained, restore the prior generation if still valid and approved, and repeat checks before returning traffic. Otherwise keep the node fenced pending a new grant. Roll through other nodes only after the canary passes.

**Evidence.** A private installation root held four unit definitions and both release executables. `systemctl --root` enabled only the two serving units. Both renewal units reported static. `systemd-analyze verify` passed on the staged root. Rehearsal under the user manager used temporary units with the credential paths and arguments from each template. Each role accepted a signed candidate, refused a damaged signature, refused a foreign pin and accepted restored evidence. The production system sandbox, boot, operator rotation, fleet renewal and live routing require target-host trials. See [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) and [Part 47](benchmarking-capacity-planning-completion.md#signed-attendance-pages-receipt-rotation-and-release-trials) (AEQ-INV-DEPLOY001).

[Trial record and deployment gates](../plan.md#signed-attendance-pages-receipt-rotation-and-release-trials)

## Tenant pacing and staged approval checks

The [worker watcher](../deploy/systemd/aequora-worker-renewal.path) and [collector watcher](../deploy/systemd/aequora-collector-renewal.path) each start their paired one-shot preflight. Install the renewal units, protect the approver pin separately from staged files and restrict the staged directory and environment file to the trusted installer. Enable both path units on Linux hosts that use this delivery model. Close all files in the reviewed staged generation before atomically replacing its `review.ready` marker. Only the marker triggers preflight. Avoid concurrent changes until the oneshot exits. The trigger limit admits three starts per 120 seconds. Monitor unit failure and reset only after diagnosing repeated invalid delivery.

The private installation image verified six units against two release binaries. Both serving services and both watchers enabled successfully. The two preflight services remained static. Disabling the enabled set removed its installation links. A user-manager trial loaded disposable equivalents with scratch paths, release executables, private reviewed credentials and a loopback PostgreSQL authority. For each role, three marker updates delivered signed approval, invalid approval and repaired approval. Observed exit codes were 0, 1 and 0 for both. The watcher only requests evaluation. The serving process, trust root and promotion of the reviewed generation stay under the existing deployment process. The user manager check exercised the workload and trigger behavior. Boot-time sandboxing, end-to-end renewal and alert receipt on the actual fleet require a fleet owner.

Follow the previous generation activation and reversal procedure. Keep the deployment controller as the only writer to trusted role configuration. Refer to [Part 16](authority-failover-timeline-epochs-fork-detection-completion.md#tenant-pacing-and-staged-approval-checks) for database authority fencing and [Part 47](benchmarking-capacity-planning-completion.md#tenant-pacing-and-staged-approval-checks) for capacity gates. AEQ-INV-DEPLOY001–010.

[Qualification results and open production work](../plan.md#tenant-pacing-and-staged-approval-checks)

## Managed credentials and bounded load

Install `postgres_workers`, `postgres_collector` and `transit_review` together with their matching units. The serving and renewal units pass the mode alone. The [review template](../deploy/systemd/aequora-review@.service) passes just the role. Keep the original executables and units paired for rollback. A mixed installation can fail argument validation.

**Credential migration.** Leave the paths in the tables above in place. The units now deliver `registration.env` and `policy.env` via `LoadCredential`. Use one literal, unquoted `NAME=value` per line. Omit spaces, shell syntax and variable expansion. Blank lines and comments starting with `#` are allowed. Each of these two metadata files is limited to 4,096 bytes. Stage a complete registration generation before updating its `review.ready` marker. Start the separate reviewer only after an authorized operator has checked its policy and inputs. Replace any older unreviewed files that included environment overrides. Include each common field and exactly the fields for that role. Reissue the review for any signed input change.

For active and staged checks, [managed settings](../crates/aequora/examples/support/managed.rs) select the credential directory once and read the manager’s fixed filenames. Keep the role pin in the trusted parent directory. Deliver the runtime URL with its role credentials through `runtime-url`. Test admission under the service identity with a clean environment. The local user-manager trial initially lacked the test database login available in the interactive shell. Supplying the private runtime credential let both roles reach readiness. While each role was serving, a separate renewal process rejected a substituted signature and accepted the restored reviewed one. The original process stayed alive. The direct socket probe observed readiness, watchdog and orderly termination. Seven unit and watcher files passed `systemd-analyze verify` using private executable paths.

For service-manager use, keep the trusted `policy.env`, pin and provider CA independent of submitted requests. Only the reviewed operator controls the role origin and output directory. The reviewer requires absolute manager-supplied paths for `CREDENTIALS_DIRECTORY` and `STATE_DIRECTORY`. It writes `approval.sig.pending`, flushes the full 64-byte decision and hard-links it as `approval.sig` without replacing an earlier file. Require a private state directory supporting hard links. Promote only a verified final signature. After interruption, stop the reviewer and preserve both names for inspection. Reconcile the reviewed file, route, interval, trust pin and signing audit before clearing an abandoned pending name. Archive each earlier decision before staging another.

**Acceptance.** `AEQ-INV-DEPLOY001` through `DEPLOY010` still require target-image, boot, controller and rollout evidence. Drain each node before switching generations as described above. Record the fleet identity, pin generation, expiry and rollback outcome. Access to the deployed fleet is outstanding.

[Qualification results and open production work](../plan.md#managed-credentials-and-bounded-load)

## ARM64 host qualification

The supplied two-CPU ARM64 host accepted locally compiled GNU/Linux binaries. The local release build used Cargo's locked dependency graph, Zig, the installed Rust standard library sources, optimization level 2 and LTO disabled. SSH used first-connection trust and a private host-key pin. The host verified matching SHA-256 digests before running the test binaries. Credentials and workspace source stayed out of the archive.

**Installed files.** The SSH account owns `~/.local/share/aequora/qualification/arm64-9c18a21e2d69`. Run `sha256sum -c SHA256SUMS` there. The twelve entries cover `realworld_server`, `realworld_stress`, `postgres_workers`, `postgres_collector`, `transit_review` and seven templates. Executable prefixes in the copied templates point to that directory. `systemd-analyze verify --man=no` passed for both services, both renewal services, both path triggers and the review template. This directory holds executable and unit bytes only, plus their manifest.

**Isolation.** The synthetic HTTP workload, generator and PostgreSQL cluster ran inside a transient user unit on CPU 1 with nice 15 and a private working directory. Each run generated its own HTTP key and used loopback ports. A separate per-trial PostgreSQL credential authenticated TCP connections. The user manager reported unbounded CPU and memory controls during preflight. Direct affinity checks and a two-second resource and process guard supplied the trial limits. Existing API and worker processes stayed active with stable PIDs and zero restarts at all checks.

**Grant replacement.** The host ran transient user services with `Type=notify`, a watchdog, private systemd credentials and a fixed time limit. The worker reached readiness, denied a substituted signature during renewal and accepted the corrected approval. The first shutdown controller lost access to the user bus when I applied the database-only environment to it. I corrected the controller and repeated the complete sequence for each role in a new private authority.

Both the integrity worker and incident collector passed initial `--check` and `--run` with synthetic credentials. The active unit stayed ready through an invalid signature denial and the subsequent valid `--check-renewal`. Each role stopped and restarted with the replacement, reported readiness, stayed active through the observation interval and stopped cleanly. Test-only keys and the disposable authority existed solely for these units. Worker deployment and collector renewal use distinct registration inputs and signature domains. Deployed fleet renewal needs independent signer custody, approved routes, long-run delivery monitoring and host policy acceptance (AEQ-INV-DEPLOY001–010).

The release manifest SHA-256 is `ce5505240dc903935bf93d987a50b98519ef0267e7193e380abff37951ee55d5`. The temporary test units, fixture credentials, four stopped PostgreSQL clusters and identities were removed. User-service runtime settings applied to the trials. Operator installation of the protected system templates and review of production credentials remain open.

The public release still requires owner-controlled runtime grants, a dedicated application listener and approved routes. [Host results](benchmarking-capacity-planning-completion.md#arm64-host-qualification)
