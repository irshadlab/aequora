//! Single-role PostgreSQL maintenance process for a reviewed integrity scan descriptor.
//! Register the exact same descriptor on the operator API and on this worker.
#[path = "support/managed.rs"]
mod managed;
#[path = "support/registration.rs"]
mod registration;
#[path = "support/supervision.rs"]
mod supervision;
use aequora_authority::{
    AuthorityController, AuthorityPromotionPolicy,
    jobs::{JobDescriptor, JobPayloadSchemaVersion, JobRegistry, WorkerId},
};
use aequora_axum::worker_runtime::TokioWorkerGroup;
use aequora_server::jobs::{JobWorkerConfig, WorkerShutdown};
use aequora_store_postgres::{
    SqlxPostgresBackend, job_store::PostgresJobStore, maintenance_workers::IntegrityScanHandler,
};
use aequora_types::{AuthorityEpoch, AuthorityId, AuthorityInstanceId, RegionId};
use std::{env, io::Read, sync::Arc};
use tokio::sync::watch;
type Failure = Box<dyn std::error::Error + Send + Sync>;

struct Identity {
    authority: AuthorityId,
    instance: AuthorityInstanceId,
    epoch: AuthorityEpoch,
    region: RegionId,
}
impl Identity {
    fn parse(args: &[String]) -> Result<Self, Failure> {
        let [authority, instance, epoch, region] = args else {
            return Err(
                "expected authority UUID, instance UUID, epoch, and registry region".into(),
            );
        };
        let result = Self {
            authority: authority.parse()?,
            instance: instance.parse()?,
            epoch: AuthorityEpoch::new(epoch.parse()?)?,
            region: RegionId::new(region.parse()?),
        };
        if result.authority.as_uuid().is_nil()
            || result.instance.as_uuid().is_nil()
            || result.region.get() == 0
        {
            return Err("invalid deployment identity".into());
        }
        Ok(result)
    }
}
fn reviewed_descriptor(bytes: &[u8]) -> Result<JobDescriptor, Failure> {
    let (descriptor, rest): (JobDescriptor, &[u8]) = postcard::take_from_bytes(bytes)?;
    if !rest.is_empty()
        || bytes.len() > 16384
        || postcard::to_stdvec(&descriptor)? != bytes
        || descriptor.requires_external_idempotency
        || descriptor.payload_versions != [JobPayloadSchemaVersion::new(1)?].into()
        || !descriptor.required_capabilities.is_empty()
        || descriptor.attempt_timeout_ms == 0
        || descriptor.attempt_timeout_ms > 300_000
    {
        return Err("unsupported integrity scan descriptor".into());
    }
    descriptor.verify()?;
    Ok(descriptor)
}
async fn deployment(
    url: &str,
    identity: Identity,
    descriptor: JobDescriptor,
) -> Result<aequora_axum::worker_runtime::WorkerDeployment, Failure> {
    let backend = Arc::new(
        SqlxPostgresBackend::open_existing_runtime(url, 4)
            .await
            .map_err(|_| "worker runtime database or schema unavailable")?,
    );
    if !backend.readiness().await?.is_ready() {
        return Err("worker requires a ready PostgreSQL writer".into());
    }
    let state = backend
        .load_authority_state()
        .await?
        .ok_or("missing initialized authority")?;
    let authority =
        AuthorityController::new(state, AuthorityPromotionPolicy::default()).authorize_write()?;
    if authority.authority_id != identity.authority
        || authority.instance_id != identity.instance
        || authority.epoch != identity.epoch
    {
        return Err("worker authority identity mismatch".into());
    }
    let worker_id = WorkerId::new();
    let config = Arc::new(JobWorkerConfig {
        worker_id,
        capabilities: std::collections::BTreeSet::new(),
        allowed_regions: [identity.region].into(),
        lease_duration_ms: descriptor.attempt_timeout_ms + 30_000,
        maximum_claim_batch: 1,
        class_concurrency: [(descriptor.concurrency_class, 1)].into(),
        idle_backoff_ms: 1000,
        failure_backoff_ms: 5000,
    });
    let mut registry = JobRegistry::new();
    let kind = descriptor.kind;
    registry.register(descriptor)?;
    let registry = Arc::new(registry);
    let mut workers = TokioWorkerGroup::default();
    workers.register_local(
        kind,
        Arc::new(IntegrityScanHandler {
            backend: backend.clone(),
            authority,
            worker_id,
        }),
    )?;
    workers.validate(&registry, &config)?;
    let store = Arc::new(
        PostgresJobStore::new(backend.pool().clone(), authority, registry.clone())
            .with_worker_region(identity.region),
    );
    Ok(aequora_axum::worker_runtime::WorkerDeployment {
        workers,
        registry,
        config,
        store,
    })
}
fn descriptor() -> Result<JobDescriptor, Failure> {
    use aequora_authority::jobs::{
        ConcurrencyClass, ErrorClass, JitterPolicy, JobKind, RetryPolicy,
    };
    Ok(JobDescriptor {
        kind: JobKind::new(3)?,
        payload_versions: [JobPayloadSchemaVersion::new(1)?].into(),
        retry_policy: RetryPolicy {
            max_attempts: Some(3),
            base_delay_ms: 10,
            max_delay_ms: 1000,
            jitter: JitterPolicy::Full,
            retryable_errors: [ErrorClass::InfrastructureTransient].into(),
        },
        attempt_timeout_ms: 30_000,
        concurrency_class: ConcurrencyClass::DatabaseLight,
        required_capabilities: std::collections::BTreeSet::new(),
        requires_external_idempotency: false,
    })
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args: Vec<_> = env::args().skip(1).collect();
    if args == ["--example-descriptor"] {
        use std::io::Write;
        std::io::stdout().write_all(&postcard::to_stdvec(&descriptor()?)?)?;
        return Ok(());
    }
    let settings = managed::Settings::load(&["AUTHORITY", "INSTANCE", "EPOCH", "REGION"])?;
    let (mode, descriptor_path, ids) = match (settings.as_ref(), args.as_slice()) {
        (Some(settings), [mode]) => (
            mode,
            settings.path("scan.postcard"),
            settings.route.as_slice(),
        ),
        (None, [mode, path, ids @ ..]) => (mode, std::path::PathBuf::from(path), ids),
        _ => return Err("expected mode and the deployment's reviewed worker inputs".into()),
    };
    if !matches!(
        mode.as_str(),
        "--check" | "--check-renewal" | "--run" | "--request"
    ) {
        return Err("unknown maintenance command".into());
    }
    let identity = Identity::parse(ids)?;
    if identity.authority != managed::authority(settings.as_ref())? {
        return Err("unexpected deployment authority".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(descriptor_path)?
        .take(16385)
        .read_to_end(&mut bytes)?;
    let descriptor = reviewed_descriptor(&bytes)?;
    let approval = managed::approval(
        settings.as_ref(),
        "integrity-worker",
        &ids.join("/"),
        &bytes,
    )?;
    if mode == "--request" {
        approval.request();
        return Ok(());
    }
    managed::authorize(settings.as_ref(), &approval)?;
    let host = deployment(
        &registration::runtime_url("AEQUORA_WORKER_RUNTIME_URL")?,
        identity,
        descriptor,
    )
    .await?;
    if mode == "--check-renewal" {
        approval.check_renewal(approval.until)?;
        println!("Replacement worker approval verified. No job claimed.");
        return Ok(());
    }
    if mode == "--check" {
        approval.remaining()?;
        println!("Integrity scan registration verified. No job claimed.");
        return Ok(());
    }
    let (stop, rx) = watch::channel(WorkerShutdown::Running);
    let run = host.workers.run(host.registry, host.config, host.store, rx);
    tokio::pin!(run);
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let lease = approval.remaining()?;
    let manager = supervision::Supervision::ready()?;
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            () = tokio::time::sleep(lease) => Ok(()),
            _ = term.recv() => Ok(()),
        }
        #[cfg(not(unix))]
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            () = tokio::time::sleep(lease) => Ok(()),
        }
    };
    tokio::select! {
        result = &mut run => result,
        signal = manager.until_stop(shutdown) => {
            stop.send_replace(WorkerShutdown::StopClaiming);
            run.await?;
            signal?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_authority::{
        AuthorityRole, AuthorityRuntimeMode, AuthorityState,
        admin::{
            AdminAction, AdminCommand, AdminError, AdminOperationId, AdminPrincipal,
            AdminReasonCode, AdminService, AssuranceLevel, PermissionId,
        },
        jobs::{JobKind, JobState},
    };
    use aequora_protocol::integrity::{IntegrityGeneration, PartitionScheme};
    use aequora_store::{CommitOperation, CommitOutcome};
    use aequora_store_postgres::{
        PostgresBackend,
        admin_store::{AdminBlockingRuntime, IntegrityScanRequest, PostgresAdminStore},
    };
    use aequora_types::{
        ActorId, DeviceId, EntityId, EntityRef, EntityType, EntityVersion, EventId,
        HybridTimestamp, LineageContext, NodeId, OperationId, SyncScopeId, TenantId,
    };
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    struct Runtime(tokio::runtime::Handle);
    impl AdminBlockingRuntime for Runtime {
        fn wait<T>(
            &self,
            work: impl std::future::Future<Output = Result<T, AdminError>> + Send,
        ) -> Result<T, AdminError> {
            self.0.block_on(work)
        }
    }
    #[test]
    fn admission_refuses_foreign_effect_capabilities_schema_and_trailing_data()
    -> Result<(), Failure> {
        let original = descriptor()?;
        let mut bytes = postcard::to_stdvec(&original)?;
        assert_eq!(reviewed_descriptor(&bytes)?, original);
        bytes.push(0);
        assert!(reviewed_descriptor(&bytes).is_err());
        for altered in [
            JobDescriptor {
                requires_external_idempotency: true,
                ..original.clone()
            },
            JobDescriptor {
                attempt_timeout_ms: 300_001,
                ..original.clone()
            },
            JobDescriptor {
                payload_versions: [JobPayloadSchemaVersion::new(2)?].into(),
                ..original.clone()
            },
        ] {
            assert!(reviewed_descriptor(&postcard::to_stdvec(&altered)?).is_err());
        }
        Ok(())
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires a dedicated empty PostgreSQL job database"]
    #[allow(clippy::too_many_lines)]
    async fn registered_worker_claims_a_reviewed_scan_and_commits_its_receipt()
    -> Result<(), Failure> {
        let url = env::var("AEQUORA_TEST_POSTGRES_RUNTIME_URL")?;
        assert!(
            SqlxPostgresBackend::open_existing_runtime(&url, 2)
                .await
                .is_err()
        );
        let backend = SqlxPostgresBackend::connect(&url, 3).await?;
        let mut state = AuthorityState::new(
            AuthorityId::new(),
            AuthorityInstanceId::new(),
            AuthorityRole::Primary,
            1,
        );
        state.runtime_mode = AuthorityRuntimeMode::Serving;
        let state = backend.initialize_authority_state(state).await?;
        let authority = AuthorityController::new(state, AuthorityPromotionPolicy::default())
            .authorize_write()?;
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let payload = vec![1, 2, 3];
        let outcome = backend
            .commit_operation(CommitOperation {
                authority: Some(authority),
                operation_id: OperationId::new(),
                event_id: EventId::new(),
                operation_lineage: LineageContext::root(),
                actor_id: ActorId::new(),
                device_id: DeviceId::new(),
                operation_kind: 1,
                tenant_id: tenant,
                scope_id: scope,
                entity: EntityRef {
                    entity_type: EntityType::new(1)?,
                    entity_id: EntityId::new(),
                },
                expected_version: None,
                next_version: EntityVersion::INITIAL,
                change_kind: aequora_protocol::ChangeKind::Upsert,
                command_digest: *blake3::hash(&payload).as_bytes(),
                payload,
                timestamp: HybridTimestamp {
                    physical_ms: 1,
                    logical: 0,
                    node: NodeId::new(),
                },
            })
            .await?;
        assert!(matches!(outcome, CommitOutcome::Applied(_)));
        let identity = || Identity {
            authority: authority.authority_id,
            instance: authority.instance_id,
            epoch: authority.epoch,
            region: RegionId::new(1),
        };
        assert!(
            deployment(
                &url,
                Identity {
                    instance: AuthorityInstanceId::new(),
                    ..identity()
                },
                descriptor()?
            )
            .await
            .is_err()
        );
        let host = deployment(
            &url,
            identity(),
            reviewed_descriptor(&postcard::to_stdvec(&descriptor()?)?)?,
        )
        .await?;
        let admin = Arc::new(
            PostgresAdminStore::new(
                backend.pool().clone(),
                authority,
                Runtime(tokio::runtime::Handle::current()),
            )
            .with_job_registry(host.registry.clone()),
        );
        let request = IntegrityScanRequest {
            tenant,
            scope,
            authority_id: authority.authority_id,
            authority_epoch: authority.epoch,
            kind: JobKind::new(3)?,
            version: JobPayloadSchemaVersion::new(1)?,
            retention_class: 1,
            generation: IntegrityGeneration(1),
            scheme: PartitionScheme::new(4)?,
            max_entities: 10,
            max_payload_bytes: 1024,
        };
        let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
        let actor = AdminPrincipal {
            principal_id: "scan-fixture".into(),
            tenant_scope: Some(tenant),
            permissions: [PermissionId::IntegrityScan].into(),
            assurance: AssuranceLevel::Mfa,
            authenticated_at_unix_ms: now,
            expires_at_unix_ms: now + 60000,
            break_glass_session_id: None,
        };
        let operation = AdminOperationId::new();
        let submit = admin.clone();
        let principal = actor.clone();
        let job = tokio::task::spawn_blocking(move || {
            let service = AdminService::new(submit.clone(), submit.clone(), submit.clone());
            let accepted = service.submit(
                AdminAction {
                    admin_operation_id: operation,
                    actor: principal,
                    reason: AdminReasonCode::IncidentResponse,
                    reason_note: Some("reviewed integrity job".into()),
                    command: AdminCommand::ScanIntegrity {
                        target: submit.integrity_scan_target(&request)?,
                    },
                    plan: None,
                },
                now,
            )?;
            accepted.job_id.ok_or(AdminError::StoreContract)
        })
        .await??;
        let (stop, rx) = watch::channel(WorkerShutdown::Running);
        let store = host.store.clone();
        let task = tokio::spawn(async move {
            host.workers
                .run(host.registry, host.config, host.store, rx)
                .await
        });
        let observed = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let status = store.status(job, tenant).await?;
                if status.state == JobState::Completed {
                    return Ok::<_, Failure>(status);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        stop.send_replace(WorkerShutdown::StopClaiming);
        tokio::time::timeout(Duration::from_secs(5), task).await???;
        assert_eq!(observed??.attempt_count, 1);
        let receipt = tokio::task::spawn_blocking(move || {
            admin.recover_postgres_completion(operation, &actor, now)
        })
        .await??;
        assert_eq!(
            receipt.status,
            aequora_authority::admin::AdminOperationStatus::Completed
        );
        Ok(())
    }
}
