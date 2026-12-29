//! Ephemeral authoritative server used only by the local stress and chaos harness.

#[path = "support/stress_auth.rs"]
mod stress_auth;

use aequora_authority::executor::{
    AuthContext, AuthoritativeMutation, CurrentEntity, DomainOperation, ExecutionError,
    OperationHandler, OperationRegistry, ScopeAuthorizer,
};
use aequora_axum::{
    AuthenticationFailure, AxumConfig, HttpAuthenticator, PresentedCredential, ReadinessProbe,
    router_with_authenticator,
};
use aequora_observability::AtomicMetrics;
use aequora_protocol::clock::SystemClock;
use aequora_protocol::conflict::RejectConflicts;
use aequora_protocol::{ChangeKind, OperationEnvelope, SessionMetadata};
use aequora_server::{ExchangeService, SyncServer};
use aequora_testkit::InMemoryAuthoritativeStore;
use aequora_types::{ActorId, EntityId, NodeId};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    env,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use stress_auth::StressAuthKey;

const DEFAULT_PORT: u16 = 8_443;
const MAX_TITLE_BYTES: usize = 256;
const MAX_STATUS_BYTES: usize = 32;
const MAX_NOTES_BYTES: usize = 4_096;
const MAX_BODY_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TaskOperation {
    pub task_id: EntityId,
    pub title: String,
    pub assignee: ActorId,
    pub priority: u8,
    pub status: String,
    pub notes: String,
}

impl DomainOperation for TaskOperation {
    const KIND: u16 = 200;
    const CURRENT_SCHEMA: u16 = 1;
}

#[cfg(feature = "postgres")]
type Failure = Box<dyn std::error::Error>;
#[cfg(feature = "postgres")]
#[path = "support/registration.rs"]
mod registration;
#[cfg(feature = "postgres")]
#[path = "support/task_coverage.rs"]
mod task_coverage;

struct TaskScopeAuthorizer;

#[async_trait]
impl ScopeAuthorizer for TaskScopeAuthorizer {
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError> {
        if auth.tenant_id == session.tenant_id {
            Ok(())
        } else {
            Err(ExecutionError::unauthorized("tenant mismatch"))
        }
    }
}

struct TaskOperationHandler;

#[async_trait]
impl OperationHandler<TaskOperation> for TaskOperationHandler {
    async fn authorize(
        &self,
        auth: &AuthContext,
        command: &TaskOperation,
        envelope: &OperationEnvelope,
    ) -> Result<(), ExecutionError> {
        if command.task_id != envelope.entity.entity_id || command.assignee != auth.actor_id {
            return Err(ExecutionError::unauthorized("task identity mismatch"));
        }
        if command.title.trim().is_empty() || command.title.len() > MAX_TITLE_BYTES {
            return Err(ExecutionError::business_rule("task title cannot be empty"));
        }
        if command.priority < 1 || command.priority > 5 {
            return Err(ExecutionError::business_rule(
                "priority must be between 1 and 5",
            ));
        }
        if command.status.len() > MAX_STATUS_BYTES
            || !matches!(
                command.status.as_str(),
                "todo" | "in_progress" | "completed"
            )
        {
            return Err(ExecutionError::business_rule("invalid task status"));
        }
        if command.notes.len() > MAX_NOTES_BYTES {
            return Err(ExecutionError::business_rule(
                "task notes exceed their limit",
            ));
        }
        Ok(())
    }

    async fn execute(
        &self,
        _auth: &AuthContext,
        command: &TaskOperation,
        _envelope: &OperationEnvelope,
        _current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError> {
        let payload = postcard::to_stdvec(command)
            .map_err(|_| ExecutionError::invalid_operation("failed to serialize task operation"))?;
        Ok(AuthoritativeMutation {
            payload,
            change_kind: ChangeKind::Upsert,
        })
    }
}

struct BearerAuthenticator(StressAuthKey);

#[async_trait]
impl HttpAuthenticator for BearerAuthenticator {
    async fn authenticate(
        &self,
        credential: &PresentedCredential,
    ) -> Result<AuthContext, AuthenticationFailure> {
        self.0
            .authenticate(credential.expose_for_authentication())
            .ok_or(AuthenticationFailure::Invalid)
    }
}

#[derive(Clone, Copy, Debug)]
struct ServerReadiness;

#[async_trait]
impl ReadinessProbe for ServerReadiness {
    async fn ready(&self) -> bool {
        true
    }
}

async fn stress_service(
    address: SocketAddr,
    #[cfg(feature = "postgres")] failed_attempts: Arc<AtomicU64>,
) -> Result<Arc<dyn ExchangeService>, Box<dyn std::error::Error>> {
    let mut registry = OperationRegistry::new(TaskScopeAuthorizer);
    registry.register::<TaskOperation, _>(TaskOperationHandler)?;
    let registry = Arc::new(registry);
    let clock = Arc::new(SystemClock::new(NodeId::new()));
    let runtime = env::var("AEQUORA_STRESS_POSTGRES_URL");
    if matches!(runtime, Err(env::VarError::NotPresent)) {
        println!("Adapter: ephemeral in-memory");
        return Ok(Arc::new(SyncServer::new(
            Arc::new(InMemoryAuthoritativeStore::default()),
            registry,
            Arc::new(RejectConflicts),
            clock,
        )));
    }
    if !address.ip().is_loopback() {
        return Err("SQL qualification requires loopback HTTP".into());
    }
    #[cfg(feature = "postgres")]
    {
        use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
        use aequora_store_postgres::{PostgresStore, SqlxPostgresBackend};
        let runtime = runtime.map_err(|_| "invalid SQL harness runtime configuration")?;
        if runtime
            .strip_prefix("postgresql://127.0.0.1:")
            .and_then(|s| s.strip_suffix("/aequora_stress_disposable"))
            .and_then(|p| p.parse::<u16>().ok())
            .is_none_or(|port| port == 0)
        {
            return Err(
                "expected a dedicated loopback aequora_stress_disposable test database".into(),
            );
        }
        let backend = SqlxPostgresBackend::open_existing_runtime(&runtime, 16)
            .await
            .map_err(|_| "SQL harness runtime unavailable")?;
        // Only this synthetic, loopback-only authority exports individual IDs.
        let backend = backend.with_commit_failure_observer(move |failure| {
            failed_attempts.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: "aequora_stress",
                operation_id = %failure.operation_id, tenant_id = %failure.tenant_id,
                scope_id = %failure.scope_id, correlation_id = %failure.correlation_id,
                phase = failure.phase, sqlstate = failure.sqlstate.as_deref().unwrap_or("none"),
                attempt = failure.attempt, retrying = failure.retrying,
                elapsed_ms = failure.elapsed.as_millis(), "postgres_tx_b_failure");
        });
        let state = backend
            .load_authority_state()
            .await?
            .ok_or("initialize disposable authority before running workload")?;
        let authority = AuthorityController::new(state, AuthorityPromotionPolicy::default());
        authority.authorize_write()?;
        println!("Adapter: initialized local PostgreSQL authority");
        Ok(Arc::new(
            SyncServer::new(
                Arc::new(PostgresStore::new(backend)),
                registry,
                Arc::new(RejectConflicts),
                clock,
            )
            .with_authority(authority),
        ))
    }
    #[cfg(not(feature = "postgres"))]
    Err("database qualification requires the postgres feature".into())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    use tracing_subscriber::{Layer as _, layer::SubscriberExt as _};

    #[cfg(feature = "postgres")]
    if env::args()
        .nth(1)
        .is_some_and(|arg| arg.starts_with("--task-"))
    {
        return task_coverage::run(&env::args().skip(1).collect::<Vec<_>>()).await;
    }
    // Filter at the subscriber: SQLx statements, credentials and payloads do not belong here.
    let diagnostics = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(tracing_subscriber::filter::filter_fn(|meta| {
            meta.target() == "aequora_stress"
        }));
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(diagnostics))?;
    let addr = bind_address()?;
    let authentication_key = StressAuthKey::from_environment()?;

    println!("===============================================================");
    println!("  Aequora local stress harness - synthetic qualification server");
    println!("===============================================================");
    println!("WARNING: synthetic identities and plaintext local HTTP; never deploy as production.");
    println!("Binding address: http://{addr}");
    println!("Protocol: Postcard/AEQ1 over HTTP/1.1");
    println!("Health live endpoint:  http://{addr}/sync/v1/health/live");
    println!("Health ready endpoint: http://{addr}/sync/v1/health/ready");
    println!("Sync exchange endpoint: http://{addr}/sync/v1/exchange");
    println!("Bootstrap endpoint:     http://{addr}/sync/v1/bootstrap");

    let require_clean_commits = env::args()
        .skip(1)
        .any(|arg| arg == "--require-clean-commits");
    if require_clean_commits && env::var_os("AEQUORA_STRESS_POSTGRES_URL").is_none() {
        return Err("--require-clean-commits requires a disposable PostgreSQL authority".into());
    }
    let failed_attempts = Arc::new(AtomicU64::new(0));
    let service = stress_service(
        addr,
        #[cfg(feature = "postgres")]
        failed_attempts.clone(),
    )
    .await?;

    let authenticator = Arc::new(BearerAuthenticator(authentication_key));
    let observer = Arc::new(AtomicMetrics::default());
    let readiness = Arc::new(ServerReadiness);
    let config = AxumConfig::new(MAX_BODY_BYTES);

    let (app, lifecycle) =
        router_with_authenticator(service, config, observer.clone(), readiness, authenticator);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("Aequora Server is listening on {addr}. Ready to process client sync sessions.");

    aequora_axum::serve_with_lifecycle(listener, app, lifecycle, shutdown_signal()).await?;

    let totals = observer.snapshot();
    println!(
        "admission global={} tenant={} rate={} deadline={} body_timeout={}",
        totals.overloaded_requests,
        totals.tenant_overloaded_requests,
        totals.tenant_rate_limited_requests,
        totals.timed_out_requests,
        totals.body_read_timeouts,
    );
    if env::var_os("AEQUORA_STRESS_POSTGRES_URL").is_some() {
        let failures = failed_attempts.load(Ordering::Relaxed);
        println!("postgres_tx_b_failures={failures}");
        if require_clean_commits && failures != 0 {
            return Err("PostgreSQL qualification observed a failed Tx B attempt".into());
        }
    }
    println!("Aequora Server shutdown completed cleanly.");
    Ok(())
}

async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    result = interrupt => {
                        if let Err(error) = result {
                            eprintln!("failed to listen for Ctrl-C: {error}");
                        }
                    }
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                eprintln!("failed to listen for SIGTERM: {error}");
                let _ = interrupt.await;
            }
        }
    }
    #[cfg(not(unix))]
    if let Err(error) = interrupt.await {
        eprintln!("failed to listen for Ctrl-C: {error}");
    }
}

fn bind_address() -> Result<SocketAddr, Box<dyn std::error::Error>> {
    let port = match env::var("PORT") {
        Ok(value) => value.parse::<u16>()?,
        Err(env::VarError::NotPresent) => DEFAULT_PORT,
        Err(error) => return Err(error.into()),
    };
    let host = env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_owned());
    let ip = host.parse::<IpAddr>()?;
    if !ip.is_loopback() && env::var("AEQUORA_STRESS_ALLOW_CONTAINER_BIND").as_deref() != Ok("1") {
        return Err("non-loopback stress-server binding requires explicit container opt-in".into());
    }
    Ok(SocketAddr::new(ip, port))
}
