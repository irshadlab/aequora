#![cfg(all(
    feature = "axum",
    feature = "http-client",
    feature = "postgres",
    feature = "stoolap",
    feature = "testkit"
))]

use aequora_authority::executor::AuthContext;
use aequora_authority::{
    AuthorityController, AuthorityPromotionPolicy, AuthorityRole, AuthorityRuntimeMode,
    AuthorityState,
};
use aequora_axum::router;
use aequora_client::{ClientConfig, ClientSyncEngine};
use aequora_http::{HttpTransport, HttpTransportConfig, NoRequestHeaders};
use aequora_protocol::clock::TestClock;
use aequora_protocol::conflict::RejectConflicts;
use aequora_protocol::{OperationEnvelope, OperationKind, OperationMetadata, SessionMetadata};
use aequora_server::{ExchangeService, SyncServer};
use aequora_store::{
    ChangeJournal, CursorStore, EntityReader, OutboxState, OutboxStateStore, StoreError,
};
use aequora_store_postgres::{PostgresPoolConfig, PostgresStore, SqlxPostgresBackend};
use aequora_store_stoolap::{StoolapDatabase, StoolapStore};
use aequora_testkit::AllowAllExecutor;
use aequora_types::{
    ActorId, AuthorityId, AuthorityInstanceId, DeviceId, EntityId, EntityRef, EntityType,
    HybridTimestamp, NodeId, OperationId, ProtocolVersion, SchemaVersion, Sequence, SessionId,
    SyncScopeId, TenantId,
};
use axum::{
    Extension,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use reqwest::Url;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;

#[tokio::test]
async fn stoolap_client_to_postgres_authority_over_http_is_real()
-> Result<(), Box<dyn std::error::Error>> {
    let Ok(database_url) = std::env::var("AEQUORA_TEST_POSTGRES_URL") else {
        return Ok(());
    };
    let backend = SqlxPostgresBackend::connect_with_migration_url(
        &database_url,
        &database_url,
        PostgresPoolConfig::new(2),
    )
    .await?;
    exercise_database_independent_stack(backend).await
}

#[tokio::test]
#[ignore = "requires a disposable Neon database with pooled and direct endpoints"]
async fn stoolap_client_to_neon_authority_over_http_is_real()
-> Result<(), Box<dyn std::error::Error>> {
    let pooled_url = std::env::var("AEQUORA_TEST_NEON_POOLED_URL")?;
    let direct_url = std::env::var("AEQUORA_TEST_NEON_DIRECT_URL")?;
    assert!(
        !pooled_url.trim().is_empty(),
        "set AEQUORA_TEST_NEON_POOLED_URL"
    );
    assert!(
        !direct_url.trim().is_empty(),
        "set AEQUORA_TEST_NEON_DIRECT_URL"
    );
    let backend = SqlxPostgresBackend::connect_neon(&pooled_url, &direct_url, 2).await?;
    exercise_database_independent_stack(backend).await
}

async fn exercise_database_independent_stack(
    backend: SqlxPostgresBackend,
) -> Result<(), Box<dyn std::error::Error>> {
    let tenant = TenantId::new();
    let actor = ActorId::new();
    let device = DeviceId::new();
    let scope = SyncScopeId::new();
    let entity = EntityRef {
        entity_type: EntityType::new(91)?,
        entity_id: EntityId::new(),
    };
    let payload = b"database-neutral end-to-end operation".to_vec();
    let operation = OperationEnvelope {
        protocol_version: ProtocolVersion::V1,
        operation_id: OperationId::new(),
        tenant_id: tenant,
        actor_id: actor,
        device_id: device,
        entity,
        base_version: None,
        created_at: HybridTimestamp {
            physical_ms: 1_000,
            logical: 0,
            node: NodeId::new(),
        },
        schema_version: SchemaVersion(1),
        operation_kind: OperationKind(1),
        payload: payload.clone(),
        metadata: OperationMetadata::default(),
    };

    let directory = prepare_local_database(&operation, scope, &payload)?;

    let authority = Arc::new(PostgresStore::new(backend));
    authority.backend().health_check().await?;
    let state = if let Some(state) = authority.backend().load_authority_state().await? {
        state
    } else {
        let mut state = AuthorityState::new(
            AuthorityId::new(),
            AuthorityInstanceId::new(),
            AuthorityRole::Primary,
            1,
        );
        state.runtime_mode = AuthorityRuntimeMode::Serving;
        authority
            .backend()
            .initialize_authority_state(state)
            .await?
    };
    let auth = AuthContext {
        actor_id: actor,
        tenant_id: tenant,
        device_id: device,
    };
    let service: Arc<dyn ExchangeService> = Arc::new(
        SyncServer::new(
            authority.clone(),
            Arc::new(AllowAllExecutor),
            Arc::new(RejectConflicts),
            Arc::new(TestClock::new(NodeId::new(), 2_000)),
        )
        .with_authority(AuthorityController::new(
            state,
            AuthorityPromotionPolicy::default(),
        )),
    );
    let interrupted = Arc::new(AtomicBool::new(false));
    let app =
        router(service, 1024 * 1024)
            .layer(Extension(auth))
            .layer(middleware::from_fn_with_state(
                interrupted.clone(),
                interrupt_first_reply,
            ));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let address = listener.local_addr()?;
    let server_task = tokio::spawn(async move { axum::serve(listener, app).await });

    let base_url = Url::parse(&format!("http://{address}/"))?;
    let session = SessionMetadata {
        session_id: SessionId::new(),
        device_id: device,
        actor_id: actor,
        tenant_id: tenant,
        scope_id: scope,
        partitions: Vec::new(),
    };
    let result = exercise_lost_reply(
        &directory,
        &base_url,
        session,
        &interrupted,
        &authority,
        &operation,
    )
    .await;

    server_task.abort();
    let _server_result = server_task.await;
    result
}

type PersistentClient = ClientSyncEngine<StoolapStore<StoolapDatabase>, HttpTransport>;

async fn interrupt_first_reply(
    State(interrupted): State<Arc<AtomicBool>>,
    request: Request,
    next: Next,
) -> Response {
    let response = next.run(request).await;
    if !response.status().is_success() {
        eprintln!("qualification exchange returned {}", response.status());
    }
    if response.status().is_success() && !interrupted.swap(true, Ordering::SeqCst) {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    response
}

async fn exercise_lost_reply(
    directory: &tempfile::TempDir,
    base_url: &Url,
    session: SessionMetadata,
    interrupted: &AtomicBool,
    authority: &PostgresStore<SqlxPostgresBackend>,
    operation: &OperationEnvelope,
) -> Result<(), Box<dyn std::error::Error>> {
    let scope = session.scope_id;
    let engine = open_client(directory, base_url, session.clone())?;
    let first_result = engine.run_once().await;
    assert!(
        matches!(first_result, Err(aequora_client::ClientError::Transport(_))),
        "expected interrupted exchange, got {first_result:?}"
    );
    assert!(
        interrupted.load(Ordering::SeqCst),
        "the exchange failed before the intentional reply interruption: {first_result:?}"
    );
    assert_eq!(
        engine
            .store()
            .operation_state(operation.operation_id)
            .await?,
        Some(OutboxState::Retry)
    );
    assert_eq!(engine.store().load_cursor(scope).await?, None);
    let first = only_change(authority, operation, scope).await?;
    drop(engine);

    let engine = open_client(directory, base_url, session.clone())?;
    assert_eq!(
        engine
            .store()
            .operation_state(operation.operation_id)
            .await?,
        Some(OutboxState::Retry)
    );
    assert_eq!(engine.store().load_cursor(scope).await?, None);
    assert_eq!(engine.run_once().await?.acknowledged, 1);
    verify_reconciled(&engine, authority, operation, scope, &operation.payload).await?;
    assert_eq!(only_change(authority, operation, scope).await?, first);
    let cursor = engine
        .store()
        .load_cursor(scope)
        .await?
        .ok_or("missing reconciled cursor")?;
    assert_eq!(cursor.sequence, Sequence(1));
    drop(engine);

    let reopened = open_client(directory, base_url, session)?;
    verify_reconciled(&reopened, authority, operation, scope, &operation.payload).await?;
    assert_eq!(reopened.store().load_cursor(scope).await?, Some(cursor));
    assert_eq!(reopened.run_once().await?.acknowledged, 0);
    assert_eq!(only_change(authority, operation, scope).await?, first);
    Ok(())
}

async fn only_change(
    authority: &PostgresStore<SqlxPostgresBackend>,
    operation: &OperationEnvelope,
    scope: SyncScopeId,
) -> Result<aequora_types::EventId, Box<dyn std::error::Error>> {
    let page = authority
        .read_changes_after(operation.tenant_id, scope, Sequence(0), 2, 4096)
        .await?;
    assert_eq!(page.journal_head, Sequence(1));
    assert_eq!(page.changes.len(), 1);
    assert_eq!(page.changes[0].operation_id, operation.operation_id);
    Ok(page.changes[0].event_id)
}

fn open_client(
    directory: &tempfile::TempDir,
    base_url: &Url,
    session: SessionMetadata,
) -> Result<PersistentClient, Box<dyn std::error::Error>> {
    let backend = StoolapDatabase::open(&local_dsn(directory))?;
    let transport = HttpTransport::new(
        reqwest::Client::builder(),
        base_url,
        NoRequestHeaders,
        HttpTransportConfig::default(),
    )?;
    let mut config = ClientConfig::new(session);
    config.retry.initial_delay = Duration::ZERO;
    config.retry.max_delay = Duration::ZERO;
    Ok(ClientSyncEngine::new(
        StoolapStore::new(backend),
        transport,
        config,
    ))
}

fn local_dsn(directory: &tempfile::TempDir) -> String {
    format!("file://{}", directory.path().join("client").display())
}

fn prepare_local_database(
    operation: &OperationEnvelope,
    scope: SyncScopeId,
    payload: &[u8],
) -> Result<tempfile::TempDir, Box<dyn std::error::Error>> {
    // The live suite can run on a different host from the Cargo build.
    let directory = tempfile::tempdir()?;
    let backend = StoolapDatabase::open(&local_dsn(&directory))?;
    backend.transact_local_mutation(operation, |transaction| {
        transaction
            .execute(
                "INSERT INTO aequora_local_entities (scope_id, entity_type, entity_id, version, payload, tombstone, provisional) VALUES ($1, $2, $3, 1, $4, 0, 1)",
                (
                    scope.to_string(),
                    i64::from(operation.entity.entity_type.get()),
                    operation.entity.entity_id.to_string(),
                    hex::encode(payload),
                ),
            )
            .map_err(|error| StoreError::transient(error.to_string()))?;
        Ok(())
    })?;
    Ok(directory)
}

async fn verify_reconciled(
    engine: &ClientSyncEngine<StoolapStore<StoolapDatabase>, HttpTransport>,
    authority: &PostgresStore<SqlxPostgresBackend>,
    operation: &OperationEnvelope,
    scope: SyncScopeId,
    payload: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    assert_eq!(
        engine
            .store()
            .operation_state(operation.operation_id)
            .await?,
        Some(OutboxState::Acknowledged)
    );
    let authoritative = authority
        .read_entity(operation.tenant_id, operation.entity)
        .await?
        .ok_or("authoritative entity is missing")?;
    assert_eq!(authoritative.current.payload, payload);
    let provisional = engine
        .store()
        .backend()
        .database()
        .query_one::<bool, _>(
            "SELECT provisional FROM aequora_local_entities WHERE scope_id = $1 AND entity_type = $2 AND entity_id = $3",
            (
                scope.to_string(),
                i64::from(operation.entity.entity_type.get()),
                operation.entity.entity_id.to_string(),
            ),
        )?;
    assert!(!provisional);
    Ok(())
}
