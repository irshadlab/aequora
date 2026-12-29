use aequora_authority::{AuthorityCommitContext, AuthorityController, AuthorityPromotionPolicy};
use aequora_protocol::ChangeKind;
use aequora_store::{AuditOffset, CommitOperation, CommitOutcome};
use aequora_store_postgres::{
    POSTGRES_SCHEMA_VERSION, PostgresBackend, PostgresCommitHook, PostgresCommitHookError,
    PostgresCommitHookOutcome, PostgresPoolConfig, PostgresSideEffectIntent, PostgresStore,
    SqlxPostgresBackend,
};
use aequora_testkit::{InMemoryAuthoritativeStore, contracts::verify_authoritative_store};
use aequora_types::{
    ActorId, DeviceId, EntityId, EntityRef, EntityType, EntityVersion, EventId, HybridTimestamp,
    JobId, LineageContext, NodeId, OperationId, Sequence, SyncScopeId, TenantId,
};
use async_trait::async_trait;
use sqlx::{Postgres, Transaction};
use std::time::Duration;

struct DurableIntentHook;

#[async_trait]
impl PostgresCommitHook for DurableIntentHook {
    async fn apply(
        &self,
        _transaction: &mut Transaction<'_, Postgres>,
        commit: &CommitOperation,
    ) -> Result<PostgresCommitHookOutcome, PostgresCommitHookError> {
        Ok(
            PostgresCommitHookOutcome::new(commit.payload.clone()).with_side_effect_intents(vec![
                PostgresSideEffectIntent {
                    job_id: JobId::from_uuid(commit.event_id.as_uuid()),
                    kind: commit.operation_kind,
                    payload: b"deliver-after-commit".to_vec(),
                },
            ]),
        )
    }
}

#[tokio::test]
async fn authoritative_transaction_snapshot_and_compaction_are_real() {
    let Ok(database_url) = std::env::var("AEQUORA_TEST_POSTGRES_URL") else {
        return;
    };
    let backend = SqlxPostgresBackend::connect_with_migration_url(
        &database_url,
        &database_url,
        PostgresPoolConfig::new(2),
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let first = backend
        .pool()
        .acquire()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(backend.pool_pressure_permille(), 500);
    let second = backend
        .pool()
        .acquire()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(backend.pool_pressure_permille(), 1_000);
    drop((first, second));
    exercise_backend(&backend.with_commit_hook(DurableIntentHook)).await;
}

#[tokio::test]
#[ignore = "requires a disposable Neon database with pooled and direct endpoints"]
async fn neon_pooled_runtime_and_direct_migration_endpoints_are_real() {
    let pooled_url = std::env::var("AEQUORA_TEST_NEON_POOLED_URL")
        .unwrap_or_else(|_| panic!("set AEQUORA_TEST_NEON_POOLED_URL"));
    let direct_url = std::env::var("AEQUORA_TEST_NEON_DIRECT_URL")
        .unwrap_or_else(|_| panic!("set AEQUORA_TEST_NEON_DIRECT_URL"));
    assert!(
        !pooled_url.trim().is_empty(),
        "set AEQUORA_TEST_NEON_POOLED_URL"
    );
    assert!(
        !direct_url.trim().is_empty(),
        "set AEQUORA_TEST_NEON_DIRECT_URL"
    );
    let backend = SqlxPostgresBackend::connect_neon(&pooled_url, &direct_url, 2)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    exercise_backend(&backend.with_commit_hook(DurableIntentHook)).await;
}

async fn exercise_backend(backend: &SqlxPostgresBackend) {
    verify_schema(backend).await;
    let authority = backend
        .load_authority_state()
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .map(|state| {
            AuthorityController::new(state, AuthorityPromotionPolicy::default())
                .authorize_write()
                .unwrap_or_else(|error| panic!("{error}"))
        });
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let operation_id = OperationId::new();
    let entity = EntityRef {
        entity_type: EntityType::new(7).unwrap_or_else(|error| panic!("{error}")),
        entity_id: EntityId::new(),
    };
    let payload = b"authoritative attendance".to_vec();
    let timestamp = HybridTimestamp {
        physical_ms: 123,
        logical: 1,
        node: NodeId::new(),
    };
    let commit = CommitOperation {
        authority,
        operation_id,
        event_id: EventId::new(),
        operation_lineage: LineageContext::root(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: 9,
        tenant_id: tenant,
        scope_id: scope,
        entity,
        expected_version: None,
        next_version: EntityVersion::INITIAL,
        payload: payload.clone(),
        change_kind: ChangeKind::Upsert,
        timestamp,
        command_digest: *blake3::hash(&payload).as_bytes(),
    };

    let store = PostgresStore::new(backend.clone());
    // The shared contract publishes additional events during its races. Give it a separate
    // journal so the single-commit snapshot and compaction assertions below stay exact.
    let contract_commit = CommitOperation {
        tenant_id: TenantId::new(),
        scope_id: SyncScopeId::new(),
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        ..commit.clone()
    };
    verify_advisory_lock_retry(backend, &contract_commit).await;
    verify_scope_sequence_retry(backend, &contract_commit).await;
    let reference = verify_authoritative_store(
        &InMemoryAuthoritativeStore::default(),
        contract_commit.clone(),
    )
    .await
    .unwrap_or_else(|error| panic!("reference contract failed: {error}"));
    let report = verify_authoritative_store(&store, contract_commit)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(report.acknowledgement, reference.acknowledgement);
    let outcome = backend
        .commit_operation(commit.clone())
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let CommitOutcome::Applied(acknowledgement) = outcome else {
        panic!("fresh operation did not apply: {outcome:?}");
    };
    assert_eq!(acknowledgement.operation_id, operation_id);
    let metrics = backend.metrics().snapshot();
    assert!(metrics.committed_transactions >= 1);
    assert!(metrics.duplicate_operations >= 1);
    assert!(metrics.journal_appends >= 1);

    let mut altered = commit;
    altered.command_digest[0] ^= 0xff;
    assert!(backend.commit_operation(altered).await.is_err());

    let durable_intents: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM aequora_side_effect_jobs
          WHERE tenant_id=$1 AND operation_id=$2 AND status='pending'",
    )
    .bind(tenant.as_uuid())
    .bind(operation_id.as_uuid())
    .fetch_one(backend.pool())
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(durable_intents, 1);

    verify_diagnostic_physical_provider(backend, tenant, scope, operation_id)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    verify_data_path(backend, tenant, scope, operation_id, entity, payload).await;
    verify_mid_transaction_failure_rolls_back(backend, tenant, scope, authority).await;
}

#[allow(clippy::too_many_lines)]
async fn verify_diagnostic_physical_provider(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    scope: SyncScopeId,
    operation: OperationId,
) -> Result<(), Box<dyn std::error::Error>> {
    use aequora_adapter_sdk::object::ObjectStore;
    use aequora_diagnostics::{
        DiagnosticPolicy, DiagnosticProvider, DiagnosticRequest, DiagnosticSectionId,
        DiagnosticSelector, IncidentId,
    };
    use aequora_store_postgres::{
        diagnostics::PostgresDiagnosticProvider, object_store::PostgresObjectStore,
    };
    let provider = PostgresDiagnosticProvider::new(backend.pool().clone(), tenant, 10)?;
    let mut request = DiagnosticRequest {
        incident_id: IncidentId::new(),
        tenant_id: tenant,
        selectors: vec![DiagnosticSelector::Scope(scope)],
        requested_sections: [DiagnosticSectionId::Scope].into(),
        boundary: None,
        policy: DiagnosticPolicy::support_minimal(),
    };
    assert_eq!(
        provider
            .diagnostics(&request, DiagnosticSectionId::Scope)
            .await?
            .records
            .len(),
        1
    );
    request.requested_sections = [DiagnosticSectionId::Integrity].into();
    let sample = provider
        .diagnostics(&request, DiagnosticSectionId::Integrity)
        .await?;
    assert_eq!(sample.records.len(), 1);
    assert_eq!(
        sample.records[0].fields["journal_gaps"].value,
        aequora_diagnostics::DiagnosticValue::Number(1)
    );
    assert_eq!(sample.records[0].fields.len(), 7);
    let mut foreign = request.clone();
    foreign.tenant_id = TenantId::new();
    assert!(
        provider
            .diagnostics(&foreign, DiagnosticSectionId::Integrity)
            .await
            .is_err()
    );
    request.requested_sections = [DiagnosticSectionId::Compatibility].into();
    assert_eq!(
        provider
            .diagnostics(&request, DiagnosticSectionId::Compatibility)
            .await?
            .records
            .len(),
        1
    );
    request.selectors = vec![DiagnosticSelector::Operation(operation)];
    request.requested_sections = [DiagnosticSectionId::Outbox].into();
    let outbox = provider
        .diagnostics(&request, DiagnosticSectionId::Outbox)
        .await?;
    assert_eq!(outbox.records.len(), 1);
    assert!(!outbox.records[0].fields.contains_key("payload"));
    let device = DeviceId::new();
    backend
        .upsert_device(&aequora_store_postgres::PostgresDeviceRecord {
            tenant_id: tenant,
            device_id: device,
            actor_id: ActorId::new(),
            public_key: vec![1; 32],
            binding_generation: 1,
            status: aequora_store_postgres::PostgresDeviceStatus::Active,
            last_seen_unix_ms: 0,
            last_ack_sequence: Sequence(0),
        })
        .await?;
    request.selectors = vec![DiagnosticSelector::Device(device)];
    request.requested_sections = [DiagnosticSectionId::Crypto].into();
    let crypto = provider
        .diagnostics(&request, DiagnosticSectionId::Crypto)
        .await?;
    assert_eq!(crypto.records.len(), 1);
    assert!(!crypto.records[0].fields.contains_key("public_key"));
    request.tenant_id = TenantId::new();
    assert!(
        provider
            .diagnostics(&request, DiagnosticSectionId::Crypto)
            .await
            .is_err()
    );
    PostgresObjectStore::install(backend.pool()).await?;
    let objects = PostgresObjectStore::new(backend.pool().clone(), tenant.to_string(), 1024, 128)?;
    let other = PostgresObjectStore::new(
        backend.pool().clone(),
        request.tenant_id.to_string(),
        1024,
        128,
    )?;
    let bytes = b"qualification artifact";
    let digest = *blake3::hash(bytes).as_bytes();
    objects
        .put_immutable("qualification/one", bytes, digest)
        .await?;
    objects
        .put_immutable("qualification/one", bytes, digest)
        .await?;
    assert_eq!(
        objects
            .get_range("qualification/one", 0, bytes.len())
            .await?,
        bytes
    );
    assert_eq!(
        objects
            .head("qualification/one")
            .await?
            .ok_or("missing artifact")?
            .digest,
        digest
    );
    assert!(other.head("qualification/one").await?.is_none());
    assert!(
        objects
            .put_immutable(
                "qualification/one",
                b"conflicting",
                *blake3::hash(b"conflicting").as_bytes()
            )
            .await
            .is_err()
    );
    objects.delete("qualification/one").await?;
    assert!(objects.head("qualification/one").await?.is_none());
    Ok(())
}

async fn verify_scope_sequence_retry(backend: &SqlxPostgresBackend, template: &CommitOperation) {
    let commit = CommitOperation {
        tenant_id: TenantId::new(),
        scope_id: SyncScopeId::new(),
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        ..template.clone()
    };
    let mut blocker = backend
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    // Force a lock wait on the unique scope key *after* the domain hook.
    // This row rolls back. The successful attempt must still receive sequence one.
    sqlx::query(
        "INSERT INTO aequora_scope_sequences (tenant_id, scope_id, sequence) VALUES ($1, $2, 1)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.scope_id.as_uuid())
    .execute(&mut *blocker)
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    let (send, mut events) = tokio::sync::mpsc::unbounded_channel();
    let traced = backend
        .clone()
        .with_commit_failure_observer(move |failure| {
            let _ = send.send(failure);
        });
    let before = backend.metrics().scope_sequence_retries();
    let release = async {
        let first = tokio::time::timeout(Duration::from_secs(10), events.recv()).await;
        blocker
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        first
            .unwrap_or_else(|_| panic!("scope sequence timeout missing"))
            .unwrap_or_else(|| panic!("missing commit observer"))
    };
    let (result, trace) = tokio::join!(traced.commit_operation(commit.clone()), release);
    assert_eq!(trace.sqlstate.as_deref(), Some("55P03"));
    assert_eq!(trace.phase, "scope_sequence");
    assert_eq!(trace.operation_id, commit.operation_id);
    assert_eq!(trace.scope_id, commit.scope_id);
    assert_eq!(trace.tenant_id, commit.tenant_id);
    assert_eq!(
        trace.correlation_id,
        commit.operation_lineage.correlation_id
    );
    assert!(trace.retrying);
    assert_eq!(trace.attempt, 1);
    assert_eq!(backend.metrics().scope_sequence_retries(), before + 1);

    let CommitOutcome::Applied(ack) = result.unwrap_or_else(|error| panic!("{error}")) else {
        panic!("expected a single authority commit")
    };
    assert_eq!(ack.sequence, Sequence(1));
    assert!(
        matches!(backend.commit_operation(commit.clone()).await, Ok(CommitOutcome::Duplicate(replay)) if replay.event_id==ack.event_id && replay.sequence==ack.sequence)
    );
    let counts: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
        (SELECT count(*) FROM aequora_applied_operations WHERE tenant_id=$1 AND operation_id=$2),
        (SELECT count(*) FROM aequora_sync_events WHERE tenant_id=$1 AND operation_id=$2),
        (SELECT count(*) FROM aequora_audit_log WHERE tenant_id=$1 AND operation_id=$2),
        (SELECT count(*) FROM aequora_side_effect_jobs WHERE tenant_id=$1 AND operation_id=$2),
        (SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$3)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.operation_id.as_uuid())
    .bind(commit.scope_id.as_uuid())
    .fetch_one(backend.pool())
    .await
    .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(counts, (1, 1, 1, 1, 1));
}

async fn verify_advisory_lock_retry(backend: &SqlxPostgresBackend, template: &CommitOperation) {
    let commit = CommitOperation {
        tenant_id: TenantId::new(),
        scope_id: SyncScopeId::new(),
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        ..template.clone()
    };
    let mut blocker = backend
        .pool()
        .begin()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(format!(
            "operation:{}:{}",
            commit.tenant_id, commit.operation_id
        ))
        .execute(&mut *blocker)
        .await
        .unwrap_or_else(|error| panic!("{error}"));

    let before = backend.metrics().advisory_lock_retries();
    let release = async {
        let observed = tokio::time::timeout(Duration::from_secs(10), async {
            while backend.metrics().advisory_lock_retries() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        blocker
            .rollback()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        observed.unwrap_or_else(|_| panic!("the Tx B advisory timeout did not invoke the retry"));
    };
    let (result, ()) = tokio::join!(backend.commit_operation(commit.clone()), release);
    let CommitOutcome::Applied(ack) = result.unwrap_or_else(|error| panic!("{error}")) else {
        panic!("the original operation must apply after retry");
    };
    assert_eq!(ack.operation_id, commit.operation_id);
    let result = backend
        .commit_operation(commit)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(
        matches!(result, CommitOutcome::Duplicate(duplicate) if duplicate.event_id == ack.event_id)
    );
}

async fn verify_mid_transaction_failure_rolls_back(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    scope: SyncScopeId,
    authority: Option<AuthorityCommitContext>,
) {
    let operation_id = OperationId::new();
    let entity = EntityRef {
        entity_type: EntityType::new(8).unwrap_or_else(|error| panic!("{error}")),
        entity_id: EntityId::new(),
    };
    let payload = b"must roll back".to_vec();
    let commit = CommitOperation {
        authority,
        operation_id,
        event_id: EventId::new(),
        operation_lineage: LineageContext::root(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: 10,
        tenant_id: tenant,
        scope_id: scope,
        entity,
        expected_version: None,
        next_version: EntityVersion::INITIAL,
        payload: payload.clone(),
        change_kind: ChangeKind::Upsert,
        timestamp: HybridTimestamp {
            physical_ms: 124,
            logical: u32::MAX,
            node: NodeId::new(),
        },
        command_digest: *blake3::hash(&payload).as_bytes(),
    };

    assert!(backend.commit_operation(commit).await.is_err());
    assert_eq!(
        backend
            .read_entity(tenant, entity)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        None
    );
    assert_eq!(
        backend
            .operation_result(tenant, operation_id)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        None
    );
    assert!(
        !backend
            .read_changes_after(tenant, scope, Sequence(0), 1_024, 16 * 1_024 * 1_024)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .changes
            .iter()
            .any(|change| change.operation_id == operation_id)
    );
    assert!(
        !backend
            .read_audit_after(tenant, AuditOffset(0), 1_024)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .records
            .iter()
            .any(|record| record.operation_id == operation_id)
    );
}

async fn verify_schema(backend: &SqlxPostgresBackend) {
    backend
        .migrate()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    backend
        .health_check()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let schema = backend
        .schema_status()
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(schema.is_current());
    assert_eq!(schema.applied_version, POSTGRES_SCHEMA_VERSION);
}

struct QualificationClassifier {
    operation: OperationId,
    entity: EntityRef,
}
impl aequora_store_postgres::historical_classification::HistoricalEntityClassifier
    for QualificationClassifier
{
    fn journal(
        &self,
        event: aequora_store_postgres::historical_classification::HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, aequora_store::StoreError> {
        assert_eq!(event.operation_id, self.operation);
        assert_eq!(event.entity, self.entity);
        assert_eq!(payload, b"authoritative attendance");
        Ok(Vec::new())
    }
    fn snapshot(
        &self,
        _: aequora_store_postgres::historical_classification::SnapshotClassificationBoundary,
        _: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, aequora_store::StoreError> {
        assert_eq!(entity.entity, self.entity);
        assert_eq!(entity.payload, b"authoritative attendance");
        Ok(Vec::new())
    }
}

async fn verify_routed_classification(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    scope: SyncScopeId,
    operation: OperationId,
    entity: EntityRef,
    snapshot: aequora_types::SnapshotId,
) -> Result<(), Box<dyn std::error::Error>> {
    use aequora_store_postgres::historical_classification::{
        HistoricalClassificationRoute, HistoricalClassificationRouter,
        SnapshotClassificationPageLimits,
    };
    let mut router = HistoricalClassificationRouter::default();
    router.register(
        HistoricalClassificationRoute {
            tenant,
            scope,
            entity_type: entity.entity_type,
        },
        std::sync::Arc::new(QualificationClassifier { operation, entity }),
    )?;
    assert_eq!(
        backend
            .classify_retained_journal_page(tenant, scope, Sequence(0), 10, 1024, &router)
            .await?,
        Some(Sequence(1))
    );
    let limits = SnapshotClassificationPageLimits {
        max_snapshots: 1,
        max_entities: 10,
        max_payload_bytes: 1024,
    };
    assert_eq!(
        backend
            .classify_retained_snapshot_page(tenant, SyncScopeId::new(), None, limits, &router)
            .await?,
        None
    );
    assert_eq!(
        backend
            .classify_retained_snapshot_page(tenant, scope, None, limits, &router)
            .await?,
        Some(snapshot)
    );
    assert_eq!(
        backend
            .classify_retained_snapshot_page(tenant, scope, None, limits, &router)
            .await?,
        Some(snapshot)
    );
    assert_eq!(
        backend
            .classify_retained_snapshot_page(tenant, scope, Some(snapshot), limits, &router)
            .await?,
        None
    );
    Ok(())
}

async fn verify_data_path(
    backend: &SqlxPostgresBackend,
    tenant: TenantId,
    scope: SyncScopeId,
    operation_id: OperationId,
    entity: EntityRef,
    payload: Vec<u8>,
) {
    let stored = backend
        .read_entity(tenant, entity)
        .await
        .unwrap_or_else(|error| panic!("{error}"))
        .unwrap_or_else(|| panic!("entity missing"));
    assert_eq!(stored.current.payload, payload);
    let page = backend
        .read_changes_after(tenant, scope, Sequence(0), 10, 1024)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(page.changes.len(), 1);

    let descriptor = backend
        .create_snapshot(tenant, scope, &[])
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let snapshot = backend
        .read_snapshot(tenant, descriptor.snapshot_id, 0, 10, 1024)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(snapshot.entities.len(), 1);
    assert_eq!(snapshot.descriptor.cursor.sequence, Sequence(1));

    verify_routed_classification(
        backend,
        tenant,
        scope,
        operation_id,
        entity,
        descriptor.snapshot_id,
    )
    .await
    .unwrap_or_else(|error| panic!("{error}"));

    let removed = backend
        .compact_journal(tenant, scope, Sequence(1))
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(removed, 1);
    assert_eq!(
        backend
            .minimum_retained_cursor(tenant, scope)
            .await
            .unwrap_or_else(|error| panic!("{error}")),
        Sequence(1)
    );
    assert!(
        backend
            .operation_result(tenant, operation_id)
            .await
            .unwrap_or_else(|error| panic!("{error}"))
            .is_some()
    );
    let audit = backend
        .read_audit_after(tenant, AuditOffset(0), 10)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(audit.records.len(), 1);
    assert_eq!(
        audit.records[0].command_digest,
        *blake3::hash(&payload).as_bytes()
    );
}
