use aequora_authority::executor::{
    AuthContext, AuthoritativeMutation, CurrentEntity, DomainOperation, ExecutionError,
    OperationHandler, OperationRegistry, ScopeAuthorizer,
};
use aequora_client::{ClientConfig, ClientSyncEngine};
use aequora_protocol::clock::TestClock;
use aequora_protocol::conflict::RejectConflicts;
use aequora_protocol::{
    ChangeKind, OperationEnvelope, OperationKind, OperationMetadata, SessionMetadata,
};
use aequora_server::{ExchangeService, SyncServer};
use aequora_store::StoreError;
use aequora_store_stoolap::{StoolapDatabase, StoolapStore};
use aequora_testkit::{InMemoryAuthoritativeStore, InProcessTransport};
use aequora_types::{
    ActorId, DeviceId, EntityId, EntityRef, EntityType, HybridTimestamp, NodeId, OperationId,
    ProtocolVersion, SchemaVersion, SessionId, SyncScopeId, TenantId,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct MarkAttendance {
    student_id: EntityId,
    teacher_id: ActorId,
    school_day: i64,
    present: bool,
}

impl DomainOperation for MarkAttendance {
    const KIND: u16 = 100;
    const CURRENT_SCHEMA: u16 = 1;
}

// The attendance example's canonical state has exactly two subject-bearing
// fields. A different schema, malformed payload or tombstone cannot establish
// complete historical coverage and requires an application migration first.
#[cfg(feature = "postgres")]
struct AttendanceSubjectClassifier;

#[cfg(feature = "postgres")]
impl AttendanceSubjectClassifier {
    fn subjects(
        entity: EntityRef,
        payload: &[u8],
        tombstone: bool,
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, StoreError> {
        use aequora_authority::governance::DataSubjectRef;
        if entity.entity_type.get() != 20 || tombstone || payload.len() > 128 {
            return Err(StoreError::permanent("unsupported attendance source"));
        }
        let (attendance, trailing): (MarkAttendance, &[u8]) = postcard::take_from_bytes(payload)
            .map_err(|_| StoreError::permanent("invalid attendance payload"))?;
        if !trailing.is_empty()
            || attendance.student_id != entity.entity_id
            || attendance.student_id.as_uuid().is_nil()
            || attendance.teacher_id.as_uuid().is_nil()
            || attendance.school_day <= 0
        {
            return Err(StoreError::permanent(
                "incomplete attendance identity or schema",
            ));
        }
        Ok(vec![
            DataSubjectRef::Entity(entity),
            DataSubjectRef::Principal(attendance.teacher_id),
        ])
    }
}

#[cfg(feature = "postgres")]
impl aequora_store_postgres::historical_classification::HistoricalEntityClassifier
    for AttendanceSubjectClassifier
{
    fn journal(
        &self,
        event: aequora_store_postgres::historical_classification::HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, StoreError> {
        Self::subjects(
            event.entity,
            payload,
            event.change_kind == ChangeKind::Tombstone,
        )
    }
    fn snapshot(
        &self,
        _: aequora_store_postgres::historical_classification::SnapshotClassificationBoundary,
        _: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, StoreError> {
        Self::subjects(entity.entity, &entity.payload, entity.tombstone)
    }
}

#[cfg(feature = "postgres")]
fn attendance_classifier(
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<
    aequora_store_postgres::historical_classification::HistoricalClassificationRouter,
    StoreError,
> {
    use aequora_store_postgres::historical_classification::{
        HistoricalClassificationRoute, HistoricalClassificationRouter,
    };
    let entity_type =
        EntityType::new(20).map_err(|_| StoreError::permanent("invalid attendance entity type"))?;
    let mut router = HistoricalClassificationRouter::default();
    router.register(
        HistoricalClassificationRoute {
            tenant,
            scope,
            entity_type,
        },
        Arc::new(AttendanceSubjectClassifier),
    )?;
    Ok(router)
}

struct SchoolScopeAuthorizer;

#[async_trait]
impl ScopeAuthorizer for SchoolScopeAuthorizer {
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError> {
        if auth.tenant_id == session.tenant_id {
            Ok(())
        } else {
            Err(ExecutionError::unauthorized("school scope is not assigned"))
        }
    }
}

struct AttendanceCommandHandler;

#[async_trait]
impl OperationHandler<MarkAttendance> for AttendanceCommandHandler {
    async fn authorize(
        &self,
        auth: &AuthContext,
        command: &MarkAttendance,
        _envelope: &OperationEnvelope,
    ) -> Result<(), ExecutionError> {
        if command.teacher_id == auth.actor_id {
            Ok(())
        } else {
            Err(ExecutionError::unauthorized(
                "teacher cannot submit attendance for another actor",
            ))
        }
    }

    async fn execute(
        &self,
        _auth: &AuthContext,
        command: &MarkAttendance,
        _envelope: &OperationEnvelope,
        _current: Option<&CurrentEntity>,
    ) -> Result<AuthoritativeMutation, ExecutionError> {
        if command.school_day <= 0 {
            return Err(ExecutionError::business_rule("school day must be positive"));
        }
        let payload = postcard::to_stdvec(command)
            .map_err(|_| ExecutionError::invalid_operation("attendance encoding failed"))?;
        Ok(AuthoritativeMutation {
            payload,
            change_kind: ChangeKind::Upsert,
        })
    }
}

fn read_attendance(
    database: &StoolapDatabase,
    scope: SyncScopeId,
    entity: EntityRef,
) -> Result<(MarkAttendance, bool), Box<dyn std::error::Error>> {
    let mut rows = database.database().query(
        "SELECT payload, provisional FROM aequora_local_entities WHERE scope_id = $1 AND entity_type = $2 AND entity_id = $3",
        (
            scope.to_string(),
            i64::from(entity.entity_type.get()),
            entity.entity_id.to_string(),
        ),
    )?;
    let row = rows.next().ok_or("attendance row is missing")??;
    let encoded: String = row.get(0)?;
    let provisional: bool = row.get(1)?;
    let bytes = hex::decode(encoded)?;
    Ok((postcard::from_bytes(&bytes)?, provisional))
}

/// Explicit bounded classification pass for an explicitly selected PostgreSQL tenant/scope.
/// Credentials are read from the environment and never printed. The direct URL
/// is used for schema migration, and the runtime URL may be the Neon pooler.
#[cfg(feature = "postgres")]
async fn classify_attendance(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    use aequora_store_postgres::{PostgresPoolConfig, SqlxPostgresBackend};
    let [mode, tenant, scope, after] = args else {
        return Err(
            "expected classification mode, tenant UUID, scope UUID, and scan position".into(),
        );
    };
    let tenant: TenantId = tenant.parse()?;
    let scope: SyncScopeId = scope.parse()?;
    let classifier = attendance_classifier(tenant, scope)?;
    let journal = match mode.as_str() {
        "--classify-attendance-journal" => Some(aequora_types::Sequence(after.parse()?)),
        "--classify-attendance-snapshots" => None,
        _ => return Err("unknown classification mode".into()),
    };
    let snapshot = if journal.is_none() && after != "start" {
        Some(after.parse()?)
    } else {
        None
    };
    let runtime_url = std::env::var("AEQUORA_SCHOOL_RUNTIME_DATABASE_URL")?;
    let migration_url = std::env::var("AEQUORA_SCHOOL_MIGRATION_DATABASE_URL")?;
    let backend = match std::env::var("AEQUORA_SCHOOL_DATABASE_PROFILE")?.as_str() {
        "postgres" => {
            SqlxPostgresBackend::connect_with_migration_url(
                &runtime_url,
                &migration_url,
                PostgresPoolConfig::new(2),
            )
            .await
        }
        "neon" => SqlxPostgresBackend::connect_neon(&runtime_url, &migration_url, 2).await,
        _ => return Err("expected postgres or neon database profile".into()),
    }
    .map_err(|_| "attendance classification database connection or migration failed")?;
    if let Some(after) = journal {
        let position = backend
            .classify_retained_journal_page(tenant, scope, after, 128, 128, &classifier)
            .await?;
        println!("journal scan position: {position:?}");
    } else {
        let position = backend
            .classify_retained_snapshot_page(tenant, scope, snapshot, aequora_store_postgres::historical_classification::SnapshotClassificationPageLimits { max_snapshots: 8, max_entities: 2048, max_payload_bytes: 256 * 1024 }, &classifier)
            .await?;
        println!("snapshot scan position: {position:?}");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(feature = "postgres")]
    {
        let args: Vec<_> = std::env::args().skip(1).collect();
        if !args.is_empty() {
            return classify_attendance(&args).await;
        }
    }
    let tenant = TenantId::new();
    let teacher = ActorId::new();
    let device = DeviceId::new();
    let scope = SyncScopeId::new();
    let student = EntityId::new();
    let entity = EntityRef {
        entity_type: EntityType::new(20)?,
        entity_id: student,
    };
    let command = MarkAttendance {
        student_id: student,
        teacher_id: teacher,
        school_day: 20_260_809,
        present: true,
    };
    let payload = postcard::to_stdvec(&command)?;
    let operation = OperationEnvelope {
        protocol_version: ProtocolVersion::V1,
        operation_id: OperationId::new(),
        tenant_id: tenant,
        actor_id: teacher,
        device_id: device,
        entity,
        base_version: None,
        created_at: HybridTimestamp {
            physical_ms: 1_000,
            logical: 0,
            node: NodeId::new(),
        },
        schema_version: SchemaVersion(1),
        operation_kind: OperationKind(MarkAttendance::KIND),
        payload: payload.clone(),
        metadata: OperationMetadata::default(),
    };

    let local_backend = StoolapDatabase::open_in_memory()?;
    local_backend.transact_local_mutation(&operation, |transaction| {
        transaction
            .execute(
                "INSERT INTO aequora_local_entities (scope_id, entity_type, entity_id, version, payload, tombstone, provisional) VALUES ($1, $2, $3, 1, $4, 0, 1)",
                (
                    scope.to_string(),
                    i64::from(entity.entity_type.get()),
                    entity.entity_id.to_string(),
                    hex::encode(&payload),
                ),
            )
            .map_err(|error| StoreError::transient(error.to_string()))?;
        Ok(())
    })?;
    let (offline_value, provisional) = read_attendance(&local_backend, scope, entity)?;
    assert!(offline_value.present && provisional);

    let mut registry = OperationRegistry::new(SchoolScopeAuthorizer);
    registry.register::<MarkAttendance, _>(AttendanceCommandHandler)?;
    let authoritative = InMemoryAuthoritativeStore::default();
    let service: Arc<dyn ExchangeService> = Arc::new(SyncServer::new(
        Arc::new(authoritative.clone()),
        Arc::new(registry),
        Arc::new(RejectConflicts),
        Arc::new(TestClock::new(NodeId::new(), 2_000)),
    ));
    let auth = AuthContext {
        actor_id: teacher,
        tenant_id: tenant,
        device_id: device,
    };
    let session = SessionMetadata {
        session_id: SessionId::new(),
        device_id: device,
        actor_id: teacher,
        tenant_id: tenant,
        scope_id: scope,
        partitions: Vec::new(),
    };
    let local = StoolapStore::new(local_backend);
    let engine = ClientSyncEngine::new(
        local,
        InProcessTransport::new(service, auth),
        ClientConfig::new(session),
    );
    let outcome = engine.run_once().await?;
    assert_eq!(outcome.acknowledged, 1);
    assert_eq!(authoritative.applied_operation_count(), 1);
    let (accepted_value, provisional) = read_attendance(engine.store().backend(), scope, entity)?;
    assert!(accepted_value.present && !provisional);
    println!("offline attendance accepted and reconciled at sequence 1");
    Ok(())
}

#[cfg(all(test, feature = "postgres"))]
mod classification_tests {
    use super::*;
    use aequora_authority::governance::DataSubjectRef;
    use aequora_store_postgres::historical_classification::{
        HistoricalJournalClassifier, HistoricalJournalEvent, HistoricalSnapshotClassifier,
        JournalClassificationBoundary, SnapshotClassificationBoundary,
    };
    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    #[allow(clippy::too_many_lines)]
    async fn attendance_classification_publishes_real_journal_and_snapshot_coverage()
    -> Result<(), Box<dyn std::error::Error>> {
        use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
        use aequora_store::{CommitOperation, CommitOutcome};
        use aequora_store_postgres::{PostgresBackend, SqlxPostgresBackend};
        use aequora_types::{EntityVersion, EventId, LineageContext, Sequence};
        let backend = if let (Ok(pooled), Ok(direct)) = (
            std::env::var("AEQUORA_TEST_NEON_POOLED_URL"),
            std::env::var("AEQUORA_TEST_NEON_DIRECT_URL"),
        ) {
            SqlxPostgresBackend::connect_neon(&pooled, &direct, 2).await?
        } else {
            let url = std::env::var("AEQUORA_TEST_POSTGRES_URL")?;
            SqlxPostgresBackend::connect(&url, 2).await?
        };
        let authority = backend
            .load_authority_state()
            .await?
            .map(|state| {
                AuthorityController::new(state, AuthorityPromotionPolicy::default())
                    .authorize_write()
            })
            .transpose()?;
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let student = EntityId::new();
        let teacher = ActorId::new();
        let operation = OperationId::new();
        let entity = EntityRef {
            entity_type: EntityType::new(20)?,
            entity_id: student,
        };
        let payload = postcard::to_stdvec(&MarkAttendance {
            student_id: student,
            teacher_id: teacher,
            school_day: 20_260_809,
            present: true,
        })?;
        let commit = CommitOperation {
            authority,
            operation_id: operation,
            event_id: EventId::new(),
            operation_lineage: LineageContext::root(),
            actor_id: teacher,
            device_id: DeviceId::new(),
            operation_kind: MarkAttendance::KIND,
            tenant_id: tenant,
            scope_id: scope,
            entity,
            expected_version: None,
            next_version: EntityVersion::INITIAL,
            command_digest: *blake3::hash(&payload).as_bytes(),
            payload,
            change_kind: ChangeKind::Upsert,
            timestamp: HybridTimestamp {
                physical_ms: 100,
                logical: 0,
                node: NodeId::new(),
            },
        };
        assert!(matches!(
            backend.commit_operation(commit).await?,
            CommitOutcome::Applied(_)
        ));
        let snapshot = backend.create_snapshot(tenant, scope, &[]).await?;
        let journal_gap = backend
            .scan_journal_classification_gaps(tenant, scope, Sequence(0), 128)
            .await?
            .uncovered
            .into_iter()
            .next()
            .ok_or("missing attendance journal gap")?;
        let snapshot_gap = backend
            .scan_snapshot_classification_gaps_in_scope(tenant, scope, None, 8)
            .await?
            .uncovered
            .into_iter()
            .next()
            .ok_or("missing attendance snapshot gap")?;
        let snapshot_boundary = SnapshotClassificationBoundary {
            tenant,
            snapshot: snapshot_gap.snapshot,
            publication_root: snapshot_gap
                .publication_root
                .ok_or("missing snapshot root")?,
        };
        let router = attendance_classifier(tenant, scope)?;
        assert_eq!(
            backend
                .classify_retained_journal_page(tenant, scope, Sequence(0), 128, 128, &router)
                .await?,
            Some(Sequence(1))
        );
        assert_eq!(
            backend
                .classify_retained_snapshot_page(tenant, scope, None, aequora_store_postgres::historical_classification::SnapshotClassificationPageLimits { max_snapshots: 8, max_entities: 2048, max_payload_bytes: 256 * 1024 }, &router)
                .await?,
            Some(snapshot.snapshot_id)
        );
        let expected = [
            DataSubjectRef::Entity(entity),
            DataSubjectRef::Principal(teacher),
        ];
        backend
            .publish_journal_subject_coverage(journal_gap, &expected)
            .await?;
        backend
            .publish_snapshot_subject_coverage(snapshot_boundary, &expected)
            .await?;
        assert!(
            backend
                .publish_journal_subject_coverage(journal_gap, &expected[..1])
                .await
                .is_err()
        );
        assert!(
            backend
                .publish_snapshot_subject_coverage(snapshot_boundary, &expected[..1])
                .await
                .is_err()
        );
        assert!(
            backend
                .scan_journal_classification_gaps(tenant, scope, Sequence(0), 128)
                .await?
                .uncovered
                .is_empty()
        );
        assert!(
            backend
                .scan_snapshot_classification_gaps(tenant, None, 8)
                .await?
                .uncovered
                .is_empty()
        );
        assert_eq!(
            backend
                .classify_retained_journal_page(tenant, scope, Sequence(0), 128, 128, &router)
                .await?,
            Some(Sequence(1))
        );
        Ok(())
    }

    /// A reproducible local qualification workload, using normal authority commits
    /// and historical coverage APIs. Timings are for the supplied disposable DB.
    #[tokio::test]
    #[ignore = "requires a disposable local PostgreSQL database"]
    async fn attendance_classification_bounded_workload() -> Result<(), Box<dyn std::error::Error>>
    {
        use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
        use aequora_store::{CommitOperation, CommitOutcome};
        use aequora_store_postgres::{
            PostgresBackend, SqlxPostgresBackend,
            historical_classification::SnapshotClassificationPageLimits,
        };
        use aequora_types::{EntityVersion, EventId, LineageContext, Sequence};
        use std::time::Instant;
        const EVENTS: u64 = 256;
        let url = std::env::var("AEQUORA_TEST_POSTGRES_URL")?;
        let backend = SqlxPostgresBackend::connect(&url, 2).await?;
        let authority = backend
            .load_authority_state()
            .await?
            .map(|state| {
                AuthorityController::new(state, AuthorityPromotionPolicy::default())
                    .authorize_write()
            })
            .transpose()?;
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let teacher = ActorId::new();
        let device = DeviceId::new();
        let node = NodeId::new();
        let entity_type = EntityType::new(20)?;
        let started = Instant::now();
        for index in 0..EVENTS {
            let student = EntityId::new();
            let payload = postcard::to_stdvec(&MarkAttendance {
                student_id: student,
                teacher_id: teacher,
                school_day: 20_260_809,
                present: true,
            })?;
            let commit = CommitOperation {
                authority,
                operation_id: OperationId::new(),
                event_id: EventId::new(),
                operation_lineage: LineageContext::root(),
                actor_id: teacher,
                device_id: device,
                operation_kind: MarkAttendance::KIND,
                tenant_id: tenant,
                scope_id: scope,
                entity: EntityRef {
                    entity_type,
                    entity_id: student,
                },
                expected_version: None,
                next_version: EntityVersion::INITIAL,
                command_digest: *blake3::hash(&payload).as_bytes(),
                payload,
                change_kind: ChangeKind::Upsert,
                timestamp: HybridTimestamp {
                    physical_ms: 100 + i64::try_from(index)?,
                    logical: 0,
                    node,
                },
            };
            assert!(matches!(
                backend.commit_operation(commit).await?,
                CommitOutcome::Applied(_)
            ));
        }
        let committed = started.elapsed();
        let router = attendance_classifier(tenant, scope)?;
        let started = Instant::now();
        let mut cursor = Sequence(0);
        for expected in [128, EVENTS] {
            cursor = backend
                .classify_retained_journal_page(tenant, scope, cursor, 128, 128, &router)
                .await?
                .ok_or("missing classification page")?;
            assert_eq!(cursor, Sequence(expected));
        }
        assert_eq!(
            backend
                .classify_retained_journal_page(tenant, scope, cursor, 128, 128, &router)
                .await?,
            None
        );
        let classified = started.elapsed();
        let started = Instant::now();
        let snapshot = backend.create_snapshot(tenant, scope, &[]).await?;
        let limits = SnapshotClassificationPageLimits {
            max_snapshots: 1,
            max_entities: 256,
            max_payload_bytes: 256 * 128,
        };
        assert_eq!(
            backend
                .classify_retained_snapshot_page(tenant, scope, None, limits, &router)
                .await?,
            Some(snapshot.snapshot_id)
        );
        assert!(
            backend
                .scan_snapshot_classification_gaps_in_scope(tenant, scope, None, 1)
                .await?
                .uncovered
                .is_empty()
        );
        let snapshotted = started.elapsed();
        println!(
            "attendance qualification: {EVENTS} commits in {committed:?}; {EVENTS} journal classifications in {classified:?}; snapshot creation and classification in {snapshotted:?}"
        );
        Ok(())
    }

    #[test]
    fn attendance_classifies_both_subjects_and_refuses_unknown_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let student = EntityId::new();
        let teacher = ActorId::new();
        let entity = EntityRef {
            entity_type: EntityType::new(20)?,
            entity_id: student,
        };
        let payload = postcard::to_stdvec(&MarkAttendance {
            student_id: student,
            teacher_id: teacher,
            school_day: 1,
            present: true,
        })?;
        let router = attendance_classifier(tenant, scope)?;
        let mut event = HistoricalJournalEvent {
            boundary: JournalClassificationBoundary {
                tenant,
                scope,
                sequence: aequora_types::Sequence(1),
                event: aequora_types::EventId::new(),
                payload_sha256: [1; 32],
            },
            operation_id: OperationId::new(),
            entity,
            version: aequora_types::EntityVersion::INITIAL,
            change_kind: ChangeKind::Upsert,
        };
        let expected = vec![
            DataSubjectRef::Entity(entity),
            DataSubjectRef::Principal(teacher),
        ];
        assert_eq!(router.classify_event(event, &payload)?, expected);
        let boundary = SnapshotClassificationBoundary {
            tenant,
            snapshot: aequora_types::SnapshotId::new(),
            publication_root: [2; 32],
        };
        let mut snapshot = aequora_protocol::SnapshotEntity {
            entity,
            version: event.version,
            payload: payload.clone(),
            tombstone: false,
        };
        assert_eq!(
            router.classify_in_scope(boundary, scope, &snapshot)?,
            expected
        );
        // Identical serialized records can be present under a different tenant or scope.
        // Neither path may infer routing from the student or teacher identifier alone.
        let mut foreign = event;
        foreign.boundary.tenant = TenantId::new();
        assert!(router.classify_event(foreign, &payload).is_err());
        let mut foreign_snapshot = boundary;
        foreign_snapshot.tenant = foreign.boundary.tenant;
        assert!(
            router
                .classify_in_scope(foreign_snapshot, scope, &snapshot)
                .is_err()
        );
        assert!(
            router
                .classify_in_scope(boundary, SyncScopeId::new(), &snapshot)
                .is_err()
        );
        let mut other_type = snapshot.clone();
        other_type.entity.entity_type = EntityType::new(21)?;
        assert!(
            router
                .classify_in_scope(boundary, scope, &other_type)
                .is_err()
        );
        foreign = event;
        foreign.entity = other_type.entity;
        assert!(router.classify_event(foreign, &payload).is_err());
        for invalid in [
            Vec::new(),
            vec![0; 129],
            payload[..payload.len() - 1].to_vec(),
        ] {
            let mut corrupt = snapshot.clone();
            corrupt.payload.clone_from(&invalid);
            assert!(router.classify_event(event, &invalid).is_err());
            assert!(router.classify_in_scope(boundary, scope, &corrupt).is_err());
        }
        snapshot.tombstone = true;
        assert!(
            router
                .classify_in_scope(boundary, scope, &snapshot)
                .is_err()
        );
        event.change_kind = ChangeKind::Tombstone;
        assert!(router.classify_event(event, &payload).is_err());
        event.change_kind = ChangeKind::Upsert;
        let mut trailing = payload.clone();
        trailing.push(0);
        assert!(router.classify_event(event, &trailing).is_err());
        event.entity.entity_id = EntityId::new();
        assert!(router.classify_event(event, &payload).is_err());
        event.entity = entity;
        event.boundary.scope = SyncScopeId::new();
        assert!(router.classify_event(event, &payload).is_err());
        Ok(())
    }
}
