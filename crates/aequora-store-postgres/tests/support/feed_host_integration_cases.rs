use super::*;
use aequora_authority::{
    executor::{
        AuthContext, BoundCredentialError, BoundCredentialVerifier, BoundSyncIdentity,
        ScopeAuthorizer,
    },
    governance::{
        DataSubjectGraph, DataSubjectRef, GovernanceRelation, GovernedObjectRef, RetentionClassId,
        SubjectGraphNode,
    },
    migration::ExportLimits,
};
use aequora_protocol::{Partition, SessionMetadata, SnapshotEntity};
use aequora_store::StoreError;
use aequora_store_postgres::{
    PostgresDeviceRecord, PostgresDeviceStatus,
    access_registry::{ScopeMembershipProjection, opaque_credential_digest},
    governance::SubjectClassification,
    snapshot_export::{SnapshotExportRequest, SnapshotRecordMapper},
};
use aequora_types::{
    SessionId,
    schema::{CanonicalEntityId, CanonicalRecord, CanonicalValue, EntitySchema, SchemaRegistry},
};

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    verify_access(backend).await?;
    verify_subject_classification(backend).await?;
    verify_snapshot_export(backend, authority).await
}

async fn verify_access(backend: &SqlxPostgresBackend) -> TestResult {
    let auth = AuthContext {
        tenant_id: TenantId::new(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
    };
    let identity = BoundSyncIdentity {
        auth,
        binding_generation: 1,
    };
    let mut device = PostgresDeviceRecord {
        tenant_id: auth.tenant_id,
        actor_id: auth.actor_id,
        device_id: auth.device_id,
        binding_generation: 1,
        public_key: vec![1; 32],
        status: PostgresDeviceStatus::Active,
        last_seen_unix_ms: 1,
        last_ack_sequence: Sequence(0),
    };
    backend.upsert_device(&device).await?;
    let bearer = "ab".repeat(32);
    let digest = opaque_credential_digest(&bearer).ok_or("test credential")?;
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    assert!(
        backend
            .register_opaque_credential(digest, identity, now - 1)
            .await
            .is_err()
    );
    backend
        .register_opaque_credential(digest, identity, now + 60_000)
        .await?;
    backend
        .register_opaque_credential(digest, identity, now + 60_000)
        .await?;
    assert_eq!(backend.verify_bearer(&bearer).await, Ok(identity));
    assert!(
        backend
            .register_opaque_credential(digest, identity, now + 60_001)
            .await
            .is_err()
    );
    assert_eq!(
        backend.verify_bearer("wrong").await,
        Err(BoundCredentialError::Invalid)
    );
    let other = verify_scope_projection(backend, identity).await?;
    device.binding_generation = 2;
    backend.upsert_device(&device).await?;
    assert_eq!(
        backend.verify_bearer(&bearer).await,
        Err(BoundCredentialError::Revoked)
    );
    assert!(backend.authorize_scope(&auth, &other).await.is_err());
    let identity = BoundSyncIdentity {
        binding_generation: 2,
        ..identity
    };
    verify_external_identity(backend, identity, now).await?;
    let second = "dc".repeat(32);
    let digest2 = opaque_credential_digest(&second).ok_or("test credential")?;
    backend
        .register_opaque_credential(digest2, identity, now + 60_000)
        .await?;
    assert!(
        backend
            .revoke_opaque_credential(auth.tenant_id, digest2)
            .await?
    );
    assert_eq!(
        backend.verify_bearer(&second).await,
        Err(BoundCredentialError::Revoked)
    );
    assert!(
        backend
            .register_opaque_credential(digest2, identity, now + 60_000)
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_external_identity(
    backend: &SqlxPostgresBackend,
    identity: BoundSyncIdentity,
    now: u64,
) -> TestResult {
    use aequora_authority::executor::{
        ExternalIdentityAssertion, ExternalIdentityKey, ExternalIdentityResolver,
    };
    let key = ExternalIdentityKey {
        issuer: "https://issuer.example".into(),
        subject: "subject".into(),
        audience: "aequora".into(),
        binding: "device-session".into(),
    };
    let assertion = ExternalIdentityAssertion {
        key: key.clone(),
        expires_at_unix_ms: now + 60_000,
    };
    assert_eq!(
        backend.resolve_external_identity(&assertion).await,
        Err(BoundCredentialError::Invalid)
    );
    backend
        .publish_external_identity_binding(&key, identity, 1, true)
        .await?;
    backend
        .publish_external_identity_binding(&key, identity, 1, true)
        .await?;
    assert_eq!(
        backend.resolve_external_identity(&assertion).await,
        Ok(identity)
    );
    assert_eq!(
        backend
            .resolve_external_identity(&ExternalIdentityAssertion {
                expires_at_unix_ms: now - 1,
                ..assertion.clone()
            })
            .await,
        Err(BoundCredentialError::Expired)
    );
    let mut wrong = assertion.clone();
    wrong.key.audience = "wrong".into();
    assert_eq!(
        backend.resolve_external_identity(&wrong).await,
        Err(BoundCredentialError::Invalid)
    );
    assert!(
        backend
            .publish_external_identity_binding(&key, identity, 1, false)
            .await
            .is_err()
    );
    backend
        .publish_external_identity_binding(&key, identity, 2, false)
        .await?;
    assert_eq!(
        backend.resolve_external_identity(&assertion).await,
        Err(BoundCredentialError::Revoked)
    );
    assert!(
        backend
            .publish_external_identity_binding(&key, identity, 1, true)
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_scope_projection(
    backend: &SqlxPostgresBackend,
    identity: BoundSyncIdentity,
) -> TestResult<SessionMetadata> {
    let auth = identity.auth;
    let scope = SyncScopeId::new();
    let session = SessionMetadata {
        session_id: SessionId::new(),
        actor_id: auth.actor_id,
        tenant_id: auth.tenant_id,
        device_id: auth.device_id,
        scope_id: scope,
        partitions: vec![],
    };
    let mut projection = ScopeMembershipProjection {
        identity,
        scope,
        policy_generation: 1,
    };
    assert!(backend.authorize_scope(&auth, &session).await.is_err());
    let alternate = vec![Partition {
        kind: 1,
        value: vec![7],
    }];
    backend
        .publish_scope_membership(projection, &[vec![], alternate.clone()])
        .await?;
    backend
        .publish_scope_membership(projection, &[alternate.clone(), vec![]])
        .await?;
    backend.authorize_scope(&auth, &session).await?;
    let mut other = session.clone();
    other.partitions = alternate.clone();
    backend.authorize_scope(&auth, &other).await?;
    assert!(
        backend
            .publish_scope_membership(projection, std::slice::from_ref(&alternate))
            .await
            .is_err()
    );
    projection.policy_generation = 2;
    backend
        .publish_scope_membership(projection, &[alternate])
        .await?;
    assert!(backend.authorize_scope(&auth, &session).await.is_err());
    backend.authorize_scope(&auth, &other).await?;
    let stale = ScopeMembershipProjection {
        policy_generation: 1,
        ..projection
    };
    assert!(
        backend
            .publish_scope_membership(stale, &[vec![]])
            .await
            .is_err()
    );
    Ok(other)
}

async fn verify_subject_classification(backend: &SqlxPostgresBackend) -> TestResult {
    let tenant = TenantId::new();
    let subject = DataSubjectRef::Principal(ActorId::new());
    let object = GovernedObjectRef::Entity(EntityRef {
        entity_type: EntityType::new(5)?,
        entity_id: EntityId::new(),
    });
    let mut classification = SubjectClassification {
        generation: 1,
        graph: DataSubjectGraph {
            subject: subject.clone(),
            nodes: vec![SubjectGraphNode {
                object,
                relation: GovernanceRelation::Owned,
                retention_class: RetentionClassId::new(1)?,
                fields: vec![1],
            }],
        },
    };
    assert!(
        backend
            .subject_classification(tenant, &subject)
            .await?
            .is_none()
    );
    backend
        .publish_subject_classification(tenant, &classification)
        .await?;
    backend
        .publish_subject_classification(tenant, &classification)
        .await?;
    assert_eq!(
        backend.subject_classification(tenant, &subject).await?,
        Some(classification.clone())
    );
    let stale = classification.clone();
    classification.graph.nodes[0].relation = GovernanceRelation::Shared;
    assert!(
        backend
            .publish_subject_classification(tenant, &classification)
            .await
            .is_err()
    );
    classification.generation = 2;
    backend
        .publish_subject_classification(tenant, &classification)
        .await?;
    assert_eq!(
        backend.subject_classification(tenant, &subject).await?,
        Some(classification)
    );
    assert!(
        backend
            .publish_subject_classification(tenant, &stale)
            .await
            .is_err()
    );
    assert!(
        backend
            .subject_classification(TenantId::new(), &subject)
            .await?
            .is_none()
    );
    Ok(())
}

struct Mapper(CanonicalEntityId);
impl SnapshotRecordMapper for Mapper {
    fn map(&self, entity: SnapshotEntity) -> Result<CanonicalRecord, StoreError> {
        Ok(CanonicalRecord {
            entity: self.0,
            key: CanonicalValue::Uuid(entity.entity.entity_id.as_uuid()),
            fields: std::collections::BTreeMap::new(),
        })
    }
}

async fn verify_snapshot_export(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let id = CanonicalEntityId::new(1)?;
    let mut registry = SchemaRegistry::new();
    registry.register(EntitySchema {
        id,
        name: "fixture".into(),
        fields: vec![],
    })?;
    let request = SnapshotExportRequest {
        tenant,
        snapshot,
        source_schema_version: 1,
        limits: ExportLimits::default(),
    };
    let exported = backend
        .export_published_snapshot(request, &registry, &Mapper(id))
        .await?;
    assert_eq!(exported.snapshot, snapshot);
    assert_eq!(exported.artifact.record_count, 1);
    verify_export_custody(backend, authority, tenant, &exported, registry.clone(), id).await?;
    assert_eq!(
        backend
            .export_published_snapshot(request, &registry, &Mapper(id))
            .await?,
        exported
    );
    let bounded = SnapshotExportRequest {
        limits: ExportLimits {
            max_bytes: 1,
            ..request.limits
        },
        ..request
    };
    assert!(
        backend
            .export_published_snapshot(bounded, &registry, &Mapper(id))
            .await
            .is_err()
    );
    let foreign = SnapshotExportRequest {
        tenant: TenantId::new(),
        ..request
    };
    assert!(
        backend
            .export_published_snapshot(foreign, &registry, &Mapper(id))
            .await
            .is_err()
    );
    sqlx::query(
        "UPDATE aequora_snapshot_entities SET payload=$3 WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.snapshot_id.as_uuid())
    .bind(vec![9_u8])
    .execute(backend.pool())
    .await?;
    assert!(
        backend
            .export_published_snapshot(request, &registry, &Mapper(id))
            .await
            .is_err()
    );
    Ok(())
}

async fn verify_export_custody(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    exported: &aequora_store_postgres::snapshot_export::VerifiedSnapshotExport,
    registry: SchemaRegistry,
    id: CanonicalEntityId,
) -> TestResult {
    use crate::feed_recovery_cases::{Runtime, principal};
    use aequora_authority::admin::{
        AdminAction, AdminCommand, AdminError, AdminOperationId, AdminOperationStatus,
        AdminReasonCode, AdminService, PermissionId,
    };
    use aequora_store_postgres::admin_store::{PostgresAdminStore, SnapshotExportContract};
    let admin = std::sync::Arc::new(
        PostgresAdminStore::new(
            backend.pool().clone(),
            authority,
            Runtime(tokio::runtime::Handle::current()),
        )
        .with_snapshot_export_contract(std::sync::Arc::new(SnapshotExportContract {
            mapper_digest: [8; 32],
            registry,
            source_schema_version: 1,
            limits: ExportLimits {
                max_bytes: 1024 * 1024,
                ..ExportLimits::default()
            },
            mapper: std::sync::Arc::new(Mapper(id)),
        })),
    );
    let expected = exported.artifact.clone();
    let snapshot = exported.snapshot;
    let root = exported.publication_root;
    let now = u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let mut actor = principal("snapshot-export-requester", now);
    actor.permissions.extend([
        PermissionId::GovernancePlan,
        PermissionId::GovernanceExecute,
    ]);
    let capture_admin = admin.clone();
    let requester = actor.clone();
    let operation = tokio::task::spawn_blocking(move || {
        let svc = AdminService::new(
            capture_admin.clone(),
            capture_admin.clone(),
            capture_admin.clone(),
        );
        let action = AdminAction {
            admin_operation_id: AdminOperationId::new(),
            actor: requester.clone(),
            command: AdminCommand::CreateExport {
                target: capture_admin
                    .snapshot_export_custody_target(tenant, snapshot, root, 1000)?,
            },
            reason: AdminReasonCode::IncidentResponse,
            reason_note: Some("reviewed snapshot export custody".into()),
            plan: None,
        };
        let id = action.admin_operation_id;
        assert_eq!(
            svc.submit(action, now)?.status,
            AdminOperationStatus::Completed
        );
        assert_eq!(
            capture_admin.read_snapshot_export_custody(id, &requester)?,
            expected
        );
        let mut other = requester.clone();
        other.principal_id = "other".into();
        assert!(
            capture_admin
                .read_snapshot_export_custody(id, &other)
                .is_err()
        );
        assert!(
            capture_admin
                .snapshot_export_custody_purge_target(tenant, id)
                .is_err()
        );
        Ok::<_, AdminError>(id)
    })
    .await??;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    purge_export_custody(admin, actor, tenant, operation, now + 1100).await?;
    let purged:bool=sqlx::query_scalar("SELECT artifact IS NULL AND purge_operation IS NOT NULL FROM aequora_admin_snapshot_exports WHERE operation_id=$1").bind(operation.as_uuid()).fetch_one(backend.pool()).await?;
    assert!(purged);
    Ok(())
}

async fn purge_export_custody(
    admin: std::sync::Arc<
        aequora_store_postgres::admin_store::PostgresAdminStore<
            crate::feed_recovery_cases::Runtime,
        >,
    >,
    actor: aequora_authority::admin::AdminPrincipal,
    tenant: TenantId,
    operation: aequora_authority::admin::AdminOperationId,
    now: u64,
) -> TestResult {
    use aequora_authority::admin::{
        AdminAction, AdminCommand, AdminError, AdminOperationId, AdminOperationStatus,
        AdminReasonCode, AdminService, PlanReference,
    };
    let purge_admin = admin.clone();
    tokio::task::spawn_blocking(move || {
        assert!(
            purge_admin
                .read_snapshot_export_custody(operation, &actor)
                .is_err()
        );
        let svc = AdminService::new(
            purge_admin.clone(),
            purge_admin.clone(),
            purge_admin.clone(),
        );
        let command = AdminCommand::ExecuteGovernancePlan {
            target: purge_admin.snapshot_export_custody_purge_target(tenant, operation)?,
        };
        let plan = svc.plan(&actor, &command, now)?;
        let action = AdminAction {
            admin_operation_id: AdminOperationId::new(),
            actor: actor.clone(),
            command,
            reason: AdminReasonCode::IncidentResponse,
            reason_note: Some("reviewed snapshot export custody".into()),
            plan: Some(PlanReference {
                plan_id: plan.plan_id,
                action_digest: plan.action_digest,
            }),
        };
        let id = action.admin_operation_id;
        assert_eq!(
            svc.submit(action, now)?.status,
            AdminOperationStatus::AwaitingApproval
        );
        let mut reviewer = actor.clone();
        reviewer.principal_id = "purge-reviewer".into();
        assert_eq!(
            svc.approve(id, &reviewer, now)?.status,
            AdminOperationStatus::Completed
        );
        assert!(
            purge_admin
                .read_snapshot_export_custody(operation, &actor)
                .is_err()
        );
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}
