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
