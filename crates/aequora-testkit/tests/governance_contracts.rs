use aequora_authority::governance::{
    GovernanceError, GovernanceJobState, PurgeId, PurgeVerificationReport, StorageSurfaceId,
    StoreVerification, SurfaceOutcome, TenantLifecycle,
};
use std::collections::BTreeSet;

#[test]
fn offboarding_revokes_writes_and_partial_surface_failure_cannot_complete()
-> Result<(), GovernanceError> {
    let state = TenantLifecycle::Active.transition(TenantLifecycle::ReadOnly)?;
    assert!(!state.allows_authoritative_writes());
    let state = state
        .transition(TenantLifecycle::DeletionScheduled)?
        .transition(TenantLifecycle::Purging)?;
    assert!(!state.allows_authoritative_writes());

    let primary = StorageSurfaceId::new(1)?;
    let objects = StorageSurfaceId::new(2)?;
    let required = BTreeSet::from([primary, objects]);
    let report = PurgeVerificationReport {
        purge_id: PurgeId::new(),
        completed_at_unix_ms: 10,
        stores: vec![
            StoreVerification {
                surface: primary,
                outcome: SurfaceOutcome::Verified,
                remaining_items: 0,
                digest: [1; 32],
            },
            StoreVerification {
                surface: objects,
                outcome: SurfaceOutcome::Unreachable,
                remaining_items: 1,
                digest: [0; 32],
            },
        ],
        retained_exceptions: 0,
    };
    assert_eq!(
        report.state(&required)?,
        GovernanceJobState::PartiallyCompleted
    );
    Ok(())
}

#[test]
fn classified_erasure_requires_complete_object_decisions_and_preserves_shared_records()
-> Result<(), GovernanceError> {
    use aequora_authority::governance::*;
    use aequora_types::{ActorId, CorrelationId, EntityId, EntityRef, EntityType, TenantId};
    let owned = EntityRef {
        entity_type: EntityType::new(1).unwrap_or_else(|error| panic!("{error}")),
        entity_id: EntityId::new(),
    };
    let shared = EntityRef {
        entity_id: EntityId::new(),
        ..owned
    };
    let graph = DataSubjectGraph {
        subject: DataSubjectRef::Principal(ActorId::new()),
        nodes: vec![
            SubjectGraphNode {
                object: GovernedObjectRef::Entity(owned),
                relation: GovernanceRelation::Owned,
                retention_class: RetentionClassId::new(1)?,
                fields: vec![1],
            },
            SubjectGraphNode {
                object: GovernedObjectRef::Entity(shared),
                relation: GovernanceRelation::Shared,
                retention_class: RetentionClassId::new(1)?,
                fields: vec![2],
            },
        ],
    };
    let request = ErasureRequestId::new();
    let tenant = TenantId::new();
    let correlation = CorrelationId::new();
    let build = |decisions| {
        ErasurePlan::from_subject_graph(
            SubjectErasureRequest {
                request_id: request,
                tenant_id: tenant,
                policy_version: RetentionPolicyVersion::new(1)?,
                correlation_id: correlation,
                classification_generation: GovernancePolicyGeneration::new(1)?,
            },
            &graph,
            decisions,
            vec![],
        )
    };
    let delete = SubjectErasureDecision {
        object: GovernedObjectRef::Entity(owned),
        action: ErasureActionKind::DeleteEntity(owned),
    };
    let minimize = SubjectErasureDecision {
        object: GovernedObjectRef::Entity(shared),
        action: ErasureActionKind::PseudonymizeFields {
            entity: shared,
            fields: vec![2],
        },
    };
    assert_eq!(
        build(vec![delete.clone()]),
        Err(GovernanceError::ClassificationMismatch)
    );
    let invalid = SubjectErasureDecision {
        object: GovernedObjectRef::Entity(shared),
        action: ErasureActionKind::DeleteEntity(shared),
    };
    assert_eq!(
        build(vec![delete.clone(), invalid]),
        Err(GovernanceError::ClassificationMismatch)
    );
    let invalid = SubjectErasureDecision {
        object: GovernedObjectRef::Entity(shared),
        action: ErasureActionKind::PseudonymizeFields {
            entity: shared,
            fields: vec![3],
        },
    };
    assert_eq!(
        build(vec![delete.clone(), invalid]),
        Err(GovernanceError::ClassificationMismatch)
    );
    let plan = build(vec![delete.clone(), minimize.clone()])?;
    plan.verify()?;
    assert_eq!(plan, build(vec![minimize, delete])?);
    Ok(())
}

#[test]
fn external_retention_evidence_cannot_replace_required_surface_or_duplicate_receipts()
-> Result<(), GovernanceError> {
    use aequora_authority::governance::*;
    use aequora_types::{ActorId, CorrelationId, TenantId};
    let id = StorageSurfaceId::new(1)?;
    let mut registry = GovernanceRegistry::default();
    let surface = StorageSurface {
        id,
        required: true,
        data_classes: [GovernedDataClass::Backup].into(),
        capabilities: GovernanceCapabilities::default(),
    };
    registry.register(surface.clone())?;
    let mut replacement = surface;
    replacement.required = false;
    assert_eq!(
        registry.register(replacement),
        Err(GovernanceError::DuplicateSurface)
    );
    assert_eq!(registry.required(), [id].into());
    let copy = GovernedCopyRef {
        kind: GovernedCopyKind::Export,
        opaque_storage_ref: "opaque".into(),
        retention_class: RetentionClassId::new(1)?,
        surface: id,
        subject_digest: None,
    };
    assert_eq!(
        registry.verify_coverage(&[copy]),
        Err(GovernanceError::UnregisteredSurface)
    );
    let plan = PurgePlan {
        purge_id: PurgeId::new(),
        tenant_id: TenantId::new(),
        policy_version: RetentionPolicyVersion::new(1)?,
        correlation_id: CorrelationId::new(),
        administrative_audit_event_id: uuid::Uuid::from_u128(1),
        dry_run: false,
        requested_by: ActorId::new(),
        approved_by: Some(ActorId::new()),
        approval: ApprovalState::Approved,
        required_surfaces: [id].into(),
        actions_digest: [1; 32],
    };
    let mut report = PurgeVerificationReport {
        purge_id: plan.purge_id,
        completed_at_unix_ms: 1,
        stores: vec![StoreVerification {
            surface: id,
            outcome: SurfaceOutcome::Verified,
            remaining_items: 0,
            digest: [2; 32],
        }],
        retained_exceptions: 0,
    };
    assert_eq!(
        report.state_for_approved_plan(&plan, &registry)?,
        GovernanceJobState::Completed
    );
    report.stores.push(report.stores[0].clone());
    assert_eq!(
        report.state_for_approved_plan(&plan, &registry),
        Err(GovernanceError::DuplicateSurface)
    );
    Ok(())
}
