//! Exact reviewed subject mapping for the task application's Postcard v1 data.
use super::{MAX_NOTES_BYTES, MAX_STATUS_BYTES, MAX_TITLE_BYTES, TaskOperation};
use aequora_authority::governance::DataSubjectRef;
use aequora_protocol::{ChangeKind, SnapshotEntity};
use aequora_store::StoreError;
use aequora_store_postgres::{
    SqlxPostgresBackend,
    historical_classification::{
        HistoricalClassificationRoute, HistoricalClassificationRouter, HistoricalEntityClassifier,
        HistoricalJournalEvent, SnapshotClassificationBoundary, SnapshotClassificationPageLimits,
    },
};
use aequora_types::{ActorId, EntityRef, EntityType, Sequence, SyncScopeId, TenantId};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    sync::Arc,
};
type Failure = Box<dyn std::error::Error>;

/// A trusted reviewer lists additional subjects found in unstructured fields.
/// Each row is bound to exact canonical bytes and one tenant/scope pair.
struct TaskReview {
    tenant: TenantId,
    scope: SyncScopeId,
    reviewed: BTreeMap<[u8; 32], BTreeSet<ActorId>>,
}
impl TaskReview {
    fn parse(tenant: TenantId, scope: SyncScopeId, input: &str) -> Result<Self, Failure> {
        if tenant.as_uuid().is_nil() || scope.as_uuid().is_nil() || input.len() > 1_048_576 {
            return Err("invalid review identity or size".into());
        }
        let mut reviewed = BTreeMap::new();
        for row in input.lines() {
            let mut columns = row.split_ascii_whitespace();
            if columns.next() != Some("task-v1")
                || columns.next().ok_or("tenant")?.parse::<TenantId>()? != tenant
                || columns.next().ok_or("scope")?.parse::<SyncScopeId>()? != scope
            {
                return Err("task review route mismatch".into());
            }
            let mut digest = [0; 32];
            hex::decode_to_slice(columns.next().ok_or("missing digest")?, &mut digest)?;
            let mut extra = BTreeSet::new();
            let disposition = columns.next().ok_or("missing explicit text review")?;
            match disposition {
                "no-additional-principals" if columns.next().is_none() => {}
                "principals" => {
                    for raw in columns {
                        let actor: ActorId = raw.parse()?;
                        if actor.as_uuid().is_nil() || !extra.insert(actor) || extra.len() > 128 {
                            return Err("invalid reviewed principal set".into());
                        }
                    }
                    if extra.is_empty() {
                        return Err("missing reviewed principals".into());
                    }
                }
                _ => return Err("unknown text disposition".into()),
            }
            if digest == [0; 32]
                || reviewed.insert(digest, extra).is_some()
                || reviewed.len() > 4096
            {
                return Err("conflicting or oversized task inventory".into());
            }
        }
        if reviewed.is_empty() {
            return Err("empty task inventory".into());
        }
        Ok(Self {
            tenant,
            scope,
            reviewed,
        })
    }

    fn subjects(
        &self,
        entity: EntityRef,
        bytes: &[u8],
        deleted: bool,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        let invalid =
            || StoreError::permanent("task identity, schema or subject review unavailable");
        if deleted
            || entity.entity_type.get() != 10
            || entity.entity_id.as_uuid().is_nil()
            || bytes.is_empty()
            || bytes.len() > 4608
        {
            return Err(invalid());
        }
        let extra = self
            .reviewed
            .get(blake3::hash(bytes).as_bytes())
            .ok_or_else(invalid)?;
        let (task, tail): (TaskOperation, &[u8]) =
            postcard::take_from_bytes(bytes).map_err(|_| invalid())?;
        if !tail.is_empty()
            || task.task_id != entity.entity_id
            || task.assignee.as_uuid().is_nil()
            || task.title.trim().is_empty()
            || task.title.len() > MAX_TITLE_BYTES
            || task.notes.len() > MAX_NOTES_BYTES
            || !(1..=5).contains(&task.priority)
            || task.status.len() > MAX_STATUS_BYTES
            || !matches!(task.status.as_str(), "todo" | "in_progress" | "completed")
            || postcard::to_stdvec(&task)
                .map_err(|_| invalid())?
                .as_slice()
                != bytes
        {
            return Err(invalid());
        }
        let mut subjects = vec![
            DataSubjectRef::Entity(entity),
            DataSubjectRef::Principal(task.assignee),
        ];
        subjects.extend(
            extra
                .iter()
                .filter(|id| **id != task.assignee)
                .copied()
                .map(DataSubjectRef::Principal),
        );
        Ok(subjects)
    }
    fn router(self) -> Result<HistoricalClassificationRouter, Failure> {
        let route = HistoricalClassificationRoute {
            tenant: self.tenant,
            scope: self.scope,
            entity_type: EntityType::new(10)?,
        };
        let mut router = HistoricalClassificationRouter::default();
        router.register(route, Arc::new(self))?;
        Ok(router)
    }
}
impl HistoricalEntityClassifier for TaskReview {
    fn journal(
        &self,
        event: HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        self.subjects(
            event.entity,
            payload,
            event.change_kind == ChangeKind::Tombstone,
        )
    }
    fn snapshot(
        &self,
        _: SnapshotClassificationBoundary,
        _: SyncScopeId,
        entity: &SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        self.subjects(entity.entity, &entity.payload, entity.tombstone)
    }
}

fn load_inventory(file: &str) -> Result<String, Failure> {
    let mut inventory = String::new();
    std::fs::File::open(file)?
        .take(1_048_577)
        .read_to_string(&mut inventory)?;
    Ok(inventory)
}

fn reviewed_publication(
    route: &str,
    inventory: &str,
    request: bool,
) -> Result<Option<super::registration::Registration>, Failure> {
    let grant = super::registration::Registration::for_authority(
        "task-review",
        route,
        inventory.as_bytes(),
    )?;
    if request {
        grant.request();
        return Ok(None);
    }
    grant.authorize()?;
    Ok(Some(grant))
}

async fn review_backend(publish: bool) -> Result<SqlxPostgresBackend, Failure> {
    let backend = SqlxPostgresBackend::open_existing_runtime(
        &super::registration::runtime_url("AEQUORA_TASK_RUNTIME_URL")?,
        2,
    )
    .await?;
    let expected = super::registration::target_authority()?;
    let authority = backend
        .load_authority_state()
        .await?
        .ok_or("uninitialized review authority")?;
    if authority.authority_id != expected {
        return Err("registration authority mismatch".into());
    }
    if publish && !backend.readiness().await?.is_ready() {
        return Err("publication requires a ready PostgreSQL writer".into());
    }
    Ok(backend)
}

pub(super) async fn run(args: &[String]) -> Result<(), Failure> {
    let [mode, tenant, scope, after, file] = args else {
        return Err("expected mode, tenant, scope, cursor and reviewed inventory".into());
    };
    let tenant: TenantId = tenant.parse()?;
    let scope: SyncScopeId = scope.parse()?;
    let inventory = load_inventory(file)?;
    let router = TaskReview::parse(tenant, scope, &inventory)?.router()?;
    let request = mode.strip_prefix("--task-request-");
    let mode = request.map_or_else(|| mode.clone(), |kind| format!("--task-publish-{kind}"));
    let journal = match mode.as_str() {
        "--task-preview-journal" | "--task-publish-journal" => Some(Sequence(after.parse()?)),
        "--task-preview-snapshots" | "--task-publish-snapshots" => None,
        _ => return Err("invalid task command".into()),
    };
    let snapshot = (journal.is_none() && after != "start")
        .then(|| after.parse())
        .transpose()?;
    let approval = if mode.starts_with("--task-publish-") {
        let route = format!("{mode}/{tenant}/{scope}/{after}");
        let Some(grant) = reviewed_publication(&route, &inventory, request.is_some())? else {
            return Ok(());
        };
        Some(grant)
    } else {
        None
    };
    let backend = review_backend(approval.is_some()).await?;
    if let Some(after) = journal {
        let scan = backend
            .scan_journal_classification_gaps(tenant, scope, after, 128)
            .await?;
        for boundary in &scan.uncovered {
            backend
                .preview_journal_subjects(*boundary, 4608, &router)
                .await?;
        }
        if let Some(grant) = approval {
            for boundary in &scan.uncovered {
                grant.remaining()?;
                backend
                    .classify_retained_journal_event(*boundary, 4608, &router)
                    .await?;
            }
        }
        println!(
            "mode={mode} gaps={} last_scanned={:?}",
            scan.uncovered.len(),
            scan.last_scanned.map(|s| s.0)
        );
    } else {
        let scan = backend
            .scan_snapshot_classification_gaps_in_scope(tenant, scope, snapshot, 8)
            .await?;
        let bounds = SnapshotClassificationPageLimits {
            max_snapshots: 8,
            max_entities: 2048,
            max_payload_bytes: 8 * 1024 * 1024,
        };
        let mut candidates = Vec::new();
        for gap in &scan.uncovered {
            let boundary = SnapshotClassificationBoundary {
                tenant,
                snapshot: gap.snapshot,
                publication_root: gap.publication_root.ok_or("publication root missing")?,
            };
            backend
                .preview_snapshot_subjects(
                    boundary,
                    bounds.max_entities,
                    bounds.max_payload_bytes,
                    &router,
                )
                .await?;
            candidates.push(boundary);
        }
        if let Some(grant) = approval {
            for boundary in candidates {
                grant.remaining()?;
                backend
                    .classify_retained_snapshot(
                        boundary,
                        bounds.max_entities,
                        bounds.max_payload_bytes,
                        &router,
                    )
                    .await?;
            }
        }
        println!(
            "mode={mode} gaps={} last_scanned={:?}",
            scan.uncovered.len(),
            scan.last_scanned
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_types::EntityId;
    fn task() -> TaskOperation {
        TaskOperation {
            task_id: EntityId::new(),
            title: "Repair library roof".into(),
            assignee: ActorId::new(),
            priority: 3,
            status: "todo".into(),
            notes: "Reviewed with facilities".into(),
        }
    }
    fn row(tenant: TenantId, scope: SyncScopeId, bytes: &[u8], decision: &str) -> String {
        format!(
            "task-v1 {tenant} {scope} {} {decision}",
            blake3::hash(bytes).to_hex()
        )
    }
    #[test]
    fn task_review_refuses_unknown_text_history_identities_and_trailing_bytes()
    -> Result<(), Failure> {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let mut task = task();
        let extra = ActorId::new();
        let entity = EntityRef {
            entity_type: EntityType::new(10)?,
            entity_id: task.task_id,
        };
        let bytes = postcard::to_stdvec(&task)?;
        let line = row(tenant, scope, &bytes, &format!("principals {extra}"));
        for invalid in [
            String::new(),
            format!("{line}\\n{line}"),
            row(tenant, scope, &bytes, "principals"),
            row(tenant, scope, &bytes, "no-additional-principals hidden"),
            row(
                tenant,
                scope,
                &bytes,
                &format!("principals {extra} {extra}"),
            ),
        ] {
            assert!(TaskReview::parse(tenant, scope, &invalid).is_err());
        }
        assert!(TaskReview::parse(TenantId::new(), scope, &line).is_err());
        assert!(TaskReview::parse(tenant, SyncScopeId::new(), &line).is_err());
        let review = TaskReview::parse(tenant, scope, &line)?;
        assert_eq!(
            review.subjects(entity, &bytes, false)?,
            vec![
                DataSubjectRef::Entity(entity),
                DataSubjectRef::Principal(task.assignee),
                DataSubjectRef::Principal(extra)
            ]
        );
        assert!(review.subjects(entity, &bytes, true).is_err());
        assert!(
            review
                .subjects(
                    EntityRef {
                        entity_id: EntityId::new(),
                        ..entity
                    },
                    &bytes,
                    false
                )
                .is_err()
        );
        task.notes.push('x');
        assert!(
            review
                .subjects(entity, &postcard::to_stdvec(&task)?, false)
                .is_err()
        );
        let mut trailing = bytes;
        trailing.push(1);
        let invalid = TaskReview::parse(
            tenant,
            scope,
            &row(tenant, scope, &trailing, "no-additional-principals"),
        )?;
        assert!(invalid.subjects(entity, &trailing, false).is_err());
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires an explicitly disposable PostgreSQL or Neon database"]
    async fn reviewed_task_coverage_previews_then_publishes_exact_subjects() -> Result<(), Failure>
    {
        use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
        use aequora_store::{CommitOperation, CommitOutcome};
        use aequora_store_postgres::PostgresBackend;
        use aequora_types::{
            DeviceId, EntityVersion, EventId, HybridTimestamp, LineageContext, NodeId, OperationId,
        };
        let backend = if let (Ok(pool), Ok(direct)) = (
            std::env::var("AEQUORA_TEST_NEON_POOLED_URL"),
            std::env::var("AEQUORA_TEST_NEON_DIRECT_URL"),
        ) {
            SqlxPostgresBackend::connect_neon(&pool, &direct, 2).await?
        } else {
            SqlxPostgresBackend::connect(&std::env::var("AEQUORA_TEST_POSTGRES_URL")?, 2).await?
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
        let task = task();
        let reviewer = ActorId::new();
        let entity = EntityRef {
            entity_type: EntityType::new(10)?,
            entity_id: task.task_id,
        };
        let payload = postcard::to_stdvec(&task)?;
        let review = row(tenant, scope, &payload, &format!("principals {reviewer}"));
        let router = TaskReview::parse(tenant, scope, &review)?.router()?;
        let commit = CommitOperation {
            authority,
            operation_id: OperationId::new(),
            event_id: EventId::new(),
            operation_lineage: LineageContext::root(),
            actor_id: task.assignee,
            device_id: DeviceId::new(),
            operation_kind: 200,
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
        let event = backend
            .scan_journal_classification_gaps(tenant, scope, Sequence(0), 1)
            .await?
            .uncovered[0];
        let gaps = backend
            .scan_snapshot_classification_gaps_in_scope(tenant, scope, None, 1)
            .await?;
        let boundary = SnapshotClassificationBoundary {
            tenant,
            snapshot: snapshot.snapshot_id,
            publication_root: gaps.uncovered[0]
                .publication_root
                .ok_or("missing publication root")?,
        };
        assert_eq!(
            backend
                .preview_journal_subjects(event, 4608, &router)
                .await?,
            3
        );
        assert_eq!(
            backend
                .preview_snapshot_subjects(boundary, 10, 8192, &router)
                .await?,
            3
        );
        assert_eq!(
            backend
                .scan_journal_classification_gaps(tenant, scope, Sequence(0), 1)
                .await?
                .uncovered
                .len(),
            1
        );
        assert_eq!(
            backend
                .scan_snapshot_classification_gaps_in_scope(tenant, scope, None, 1)
                .await?
                .uncovered
                .len(),
            1
        );
        backend
            .classify_retained_journal_event(event, 4608, &router)
            .await?;
        backend
            .classify_retained_snapshot(boundary, 10, 8192, &router)
            .await?;
        let expected = [
            DataSubjectRef::Entity(entity),
            DataSubjectRef::Principal(task.assignee),
            DataSubjectRef::Principal(reviewer),
        ];
        backend
            .publish_journal_subject_coverage(event, &expected)
            .await?;
        backend
            .publish_snapshot_subject_coverage(boundary, &expected)
            .await?;
        assert!(
            backend
                .publish_snapshot_subject_coverage(boundary, &expected[..2])
                .await
                .is_err()
        );
        assert!(
            backend
                .publish_journal_subject_coverage(event, &expected[..2])
                .await
                .is_err()
        );
        Ok(())
    }
}
