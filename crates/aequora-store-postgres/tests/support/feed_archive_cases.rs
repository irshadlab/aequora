use super::*;
use aequora_adapter_sdk::{
    AdapterError, AdapterErrorKind, Digest, ObjectStore, object::ObjectMetadata,
};
use aequora_protocol::feed::{
    BrokerAdapter, BrokerReceipt, ConsumerStorageSurface, FeedBatchManifest, IntegrationEvent,
};
use aequora_store_postgres::feed_store::{OrderedArchiveLookup, OrderedScopeEvent};
use std::sync::Mutex;

#[path = "feed_archive_quarantine_cases.rs"]
mod quarantine_cases;
pub(super) use quarantine_cases::verify_archive_quarantine;

#[derive(Default)]
pub(super) struct Objects(Mutex<Vec<StoredObject>>);

type StoredObject = (String, Vec<u8>, Digest);

fn unavailable() -> AdapterError {
    AdapterError::new(AdapterErrorKind::Unavailable, "test object unavailable")
}

#[async_trait::async_trait]
impl ObjectStore for Objects {
    async fn put_immutable(
        &self,
        key: &str,
        bytes: &[u8],
        digest: Digest,
    ) -> Result<(), AdapterError> {
        let mut object = self.0.lock().map_err(|_| unavailable())?;
        if object.iter().any(|(stored, _, _)| stored == key) {
            return Err(AdapterError::new(
                AdapterErrorKind::Conflict,
                "test object already present",
            ));
        }
        object.push((key.to_owned(), bytes.to_vec(), digest));
        Ok(())
    }

    async fn get_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, AdapterError> {
        let object = self.0.lock().map_err(|_| unavailable())?;
        let (_, bytes, _) = object
            .iter()
            .find(|(stored, _, _)| stored == key)
            .ok_or_else(unavailable)?;
        let start = usize::try_from(offset).map_err(|_| unavailable())?;
        let end = start.checked_add(length).ok_or_else(unavailable)?;
        Ok(bytes.get(start..end).ok_or_else(unavailable)?.to_vec())
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMetadata>, AdapterError> {
        Ok(self
            .0
            .lock()
            .map_err(|_| unavailable())?
            .iter()
            .find(|(stored, _, _)| stored == key)
            .map(|(_, bytes, digest)| ObjectMetadata {
                bytes: bytes.len() as u64,
                digest: *digest,
            }))
    }

    async fn delete(&self, _: &str) -> Result<(), AdapterError> {
        Err(unavailable())
    }

    async fn list_prefix(&self, _: &str, _: usize) -> Result<Vec<String>, AdapterError> {
        Err(unavailable())
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let feed = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut registration = registration(tenant)?;
    registration.filter.operation_kinds.clear();
    let cursor = feed.register(&registration, tenant, scope).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let mut surface = ConsumerStorageSurface {
        consumer_id: cursor.consumer_id,
        contains_governed_tenant_data: true,
        governance_registered: false,
        residency_policy_id: Some("test-region-policy".to_owned()),
        region: None,
    };
    assert!(matches!(
        feed.prepare_archive(cursor, &surface, registration.batch)
            .await,
        Err(FeedError::GovernanceCoverageMissing)
    ));
    surface.governance_registered = true;
    feed.require_archive_for_compaction(cursor.consumer_id, &surface)
        .await?;
    feed.require_archive_for_compaction(cursor.consumer_id, &surface)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(2)).await?,
        0
    );
    let physical_objects = aequora_store_postgres::object_store::PostgresObjectStore::new(
        backend.pool().clone(),
        tenant.to_string(),
        8 * 1024 * 1024,
        8 * 1024 * 1024,
    )?;
    aequora_store_postgres::object_store::PostgresObjectStore::install(backend.pool()).await?;
    let prepared = feed
        .prepare_archive(cursor, &surface, registration.batch)
        .await?
        .ok_or("missing physical archive")?;
    prepared.publish(&physical_objects).await?;
    let objects = Objects::default();
    let end =
        verify_archive_publication(&feed, cursor, &surface, registration.batch, &objects).await?;
    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    assert_eq!(reopened.cursor(cursor.consumer_id).await?, Some(end));
    let other_residency = ConsumerStorageSurface {
        residency_policy_id: Some("other-region-policy".to_owned()),
        ..surface.clone()
    };
    assert_eq!(
        reopened
            .read_archived_prefix(end, &other_residency, &objects)
            .await,
        Err(FeedError::ArchiveVerificationFailed),
    );
    verify_archive_compaction(
        backend,
        &reopened,
        &surface,
        &objects,
        cursor,
        end,
        (tenant, scope),
    )
    .await?;
    assert_eq!(
        reopened
            .read_archived_prefix(end, &surface, &physical_objects)
            .await?,
        prepared.batch().events
    );
    verify_archive_gap(backend, authority).await?;
    Ok(())
}

async fn verify_archive_publication(
    feed: &PostgresFeedStore,
    cursor: ConsumerCursor,
    surface: &ConsumerStorageSurface,
    limits: BatchLimits,
    objects: &Objects,
) -> TestResult<ConsumerCursor> {
    let archive = feed
        .prepare_archive(cursor, surface, limits)
        .await?
        .ok_or("archive missing")?;
    let batch = archive.batch();
    assert_eq!(batch.events.len(), 2);
    let proof = archive.publish(objects).await?;
    archive.publish(objects).await?;
    let proposed = ConsumerCursor {
        sequence: batch.through(),
        ..cursor
    };
    assert_eq!(
        feed.read_archived_prefix(proposed, surface, objects).await,
        Err(FeedError::MissingRecoveryBoundary),
    );
    assert_eq!(feed.cursor(cursor.consumer_id).await?, Some(cursor));
    let lease = feed
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let stale = ConsumerLease {
        worker_id: ConsumerWorkerId::new(),
        ..lease
    };
    assert_eq!(
        feed.archive_next_prefix(cursor, &stale, surface, limits, objects)
            .await,
        Err(FeedError::StaleWorker)
    );
    let end = feed
        .archive_next_prefix(cursor, &lease, surface, limits, objects)
        .await?
        .ok_or("archive pass did not checkpoint")?;
    assert_eq!(end, proposed);
    assert_eq!(
        feed.archive_next_prefix(end, &lease, surface, limits, objects)
            .await?,
        None
    );
    assert_eq!(feed.cursor(cursor.consumer_id).await?, Some(end));
    assert_eq!(
        feed.read_archived_prefix(end, surface, objects).await?,
        batch.events
    );
    assert!(matches!(
        feed.checkpoint_archive(ack(cursor, batch, &lease), batch, &lease, &proof)
            .await,
        Err(FeedError::CheckpointConflict)
    ));
    Ok(end)
}

async fn verify_archive_gap(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let feed = PostgresFeedStore::new(backend.pool().clone(), authority);
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    let mut spec = registration(tenant)?;
    spec.filter.operation_kinds.clear();
    spec.bootstrap = ConsumerBootstrapMode::CurrentOnly;
    spec.authorization.can_skip_history = true;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    let start = feed.register(&spec, tenant, scope).await?;
    assert_eq!(start.sequence, Sequence(1));
    let surface = ConsumerStorageSurface {
        consumer_id: start.consumer_id,
        contains_governed_tenant_data: true,
        governance_registered: true,
        residency_policy_id: Some("test-region-policy".to_owned()),
        region: None,
    };
    feed.require_archive_for_compaction(start.consumer_id, &surface)
        .await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let archive = feed
        .prepare_archive(start, &surface, spec.batch)
        .await?
        .ok_or("archive missing")?;
    let objects = Objects::default();
    let proof = archive.publish(&objects).await?;
    let lease = feed
        .claim(start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = archive.batch();
    let end = feed
        .checkpoint_archive(ack(start, batch, &lease), batch, &lease, &proof)
        .await?;
    assert!(
        feed.compact_archived_journal(end, &surface, &objects)
            .await
            .is_err()
    );
    assert_eq!(
        backend.minimum_retained_cursor(tenant, scope).await?,
        Sequence(0)
    );
    Ok(())
}

struct ArchiveClassifier(Vec<aequora_authority::governance::DataSubjectRef>);
impl aequora_store_postgres::feed_store::ArchiveSubjectClassifier for ArchiveClassifier {
    fn classify(
        &self,
        tenant: TenantId,
        _: SyncScopeId,
        events: &[aequora_protocol::feed::ChangeFeedEvent],
    ) -> Result<Vec<aequora_authority::governance::DataSubjectRef>, FeedError> {
        assert_ne!(events, []);
        assert!(events.iter().all(|event| event.tenant_id == tenant));
        Ok(self.0.clone())
    }
}

async fn verify_archived_subject_coverage(
    feed: &PostgresFeedStore,
    end: ConsumerCursor,
    surface: &ConsumerStorageSurface,
    objects: &Objects,
) -> TestResult {
    assert_eq!(
        feed.read_archived_subject_coverage(end, surface, objects)
            .await?,
        None
    );
    let classifier = ArchiveClassifier(vec![
        aequora_authority::governance::DataSubjectRef::Principal(ActorId::new()),
    ]);
    let coverage = feed
        .publish_archived_subject_coverage(end, surface, objects, &classifier)
        .await?;
    assert_eq!(coverage.subjects, classifier.0);
    assert_eq!(
        feed.publish_archived_subject_coverage(end, surface, objects, &classifier)
            .await?,
        coverage
    );
    assert!(
        feed.publish_archived_subject_coverage(end, surface, objects, &ArchiveClassifier(vec![]))
            .await
            .is_err()
    );
    assert_eq!(
        feed.read_archived_subject_coverage(end, surface, objects)
            .await?,
        Some(coverage)
    );
    {
        let mut object = objects.0.lock().map_err(|_| "test object lock")?;
        object.first_mut().ok_or("test object missing")?.1[0] ^= 1;
    }
    assert_eq!(
        feed.read_archived_subject_coverage(end, surface, objects)
            .await,
        Err(FeedError::ArchiveVerificationFailed)
    );
    {
        let mut object = objects.0.lock().map_err(|_| "test object lock")?;
        object.first_mut().ok_or("test object missing")?.1[0] ^= 1;
    }
    assert_eq!(feed.cursor(end.consumer_id).await?, Some(end));
    Ok(())
}

async fn verify_archive_compaction(
    backend: &SqlxPostgresBackend,
    feed: &PostgresFeedStore,
    surface: &ConsumerStorageSurface,
    objects: &Objects,
    start: ConsumerCursor,
    end: ConsumerCursor,
    location: (TenantId, SyncScopeId),
) -> TestResult {
    let (tenant, scope) = location;
    let mut replay_spec = registration(tenant)?;
    replay_spec.batch.max_events = 1;
    let replay_start = feed.register(&replay_spec, tenant, scope).await?;
    let wrong_scope = feed
        .register(&registration(tenant)?, tenant, SyncScopeId::new())
        .await?;
    verify_bounded_compaction(backend, feed, surface, objects, end, location).await?;
    verify_archived_subject_coverage(feed, end, surface, objects).await?;
    assert_eq!(
        feed.read_next_archived_prefix(start, surface, objects)
            .await?,
        Some((end, feed.read_archived_prefix(end, surface, objects).await?))
    );
    let wrong = ConsumerCursor {
        sequence: Sequence(1),
        ..start
    };
    assert_eq!(
        feed.read_next_archived_prefix(wrong, surface, objects)
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        feed.read_next_archived_prefix(end, surface, objects)
            .await?,
        None
    );
    let wrong_lease = feed
        .claim(wrong_scope.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    assert_eq!(
        feed.replay_archived_prefix(
            end,
            wrong_scope,
            &wrong_lease,
            surface,
            objects,
            &Projection { fail: false }
        )
        .await,
        Err(FeedError::ReplayDenied)
    );
    verify_archive_replay(feed, end, replay_start, &replay_spec, surface, objects).await?;
    Ok(())
}

async fn verify_bounded_compaction(
    backend: &SqlxPostgresBackend,
    feed: &PostgresFeedStore,
    surface: &ConsumerStorageSurface,
    objects: &Objects,
    end: ConsumerCursor,
    location: (TenantId, SyncScopeId),
) -> TestResult {
    let (tenant, scope) = location;
    {
        let mut object = objects.0.lock().map_err(|_| "test object lock")?;
        object.first_mut().ok_or("test object missing")?.1[0] ^= 1;
    }
    assert_eq!(
        feed.read_archived_prefix(end, surface, objects).await,
        Err(FeedError::ArchiveVerificationFailed)
    );
    assert_eq!(feed.cursor(end.consumer_id).await?, Some(end));
    assert_eq!(
        feed.compact_next_archived_prefix(end.consumer_id, end.sequence, surface, objects)
            .await,
        Err(FeedError::ArchiveVerificationFailed)
    );
    {
        let mut object = objects.0.lock().map_err(|_| "test object lock")?;
        object.first_mut().ok_or("test object missing")?.1[0] ^= 1;
    }
    assert_eq!(
        backend.minimum_retained_cursor(tenant, scope).await?,
        Sequence(0)
    );
    assert_eq!(
        feed.compact_next_archived_prefix(end.consumer_id, Sequence(1), surface, objects)
            .await?,
        Some(1)
    );
    assert_eq!(
        backend.minimum_retained_cursor(tenant, scope).await?,
        Sequence(1)
    );
    assert_eq!(
        feed.compact_next_archived_prefix(end.consumer_id, end.sequence, surface, objects)
            .await?,
        Some(1)
    );
    assert_eq!(
        backend.minimum_retained_cursor(tenant, scope).await?,
        end.sequence
    );
    assert_eq!(
        feed.compact_next_archived_prefix(end.consumer_id, end.sequence, surface, objects)
            .await?,
        None
    );
    assert_eq!(
        feed.compact_archived_journal(end, surface, objects).await?,
        0
    );
    let ordered = feed
        .read_ordered_archived_prefix(end, surface, objects)
        .await?;
    let archived = feed.read_archived_prefix(end, surface, objects).await?;
    assert_eq!(
        ordered
            .iter()
            .map(|entry| entry.event.clone())
            .collect::<Vec<_>>(),
        archived
    );
    assert!(
        ordered
            .iter()
            .all(|entry| entry.scope == scope && entry.position > Sequence(0))
    );
    Ok(())
}

async fn verify_archive_replay(
    feed: &PostgresFeedStore,
    end: ConsumerCursor,
    start: ConsumerCursor,
    registration: &ConsumerRegistration,
    surface: &ConsumerStorageSurface,
    objects: &Objects,
) -> TestResult {
    let lease = feed
        .claim(start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let incomplete = Projection { fail: true };
    let complete = Projection { fail: false };
    let missing_surface = ConsumerStorageSurface {
        consumer_id: start.consumer_id,
        ..surface.clone()
    };
    assert_eq!(
        feed.replay_next_archived_prefix(
            start.consumer_id,
            start,
            &lease,
            &missing_surface,
            objects,
            &complete,
        )
        .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(feed.cursor(start.consumer_id).await?, Some(start));
    // The first archived event is excluded by the target's operation-kind filter.
    let middle = feed
        .replay_archived_prefix(end, start, &lease, surface, objects, &incomplete)
        .await?;
    assert_eq!(middle.sequence, Sequence(1));
    let stale = ConsumerLease {
        worker_id: ConsumerWorkerId::new(),
        ..lease
    };
    assert_eq!(
        feed.replay_archived_prefix(end, middle, &stale, surface, objects, &complete)
            .await,
        Err(FeedError::StaleWorker)
    );
    assert_eq!(
        feed.replay_archived_prefix(end, middle, &lease, surface, objects, &incomplete)
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(feed.cursor(start.consumer_id).await?, Some(middle));
    let installed = feed
        .replay_next_archived_prefix(end.consumer_id, middle, &lease, surface, objects, &complete)
        .await?
        .ok_or("archive receipt not discovered")?;
    assert_eq!(installed.sequence, end.sequence);
    assert_eq!(feed.cursor(start.consumer_id).await?, Some(installed));
    assert_eq!(
        feed.replay_archived_prefix(end, middle, &lease, surface, objects, &complete)
            .await,
        Err(FeedError::CheckpointConflict)
    );
    let hot = feed
        .scan(registration, installed, registration.batch)
        .await?;
    assert_eq!(hot.through(), installed.sequence);
    assert_eq!(hot.events, Vec::new());
    assert_eq!(
        feed.replay_next_archived_prefix(
            end.consumer_id,
            installed,
            &lease,
            surface,
            objects,
            &complete
        )
        .await?,
        None
    );
    Ok(())
}

struct OrderedReplay {
    consumer: ConsumerId,
    expected: Vec<EventId>,
    fail: bool,
}

#[async_trait::async_trait]
impl aequora_store_postgres::feed_store::PostgresOrderedScopeProjection for OrderedReplay {
    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[aequora_store_postgres::feed_store::OrderedScopeEvent],
    ) -> Result<(), FeedError> {
        assert_eq!(
            events
                .iter()
                .map(|entry| entry.event.event_id)
                .collect::<Vec<_>>(),
            self.expected
        );
        for entry in events {
            sqlx::query("INSERT INTO feed_test_projection(consumer_id,event_id) VALUES ($1,$2)")
                .bind(self.consumer.as_uuid())
                .bind(entry.event.event_id.as_uuid())
                .execute(&mut **tx)
                .await
                .map_err(|_| FeedError::EffectNotDurable)?;
        }
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }
}

pub(super) async fn verify_ordered_archive_merge(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let scopes = [SyncScopeId::new(), SyncScopeId::new(), SyncScopeId::new()];
    let mut spec = registration(tenant)?;
    spec.retention = ConsumerRetentionPolicy::BestEffort;
    spec.bootstrap = ConsumerBootstrapMode::CurrentOnly;
    spec.authorization.can_skip_history = true;
    spec.batch.max_events = 3;
    let start = store
        .register_ordered_scopes(&spec, tenant, &scopes)
        .await?;
    let mut broker_spec = spec.clone();
    broker_spec.consumer_id = ConsumerId::new();
    broker_spec.delivery_mode = DeliveryMode::BrokerPublication;
    broker_spec.visibility = FeedVisibility::TenantIntegration;
    broker_spec
        .authorization
        .allowed_visibility
        .insert(broker_spec.visibility);
    assert_eq!(
        store
            .register_ordered_broker_scopes(&broker_spec, tenant, &scopes, None, "ordered-test")
            .await?,
        start,
    );
    let mut ids = Vec::new();
    for scope in scopes.into_iter().cycle().take(6) {
        let entry = commit(authority, tenant, scope, 2)?;
        ids.push(entry.event_id);
        backend.commit_operation(entry).await?;
    }
    let objects = Objects::default();
    let sources = [
        (
            scopes[0],
            archive_ordered_scope(backend, &store, authority, tenant, scopes[0], &objects).await?,
        ),
        (
            scopes[1],
            archive_ordered_scope(backend, &store, authority, tenant, scopes[1], &objects).await?,
        ),
    ];
    let lookup = |sources, max_bytes| aequora_store_postgres::feed_store::OrderedArchiveLookup {
        sources,
        objects: &objects,
        max_bytes,
    };
    let budget = 18 * 1024 * 1024;
    let mut projection = OrderedReplay {
        consumer: spec.consumer_id,
        expected: ids[..3].to_vec(),
        fail: true,
    };
    verify_lookup_failures(&store, tenant, start, &sources, &objects, &projection).await?;
    assert_eq!(projected(backend, spec.consumer_id).await?, 0);
    projection.fail = false;
    let first = store
        .project_ordered_scopes_from_archives(
            tenant,
            spec.consumer_id,
            start,
            lookup(&sources, budget),
            &projection,
        )
        .await?;
    assert_eq!(first, Sequence(start.0 + 3));
    projection.expected = ids[3..].to_vec();
    let second = store
        .project_ordered_scopes_from_archives(
            tenant,
            spec.consumer_id,
            first,
            lookup(&sources, budget),
            &projection,
        )
        .await?;
    assert_eq!(second, Sequence(start.0 + 6));
    let live = commit(authority, tenant, scopes[2], 2)?;
    backend.commit_operation(live.clone()).await?;
    projection.expected = vec![live.event_id];
    assert_eq!(
        store
            .project_ordered_scopes(tenant, spec.consumer_id, second, &projection)
            .await?,
        Sequence(start.0 + 7)
    );
    assert_eq!(projected(backend, spec.consumer_id).await?, 7);
    verify_ordered_broker(
        &store,
        tenant,
        broker_spec.consumer_id,
        lookup(&sources, budget),
        &ids,
        (backend.pool(), authority),
    )
    .await?;
    Ok(())
}

#[derive(Default)]
struct OrderedBroker(Mutex<Vec<(Sequence, EventId)>>);

#[async_trait::async_trait]
impl BrokerAdapter for OrderedBroker {
    async fn publish(
        &self,
        manifest: &FeedBatchManifest,
        events: &[IntegrationEvent],
    ) -> Result<BrokerReceipt, FeedError> {
        assert_eq!(events.len(), 1);
        assert_eq!(manifest.start_sequence, manifest.end_sequence);
        let mut sends = self.0.lock().map_err(|_| FeedError::EffectNotDurable)?;
        sends.push((manifest.end_sequence, events[0].event_id));
        if sends.len() == 1 {
            // The broker accepted the message before the caller lost the response.
            return Err(FeedError::EffectNotDurable);
        }
        Ok(ordered_receipt(manifest.end_sequence, events[0].event_id))
    }
}

fn ordered_receipt(position: Sequence, event: EventId) -> BrokerReceipt {
    BrokerReceipt {
        publication_id: format!("ordered-{}", position.0),
        accepted_event_ids: [event].into(),
        durable: true,
    }
}

async fn verify_ordered_broker(
    store: &PostgresFeedStore,
    tenant: TenantId,
    consumer: ConsumerId,
    lookup: OrderedArchiveLookup<'_>,
    ids: &[EventId],
    database: (&sqlx::PgPool, AuthorityCommitContext),
) -> TestResult {
    let start = store
        .ordered_scope_position(tenant, consumer)
        .await?
        .ok_or("missing broker cursor")?;
    let destination = "ordered-test";
    let map = |entry: &OrderedScopeEvent| {
        Ok(IntegrationEvent {
            kind: "change".to_owned(),
            schema_version: 1,
            visibility: FeedVisibility::TenantIntegration,
            tenant_id: tenant,
            event_id: entry.event.event_id,
            minimized_payload: vec![42],
        })
    };
    let archive = || OrderedArchiveLookup {
        sources: lookup.sources,
        objects: lookup.objects,
        max_bytes: lookup.max_bytes,
    };
    let fail_second = |entry: &OrderedScopeEvent| {
        if entry.event.event_id == ids[1] {
            Err(FeedError::EffectNotDurable)
        } else {
            map(entry)
        }
    };
    assert_eq!(
        store
            .checkpoint_ordered_broker_outbox(
                tenant,
                consumer,
                start,
                Some(archive()),
                &fail_second
            )
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(
        store.ordered_scope_position(tenant, consumer).await?,
        Some(start)
    );
    assert_eq!(
        store
            .pending_ordered_broker_outbox(tenant, consumer, destination)
            .await?,
        None
    );
    let projection = OrderedReplay {
        consumer,
        expected: Vec::new(),
        fail: false,
    };
    assert_eq!(
        store
            .project_ordered_scopes_from_archives(tenant, consumer, start, archive(), &projection)
            .await,
        Err(FeedError::VisibilityDenied)
    );
    let through = store
        .checkpoint_ordered_broker_outbox(tenant, consumer, start, Some(archive()), &map)
        .await?;
    assert_eq!(through, Sequence(start.0 + 3));
    verify_ordered_dispatch(store, tenant, consumer, start, through, ids).await?;
    store
        .checkpoint_ordered_broker_outbox(tenant, consumer, through, Some(archive()), &map)
        .await?;
    verify_ordered_retry(store, tenant, consumer, database).await
}

async fn verify_ordered_dispatch(
    store: &PostgresFeedStore,
    tenant: TenantId,
    consumer: ConsumerId,
    start: Sequence,
    through: Sequence,
    ids: &[EventId],
) -> TestResult {
    let destination = "ordered-test";
    let broker = OrderedBroker::default();
    assert_eq!(
        store
            .publish_next_ordered_broker_outbox(tenant, consumer, "wrong", &broker)
            .await,
        Err(FeedError::VisibilityDenied)
    );
    assert_eq!(
        store
            .publish_next_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(
        store
            .publish_next_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    let pending = store
        .pending_ordered_broker_outbox(tenant, consumer, destination)
        .await?
        .ok_or("missing attempted publication")?;
    assert!(pending.attempting);
    assert_eq!(pending.event_ids, vec![ids[0]]);
    let receipt = ordered_receipt(pending.cursor.sequence, ids[0]);
    assert_eq!(
        store
            .confirm_ordered_broker_outbox(
                tenant,
                pending.cursor,
                destination,
                ordered_receipt(pending.cursor.sequence, ids[1])
            )
            .await,
        Err(FeedError::BrokerPublicationNotDurable),
    );
    for _ in 0..2 {
        store
            .confirm_ordered_broker_outbox(tenant, pending.cursor, destination, receipt.clone())
            .await?;
    }
    for position in start.0 + 2..=through.0 {
        let published = store
            .publish_next_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await?
            .ok_or("missing publication")?;
        assert_eq!(published.sequence, Sequence(position));
    }
    assert_eq!(
        store
            .publish_next_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await?,
        None
    );
    let delivered = broker.0.into_inner().map_err(|_| "broker lock poisoned")?;
    assert_eq!(
        delivered,
        (start.0 + 1..=through.0)
            .map(Sequence)
            .zip(ids[..3].iter().copied())
            .collect::<Vec<_>>()
    );
    Ok(())
}

async fn verify_ordered_retry(
    store: &PostgresFeedStore,
    tenant: TenantId,
    consumer: ConsumerId,
    (pool, authority): (&sqlx::PgPool, AuthorityCommitContext),
) -> TestResult {
    use super::feed_broker_cases::retry_cases::{FencedBroker, approve_retry};
    use aequora_authority::admin::AdminOperationId;
    use aequora_protocol::feed::FencedBrokerAdapter;
    use aequora_store_postgres::feed_store::BrokerRetryReview;

    let destination = "ordered-test";
    let broker = FencedBroker::default();
    assert_eq!(
        store
            .run_fenced_ordered_broker_worker(
                tenant,
                consumer,
                destination,
                &broker,
                || std::future::ready(true),
                |_| panic!("unexpected publication")
            )
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let first = store
        .pending_fenced_ordered_broker_attempt(tenant, consumer, destination)
        .await?
        .ok_or("missing attempt")?;
    let review = BrokerRetryReview {
        tenant,
        proof: broker.fence_non_delivery(&first).await?,
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    assert_eq!(
        store.authorize_fenced_ordered_broker_retry(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    approve_retry(pool.clone(), authority, review.clone(), true).await?;
    assert_eq!(
        store
            .publish_next_ordered_broker_outbox(
                tenant,
                consumer,
                destination,
                &OrderedBroker::default()
            )
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    assert_eq!(
        store
            .publish_next_fenced_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await,
        Err(FeedError::StoreUnavailable)
    );
    let second = store
        .pending_fenced_ordered_broker_attempt(tenant, consumer, destination)
        .await?
        .ok_or("missing replacement")?;
    assert_ne!(second.id, first.id);
    assert_eq!(second.manifest, first.manifest);
    store.authorize_fenced_ordered_broker_retry(&review).await?;
    assert_eq!(
        store
            .publish_next_fenced_ordered_broker_outbox(tenant, consumer, destination, &broker)
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    let pending = store
        .pending_ordered_broker_outbox(tenant, consumer, destination)
        .await?
        .ok_or("missing head")?;
    let receipt = ordered_receipt(first.boundary.sequence, pending.event_ids[0]);
    assert_eq!(
        store
            .confirm_fenced_ordered_broker_outbox(tenant, &first, receipt.clone())
            .await,
        Err(FeedError::BrokerPublicationNotDurable)
    );
    store
        .confirm_fenced_ordered_broker_outbox(tenant, &second, receipt)
        .await?;
    let next = store
        .pending_ordered_broker_outbox(tenant, consumer, destination)
        .await?
        .ok_or("missing successor")?;
    assert!(next.cursor.sequence > first.boundary.sequence);
    Ok(())
}

async fn verify_lookup_failures(
    store: &PostgresFeedStore,
    tenant: TenantId,
    start: Sequence,
    sources: &[(SyncScopeId, ConsumerStorageSurface)],
    objects: &Objects,
    projection: &OrderedReplay,
) -> TestResult {
    let lookup = |sources, max_bytes| aequora_store_postgres::feed_store::OrderedArchiveLookup {
        sources,
        objects,
        max_bytes,
    };
    let budget = 18 * 1024 * 1024;
    assert_eq!(
        store
            .project_ordered_scopes_from_archives(
                tenant,
                projection.consumer,
                start,
                lookup(&sources[..1], budget),
                projection
            )
            .await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        store
            .project_ordered_scopes_from_archives(
                tenant,
                projection.consumer,
                start,
                lookup(sources, budget),
                projection
            )
            .await,
        Err(FeedError::EffectNotDurable)
    );
    assert_eq!(
        store
            .ordered_scope_position(tenant, projection.consumer)
            .await?,
        Some(start)
    );
    assert_eq!(
        store
            .project_ordered_scopes_from_archives(
                tenant,
                projection.consumer,
                start,
                lookup(sources, 0),
                projection
            )
            .await,
        Err(FeedError::LimitExceeded("ordered archive lookup bytes"))
    );
    Ok(())
}

pub(super) struct RolloverArchive {
    start: ConsumerCursor,
    limits: BatchLimits,
    pub(super) surface: ConsumerStorageSurface,
    pub(super) objects: Objects,
}

impl RolloverArchive {
    pub(super) async fn start(
        store: &PostgresFeedStore,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> TestResult<Self> {
        let mut spec = registration(tenant)?;
        spec.filter.operation_kinds.clear();
        spec.epoch_recovery = ConsumerEpochRecoveryPolicy::ContinueIfMapped;
        let start = store.register(&spec, tenant, scope).await?;
        let surface = ConsumerStorageSurface {
            consumer_id: start.consumer_id,
            contains_governed_tenant_data: true,
            governance_registered: true,
            residency_policy_id: Some("rollover-test-region".into()),
            region: None,
        };
        store
            .require_archive_for_compaction(start.consumer_id, &surface)
            .await?;
        store.attest_feed_epoch_boundary(start).await?;
        Ok(Self {
            start,
            limits: spec.batch,
            surface,
            objects: Objects::default(),
        })
    }

    pub(super) async fn continue_epoch(&mut self, store: &PostgresFeedStore) -> TestResult {
        self.start = store.continue_feed_epoch(self.start).await?;
        Ok(())
    }

    pub(super) async fn compact(
        &mut self,
        backend: &SqlxPostgresBackend,
        store: &PostgresFeedStore,
        authority: AuthorityCommitContext,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> TestResult<aequora_store_postgres::feed_store::VerifiedOrderedArchive> {
        backend
            .create_snapshot_in_timeline(
                tenant,
                scope,
                &[],
                authority.authority_id,
                authority.epoch,
            )
            .await?;
        let lease = store
            .claim(self.start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
            .await?;
        let end = store
            .archive_next_prefix(
                self.start,
                &lease,
                &self.surface,
                self.limits,
                &self.objects,
            )
            .await?
            .ok_or("missing rollover archive")?;
        assert_eq!(
            store
                .compact_archived_journal(end, &self.surface, &self.objects)
                .await?,
            1
        );
        self.start = end;
        Ok(store
            .verify_ordered_archive(end, &self.surface, &self.objects)
            .await?)
    }
}

async fn archive_ordered_scope(
    backend: &SqlxPostgresBackend,
    store: &PostgresFeedStore,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
    objects: &Objects,
) -> TestResult<ConsumerStorageSurface> {
    let mut spec = registration(tenant)?;
    spec.filter.operation_kinds.clear();
    let start = store.register(&spec, tenant, scope).await?;
    let surface = ConsumerStorageSurface {
        consumer_id: start.consumer_id,
        contains_governed_tenant_data: true,
        governance_registered: true,
        residency_policy_id: Some("ordered-test-region".into()),
        region: None,
    };
    store
        .require_archive_for_compaction(start.consumer_id, &surface)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let end = verify_archive_publication(store, start, &surface, spec.batch, objects).await?;
    assert_eq!(
        store
            .compact_archived_journal(end, &surface, objects)
            .await?,
        2
    );
    Ok(surface)
}
