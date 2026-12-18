use super::*;
use aequora_adapter_sdk::{
    AdapterError, AdapterErrorKind, Digest, ObjectStore, object::ObjectMetadata,
};
use aequora_protocol::feed::ConsumerStorageSurface;
use std::sync::Mutex;

#[derive(Default)]
struct Objects(Mutex<Option<StoredObject>>);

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
        if object.is_some() {
            return Err(AdapterError::new(
                AdapterErrorKind::Conflict,
                "test object already present",
            ));
        }
        *object = Some((key.to_owned(), bytes.to_vec(), digest));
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
            .as_ref()
            .filter(|(stored, _, _)| stored == key)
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
            .as_ref()
            .filter(|(stored, _, _)| stored == key)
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
        object.as_mut().ok_or("test object missing")?.1[0] ^= 1;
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
        object.as_mut().ok_or("test object missing")?.1[0] ^= 1;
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
