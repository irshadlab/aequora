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
    let archive = feed
        .prepare_archive(cursor, &surface, registration.batch)
        .await?
        .ok_or("archive missing")?;
    let batch = archive.batch();
    assert_eq!(batch.events.len(), 2);
    let objects = Objects::default();
    let proof = archive.publish(&objects).await?;
    archive.publish(&objects).await?;
    let proposed = ConsumerCursor {
        sequence: batch.through(),
        ..cursor
    };
    assert_eq!(
        feed.read_archived_prefix(proposed, &surface, &objects)
            .await,
        Err(FeedError::MissingRecoveryBoundary),
    );
    assert_eq!(feed.cursor(cursor.consumer_id).await?, Some(cursor));
    let lease = feed
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let request = ack(cursor, batch, &lease);
    let end = feed
        .checkpoint_archive(request, batch, &lease, &proof)
        .await?;
    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    assert_eq!(reopened.cursor(cursor.consumer_id).await?, Some(end));
    assert_eq!(
        reopened
            .read_archived_prefix(end, &surface, &objects)
            .await?,
        batch.events
    );
    assert!(matches!(
        reopened
            .checkpoint_archive(ack(cursor, batch, &lease), batch, &lease, &proof)
            .await,
        Err(FeedError::CheckpointConflict)
    ));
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
    {
        let mut object = objects.0.lock().map_err(|_| "test object lock")?;
        object.as_mut().ok_or("test object missing")?.1[0] ^= 1;
    }
    assert_eq!(
        reopened.read_archived_prefix(end, &surface, &objects).await,
        Err(FeedError::ArchiveVerificationFailed)
    );
    assert_eq!(reopened.cursor(cursor.consumer_id).await?, Some(end));
    Ok(())
}
