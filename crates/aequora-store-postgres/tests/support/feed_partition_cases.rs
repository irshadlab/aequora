use super::*;
use aequora_protocol::feed::{ConsumerPartitionId, partition_for_entity};
use aequora_store_postgres::feed_store::PostgresFeedPartition;

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut template = registration(tenant)?;
    template.batch.max_concurrency = 2;
    template.filter.operation_kinds.clear();
    let members = [
        PostgresFeedPartition {
            partition_id: ConsumerPartitionId::new(),
            consumer_id: template.consumer_id,
        },
        PostgresFeedPartition {
            partition_id: ConsumerPartitionId::new(),
            consumer_id: ConsumerId::new(),
        },
    ];
    assert_eq!(
        store
            .register_partitioned(&template, tenant, scope, &members)
            .await,
        Err(FeedError::OrderingViolation)
    );
    template.ordering = ConsumerOrderingPolicy::PerEntity;
    assert_eq!(
        store
            .register_partitioned(&template, tenant, scope, &[members[0]; 2])
            .await,
        Err(FeedError::InvalidPartitioning)
    );
    verify_registration_rollback(&store, &template, tenant, scope, members).await?;
    let registered = store
        .register_partitioned(&template, tenant, scope, &members)
        .await?;
    assert_eq!(registered.len(), 2);
    assert_eq!(
        store
            .register_partitioned(&template, tenant, scope, &members)
            .await,
        Err(FeedError::ConsumerIdentityReused)
    );

    let partitions = members.map(|member| member.partition_id);
    let first = routed_operation(authority, tenant, scope, &template, &partitions, 0)?;
    let second = routed_operation(authority, tenant, scope, &template, &partitions, 1)?;
    let mut revision = commit(authority, tenant, scope, 2)?;
    revision.entity = first.entity;
    revision.expected_version = Some(EntityVersion::INITIAL);
    revision.next_version = EntityVersion::new(2)?;
    for operation in [first.clone(), second.clone(), revision.clone()] {
        backend.commit_operation(operation).await?;
    }
    backend
        .commit_operation(commit(authority, tenant, SyncScopeId::new(), 2)?)
        .await?;

    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    assert_eq!(
        reopened.partition_cursor(members[0].consumer_id).await?,
        Some(registered[0])
    );
    let mut second_registration = template.clone();
    second_registration.consumer_id = members[1].consumer_id;
    let left = read(&reopened, &template).await?;
    let right = read(&reopened, &second_registration).await?;
    assert_eq!(
        left.batch
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        vec![first.event_id, revision.event_id]
    );
    assert_eq!(
        right
            .batch
            .events
            .iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>(),
        vec![second.event_id]
    );
    assert_eq!(left.batch.through(), Sequence(3));
    assert_eq!(right.batch.through(), Sequence(3));
    verify_isolation(&reopened, left, right).await?;
    snapshot_cases::verify(
        backend,
        authority,
        tenant,
        scope,
        template.consumer_id,
        revision.entity,
    )
    .await
}

#[path = "feed_partition_snapshot_cases.rs"]
mod snapshot_cases;

async fn verify_registration_rollback(
    store: &PostgresFeedStore,
    template: &ConsumerRegistration,
    tenant: TenantId,
    scope: SyncScopeId,
    mut members: [PostgresFeedPartition; 2],
) -> TestResult {
    let mut occupied = template.clone();
    occupied.consumer_id = ConsumerId::new();
    store
        .register(&occupied, tenant, SyncScopeId::new())
        .await?;
    members[1].consumer_id = occupied.consumer_id;
    assert_eq!(
        store
            .register_partitioned(template, tenant, scope, &members)
            .await,
        Err(FeedError::ConsumerIdentityReused)
    );
    assert_eq!(store.cursor(template.consumer_id).await?, None);
    Ok(())
}

fn routed_operation(
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
    template: &ConsumerRegistration,
    partitions: &[ConsumerPartitionId; 2],
    index: usize,
) -> TestResult<CommitOperation> {
    let mut operation = commit(authority, tenant, scope, 2)?;
    for candidate in 1..=64 {
        operation.entity.entity_id = EntityId::from_uuid(uuid::Uuid::from_u128(candidate));
        if partition_for_entity(template, tenant, operation.entity, partitions)?
            == partitions[index]
        {
            return Ok(operation);
        }
    }
    Err("missing entity for test partition".into())
}

struct Pending {
    cursor: ConsumerCursor,
    lease: ConsumerLease,
    batch: FeedBatch,
}

async fn read(
    store: &PostgresFeedStore,
    registration: &ConsumerRegistration,
) -> TestResult<Pending> {
    let consumer = registration.consumer_id;
    let cursor = store
        .cursor(consumer)
        .await?
        .ok_or("missing partition cursor")?;
    let lease = store
        .claim(consumer, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = store.scan(registration, cursor, registration.batch).await?;
    Ok(Pending {
        cursor,
        lease,
        batch,
    })
}

async fn verify_isolation(store: &PostgresFeedStore, left: Pending, right: Pending) -> TestResult {
    let mut forged = left.batch.clone();
    forged.events.insert(1, right.batch.events[0].clone());
    forged.total_bytes += right.batch.total_bytes;
    assert_eq!(
        store
            .checkpoint_with(
                ack(left.cursor, &forged, &left.lease),
                &forged,
                &left.lease,
                &Projection { fail: false },
            )
            .await,
        Err(FeedError::CheckpointConflict)
    );
    assert_eq!(
        store.cursor(left.cursor.consumer_id).await?,
        Some(left.cursor)
    );
    let result = store
        .checkpoint_with(
            ack(left.cursor, &left.batch, &left.lease),
            &left.batch,
            &left.lease,
            &Projection { fail: false },
        )
        .await?;
    assert_eq!(result.sequence, Sequence(3));
    assert_eq!(
        store.cursor(right.cursor.consumer_id).await?,
        Some(right.cursor)
    );
    store
        .checkpoint_with(
            ack(right.cursor, &right.batch, &right.lease),
            &right.batch,
            &right.lease,
            &Projection { fail: false },
        )
        .await?;
    Ok(())
}
