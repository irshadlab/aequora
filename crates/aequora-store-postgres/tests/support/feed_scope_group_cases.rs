use super::*;
use aequora_store_postgres::feed_store::{PostgresFeedScopeCursor, PostgresFeedScopeMember};

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let mut template = registration(tenant)?;
    template.batch.max_concurrency = 2;
    let members = [
        PostgresFeedScopeMember {
            scope_id: SyncScopeId::new(),
            consumer_id: template.consumer_id,
        },
        PostgresFeedScopeMember {
            scope_id: SyncScopeId::new(),
            consumer_id: ConsumerId::new(),
        },
    ];
    assert_eq!(
        store
            .register_scope_group(&template, tenant, &members)
            .await,
        Err(FeedError::OrderingViolation)
    );
    template.ordering = ConsumerOrderingPolicy::Unordered;
    assert_eq!(
        store
            .register_scope_group(&template, tenant, &[members[0]; 2])
            .await,
        Err(FeedError::InvalidPartitioning)
    );
    verify_rollback(&store, tenant, &template, members).await?;
    let created = store
        .register_scope_group(&template, tenant, &members)
        .await?;
    assert_eq!(created.len(), 2);
    assert_eq!(
        store
            .register_scope_group(&template, tenant, &members)
            .await,
        Err(FeedError::ConsumerIdentityReused)
    );
    assert_eq!(
        store
            .scope_group_cursors(TenantId::new(), template.group_id)
            .await?,
        None
    );

    let first = commit(authority, tenant, members[0].scope_id, 2)?;
    let second = commit(authority, tenant, members[1].scope_id, 2)?;
    backend.commit_operation(first.clone()).await?;
    backend.commit_operation(second.clone()).await?;
    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    assert_eq!(
        reopened
            .scope_group_cursors(tenant, template.group_id)
            .await?,
        Some(created)
    );
    advance(&reopened, &template, first.event_id).await?;
    let observed = reopened
        .scope_group_cursors(tenant, template.group_id)
        .await?
        .ok_or("missing scope group")?;
    assert_boundary(&observed, members[0], Sequence(1))?;
    assert_boundary(&observed, members[1], Sequence(0))?;
    let mut second_registration = template;
    second_registration.consumer_id = members[1].consumer_id;
    advance(&reopened, &second_registration, second.event_id).await
}

async fn verify_rollback(
    store: &PostgresFeedStore,
    tenant: TenantId,
    template: &ConsumerRegistration,
    mut members: [PostgresFeedScopeMember; 2],
) -> TestResult {
    // Ensure the occupied ID is encountered after the other member was inserted.
    members.sort_unstable_by_key(|member| member.scope_id);
    let mut failed = template.clone();
    failed.consumer_id = members[0].consumer_id;
    let mut occupied = template.clone();
    occupied.consumer_id = ConsumerId::new();
    store
        .register(&occupied, tenant, SyncScopeId::new())
        .await?;
    members[1].consumer_id = occupied.consumer_id;
    assert_eq!(
        store.register_scope_group(&failed, tenant, &members).await,
        Err(FeedError::ConsumerIdentityReused)
    );
    assert_eq!(
        store.scope_group_cursors(tenant, template.group_id).await?,
        None
    );
    assert_eq!(store.cursor(failed.consumer_id).await?, None);
    Ok(())
}

async fn advance(
    store: &PostgresFeedStore,
    registration: &ConsumerRegistration,
    event: EventId,
) -> TestResult {
    let consumer = registration.consumer_id;
    let cursor = store
        .cursor(consumer)
        .await?
        .ok_or("missing scope cursor")?;
    let lease = store
        .claim(consumer, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = store.scan(registration, cursor, registration.batch).await?;
    assert_eq!(batch.events.len(), 1);
    assert_eq!(batch.events[0].event_id, event);
    let checkpoint = store
        .checkpoint_with(
            ack(cursor, &batch, &lease),
            &batch,
            &lease,
            &Projection { fail: false },
        )
        .await?;
    assert_eq!(checkpoint.sequence, Sequence(1));
    Ok(())
}

fn assert_boundary(
    observed: &[PostgresFeedScopeCursor],
    member: PostgresFeedScopeMember,
    sequence: Sequence,
) -> TestResult {
    let scope = observed
        .iter()
        .find(|row| row.scope_id == member.scope_id)
        .ok_or("missing scope binding")?;
    assert_eq!(scope.cursor.consumer_id, member.consumer_id);
    assert_eq!(scope.cursor.sequence, sequence);
    Ok(())
}
