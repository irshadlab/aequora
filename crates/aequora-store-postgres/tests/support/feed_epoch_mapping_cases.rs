use super::*;

struct MappingCase {
    registration: ConsumerRegistration,
    cursor: ConsumerCursor,
    lease: ConsumerLease,
    tenant: TenantId,
    scope: SyncScopeId,
}

pub(super) struct MappingCases {
    matching: MappingCase,
    changed: MappingCase,
    old_tail: MappingCase,
    unattested: MappingCase,
}

pub(super) async fn stage(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult<MappingCases> {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    let matching = prepare(backend, authority, &store).await?;
    let changed = prepare(backend, authority, &store).await?;
    let old_tail = prepare(backend, authority, &store).await?;
    let unattested = prepare(backend, authority, &store).await?;
    for case in [&matching, &changed, &old_tail] {
        store.attest_feed_epoch_boundary(case.cursor).await?;
    }
    backend
        .commit_operation(commit(authority, old_tail.tenant, old_tail.scope, 2)?)
        .await?;
    Ok(MappingCases {
        matching,
        changed,
        old_tail,
        unattested,
    })
}

async fn prepare(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: &PostgresFeedStore,
) -> TestResult<MappingCase> {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut registration = registration(tenant)?;
    registration.epoch_recovery = ConsumerEpochRecoveryPolicy::ContinueIfMapped;
    let start = store.register(&registration, tenant, scope).await?;
    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    let lease = store
        .claim(start.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = store.scan(&registration, start, registration.batch).await?;
    let cursor = store
        .checkpoint_with(
            ack(start, &batch, &lease),
            &batch,
            &lease,
            &Projection { fail: false },
        )
        .await?;
    assert_eq!(cursor.sequence, Sequence(1));
    Ok(MappingCase {
        registration,
        cursor,
        lease,
        tenant,
        scope,
    })
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    cases: MappingCases,
) -> TestResult {
    let store = PostgresFeedStore::new(backend.pool().clone(), authority);
    // Model a divergent restored prefix with the same sequence and event identity.
    sqlx::query(
        "UPDATE aequora_applied_operations SET operation_kind=3 WHERE tenant_id=$1 AND scope_id=$2",
    )
    .bind(cases.changed.tenant.as_uuid())
    .bind(cases.changed.scope.as_uuid())
    .execute(backend.pool())
    .await?;
    for case in [cases.changed, cases.old_tail, cases.unattested] {
        assert_eq!(
            store.continue_feed_epoch(case.cursor).await,
            Err(FeedError::MissingRecoveryBoundary)
        );
        assert_eq!(
            store
                .claim(case.cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
                .await,
            Err(FeedError::MissingRecoveryBoundary)
        );
        assert_eq!(
            store.cursor(case.cursor.consumer_id).await?,
            Some(case.cursor)
        );
    }

    let case = cases.matching;
    backend
        .commit_operation(commit(authority, case.tenant, case.scope, 2)?)
        .await?;
    let lease = store
        .claim(case.cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let mapped = store
        .cursor(case.cursor.consumer_id)
        .await?
        .ok_or("missing continuation cursor")?;
    assert_eq!(
        mapped,
        ConsumerCursor {
            authority_epoch: authority.epoch,
            ..case.cursor
        }
    );
    assert_eq!(
        store.release(&case.lease).await,
        Err(FeedError::StaleWorker)
    );
    assert_ne!(lease.fencing_token, case.lease.fencing_token);
    let batch = store
        .scan(&case.registration, mapped, case.registration.batch)
        .await?;
    let checkpoint = store
        .checkpoint_with(
            ack(mapped, &batch, &lease),
            &batch,
            &lease,
            &Projection { fail: false },
        )
        .await?;
    assert_eq!(checkpoint.sequence, Sequence(2));
    assert_eq!(store.continue_feed_epoch(case.cursor).await?, mapped);
    assert_eq!(store.cursor(mapped.consumer_id).await?, Some(checkpoint));
    Ok(())
}
