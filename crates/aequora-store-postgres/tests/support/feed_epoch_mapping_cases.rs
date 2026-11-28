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
    paged_compacted: MappingCase,
    missing_anchor: MappingCase,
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
    let missing_anchor = prepare(backend, authority, &store).await?;
    let paged_compacted = prepare_large_prefix(backend, authority, &store).await?;
    // Model an existing cursor whose checkpoint predates automatic attestations.
    sqlx::query("DELETE FROM aequora_feed_epoch_boundaries WHERE consumer_id=$1")
        .bind(unattested.cursor.consumer_id.as_uuid())
        .execute(backend.pool())
        .await?;
    backend
        .commit_operation(commit(authority, old_tail.tenant, old_tail.scope, 2)?)
        .await?;
    publish_snapshot(backend, authority, &missing_anchor).await?;
    assert_eq!(
        backend
            .compact_journal(missing_anchor.tenant, missing_anchor.scope, Sequence(1))
            .await?,
        1
    );
    // Simulate a scope compacted before anchor support.
    sqlx::query("DELETE FROM aequora_feed_compacted_prefixes WHERE tenant_id=$1 AND scope_id=$2")
        .bind(missing_anchor.tenant.as_uuid())
        .bind(missing_anchor.scope.as_uuid())
        .execute(backend.pool())
        .await?;
    Ok(MappingCases {
        matching,
        changed,
        old_tail,
        unattested,
        paged_compacted,
        missing_anchor,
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
    assert_eq!(
        store
            .checkpoint_with(
                ack(start, &batch, &lease),
                &batch,
                &lease,
                &Projection { fail: true },
            )
            .await,
        Err(FeedError::EffectNotDurable)
    );
    let absent: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS (SELECT 1 FROM aequora_feed_epoch_boundaries WHERE consumer_id=$1)",
    )
    .bind(start.consumer_id.as_uuid())
    .fetch_one(backend.pool())
    .await?;
    assert!(absent);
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
    for case in [
        cases.changed,
        cases.old_tail,
        cases.unattested,
        cases.missing_anchor,
    ] {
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

    verify_continuation(backend, authority, &store, cases.matching).await?;
    verify_continuation(backend, authority, &store, cases.paged_compacted).await
}

async fn verify_continuation(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: &PostgresFeedStore,
    case: MappingCase,
) -> TestResult {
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
    assert_eq!(checkpoint.sequence, Sequence(mapped.sequence.0 + 1));
    let attested: i64 = sqlx::query_scalar(
        "SELECT boundary FROM aequora_feed_epoch_boundaries WHERE consumer_id=$1 AND source_epoch=$2",
    )
    .bind(mapped.consumer_id.as_uuid())
    .bind(i64::try_from(authority.epoch.get())?)
    .fetch_one(backend.pool())
    .await?;
    assert_eq!(attested, i64::try_from(checkpoint.sequence.0)?);
    assert_eq!(store.continue_feed_epoch(case.cursor).await?, mapped);
    assert_eq!(store.cursor(mapped.consumer_id).await?, Some(checkpoint));
    Ok(())
}

async fn prepare_large_prefix(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: &PostgresFeedStore,
) -> TestResult<MappingCase> {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut registration = registration(tenant)?;
    registration.epoch_recovery = ConsumerEpochRecoveryPolicy::ContinueIfMapped;
    registration.batch.max_events = 128;
    registration.batch.max_bytes = 4 * 1024 * 1024;
    let mut cursor = store.register(&registration, tenant, scope).await?;
    let end = Sequence(530);
    for _ in 0..end.0 {
        let mut operation = commit(authority, tenant, scope, 2)?;
        operation.payload.resize(17 * 1024, 1);
        operation.command_digest = *blake3::hash(&operation.payload).as_bytes();
        backend.commit_operation(operation).await?;
    }
    let lease = store
        .claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 120_000)
        .await?;
    while cursor.sequence < end {
        let batch = store
            .scan(&registration, cursor, registration.batch)
            .await?;
        cursor = store
            .checkpoint_with(
                ack(cursor, &batch, &lease),
                &batch,
                &lease,
                &Projection { fail: false },
            )
            .await?;
    }
    let case = MappingCase {
        registration,
        cursor,
        lease,
        tenant,
        scope,
    };
    let epoch = i64::try_from(cursor.authority_epoch.get())?;
    let read_digest = || {
        sqlx::query_scalar::<_,Vec<u8>>(
        "SELECT prefix_digest FROM aequora_feed_epoch_boundaries WHERE consumer_id=$1 AND source_epoch=$2",
    )
    .bind(cursor.consumer_id.as_uuid())
    .bind(epoch)
    .fetch_one(backend.pool())
    };
    let before = read_digest().await?;
    store.attest_feed_epoch_boundary(cursor).await?;
    assert_eq!(read_digest().await?, before);
    publish_snapshot(backend, authority, &case).await?;
    assert_eq!(
        backend
            .compact_journal(tenant, scope, Sequence(300))
            .await?,
        300
    );
    store.attest_feed_epoch_boundary(cursor).await?;
    assert_eq!(read_digest().await?, before);
    assert_eq!(
        backend
            .compact_journal(tenant, scope, Sequence(515))
            .await?,
        215
    );
    Ok(case)
}

async fn publish_snapshot(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    case: &MappingCase,
) -> TestResult {
    backend
        .create_snapshot_in_timeline(
            case.tenant,
            case.scope,
            &[],
            authority.authority_id,
            authority.epoch,
        )
        .await?;
    Ok(())
}
