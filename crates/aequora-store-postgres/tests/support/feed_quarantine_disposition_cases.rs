use super::*;
use aequora_store_postgres::feed_store::QuarantineDisposition;

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let pool = backend.pool().clone();
    let store = Arc::new(PostgresFeedStore::new(pool.clone(), authority));
    let mut policy = registration(tenant)?;
    policy.retention = ConsumerRetentionPolicy::BestEffort;
    policy.failure = ConsumerFailurePolicy::SkipWithAudit;
    let restricted = store.register(&policy, tenant, scope).await?;
    let mut restricted_policy = policy.clone();
    policy.consumer_id = ConsumerId::new();
    policy.authorization.can_skip_history = true;
    let allowed = store.register(&policy, tenant, scope).await?;
    restricted_policy.consumer_id = restricted.consumer_id;

    backend
        .commit_operation(commit(authority, tenant, scope, 2)?)
        .await?;
    backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    let (event, saved) = stage(&store, &policy, allowed).await?;
    let (restricted_event, _) = stage(&store, &restricted_policy, restricted).await?;
    let build = |record| QuarantineDisposition {
        tenant,
        scope,
        authority_id: authority.authority_id,
        authority_epoch: authority.epoch,
        record,
        reason: "best-effort projection can retain the recorded gap".to_owned(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    let review = build(event);
    assert_eq!(
        store.dispose_compacted_quarantine(&review).await,
        Err(FeedError::MissingRecoveryBoundary)
    );
    assert_eq!(
        backend.compact_journal(tenant, scope, Sequence(1)).await?,
        1
    );
    assert_eq!(
        store
            .dispose_compacted_quarantine(&build(restricted_event))
            .await,
        Err(FeedError::UnsafeSkip)
    );
    assert_eq!(
        store.dispose_compacted_quarantine(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    let mut altered = review.clone();
    altered.record.payload_digest[0] ^= 1;
    assert_eq!(
        store.dispose_compacted_quarantine(&altered).await,
        Err(FeedError::CheckpointConflict)
    );

    approve_and_recover(&pool, authority, store.clone(), &review).await?;
    store.dispose_compacted_quarantine(&review).await?;
    assert_eq!(store.cursor(saved.consumer_id).await?, Some(saved));
    let (bytes, approved): (Vec<u8>, uuid::Uuid) = sqlx::query_as(
        "SELECT record,disposition_operation_id FROM aequora_feed_quarantine WHERE consumer_id=$1 AND event_id=$2",
    ).bind(saved.consumer_id.as_uuid()).bind(review.record.event_id.as_uuid()).fetch_one(&pool).await?;
    let resolved: ConsumerQuarantineRecord = postcard::from_bytes(&bytes)?;
    assert_eq!(
        resolved,
        ConsumerQuarantineRecord {
            state: QuarantineState::IgnoredWithAudit,
            ..review.record
        }
    );
    assert_eq!(approved, review.admin_operation_id.as_uuid());
    Ok(())
}

async fn stage(
    store: &PostgresFeedStore,
    policy: &ConsumerRegistration,
    cursor: ConsumerCursor,
) -> TestResult<(ConsumerQuarantineRecord, ConsumerCursor)> {
    let (record, lease) = seed_quarantine(store, policy, cursor).await?;
    let batch = store.scan(policy, cursor, policy.batch).await?;
    let saved = store
        .checkpoint_with(
            ack(cursor, &batch, &lease),
            &batch,
            &lease,
            &Projection { fail: false },
        )
        .await?;
    Ok((record, saved))
}

async fn approve_and_recover(
    pool: &sqlx::PgPool,
    authority: AuthorityCommitContext,
    store: Arc<PostgresFeedStore>,
    review: &QuarantineDisposition,
) -> TestResult {
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let pool = pool.clone();
    let runtime = Handle::current();
    let approved = review.clone();
    let id = approved.admin_operation_id;
    let target = approved.admin_target()?;
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool,
            authority,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(Executor {
            store,
            review: approved,
            runtime,
        });
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            approve_consumer_action(admin.clone(), executor, id, target, now)
        }));
        match interrupted {
            Err(error) if error.is::<CompletionInterrupted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after committing the quarantine disposition");
            }
        }
        let reviewer = principal("reviewer", now);
        let recovered = admin.recover_feed_completion(id, &reviewer, now)?;
        assert_eq!(recovered.status, AdminOperationStatus::Completed);
        assert_eq!(
            admin.recover_feed_completion(id, &reviewer, now)?,
            recovered
        );
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })
}

struct Executor {
    store: Arc<PostgresFeedStore>,
    review: QuarantineDisposition,
    runtime: Handle,
}

impl AdminCommandExecutor for Executor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.review.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime
            .block_on(self.store.dispose_compacted_quarantine(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        std::panic::panic_any(CompletionInterrupted)
    }
}
