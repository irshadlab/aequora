use super::*;
use crate::feed_recovery_cases::{Runtime, approve_consumer_action, principal};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, ConfigGeneration, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::feed::{ChangeFeedEvent, ConsumerQuarantineRecord, QuarantineState};
use aequora_store_postgres::{
    admin_store::PostgresAdminStore,
    feed_store::{PostgresQuarantineRepair, QuarantineRepair},
};
use std::{sync::Arc, time::SystemTime};
use tokio::runtime::Handle;

pub(crate) async fn verify_archive_quarantine(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let pool = backend.pool().clone();
    sqlx::query("CREATE TABLE feed_test_repair (event_id uuid PRIMARY KEY)")
        .execute(&pool)
        .await?;
    let store = Arc::new(PostgresFeedStore::new(pool.clone(), authority));
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let spec = registration(tenant)?;
    let cursor = store.register(&spec, tenant, scope).await?;
    for _ in 0..2 {
        backend
            .commit_operation(commit(authority, tenant, scope, 2)?)
            .await?;
    }
    let lease = store
        .claim(spec.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
        .await?;
    let batch = store.scan(&spec, cursor, spec.batch).await?;
    let first = batch.events.first().ok_or("missing quarantine event")?;
    let record = ConsumerQuarantineRecord {
        consumer_id: cursor.consumer_id,
        event_id: first.event_id,
        sequence: first.sequence,
        error_code: "repair-test".to_owned(),
        payload_digest: first.payload_digest,
        state: QuarantineState::Pending,
        created_at: Timestamp::default(),
    };
    store
        .quarantine(record.clone(), lease.fencing_token)
        .await?;
    let expected = store
        .checkpoint_with(
            ack(cursor, &batch, &lease),
            &batch,
            &lease,
            &Projection { fail: false },
        )
        .await?;
    store
        .transition_status(
            spec.consumer_id,
            ConsumerStatus::Active,
            ConsumerStatus::Paused,
        )
        .await?;

    let objects = Arc::new(Objects::default());
    let surface =
        archive_ordered_scope(backend, &store, authority, tenant, scope, &objects).await?;
    let end = store
        .cursor(surface.consumer_id)
        .await?
        .ok_or("missing archive cursor")?;
    let review = QuarantineRepair {
        tenant,
        scope,
        expected,
        archive_end: end,
        record,
        reason: "repair the reviewed event in the paused SQL projection".to_owned(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    assert_eq!(
        store
            .repair_compacted_quarantine(&review, &surface, &*objects, &Repair { fail: false })
            .await,
        Err(FeedError::ResetNotAuthorized)
    );
    let mut altered = review.clone();
    altered.record.payload_digest[0] ^= 1;
    assert_eq!(
        store
            .repair_compacted_quarantine(&altered, &surface, &*objects, &Repair { fail: false })
            .await,
        Err(FeedError::EventIdentityMismatch)
    );
    approve_repair(
        pool.clone(),
        authority,
        store.clone(),
        review.clone(),
        surface.clone(),
        objects,
    )
    .await?;
    verify_repair_replay(&pool, &store, &review, &surface).await
}

async fn verify_repair_replay(
    pool: &sqlx::PgPool,
    store: &PostgresFeedStore,
    review: &QuarantineRepair,
    surface: &ConsumerStorageSurface,
) -> TestResult {
    store
        .repair_compacted_quarantine(review, surface, &Objects::default(), &Repair { fail: true })
        .await?;
    assert_eq!(
        store.cursor(review.expected.consumer_id).await?,
        Some(review.expected)
    );
    let effects: i64 =
        sqlx::query_scalar("SELECT count(*) FROM feed_test_repair WHERE event_id=$1")
            .bind(review.record.event_id.as_uuid())
            .fetch_one(pool)
            .await?;
    assert_eq!(effects, 1);
    Ok(())
}

struct Repair {
    fail: bool,
}

#[async_trait::async_trait]
impl PostgresQuarantineRepair for Repair {
    async fn repair(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        event: &ChangeFeedEvent,
    ) -> Result<(), FeedError> {
        sqlx::query("INSERT INTO feed_test_repair VALUES ($1)")
            .bind(event.event_id.as_uuid())
            .execute(&mut **tx)
            .await
            .map_err(|_| FeedError::EffectNotDurable)?;
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }
}

async fn approve_repair(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    store: Arc<PostgresFeedStore>,
    review: QuarantineRepair,
    surface: ConsumerStorageSurface,
    objects: Arc<Objects>,
) -> TestResult {
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let runtime = Handle::current();
    let id = review.admin_operation_id;
    let target = review.admin_target()?;
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            pool,
            authority,
            Runtime(runtime.clone()),
        ));
        let executor = Arc::new(Executor {
            store,
            review,
            surface,
            objects,
            runtime,
        });
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            approve_consumer_action(admin.clone(), executor, id, target, now)
        }));
        match result {
            Err(error) if error.is::<Interrupted>() => {}
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after repair commit");
            }
        }
        let reviewer = principal("reviewer", now);
        assert_eq!(
            admin.recover_feed_completion(id, &reviewer, now)?.status,
            AdminOperationStatus::Completed
        );
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })
}

struct Interrupted;

struct Executor {
    store: Arc<PostgresFeedStore>,
    review: QuarantineRepair,
    surface: ConsumerStorageSurface,
    objects: Arc<Objects>,
    runtime: Handle,
}

impl AdminCommandExecutor for Executor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.review.expected.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime
            .block_on(async {
                let first = self
                    .store
                    .repair_compacted_quarantine(
                        &self.review,
                        &self.surface,
                        &*self.objects,
                        &Repair { fail: true },
                    )
                    .await;
                assert_eq!(first, Err(FeedError::EffectNotDurable));
                self.store
                    .repair_compacted_quarantine(
                        &self.review,
                        &self.surface,
                        &*self.objects,
                        &Repair { fail: false },
                    )
                    .await
            })
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        std::panic::panic_any(Interrupted)
    }
}
