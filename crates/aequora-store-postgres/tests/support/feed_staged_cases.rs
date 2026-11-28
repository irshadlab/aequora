use super::*;
use aequora_protocol::feed::ConsumerResetPlanId;
use aequora_store_postgres::feed_store::{PostgresFeedStagedProjection, StagedRebuildPage};

struct Shadow {
    fail_page: bool,
    fail_publish: bool,
}

#[async_trait::async_trait]
impl PostgresFeedStagedProjection for Shadow {
    async fn stage_page(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        page: &StagedRebuildPage<'_>,
    ) -> Result<(), FeedError> {
        sqlx::query(
            "INSERT INTO feed_test_shadow (plan_id,page_after,row_count) VALUES ($1,$2,$3)",
        )
        .bind(page.plan_id.as_uuid())
        .bind(i64::try_from(page.after).map_err(|_| FeedError::ArithmeticOverflow)?)
        .bind(i64::try_from(page.entities.len()).map_err(|_| FeedError::ArithmeticOverflow)?)
        .execute(&mut **tx)
        .await
        .map_err(|_| FeedError::StoreUnavailable)?;
        if self.fail_page {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }

    async fn publish(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: ConsumerResetPlanId,
        cursor: ConsumerCursor,
    ) -> Result<Option<[u8; 32]>, FeedError> {
        sqlx::query(
            "INSERT INTO feed_test_active (consumer_id,row_count)
             SELECT $1,COALESCE(sum(row_count),0) FROM feed_test_shadow WHERE plan_id=$2",
        )
        .bind(cursor.consumer_id.as_uuid())
        .bind(plan.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(|_| FeedError::StoreUnavailable)?;
        self.discard(tx, plan).await?;
        if self.fail_publish {
            return Ok(Some([0; 32]));
        }
        Ok(Some(DIGEST))
    }

    async fn discard(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: ConsumerResetPlanId,
    ) -> Result<(), FeedError> {
        sqlx::query("DELETE FROM feed_test_shadow WHERE plan_id=$1")
            .bind(plan.as_uuid())
            .execute(&mut **tx)
            .await
            .map_err(|_| FeedError::StoreUnavailable)?;
        Ok(())
    }
}

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let pool = backend.pool().clone();
    sqlx::raw_sql(
        "CREATE TABLE IF NOT EXISTS feed_test_shadow (
            plan_id uuid NOT NULL,page_after bigint NOT NULL,row_count bigint NOT NULL,
            PRIMARY KEY(plan_id,page_after)
         );
         CREATE TABLE IF NOT EXISTS feed_test_active (
            consumer_id uuid PRIMARY KEY,row_count bigint NOT NULL
         )",
    )
    .execute(&pool)
    .await?;
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    backend
        .commit_operation(commit(authority, tenant, scope, 1)?)
        .await?;
    let snapshot = backend
        .create_snapshot_in_timeline(tenant, scope, &[], authority.authority_id, authority.epoch)
        .await?;
    // A large published snapshot fixture exercises paging without 2,050 unrelated Tx B calls.
    sqlx::query(
        "INSERT INTO aequora_snapshot_entities
          (tenant_id,snapshot_id,entity_order,entity_type,entity_id,entity_version,payload,tombstone)
         SELECT $1,$2,position,1,gen_random_uuid(),1,decode('01','hex'),false
           FROM generate_series(1,2050) AS position",
    ).bind(tenant.as_uuid()).bind(snapshot.snapshot_id.as_uuid()).execute(&pool).await?;

    for (bootstrap, cancel) in [(false, false), (false, true), (true, false), (true, true)] {
        verify_plan(
            pool.clone(),
            authority,
            tenant,
            scope,
            snapshot.snapshot_id,
            bootstrap,
            cancel,
        )
        .await?;
    }
    Ok(())
}

async fn verify_plan(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    scope: SyncScopeId,
    snapshot_id: aequora_types::SnapshotId,
    bootstrap: bool,
    cancel: bool,
) -> TestResult {
    let feed = PostgresFeedStore::new(pool.clone(), authority);
    let mut spec = registration(tenant)?;
    spec.filter.operation_kinds.clear();
    let cursor = if bootstrap {
        spec.bootstrap = ConsumerBootstrapMode::SnapshotAndTail;
        let cursor = feed
            .prepare_staged_bootstrap(&spec, tenant, scope, snapshot_id)
            .await?;
        assert_eq!(
            feed.prepare_staged_bootstrap(&spec, tenant, scope, snapshot_id)
                .await?,
            cursor
        );
        assert_eq!(feed.cursor(cursor.consumer_id).await?, None);
        assert_eq!(
            feed.claim(cursor.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
                .await,
            Err(FeedError::InvalidStatusTransition)
        );
        assert_eq!(
            feed.prepare_staged_bootstrap(&spec, tenant, scope, aequora_types::SnapshotId::new())
                .await,
            Err(FeedError::ConsumerIdentityReused)
        );
        assert_eq!(
            feed.transition_status(
                cursor.consumer_id,
                ConsumerStatus::Paused,
                ConsumerStatus::Active
            )
            .await,
            Err(FeedError::InvalidStatusTransition)
        );
        cursor
    } else {
        let cursor = feed.register(&spec, tenant, scope).await?;
        feed.transition_status(
            cursor.consumer_id,
            ConsumerStatus::Active,
            ConsumerStatus::Paused,
        )
        .await?;
        cursor
    };
    let plan = ConsumerResetPlan {
        plan_id: ConsumerResetPlanId::new(),
        consumer_id: cursor.consumer_id,
        expected_cursor: cursor,
        mode: ConsumerResetMode::RebuildFromSnapshot(snapshot_id),
        reason: "stage a verified replacement".to_owned(),
        authorized_by: "requester".to_owned(),
        approved: true,
        audit_event_id: Some(AdminOperationId::new().as_uuid()),
        expires_at_unix_ms: u64::try_from(
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
        )? + 60_000,
    };
    let handle = Handle::current();
    tokio::task::spawn_blocking(move || {
        let executor = Arc::new(StageExecutor {
            pool: pool.clone(),
            authority,
            handle: handle.clone(),
            plan,
            cancel,
            bootstrap,
        });
        let admin = Arc::new(PostgresAdminStore::new(pool, authority, Runtime(handle)));
        approve_review(
            admin,
            Arc::clone(&executor),
            &executor.plan,
            snapshot_reset_target(tenant, &executor.plan, Some(DIGEST))?,
        )?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;
    Ok(())
}

struct StageExecutor {
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    handle: Handle,
    plan: ConsumerResetPlan,
    cancel: bool,
    bootstrap: bool,
}

impl AdminCommandExecutor for StageExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.handle.block_on(self.run()).map_err(|error| {
            eprintln!("staged recovery test failed: {error}");
            AdminError::StoreContract
        })
    }
}

impl StageExecutor {
    async fn run(&self) -> Result<ExecutionResult, FeedError> {
        let store = PostgresFeedStore::new(self.pool.clone(), self.authority);
        let plan = &self.plan;
        let good = Shadow {
            fail_page: false,
            fail_publish: false,
        };
        let start = store.begin_staged_rebuild(plan, Some(DIGEST)).await?;
        assert_eq!(start.next_offset, 0);
        assert_eq!(
            store.finish_staged_rebuild(plan, Some(DIGEST), &good).await,
            Err(FeedError::RebuildVerificationFailed)
        );
        assert_eq!(
            store
                .stage_rebuild_page(
                    plan,
                    Some(DIGEST),
                    0,
                    &Shadow {
                        fail_page: true,
                        ..good
                    }
                )
                .await,
            Err(FeedError::EffectNotDurable)
        );
        let mut page = store
            .stage_rebuild_batch(plan, Some(DIGEST), 1, &good)
            .await?;
        assert_eq!(page.next_offset, 256);
        if self.cancel {
            self.verify_cancellation(&store, &good).await?;
            return Ok(verified_result());
        }
        let reopened = PostgresFeedStore::new(self.pool.clone(), self.authority);
        assert_eq!(
            reopened.begin_staged_rebuild(plan, Some(DIGEST)).await?,
            page
        );
        assert_eq!(
            reopened
                .stage_rebuild_page(plan, Some(DIGEST), 0, &good)
                .await,
            Err(FeedError::CheckpointConflict)
        );
        assert_eq!(
            reopened
                .transition_status(
                    plan.consumer_id,
                    ConsumerStatus::Rebuilding,
                    ConsumerStatus::Active
                )
                .await,
            Err(FeedError::InvalidStatusTransition)
        );
        assert_eq!(
            reopened
                .stage_rebuild_batch(plan, Some(DIGEST), 0, &good)
                .await,
            Err(FeedError::LimitExceeded("staged rebuild page batch"))
        );
        page = reopened
            .stage_rebuild_batch(plan, Some(DIGEST), 2, &good)
            .await?;
        assert_eq!(page.next_offset, 768);
        while !page.complete {
            page = reopened
                .stage_rebuild_batch(plan, Some(DIGEST), 2, &good)
                .await?;
        }
        assert_eq!(page.next_offset, 2051);
        assert_eq!(
            reopened.cursor(plan.consumer_id).await?,
            (!self.bootstrap).then_some(plan.expected_cursor)
        );
        assert_eq!(self.active_rows().await?, None);
        self.verify_publish(&reopened, &good, page.cursor).await?;
        Ok(verified_result())
    }

    async fn verify_cancellation(
        &self,
        store: &PostgresFeedStore,
        projection: &Shadow,
    ) -> Result<(), FeedError> {
        let plan = &self.plan;
        store
            .abort_staged_rebuild(plan, Some(DIGEST), projection)
            .await?;
        assert_eq!(
            store.cursor(plan.consumer_id).await?,
            (!self.bootstrap).then_some(plan.expected_cursor)
        );
        if self.bootstrap {
            assert_eq!(
                store
                    .transition_status(
                        plan.consumer_id,
                        ConsumerStatus::Paused,
                        ConsumerStatus::Active
                    )
                    .await,
                Err(FeedError::InvalidStatusTransition)
            );
        }
        assert_eq!(self.active_rows().await?, None);
        assert_eq!(
            store.begin_staged_rebuild(plan, Some(DIGEST)).await,
            Err(FeedError::ResetNotAuthorized)
        );
        assert_eq!(
            store
                .reset_with_snapshot(plan, Some(DIGEST), &SnapshotProjection { fail: false })
                .await,
            Err(FeedError::ResetNotAuthorized)
        );
        let staged: i64 =
            sqlx::query_scalar("SELECT count(*) FROM feed_test_shadow WHERE plan_id=$1")
                .bind(plan.plan_id.as_uuid())
                .fetch_one(&self.pool)
                .await
                .map_err(|_| FeedError::StoreUnavailable)?;
        assert_eq!(staged, 0);
        Ok(())
    }

    async fn verify_publish(
        &self,
        reopened: &PostgresFeedStore,
        good: &Shadow,
        cursor: ConsumerCursor,
    ) -> Result<(), FeedError> {
        let plan = &self.plan;
        assert_eq!(
            reopened
                .finish_staged_rebuild(
                    plan,
                    Some(DIGEST),
                    &Shadow {
                        fail_publish: true,
                        ..*good
                    }
                )
                .await,
            Err(FeedError::RebuildVerificationFailed)
        );
        assert_eq!(self.active_rows().await?, None);
        let published = reopened
            .finish_staged_rebuild(plan, Some(DIGEST), good)
            .await?;
        assert_eq!(published, cursor);
        assert_eq!(reopened.cursor(plan.consumer_id).await?, Some(cursor));
        assert_eq!(self.active_rows().await?, Some(2051));
        assert_eq!(
            reopened
                .finish_staged_rebuild(
                    plan,
                    Some(DIGEST),
                    &Shadow {
                        fail_publish: true,
                        ..*good
                    }
                )
                .await?,
            published
        );
        Ok(())
    }

    async fn active_rows(&self) -> Result<Option<i64>, FeedError> {
        sqlx::query_scalar("SELECT row_count FROM feed_test_active WHERE consumer_id=$1")
            .bind(self.plan.consumer_id.as_uuid())
            .fetch_optional(&self.pool)
            .await
            .map_err(|_| FeedError::StoreUnavailable)
    }
}

fn verified_result() -> ExecutionResult {
    ExecutionResult {
        result_code: AdminResultCode::Applied,
        job_id: None,
        postcondition_verified: true,
    }
}
