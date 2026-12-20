use super::feed_recovery_cases::{Runtime, approve_consumer_action, principal};
use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId,
    AdminOperationStatus, ConfigGeneration, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::feed::{
    ConsumerGroupId, ConsumerPartitionId, ConsumerQuarantineRecord, QuarantineState,
};
use aequora_store_postgres::{
    admin_store::PostgresAdminStore,
    feed_store::{
        PartitionCutoverProgress, PostgresFeedPartition, PostgresFeedPartitionCutover,
        PostgresFeedRepartitionPlan, ScheduledPartitionCutoverPoll,
    },
};
use std::{
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(super) async fn verify(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult {
    let store = Arc::new(PostgresFeedStore::new(backend.pool().clone(), authority));
    let tenant = TenantId::new();
    let scope = SyncScopeId::new();
    let mut template = registration(tenant)?;
    template.ordering = ConsumerOrderingPolicy::PerEntity;
    template.rebuildability = Rebuildability::CannotRebuild;
    template.retention = ConsumerRetentionPolicy::PinJournal;
    template.max_retention_pin_age_ms = Some(120_000);
    template.batch.max_concurrency = 3;
    let old = (0..2)
        .map(|index| PostgresFeedPartition {
            partition_id: ConsumerPartitionId::new(),
            consumer_id: if index == 0 {
                template.consumer_id
            } else {
                ConsumerId::new()
            },
        })
        .collect::<Vec<_>>();
    store
        .register_partitioned(&template, tenant, scope, &old)
        .await?;
    let operations = (0..3)
        .map(|_| commit(authority, tenant, scope, 2))
        .collect::<Result<Vec<_>, _>>()?;
    for operation in &operations {
        backend.commit_operation(operation.clone()).await?;
    }
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let plan = PostgresFeedRepartitionPlan {
        tenant,
        scope,
        authority_id: authority.authority_id,
        authority_epoch: authority.epoch,
        boundary: Sequence(2),
        source_group: template.group_id,
        replacement_group: ConsumerGroupId::new(),
        members: (0..3)
            .map(|_| PostgresFeedPartition {
                partition_id: ConsumerPartitionId::new(),
                consumer_id: ConsumerId::new(),
            })
            .collect(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
        expires_at_unix_ms: now + 60_000,
    };
    let (pending, deadline) =
        prepare_sources(&store, &template, &old, operations[2].event_id).await?;
    let leases = pending
        .iter()
        .map(|source| source.lease)
        .collect::<Vec<_>>();
    assert_eq!(
        store.arm_repartition_drain(&plan).await,
        Err(FeedError::ResetNotAuthorized)
    );
    assert_eq!(
        store
            .repartition_at_checkpoint(&plan, &Transfer { fail: false })
            .await,
        Err(FeedError::CheckpointConflict)
    );
    approve_cutover(
        backend,
        authority,
        Arc::clone(&store),
        plan.clone(),
        pending,
        now,
    )
    .await?;
    verify_replacement(&store, &plan, &leases, deadline, operations[2].event_id).await?;
    verify_quarantine_handoff(backend, &plan, &old, operations[2].event_id).await
}

struct PendingSource {
    registration: ConsumerRegistration,
    cursor: ConsumerCursor,
    lease: ConsumerLease,
    prefetched: FeedBatch,
}

async fn prepare_sources(
    store: &PostgresFeedStore,
    template: &ConsumerRegistration,
    members: &[PostgresFeedPartition],
    suffix: EventId,
) -> TestResult<(Vec<PendingSource>, u64)> {
    let mut deadline = u64::MAX;
    let mut pending = Vec::new();
    for member in members {
        let mut registration = template.clone();
        registration.consumer_id = member.consumer_id;
        let pin = store.retention_pin_boundary(member.consumer_id).await?;
        deadline = deadline.min(pin.expires_at_unix_ms);
        let lease = store
            .claim(member.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
            .await?;
        let batch = store
            .scan(&registration, pin.cursor, registration.batch)
            .await?;
        assert_eq!(batch.through(), Sequence(3));
        if let Some(event) = batch.events.iter().find(|event| event.event_id == suffix) {
            store
                .quarantine(
                    ConsumerQuarantineRecord {
                        consumer_id: member.consumer_id,
                        event_id: event.event_id,
                        sequence: event.sequence,
                        error_code: "test failure".to_owned(),
                        payload_digest: event.payload_digest,
                        state: QuarantineState::Pending,
                        created_at: Timestamp::default(),
                    },
                    lease.fencing_token,
                )
                .await?;
        }
        pending.push(PendingSource {
            registration,
            cursor: pin.cursor,
            lease,
            prefetched: batch,
        });
    }
    Ok((pending, deadline))
}

async fn verify_quarantine_handoff(
    backend: &SqlxPostgresBackend,
    plan: &PostgresFeedRepartitionPlan,
    old: &[PostgresFeedPartition],
    suffix: EventId,
) -> TestResult {
    let rows: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT record FROM aequora_feed_quarantine WHERE event_id=$1")
            .bind(suffix.as_uuid())
            .fetch_all(backend.pool())
            .await?;
    let [first, second] = rows.as_slice() else {
        return Err("expected original and replacement quarantine records".into());
    };
    let first: ConsumerQuarantineRecord = postcard::from_bytes(first)?;
    let second: ConsumerQuarantineRecord = postcard::from_bytes(second)?;
    let mut original = if old
        .iter()
        .any(|member| member.consumer_id == first.consumer_id)
    {
        first.clone()
    } else {
        second.clone()
    };
    let replacement = if original == first { second } else { first };
    assert!(
        plan.members
            .iter()
            .any(|member| member.consumer_id == replacement.consumer_id)
    );
    original.consumer_id = replacement.consumer_id;
    assert_eq!(original, replacement);
    Ok(())
}

async fn approve_cutover(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: Arc<PostgresFeedStore>,
    plan: PostgresFeedRepartitionPlan,
    pending: Vec<PendingSource>,
    now: u64,
) -> TestResult {
    let runtime = tokio::runtime::Handle::current();
    let admin = Arc::new(PostgresAdminStore::new(
        backend.pool().clone(),
        authority,
        Runtime(runtime.clone()),
    ));
    let target = plan.admin_target()?;
    let operation = plan.admin_operation_id;
    let recovery_admin = admin.clone();
    tokio::task::spawn_blocking(move || {
        let executor = Arc::new(CutoverExecutor {
            runtime,
            store,
            plan,
            pending,
        });
        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            approve_consumer_action(admin, executor, operation, target, now)
        }));
        match interrupted {
            Err(error) if error.is::<CutoverInterrupted>() => {
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            }
            Err(error) => std::panic::resume_unwind(error),
            Ok(result) => {
                result?;
                panic!("expected interruption after scheduling the cutover");
            }
        }
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;

    let reopened = PostgresFeedStore::new(backend.pool().clone(), authority);
    let completed = next_scheduled(&reopened, &Transfer { fail: false }).await?;
    assert_eq!(completed.admin_operation_id, operation);
    assert!(matches!(
        completed.result,
        Ok(PartitionCutoverProgress::Complete(_))
    ));
    assert!(
        reopened
            .poll_next_scheduled_partition_cutover(NonZeroU64::MIN, &Transfer { fail: true })
            .await?
            .is_none()
    );
    tokio::task::spawn_blocking(move || {
        let reviewer = principal("reviewer", now);
        let completed = recovery_admin.recover_feed_completion(operation, &reviewer, now)?;
        assert_eq!(completed.status, AdminOperationStatus::Completed);
        Ok::<_, AdminError>(())
    })
    .await??;
    Ok(())
}

async fn verify_replacement(
    store: &PostgresFeedStore,
    plan: &PostgresFeedRepartitionPlan,
    old_leases: &[ConsumerLease],
    deadline: u64,
    suffix: EventId,
) -> TestResult {
    for lease in old_leases {
        assert_eq!(store.release(lease).await, Err(FeedError::StaleWorker));
        assert_eq!(
            store
                .claim(lease.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
                .await,
            Err(FeedError::InvalidStatusTransition)
        );
        assert!(
            store
                .retention_pin_boundary(lease.consumer_id)
                .await
                .is_err()
        );
    }
    let cursors = store
        .repartition_at_checkpoint(plan, &Transfer { fail: true })
        .await?;
    let mut changed = plan.clone();
    changed.boundary = Sequence(3);
    assert_eq!(
        store
            .repartition_at_checkpoint(&changed, &Transfer { fail: true })
            .await,
        Err(FeedError::ResetNotAuthorized)
    );
    assert_eq!(cursors.len(), 3);
    let mut delivered = Vec::new();
    for cursor in cursors {
        let pin = store.retention_pin_boundary(cursor.consumer_id).await?;
        assert_eq!(pin.cursor.sequence, plan.boundary);
        assert_eq!(pin.expires_at_unix_ms, deadline);
        let registration = store
            .registration(cursor.consumer_id)
            .await?
            .ok_or("missing replacement")?;
        let batch = store
            .scan(&registration, pin.cursor, registration.batch)
            .await?;
        delivered.extend(batch.events.into_iter().map(|event| event.event_id));
    }
    assert_eq!(delivered, [suffix]);
    Ok(())
}

struct CutoverInterrupted;

async fn next_scheduled(
    store: &PostgresFeedStore,
    transfer: &Transfer,
) -> Result<ScheduledPartitionCutoverPoll, FeedError> {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut polled = None;
            let mut first = true;
            store
                .run_scheduled_partition_cutovers(
                    NonZeroU64::MIN,
                    transfer,
                    || {
                        let ready = first;
                        first = false;
                        std::future::ready(ready)
                    },
                    |result| polled = Some(result),
                )
                .await?;
            if let Some(result) = polled {
                return Ok(result);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| FeedError::MissingRecoveryBoundary)?
}

struct CutoverExecutor {
    runtime: tokio::runtime::Handle,
    store: Arc<PostgresFeedStore>,
    plan: PostgresFeedRepartitionPlan,
    pending: Vec<PendingSource>,
}

impl CutoverExecutor {
    async fn drain(&self) -> Result<(), FeedError> {
        for _ in 0..2 {
            assert_eq!(
                self.store.schedule_partition_cutover(&self.plan).await?,
                self.pending.len()
            );
        }
        let polled = next_scheduled(&self.store, &Transfer { fail: true }).await?;
        assert_eq!(polled.admin_operation_id, self.plan.admin_operation_id);
        assert_eq!(
            polled.result,
            Ok(PartitionCutoverProgress::Draining {
                remaining: self.pending.len()
            })
        );
        for (index, source) in self.pending.iter().enumerate() {
            assert_eq!(
                self.store
                    .checkpoint_with(
                        ack(source.cursor, &source.prefetched, &source.lease),
                        &source.prefetched,
                        &source.lease,
                        &Projection { fail: false },
                    )
                    .await,
                Err(FeedError::CheckpointConflict)
            );
            let batch = self
                .store
                .scan(
                    &source.registration,
                    source.cursor,
                    source.registration.batch,
                )
                .await?;
            assert_eq!(batch.through(), self.plan.boundary);
            self.store
                .checkpoint_with(
                    ack(source.cursor, &batch, &source.lease),
                    &batch,
                    &source.lease,
                    &Projection { fail: false },
                )
                .await?;
            assert_eq!(
                self.store.arm_repartition_drain(&self.plan).await?,
                self.pending.len() - index - 1
            );
        }
        Ok(())
    }
}

impl AdminCommandExecutor for CutoverExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.plan.authority_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: self.plan.boundary.0,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime
            .block_on(async {
                self.drain().await?;
                let polled = next_scheduled(&self.store, &Transfer { fail: true }).await?;
                assert_eq!(polled.admin_operation_id, self.plan.admin_operation_id);
                assert_eq!(polled.result, Err(FeedError::EffectNotDurable));
                for member in &self.plan.members {
                    assert_eq!(self.store.cursor(member.consumer_id).await?, None);
                }
                Ok::<_, FeedError>(())
            })
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        std::panic::panic_any(CutoverInterrupted)
    }
}

struct Transfer {
    fail: bool,
}

#[async_trait::async_trait]
impl PostgresFeedPartitionCutover for Transfer {
    async fn transfer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        plan: &PostgresFeedRepartitionPlan,
        previous: &[PostgresFeedPartition],
    ) -> Result<(), FeedError> {
        assert_eq!(previous.len(), 2);
        sqlx::query("INSERT INTO feed_test_projection (consumer_id,event_id) VALUES ($1,$2)")
            .bind(previous[0].consumer_id.as_uuid())
            .bind(plan.admin_operation_id.as_uuid())
            .execute(&mut **tx)
            .await
            .map_err(|_| FeedError::StoreUnavailable)?;
        if self.fail {
            return Err(FeedError::EffectNotDurable);
        }
        Ok(())
    }
}
