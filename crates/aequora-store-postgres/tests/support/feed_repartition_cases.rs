use super::feed_recovery_cases::{Runtime, approve_consumer_action};
use super::*;
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminError, AdminOperationId, AdminResultCode,
    ConfigGeneration, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::feed::{ConsumerGroupId, ConsumerPartitionId};
use aequora_store_postgres::{
    admin_store::PostgresAdminStore,
    feed_store::{
        PostgresFeedPartition, PostgresFeedPartitionCutover, PostgresFeedRepartitionPlan,
    },
};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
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
    let mut deadline = u64::MAX;
    let mut leases = Vec::new();
    for member in &old {
        let mut registration = template.clone();
        registration.consumer_id = member.consumer_id;
        let pin = store.retention_pin_boundary(member.consumer_id).await?;
        deadline = deadline.min(pin.expires_at_unix_ms);
        let lease = store
            .claim(member.consumer_id, ConsumerWorkerId::new(), 0, 60_000)
            .await?;
        let batch = store
            .scan_through(&registration, pin.cursor, registration.batch, plan.boundary)
            .await?;
        assert_eq!(batch.through(), plan.boundary);
        store
            .checkpoint_with(
                ack(pin.cursor, &batch, &lease),
                &batch,
                &lease,
                &Projection { fail: false },
            )
            .await?;
        leases.push(lease);
        if leases.len() == 1 {
            assert_eq!(
                store
                    .repartition_at_checkpoint(&plan, &Transfer { fail: false })
                    .await,
                Err(FeedError::CheckpointConflict)
            );
        }
    }
    assert_eq!(
        store
            .repartition_at_checkpoint(&plan, &Transfer { fail: false })
            .await,
        Err(FeedError::ResetNotAuthorized)
    );
    approve_cutover(backend, authority, Arc::clone(&store), plan.clone(), now).await?;
    verify_replacement(&store, &plan, &leases, deadline, operations[2].event_id).await
}

async fn approve_cutover(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
    store: Arc<PostgresFeedStore>,
    plan: PostgresFeedRepartitionPlan,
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
    tokio::task::spawn_blocking(move || {
        let executor = Arc::new(CutoverExecutor {
            runtime,
            store,
            plan,
        });
        approve_consumer_action(admin, executor, operation, target, now)
    })
    .await?
    .map_err(|error| -> Box<dyn std::error::Error> { error })?;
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

struct CutoverExecutor {
    runtime: tokio::runtime::Handle,
    store: Arc<PostgresFeedStore>,
    plan: PostgresFeedRepartitionPlan,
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
                assert_eq!(
                    self.store
                        .repartition_at_checkpoint(&self.plan, &Transfer { fail: true })
                        .await,
                    Err(FeedError::EffectNotDurable)
                );
                for member in &self.plan.members {
                    assert_eq!(self.store.cursor(member.consumer_id).await?, None);
                }
                self.store
                    .repartition_at_checkpoint(&self.plan, &Transfer { fail: false })
                    .await?;
                Ok::<_, FeedError>(ExecutionResult {
                    result_code: AdminResultCode::Applied,
                    job_id: None,
                    postcondition_verified: true,
                })
            })
            .map_err(|_| AdminError::PostconditionNotVerified)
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
