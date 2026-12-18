use super::*;
use aequora_store_postgres::feed_store::{OrderedBrokerRollover, OrderedScopeEvent};

pub(super) struct Case {
    tenant: TenantId,
    scopes: [SyncScopeId; 2],
    drained: ConsumerCursor,
    pending: ConsumerCursor,
    behind: ConsumerCursor,
}

fn minimize(entry: &OrderedScopeEvent) -> IntegrationEvent {
    IntegrationEvent {
        kind: "rollover-event".to_owned(),
        schema_version: 1,
        visibility: FeedVisibility::TenantIntegration,
        tenant_id: entry.event.tenant_id,
        event_id: entry.event.event_id,
        minimized_payload: b"minimized".to_vec(),
    }
}

pub(super) async fn stage(
    backend: &SqlxPostgresBackend,
    authority: AuthorityCommitContext,
) -> TestResult<Case> {
    let feed = PostgresFeedStore::new(backend.pool().clone(), authority);
    let tenant = TenantId::new();
    let scopes = [SyncScopeId::new(), SyncScopeId::new()];
    let mut policy = registration(tenant)?;
    policy.bootstrap = ConsumerBootstrapMode::CurrentOnly;
    policy.retention = ConsumerRetentionPolicy::BestEffort;
    policy.epoch_recovery = ConsumerEpochRecoveryPolicy::ContinueIfMapped;
    policy.authorization.can_skip_history = true;
    policy.delivery_mode = DeliveryMode::BrokerPublication;
    policy.visibility = FeedVisibility::TenantIntegration;
    policy
        .authorization
        .allowed_visibility
        .insert(policy.visibility);
    let mut cursors = Vec::new();
    for _ in 0..3 {
        policy.consumer_id = ConsumerId::new();
        let sequence = feed
            .register_ordered_broker_scopes(&policy, tenant, &scopes, None, DESTINATION)
            .await?;
        cursors.push(ConsumerCursor {
            consumer_id: policy.consumer_id,
            authority_id: authority.authority_id,
            authority_epoch: authority.epoch,
            sequence,
        });
    }
    backend
        .commit_operation(commit(authority, tenant, scopes[0], 2)?)
        .await?;
    for cursor in &mut cursors[..2] {
        cursor.sequence = feed
            .checkpoint_ordered_broker_outbox(
                tenant,
                cursor.consumer_id,
                cursor.sequence,
                None,
                &|entry| Ok(minimize(entry)),
            )
            .await?;
    }
    let broker = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: false,
    };
    assert_eq!(
        feed.publish_next_ordered_broker_outbox(
            tenant,
            cursors[0].consumer_id,
            DESTINATION,
            &broker
        )
        .await?,
        Some(cursors[0])
    );
    Ok(Case {
        tenant,
        scopes,
        drained: cursors[0],
        pending: cursors[1],
        behind: cursors[2],
    })
}

impl Case {
    pub(super) async fn verify(
        self,
        backend: &SqlxPostgresBackend,
        authority: AuthorityCommitContext,
        now: u64,
    ) -> TestResult {
        let pool = backend.pool().clone();
        let feed = PostgresFeedStore::new(pool.clone(), authority);
        let review = |source| OrderedBrokerRollover {
            tenant: self.tenant,
            source,
            target_epoch: authority.epoch,
            destination: DESTINATION.to_owned(),
            admin_operation_id: AdminOperationId::new(),
            authorized_by: "requester".to_owned(),
        };
        backend
            .commit_operation(commit(authority, self.tenant, self.scopes[0], 2)?)
            .await?;
        assert_eq!(
            feed.continue_ordered_broker_epoch(&review(self.pending))
                .await,
            Err(FeedError::BrokerPublicationNotDurable)
        );
        assert_eq!(
            feed.continue_ordered_broker_epoch(&review(self.behind))
                .await,
            Err(FeedError::MissingRecoveryBoundary)
        );
        let review = review(self.drained);
        assert_eq!(
            feed.continue_ordered_broker_epoch(&review).await,
            Err(FeedError::ResetNotAuthorized)
        );
        let runtime = Handle::current();
        let approved = review.clone();
        tokio::task::spawn_blocking(move || {
            let admin = Arc::new(PostgresAdminStore::new(
                pool.clone(),
                authority,
                Runtime(runtime.clone()),
            ));
            let executor = Arc::new(RolloverExecutor {
                store: PostgresFeedStore::new(pool, authority),
                runtime,
                review: approved.clone(),
            });
            approve_consumer_action(
                admin,
                executor,
                approved.admin_operation_id,
                approved.admin_target()?,
                now,
            )
        })
        .await?
        .map_err(|err| -> Box<dyn std::error::Error> { err })?;
        let target = feed.continue_ordered_broker_epoch(&review).await?;
        assert_eq!(target.sequence, Sequence(0));
        let next = feed
            .checkpoint_ordered_broker_outbox(
                self.tenant,
                target.consumer_id,
                target.sequence,
                None,
                &|entry| Ok(minimize(entry)),
            )
            .await?;
        assert_eq!(next, self.drained.sequence);
        let broker = Broker {
            calls: AtomicUsize::new(0),
            ambiguous: false,
        };
        let published = feed
            .publish_next_ordered_broker_outbox(
                self.tenant,
                target.consumer_id,
                DESTINATION,
                &broker,
            )
            .await?
            .ok_or("missing new epoch publication")?;
        assert_eq!(
            published,
            ConsumerCursor {
                sequence: next,
                ..target
            }
        );
        assert_eq!(feed.continue_ordered_broker_epoch(&review).await?, target);
        assert_eq!(
            feed.ordered_scope_position(self.tenant, target.consumer_id)
                .await?,
            Some(next)
        );
        Ok(())
    }
}

struct RolloverExecutor {
    store: PostgresFeedStore,
    runtime: Handle,
    review: OrderedBrokerRollover,
}

impl AdminCommandExecutor for RolloverExecutor {
    fn safety_snapshot(&self, _: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.review.target_epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    fn execute(&self, _: &AdminAction) -> Result<ExecutionResult, AdminError> {
        self.runtime
            .block_on(self.store.continue_ordered_broker_epoch(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}
