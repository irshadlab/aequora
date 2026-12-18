use super::*;
use aequora_store_postgres::feed_store::{
    OrderedBrokerDisposition, OrderedBrokerReceiptRecovery, OrderedBrokerRollover,
    OrderedScopeEvent, PendingBrokerPublication,
};

pub(super) struct Case {
    tenant: TenantId,
    scopes: [SyncScopeId; 2],
    drained: ConsumerCursor,
    pending: ConsumerCursor,
    behind: ConsumerCursor,
    disposition: ConsumerCursor,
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
    for index in 0..4 {
        if index == 3 {
            policy.failure = ConsumerFailurePolicy::SkipWithAudit;
        }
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
    let behind = cursors[2].consumer_id;
    for cursor in cursors
        .iter_mut()
        .filter(|cursor| cursor.consumer_id != behind)
    {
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
    let interrupted = Broker {
        calls: AtomicUsize::new(0),
        ambiguous: true,
    };
    assert_eq!(
        feed.publish_next_ordered_broker_outbox(
            tenant,
            cursors[1].consumer_id,
            DESTINATION,
            &interrupted,
        )
        .await,
        Err(FeedError::StoreUnavailable)
    );
    Ok(Case {
        tenant,
        scopes,
        drained: cursors[0],
        pending: cursors[1],
        behind: cursors[2],
        disposition: cursors[3],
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
        verify_disposition(
            backend.pool().clone(),
            authority,
            self.tenant,
            self.pending,
            self.disposition,
            now,
        )
        .await?;
        let receipt = self.recover_receipt(backend, authority, now).await?;
        let rollover = review(self.pending);
        approve_rollover(pool.clone(), authority, rollover.clone(), now).await?;
        feed.recover_prior_ordered_broker_outbox(&receipt).await?;
        assert_eq!(
            feed.pending_prior_ordered_broker_outbox(
                self.tenant,
                self.pending.consumer_id,
                DESTINATION,
                self.pending.authority_epoch
            )
            .await?,
            None
        );
        let review = review(self.drained);
        assert_eq!(
            feed.continue_ordered_broker_epoch(&review).await,
            Err(FeedError::ResetNotAuthorized)
        );
        approve_rollover(pool, authority, review.clone(), now).await?;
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

    async fn recover_receipt(
        &self,
        backend: &SqlxPostgresBackend,
        authority: AuthorityCommitContext,
        now: u64,
    ) -> TestResult<OrderedBrokerReceiptRecovery> {
        let pool = backend.pool().clone();
        let feed = PostgresFeedStore::new(pool.clone(), authority);
        let (pending, attempt_id) = feed
            .pending_prior_ordered_broker_outbox(
                self.tenant,
                self.pending.consumer_id,
                DESTINATION,
                self.pending.authority_epoch,
            )
            .await?
            .ok_or("missing historical ordered publication")?;
        assert!(pending.attempting);
        let review = OrderedBrokerReceiptRecovery {
            tenant: self.tenant,
            boundary: pending.cursor,
            target_epoch: authority.epoch,
            destination: pending.destination,
            manifest: pending.manifest,
            attempt_id,
            receipt: BrokerReceipt {
                publication_id: "old-ordered-accepted".to_owned(),
                accepted_event_ids: pending.event_ids.into_iter().collect(),
                durable: true,
            },
            admin_operation_id: AdminOperationId::new(),
            authorized_by: "requester".to_owned(),
        };
        assert_eq!(
            feed.recover_prior_ordered_broker_outbox(&review).await,
            Err(FeedError::ResetNotAuthorized)
        );
        let mut wrong_attempt = review.clone();
        wrong_attempt.attempt_id = Some(uuid::Uuid::now_v7());
        assert_eq!(
            feed.recover_prior_ordered_broker_outbox(&wrong_attempt)
                .await,
            Err(FeedError::BrokerPublicationNotDurable)
        );
        let runtime = Handle::current();
        let approved = review.clone();
        tokio::task::spawn_blocking(move || {
            let admin = Arc::new(PostgresAdminStore::new(
                pool.clone(),
                authority,
                Runtime(runtime.clone()),
            ));
            let executor = Arc::new(ReceiptExecutor {
                store: PostgresFeedStore::new(pool, authority),
                runtime,
                review: approved.clone(),
            });
            let target = approved.admin_target()?;
            let id = approved.admin_operation_id;
            let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                approve_consumer_action(admin.clone(), executor, id, target, now)
            }));
            match interrupted {
                Err(panic) if panic.is::<BrokerCompletionInterrupted>() => {}
                Err(panic) => std::panic::resume_unwind(panic),
                Ok(result) => {
                    result?;
                    panic!("expected interruption after ordered receipt");
                }
            }
            let reviewer = principal("reviewer", now);
            let recovered = admin.recover_feed_completion(id, &reviewer, now)?;
            assert_eq!(recovered.status, AdminOperationStatus::Completed);
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .await?
        .map_err(|err| -> Box<dyn std::error::Error> { err })?;
        assert_eq!(
            feed.ordered_scope_position(self.tenant, self.pending.consumer_id)
                .await?,
            None
        );
        Ok(review)
    }
}

async fn verify_disposition(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    restricted: ConsumerCursor,
    eligible: ConsumerCursor,
    now: u64,
) -> TestResult {
    let store = PostgresFeedStore::new(pool.clone(), authority);
    let build = |pending: PendingBrokerPublication, attempt_id| OrderedBrokerDisposition {
        tenant,
        boundary: pending.cursor,
        target_epoch: authority.epoch,
        destination: pending.destination,
        manifest: pending.manifest,
        observed_attempt_id: attempt_id,
        provider_evidence_id: "provider-whole-publication-fence".to_owned(),
        reason: "reviewed non-delivery on old timeline".to_owned(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    let (pending, attempt) = store
        .pending_prior_ordered_broker_outbox(
            tenant,
            restricted.consumer_id,
            DESTINATION,
            restricted.authority_epoch,
        )
        .await?
        .ok_or("missing restricted head")?;
    assert_eq!(
        store
            .dispose_prior_ordered_broker_outbox(&build(pending, attempt))
            .await,
        Err(FeedError::UnsafeSkip)
    );
    let (pending, attempt) = store
        .pending_prior_ordered_broker_outbox(
            tenant,
            eligible.consumer_id,
            DESTINATION,
            eligible.authority_epoch,
        )
        .await?
        .ok_or("missing eligible head")?;
    let review = build(pending, attempt);
    assert_eq!(
        store.dispose_prior_ordered_broker_outbox(&review).await,
        Err(FeedError::ResetNotAuthorized)
    );
    let approved = review.clone();
    let runtime = Handle::current();
    let executor = Arc::new(DispositionExecutor {
        store: PostgresFeedStore::new(pool.clone(), authority),
        runtime: runtime.clone(),
        review: approved.clone(),
    });
    let reviewer_runtime = Runtime(runtime);
    let approval_pool = pool.clone();
    tokio::task::spawn_blocking(move || {
        let admin = Arc::new(PostgresAdminStore::new(
            approval_pool,
            authority,
            reviewer_runtime,
        ));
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

    store.dispose_prior_ordered_broker_outbox(&review).await?;
    assert_eq!(
        store
            .pending_prior_ordered_broker_outbox(
                tenant,
                eligible.consumer_id,
                DESTINATION,
                eligible.authority_epoch
            )
            .await?,
        None
    );
    let rollover = OrderedBrokerRollover {
        tenant,
        source: eligible,
        target_epoch: authority.epoch,
        destination: DESTINATION.to_owned(),
        admin_operation_id: AdminOperationId::new(),
        authorized_by: "requester".to_owned(),
    };
    approve_rollover(pool, authority, rollover, now).await?;
    assert_eq!(
        store
            .ordered_scope_position(tenant, eligible.consumer_id)
            .await?,
        Some(Sequence(0))
    );
    store.dispose_prior_ordered_broker_outbox(&review).await?;
    Ok(())
}

struct DispositionExecutor {
    store: PostgresFeedStore,
    runtime: Handle,
    review: OrderedBrokerDisposition,
}

impl AdminCommandExecutor for DispositionExecutor {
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
            .block_on(self.store.dispose_prior_ordered_broker_outbox(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(ExecutionResult {
            result_code: AdminResultCode::Applied,
            job_id: None,
            postcondition_verified: true,
        })
    }
}

async fn approve_rollover(
    pool: sqlx::PgPool,
    authority: AuthorityCommitContext,
    review: OrderedBrokerRollover,
    now: u64,
) -> TestResult {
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
    .map_err(|err| -> Box<dyn std::error::Error> { err })
}

struct ReceiptExecutor {
    store: PostgresFeedStore,
    runtime: Handle,
    review: OrderedBrokerReceiptRecovery,
}

impl AdminCommandExecutor for ReceiptExecutor {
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
            .block_on(self.store.recover_prior_ordered_broker_outbox(&self.review))
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        std::panic::panic_any(BrokerCompletionInterrupted)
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
