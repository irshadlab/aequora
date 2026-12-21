#[path = "support/promotion_admin_cases.rs"]
mod promotion_admin_cases;
use aequora_authority::{
    AuthorityCommitContext, AuthorityController, AuthorityError, AuthorityPromotionPlan,
    AuthorityPromotionPolicy, AuthorityRole, AuthorityRuntimeMode, AuthorityState, PromotionClass,
    PromotionEvidence, PromotionRequest, RecoveryVerification, TransitionReason,
};
use aequora_protocol::ChangeKind;
use aequora_store::{CommitOperation, CommitOutcome};
use aequora_store_postgres::epoch_witness::{
    PostgresEpochWitness, PromotionApproval, RestorePromotionApproval, activate_promotion, install,
    prepare_promotion, prepare_restore_promotion, record_epoch, reserve_next_epoch,
};
use aequora_store_postgres::{PostgresBackend, SqlxPostgresBackend};
use aequora_types::{
    ActorId, AuthorityEpoch, AuthorityId, AuthorityInstanceId, DeviceId, EntityId, EntityRef,
    EntityType, EntityVersion, EventId, HybridTimestamp, LineageContext, NodeId, OperationId,
    Sequence, SyncScopeId, TenantId,
};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

#[tokio::test]
async fn dedicated_postgres_witness_is_monotonic_and_fences_live_controllers()
-> Result<(), Box<dyn std::error::Error>> {
    let Ok(url) = std::env::var("AEQUORA_TEST_POSTGRES_WITNESS_URL") else {
        eprintln!("skipped: AEQUORA_TEST_POSTGRES_WITNESS_URL is unset");
        return Ok(());
    };
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await?;
    install(&pool).await?;
    install(&pool).await?;
    let id = AuthorityId::new();
    let age = Duration::from_secs(60);
    let mut witness = PostgresEpochWitness::new(pool.clone(), id, age)?;
    let registry = witness.registry();
    let mut state = AuthorityState::new(id, AuthorityInstanceId::new(), AuthorityRole::Primary, 1);
    state.runtime_mode = AuthorityRuntimeMode::Serving;
    let controller = AuthorityController::new(state, AuthorityPromotionPolicy::default())
        .with_epoch_registry(registry.clone());
    assert_eq!(
        controller.authorize_write(),
        Err(AuthorityError::ExternalEpochUnavailable)
    );
    assert!(witness.refresh().await.is_err());

    record_epoch(&pool, id, AuthorityEpoch::INITIAL).await?;
    assert_eq!(witness.refresh().await?, AuthorityEpoch::INITIAL);
    assert_eq!(registry.highest_epoch(AuthorityId::new()), None);
    assert_eq!(
        registry.record_epoch(id, AuthorityEpoch::new(2)?),
        Err(AuthorityError::ExternalEpochUnavailable)
    );
    let token = controller.authorize_write()?;

    let two = AuthorityEpoch::new(2)?;
    let three = AuthorityEpoch::new(3)?;
    let (_, highest) = tokio::join!(record_epoch(&pool, id, two), record_epoch(&pool, id, three));
    highest?;
    assert!(record_epoch(&pool, id, two).await.is_err());
    record_epoch(&pool, id, three).await?;
    assert_eq!(witness.refresh().await?, three);
    assert!(matches!(controller.verify_commit_context(token),
        Err(AuthorityError::AuthorityRollbackDetected { highest, .. }) if highest == three));

    let mut restarted = PostgresEpochWitness::new(pool.clone(), id, age)?;
    assert_eq!(restarted.refresh().await?, three);
    pool.close().await;
    assert!(restarted.refresh().await.is_err());
    assert_eq!(restarted.registry().highest_epoch(id), None);
    Ok(())
}

#[tokio::test]
async fn witness_reservations_are_serialized_and_replay_safe()
-> Result<(), Box<dyn std::error::Error>> {
    let Ok(url) = std::env::var("AEQUORA_TEST_POSTGRES_WITNESS_URL") else {
        eprintln!("skipped: AEQUORA_TEST_POSTGRES_WITNESS_URL is unset");
        return Ok(());
    };
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect(&url)
        .await?;
    install(&pool).await?;
    let id = AuthorityId::new();
    let baseline = AuthorityEpoch::new(3)?;
    let first = OperationId::new();
    let second = OperationId::new();
    assert!(
        reserve_next_epoch(&pool, id, first, baseline)
            .await
            .is_err()
    );
    record_epoch(&pool, id, baseline).await?;
    let (left, right) = tokio::join!(
        reserve_next_epoch(&pool, id, first, baseline),
        reserve_next_epoch(&pool, id, second, baseline)
    );
    let (winner, epoch) = match (left, right) {
        (Ok(epoch), Err(_)) => (first, epoch),
        (Err(_), Ok(epoch)) => (second, epoch),
        pair => panic!("exactly one epoch reservation should succeed: {pair:?}"),
    };
    assert_eq!(epoch, AuthorityEpoch::new(4)?);
    pool.close().await;

    let reopened = PgPoolOptions::new().connect(&url).await?;
    assert_eq!(
        reserve_next_epoch(&reopened, id, winner, baseline).await?,
        epoch
    );
    assert!(
        reserve_next_epoch(&reopened, id, winner, epoch)
            .await
            .is_err()
    );
    let latest = reserve_next_epoch(&reopened, id, OperationId::new(), epoch).await?;
    assert_eq!(latest, AuthorityEpoch::new(5)?);
    assert!(
        reserve_next_epoch(&reopened, id, winner, baseline)
            .await
            .is_err()
    );
    let mut witness = PostgresEpochWitness::new(reopened, id, Duration::from_secs(60))?;
    assert_eq!(witness.refresh().await?, latest);
    Ok(())
}

#[tokio::test]
async fn witnessed_restore_keeps_the_database_fence_through_tx_b()
-> Result<(), Box<dyn std::error::Error>> {
    let (Ok(witness_url), Ok(authority_url)) = (
        std::env::var("AEQUORA_TEST_POSTGRES_WITNESS_URL"),
        std::env::var("AEQUORA_TEST_POSTGRES_RECOVERY_URL"),
    ) else {
        eprintln!("skipped: dedicated witness and recovery URLs are required");
        return Ok(());
    };
    let pool = PgPoolOptions::new().connect(&witness_url).await?;
    install(&pool).await?;
    let backend = SqlxPostgresBackend::connect(&authority_url, 4).await?;
    let id = AuthorityId::new();
    let mut old = AuthorityState::new(id, AuthorityInstanceId::new(), AuthorityRole::Primary, 1);
    old.runtime_mode = AuthorityRuntimeMode::Serving;
    backend.initialize_authority_state(old).await?;
    record_epoch(&pool, id, old.epoch).await?;
    let mut witness = PostgresEpochWitness::new(pool.clone(), id, Duration::from_secs(60))?;
    witness.refresh().await?;
    let controller = AuthorityController::new(old, AuthorityPromotionPolicy::default())
        .with_epoch_registry(witness.registry());
    let old_token = controller.authorize_write()?;
    verify_tx_b_holds_the_authority_lock(&backend, old_token).await?;
    assert!(backend.commit_operation(commit(None)?).await.is_err());

    let highest = AuthorityEpoch::new(3)?;
    record_epoch(&pool, id, highest).await?;
    let approval = RestorePromotionApproval {
        operation_id: OperationId::new(),
        expected_witness_epoch: highest,
        plan: AuthorityPromotionPlan {
            current: old,
            policy: AuthorityPromotionPolicy::default(),
            request: restore_request(),
            old_final_sequence: Some(Sequence(1)),
            new_base_sequence: Sequence(1),
        },
    };
    let epoch = verify_restore_approval_retry(&backend, &pool, &mut witness, approval).await?;
    let provisional = controller.promote_to_recorded_epoch(
        restore_request(),
        Some(Sequence(1)),
        Sequence(1),
        epoch,
    )?;
    let mut wrong_origin = provisional.transition;
    wrong_origin.old_epoch = AuthorityEpoch::new(2)?;
    assert!(
        backend
            .record_restore_epoch_transition(old, provisional.state, wrong_origin)
            .await
            .is_err()
    );
    let (first, retry) = tokio::join!(
        prepare_restore_promotion(&backend, &pool, approval),
        prepare_restore_promotion(&backend, &pool, approval),
    );
    let outcome = first?;
    assert_eq!(retry?, outcome);
    assert_eq!(outcome.state.epoch, epoch);
    assert_eq!(backend.load_authority_state().await?, Some(outcome.state));
    assert!(
        backend
            .commit_operation(commit(Some(old_token))?)
            .await
            .is_err()
    );
    assert!(controller.authorize_write().is_err());

    let verified = recovery_verification();
    let incomplete = RecoveryVerification {
        journal_consistent: false,
        ..verified
    };
    assert!(
        backend
            .complete_restore_recovery(outcome.state, incomplete, witness.registry(), 3)
            .await
            .is_err()
    );
    assert_eq!(backend.load_authority_state().await?, Some(outcome.state));
    let serving = backend
        .complete_restore_recovery(outcome.state, verified, witness.registry(), 3)
        .await?;
    assert_eq!(
        backend
            .complete_restore_recovery(outcome.state, verified, witness.registry(), 3)
            .await?,
        serving
    );
    assert_eq!(backend.load_authority_state().await?, Some(serving));
    assert_eq!(
        prepare_restore_promotion(&backend, &pool, approval).await?,
        outcome
    );
    assert_eq!(backend.load_authority_state().await?, Some(serving));
    let new_controller = AuthorityController::new(serving, AuthorityPromotionPolicy::default())
        .with_epoch_registry(witness.registry());
    let result = backend
        .commit_operation(commit(Some(new_controller.authorize_write()?))?)
        .await?;
    assert!(matches!(result, CommitOutcome::Applied(_)));
    verify_other_promotion_classes(&backend, &pool, serving).await?;
    Ok(())
}

fn approval_for(
    current: AuthorityState,
    class: PromotionClass,
    lossless: bool,
) -> PromotionApproval {
    let mut request = restore_request();
    request.class = class;
    request.reason = if class == PromotionClass::NewAuthorityMigration {
        TransitionReason::PlannedMigration
    } else {
        TransitionReason::RegionFailover
    };
    request.created_at_unix_ms = current.updated_at_unix_ms + 1;
    request.allow_data_loss = !lossless;
    if lossless {
        request.evidence = PromotionEvidence {
            old_primary_externally_fenced: true,
            replication_lag: Some(0),
            journal_continuity: true,
            operation_ledger_continuity: true,
            audit_continuity: true,
            authority_metadata_continuity: true,
            scope_metadata_continuity: true,
            snapshot_catalog_consistent: true,
            governance_reconciled: true,
            side_effect_status_known: true,
        };
    }
    PromotionApproval {
        operation_id: OperationId::new(),
        expected_witness_epoch: current.epoch,
        plan: AuthorityPromotionPlan {
            current,
            policy: AuthorityPromotionPolicy::default(),
            request,
            old_final_sequence: Some(Sequence(1)),
            new_base_sequence: Sequence(1),
        },
    }
}

async fn verify_other_promotion_classes(
    backend: &SqlxPostgresBackend,
    pool: &sqlx::PgPool,
    original: AuthorityState,
) -> Result<(), Box<dyn std::error::Error>> {
    let approval = approval_for(original, PromotionClass::LosslessContinuation, true);
    let competing = approval_for(original, PromotionClass::LosslessContinuation, true);
    verify_same_epoch_reservation_survives_candidate_failure(backend, pool, approval, competing)
        .await?;
    let (first, second) = tokio::join!(
        prepare_promotion(backend, pool, approval),
        prepare_promotion(backend, pool, competing),
    );
    let outcome = first?;
    assert!(second.is_err(), "competing approval unexpectedly succeeded");
    assert_eq!(outcome.state.epoch, original.epoch);
    assert!(outcome.state.fence_token > original.fence_token);
    assert_eq!(
        outcome.state.runtime_mode,
        AuthorityRuntimeMode::ReadOnlyVerification
    );
    assert_eq!(prepare_promotion(backend, pool, approval).await?, outcome);
    let old_writer = AuthorityController::new(original, AuthorityPromotionPolicy::default())
        .authorize_write()?;
    assert!(
        backend
            .commit_operation(commit(Some(old_writer))?)
            .await
            .is_err()
    );

    let mut changed = approval;
    changed.plan.new_base_sequence = Sequence(2);
    assert!(prepare_promotion(backend, pool, changed).await.is_err());
    let mut forged = outcome;
    forged.transition.new_base_sequence = Sequence(2);
    let activated_at = outcome.state.updated_at_unix_ms + 1;
    assert!(
        activate_promotion(backend, pool, forged, recovery_verification(), activated_at)
            .await
            .is_err()
    );
    assert!(
        activate_promotion(
            backend,
            pool,
            outcome,
            RecoveryVerification::default(),
            activated_at
        )
        .await
        .is_err()
    );
    let current = verify_host_orchestration(backend, pool, approval, activated_at).await?;
    assert_eq!(
        activate_promotion(
            backend,
            pool,
            outcome,
            recovery_verification(),
            activated_at
        )
        .await?,
        current
    );

    verify_migration_and_lossy_promotions(backend, pool, current).await?;
    assert!(
        activate_promotion(
            backend,
            pool,
            outcome,
            recovery_verification(),
            activated_at
        )
        .await
        .is_err()
    );
    promotion_admin_cases::verify_admin_promotions(backend, pool).await?;
    Ok(())
}

struct SimulatedPromotionHost {
    invalid_fence: bool,
    invalid_switch: bool,
    invalid_candidate: bool,
}
#[async_trait::async_trait]
impl aequora_authority::promotion_control::PromotionControlProvider for SimulatedPromotionHost {
    async fn fence_previous_writer(
        &self,
        approval: PromotionApproval,
    ) -> Result<
        aequora_store_postgres::epoch_witness::PhysicalFenceReceipt,
        aequora_authority::promotion_control::PromotionControlError,
    > {
        Ok(
            aequora_store_postgres::epoch_witness::PhysicalFenceReceipt {
                operation_id: approval.operation_id,
                previous: approval.plan.current,
                evidence_digest: if self.invalid_fence { [0; 32] } else { [3; 32] },
            },
        )
    }
    async fn verify_candidate(
        &self,
        candidate: aequora_authority::PromotionOutcome,
    ) -> Result<
        aequora_authority::promotion_control::CandidateVerificationReceipt,
        aequora_authority::promotion_control::PromotionControlError,
    > {
        Ok(
            aequora_authority::promotion_control::CandidateVerificationReceipt {
                candidate,
                verification: recovery_verification(),
                evidence_digest: if self.invalid_candidate {
                    [0; 32]
                } else {
                    [5; 32]
                },
            },
        )
    }
    async fn switch_traffic(
        &self,
        request: aequora_authority::promotion_control::TrafficSwitchRequest,
    ) -> Result<
        aequora_store_postgres::epoch_witness::TrafficSwitchReceipt,
        aequora_authority::promotion_control::PromotionControlError,
    > {
        Ok(
            aequora_store_postgres::epoch_witness::TrafficSwitchReceipt {
                operation_id: request.operation_id,
                serving: request.serving,
                evidence_digest: if self.invalid_switch {
                    [0; 32]
                } else {
                    [4; 32]
                },
            },
        )
    }
}
async fn verify_host_orchestration(
    backend: &SqlxPostgresBackend,
    pool: &sqlx::PgPool,
    approval: PromotionApproval,
    activated_at: u64,
) -> Result<AuthorityState, Box<dyn std::error::Error>> {
    use aequora_store_postgres::epoch_witness::{ProviderPromotionHost, orchestrate_promotion};
    assert!(
        orchestrate_promotion(
            backend,
            pool,
            approval,
            activated_at,
            &ProviderPromotionHost(SimulatedPromotionHost {
                invalid_fence: true,
                invalid_switch: false,
                invalid_candidate: false
            })
        )
        .await
        .is_err()
    );
    assert!(
        orchestrate_promotion(
            backend,
            pool,
            approval,
            activated_at,
            &ProviderPromotionHost(SimulatedPromotionHost {
                invalid_fence: false,
                invalid_switch: false,
                invalid_candidate: true
            })
        )
        .await
        .is_err()
    );
    assert!(
        orchestrate_promotion(
            backend,
            pool,
            approval,
            activated_at,
            &ProviderPromotionHost(SimulatedPromotionHost {
                invalid_fence: false,
                invalid_switch: true,
                invalid_candidate: false
            })
        )
        .await
        .is_err()
    );
    let host = ProviderPromotionHost(SimulatedPromotionHost {
        invalid_fence: false,
        invalid_switch: false,
        invalid_candidate: false,
    });
    let state = orchestrate_promotion(backend, pool, approval, activated_at, &host).await?;
    assert_eq!(
        orchestrate_promotion(backend, pool, approval, activated_at, &host).await?,
        state
    );
    let proof:bool=sqlx::query_scalar("SELECT traffic_receipt IS NOT NULL FROM aequora_promotion_host_receipts WHERE operation_id=$1").bind(approval.operation_id.as_uuid()).fetch_one(backend.pool()).await?;
    assert!(proof);
    Ok(state)
}

async fn verify_same_epoch_reservation_survives_candidate_failure(
    backend: &SqlxPostgresBackend,
    pool: &sqlx::PgPool,
    approval: PromotionApproval,
    competing: PromotionApproval,
) -> Result<(), Box<dyn std::error::Error>> {
    sqlx::query(
        "ALTER TABLE aequora_authority_state ADD CONSTRAINT test_lossless_candidate_failure
         CHECK (runtime_mode <> 'read_only_verification')",
    )
    .execute(backend.pool())
    .await?;
    assert!(prepare_promotion(backend, pool, approval).await.is_err());
    sqlx::query(
        "ALTER TABLE aequora_authority_state DROP CONSTRAINT test_lossless_candidate_failure",
    )
    .execute(backend.pool())
    .await?;
    assert!(prepare_promotion(backend, pool, competing).await.is_err());
    assert_eq!(
        backend.load_authority_state().await?,
        Some(approval.plan.current)
    );
    Ok(())
}

async fn verify_migration_and_lossy_promotions(
    backend: &SqlxPostgresBackend,
    pool: &sqlx::PgPool,
    mut current: AuthorityState,
) -> Result<(), Box<dyn std::error::Error>> {
    for (class, lossless) in [
        (PromotionClass::NewAuthorityMigration, true),
        (PromotionClass::PotentialDataLoss, false),
        (PromotionClass::NewAuthorityMigration, false),
    ] {
        let approval = approval_for(current, class, lossless);
        let outcome = prepare_promotion(backend, pool, approval).await?;
        let expected_epoch = if lossless {
            current.epoch
        } else {
            current.epoch.checked_next().ok_or("epoch exhausted")?
        };
        assert_eq!(outcome.state.epoch, expected_epoch);
        current = activate_promotion(
            backend,
            pool,
            outcome,
            recovery_verification(),
            outcome.state.updated_at_unix_ms + 1,
        )
        .await?;
        assert_eq!(current.runtime_mode, AuthorityRuntimeMode::Serving);
    }
    Ok(())
}

async fn verify_restore_approval_retry(
    backend: &SqlxPostgresBackend,
    pool: &sqlx::PgPool,
    witness: &mut PostgresEpochWitness,
    approval: RestorePromotionApproval,
) -> Result<AuthorityEpoch, Box<dyn std::error::Error>> {
    let mut unfenced = approval;
    unfenced.plan.request.evidence.old_primary_externally_fenced = false;
    assert!(
        prepare_restore_promotion(backend, pool, unfenced)
            .await
            .is_err()
    );
    let mut overflow = approval;
    overflow.plan.new_base_sequence = Sequence(u64::MAX);
    assert!(
        prepare_restore_promotion(backend, pool, overflow)
            .await
            .is_err()
    );
    assert_eq!(witness.refresh().await?, approval.expected_witness_epoch);

    sqlx::query(
        "ALTER TABLE aequora_authority_state ADD CONSTRAINT test_restore_failure
         CHECK (authority_epoch < 4)",
    )
    .execute(backend.pool())
    .await?;
    assert!(
        prepare_restore_promotion(backend, pool, approval)
            .await
            .is_err()
    );
    assert_eq!(
        backend.load_authority_state().await?,
        Some(approval.plan.current)
    );
    let epoch = AuthorityEpoch::new(4)?;
    assert_eq!(witness.refresh().await?, epoch);
    sqlx::query("ALTER TABLE aequora_authority_state DROP CONSTRAINT test_restore_failure")
        .execute(backend.pool())
        .await?;

    let mut changed = approval;
    changed.plan.new_base_sequence = Sequence(2);
    assert!(
        prepare_restore_promotion(backend, pool, changed)
            .await
            .is_err()
    );
    assert_eq!(
        backend.load_authority_state().await?,
        Some(approval.plan.current)
    );
    Ok(epoch)
}

async fn verify_tx_b_holds_the_authority_lock(
    backend: &SqlxPostgresBackend,
    context: AuthorityCommitContext,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut writer = backend.pool().begin().await?;
    let change = commit(Some(context))?;
    let outcome =
        SqlxPostgresBackend::publish_in_transaction(&mut writer, &change, &change.payload).await?;
    assert!(matches!(outcome, CommitOutcome::Applied(_)));
    let mut transition = backend.pool().begin().await?;
    sqlx::query("SET LOCAL lock_timeout = '100ms'")
        .execute(&mut *transition)
        .await?;
    let result = sqlx::query(
        "UPDATE aequora_authority_state SET updated_at_unix_ms=updated_at_unix_ms+1 WHERE singleton=TRUE"
    ).execute(&mut *transition).await;
    assert!(
        matches!(result, Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03"))
    );
    transition.rollback().await?;
    writer.commit().await?;
    Ok(())
}

fn commit(
    authority: Option<AuthorityCommitContext>,
) -> Result<CommitOperation, aequora_types::ValueError> {
    let payload = b"witnessed transition".to_vec();
    Ok(CommitOperation {
        authority,
        operation_id: OperationId::new(),
        event_id: EventId::new(),
        operation_lineage: LineageContext::root(),
        actor_id: ActorId::new(),
        device_id: DeviceId::new(),
        operation_kind: 1,
        tenant_id: TenantId::new(),
        scope_id: SyncScopeId::new(),
        entity: EntityRef {
            entity_type: EntityType::new(1)?,
            entity_id: EntityId::new(),
        },
        expected_version: None,
        next_version: EntityVersion::INITIAL,
        change_kind: ChangeKind::Upsert,
        command_digest: *blake3::hash(&payload).as_bytes(),
        payload,
        timestamp: HybridTimestamp {
            physical_ms: 1,
            logical: 0,
            node: NodeId::new(),
        },
    })
}

fn restore_request() -> PromotionRequest {
    PromotionRequest {
        class: PromotionClass::RestoredTimeline,
        reason: TransitionReason::PointInTimeRestore,
        evidence: PromotionEvidence {
            old_primary_externally_fenced: true,
            replication_lag: None,
            journal_continuity: false,
            operation_ledger_continuity: false,
            audit_continuity: false,
            authority_metadata_continuity: false,
            scope_metadata_continuity: false,
            snapshot_catalog_consistent: false,
            governance_reconciled: true,
            side_effect_status_known: true,
        },
        allow_data_loss: true,
        manually_approved: true,
        new_instance_id: AuthorityInstanceId::new(),
        created_at_unix_ms: 2,
    }
}

fn recovery_verification() -> RecoveryVerification {
    RecoveryVerification {
        authority_metadata_valid: true,
        journal_consistent: true,
        operation_ledger_consistent: true,
        audit_chain_valid: true,
        governance_reconciled: true,
        scope_metadata_valid: true,
        snapshot_strategy_ready: true,
        side_effect_status_known: true,
        external_epoch_valid: true,
    }
}
