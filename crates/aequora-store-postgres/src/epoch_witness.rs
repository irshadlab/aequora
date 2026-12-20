//! Epoch witness storage for a PostgreSQL control plane outside the authority restore boundary.

use crate::{SqlxPostgresBackend, authority_state_from_row, postgres_error, to_i64};
use aequora_authority::{
    AuthorityController, AuthorityError, AuthorityRuntimeMode, AuthorityState,
    ExternalEpochRegistry, InMemoryEpochRegistry, PromotionClass, PromotionOutcome,
    RecoveryVerification,
};
use aequora_store::StoreError;
use aequora_types::{AuthorityEpoch, AuthorityId, AuthorityTransitionId, OperationId};
use sqlx::types::Uuid;
use sqlx::{PgPool, Postgres, Transaction};
use std::{
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

/// Creates the witness schema using the control-plane administrator's pool.
///
/// # Errors
/// Returns a storage error if schema installation cannot commit.
pub async fn install(pool: &PgPool) -> Result<(), StoreError> {
    let mut transaction = pool.begin().await.map_err(postgres_error)?;
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('aequora-epoch-witness-schema-v1', 0))",
    )
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query("CREATE SCHEMA IF NOT EXISTS aequora_epoch_witness")
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS aequora_epoch_witness.authority_epochs (
            authority_id uuid PRIMARY KEY CHECK (authority_id <> '00000000-0000-0000-0000-000000000000'),
            highest_epoch bigint NOT NULL CHECK (highest_epoch > 0)
        )",
    )
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS aequora_epoch_witness.epoch_reservations (
            authority_id uuid NOT NULL REFERENCES aequora_epoch_witness.authority_epochs,
            operation_id uuid NOT NULL CHECK (operation_id <> '00000000-0000-0000-0000-000000000000'),
            reserved_epoch bigint NOT NULL CHECK (reserved_epoch > 1),
            PRIMARY KEY (authority_id, operation_id),
            UNIQUE (authority_id, reserved_epoch)
        )",
    )
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query(
        "ALTER TABLE aequora_epoch_witness.epoch_reservations
         ADD COLUMN IF NOT EXISTS restore_approval_digest bytea
         CHECK (octet_length(restore_approval_digest) = 32)",
    )
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS aequora_epoch_witness.same_epoch_promotions (
            authority_id uuid NOT NULL REFERENCES aequora_epoch_witness.authority_epochs,
            authority_epoch bigint NOT NULL CHECK (authority_epoch > 0),
            operation_id uuid NOT NULL CHECK (operation_id <> '00000000-0000-0000-0000-000000000000'),
            new_fence bigint NOT NULL CHECK (new_fence > 0),
            new_instance uuid NOT NULL,
            approval_digest bytea NOT NULL CHECK (octet_length(approval_digest) = 32),
            PRIMARY KEY (authority_id, operation_id),
            UNIQUE (authority_id, authority_epoch, new_fence)
        )",
    )
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    transaction.commit().await.map_err(postgres_error)
}

/// Seeds or reconciles the high-water mark against known epochs using a control-plane writer.
/// For epoch-changing promotions with a stable approval identity, use [`reserve_next_epoch`].
///
/// # Errors
/// Rejects unbound identities, invalid epochs, epoch regressions, and storage failures.
pub async fn record_epoch(
    pool: &PgPool,
    authority_id: AuthorityId,
    epoch: AuthorityEpoch,
) -> Result<(), StoreError> {
    validate_authority_id(authority_id)?;
    if epoch.get() == 0 {
        return Err(StoreError::permanent("invalid witness epoch"));
    }
    let epoch_value = to_i64(epoch.get(), "witness epoch")?;
    let mut transaction = begin_witness_write(pool).await?;
    let stored: i64 = sqlx::query_scalar(
        "INSERT INTO aequora_epoch_witness.authority_epochs AS witness (authority_id, highest_epoch)
         VALUES ($1, $2)
         ON CONFLICT (authority_id) DO UPDATE SET
             highest_epoch = GREATEST(witness.highest_epoch, EXCLUDED.highest_epoch)
         RETURNING highest_epoch",
    )
    .bind(authority_id.as_uuid())
    .bind(epoch_value)
    .fetch_one(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    if stored != epoch_value {
        return Err(rollback(epoch, decode_epoch(stored)?));
    }
    transaction.commit().await.map_err(postgres_error)
}

/// Reserves the next epoch for an approved promotion and atomically moves the witness forward.
///
/// The control plane supplies the last witnessed epoch and a stable approval operation ID.
/// The returned epoch must still be used with the normal fencing and promotion checks.
///
/// # Errors
/// Rejects missing or stale witness state, reuse of the operation ID with changed input,
/// a reservation superseded by a later epoch, and storage or epoch exhaustion.
pub async fn reserve_next_epoch(
    pool: &PgPool,
    authority_id: AuthorityId,
    operation_id: OperationId,
    expected_highest: AuthorityEpoch,
) -> Result<AuthorityEpoch, StoreError> {
    reserve_epoch(pool, authority_id, operation_id, expected_highest, None).await
}

async fn reserve_epoch(
    pool: &PgPool,
    authority_id: AuthorityId,
    operation_id: OperationId,
    expected_highest: AuthorityEpoch,
    approval_digest: Option<&[u8]>,
) -> Result<AuthorityEpoch, StoreError> {
    validate_authority_id(authority_id)?;
    if operation_id.as_uuid().is_nil() || expected_highest.get() == 0 {
        return Err(StoreError::permanent(
            "invalid epoch reservation identity or baseline",
        ));
    }
    let next = expected_highest
        .checked_next()
        .ok_or_else(|| StoreError::permanent("witness epoch exhausted"))?;
    let next_value = to_i64(next.get(), "reserved witness epoch")?;
    let mut transaction = begin_witness_write(pool).await?;
    let highest = lock_witness_epoch(&mut transaction, authority_id).await?;
    if same_epoch_approval(&mut transaction, authority_id, operation_id)
        .await?
        .is_some()
    {
        return Err(StoreError::permanent(
            "approval operation already preserves an epoch",
        ));
    }
    let reserved: Option<(i64, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT reserved_epoch, restore_approval_digest FROM aequora_epoch_witness.epoch_reservations
         WHERE authority_id = $1 AND operation_id = $2",
    )
    .bind(authority_id.as_uuid())
    .bind(operation_id.as_uuid())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    if let Some((reserved, stored_digest)) = reserved {
        if reserved != next_value || stored_digest.as_deref() != approval_digest {
            return Err(StoreError::permanent(
                "epoch reservation operation reused with a different baseline or approval",
            ));
        }
        if highest != next {
            return Err(StoreError::leadership_lost(
                "epoch reservation has been superseded",
            ));
        }
        transaction.commit().await.map_err(postgres_error)?;
        return Ok(next);
    }
    if highest != expected_highest {
        return Err(StoreError::leadership_lost(
            "epoch reservation baseline is stale",
        ));
    }
    sqlx::query(
        "INSERT INTO aequora_epoch_witness.epoch_reservations
         (authority_id, operation_id, reserved_epoch, restore_approval_digest)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(authority_id.as_uuid())
    .bind(operation_id.as_uuid())
    .bind(next_value)
    .bind(approval_digest)
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query(
        "UPDATE aequora_epoch_witness.authority_epochs SET highest_epoch = $2
         WHERE authority_id = $1",
    )
    .bind(authority_id.as_uuid())
    .bind(next_value)
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    transaction.commit().await.map_err(postgres_error)?;
    Ok(next)
}

pub use aequora_authority::promotion_control::{
    PhysicalFenceReceipt, PromotionApproval, TrafficSwitchReceipt,
};
use aequora_authority::promotion_control::{PromotionControlProvider, TrafficSwitchRequest};

/// Approval accepted by the restore-only entry point.
pub type RestorePromotionApproval = PromotionApproval;

/// Reserves the witnessed epoch and records the restore in read-only verification.
///
/// The witness pool must belong to an independent control plane. The host authenticates the
/// approval and performs physical fencing before calling this function. If the candidate write
/// fails, retry with the same approval. Activation is a separate verified operation. Replaying
/// after activation returns the original preparation outcome and leaves serving mode intact.
///
/// # Errors
/// Rejects missing approval or fencing evidence, stale candidates or witnesses, changed
/// approval input, superseded reservations, and storage failures.
pub async fn prepare_restore_promotion(
    backend: &SqlxPostgresBackend,
    witness: &PgPool,
    approval: RestorePromotionApproval,
) -> Result<PromotionOutcome, StoreError> {
    if approval.plan.request.class != PromotionClass::RestoredTimeline {
        return Err(StoreError::permanent(
            "restore requires a restored-timeline plan",
        ));
    }
    prepare_promotion(backend, witness, approval).await
}

/// Records a host-approved promotion in read-only verification for any promotion class.
///
/// Exact continuation reserves a new fence on the same epoch. Lossy promotion and restore
/// reserve a new epoch. The host must supply authenticated approval and physical fencing.
///
/// # Errors
/// Rejects unsafe plans, conflicting approvals, stale witness or candidate state, and database
/// failures. Retry a reserved promotion with its original approval.
pub async fn prepare_promotion(
    backend: &SqlxPostgresBackend,
    witness: &PgPool,
    approval: PromotionApproval,
) -> Result<PromotionOutcome, StoreError> {
    let plan = approval.plan;
    if !plan.request.evidence.old_primary_externally_fenced
        || !plan.request.manually_approved
        || approval.operation_id.as_uuid().is_nil()
        || plan.request.new_instance_id == plan.current.instance_id
        || plan.request.new_instance_id.as_uuid().is_nil()
        || plan.request.created_at_unix_ms < plan.current.updated_at_unix_ms
        || approval.expected_witness_epoch < plan.current.epoch
    {
        return Err(StoreError::permanent("invalid approved promotion plan"));
    }
    let preview = plan
        .evaluate()
        .map_err(|error| StoreError::permanent(error.to_string()))?;
    to_i64(preview.state.fence_token.get(), "restore fence token")?;
    to_i64(plan.request.created_at_unix_ms, "restore timestamp")?;
    to_i64(plan.new_base_sequence.0, "restore base sequence")?;
    if let Some(sequence) = plan.old_final_sequence {
        to_i64(sequence.0, "restore final sequence")?;
    }
    let authority_id = plan.current.authority_id;
    let transition_id = AuthorityTransitionId::from_uuid(approval.operation_id.as_uuid());
    let candidate = backend.load_authority_state().await?;
    if candidate != Some(plan.current)
        && !candidate.is_some_and(|state| {
            state.authority_id == authority_id && state.transition_id == transition_id
        })
    {
        return Err(StoreError::leadership_lost("promotion candidate is stale"));
    }

    let bytes = postcard::to_allocvec(&plan)
        .map_err(|_| StoreError::permanent("cannot encode promotion approval"))?;
    let mut digest = blake3::Hasher::new();
    digest.update(if plan.request.class == PromotionClass::RestoredTimeline {
        b"aequora-restore-promotion-approval-v1"
    } else {
        b"aequora-authority-promotion-approval-v1"
    });
    digest.update(&bytes);
    let digest = digest.finalize();
    let epoch = if preview.state.epoch == plan.current.epoch {
        reserve_same_epoch_promotion(witness, approval, preview.state, digest.as_bytes()).await?;
        plan.current.epoch
    } else {
        reserve_epoch(
            witness,
            authority_id,
            approval.operation_id,
            approval.expected_witness_epoch,
            Some(digest.as_bytes()),
        )
        .await?
    };

    // Serialize the candidate CAS against any subsequent witness allocation.
    let mut guard = witness.begin().await.map_err(postgres_error)?;
    let view = InMemoryEpochRegistry::default();
    view.record_epoch(authority_id, epoch)
        .map_err(|error| StoreError::leadership_lost(error.to_string()))?;
    let mut outcome = AuthorityController::new(plan.current, plan.policy)
        .with_epoch_registry(Arc::new(view))
        .promote_to_recorded_epoch(
            plan.request,
            plan.old_final_sequence,
            plan.new_base_sequence,
            epoch,
        )
        .map_err(|error| StoreError::leadership_lost(error.to_string()))?;
    outcome.state.transition_id = transition_id;
    outcome.transition.transition_id = transition_id;
    require_current_promotion(&mut guard, outcome).await?;

    if let Err(error) = backend
        .persist_authority_transition(plan.current, outcome.state, outcome.transition)
        .await
        && !prepared_promotion_matches(backend, outcome).await?
    {
        return Err(error);
    }
    guard.commit().await.map_err(postgres_error)?;
    Ok(outcome)
}

/// Activates an approved candidate after all recovery checks pass under the current witness.
///
/// # Errors
/// Rejects missing transition evidence, a superseded approval, failed verification, or a
/// candidate whose durable authority state has moved on.
pub async fn activate_promotion(
    backend: &SqlxPostgresBackend,
    witness: &PgPool,
    outcome: PromotionOutcome,
    verification: RecoveryVerification,
    updated_at_unix_ms: u64,
) -> Result<AuthorityState, StoreError> {
    let mut guard = witness.begin().await.map_err(postgres_error)?;
    require_current_promotion(&mut guard, outcome).await?;
    if !prepared_promotion_matches(backend, outcome).await? {
        return Err(StoreError::leadership_lost(
            "candidate has no matching promotion receipt",
        ));
    }
    let view = InMemoryEpochRegistry::default();
    view.record_epoch(outcome.state.authority_id, outcome.state.epoch)
        .map_err(|error| StoreError::leadership_lost(error.to_string()))?;
    let serving = backend
        .complete_authority_recovery(
            outcome.state,
            verification,
            Arc::new(view),
            updated_at_unix_ms,
        )
        .await?;
    guard.commit().await.map_err(postgres_error)?;
    Ok(serving)
}

async fn lock_witness_epoch(
    transaction: &mut Transaction<'_, Postgres>,
    authority_id: AuthorityId,
) -> Result<AuthorityEpoch, StoreError> {
    let highest = sqlx::query_scalar(
        "SELECT highest_epoch FROM aequora_epoch_witness.authority_epochs
         WHERE authority_id = $1 FOR UPDATE",
    )
    .bind(authority_id.as_uuid())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)?
    .ok_or_else(|| StoreError::transient("authority has no recorded witness epoch"))?;
    decode_epoch(highest)
}

async fn same_epoch_approval(
    transaction: &mut Transaction<'_, Postgres>,
    authority_id: AuthorityId,
    operation_id: OperationId,
) -> Result<Option<Vec<u8>>, StoreError> {
    sqlx::query_scalar(
        "SELECT approval_digest FROM aequora_epoch_witness.same_epoch_promotions
         WHERE authority_id = $1 AND operation_id = $2",
    )
    .bind(authority_id.as_uuid())
    .bind(operation_id.as_uuid())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)
}

async fn same_epoch_head(
    transaction: &mut Transaction<'_, Postgres>,
    authority_id: AuthorityId,
    epoch: AuthorityEpoch,
) -> Result<Option<(Uuid, i64, Uuid)>, StoreError> {
    sqlx::query_as(
        "SELECT operation_id, new_fence, new_instance
         FROM aequora_epoch_witness.same_epoch_promotions
         WHERE authority_id = $1 AND authority_epoch = $2
         ORDER BY new_fence DESC LIMIT 1",
    )
    .bind(authority_id.as_uuid())
    .bind(to_i64(epoch.get(), "promotion epoch")?)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)
}

async fn epoch_promotion_id(
    transaction: &mut Transaction<'_, Postgres>,
    authority_id: AuthorityId,
    epoch: AuthorityEpoch,
) -> Result<Option<Uuid>, StoreError> {
    sqlx::query_scalar(
        "SELECT operation_id FROM aequora_epoch_witness.epoch_reservations
         WHERE authority_id = $1 AND reserved_epoch = $2 AND restore_approval_digest IS NOT NULL",
    )
    .bind(authority_id.as_uuid())
    .bind(to_i64(epoch.get(), "promotion epoch")?)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)
}

async fn reserve_same_epoch_promotion(
    witness: &PgPool,
    approval: PromotionApproval,
    replacement: AuthorityState,
    digest: &[u8; 32],
) -> Result<(), StoreError> {
    let current = approval.plan.current;
    let mut transaction = begin_witness_write(witness).await?;
    let highest = lock_witness_epoch(&mut transaction, current.authority_id).await?;
    if highest != current.epoch || highest != approval.expected_witness_epoch {
        return Err(StoreError::leadership_lost(
            "same-epoch promotion requires the current epoch",
        ));
    }
    if let Some(existing) = same_epoch_approval(
        &mut transaction,
        current.authority_id,
        approval.operation_id,
    )
    .await?
    {
        if existing.as_slice() != digest {
            return Err(StoreError::permanent(
                "promotion operation reused with a different approval",
            ));
        }
        return transaction.commit().await.map_err(postgres_error);
    }
    let epoch_operation: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_epoch_witness.epoch_reservations
         WHERE authority_id = $1 AND operation_id = $2)",
    )
    .bind(current.authority_id.as_uuid())
    .bind(approval.operation_id.as_uuid())
    .fetch_one(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    if epoch_operation {
        return Err(StoreError::permanent(
            "approval operation already reserved a new epoch",
        ));
    }
    if let Some((id, fence, instance)) =
        same_epoch_head(&mut transaction, current.authority_id, current.epoch).await?
    {
        if id != current.transition_id.as_uuid()
            || fence != to_i64(current.fence_token.get(), "expected promotion fence")?
            || instance != current.instance_id.as_uuid()
        {
            return Err(StoreError::leadership_lost(
                "same-epoch promotion baseline is stale",
            ));
        }
    } else if epoch_promotion_id(&mut transaction, current.authority_id, current.epoch)
        .await?
        .is_some_and(|id| id != current.transition_id.as_uuid())
    {
        return Err(StoreError::leadership_lost(
            "candidate does not match the epoch promotion",
        ));
    }
    sqlx::query(
        "INSERT INTO aequora_epoch_witness.same_epoch_promotions
         (authority_id, authority_epoch, operation_id, new_fence, new_instance, approval_digest)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(current.authority_id.as_uuid())
    .bind(to_i64(current.epoch.get(), "promotion epoch")?)
    .bind(approval.operation_id.as_uuid())
    .bind(to_i64(replacement.fence_token.get(), "promotion fence")?)
    .bind(replacement.instance_id.as_uuid())
    .bind(digest.as_slice())
    .execute(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    transaction.commit().await.map_err(postgres_error)
}

async fn require_current_promotion(
    transaction: &mut Transaction<'_, Postgres>,
    outcome: PromotionOutcome,
) -> Result<(), StoreError> {
    let state = outcome.state;
    if lock_witness_epoch(transaction, state.authority_id).await? != state.epoch {
        return Err(StoreError::leadership_lost(
            "promotion epoch has been superseded",
        ));
    }
    let current = match same_epoch_head(transaction, state.authority_id, state.epoch).await? {
        Some((id, fence, instance)) => {
            id == state.transition_id.as_uuid()
                && fence == to_i64(state.fence_token.get(), "promotion fence")?
                && instance == state.instance_id.as_uuid()
        }
        None => {
            outcome.transition.old_epoch != state.epoch
                && epoch_promotion_id(transaction, state.authority_id, state.epoch).await?
                    == Some(state.transition_id.as_uuid())
        }
    };
    if !current {
        return Err(StoreError::leadership_lost(
            "promotion has no current witness receipt",
        ));
    }
    Ok(())
}

async fn prepared_promotion_matches(
    backend: &SqlxPostgresBackend,
    outcome: PromotionOutcome,
) -> Result<bool, StoreError> {
    let row = sqlx::query(
        "SELECT s.* FROM aequora_authority_state s
         JOIN aequora_authority_transitions t USING (transition_id, authority_id)
         WHERE s.singleton=TRUE AND t.manifest_digest=$1",
    )
    .bind(outcome.transition.canonical_digest().as_slice())
    .fetch_optional(backend.pool())
    .await
    .map_err(postgres_error)?;
    let Some(state) = row.as_ref().map(authority_state_from_row).transpose()? else {
        return Ok(false);
    };
    let mut activated = outcome.state;
    activated.runtime_mode = AuthorityRuntimeMode::Serving;
    activated.updated_at_unix_ms = state.updated_at_unix_ms;
    Ok(state == outcome.state
        || (state == activated && state.updated_at_unix_ms >= outcome.state.updated_at_unix_ms))
}

async fn begin_witness_write(pool: &PgPool) -> Result<Transaction<'static, Postgres>, StoreError> {
    let mut transaction = pool.begin().await.map_err(postgres_error)?;
    sqlx::query("SET LOCAL synchronous_commit = 'on'")
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
    Ok(transaction)
}

/// Refreshes a local, expiring view from a dedicated witness reader pool.
/// The host owns the refresh schedule and database request deadline.
pub struct PostgresEpochWitness {
    pool: PgPool,
    view: Arc<EpochView>,
}

impl PostgresEpochWitness {
    /// Binds a read-only runtime view to one authority and a bounded observation age.
    ///
    /// # Errors
    /// Rejects an unbound authority ID or a zero observation lifetime.
    pub fn new(
        pool: PgPool,
        authority_id: AuthorityId,
        maximum_age: Duration,
    ) -> Result<Self, StoreError> {
        validate_authority_id(authority_id)?;
        if maximum_age.is_zero() {
            return Err(StoreError::permanent(
                "witness observation lifetime is zero",
            ));
        }
        Ok(Self {
            pool,
            view: Arc::new(EpochView {
                authority_id,
                maximum_age,
                observation: RwLock::new(Observation::default()),
            }),
        })
    }

    /// Returns the view used by the authority controller. Lookups never query PostgreSQL.
    #[must_use]
    pub fn registry(&self) -> Arc<dyn ExternalEpochRegistry> {
        self.view.clone()
    }

    /// Refreshes the current epoch and invalidates the view on a missing or failed read.
    ///
    /// # Errors
    /// Returns a storage error, or rejects an expired or regressing observation.
    pub async fn refresh(&mut self) -> Result<AuthorityEpoch, StoreError> {
        let started = Instant::now();
        let result = sqlx::query_scalar::<_, i64>(
            "SELECT highest_epoch FROM aequora_epoch_witness.authority_epochs
             WHERE authority_id = $1",
        )
        .bind(self.view.authority_id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)
        .and_then(|value| {
            value.map_or_else(
                || {
                    Err(StoreError::transient(
                        "authority has no recorded witness epoch",
                    ))
                },
                decode_epoch,
            )
        });
        let mut observation = self
            .view
            .observation
            .write()
            .map_err(|_| StoreError::permanent("witness observation state is unavailable"))?;
        observation.record(result, started, self.view.maximum_age)
    }
}

fn validate_authority_id(authority_id: AuthorityId) -> Result<(), StoreError> {
    if authority_id == AuthorityId::LEGACY_UNBOUND {
        return Err(StoreError::permanent(
            "witness requires a bound authority ID",
        ));
    }
    Ok(())
}

fn decode_epoch(value: i64) -> Result<AuthorityEpoch, StoreError> {
    u64::try_from(value)
        .ok()
        .and_then(|epoch| AuthorityEpoch::new(epoch).ok())
        .ok_or_else(|| StoreError::permanent("invalid stored witness epoch"))
}

fn rollback(presented: AuthorityEpoch, highest: AuthorityEpoch) -> StoreError {
    StoreError::permanent(
        AuthorityError::AuthorityRollbackDetected { presented, highest }.to_string(),
    )
}

#[derive(Default)]
struct Observation {
    highest: Option<AuthorityEpoch>,
    observed_at: Option<Instant>,
}

impl Observation {
    fn record(
        &mut self,
        result: Result<AuthorityEpoch, StoreError>,
        started: Instant,
        maximum_age: Duration,
    ) -> Result<AuthorityEpoch, StoreError> {
        self.observed_at = None;
        let epoch = result?;
        if let Some(highest) = self.highest
            && epoch < highest
        {
            return Err(rollback(epoch, highest));
        }
        self.highest = Some(epoch);
        if started.elapsed() >= maximum_age {
            return Err(StoreError::transient(
                "witness observation expired during refresh",
            ));
        }
        self.observed_at = Some(started);
        Ok(epoch)
    }

    fn current(&self, now: Instant, maximum_age: Duration) -> Option<AuthorityEpoch> {
        self.observed_at
            .filter(|observed| now.saturating_duration_since(*observed) < maximum_age)
            .and(self.highest)
    }
}

struct EpochView {
    authority_id: AuthorityId,
    maximum_age: Duration,
    observation: RwLock<Observation>,
}

impl ExternalEpochRegistry for EpochView {
    fn highest_epoch(&self, authority_id: AuthorityId) -> Option<AuthorityEpoch> {
        if authority_id != self.authority_id {
            return None;
        }
        self.observation
            .read()
            .ok()?
            .current(Instant::now(), self.maximum_age)
    }

    fn record_epoch(
        &self,
        _authority_id: AuthorityId,
        _epoch: AuthorityEpoch,
    ) -> Result<(), AuthorityError> {
        Err(AuthorityError::ExternalEpochUnavailable)
    }
}

pub(crate) const MIGRATION_0074: &str = r"
CREATE TABLE aequora_promotion_host_receipts(
 operation_id uuid PRIMARY KEY,
 approval_digest bytea NOT NULL CHECK(octet_length(approval_digest)=32),
 fence_receipt bytea NOT NULL CHECK(octet_length(fence_receipt)<=2048),
 traffic_receipt bytea CHECK(traffic_receipt IS NULL OR octet_length(traffic_receipt)<=2048)
);
";

/// Deployment-specific control-plane calls. Implementations must be idempotent for
/// the exact approval; delayed route updates must never overwrite a newer writer fence.
#[async_trait::async_trait]
pub trait PromotionHost: Send + Sync {
    /// Performs or revalidates actual physical fencing, including delayed writes.
    async fn fence_previous_writer(
        &self,
        approval: PromotionApproval,
    ) -> Result<PhysicalFenceReceipt, StoreError>;
    /// Verifies the prepared candidate and all required recovery invariants.
    async fn verify_candidate(
        &self,
        outcome: PromotionOutcome,
    ) -> Result<RecoveryVerification, StoreError>;
    /// Atomically installs or revalidates routing for this monotonic authority fence.
    async fn switch_traffic(
        &self,
        operation_id: OperationId,
        serving: AuthorityState,
    ) -> Result<TrafficSwitchReceipt, StoreError>;
}

/// Adapts a qualified portable control-plane provider to PostgreSQL promotion orchestration.
pub struct ProviderPromotionHost<P>(pub P);

#[async_trait::async_trait]
impl<P: PromotionControlProvider> PromotionHost for ProviderPromotionHost<P> {
    async fn fence_previous_writer(
        &self,
        approval: PromotionApproval,
    ) -> Result<PhysicalFenceReceipt, StoreError> {
        self.0
            .fence_previous_writer(approval)
            .await
            .map_err(|error| StoreError::transient(error.to_string()))
    }
    async fn verify_candidate(
        &self,
        outcome: PromotionOutcome,
    ) -> Result<RecoveryVerification, StoreError> {
        let receipt = self
            .0
            .verify_candidate(outcome)
            .await
            .map_err(|error| StoreError::transient(error.to_string()))?;
        if receipt.candidate != outcome
            || receipt.evidence_digest == [0; 32]
            || !receipt.verification.is_complete()
        {
            return Err(StoreError::permanent(
                "promotion candidate receipt did not prove recovery",
            ));
        }
        Ok(receipt.verification)
    }
    async fn switch_traffic(
        &self,
        operation_id: OperationId,
        serving: AuthorityState,
    ) -> Result<TrafficSwitchReceipt, StoreError> {
        self.0
            .switch_traffic(TrafficSwitchRequest {
                operation_id,
                serving,
            })
            .await
            .map_err(|error| StoreError::transient(error.to_string()))
    }
}

/// Orchestrates physical fencing, witnessed candidate preparation, verified activation
/// and a monotonic traffic switch. Host receipts are exact, durable and replay-bound.
/// The same approval and activation timestamp must be supplied on retry.
///
/// # Errors
/// Rejects missing physical proof, stale reservations, failed recovery checks and
/// mismatched external traffic receipts without claiming completed switchover.
pub async fn orchestrate_promotion(
    backend: &SqlxPostgresBackend,
    witness: &PgPool,
    approval: PromotionApproval,
    activated_at_unix_ms: u64,
    host: &dyn PromotionHost,
) -> Result<AuthorityState, StoreError> {
    if !approval.plan.request.manually_approved
        || !approval.plan.request.evidence.old_primary_externally_fenced
        || approval.operation_id.as_uuid().is_nil()
        || activated_at_unix_ms < approval.plan.request.created_at_unix_ms
    {
        return Err(StoreError::permanent(
            "invalid promotion orchestration approval",
        ));
    }
    approval
        .plan
        .evaluate()
        .map_err(|error| StoreError::permanent(error.to_string()))?;
    let approval_bytes = postcard::to_allocvec(&(
        approval.operation_id,
        approval.expected_witness_epoch,
        approval.plan,
        activated_at_unix_ms,
    ))
    .map_err(|_| StoreError::permanent("promotion approval encoding failed"))?;
    let digest = blake3::hash(&approval_bytes);
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT approval_digest FROM aequora_promotion_host_receipts WHERE operation_id=$1",
    )
    .bind(approval.operation_id.as_uuid())
    .fetch_optional(backend.pool())
    .await
    .map_err(postgres_error)?;
    if existing
        .as_deref()
        .is_some_and(|existing| existing != digest.as_bytes())
    {
        return Err(StoreError::permanent(
            "promotion orchestration approval changed",
        ));
    }
    let candidate = backend.load_authority_state().await?;
    let transition = AuthorityTransitionId::from_uuid(approval.operation_id.as_uuid());
    if candidate != Some(approval.plan.current)
        && !candidate.is_some_and(|state| {
            state.authority_id == approval.plan.current.authority_id
                && state.transition_id == transition
        })
    {
        return Err(StoreError::leadership_lost(
            "promotion orchestration candidate stale",
        ));
    }
    let fence = host.fence_previous_writer(approval).await?;
    if fence.operation_id != approval.operation_id
        || fence.previous != approval.plan.current
        || fence.evidence_digest == [0; 32]
    {
        return Err(StoreError::permanent("physical fence evidence mismatch"));
    }
    persist_physical_fence(backend, approval.operation_id, *digest.as_bytes(), fence).await?;
    let outcome = prepare_promotion(backend, witness, approval).await?;
    let verification = host.verify_candidate(outcome).await?;
    let serving = activate_promotion(
        backend,
        witness,
        outcome,
        verification,
        activated_at_unix_ms,
    )
    .await?;
    let mut guard = witness.begin().await.map_err(postgres_error)?;
    require_current_promotion(&mut guard, outcome).await?;
    if backend.load_authority_state().await? != Some(serving) {
        return Err(StoreError::leadership_lost(
            "traffic switch candidate no longer current",
        ));
    }
    let receipt = host.switch_traffic(approval.operation_id, serving).await?;
    if receipt.operation_id != approval.operation_id
        || receipt.serving != serving
        || receipt.evidence_digest == [0; 32]
    {
        return Err(StoreError::permanent("traffic switch evidence mismatch"));
    }
    if backend.load_authority_state().await? != Some(serving) {
        return Err(StoreError::leadership_lost(
            "traffic switch candidate changed",
        ));
    }
    let encoded = postcard::to_allocvec(&receipt)
        .map_err(|_| StoreError::permanent("traffic receipt encoding failed"))?;
    let stored=sqlx::query("UPDATE aequora_promotion_host_receipts SET traffic_receipt=$3 WHERE operation_id=$1 AND approval_digest=$2 AND (traffic_receipt IS NULL OR traffic_receipt=$3)")
        .bind(approval.operation_id.as_uuid()).bind(digest.as_bytes().as_slice()).bind(encoded).execute(backend.pool()).await.map_err(postgres_error)?;
    if stored.rows_affected() != 1 {
        return Err(StoreError::permanent("traffic switch receipt conflicts"));
    }
    guard.commit().await.map_err(postgres_error)?;
    Ok(serving)
}

async fn persist_physical_fence(
    backend: &SqlxPostgresBackend,
    operation_id: OperationId,
    digest: [u8; 32],
    fence: PhysicalFenceReceipt,
) -> Result<(), StoreError> {
    let encoded = postcard::to_allocvec(&fence)
        .map_err(|_| StoreError::permanent("physical fence encoding failed"))?;
    let stored=sqlx::query("INSERT INTO aequora_promotion_host_receipts(operation_id,approval_digest,fence_receipt) VALUES($1,$2,$3)
        ON CONFLICT(operation_id) DO UPDATE SET fence_receipt=EXCLUDED.fence_receipt WHERE aequora_promotion_host_receipts.approval_digest=EXCLUDED.approval_digest AND aequora_promotion_host_receipts.fence_receipt=EXCLUDED.fence_receipt")
        .bind(operation_id.as_uuid()).bind(digest.as_slice()).bind(encoded).execute(backend.pool()).await.map_err(postgres_error)?;
    if stored.rows_affected() != 1 {
        return Err(StoreError::permanent("physical fence receipt conflicts"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_or_failed_observations_cannot_reset_the_high_watermark() -> Result<(), StoreError> {
        let mut state = Observation::default();
        let next = AuthorityEpoch::new(2).unwrap_or_else(|error| panic!("{error}"));
        let start = Instant::now();
        let age = Duration::from_secs(60);
        state.record(Ok(next), start, age)?;
        assert_eq!(state.current(start, age), Some(next));
        assert_eq!(state.current(start + age, age), None);
        assert!(
            state
                .record(Err(StoreError::transient("offline")), start, age)
                .is_err()
        );
        assert!(
            state
                .record(Ok(AuthorityEpoch::INITIAL), start, age)
                .is_err()
        );
        assert_eq!(state.current(start, age), None);
        state.record(Ok(next), start, age)?;
        assert_eq!(state.current(start, age), Some(next));
        Ok(())
    }
}
