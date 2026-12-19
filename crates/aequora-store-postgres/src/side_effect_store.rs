//! Typed side-effect intents tied to Tx B, with durable job projection and fenced outcomes.

use aequora_authority::{
    jobs::{FencedUpdate, JobRecord, JobState, JobStoreError, NewJob},
    side_effects::{
        ExternalOutcomeKind, SideEffectExecution, SideEffectExecutionState, SideEffectIntent,
        SideEffectIntentId, SideEffectIntentWrite, SideEffectStore, SideEffectStoreError,
    },
};
use aequora_store::{CommitOperation, StoreError, StoreErrorKind};
use aequora_types::{JobId, LineageRef, TenantId};
use async_trait::async_trait;
use sqlx::{Postgres, Row, Transaction, postgres::PgRow};
use std::sync::Arc;

use crate::job_store::{PostgresJobStore, locked_lease, stored_job};

mod provider;
pub use provider::ProviderAttempt;
mod result_queue;
pub(crate) use result_queue::MIGRATION_0030;
pub use result_queue::ProviderResultDelivery;

pub(crate) const MIGRATION_0007: &str = "
ALTER TABLE aequora_runtime_side_effect_intents
    ADD COLUMN execution_fence bigint
    CHECK (execution_fence IS NULL OR (execution_fence > 0 AND execution IS NOT NULL));
CREATE INDEX aequora_runtime_side_effect_pending_idx
    ON aequora_runtime_side_effect_intents (tenant_id,intent_id) WHERE job_id IS NULL;
";

/// Maximum number of typed intents published with one authority operation.
pub const MAX_TYPED_INTENTS_PER_OPERATION: usize = 64;

/// Uses an existing authority transaction to stage typed side-effect intents.
pub struct PostgresSideEffectWriter<'a, 'c> {
    jobs: &'a PostgresJobStore,
    tx: &'a mut Transaction<'c, Postgres>,
}

impl<'a, 'c> PostgresSideEffectWriter<'a, 'c> {
    #[must_use]
    pub const fn new(jobs: &'a PostgresJobStore, tx: &'a mut Transaction<'c, Postgres>) -> Self {
        Self { jobs, tx }
    }
}

#[async_trait]
impl SideEffectIntentWrite for PostgresSideEffectWriter<'_, '_> {
    async fn write_intent(&mut self, intent: SideEffectIntent) -> Result<(), SideEffectStoreError> {
        let encoded = encode_intent(&intent)?;
        self.jobs.lock_authority(self.tx).await.map_err(job_error)?;
        if !stage_intent(self.tx, &intent, &encoded)
            .await
            .map_err(db_error)?
        {
            return Err(SideEffectStoreError::IntentConflict);
        }
        Ok(())
    }
}

pub(crate) async fn stage_commit_intents(
    tx: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
    intents: &[SideEffectIntent],
) -> Result<(), StoreError> {
    if intents.is_empty() {
        return Ok(());
    }
    if commit.authority.is_none() {
        return Err(crate::corrupt(
            "typed side effects require a fenced authority transaction",
        ));
    }
    if intents.len() > MAX_TYPED_INTENTS_PER_OPERATION {
        return Err(crate::corrupt(
            "too many typed side effects for one operation",
        ));
    }
    let mut unique = std::collections::BTreeSet::new();
    for intent in intents {
        if intent.tenant_id != commit.tenant_id
            || intent.operation_id != commit.operation_id
            || intent.correlation_id != commit.operation_lineage.correlation_id
            || !unique.insert(intent.intent_id.as_uuid())
        {
            return Err(crate::corrupt(
                "typed side-effect publication lineage or identity is invalid",
            ));
        }
        let encoded = encode_intent(intent).map_err(|error| crate::corrupt(error.to_string()))?;
        if !stage_intent(tx, intent, &encoded)
            .await
            .map_err(crate::postgres_error)?
        {
            return Err(crate::corrupt(
                "typed side-effect intent conflicts with a durable record",
            ));
        }
    }
    Ok(())
}

fn encode_intent(intent: &SideEffectIntent) -> Result<Vec<u8>, SideEffectStoreError> {
    intent.verify().map_err(SideEffectStoreError::Invalid)?;
    // Transparent IDs can come from deserialization, so do not rely on constructors alone.
    if intent.intent_id.as_uuid().is_nil()
        || intent.kind.get() == 0
        || intent.idempotency_key.as_str().is_empty()
        || intent.idempotency_key.as_str().len()
            > aequora_authority::side_effects::MAX_IDEMPOTENCY_KEY_BYTES
    {
        return Err(SideEffectStoreError::IntentConflict);
    }
    postcard::to_allocvec(intent).map_err(|error| encoding_error(&error))
}

async fn stage_intent(
    tx: &mut Transaction<'_, Postgres>,
    intent: &SideEffectIntent,
    encoded: &[u8],
) -> Result<bool, sqlx::Error> {
    let key = blake3::hash(intent.idempotency_key.as_str().as_bytes());
    let affected = sqlx::query(
        "INSERT INTO aequora_runtime_side_effect_intents
         (tenant_id,intent_id,operation_id,key_digest,intent) VALUES($1,$2,$3,$4,$5)
         ON CONFLICT DO NOTHING",
    )
    .bind(intent.tenant_id.as_uuid())
    .bind(intent.intent_id.as_uuid())
    .bind(intent.operation_id.as_uuid())
    .bind(key.as_bytes().as_slice())
    .bind(encoded)
    .execute(&mut **tx)
    .await?;
    if affected.rows_affected() == 1 {
        return Ok(true);
    }
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT intent FROM aequora_runtime_side_effect_intents WHERE tenant_id=$1 AND intent_id=$2",
    )
    .bind(intent.tenant_id.as_uuid()).bind(intent.intent_id.as_uuid())
    .fetch_optional(&mut **tx).await?;
    Ok(existing.as_deref() == Some(encoded))
}

/// PostgreSQL store for typed intents and their projected worker executions.
pub struct PostgresSideEffectStore {
    jobs: Arc<PostgresJobStore>,
    worker: Option<FencedUpdate>,
}

impl PostgresSideEffectStore {
    #[must_use]
    pub const fn new(jobs: Arc<PostgresJobStore>) -> Self {
        Self { jobs, worker: None }
    }

    /// Binds outcome writes to the exact worker lease and state used for execution.
    #[must_use]
    pub const fn with_worker_lease(mut self, worker: FencedUpdate) -> Self {
        self.worker = Some(worker);
        self
    }

    /// Reads one tenant-scoped page of unprojected intents in ID order.
    ///
    /// # Errors
    /// Rejects limits outside 1 through 64, invalid stored records, or storage failure.
    pub async fn pending_intents(
        &self,
        tenant: TenantId,
        after: Option<SideEffectIntentId>,
        limit: u16,
    ) -> Result<Vec<SideEffectIntent>, SideEffectStoreError> {
        if !(1..=64).contains(&limit) {
            return Err(SideEffectStoreError::StateConflict);
        }
        let rows = sqlx::query(
            "SELECT intent_id,intent FROM aequora_runtime_side_effect_intents
             WHERE tenant_id=$1 AND job_id IS NULL AND ($2::uuid IS NULL OR intent_id > $2)
             ORDER BY intent_id LIMIT $3",
        )
        .bind(tenant.as_uuid())
        .bind(after.map(SideEffectIntentId::as_uuid))
        .bind(i64::from(limit))
        .fetch_all(self.jobs.pool())
        .await
        .map_err(db_error)?;
        rows.iter()
            .map(|row| {
                let id = SideEffectIntentId::from_uuid(row.try_get("intent_id").map_err(db_error)?);
                decode_intent(row, id, tenant)
            })
            .collect()
    }

    /// Projects one bounded page of durable intents into jobs for a single tenant.
    /// The factory must produce a stable job identity for each intent and perform no external
    /// effects. Each projection commits separately. A later failure leaves earlier projections
    /// committed, and the next pass reads the remaining unprojected intents in ID order.
    ///
    /// # Errors
    /// Returns invalid limits, errors from the job factory, or failed fenced job projection.
    pub async fn project_pending_jobs(
        &self,
        tenant: TenantId,
        limit: u16,
        mut build_job: impl FnMut(&SideEffectIntent) -> Result<NewJob, SideEffectStoreError>,
    ) -> Result<usize, SideEffectStoreError> {
        let mut projected = 0;
        for intent in self.pending_intents(tenant, None, limit).await? {
            let job = build_job(&intent)?;
            projected += usize::from(self.materialize_job(intent.intent_id, tenant, job).await?);
        }
        Ok(projected)
    }

    /// Loads the persisted provider state for a tenant's intent.
    ///
    /// # Errors
    /// Rejects missing intents, invalid stored state, and storage failures.
    pub async fn execution(
        &self,
        tenant: TenantId,
        intent: SideEffectIntentId,
    ) -> Result<Option<SideEffectExecution>, SideEffectStoreError> {
        let row = sqlx::query(
            "SELECT job_id,execution FROM aequora_runtime_side_effect_intents
             WHERE tenant_id=$1 AND intent_id=$2",
        )
        .bind(tenant.as_uuid())
        .bind(intent.as_uuid())
        .fetch_optional(self.jobs.pool())
        .await
        .map_err(db_error)?
        .ok_or(SideEffectStoreError::NotFound)?;
        decode_execution(&row, intent)
    }

    /// Creates the durable job and projects it once in the same transaction.
    ///
    /// # Errors
    /// Rejects a mismatched intent, conflicting projection, or failed fenced job insert.
    pub async fn materialize_job(
        &self,
        intent_id: SideEffectIntentId,
        tenant_id: TenantId,
        job: NewJob,
    ) -> Result<bool, SideEffectStoreError> {
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let row = locked_intent(&mut tx, intent_id, tenant_id).await?;
        let intent = decode_intent(&row, intent_id, tenant_id)?;
        self.verify_job(&intent, &job.job)?;
        if let Some(existing) = projected_job(&row)? {
            tx.commit().await.map_err(db_error)?;
            return same_projection(existing, job.job.job_id);
        }
        let job_id = job.job.job_id;
        self.jobs
            .insert_in_transaction(&mut tx, job)
            .await
            .map_err(job_error)?;
        bind_job(&mut tx, intent_id, tenant_id, job_id).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    fn verify_job(
        &self,
        intent: &SideEffectIntent,
        job: &JobRecord,
    ) -> Result<(), SideEffectStoreError> {
        if intent.tenant_id != job.tenant_id
            || intent.correlation_id != job.lineage.correlation_id
            || job.lineage.caused_by != Some(LineageRef::Operation(intent.operation_id))
            || !self
                .jobs
                .descriptor(job)
                .map_err(job_error)?
                .requires_external_idempotency
        {
            return Err(SideEffectStoreError::IntentConflict);
        }
        Ok(())
    }
}

#[async_trait]
impl SideEffectStore for PostgresSideEffectStore {
    async fn load_intent(
        &self,
        intent_id: SideEffectIntentId,
        tenant_id: TenantId,
    ) -> Result<SideEffectIntent, SideEffectStoreError> {
        let row = sqlx::query(
            "SELECT intent FROM aequora_runtime_side_effect_intents WHERE tenant_id=$1 AND intent_id=$2",
        ).bind(tenant_id.as_uuid()).bind(intent_id.as_uuid()).fetch_optional(self.jobs.pool())
            .await.map_err(db_error)?.ok_or(SideEffectStoreError::NotFound)?;
        decode_intent(&row, intent_id, tenant_id)
    }

    async fn project_job_once(
        &self,
        intent_id: SideEffectIntentId,
        tenant_id: TenantId,
        job_id: JobId,
    ) -> Result<bool, SideEffectStoreError> {
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let row = locked_intent(&mut tx, intent_id, tenant_id).await?;
        if let Some(existing) = projected_job(&row)? {
            tx.commit().await.map_err(db_error)?;
            return same_projection(existing, job_id);
        }
        let job = sqlx::query(
            "SELECT * FROM aequora_runtime_jobs WHERE tenant_id=$1 AND job_id=$2 FOR NO KEY UPDATE",
        )
        .bind(tenant_id.as_uuid())
        .bind(job_id.as_uuid())
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?
        .ok_or(SideEffectStoreError::NotFound)?;
        let job = stored_job(&job).map_err(job_error)?.job;
        if job.attempt_count != 0 || !matches!(job.state, JobState::Pending | JobState::Ready) {
            return Err(SideEffectStoreError::StateConflict);
        }
        let intent = decode_intent(&row, intent_id, tenant_id)?;
        self.verify_job(&intent, &job)?;
        bind_job(&mut tx, intent_id, tenant_id, job_id).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn compare_and_set_execution(
        &self,
        tenant_id: TenantId,
        expected: SideEffectExecutionState,
        mut execution: SideEffectExecution,
    ) -> Result<(), SideEffectStoreError> {
        execution.verify().map_err(SideEffectStoreError::Invalid)?;
        verify_outcome(expected, &execution)?;
        let worker = self
            .worker
            .filter(|worker| {
                worker.job_id == execution.job_id && worker.expected_state == JobState::Running
            })
            .ok_or(SideEffectStoreError::StateConflict)?;
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let row = locked_intent(&mut tx, execution.intent_id, tenant_id).await?;
        if projected_job(&row)? != Some(execution.job_id) {
            return Err(SideEffectStoreError::StateConflict);
        }
        let lookup_only: Option<sqlx::types::Uuid> =
            row.try_get("lookup_only_by").map_err(db_error)?;
        if lookup_only.is_some() {
            return Err(SideEffectStoreError::StateConflict);
        }
        let previous = decode_execution(&row, execution.intent_id)?;
        if previous
            .as_ref()
            .map_or(SideEffectExecutionState::Pending, |value| value.state)
            != expected
            || previous
                .as_ref()
                .is_some_and(|value| value.provider != execution.provider)
        {
            return Err(SideEffectStoreError::StateConflict);
        }
        // Acquire locks in the same order as projection and check time after both lock waits.
        let (job, _, now) = locked_lease(&mut tx, worker).await.map_err(job_error)?;
        if job.job.tenant_id != tenant_id {
            return Err(SideEffectStoreError::NotFound);
        }
        let fence = crate::job_store::number(worker.fencing_token.get()).map_err(job_error)?;
        let previous_fence: Option<i64> = row.try_get("execution_fence").map_err(db_error)?;
        if expected == SideEffectExecutionState::Executing
            && previous_fence.is_some_and(|previous| previous != fence)
        {
            return Err(SideEffectStoreError::StateConflict);
        }
        execution.updated_at_unix_ms = now;
        write_execution(&mut tx, tenant_id, &execution, fence).await?;
        tx.commit().await.map_err(db_error)
    }
}

fn verify_outcome(
    expected: SideEffectExecutionState,
    execution: &SideEffectExecution,
) -> Result<(), SideEffectStoreError> {
    use SideEffectExecutionState::{
        Ambiguous, Confirmed, Executing, Failed, ManualReview, Pending, Retryable,
    };
    if expected == execution.state || !expected.can_transition_to(execution.state) {
        return Err(SideEffectStoreError::StateConflict);
    }
    let evidence = match (expected, execution.state) {
        (Pending | Retryable, Executing) => None,
        (_, Confirmed) => Some(ExternalOutcomeKind::ConfirmedSuccess),
        (_, Failed) => Some(ExternalOutcomeKind::ConfirmedFailure),
        (_, Retryable) => Some(ExternalOutcomeKind::RetryableFailure),
        (_, Ambiguous | ManualReview) => Some(ExternalOutcomeKind::Ambiguous),
        // An uncertain provider response requires reconciliation, not another execution claim.
        _ => return Err(SideEffectStoreError::StateConflict),
    };
    if execution.last_outcome.as_ref().map(|outcome| outcome.kind) != evidence {
        return Err(SideEffectStoreError::StateConflict);
    }
    Ok(())
}

async fn locked_intent(
    tx: &mut Transaction<'_, Postgres>,
    intent: SideEffectIntentId,
    tenant: TenantId,
) -> Result<PgRow, SideEffectStoreError> {
    sqlx::query(
        "SELECT intent,job_id,execution,execution_fence,lookup_only_by FROM aequora_runtime_side_effect_intents
         WHERE tenant_id=$1 AND intent_id=$2 FOR NO KEY UPDATE",
    )
    .bind(tenant.as_uuid())
    .bind(intent.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(SideEffectStoreError::NotFound)
}

async fn write_execution(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    execution: &SideEffectExecution,
    fence: i64,
) -> Result<(), SideEffectStoreError> {
    sqlx::query(
        "UPDATE aequora_runtime_side_effect_intents SET execution=$3,execution_fence=$4,
            lookup_revision=CASE WHEN lookup_only_by IS NOT NULL THEN lookup_revision+1 ELSE lookup_revision END
         WHERE tenant_id=$1 AND intent_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(execution.intent_id.as_uuid())
    .bind(postcard::to_allocvec(execution).map_err(|error| encoding_error(&error))?)
    .bind(fence)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(())
}

pub(crate) fn decode_intent(
    row: &PgRow,
    id: SideEffectIntentId,
    tenant: TenantId,
) -> Result<SideEffectIntent, SideEffectStoreError> {
    let intent: SideEffectIntent = postcard::from_bytes(row.try_get("intent").map_err(db_error)?)
        .map_err(|error| encoding_error(&error))?;
    intent.verify().map_err(SideEffectStoreError::Invalid)?;
    if intent.intent_id != id || intent.tenant_id != tenant {
        return Err(SideEffectStoreError::IntentConflict);
    }
    Ok(intent)
}

fn projected_job(row: &PgRow) -> Result<Option<JobId>, SideEffectStoreError> {
    let id: Option<uuid::Uuid> = row.try_get("job_id").map_err(db_error)?;
    Ok(id.map(JobId::from_uuid))
}

pub(crate) fn decode_execution(
    row: &PgRow,
    intent: SideEffectIntentId,
) -> Result<Option<SideEffectExecution>, SideEffectStoreError> {
    let bytes: Option<&[u8]> = row.try_get("execution").map_err(db_error)?;
    let Some(bytes) = bytes else {
        return Ok(None);
    };
    let execution: SideEffectExecution =
        postcard::from_bytes(bytes).map_err(|error| encoding_error(&error))?;
    execution.verify().map_err(SideEffectStoreError::Invalid)?;
    if execution.intent_id != intent || projected_job(row)? != Some(execution.job_id) {
        return Err(SideEffectStoreError::StateConflict);
    }
    Ok(Some(execution))
}

fn same_projection(existing: JobId, requested: JobId) -> Result<bool, SideEffectStoreError> {
    if existing == requested {
        Ok(false)
    } else {
        Err(SideEffectStoreError::IntentConflict)
    }
}

async fn bind_job(
    tx: &mut Transaction<'_, Postgres>,
    intent: SideEffectIntentId,
    tenant: TenantId,
    job: JobId,
) -> Result<(), SideEffectStoreError> {
    sqlx::query(
        "UPDATE aequora_runtime_side_effect_intents SET job_id=$3 WHERE tenant_id=$1 AND intent_id=$2",
    ).bind(tenant.as_uuid()).bind(intent.as_uuid()).bind(job.as_uuid())
        .execute(&mut **tx).await.map_err(db_error)?;
    Ok(())
}

fn job_error(error: JobStoreError) -> SideEffectStoreError {
    match error {
        JobStoreError::Unavailable => SideEffectStoreError::Unavailable,
        JobStoreError::LeaseLost | JobStoreError::StaleFence | JobStoreError::StateConflict => {
            SideEffectStoreError::StateConflict
        }
        other => SideEffectStoreError::Adapter(other.to_string()),
    }
}

fn db_error(error: sqlx::Error) -> SideEffectStoreError {
    let error = crate::postgres_error(error);
    match error.kind {
        StoreErrorKind::Transient => SideEffectStoreError::Unavailable,
        StoreErrorKind::Permanent => SideEffectStoreError::Adapter(error.message),
    }
}

fn encoding_error(error: &postcard::Error) -> SideEffectStoreError {
    SideEffectStoreError::Adapter(format!("invalid durable side-effect record: {error}"))
}
