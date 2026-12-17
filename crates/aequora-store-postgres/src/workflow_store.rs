//! PostgreSQL workflow state, transition history, and atomic child job scheduling.

use aequora_authority::{
    jobs::{JobPayloadRef, JobState, JobStoreError, NewJob, WorkflowId},
    workflow::{
        WorkflowAction, WorkflowError, WorkflowEvent, WorkflowRecord, WorkflowStore,
        WorkflowStoreError, WorkflowTransition,
    },
};
use aequora_store::StoreErrorKind;
use aequora_types::{JobId, OperationId, TenantId};
use async_trait::async_trait;
use sqlx::{Postgres, Row, Transaction, postgres::PgRow};
use std::sync::Arc;

use crate::job_store::{PostgresJobStore, database_now};

pub(crate) const MIGRATION_0015: &str = r"
CREATE TABLE aequora_runtime_workflow_event_receipts (
    tenant_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    operation_id uuid NOT NULL CHECK (operation_id <> '00000000-0000-0000-0000-000000000000'),
    event_digest bytea NOT NULL CHECK (octet_length(event_digest)=32),
    row_version bigint NOT NULL,
    result bytea NOT NULL CHECK (octet_length(result) <= 524288),
    PRIMARY KEY (tenant_id,workflow_id,operation_id),
    FOREIGN KEY (tenant_id,workflow_id,row_version)
        REFERENCES aequora_runtime_workflow_transitions(tenant_id,workflow_id,row_version)
);
";

pub(crate) const MIGRATION_0018: &str = r"
CREATE TABLE aequora_runtime_workflow_timers (
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL,
    workflow_id uuid NOT NULL,
    armed_version bigint NOT NULL,
    action_number integer NOT NULL CHECK (action_number > 0),
    due_ms bigint NOT NULL CHECK (due_ms > 0),
    result_version bigint,
    result bytea CHECK (octet_length(result) <= 524288),
    PRIMARY KEY (tenant_id,job_id),
    UNIQUE (tenant_id,workflow_id,armed_version,action_number),
    CHECK ((result_version IS NULL) = (result IS NULL)),
    FOREIGN KEY (tenant_id,job_id) REFERENCES aequora_runtime_jobs(tenant_id,job_id),
    FOREIGN KEY (tenant_id,workflow_id,armed_version)
        REFERENCES aequora_runtime_workflow_transitions(tenant_id,workflow_id,row_version),
    FOREIGN KEY (tenant_id,workflow_id,result_version)
        REFERENCES aequora_runtime_workflow_transitions(tenant_id,workflow_id,row_version)
);
";

pub(crate) const MIGRATION_0029: &str = r"
CREATE INDEX aequora_runtime_workflow_timers_pending
    ON aequora_runtime_workflow_timers (tenant_id,due_ms,job_id)
    WHERE result_version IS NULL;
";

/// Tenant-bound position for paging completed workflow timers awaiting delivery.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadyWorkflowTimer {
    pub tenant_id: TenantId,
    pub due_at_unix_ms: u64,
    pub job_id: JobId,
}

/// Result of attempting one timer from a polling page.
#[derive(Debug)]
pub struct WorkflowTimerDelivery {
    pub timer: ReadyWorkflowTimer,
    /// The committed workflow version, or the error from this timer's delivery.
    pub result: Result<u64, WorkflowStoreError>,
}

/// Stores workflow transitions alongside their durable child jobs on the fenced authority.
pub struct PostgresWorkflowStore {
    jobs: Arc<PostgresJobStore>,
}

impl PostgresWorkflowStore {
    #[must_use]
    pub const fn new(jobs: Arc<PostgresJobStore>) -> Self {
        Self { jobs }
    }

    /// Commits the workflow transition, event, and exact ordered child jobs in one transaction.
    /// Deliver timer events through [`Self::deliver_completed_timer`].
    ///
    /// # Errors
    /// Rejects stale versions, unsupported actions, mismatching children, and storage failures.
    pub async fn apply_with_jobs(
        &self,
        id: WorkflowId,
        tenant: TenantId,
        event: WorkflowEvent,
        transition: WorkflowTransition,
        children: Vec<NewJob>,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        let event = encode_external_event(&event)?;
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let current = locked_workflow(&mut tx, id, tenant).await?;
        let updated = self
            .persist_transition(&mut tx, current, &event, transition, children)
            .await?;
        tx.commit().await.map_err(db_error)?;
        Ok(updated)
    }

    /// Applies a delivered event once for this tenant and workflow. Retries return the original
    /// committed record, even after the workflow advances. Reusing the identity with a different
    /// event is rejected. The planner runs under the workflow lock and must be bounded and pure.
    /// The host authenticates the event source and supplies its stable delivery identity.
    ///
    /// # Errors
    /// Rejects invalid identities or events, mismatched replays, and failed planning or persistence.
    pub async fn apply_event_once(
        &self,
        id: WorkflowId,
        tenant: TenantId,
        operation_id: OperationId,
        event: WorkflowEvent,
        plan: impl FnOnce(
            &WorkflowRecord,
            &WorkflowEvent,
        ) -> Result<(WorkflowTransition, Vec<NewJob>), WorkflowStoreError>
        + Send,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        if operation_id.as_uuid().is_nil() {
            return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent));
        }
        let bytes = encode_external_event(&event)?;
        let digest = blake3::hash(&bytes);
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let current = locked_workflow(&mut tx, id, tenant).await?;
        let saved = sqlx::query(
            "SELECT event_digest,row_version,result AS record FROM aequora_runtime_workflow_event_receipts
             WHERE tenant_id=$1 AND workflow_id=$2 AND operation_id=$3",
        )
        .bind(tenant.as_uuid()).bind(id.as_uuid()).bind(operation_id.as_uuid())
        .fetch_optional(&mut *tx).await.map_err(db_error)?;
        if let Some(row) = saved {
            let previous_digest: &[u8] = row.try_get("event_digest").map_err(db_error)?;
            if previous_digest != digest.as_bytes() {
                return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent));
            }
            let result = decode(&row, id, tenant)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(result);
        }
        let (transition, children) = plan(&current, &event)?;
        let updated = self
            .persist_transition(&mut tx, current, &bytes, transition, children)
            .await?;
        sqlx::query(
            "INSERT INTO aequora_runtime_workflow_event_receipts
             (tenant_id,workflow_id,operation_id,event_digest,row_version,result) VALUES ($1,$2,$3,$4,$5,$6)",
        )
        .bind(tenant.as_uuid()).bind(id.as_uuid()).bind(operation_id.as_uuid())
        .bind(digest.as_bytes().as_slice()).bind(number(updated.row_version)?)
        .bind(postcard::to_allocvec(&updated).map_err(|error| encoding_error(&error))?)
        .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(updated)
    }

    /// Lists one page of completed, due timer jobs without a committed delivery receipt.
    ///
    /// Use the last returned item to continue a scan and start each new polling round with
    /// no cursor. Completion can become visible behind a prior page. Delivery must still use
    /// [`Self::deliver_completed_timer`], which rechecks eligibility inside the transaction.
    ///
    /// # Errors
    /// Rejects cross-tenant cursors, limits outside 1 through 64, invalid rows, and storage failures.
    pub async fn ready_timer_jobs(
        &self,
        tenant: TenantId,
        after: Option<ReadyWorkflowTimer>,
        limit: u16,
    ) -> Result<Vec<ReadyWorkflowTimer>, WorkflowStoreError> {
        if !(1..=64).contains(&limit) || after.is_some_and(|cursor| cursor.tenant_id != tenant) {
            return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent));
        }
        let rows: Vec<(sqlx::types::Uuid, i64)> = sqlx::query_as(
            "SELECT timer.job_id,timer.due_ms
             FROM aequora_runtime_workflow_timers AS timer
             JOIN aequora_runtime_jobs AS job USING (tenant_id,job_id)
             WHERE timer.tenant_id=$1 AND timer.result_version IS NULL
               AND timer.due_ms <= floor(EXTRACT(EPOCH FROM statement_timestamp()) * 1000)::BIGINT
               AND job.state='completed'
               AND (timer.due_ms,timer.job_id) > ($2,$3)
             ORDER BY timer.due_ms,timer.job_id LIMIT $4",
        )
        .bind(tenant.as_uuid())
        .bind(number(after.map_or(0, |cursor| cursor.due_at_unix_ms))?)
        .bind(after.map_or(sqlx::types::Uuid::nil(), |cursor| cursor.job_id.as_uuid()))
        .bind(i64::from(limit))
        .fetch_all(self.jobs.pool())
        .await
        .map_err(db_error)?;
        rows.into_iter()
            .map(|(job_id, due_ms)| {
                Ok(ReadyWorkflowTimer {
                    tenant_id: tenant,
                    due_at_unix_ms: u64::try_from(due_ms)
                        .map_err(|_| WorkflowStoreError::Invalid(WorkflowError::InvalidRecord))?,
                    job_id: JobId::from_uuid(job_id),
                })
            })
            .collect()
    }

    /// Runs one bounded timer delivery page using the host's pure transition planner.
    ///
    /// Each timer uses its own fenced transaction. Errors are returned per timer so a failed
    /// workflow cannot block unrelated timers later in the page. Use the final item's timer
    /// as the next page cursor. Start subsequent polling rounds without a cursor to allow
    /// retries and pick up jobs that completed behind the page.
    ///
    /// # Errors
    /// Returns an error when the listing fails. Individual delivery failures appear in the page.
    pub async fn deliver_ready_timer_page(
        &self,
        tenant: TenantId,
        after: Option<ReadyWorkflowTimer>,
        limit: u16,
        mut plan: impl FnMut(
            ReadyWorkflowTimer,
            &WorkflowRecord,
            u64,
            &WorkflowEvent,
        ) -> Result<(WorkflowTransition, Vec<NewJob>), WorkflowStoreError>
        + Send,
    ) -> Result<Vec<WorkflowTimerDelivery>, WorkflowStoreError> {
        let ready = self.ready_timer_jobs(tenant, after, limit).await?;
        let mut delivered = Vec::with_capacity(ready.len());
        for timer in ready {
            let result = self
                .deliver_completed_timer(tenant, timer.job_id, |record, armed, event| {
                    plan(timer, record, armed, event)
                })
                .await
                .map(|record| record.row_version);
            delivered.push(WorkflowTimerDelivery { timer, result });
        }
        Ok(delivered)
    }

    /// Delivers the event for a successfully completed timer job and saves its original result.
    /// The job and its arming transition are looked up in the tenant's durable store. The
    /// planner receives the arming version, so it can reject a timer superseded by later state.
    /// The callback runs under the workflow lock and must be bounded and pure.
    ///
    /// # Errors
    /// Rejects unknown timers, incomplete or premature jobs, stale authority, and failed planning.
    pub async fn deliver_completed_timer(
        &self,
        tenant: TenantId,
        timer_job_id: JobId,
        plan: impl FnOnce(
            &WorkflowRecord,
            u64,
            &WorkflowEvent,
        ) -> Result<(WorkflowTransition, Vec<NewJob>), WorkflowStoreError>
        + Send,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let id = timer_workflow(&mut tx, tenant, timer_job_id).await?;
        let current = locked_workflow(&mut tx, id, tenant).await?;
        let timer = sqlx::query(
            "SELECT timer.armed_version,timer.action_number,timer.due_ms,
                    timer.result_version AS row_version,timer.result AS record,
                    job.state='completed' AS completed
             FROM aequora_runtime_workflow_timers AS timer
             JOIN aequora_runtime_jobs AS job USING (tenant_id,job_id)
             WHERE timer.tenant_id=$1 AND timer.job_id=$2
             FOR UPDATE OF timer",
        )
        .bind(tenant.as_uuid())
        .bind(timer_job_id.as_uuid())
        .fetch_one(&mut *tx)
        .await
        .map_err(db_error)?;
        if timer
            .try_get::<Option<i64>, _>("row_version")
            .map_err(db_error)?
            .is_some()
        {
            let result = decode(&timer, id, tenant)?;
            tx.commit().await.map_err(db_error)?;
            return Ok(result);
        }
        if !timer.try_get::<bool, _>("completed").map_err(db_error)?
            || number(database_now(&mut tx).await.map_err(job_error)?)?
                < timer.try_get::<i64, _>("due_ms").map_err(db_error)?
        {
            return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent));
        }
        let armed_version =
            u64::try_from(timer.try_get::<i64, _>("armed_version").map_err(db_error)?)
                .map_err(|_| WorkflowStoreError::Invalid(WorkflowError::InvalidRecord))?;
        let timer_id = u32::try_from(timer.try_get::<i32, _>("action_number").map_err(db_error)?)
            .map_err(|_| WorkflowStoreError::Invalid(WorkflowError::InvalidEvent))?;
        let event = WorkflowEvent::TimerFired { timer_id };
        let (transition, children) = plan(&current, armed_version, &event)?;
        let updated = self
            .persist_transition(
                &mut tx,
                current,
                &encode_event(&event)?,
                transition,
                children,
            )
            .await?;
        sqlx::query("UPDATE aequora_runtime_workflow_timers SET result_version=$3,result=$4 WHERE tenant_id=$1 AND job_id=$2")
            .bind(tenant.as_uuid()).bind(timer_job_id.as_uuid()).bind(number(updated.row_version)?)
            .bind(postcard::to_allocvec(&updated).map_err(|error| encoding_error(&error))?)
            .execute(&mut *tx).await.map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        Ok(updated)
    }

    async fn persist_transition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        current: WorkflowRecord,
        event: &[u8],
        transition: WorkflowTransition,
        children: Vec<NewJob>,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        let id = current.workflow_id;
        let tenant = current.tenant_id;
        transition.verify(&current).map_err(|error| {
            if error == WorkflowError::StaleVersion {
                WorkflowStoreError::StaleVersion
            } else {
                WorkflowStoreError::Invalid(error)
            }
        })?;
        let timers = verify_children(&current, &transition.actions, &children)?;
        let mut action_buffer = vec![0; 1024 * 1024];
        let actions: &[u8] =
            postcard::to_slice(&transition.actions, &mut action_buffer).map_err(|error| {
                if matches!(error, postcard::Error::SerializeBufferFull) {
                    WorkflowStoreError::Invalid(WorkflowError::ActionPayloadTooLarge)
                } else {
                    encoding_error(&error)
                }
            })?;
        let now = database_now(tx).await.map_err(job_error)?;
        let new_version = current
            .row_version
            .checked_add(1)
            .ok_or(WorkflowStoreError::StaleVersion)?;
        let child_count = current
            .child_count
            .checked_add(
                u32::try_from(children.len())
                    .map_err(|_| WorkflowStoreError::Invalid(WorkflowError::ChildLimit))?,
            )
            .ok_or(WorkflowStoreError::Invalid(WorkflowError::ChildLimit))?;
        let updated = WorkflowRecord {
            state: transition.next_state,
            checkpoint: transition.checkpoint,
            row_version: new_version,
            child_count,
            updated_at_unix_ms: now.max(current.updated_at_unix_ms),
            ..current
        };
        updated.verify().map_err(WorkflowStoreError::Invalid)?;
        for child in children {
            self.jobs
                .insert_in_transaction(tx, child)
                .await
                .map_err(job_error)?;
        }
        let affected = sqlx::query(
            "UPDATE aequora_runtime_workflows SET row_version=$3,record=$4
             WHERE tenant_id=$1 AND workflow_id=$2 AND row_version=$5",
        )
        .bind(tenant.as_uuid())
        .bind(id.as_uuid())
        .bind(number(new_version)?)
        .bind(postcard::to_allocvec(&updated).map_err(|error| encoding_error(&error))?)
        .bind(number(transition.expected_row_version)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
        if affected.rows_affected() != 1 {
            return Err(WorkflowStoreError::StaleVersion);
        }
        sqlx::query(
            "INSERT INTO aequora_runtime_workflow_transitions
             (tenant_id,workflow_id,row_version,event,actions,occurred_ms) VALUES ($1,$2,$3,$4,$5,$6)",
        ).bind(tenant.as_uuid()).bind(id.as_uuid()).bind(number(new_version)?)
            .bind(event).bind(actions).bind(number(now)?).execute(&mut **tx).await.map_err(db_error)?;
        write_timers(tx, &updated, &timers).await?;
        Ok(updated)
    }
}

#[async_trait]
impl WorkflowStore for PostgresWorkflowStore {
    async fn create(&self, workflow: WorkflowRecord) -> Result<(), WorkflowStoreError> {
        workflow.verify().map_err(WorkflowStoreError::Invalid)?;
        if workflow.row_version != 1 || workflow.child_count != 0 {
            return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidRecord));
        }
        let mut tx = self.jobs.transaction().await.map_err(job_error)?;
        let affected = sqlx::query(
            "INSERT INTO aequora_runtime_workflows (tenant_id,workflow_id,row_version,record)
             VALUES ($1,$2,1,$3) ON CONFLICT (tenant_id,workflow_id) DO NOTHING",
        )
        .bind(workflow.tenant_id.as_uuid())
        .bind(workflow.workflow_id.as_uuid())
        .bind(postcard::to_allocvec(&workflow).map_err(|error| encoding_error(&error))?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if affected.rows_affected() != 1 {
            return Err(WorkflowStoreError::Duplicate);
        }
        tx.commit().await.map_err(db_error)
    }

    async fn load(
        &self,
        id: WorkflowId,
        tenant: TenantId,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        let row = sqlx::query(
            "SELECT row_version,record FROM aequora_runtime_workflows WHERE tenant_id=$1 AND workflow_id=$2",
        ).bind(tenant.as_uuid()).bind(id.as_uuid()).fetch_optional(self.jobs.pool()).await
            .map_err(db_error)?.ok_or(WorkflowStoreError::NotFound)?;
        decode(&row, id, tenant)
    }

    async fn apply(
        &self,
        id: WorkflowId,
        tenant: TenantId,
        event: WorkflowEvent,
        transition: WorkflowTransition,
    ) -> Result<WorkflowRecord, WorkflowStoreError> {
        self.apply_with_jobs(id, tenant, event, transition, Vec::new())
            .await
    }
}

struct ArmedTimer {
    job: JobId,
    action_number: i32,
    due_ms: i64,
}

fn verify_children(
    workflow: &WorkflowRecord,
    actions: &[WorkflowAction],
    children: &[NewJob],
) -> Result<Vec<ArmedTimer>, WorkflowStoreError> {
    let mut jobs = children.iter();
    let mut timers = Vec::new();
    for (index, action) in actions.iter().enumerate() {
        let child = match action {
            WorkflowAction::ScheduleJob { kind, payload, .. }
            | WorkflowAction::ScheduleCompensation { kind, payload, .. } => {
                jobs.next().filter(|child| {
                    child.job.kind == *kind
                        && matches!(&child.job.payload, JobPayloadRef::Inline(bytes) if bytes == payload)
                })
            }
            WorkflowAction::WaitUntil { unix_ms } => jobs.next().filter(|child| {
                *unix_ms > 0
                    && child.job.state == JobState::Pending
                    && child.job.next_run_at_unix_ms == Some(*unix_ms)
                    && child
                        .job
                        .deadline_unix_ms
                        .is_none_or(|deadline| deadline > *unix_ms)
            }),
            WorkflowAction::EmitAuthoritativeOperation { .. } => {
                return Err(WorkflowStoreError::Adapter(
                    "workflow requires host-owned authoritative operation publication".to_owned(),
                ));
            }
            _ => continue,
        };
        let child = &child
            .ok_or(WorkflowStoreError::Invalid(WorkflowError::InvalidRecord))?
            .job;
        if child.tenant_id != workflow.tenant_id
            || child.workflow_id != Some(workflow.workflow_id)
            || child.lineage.correlation_id != workflow.correlation_id
        {
            return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidRecord));
        }
        if let WorkflowAction::WaitUntil { unix_ms } = action {
            let action_number = i32::try_from(index + 1)
                .map_err(|_| WorkflowStoreError::Invalid(WorkflowError::ActionLimit))?;
            timers.push(ArmedTimer {
                job: child.job_id,
                action_number,
                due_ms: number(*unix_ms)?,
            });
        }
    }
    if jobs.next().is_some() {
        return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidRecord));
    }
    Ok(timers)
}

async fn timer_workflow(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    job: JobId,
) -> Result<WorkflowId, WorkflowStoreError> {
    let id = sqlx::query_scalar(
        "SELECT workflow_id FROM aequora_runtime_workflow_timers WHERE tenant_id=$1 AND job_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(job.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(WorkflowStoreError::NotFound)?;
    Ok(WorkflowId::from_uuid(id))
}

async fn write_timers(
    tx: &mut Transaction<'_, Postgres>,
    workflow: &WorkflowRecord,
    timers: &[ArmedTimer],
) -> Result<(), WorkflowStoreError> {
    for timer in timers {
        sqlx::query("INSERT INTO aequora_runtime_workflow_timers (tenant_id,job_id,workflow_id,armed_version,action_number,due_ms) VALUES ($1,$2,$3,$4,$5,$6)")
            .bind(workflow.tenant_id.as_uuid()).bind(timer.job.as_uuid()).bind(workflow.workflow_id.as_uuid())
            .bind(number(workflow.row_version)?).bind(timer.action_number).bind(timer.due_ms)
            .execute(&mut **tx).await.map_err(db_error)?;
    }
    Ok(())
}

fn encode_event(event: &WorkflowEvent) -> Result<Vec<u8>, WorkflowStoreError> {
    event.verify().map_err(WorkflowStoreError::Invalid)?;
    postcard::to_allocvec(event).map_err(|error| encoding_error(&error))
}

fn encode_external_event(event: &WorkflowEvent) -> Result<Vec<u8>, WorkflowStoreError> {
    if matches!(event, WorkflowEvent::TimerFired { .. }) {
        return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidEvent));
    }
    encode_event(event)
}

async fn locked_workflow(
    tx: &mut Transaction<'_, Postgres>,
    id: WorkflowId,
    tenant: TenantId,
) -> Result<WorkflowRecord, WorkflowStoreError> {
    let row = sqlx::query(
        "SELECT row_version,record FROM aequora_runtime_workflows WHERE tenant_id=$1 AND workflow_id=$2 FOR NO KEY UPDATE",
    ).bind(tenant.as_uuid()).bind(id.as_uuid()).fetch_optional(&mut **tx).await
        .map_err(db_error)?.ok_or(WorkflowStoreError::NotFound)?;
    decode(&row, id, tenant)
}

fn decode(
    row: &PgRow,
    id: WorkflowId,
    tenant: TenantId,
) -> Result<WorkflowRecord, WorkflowStoreError> {
    let bytes: &[u8] = row.try_get("record").map_err(db_error)?;
    let record: WorkflowRecord =
        postcard::from_bytes(bytes).map_err(|error| encoding_error(&error))?;
    record.verify().map_err(WorkflowStoreError::Invalid)?;
    if record.workflow_id != id
        || record.tenant_id != tenant
        || row.try_get::<i64, _>("row_version").map_err(db_error)? != number(record.row_version)?
    {
        return Err(WorkflowStoreError::Invalid(WorkflowError::InvalidRecord));
    }
    Ok(record)
}

fn number(value: u64) -> Result<i64, WorkflowStoreError> {
    i64::try_from(value).map_err(|_| WorkflowStoreError::Invalid(WorkflowError::InvalidRecord))
}

fn job_error(error: JobStoreError) -> WorkflowStoreError {
    match error {
        JobStoreError::Unavailable | JobStoreError::StaleFence => WorkflowStoreError::Unavailable,
        other => WorkflowStoreError::Adapter(other.to_string()),
    }
}

fn db_error(error: sqlx::Error) -> WorkflowStoreError {
    let error = crate::postgres_error(error);
    match error.kind {
        StoreErrorKind::Transient => WorkflowStoreError::Unavailable,
        StoreErrorKind::Permanent => WorkflowStoreError::Adapter(error.message),
    }
}

fn encoding_error(error: &postcard::Error) -> WorkflowStoreError {
    WorkflowStoreError::Adapter(format!("invalid durable workflow record: {error}"))
}
