//! Authority-fenced persistence for recurring job definitions and occurrences.

use aequora_authority::jobs::{
    JobError, JobStoreError, MAX_CLAIM_BATCH, MissedOccurrencePolicy, NewJob, OccurrenceId,
    RecurringSchedule, ScheduleId, ScheduleRule,
};
use aequora_types::TenantId;
use sqlx::Row;
use std::sync::Arc;

use crate::job_store::{PostgresJobStore, database_now, db_error, number, unsigned};

const MAX_OCCURRENCES_PER_COMMIT: u64 = 64;

pub(crate) const MIGRATION_0006: &str = r"
CREATE TABLE aequora_runtime_schedules (
    schedule_id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    definition bytea NOT NULL CHECK (octet_length(definition) <= 512),
    first_due_ms bigint NOT NULL CHECK (first_due_ms >= 0),
    next_due_ms bigint NOT NULL CHECK (next_due_ms >= first_due_ms),
    enabled boolean NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    UNIQUE (tenant_id, schedule_id)
);
CREATE INDEX aequora_runtime_schedules_due_idx
    ON aequora_runtime_schedules (next_due_ms, schedule_id) WHERE enabled;
CREATE TABLE aequora_runtime_schedule_occurrences (
    occurrence_id bytea PRIMARY KEY CHECK (octet_length(occurrence_id) = 32),
    tenant_id uuid NOT NULL,
    schedule_id uuid NOT NULL,
    scheduled_ms bigint NOT NULL CHECK (scheduled_ms >= 0),
    job_id uuid NOT NULL UNIQUE,
    UNIQUE (schedule_id, scheduled_ms),
    FOREIGN KEY (tenant_id, schedule_id) REFERENCES aequora_runtime_schedules(tenant_id,schedule_id),
    FOREIGN KEY (tenant_id, job_id) REFERENCES aequora_runtime_jobs(tenant_id,job_id)
);
";

/// A database-time observation of one schedule and the ordered jobs it requires.
#[derive(Debug)]
pub struct DueSchedule {
    schedule: RecurringSchedule,
    revision: i64,
    next_due_ms: u64,
    advance_to_ms: u64,
    instants: Vec<u64>,
}

impl DueSchedule {
    #[must_use]
    pub const fn schedule(&self) -> &RecurringSchedule {
        &self.schedule
    }

    /// Pass one child job per instant, in this order, to
    /// [`PostgresScheduleStore::materialize`]. An empty list records a skip.
    #[must_use]
    pub fn scheduled_instants(&self) -> &[u64] {
        &self.instants
    }
}

/// Uses the same authority fence and job store as other durable Part 23 work.
pub struct PostgresScheduleStore {
    jobs: Arc<PostgresJobStore>,
}

impl PostgresScheduleStore {
    #[must_use]
    pub const fn new(jobs: Arc<PostgresJobStore>) -> Self {
        Self { jobs }
    }

    /// Registers an immutable fixed-interval definition and its first UTC instant.
    /// Replaying the original registration preserves the current cursor and enablement.
    ///
    /// # Errors
    /// Rejects invalid definitions, conflicting registration, or storage failure.
    pub async fn register(
        &self,
        mut schedule: RecurringSchedule,
        first_due_ms: u64,
    ) -> Result<(), JobStoreError> {
        schedule.rule.verify().map_err(JobStoreError::Invalid)?;
        if schedule.schedule_id.as_uuid().is_nil()
            || schedule.tenant_id.as_uuid().is_nil()
            || schedule.kind.get() == 0
            || schedule.payload_schema_version.get() == 0
            || first_due_ms
                .checked_add(schedule.rule.interval_ms)
                .is_none_or(|next| i64::try_from(next).is_err())
        {
            return Err(JobStoreError::Invalid(JobError::InvalidSchedule));
        }
        self.jobs
            .descriptor_for(schedule.kind, schedule.payload_schema_version)?;
        let enabled = schedule.enabled;
        schedule.enabled = true;
        let definition = postcard::to_allocvec(&schedule)
            .map_err(|_| JobStoreError::Invalid(JobError::InvalidSchedule))?;
        let id = schedule.schedule_id.as_uuid();
        let tenant = schedule.tenant_id.as_uuid();
        let first_due = number(first_due_ms)?;
        let mut tx = self.jobs.transaction().await?;
        let result = sqlx::query(
            "INSERT INTO aequora_runtime_schedules
                (schedule_id,tenant_id,definition,first_due_ms,next_due_ms,enabled)
             VALUES ($1,$2,$3,$4,$4,$5) ON CONFLICT DO NOTHING",
        )
        .bind(id)
        .bind(tenant)
        .bind(&definition)
        .bind(first_due)
        .bind(enabled)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if result.rows_affected() == 0 {
            let saved: Option<(Vec<u8>, i64)> = sqlx::query_as(
                "SELECT definition,first_due_ms FROM aequora_runtime_schedules
                 WHERE schedule_id=$1 AND tenant_id=$2",
            )
            .bind(id)
            .bind(tenant)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?;
            if saved != Some((definition, first_due)) {
                return Err(JobStoreError::StateConflict);
            }
        }
        tx.commit().await.map_err(db_error)
    }

    /// Enables or pauses a tenant schedule and invalidates outstanding due observations.
    ///
    /// # Errors
    /// Returns an error for a missing scope, a stale authority fence, or storage failure.
    pub async fn set_enabled(
        &self,
        tenant: TenantId,
        schedule: ScheduleId,
        enabled: bool,
    ) -> Result<(), JobStoreError> {
        let mut tx = self.jobs.transaction().await?;
        let changed = sqlx::query(
            "UPDATE aequora_runtime_schedules SET enabled=$3,
                revision=revision + CASE WHEN enabled<>$3 THEN 1 ELSE 0 END
             WHERE tenant_id=$1 AND schedule_id=$2",
        )
        .bind(tenant.as_uuid())
        .bind(schedule.as_uuid())
        .bind(enabled)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if changed.rows_affected() != 1 {
            return Err(JobStoreError::NotFound);
        }
        tx.commit().await.map_err(db_error)
    }

    /// Observes a bounded page of enabled schedules due at the database clock.
    ///
    /// # Errors
    /// Returns an error for an invalid limit, invalid stored schedule, or storage failure.
    pub async fn due(&self, limit: usize) -> Result<Vec<DueSchedule>, JobStoreError> {
        if !(1..=MAX_CLAIM_BATCH).contains(&limit) {
            return Err(JobStoreError::Invalid(JobError::ClaimLimit));
        }
        let mut tx = self.jobs.transaction().await?;
        let now = database_now(&mut tx).await?;
        let rows = sqlx::query(
            "SELECT schedule_id,tenant_id,definition,next_due_ms,revision
             FROM aequora_runtime_schedules WHERE enabled AND next_due_ms <= $1
             ORDER BY next_due_ms,schedule_id LIMIT $2",
        )
        .bind(number(now)?)
        .bind(i64::try_from(limit).map_err(|_| JobStoreError::StateConflict)?)
        .fetch_all(&mut *tx)
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        rows.iter()
            .map(|row| {
                let schedule: RecurringSchedule =
                    postcard::from_bytes(row.try_get("definition").map_err(db_error)?)
                        .map_err(|_| JobStoreError::Invalid(JobError::InvalidSchedule))?;
                if schedule.schedule_id.as_uuid()
                    != row
                        .try_get::<uuid::Uuid, _>("schedule_id")
                        .map_err(db_error)?
                    || schedule.tenant_id.as_uuid()
                        != row
                            .try_get::<uuid::Uuid, _>("tenant_id")
                            .map_err(db_error)?
                {
                    return Err(JobStoreError::StateConflict);
                }
                let next_due_ms = unsigned(row.try_get("next_due_ms").map_err(db_error)?)?;
                let (instants, advance_to_ms) = due_window(&schedule.rule, next_due_ms, now)?;
                Ok(DueSchedule {
                    schedule,
                    revision: row.try_get("revision").map_err(db_error)?,
                    next_due_ms,
                    advance_to_ms,
                    instants,
                })
            })
            .collect()
    }

    /// Materializes one bounded pass of due schedules with jobs supplied by the application.
    /// The job factory performs no external effects. It runs outside the database transaction.
    /// Earlier schedules remain committed if a later schedule fails. The next pass reads
    /// the remaining due work from the database.
    ///
    /// # Errors
    /// Returns invalid limits, errors from the job factory, or failed materialization.
    pub async fn materialize_due(
        &self,
        limit: usize,
        mut build_job: impl FnMut(&RecurringSchedule, u64) -> Result<NewJob, JobStoreError>,
    ) -> Result<usize, JobStoreError> {
        let mut advanced = 0;
        for due in self.due(limit).await? {
            let children = due
                .scheduled_instants()
                .iter()
                .map(|&instant| build_job(due.schedule(), instant))
                .collect::<Result<Vec<_>, _>>()?;
            advanced += usize::from(self.materialize(&due, children).await?);
        }
        Ok(advanced)
    }

    /// Commits cursor advancement, occurrence identities, and all child jobs together.
    /// Returns false when another scheduler or a pause has superseded the observation.
    ///
    /// # Errors
    /// Rejects mismatched jobs, stale authority, failed job insertion, and storage failure.
    pub async fn materialize(
        &self,
        due: &DueSchedule,
        children: Vec<NewJob>,
    ) -> Result<bool, JobStoreError> {
        let schedule = due.schedule();
        if children.len() != due.instants.len()
            || children.iter().any(|child| {
                child.job.tenant_id != schedule.tenant_id
                    || child.job.kind != schedule.kind
                    || child.job.payload_schema_version != schedule.payload_schema_version
            })
        {
            return Err(JobStoreError::StateConflict);
        }
        let mut tx = self.jobs.transaction().await?;
        let updated = sqlx::query(
            "UPDATE aequora_runtime_schedules SET next_due_ms=$5,revision=revision+1
             WHERE tenant_id=$1 AND schedule_id=$2 AND enabled AND revision=$3 AND next_due_ms=$4",
        )
        .bind(schedule.tenant_id.as_uuid())
        .bind(schedule.schedule_id.as_uuid())
        .bind(due.revision)
        .bind(number(due.next_due_ms)?)
        .bind(number(due.advance_to_ms)?)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        if updated.rows_affected() == 0 {
            tx.commit().await.map_err(db_error)?;
            return Ok(false);
        }
        for (job, &instant) in children.into_iter().zip(&due.instants) {
            let id = job.job.job_id;
            let occurrence = OccurrenceId::derive(schedule.schedule_id, instant);
            self.jobs.insert_in_transaction(&mut tx, job).await?;
            sqlx::query(
                "INSERT INTO aequora_runtime_schedule_occurrences
                 (occurrence_id,tenant_id,schedule_id,scheduled_ms,job_id) VALUES ($1,$2,$3,$4,$5)",
            )
            .bind(occurrence.as_bytes().as_slice())
            .bind(schedule.tenant_id.as_uuid())
            .bind(schedule.schedule_id.as_uuid())
            .bind(number(instant)?)
            .bind(id.as_uuid())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        }
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }
}

fn due_window(rule: &ScheduleRule, next: u64, now: u64) -> Result<(Vec<u64>, u64), JobStoreError> {
    rule.verify().map_err(JobStoreError::Invalid)?;
    let elapsed = now.checked_sub(next).ok_or(JobStoreError::StateConflict)?;
    let missed = elapsed / rule.interval_ms;
    let instant = |steps: u64| {
        steps
            .checked_mul(rule.interval_ms)
            .and_then(|offset| next.checked_add(offset))
            .filter(|value| i64::try_from(*value).is_ok())
            .ok_or(JobStoreError::Invalid(JobError::InvalidSchedule))
    };
    let count = missed + 1;
    let (instants, consumed) = match rule.missed {
        MissedOccurrencePolicy::Coalesce => (vec![instant(missed)?], count),
        MissedOccurrencePolicy::Skip if missed > 0 => (Vec::new(), count),
        MissedOccurrencePolicy::RunImmediately | MissedOccurrencePolicy::Skip => {
            (vec![next], count)
        }
        MissedOccurrencePolicy::RunAll { maximum } => {
            let take = count
                .min(u64::from(maximum))
                .min(MAX_OCCURRENCES_PER_COMMIT);
            ((0..take).map(instant).collect::<Result<Vec<_>, _>>()?, take)
        }
    };
    Ok((instants, instant(consumed)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recurring_backlog_respects_missed_policies() -> Result<(), JobStoreError> {
        let mut rule = ScheduleRule {
            interval_ms: 10,
            timezone_id: "UTC".to_owned(),
            missed: MissedOccurrencePolicy::Skip,
        };
        assert_eq!(due_window(&rule, 10, 19)?, (vec![10], 20));
        assert_eq!(due_window(&rule, 10, 47)?, (vec![], 50));
        rule.missed = MissedOccurrencePolicy::RunImmediately;
        assert_eq!(due_window(&rule, 10, 47)?, (vec![10], 50));
        rule.missed = MissedOccurrencePolicy::Coalesce;
        assert_eq!(due_window(&rule, 10, 47)?, (vec![40], 50));
        rule.missed = MissedOccurrencePolicy::RunAll { maximum: 2 };
        assert_eq!(due_window(&rule, 10, 47)?, (vec![10, 20], 30));
        assert_eq!(due_window(&rule, 30, 47)?, (vec![30, 40], 50));
        assert_eq!(
            due_window(&rule, i64::MAX as u64, i64::MAX as u64),
            Err(JobStoreError::Invalid(JobError::InvalidSchedule))
        );
        Ok(())
    }
}
