//! Append-only dynamic policy generations.

use super::{
    AdminBlockingRuntime, PostgresAdminStore, consumer_status::executed, db_error, load_live_plan,
    lock_operation, require_audit,
};
use aequora_authority::admin::{
    AdminAction, AdminAuditEventKind, AdminCommand, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, AdminTarget, ConfigGeneration, DynamicConfigRecord,
    DynamicPolicy, ExecutionResult, MAX_DYNAMIC_POLICY_BYTES, SafetySnapshot,
};
use sqlx::{Postgres, Transaction};

pub(crate) const MIGRATION_0009: &str = r"
CREATE TABLE aequora_admin_policy_history (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    record bytea NOT NULL CHECK (octet_length(record) <= 263168)
);
";

pub(crate) const MIGRATION_0051: &str = r"
CREATE TABLE aequora_admin_policy_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    result_generation bigint NOT NULL UNIQUE REFERENCES aequora_admin_policy_history(generation)
);
";

pub(super) const fn supports(command: &AdminCommand) -> bool {
    matches!(
        command,
        AdminCommand::UpdateDynamicConfig { .. } | AdminCommand::RollbackDynamicConfig { .. }
    )
}

fn command_parts(
    command: &AdminCommand,
) -> Result<(&AdminTarget, ConfigGeneration, PolicyChange), AdminError> {
    match command {
        AdminCommand::UpdateDynamicConfig {
            target,
            expected_generation,
            policy,
        } => Ok((
            target,
            *expected_generation,
            PolicyChange::Replace(policy.clone()),
        )),
        AdminCommand::RollbackDynamicConfig {
            target,
            expected_generation,
            restore_generation,
        } => Ok((
            target,
            *expected_generation,
            PolicyChange::Restore(*restore_generation),
        )),
        _ => Err(AdminError::InvalidTarget),
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Initializes the first policy generation or returns the existing head.
    ///
    /// # Errors
    /// Rejects invalid policy metadata, stale authority, or unavailable storage.
    pub fn initialize_dynamic_policy(
        &self,
        policy: DynamicPolicy,
        actor: String,
        now_unix_ms: u64,
    ) -> Result<DynamicConfigRecord, AdminError> {
        let record = new_record(ConfigGeneration::INITIAL, policy, actor, now_unix_ms)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            insert_generation(&mut tx, &record).await?;
            let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_policy_history
                 ORDER BY generation DESC LIMIT 1",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
            let current = decode_record(row)?;
            tx.commit().await.map_err(db_error)?;
            Ok(current)
        })
    }

    /// Loads the last durable policy generation.
    ///
    /// # Errors
    /// Rejects uninitialized or inconsistent state and storage failure.
    pub fn current_dynamic_policy(&self) -> Result<DynamicConfigRecord, AdminError> {
        self.runtime.wait(async {
            let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_policy_history
                 ORDER BY generation DESC LIMIT 1",
            )
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?
            .ok_or(AdminError::StoreContract)?;
            decode_record(row)
        })
    }

    /// Appends a policy only when the expected generation is still current.
    ///
    /// # Errors
    /// Returns a generation conflict for stale writers and fails closed on storage or fence errors.
    pub fn update_dynamic_policy(
        &self,
        expected: ConfigGeneration,
        policy: DynamicPolicy,
        actor: String,
        now_unix_ms: u64,
    ) -> Result<DynamicConfigRecord, AdminError> {
        self.runtime.wait(self.append_policy(
            expected,
            PolicyChange::Replace(policy),
            actor,
            now_unix_ms,
        ))
    }

    /// Restores a historical policy by appending a new generation with new actor evidence.
    ///
    /// # Errors
    /// Rejects a missing historical generation, stale writer, stale authority, or storage failure.
    pub fn rollback_dynamic_policy(
        &self,
        expected: ConfigGeneration,
        restore: ConfigGeneration,
        actor: String,
        now_unix_ms: u64,
    ) -> Result<DynamicConfigRecord, AdminError> {
        self.runtime.wait(self.append_policy(
            expected,
            PolicyChange::Restore(restore),
            actor,
            now_unix_ms,
        ))
    }

    async fn append_policy(
        &self,
        expected: ConfigGeneration,
        change: PolicyChange,
        actor: String,
        now_unix_ms: u64,
    ) -> Result<DynamicConfigRecord, AdminError> {
        let mut tx = self.transaction().await?;
        let record =
            append_policy_in_transaction(&mut tx, expected, change, actor, now_unix_ms).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(record)
    }

    /// Returns the current authority and policy generation-bound target.
    ///
    /// # Errors
    /// Rejects missing or inconsistent policy and storage failures.
    pub fn dynamic_policy_target(&self) -> Result<AdminTarget, AdminError> {
        Ok(self.policy_target(self.current_dynamic_policy()?.generation))
    }

    fn policy_target(&self, generation: ConfigGeneration) -> AdminTarget {
        AdminTarget {
            kind: "postgres-dynamic-policy".into(),
            id: format!(
                "{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                generation.get()
            ),
            tenant_id: None,
        }
    }

    fn policy_snapshot(&self, generation: ConfigGeneration) -> SafetySnapshot {
        SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: generation,
            governance_generation: 1,
            target_version: generation.get(),
        }
    }

    pub(super) fn policy_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, expected, _) = command_parts(command)?;
        if *target != self.policy_target(expected) || *target != self.dynamic_policy_target()? {
            return Err(AdminError::PlanStale);
        }
        Ok(self.policy_snapshot(expected))
    }

    pub(super) fn execute_policy_admin(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, expected, change) = command_parts(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action == *action
                && policy_receipt_matches(&mut tx, &record, expected).await?
            {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing
                || record.action != *action
                || record.payload_digest != digest
            {
                return Err(AdminError::StoreContract);
            }
            if *target != self.policy_target(expected) {
                return Err(AdminError::PlanStale);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let plan = load_live_plan(&mut tx, &record).await?;
            let command = postcard::to_allocvec(&action.command)
                .map_err(|_| AdminError::CanonicalEncoding)?;
            if plan.action_digest != *blake3::hash(&command).as_bytes() {
                return Err(AdminError::PlanDigestMismatch);
            }
            if plan.safety_snapshot != self.policy_snapshot(expected) {
                return Err(AdminError::PlanStale);
            }
            let now = crate::job_store::database_now(&mut tx)
                .await
                .map_err(|_| AdminError::StoreUnavailable)?;
            let result = append_policy_in_transaction(
                &mut tx,
                expected,
                change,
                action.actor.principal_id.clone(),
                now,
            )
            .await?;
            sqlx::query("INSERT INTO aequora_admin_policy_receipts VALUES ($1,$2,$3)")
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(generation_number(result.generation)?)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_policy_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        let (_, expected, _) = command_parts(&record.action.command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            policy_receipt_matches(&mut tx, record, expected).await
        })
    }
}

enum PolicyChange {
    Replace(DynamicPolicy),
    Restore(ConfigGeneration),
}

async fn append_policy_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    expected: ConfigGeneration,
    change: PolicyChange,
    actor: String,
    now_unix_ms: u64,
) -> Result<DynamicConfigRecord, AdminError> {
    let head: Option<i64> = sqlx::query_scalar(
        "SELECT generation FROM aequora_admin_policy_history ORDER BY generation DESC LIMIT 1",
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if head != Some(generation_number(expected)?) {
        return Err(AdminError::ConfigGenerationConflict);
    }
    let policy =
        match change {
            PolicyChange::Replace(policy) => policy,
            PolicyChange::Restore(restore) => {
                let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_policy_history WHERE generation=$1",
            )
            .bind(generation_number(restore)?)
            .fetch_optional(&mut **tx).await.map_err(db_error)?
            .ok_or(AdminError::ConfigGenerationNotFound)?;
                decode_record(row)?.policy
            }
        };
    let next = expected.next().ok_or(AdminError::GenerationExhausted)?;
    let record = new_record(next, policy, actor, now_unix_ms)?;
    // The unique successor key arbitrates concurrent writers that observed the same head.
    if !insert_generation(tx, &record).await? {
        return Err(AdminError::ConfigGenerationConflict);
    }
    Ok(record)
}

async fn policy_receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
    expected: ConfigGeneration,
) -> Result<bool, AdminError> {
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let next = expected.next().ok_or(AdminError::GenerationExhausted)?;
    let row: Option<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT h.generation,h.record FROM aequora_admin_policy_receipts r
         JOIN aequora_admin_policy_history h ON h.generation=r.result_generation
         WHERE r.operation_id=$1 AND r.action_digest=$2 AND h.generation=$3",
    )
    .bind(record.action.admin_operation_id.as_uuid())
    .bind(record.payload_digest.as_slice())
    .bind(generation_number(next)?)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    let Some(row) = row else { return Ok(false) };
    let result = decode_record(row)?;
    if result.created_by != record.action.actor.principal_id {
        return Ok(false);
    }
    let (_, _, change) = command_parts(&record.action.command)?;
    let policy = match change {
        PolicyChange::Replace(policy) => policy,
        PolicyChange::Restore(generation) => {
            let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_policy_history WHERE generation=$1",
            )
            .bind(generation_number(generation)?)
            .fetch_one(&mut **tx)
            .await
            .map_err(db_error)?;
            decode_record(row)?.policy
        }
    };
    Ok(result.policy == policy)
}

async fn insert_generation(
    tx: &mut Transaction<'_, Postgres>,
    record: &DynamicConfigRecord,
) -> Result<bool, AdminError> {
    let bytes = postcard::to_allocvec(record).map_err(|_| AdminError::CanonicalEncoding)?;
    let result = sqlx::query(
        "INSERT INTO aequora_admin_policy_history (generation,record) VALUES ($1,$2)
         ON CONFLICT DO NOTHING",
    )
    .bind(generation_number(record.generation)?)
    .bind(bytes)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(result.rows_affected() == 1)
}

fn new_record(
    generation: ConfigGeneration,
    policy: DynamicPolicy,
    actor: String,
    now_unix_ms: u64,
) -> Result<DynamicConfigRecord, AdminError> {
    if actor.trim().is_empty() || actor.len() > 512 {
        return Err(AdminError::StoreContract);
    }
    let digest = policy_digest(&policy)?;
    Ok(DynamicConfigRecord {
        generation,
        policy,
        digest,
        created_by: actor,
        created_at_unix_ms: now_unix_ms,
    })
}

fn decode_record((generation, bytes): (i64, Vec<u8>)) -> Result<DynamicConfigRecord, AdminError> {
    let record: DynamicConfigRecord =
        postcard::from_bytes(&bytes).map_err(|_| AdminError::StoreContract)?;
    if generation_number(record.generation)? != generation
        || policy_digest(&record.policy)? != record.digest
    {
        return Err(AdminError::StoreContract);
    }
    Ok(record)
}

fn policy_digest(policy: &DynamicPolicy) -> Result<[u8; 32], AdminError> {
    let encoded = postcard::to_allocvec(policy).map_err(|_| AdminError::CanonicalEncoding)?;
    if encoded.len() > MAX_DYNAMIC_POLICY_BYTES {
        return Err(AdminError::DynamicPolicyTooLarge);
    }
    Ok(*blake3::hash(&encoded).as_bytes())
}

fn generation_number(generation: ConfigGeneration) -> Result<i64, AdminError> {
    i64::try_from(generation.get()).map_err(|_| AdminError::GenerationExhausted)
}
