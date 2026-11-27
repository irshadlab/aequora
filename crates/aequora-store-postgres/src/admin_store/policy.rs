//! Append-only dynamic policy generations.

use super::{AdminBlockingRuntime, PostgresAdminStore, db_error};
use aequora_authority::admin::{
    AdminError, ConfigGeneration, DynamicConfigRecord, DynamicPolicy, MAX_DYNAMIC_POLICY_BYTES,
};
use sqlx::{Postgres, Transaction};

pub(crate) const MIGRATION_0009: &str = r"
CREATE TABLE aequora_admin_policy_history (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    record bytea NOT NULL CHECK (octet_length(record) <= 263168)
);
";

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
        let head: Option<i64> = sqlx::query_scalar(
            "SELECT generation FROM aequora_admin_policy_history ORDER BY generation DESC LIMIT 1",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_error)?;
        if head != Some(generation_number(expected)?) {
            return Err(AdminError::ConfigGenerationConflict);
        }
        let policy = match change {
            PolicyChange::Replace(policy) => policy,
            PolicyChange::Restore(restore) => {
                let row = sqlx::query_as(
                    "SELECT generation,record FROM aequora_admin_policy_history WHERE generation=$1",
                )
                .bind(generation_number(restore)?)
                .fetch_optional(&mut *tx).await.map_err(db_error)?
                .ok_or(AdminError::ConfigGenerationNotFound)?;
                decode_record(row)?.policy
            }
        };
        let next = expected.next().ok_or(AdminError::GenerationExhausted)?;
        let record = new_record(next, policy, actor, now_unix_ms)?;
        // The unique successor key arbitrates concurrent writers that observed the same head.
        if !insert_generation(&mut tx, &record).await? {
            return Err(AdminError::ConfigGenerationConflict);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(record)
    }
}

enum PolicyChange {
    Replace(DynamicPolicy),
    Restore(ConfigGeneration),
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
