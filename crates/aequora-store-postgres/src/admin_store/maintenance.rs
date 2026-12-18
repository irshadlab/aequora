//! Reviewed PostgreSQL maintenance configuration and completion evidence.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, MaintenanceMode, SafetySnapshot,
};
use aequora_types::{AuthorityEpoch, AuthorityId};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminPrincipal, AdminResultCode, ConfigGeneration, MaintenanceState,
    PostgresAdminStore, apply_maintenance_state, consumer_status::executed, db_error,
    decode_maintenance, encode, load_live_plan, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0046: &str = r"
CREATE TABLE aequora_admin_maintenance_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    source_generation bigint NOT NULL CHECK (source_generation > 0),
    result_generation bigint NOT NULL UNIQUE CHECK (result_generation = source_generation + 1),
    result_state bytea NOT NULL CHECK (octet_length(result_state) BETWEEN 1 AND 65536)
);
";

const TARGET_KIND: &str = "postgres-maintenance-state";

struct MaintenanceTarget {
    authority: AuthorityId,
    epoch: AuthorityEpoch,
    generation: ConfigGeneration,
}

impl MaintenanceTarget {
    fn target(&self) -> AdminTarget {
        AdminTarget {
            kind: TARGET_KIND.to_owned(),
            id: format!(
                "{}:{}:{}",
                self.authority.as_uuid(),
                self.epoch.get(),
                self.generation.get()
            ),
            tenant_id: None,
        }
    }

    fn from_command(command: &AdminCommand) -> Result<(Self, MaintenanceMode), AdminError> {
        let AdminCommand::SetMaintenanceMode { target, mode } = command else {
            return Err(AdminError::StoreContract);
        };
        let mut parts = target.id.split(':');
        let authority = Uuid::parse_str(parts.next().ok_or(AdminError::PlanStale)?)
            .map_err(|_| AdminError::PlanStale)?;
        let epoch = parts
            .next()
            .ok_or(AdminError::PlanStale)?
            .parse()
            .map_err(|_| AdminError::PlanStale)?;
        let generation = parts
            .next()
            .ok_or(AdminError::PlanStale)?
            .parse()
            .map_err(|_| AdminError::PlanStale)?;
        let parsed = Self {
            authority: AuthorityId::from_uuid(authority),
            epoch: AuthorityEpoch::new(epoch).map_err(|_| AdminError::PlanStale)?,
            generation: ConfigGeneration::new(generation)?,
        };
        if parsed.target() != *target {
            return Err(AdminError::PlanStale);
        }
        Ok((parsed, *mode))
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns the current authority- and generation-bound target for maintenance planning.
    ///
    /// # Errors
    /// Rejects uninitialized state, stale authority, and unavailable storage.
    pub fn maintenance_target(&self) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let state = lock_maintenance(&mut tx).await?;
            Ok(MaintenanceTarget {
                authority: self.authority.authority_id,
                epoch: self.authority.epoch,
                generation: state.generation,
            }
            .target())
        })
    }

    /// Completes an interrupted maintenance admin action using its committed state receipt.
    ///
    /// # Errors
    /// Rejects unauthorized recovery, invalid evidence, and unavailable storage.
    pub fn recover_maintenance_completion(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
        now_unix_ms: u64,
    ) -> Result<AdminOperationRecord, AdminError> {
        self.recover_verified_completion(id, actor, now_unix_ms, |record| {
            let (target, mode) = MaintenanceTarget::from_command(&record.action.command)?;
            let digest = record.action.digest()?;
            if digest != record.payload_digest || target.authority != self.authority.authority_id {
                return Ok(false);
            }
            self.runtime.wait(async {
                let row: Option<(i64, Vec<u8>)> = sqlx::query_as(
                    "SELECT result_generation,result_state FROM aequora_admin_maintenance_receipts
                     WHERE operation_id=$1 AND action_digest=$2 AND source_generation=$3",
                )
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(generation_number(target.generation)?)
                .fetch_optional(&self.pool)
                .await
                .map_err(db_error)?;
                let Some(row) = row else { return Ok(false) };
                let state = decode_maintenance(row)?;
                Ok(Some(state.generation) == target.generation.next()
                    && state.mode == mode
                    && state.reason == record.action.reason)
            })
        })
    }

    pub(super) fn maintenance_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, _) = MaintenanceTarget::from_command(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let state = lock_maintenance(&mut tx).await?;
            self.verify_maintenance_target(&target, state)?;
            Ok(maintenance_snapshot(&target))
        })
    }

    pub(super) fn execute_maintenance(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, mode) = MaintenanceTarget::from_command(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            if target.authority != self.authority.authority_id || target.epoch != self.authority.epoch {
                return Err(AdminError::PlanStale);
            }
            let prior = lock_maintenance(&mut tx).await?;
            let saved: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT action_digest FROM aequora_admin_maintenance_receipts WHERE operation_id=$1",
            ).bind(id.as_uuid()).fetch_optional(&mut *tx).await.map_err(db_error)?;
            if let Some(saved) = saved {
                return if saved == digest { Ok(executed(AdminResultCode::IdempotentReplay)) }
                    else { Err(AdminError::StoreContract) };
            }
            self.verify_maintenance_target(&target, prior)?;
            let record = lock_operation(&mut tx, id).await?;
            if record.status != AdminOperationStatus::Executing || record.action != *action
                || record.payload_digest != digest
            {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let plan = load_live_plan(&mut tx, &record).await?;
            let command = postcard::to_allocvec(&action.command).map_err(|_| AdminError::CanonicalEncoding)?;
            if plan.action_digest != *blake3::hash(&command).as_bytes() {
                return Err(AdminError::PlanDigestMismatch);
            }
            if plan.safety_snapshot != maintenance_snapshot(&target) {
                return Err(AdminError::PlanStale);
            }
            let effective_at_unix_ms = crate::job_store::database_now(&mut tx).await
                .map_err(|_| AdminError::StoreUnavailable)?;
            let next = apply_maintenance_state(&mut tx, target.generation, MaintenanceState {
                mode, reason: action.reason, effective_at_unix_ms, ..prior
            }).await?;
            sqlx::query("INSERT INTO aequora_admin_maintenance_receipts VALUES ($1,$2,$3,$4,$5)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(generation_number(target.generation)?)
                .bind(generation_number(next.generation)?).bind(encode(&next)?)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    fn verify_maintenance_target(
        &self,
        target: &MaintenanceTarget,
        state: MaintenanceState,
    ) -> Result<(), AdminError> {
        if target.authority != self.authority.authority_id
            || target.epoch != self.authority.epoch
            || target.generation != state.generation
        {
            return Err(AdminError::PlanStale);
        }
        Ok(())
    }
}

fn maintenance_snapshot(target: &MaintenanceTarget) -> SafetySnapshot {
    SafetySnapshot {
        authority_epoch: target.epoch,
        policy_generation: target.generation,
        governance_generation: 1,
        target_version: target.generation.get(),
    }
}

fn generation_number(value: ConfigGeneration) -> Result<i64, AdminError> {
    i64::try_from(value.get()).map_err(|_| AdminError::GenerationExhausted)
}

async fn lock_maintenance(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<MaintenanceState, AdminError> {
    let row = sqlx::query_as(
        "SELECT generation,record FROM aequora_admin_maintenance WHERE singleton=TRUE FOR UPDATE",
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(AdminError::StoreContract)?;
    decode_maintenance(row)
}
