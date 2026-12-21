//! Authority-fenced executor and immutable completion evidence for feed pause and resume.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminCommandExecutor, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::feed::ConsumerId;
use aequora_types::{AuthorityEpoch, AuthorityId, TenantId};
use sqlx::types::Uuid;

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationId, AdminOperationRecord,
    AdminOperationStatus, AdminPrincipal, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    db_error, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0045: &str = r"
ALTER TABLE aequora_feed_consumers ADD COLUMN status_revision bigint NOT NULL DEFAULT 1
    CHECK (status_revision > 0);
CREATE FUNCTION aequora_feed_registration_revision() RETURNS trigger LANGUAGE plpgsql
SET search_path FROM CURRENT AS $$
BEGIN
    IF NEW.registration IS DISTINCT FROM OLD.registration THEN
        NEW.status_revision := OLD.status_revision + 1;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER aequora_feed_registration_revision BEFORE UPDATE OF registration
    ON aequora_feed_consumers FOR EACH ROW EXECUTE FUNCTION aequora_feed_registration_revision();
CREATE TABLE aequora_admin_feed_status_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    consumer_id uuid NOT NULL REFERENCES aequora_feed_consumers,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    source_revision bigint NOT NULL CHECK (source_revision > 0),
    result_revision bigint NOT NULL CHECK (result_revision = source_revision + 1)
);
";

const TARGET_KIND: &str = "postgres-feed-consumer-status";

struct ConsumerStatusTarget {
    tenant: TenantId,
    consumer: ConsumerId,
    authority: AuthorityId,
    epoch: AuthorityEpoch,
    revision: i64,
}

fn command_target(command: &AdminCommand) -> Result<(ConsumerStatusTarget, bool), AdminError> {
    let (target, pause) = match command {
        AdminCommand::PauseConsumer { target } => (target, true),
        AdminCommand::ResumeConsumer { target } => (target, false),
        _ => return Err(AdminError::StoreContract),
    };
    let mut parts = target.id.split(':');
    let consumer = Uuid::parse_str(parts.next().ok_or(AdminError::PlanStale)?)
        .map_err(|_| AdminError::PlanStale)?;
    let authority = Uuid::parse_str(parts.next().ok_or(AdminError::PlanStale)?)
        .map_err(|_| AdminError::PlanStale)?;
    let epoch = parts
        .next()
        .ok_or(AdminError::PlanStale)?
        .parse()
        .map_err(|_| AdminError::PlanStale)?;
    let revision = parts
        .next()
        .ok_or(AdminError::PlanStale)?
        .parse()
        .map_err(|_| AdminError::PlanStale)?;
    if target.kind != TARGET_KIND || parts.next().is_some() || revision <= 0 || consumer.is_nil() {
        return Err(AdminError::PlanStale);
    }
    let result = ConsumerStatusTarget {
        tenant: target.tenant_id.ok_or(AdminError::PlanStale)?,
        consumer: ConsumerId::from_uuid(consumer),
        authority: AuthorityId::from_uuid(authority),
        epoch: AuthorityEpoch::new(epoch).map_err(|_| AdminError::PlanStale)?,
        revision,
    };
    if result.target() != *target {
        return Err(AdminError::PlanStale);
    }
    Ok((result, pause))
}

impl ConsumerStatusTarget {
    fn target(&self) -> AdminTarget {
        AdminTarget {
            kind: TARGET_KIND.to_owned(),
            id: format!(
                "{}:{}:{}:{}",
                self.consumer.as_uuid(),
                self.authority.as_uuid(),
                self.epoch.get(),
                self.revision
            ),
            tenant_id: Some(self.tenant),
        }
    }
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Builds an epoch- and revision-bound target for the current PostgreSQL feed consumer.
    ///
    /// # Errors
    /// Rejects missing targets, stale authority, and storage failures.
    pub fn feed_consumer_status_target(
        &self,
        tenant: TenantId,
        consumer: ConsumerId,
    ) -> Result<AdminTarget, AdminError> {
        let mut target = ConsumerStatusTarget {
            tenant,
            consumer,
            authority: self.authority.authority_id,
            epoch: self.authority.epoch,
            revision: 0,
        };
        target.revision = self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            self.lock_feed_status_revision(&mut tx, &target).await
        })?;
        Ok(target.target())
    }

    /// Verifies the committed pause or resume receipt and completes the original admin action.
    ///
    /// # Errors
    /// Rejects unauthorized recovery, missing or mismatched evidence, and storage failures.
    pub fn recover_feed_consumer_status(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
        now_unix_ms: u64,
    ) -> Result<AdminOperationRecord, AdminError> {
        self.recover_verified_completion(id, actor, now_unix_ms, |record| {
            self.verifies_feed_consumer_status(record)
        })
    }

    pub(super) fn verifies_feed_consumer_status(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        let (target, _) = command_target(&record.action.command)?;
        let digest = record.action.digest()?;
        if digest != record.payload_digest || target.authority != self.authority.authority_id {
            return Ok(false);
        }
        self.runtime.wait(async {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM aequora_admin_feed_status_receipts
                 WHERE operation_id=$1 AND consumer_id=$2 AND action_digest=$3 AND source_revision=$4)",
            )
            .bind(record.action.admin_operation_id.as_uuid()).bind(target.consumer.as_uuid()).bind(digest.as_slice())
            .bind(target.revision).fetch_one(&self.pool).await.map_err(db_error)
        })
    }

    async fn lock_feed_status_revision(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        target: &ConsumerStatusTarget,
    ) -> Result<i64, AdminError> {
        if target.authority != self.authority.authority_id || target.epoch != self.authority.epoch {
            return Err(AdminError::PlanStale);
        }
        sqlx::query_scalar(
            "SELECT status_revision FROM aequora_feed_consumers
             WHERE consumer_id=$1 AND tenant_id=$2 AND authority_id=$3 AND authority_epoch=$4 FOR UPDATE",
        )
        .bind(target.consumer.as_uuid()).bind(target.tenant.as_uuid())
        .bind(self.authority.authority_id.as_uuid())
        .bind(i64::try_from(target.epoch.get()).map_err(|_| AdminError::PlanStale)?)
        .fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::PlanStale)
    }
}

impl<R: AdminBlockingRuntime> AdminCommandExecutor for PostgresAdminStore<R> {
    fn safety_snapshot(&self, command: &AdminCommand) -> Result<SafetySnapshot, AdminError> {
        if matches!(
            command,
            AdminCommand::SetMaintenanceMode { .. } | AdminCommand::EmergencyStopWrites { .. }
        ) {
            return self.maintenance_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::RepairIntegrity { .. }) {
            return self.repair_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::ScanIntegrity { .. }) {
            return self.scan_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::BuildSnapshot { .. }) {
            return self.build_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::ExpireSnapshot { .. }) {
            return self.expiry_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::VerifySnapshot { .. }) {
            return self.snapshot_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::RevokeDevice { .. }) {
            return self.device_safety_snapshot(command);
        }
        if super::audit_export::supports_purge(command) {
            return self.export_purge_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::BumpScopeGeneration { .. }) {
            return self.scope_generation_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::ForceRebootstrap { .. }) {
            return self.rebootstrap_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::DrainRegion { .. }) {
            return self.region_drain_safety_snapshot(command);
        }
        if super::promotion::supports(command) {
            return self.promotion_safety(command);
        }
        if super::reviewed_governance::supports(command) {
            return self.reviewed_governance_safety(command);
        }
        if super::snapshot_export_custody::supports(command) {
            return self.snapshot_export_custody_safety(command);
        }
        if matches!(command, AdminCommand::CreateExport { .. }) {
            return self.audit_export_safety_snapshot(command);
        }
        if matches!(command, AdminCommand::UpdateCompatibility { .. }) {
            return self.compatibility_safety_snapshot(command);
        }
        if super::legal_hold::supports(command) {
            return self.legal_hold_safety_snapshot(command);
        }
        if super::tenant::supports(command) {
            return self.tenant_safety_snapshot(command);
        }
        if super::policy::supports(command) {
            return self.policy_safety_snapshot(command);
        }
        if super::jobs::supports(command) {
            return self.job_safety_snapshot(command);
        }
        let (target, _) = command_target(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let version = self.lock_feed_status_revision(&mut tx, &target).await?;
            if version != target.revision {
                return Err(AdminError::PlanStale);
            }
            Ok(SafetySnapshot {
                authority_epoch: target.epoch,
                policy_generation: ConfigGeneration::INITIAL,
                governance_generation: 1,
                target_version: u64::try_from(version).map_err(|_| AdminError::PlanStale)?,
            })
        })
    }

    fn execute(&self, action: &AdminAction) -> Result<ExecutionResult, AdminError> {
        if matches!(
            action.command,
            AdminCommand::SetMaintenanceMode { .. } | AdminCommand::EmergencyStopWrites { .. }
        ) {
            return self.execute_maintenance(action);
        }
        if matches!(action.command, AdminCommand::RepairIntegrity { .. }) {
            return self.execute_integrity_repair(action);
        }
        if matches!(action.command, AdminCommand::ScanIntegrity { .. }) {
            return self.execute_integrity_scan(action);
        }
        if matches!(action.command, AdminCommand::BuildSnapshot { .. }) {
            return self.execute_snapshot_build(action);
        }
        if matches!(action.command, AdminCommand::ExpireSnapshot { .. }) {
            return self.execute_snapshot_expiry(action);
        }
        if matches!(action.command, AdminCommand::VerifySnapshot { .. }) {
            return self.execute_snapshot_verification(action);
        }
        if matches!(action.command, AdminCommand::RevokeDevice { .. }) {
            return self.execute_device_revocation(action);
        }
        if super::audit_export::supports_purge(&action.command) {
            return self.execute_export_purge(action);
        }
        if matches!(action.command, AdminCommand::BumpScopeGeneration { .. }) {
            return self.execute_scope_generation(action);
        }
        if matches!(action.command, AdminCommand::ForceRebootstrap { .. }) {
            return self.execute_rebootstrap(action);
        }
        if matches!(action.command, AdminCommand::DrainRegion { .. }) {
            return self.execute_region_drain(action);
        }
        if super::promotion::supports(&action.command) {
            return self.execute_promotion_admin(action);
        }
        if super::reviewed_governance::supports(&action.command) {
            return self.execute_reviewed_governance(action);
        }
        if super::snapshot_export_custody::supports(&action.command) {
            return self.execute_snapshot_export_custody(action);
        }
        if matches!(action.command, AdminCommand::CreateExport { .. }) {
            return self.execute_audit_export(action);
        }
        if matches!(action.command, AdminCommand::UpdateCompatibility { .. }) {
            return self.execute_compatibility(action);
        }
        if super::legal_hold::supports(&action.command) {
            return self.execute_legal_hold(action);
        }
        if super::tenant::supports(&action.command) {
            return self.execute_tenant_admin(action);
        }
        if super::policy::supports(&action.command) {
            return self.execute_policy_admin(action);
        }
        if super::jobs::supports(&action.command) {
            return self.execute_job_admin(action);
        }
        let (target, pause) = command_target(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let version = self.lock_feed_status_revision(&mut tx, &target).await?;
            let saved: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT action_digest FROM aequora_admin_feed_status_receipts WHERE operation_id=$1",
            ).bind(id.as_uuid()).fetch_optional(&mut *tx).await.map_err(db_error)?;
            if let Some(saved) = saved {
                return if saved == digest { Ok(executed(AdminResultCode::IdempotentReplay)) }
                    else { Err(AdminError::StoreContract) };
            }
            let record = lock_operation(&mut tx, id).await?;
            if record.status != AdminOperationStatus::Executing || record.action != *action
                || record.payload_digest != digest
            {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            if version != target.revision {
                return Err(AdminError::PlanStale);
            }
            crate::feed_store::apply_admin_pause_or_resume(&mut tx, target.consumer, pause)
                .await.map_err(|_| AdminError::PostconditionNotVerified)?;
            let result_revision = self.lock_feed_status_revision(&mut tx, &target).await?;
            sqlx::query(
                "INSERT INTO aequora_admin_feed_status_receipts VALUES ($1,$2,$3,$4,$5)",
            ).bind(id.as_uuid()).bind(target.consumer.as_uuid()).bind(digest.as_slice())
                .bind(version).bind(result_revision).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
}

pub(super) fn executed(result_code: AdminResultCode) -> ExecutionResult {
    ExecutionResult {
        result_code,
        job_id: None,
        postcondition_verified: true,
    }
}
