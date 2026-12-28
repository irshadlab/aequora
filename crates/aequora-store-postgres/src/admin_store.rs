//! Authority-fenced PostgreSQL persistence for the synchronous admin service.

use aequora_authority::{
    AuthorityCommitContext,
    admin::{
        AdminApproval, AdminAuditEvent, AdminAuditEventKind, AdminAuditSink, AdminCommand,
        AdminError, AdminOperationId, AdminOperationRecord, AdminOperationStatus, AdminPlan,
        AdminPrincipal, AdminResultCode, AdminStore, ApprovalId, ApprovalStatus, BeginOperation,
        ConfigGeneration, MaintenanceState, MaintenanceStateStore, PlanId, requires_approval,
        requires_plan,
    },
};
use aequora_store::{StoreError, StoreErrorReason};
use sqlx::{PgPool, Postgres, Transaction};
use std::{future::Future, sync::Arc};

mod audit_export;
mod incident_registry;
mod promotion;
pub(crate) use incident_registry::MIGRATION_0079;
pub use incident_registry::PostgresIncidentRegistry;
mod reviewed_governance;
pub(crate) use promotion::MIGRATION_0078;
pub use promotion::PromotionAdminRequest;
#[cfg(target_os = "linux")]
pub use reviewed_governance::FileIncidentSurface;
mod snapshot_export_custody;
pub use audit_export::{AuditExportArtifact, AuditExportRequest};
pub(crate) use audit_export::{MIGRATION_0063, MIGRATION_0064};
pub use reviewed_governance::{
    DomainErasureApplication, DomainErasureBinding, DomainErasureRoute, DomainErasureRouter,
    ExternalGovernanceProgress, GovernanceWork, GovernanceWorkReceipt, GovernanceWorkSpec,
    GovernanceWorkerError, MappedDomainErasureCommand, PostgresFencedIncidentPreparer,
    PostgresIncidentCustodyProvider, ReviewedDomainErasureHandler,
    ReviewedExternalGovernanceHandler, incident_bundle_purge_work, incident_bundle_work,
    register_reviewed_governance_jobs,
};
pub(crate) use reviewed_governance::{
    MIGRATION_0075, MIGRATION_0077, MIGRATION_0080, authorize_domain_erasure_commit,
    record_domain_erasure_commit,
};
pub(crate) use snapshot_export_custody::MIGRATION_0072;
pub use snapshot_export_custody::{SnapshotExportContract, SnapshotExportCustodyRequest};
mod compatibility;
pub(crate) use compatibility::MIGRATION_0061;
pub use compatibility::PublishedCompatibilityPolicy;
mod scope_generation;
pub use scope_generation::ScopeGenerationRequirement;
pub(crate) use scope_generation::{MIGRATION_0067, recovery_floor};
mod rebootstrap;
pub use rebootstrap::{
    DeviceRebootstrapRequest, DeviceRebootstrapRequirement, PostgresInstallationSink,
};
pub(crate) use rebootstrap::{MIGRATION_0066, rebootstrap_pending};
mod region_drain;
pub(crate) use region_drain::MIGRATION_0065;
mod consumer_status;
mod device;
pub(crate) use device::MIGRATION_0053;
mod jobs;
mod maintenance;
pub(crate) use consumer_status::MIGRATION_0045;
pub(crate) use jobs::{MIGRATION_0049, MIGRATION_0050, MIGRATION_0052};
pub(crate) use maintenance::{
    MIGRATION_0046, MIGRATION_0047, MIGRATION_0048, check_maintenance_write_fence,
    worker_admission_allowed,
};
mod legal_hold;
pub(crate) use legal_hold::{
    MIGRATION_0060, MIGRATION_0062, MIGRATION_0068, journal_hold_limit, lock_tenant,
    snapshot_hold_blocks,
};
mod integrity_repair;
pub(crate) use integrity_repair::MIGRATION_0059;
pub use integrity_repair::{
    IntegrityRepairDispatch, IntegrityRepairReceipt, IntegrityRepairRequest,
};
pub(crate) mod integrity_scan;
mod policy;
mod snapshot;
pub use integrity_scan::IntegrityScanRequest;
pub(crate) use integrity_scan::MIGRATION_0058;
pub(crate) mod snapshot_build;
mod snapshot_expiry;
pub(crate) use snapshot_build::MIGRATION_0057;
pub use snapshot_build::SnapshotBuildRequest;
pub(crate) use snapshot_expiry::MIGRATION_0056;
mod tenant;
pub(crate) use policy::{MIGRATION_0009, MIGRATION_0051};
pub(crate) use snapshot::{MIGRATION_0055, record_snapshot_root, snapshot_root};
pub use tenant::TenantAccessMode;
pub(crate) use tenant::{MIGRATION_0054, current_tenant_access};

pub(crate) const MIGRATION_0008: &str = r"
CREATE TABLE aequora_admin_operations (
    operation_id uuid PRIMARY KEY,
    record bytea NOT NULL CHECK (octet_length(record) <= 65536)
);
CREATE TABLE aequora_admin_plans (
    plan_id uuid PRIMARY KEY,
    record bytea NOT NULL CHECK (octet_length(record) <= 65536)
);
CREATE TABLE aequora_admin_approvals (
    approval_id uuid PRIMARY KEY,
    operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations(operation_id),
    record bytea NOT NULL CHECK (octet_length(record) <= 65536)
);
CREATE TABLE aequora_admin_audit_events (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    operation_id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('requested','denied','approval_requested','approved',
        'executing','completed','failed','break_glass_used')),
    record bytea NOT NULL CHECK (octet_length(record) <= 65536)
);
CREATE INDEX aequora_admin_audit_operation_idx ON aequora_admin_audit_events (operation_id,sequence);
CREATE INDEX aequora_admin_audit_kind_idx ON aequora_admin_audit_events (operation_id,kind);
CREATE TABLE aequora_admin_maintenance (
    singleton boolean PRIMARY KEY CHECK (singleton),
    generation bigint NOT NULL CHECK (generation > 0),
    record bytea NOT NULL CHECK (octet_length(record) <= 65536)
);
";

const MAX_RECORD_BYTES: usize = 65_536;

/// Bridges the existing synchronous admin service onto the host's `SQLx` runtime.
/// Invoke the admin service on the host's blocking executor.
pub trait AdminBlockingRuntime: Send + Sync {
    /// Waits for an `SQLx` operation from a thread that may block.
    ///
    /// # Errors
    /// Returns the operation error or `StoreUnavailable` when the host cannot drive it.
    fn wait<T>(
        &self,
        work: impl Future<Output = Result<T, AdminError>> + Send,
    ) -> Result<T, AdminError>;
}

/// Implements both the admin store and its durable audit sink. Use the same instance
/// for both parts of the service so execution is gated on its own audit evidence.
pub struct PostgresAdminStore<R> {
    pool: PgPool,
    authority: AuthorityCommitContext,
    runtime: R,
    job_registry: Option<Arc<aequora_authority::jobs::JobRegistry>>,
    snapshot_export_contract: Option<Arc<SnapshotExportContract>>,
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    #[must_use]
    pub const fn new(pool: PgPool, authority: AuthorityCommitContext, runtime: R) -> Self {
        Self {
            pool,
            authority,
            runtime,
            job_registry: None,
            snapshot_export_contract: None,
        }
    }

    /// Supplies the current host job contracts for guarded retry.
    #[must_use]
    pub fn with_job_registry(
        mut self,
        registry: Arc<aequora_authority::jobs::JobRegistry>,
    ) -> Self {
        self.job_registry = Some(registry);
        self
    }

    /// Registers the host's trusted canonical snapshot mapping and bounded export policy.
    #[must_use]
    pub fn with_snapshot_export_contract(mut self, contract: Arc<SnapshotExportContract>) -> Self {
        self.snapshot_export_contract = Some(contract);
        self
    }

    async fn transaction(&self) -> Result<Transaction<'_, Postgres>, AdminError> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        crate::lock_authority_for_write(&mut tx, self.authority)
            .await
            .map_err(|error| store_error(&error))?;
        Ok(tx)
    }

    /// Records verified completion without invoking the action executor again.
    /// The verifier must read durable subsystem evidence for this exact operation and confirm
    /// that the original execution or its linked job has completed successfully. It runs
    /// outside the transaction and may be called concurrently by more than one operator.
    ///
    /// # Errors
    /// Rejects unauthorized operators, a non-executing record, missing execution audit,
    /// unverified completion, stale state or authority, and storage failures.
    pub fn recover_verified_completion(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
        now_unix_ms: u64,
        verify: impl FnOnce(&AdminOperationRecord) -> Result<bool, AdminError>,
    ) -> Result<AdminOperationRecord, AdminError> {
        use AdminOperationStatus::{Completed, Executing};
        let observed = self.operation(id)?.ok_or(AdminError::StoreContract)?;
        observed.authorize_completion_recovery(actor, now_unix_ms)?;
        if observed.status == Completed {
            return Ok(observed);
        }
        if observed.status != Executing || now_unix_ms < observed.created_at_unix_ms {
            return Err(AdminError::StoreContract);
        }
        if !verify(&observed)? {
            return Err(AdminError::PostconditionNotVerified);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            lock_audit_operation(&mut tx, id).await?;
            let mut record = lock_operation(&mut tx, id).await?;
            if record.status == Completed {
                tx.commit().await.map_err(db_error)?;
                return Ok(record);
            }
            if record != observed {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let finished = crate::job_store::database_now(&mut tx)
                .await
                .map_err(|_| AdminError::StoreUnavailable)?;
            record.authorize_completion_recovery(actor, finished)?;
            if finished < record.created_at_unix_ms {
                return Err(AdminError::StoreContract);
            }
            record.status = Completed;
            record.result_code = Some(AdminResultCode::Applied);
            record.completed_at_unix_ms = Some(finished);
            update_operation(&mut tx, id, &record).await?;
            insert_audit(
                &mut tx,
                &AdminAuditEvent {
                    admin_operation_id: id,
                    actor_id: actor.principal_id.clone(),
                    action_kind: record.action.command.kind(),
                    event_kind: AdminAuditEventKind::Completed,
                    at_unix_ms: finished,
                },
            )
            .await?;
            tx.commit().await.map_err(db_error)?;
            Ok(record)
        })
    }

    /// Recovers interrupted PostgreSQL admin actions from the matching subsystem receipt.
    ///
    /// # Errors
    /// Rejects interrupted actions without supported, matching evidence, unauthorized
    /// recovery, stale authority, and storage failures.
    pub fn recover_postgres_completion(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
        now_unix_ms: u64,
    ) -> Result<AdminOperationRecord, AdminError> {
        self.recover_verified_completion(id, actor, now_unix_ms, |record| {
            match &record.action.command {
                AdminCommand::SetMaintenanceMode { .. }
                | AdminCommand::EmergencyStopWrites { .. } => {
                    self.verifies_maintenance_completion(record)
                }
                AdminCommand::PauseConsumer { .. } | AdminCommand::ResumeConsumer { .. } => {
                    self.verifies_feed_consumer_status(record)
                }
                AdminCommand::ResetConsumer { .. } => {
                    self.runtime
                        .wait(crate::feed_store::admin_evidence::verifies_feed_completion(
                            &self.pool, record,
                        ))
                }
                AdminCommand::VerifySnapshot { .. } => self.verifies_snapshot_completion(record),
                AdminCommand::ExpireSnapshot { .. } => self.verifies_expiry_completion(record),
                AdminCommand::BuildSnapshot { .. } => self.verifies_build_completion(record),
                AdminCommand::ScanIntegrity { .. } => self.verifies_scan_completion(record),
                AdminCommand::RepairIntegrity { .. } => self.verifies_repair_completion(record),
                AdminCommand::UpdateCompatibility { .. } => {
                    self.verifies_compatibility_completion(record)
                }
                AdminCommand::BumpScopeGeneration { .. } => {
                    self.verifies_scope_generation_completion(record)
                }
                AdminCommand::ForceRebootstrap { .. } => {
                    self.verifies_rebootstrap_completion(record)
                }
                AdminCommand::DrainRegion { .. } => self.verifies_region_drain_completion(record),
                command if promotion::supports(command) => {
                    self.verifies_promotion_completion(record)
                }
                command if reviewed_governance::supports(command) => {
                    self.verifies_reviewed_governance_completion(record)
                }
                command if snapshot_export_custody::supports(command) => {
                    self.verifies_snapshot_export_custody(record)
                }
                AdminCommand::CreateExport { .. } => self.verifies_audit_export_completion(record),
                command if audit_export::supports_purge(command) => {
                    self.verifies_export_purge_completion(record)
                }
                AdminCommand::RevokeDevice { .. } => self.verifies_device_completion(record),
                command if legal_hold::supports(command) => {
                    self.verifies_legal_hold_completion(record)
                }
                command if tenant::supports(command) => self.verifies_tenant_completion(record),
                command if jobs::supports(command) => self.verifies_job_completion(record),
                command if policy::supports(command) => self.verifies_policy_completion(record),
                _ => Ok(false),
            }
        })
    }

    /// Recovers a reviewed feed reset, pin renewal, cutover, or broker action
    /// from its exact committed receipt.
    ///
    /// # Errors
    /// Rejects missing or mismatched evidence, an unauthorized caller, stale authority,
    /// and storage failures. The operation executor is never called during recovery.
    pub fn recover_feed_completion(
        &self,
        id: AdminOperationId,
        actor: &AdminPrincipal,
        now_unix_ms: u64,
    ) -> Result<AdminOperationRecord, AdminError> {
        self.recover_verified_completion(id, actor, now_unix_ms, |record| {
            self.runtime
                .wait(crate::feed_store::admin_evidence::verifies_feed_completion(
                    &self.pool, record,
                ))
        })
    }

    /// Creates initial maintenance state or returns the existing durable state.
    ///
    /// # Errors
    /// Rejects an invalid initialization generation, stale authority, or storage failure.
    pub fn initialize_maintenance(
        &self,
        initial: MaintenanceState,
    ) -> Result<MaintenanceState, AdminError> {
        if initial.generation != ConfigGeneration::INITIAL {
            return Err(AdminError::InvalidGeneration);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let encoded = encode(&initial)?;
            let inserted = sqlx::query(
                "INSERT INTO aequora_admin_maintenance (singleton,generation,record)
                 VALUES (TRUE,1,$1) ON CONFLICT DO NOTHING",
            )
            .bind(&encoded)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if inserted.rows_affected() == 1 {
                maintenance::update_maintenance_write_fence(&mut tx, &encoded).await?;
            }
            let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_maintenance WHERE singleton=TRUE",
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(db_error)?;
            let state = decode_maintenance(row)?;
            tx.commit().await.map_err(db_error)?;
            Ok(state)
        })
    }

    /// Loads a bounded page of audit evidence for one admin operation.
    ///
    /// # Errors
    /// Rejects invalid bounds, inconsistent records, and storage failures.
    pub fn audit_events(
        &self,
        operation: AdminOperationId,
        after: i64,
        limit: u16,
    ) -> Result<Vec<(i64, AdminAuditEvent)>, AdminError> {
        if after < 0 || !(1..=128).contains(&limit) {
            return Err(AdminError::StoreContract);
        }
        self.runtime.wait(async {
            let rows: Vec<(i64, Vec<u8>)> = sqlx::query_as(
                "SELECT sequence,record FROM aequora_admin_audit_events
                 WHERE operation_id=$1 AND sequence>$2 ORDER BY sequence LIMIT $3",
            )
            .bind(operation.as_uuid())
            .bind(after)
            .bind(i64::from(limit))
            .fetch_all(&self.pool)
            .await
            .map_err(db_error)?;
            rows.into_iter()
                .map(|(sequence, bytes)| {
                    let event: AdminAuditEvent = decode(&bytes)?;
                    if event.admin_operation_id != operation {
                        return Err(AdminError::StoreContract);
                    }
                    Ok((sequence, event))
                })
                .collect()
        })
    }
}

impl<R: AdminBlockingRuntime> AdminStore for PostgresAdminStore<R> {
    fn begin_operation(&self, record: AdminOperationRecord) -> Result<BeginOperation, AdminError> {
        use AdminOperationStatus::{AwaitingApproval, Pending};
        if record.payload_digest != record.action.digest()?
            || requires_approval(&record.action.command) != (record.status == AwaitingApproval)
            || !matches!(
                (record.status, record.approval_id),
                (Pending, None) | (AwaitingApproval, Some(_))
            )
            || record.result_code.is_some()
            || record.job_id.is_some()
            || record.completed_at_unix_ms.is_some()
        {
            return Err(AdminError::StoreContract);
        }
        let id = record.action.admin_operation_id.as_uuid();
        let bytes = encode(&record)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let count = sqlx::query(
                "INSERT INTO aequora_admin_operations (operation_id,record)
                 VALUES ($1,$2) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(bytes)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?
            .rows_affected();
            tx.commit().await.map_err(db_error)?;
            Ok(if count == 1 {
                BeginOperation::Inserted
            } else {
                BeginOperation::Existing
            })
        })
    }

    fn operation(&self, id: AdminOperationId) -> Result<Option<AdminOperationRecord>, AdminError> {
        self.runtime.wait(async {
            let bytes: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT record FROM aequora_admin_operations WHERE operation_id=$1",
            )
            .bind(id.as_uuid())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?;
            bytes
                .as_deref()
                .map(|value| decode_operation(id, value))
                .transpose()
        })
    }

    fn update_operation(&self, record: AdminOperationRecord) -> Result<(), AdminError> {
        self.runtime.wait(async {
            let id = record.action.admin_operation_id;
            let mut tx = self.transaction().await?;
            let saved = lock_operation(&mut tx, id).await?;
            verify_transition(&saved, &record)?;
            if record.status == AdminOperationStatus::Executing && saved.status != record.status {
                require_audit(&mut tx, id, AdminAuditEventKind::Requested).await?;
                if record.action.actor.break_glass_session_id.is_some() {
                    require_audit(&mut tx, id, AdminAuditEventKind::BreakGlassUsed).await?;
                }
                if saved.status == AdminOperationStatus::Approved {
                    require_audit(&mut tx, id, AdminAuditEventKind::Approved).await?;
                }
                require_live_plan(&mut tx, &record).await?;
            } else {
                require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            }
            update_operation(&mut tx, id, &record).await?;
            tx.commit().await.map_err(db_error)
        })
    }

    fn put_plan(&self, plan: AdminPlan) -> Result<(), AdminError> {
        let bytes = encode(&plan)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let changed = sqlx::query(
                "INSERT INTO aequora_admin_plans (plan_id,record) VALUES ($1,$2)
                 ON CONFLICT(plan_id) DO UPDATE SET record=EXCLUDED.record
                 WHERE aequora_admin_plans.record=EXCLUDED.record",
            )
            .bind(plan.plan_id.as_uuid())
            .bind(bytes)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            if changed.rows_affected() != 1 {
                return Err(AdminError::PlanDigestMismatch);
            }
            tx.commit().await.map_err(db_error)
        })
    }

    fn plan(&self, id: PlanId) -> Result<Option<AdminPlan>, AdminError> {
        self.runtime.wait(async {
            let bytes: Option<Vec<u8>> =
                sqlx::query_scalar("SELECT record FROM aequora_admin_plans WHERE plan_id=$1")
                    .bind(id.as_uuid())
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(db_error)?;
            bytes
                .as_deref()
                .map(|value| {
                    let plan: AdminPlan = decode(value)?;
                    if plan.plan_id != id {
                        return Err(AdminError::StoreContract);
                    }
                    Ok(plan)
                })
                .transpose()
        })
    }

    fn put_approval(&self, approval: AdminApproval) -> Result<(), AdminError> {
        if approval.status != ApprovalStatus::AwaitingApproval || approval.approver.is_some() {
            return Err(AdminError::StoreContract);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, approval.admin_operation_id).await?;
            verify_approval_binding(&record, &approval)?;
            if record.status != AdminOperationStatus::AwaitingApproval {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, approval.admin_operation_id, AdminAuditEventKind::Requested).await?;
            let changed = sqlx::query(
                "INSERT INTO aequora_admin_approvals (approval_id,operation_id,record) VALUES ($1,$2,$3)
                 ON CONFLICT(approval_id) DO UPDATE SET record=EXCLUDED.record
                 WHERE aequora_admin_approvals.record=EXCLUDED.record",
            )
            .bind(approval.approval_id.as_uuid()).bind(approval.admin_operation_id.as_uuid())
            .bind(encode(&approval)?).execute(&mut *tx).await.map_err(db_error)?;
            if changed.rows_affected() != 1 {
                return Err(AdminError::StoreContract);
            }
            tx.commit().await.map_err(db_error)
        })
    }

    fn approval(&self, id: ApprovalId) -> Result<Option<AdminApproval>, AdminError> {
        self.runtime.wait(async {
            let row: Option<(uuid::Uuid, Vec<u8>)> = sqlx::query_as(
                "SELECT operation_id,record FROM aequora_admin_approvals WHERE approval_id=$1",
            )
            .bind(id.as_uuid())
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?;
            row.map(|(operation, value)| decode_approval(id, operation, &value))
                .transpose()
        })
    }

    fn decide_approval(
        &self,
        record: AdminOperationRecord,
        approval: AdminApproval,
    ) -> Result<bool, AdminError> {
        verify_approval_binding(&record, &approval)?;
        self.runtime.wait(async {
            let id = record.action.admin_operation_id;
            let mut tx = self.transaction().await?;
            let saved = lock_operation(&mut tx, id).await?;
            let row: (uuid::Uuid, Vec<u8>) = sqlx::query_as(
                "SELECT operation_id,record FROM aequora_admin_approvals
                 WHERE approval_id=$1 FOR UPDATE",
            )
            .bind(approval.approval_id.as_uuid())
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_error)?
            .ok_or(AdminError::ApprovalNotFound)?;
            let prior = decode_approval(approval.approval_id, row.0, &row.1)?;
            if saved.status != AdminOperationStatus::AwaitingApproval
                || prior.status != ApprovalStatus::AwaitingApproval
            {
                return Ok(false);
            }
            verify_decision(&saved, &prior, &record, &approval)?;
            require_audit(&mut tx, id, AdminAuditEventKind::ApprovalRequested).await?;
            let now = crate::job_store::database_now(&mut tx)
                .await
                .map_err(|_| AdminError::StoreUnavailable)?;
            match approval.status {
                ApprovalStatus::Approved if now >= prior.expires_at_unix_ms => {
                    return Err(AdminError::ApprovalExpired);
                }
                ApprovalStatus::Expired if now < prior.expires_at_unix_ms => {
                    return Err(AdminError::StoreContract);
                }
                _ => {}
            }
            if record.status == AdminOperationStatus::Approved {
                require_live_plan(&mut tx, &record).await?;
                update_operation(&mut tx, id, &record).await?;
            }
            sqlx::query("UPDATE aequora_admin_approvals SET record=$2 WHERE approval_id=$1")
                .bind(approval.approval_id.as_uuid())
                .bind(encode(&approval)?)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(true)
        })
    }
}

impl<R: AdminBlockingRuntime> AdminAuditSink for PostgresAdminStore<R> {
    fn record(&self, event: AdminAuditEvent) -> Result<(), AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            // A per-operation lock keeps page sequence order consistent with commit order,
            // including denied requests for which there is no operation record to lock.
            lock_audit_operation(&mut tx, event.admin_operation_id).await?;
            if event.event_kind != AdminAuditEventKind::Denied {
                verify_audit_actor(&mut tx, &event).await?;
            }
            insert_audit(&mut tx, &event).await?;
            tx.commit().await.map_err(db_error)
        })
    }
}

async fn lock_audit_operation(
    tx: &mut Transaction<'_, Postgres>,
    id: AdminOperationId,
) -> Result<(), AdminError> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text, 824291))")
        .bind(id.as_uuid())
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

async fn insert_audit(
    tx: &mut Transaction<'_, Postgres>,
    event: &AdminAuditEvent,
) -> Result<(), AdminError> {
    sqlx::query(
        "INSERT INTO aequora_admin_audit_events (operation_id,kind,record) VALUES ($1,$2,$3)",
    )
    .bind(event.admin_operation_id.as_uuid())
    .bind(event_kind(event.event_kind))
    .bind(encode(event)?)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(())
}

impl<R: AdminBlockingRuntime> MaintenanceStateStore for PostgresAdminStore<R> {
    fn current(&self) -> Result<MaintenanceState, AdminError> {
        self.runtime.wait(async {
            let row = sqlx::query_as(
                "SELECT generation,record FROM aequora_admin_maintenance WHERE singleton=TRUE",
            )
            .fetch_optional(&self.pool)
            .await
            .map_err(db_error)?
            .ok_or(AdminError::StoreContract)?;
            decode_maintenance(row)
        })
    }

    fn compare_and_swap(
        &self,
        expected: ConfigGeneration,
        next: MaintenanceState,
    ) -> Result<MaintenanceState, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let next = apply_maintenance_state(&mut tx, expected, next).await?;
            tx.commit().await.map_err(db_error)?;
            Ok(next)
        })
    }
}

async fn apply_maintenance_state(
    tx: &mut Transaction<'_, Postgres>,
    expected: ConfigGeneration,
    mut next: MaintenanceState,
) -> Result<MaintenanceState, AdminError> {
    next.generation = expected.next().ok_or(AdminError::GenerationExhausted)?;
    let current = i64::try_from(expected.get()).map_err(|_| AdminError::GenerationExhausted)?;
    let new = i64::try_from(next.generation.get()).map_err(|_| AdminError::GenerationExhausted)?;
    let encoded = encode(&next)?;
    let changed = sqlx::query(
        "UPDATE aequora_admin_maintenance SET generation=$2,record=$3
         WHERE singleton=TRUE AND generation=$1",
    )
    .bind(current)
    .bind(new)
    .bind(&encoded)
    .execute(&mut **tx)
    .await
    .map_err(db_error)?;
    if changed.rows_affected() != 1 {
        return Err(AdminError::ConfigGenerationConflict);
    }
    maintenance::update_maintenance_write_fence(tx, &encoded).await?;
    Ok(next)
}

fn decode_maintenance((generation, bytes): (i64, Vec<u8>)) -> Result<MaintenanceState, AdminError> {
    let state: MaintenanceState = decode(&bytes)?;
    if i64::try_from(state.generation.get()) != Ok(generation) {
        return Err(AdminError::StoreContract);
    }
    Ok(state)
}

async fn verify_audit_actor(
    tx: &mut Transaction<'_, Postgres>,
    event: &AdminAuditEvent,
) -> Result<(), AdminError> {
    let record = lock_operation(tx, event.admin_operation_id).await?;
    if event.action_kind != record.action.command.kind() {
        return Err(AdminError::StoreContract);
    }
    if event.event_kind == AdminAuditEventKind::Approved {
        let id = record.approval_id.ok_or(AdminError::ApprovalNotRequired)?;
        let bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT record FROM aequora_admin_approvals WHERE approval_id=$1 AND operation_id=$2",
        )
        .bind(id.as_uuid())
        .bind(event.admin_operation_id.as_uuid())
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?
        .ok_or(AdminError::ApprovalNotFound)?;
        let approval = decode_approval(id, event.admin_operation_id.as_uuid(), &bytes)?;
        if approval.status != ApprovalStatus::Approved
            || approval.approver.as_deref() != Some(event.actor_id.as_str())
        {
            return Err(AdminError::StoreContract);
        }
    } else if event.actor_id != record.action.actor.principal_id {
        return Err(AdminError::StoreContract);
    }
    Ok(())
}

async fn require_live_plan(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<(), AdminError> {
    if !requires_plan(&record.action.command) {
        return Ok(());
    }
    load_live_plan(tx, record).await.map(|_| ())
}

async fn load_live_plan(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<AdminPlan, AdminError> {
    let reference = record.action.plan.ok_or(AdminError::PlanRequired)?;
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT record FROM aequora_admin_plans WHERE plan_id=$1")
            .bind(reference.plan_id.as_uuid())
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_error)?
            .ok_or(AdminError::PlanNotFound)?;
    let plan: AdminPlan = decode(&bytes)?;
    if plan.plan_id != reference.plan_id || plan.action_digest != reference.action_digest {
        return Err(AdminError::PlanDigestMismatch);
    }
    let now = crate::job_store::database_now(tx)
        .await
        .map_err(|_| AdminError::StoreUnavailable)?;
    if now >= plan.expires_at_unix_ms {
        return Err(AdminError::PlanExpired);
    }
    Ok(plan)
}

async fn lock_operation(
    tx: &mut Transaction<'_, Postgres>,
    id: AdminOperationId,
) -> Result<AdminOperationRecord, AdminError> {
    let value: Vec<u8> = sqlx::query_scalar(
        "SELECT record FROM aequora_admin_operations WHERE operation_id=$1 FOR UPDATE",
    )
    .bind(id.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(AdminError::OperationNotFound)?;
    decode_operation(id, &value)
}

async fn update_operation(
    tx: &mut Transaction<'_, Postgres>,
    id: AdminOperationId,
    record: &AdminOperationRecord,
) -> Result<(), AdminError> {
    sqlx::query("UPDATE aequora_admin_operations SET record=$2 WHERE operation_id=$1")
        .bind(id.as_uuid())
        .bind(encode(record)?)
        .execute(&mut **tx)
        .await
        .map_err(db_error)?;
    Ok(())
}

async fn require_audit(
    tx: &mut Transaction<'_, Postgres>,
    id: AdminOperationId,
    kind: AdminAuditEventKind,
) -> Result<(), AdminError> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_admin_audit_events WHERE operation_id=$1 AND kind=$2)",
    )
    .bind(id.as_uuid())
    .bind(event_kind(kind))
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if !exists {
        return Err(AdminError::StoreContract);
    }
    Ok(())
}

fn verify_transition(
    prior: &AdminOperationRecord,
    next: &AdminOperationRecord,
) -> Result<(), AdminError> {
    use AdminOperationStatus::{Approved, Completed, Executing, Failed, Pending};
    if prior.action != next.action
        || prior.payload_digest != next.payload_digest
        || prior.created_at_unix_ms != next.created_at_unix_ms
        || prior.approval_id != next.approval_id
    {
        return Err(AdminError::IdempotencyPayloadMismatch);
    }
    let valid = match (prior.status, next.status) {
        (Pending | Approved, Executing) => {
            next.job_id.is_none()
                && next.result_code.is_none()
                && next.completed_at_unix_ms.is_none()
        }
        (Executing, Executing) => {
            prior.job_id.is_none()
                && next.job_id.is_some()
                && next.result_code.is_some()
                && next.completed_at_unix_ms.is_none()
        }
        (Executing, Completed) => {
            next.job_id == prior.job_id
                && next.result_code.is_some()
                && next.completed_at_unix_ms.is_some()
        }
        (Executing, Failed) => next.job_id == prior.job_id && next.completed_at_unix_ms.is_none(),
        _ => false,
    };
    if !valid {
        return Err(AdminError::StoreContract);
    }
    Ok(())
}

fn verify_approval_binding(
    record: &AdminOperationRecord,
    approval: &AdminApproval,
) -> Result<(), AdminError> {
    if record.action.admin_operation_id != approval.admin_operation_id
        || record.approval_id != Some(approval.approval_id)
        || record.payload_digest != approval.action_digest
        || record.action.actor.principal_id != approval.requestor
    {
        return Err(AdminError::ApprovalDigestMismatch);
    }
    Ok(())
}

fn verify_decision(
    saved: &AdminOperationRecord,
    prior: &AdminApproval,
    record: &AdminOperationRecord,
    approval: &AdminApproval,
) -> Result<(), AdminError> {
    let mut expected_record = saved.clone();
    let mut expected_approval = prior.clone();
    expected_record.status = record.status;
    expected_approval.status = approval.status;
    expected_approval.approver.clone_from(&approval.approver);
    let valid = match (record.status, approval.status, approval.approver.as_deref()) {
        (AdminOperationStatus::Approved, ApprovalStatus::Approved, Some(actor)) => {
            !actor.trim().is_empty() && actor != approval.requestor
        }
        (AdminOperationStatus::AwaitingApproval, ApprovalStatus::Expired, None) => true,
        _ => false,
    };
    if !valid || expected_record != *record || expected_approval != *approval {
        return Err(AdminError::StoreContract);
    }
    Ok(())
}

fn decode_operation(
    id: AdminOperationId,
    value: &[u8],
) -> Result<AdminOperationRecord, AdminError> {
    let record: AdminOperationRecord = decode(value)?;
    if record.action.admin_operation_id != id || record.action.digest()? != record.payload_digest {
        return Err(AdminError::StoreContract);
    }
    Ok(record)
}

fn decode_approval(
    id: ApprovalId,
    operation: uuid::Uuid,
    value: &[u8],
) -> Result<AdminApproval, AdminError> {
    let approval: AdminApproval = decode(value)?;
    if approval.approval_id != id || approval.admin_operation_id.as_uuid() != operation {
        return Err(AdminError::StoreContract);
    }
    Ok(approval)
}

fn event_kind(kind: AdminAuditEventKind) -> &'static str {
    match kind {
        AdminAuditEventKind::Requested => "requested",
        AdminAuditEventKind::Denied => "denied",
        AdminAuditEventKind::ApprovalRequested => "approval_requested",
        AdminAuditEventKind::Approved => "approved",
        AdminAuditEventKind::Executing => "executing",
        AdminAuditEventKind::Completed => "completed",
        AdminAuditEventKind::Failed => "failed",
        AdminAuditEventKind::BreakGlassUsed => "break_glass_used",
    }
}

fn encode(record: &impl serde::Serialize) -> Result<Vec<u8>, AdminError> {
    let bytes = postcard::to_allocvec(record).map_err(|_| AdminError::CanonicalEncoding)?;
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(AdminError::StoreContract);
    }
    Ok(bytes)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, AdminError> {
    postcard::from_bytes(bytes).map_err(|_| AdminError::StoreContract)
}

fn db_error(error: sqlx::Error) -> AdminError {
    store_error(&crate::postgres_error(error))
}

fn store_error(error: &StoreError) -> AdminError {
    if error.reason == StoreErrorReason::LeadershipLost {
        return AdminError::AuthorityNotPrimary;
    }
    AdminError::StoreUnavailable
}
