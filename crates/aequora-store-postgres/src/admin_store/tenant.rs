//! Authority-fenced tenant admission state and historical admin receipts.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_types::TenantId;
use sqlx::{PgPool, Postgres, Transaction};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0054: &str = r"
ALTER TABLE aequora_authority_write_fence
    ADD COLUMN tenant_policy_revision bigint NOT NULL DEFAULT 0 CHECK (tenant_policy_revision>=0);
CREATE TABLE aequora_admin_tenant_access (
    tenant_id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK (generation>0),
    mode text NOT NULL CHECK (mode IN ('active','read_only','suspended'))
);
CREATE TABLE aequora_admin_tenant_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    source_generation bigint NOT NULL CHECK (source_generation>=0),
    result_generation bigint NOT NULL CHECK (result_generation=source_generation+1),
    result_mode text NOT NULL CHECK (result_mode IN ('active','read_only','suspended')),
    UNIQUE(tenant_id,result_generation)
);
CREATE FUNCTION aequora_assert_tenant_admission() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    revision bigint;
    blocked boolean;
BEGIN
    EXECUTE format('SELECT tenant_policy_revision FROM %I.aequora_authority_write_fence
        WHERE singleton=TRUE FOR SHARE', TG_TABLE_SCHEMA) INTO revision;
    IF revision IS NULL THEN
        RAISE check_violation USING MESSAGE='tenant admission fence is missing';
    END IF;
    IF revision > 0 THEN
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I.aequora_admin_tenant_access
            WHERE tenant_id=$1 AND mode<>''active'')', TG_TABLE_SCHEMA) INTO blocked USING NEW.tenant_id;
        IF blocked THEN
            RAISE check_violation USING MESSAGE='tenant admission policy blocks new work';
        END IF;
    END IF;
    RETURN NEW;
END;
$body$;
CREATE TRIGGER aequora_tenant_publication_admission
    BEFORE INSERT ON aequora_applied_operations
    FOR EACH ROW EXECUTE FUNCTION aequora_assert_tenant_admission();
CREATE TRIGGER aequora_tenant_claim_admission
    BEFORE UPDATE OF fence ON aequora_runtime_jobs
    FOR EACH ROW WHEN (NEW.fence IS DISTINCT FROM OLD.fence AND NEW.state='running')
    EXECUTE FUNCTION aequora_assert_tenant_admission();
";

/// Durable operational admission control, independent of tenant deletion and legal-hold state.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TenantAccessMode {
    /// Normal admission.
    Active,
    /// Reads remain eligible; new mutations and unclassified job claims are paused.
    ReadOnly,
    /// New writes and job claims are paused; the host also enforces authorization.
    Suspended,
}

impl TenantAccessMode {
    const fn name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::ReadOnly => "read_only",
            Self::Suspended => "suspended",
        }
    }

    fn parse(value: &str) -> Result<Self, AdminError> {
        match value {
            "active" => Ok(Self::Active),
            "read_only" => Ok(Self::ReadOnly),
            "suspended" => Ok(Self::Suspended),
            _ => Err(AdminError::StoreContract),
        }
    }
}

type TenantState = (i64, TenantAccessMode);

pub(super) const fn supports(command: &AdminCommand) -> bool {
    matches!(
        command,
        AdminCommand::SuspendTenant { .. } | AdminCommand::SetTenantReadOnly { .. }
    )
}

fn command_parts(
    command: &AdminCommand,
) -> Result<(&AdminTarget, TenantId, TenantAccessMode), AdminError> {
    let (target, mode) = match command {
        AdminCommand::SuspendTenant { target } => (target, TenantAccessMode::Suspended),
        AdminCommand::SetTenantReadOnly { target, read_only } => (
            target,
            if *read_only {
                TenantAccessMode::ReadOnly
            } else {
                TenantAccessMode::Active
            },
        ),
        _ => return Err(AdminError::InvalidTarget),
    };
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    if target.kind != "postgres-tenant-access" {
        return Err(AdminError::InvalidTarget);
    }
    Ok((target, tenant, mode))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns the authority- and generation-bound tenant access target.
    ///
    /// # Errors
    /// Rejects stale authority and storage failures.
    pub fn tenant_access_target(&self, tenant: TenantId) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let state = read_state(&mut tx, tenant).await?;
            Ok(self.target_for_tenant(tenant, state))
        })
    }

    fn target_for_tenant(&self, tenant: TenantId, (generation, mode): TenantState) -> AdminTarget {
        AdminTarget {
            kind: "postgres-tenant-access".into(),
            id: format!(
                "{}:{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                generation,
                mode.name()
            ),
            tenant_id: Some(tenant),
        }
    }

    fn tenant_snapshot(&self, generation: i64) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: u64::try_from(generation).map_err(|_| AdminError::PlanStale)?,
        })
    }

    pub(super) fn tenant_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, tenant, mode) = command_parts(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let state = read_state(&mut tx, tenant).await?;
            verify_transition(state.1, mode)?;
            if self.target_for_tenant(tenant, state) != *target {
                return Err(AdminError::PlanStale);
            }
            self.tenant_snapshot(state.0)
        })
    }

    pub(super) fn execute_tenant_admin(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, tenant, mode) = command_parts(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action == *action && receipt_matches(&mut tx, &record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing || record.action != *action
                || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            // Every Tx B and claim already holds this fence. Advance its row version
            // to protect caller-owned repeatable-read transactions as well.
            let changed = sqlx::query("UPDATE aequora_authority_write_fence
                SET tenant_policy_revision=tenant_policy_revision+1 WHERE singleton=TRUE")
                .execute(&mut *tx).await.map_err(db_error)?;
            if changed.rows_affected() != 1 { return Err(AdminError::StoreContract); }
            let state = read_state(&mut tx, tenant).await?;
            if self.target_for_tenant(tenant, state) != *target {
                return Err(AdminError::PlanStale);
            }
            verify_transition(state.1, mode)?;
            if matches!(action.command, AdminCommand::SuspendTenant { .. }) {
                let plan = load_live_plan(&mut tx, &record).await?;
                let command = postcard::to_allocvec(&action.command).map_err(|_| AdminError::CanonicalEncoding)?;
                if plan.action_digest != *blake3::hash(&command).as_bytes() {
                    return Err(AdminError::PlanDigestMismatch);
                }
                if plan.safety_snapshot != self.tenant_snapshot(state.0)? {
                    return Err(AdminError::PlanStale);
                }
            }
            let next = state.0.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
            sqlx::query("INSERT INTO aequora_admin_tenant_access VALUES ($1,$2,$3)
                ON CONFLICT (tenant_id) DO UPDATE SET generation=EXCLUDED.generation,mode=EXCLUDED.mode")
                .bind(tenant.as_uuid()).bind(next).bind(mode.name())
                .execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO aequora_admin_tenant_receipts VALUES ($1,$2,$3,$4,$5,$6)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(tenant.as_uuid())
                .bind(state.0).bind(next).bind(mode.name()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_tenant_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

// There is no tenant-resume command in Part 24. A read-only toggle must not lift suspension.
fn verify_transition(current: TenantAccessMode, next: TenantAccessMode) -> Result<(), AdminError> {
    if current == TenantAccessMode::Suspended && next != TenantAccessMode::Suspended {
        return Err(AdminError::PostconditionNotVerified);
    }
    Ok(())
}

async fn read_state(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
) -> Result<TenantState, AdminError> {
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT generation,mode FROM aequora_admin_tenant_access WHERE tenant_id=$1",
    )
    .bind(tenant.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    row.map_or(Ok((0, TenantAccessMode::Active)), |(generation, mode)| {
        Ok((generation, TenantAccessMode::parse(&mode)?))
    })
}

pub(crate) async fn current_tenant_access(
    pool: &PgPool,
    tenant: TenantId,
) -> Result<TenantAccessMode, AdminError> {
    let mode: Option<String> =
        sqlx::query_scalar("SELECT mode FROM aequora_admin_tenant_access WHERE tenant_id=$1")
            .bind(tenant.as_uuid())
            .fetch_optional(pool)
            .await
            .map_err(db_error)?;
    mode.as_deref()
        .map_or(Ok(TenantAccessMode::Active), TenantAccessMode::parse)
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (target, tenant, mode) = command_parts(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let generation = target
        .id
        .split(':')
        .nth(2)
        .ok_or(AdminError::InvalidTarget)?
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_admin_tenant_receipts
        WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND source_generation=$4 AND result_mode=$5)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice())
        .bind(tenant.as_uuid()).bind(generation).bind(mode.name()).fetch_one(&mut **tx).await.map_err(db_error)
}
