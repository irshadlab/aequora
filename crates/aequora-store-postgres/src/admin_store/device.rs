//! Authority-bound device revocation and immutable admin evidence.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_types::{DeviceId, TenantId};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0053: &str = r"
CREATE TABLE aequora_admin_device_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    device_id uuid NOT NULL,
    source_generation bigint NOT NULL CHECK (source_generation>0),
    result_generation bigint NOT NULL CHECK (result_generation=source_generation+1)
);
CREATE FUNCTION aequora_guard_device_reactivation() RETURNS trigger
    LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF OLD.status IN ('revoked','retired') AND NEW.status='active'
        AND NEW.binding_generation <= OLD.binding_generation THEN
        RAISE check_violation USING MESSAGE='device reactivation requires a newer binding';
    END IF;
    RETURN NEW;
END;
$body$;
CREATE TRIGGER aequora_device_reactivation
    BEFORE UPDATE OF status,binding_generation ON aequora_devices
    FOR EACH ROW EXECUTE FUNCTION aequora_guard_device_reactivation();
";

type Binding = (Uuid, Vec<u8>, i64, String);

fn command_target(
    command: &AdminCommand,
) -> Result<(&AdminTarget, TenantId, DeviceId, i64), AdminError> {
    let AdminCommand::RevokeDevice { target } = command else {
        return Err(AdminError::InvalidTarget);
    };
    if target.kind != "postgres-device" {
        return Err(AdminError::InvalidTarget);
    }
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let mut parts = target.id.split(':');
    let _authority = parts.next().ok_or(AdminError::InvalidTarget)?;
    let _epoch = parts.next().ok_or(AdminError::InvalidTarget)?;
    let device = Uuid::parse_str(parts.next().ok_or(AdminError::InvalidTarget)?)
        .map_err(|_| AdminError::InvalidTarget)?;
    let generation = parts
        .next()
        .ok_or(AdminError::InvalidTarget)?
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    if generation <= 0 {
        return Err(AdminError::InvalidTarget);
    }
    Ok((target, tenant, DeviceId::from_uuid(device), generation))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Loads an exact tenant, authority and binding-bound revocation target.
    ///
    /// # Errors
    /// Rejects missing devices, stale authority or storage failure.
    pub fn device_revocation_target(
        &self,
        tenant: TenantId,
        device: DeviceId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let binding = lock_binding(&mut tx, tenant, device).await?;
            self.binding_target(tenant, device, &binding)
        })
    }

    fn binding_target(
        &self,
        tenant: TenantId,
        device: DeviceId,
        binding: &Binding,
    ) -> Result<AdminTarget, AdminError> {
        let bytes = postcard::to_allocvec(binding).map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(AdminTarget {
            kind: "postgres-device".into(),
            id: format!(
                "{}:{}:{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                device,
                binding.2,
                blake3::hash(&bytes).to_hex()
            ),
            tenant_id: Some(tenant),
        })
    }

    fn device_snapshot(&self, generation: i64) -> Result<SafetySnapshot, AdminError> {
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: u64::try_from(generation).map_err(|_| AdminError::PlanStale)?,
        })
    }

    pub(super) fn device_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, tenant, device, generation) = command_target(command)?;
        if self.device_revocation_target(tenant, device)? != *target {
            return Err(AdminError::PlanStale);
        }
        self.device_snapshot(generation)
    }

    pub(super) fn execute_device_revocation(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, tenant, device, generation) = command_target(&action.command)?;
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
            let plan = load_live_plan(&mut tx, &record).await?;
            let command = postcard::to_allocvec(&action.command).map_err(|_| AdminError::CanonicalEncoding)?;
            if plan.action_digest != *blake3::hash(&command).as_bytes() {
                return Err(AdminError::PlanDigestMismatch);
            }
            if plan.safety_snapshot != self.device_snapshot(generation)? {
                return Err(AdminError::PlanStale);
            }
            let binding = lock_binding(&mut tx, tenant, device).await?;
            if self.binding_target(tenant, device, &binding)? != *target || binding.3 != "active" {
                return Err(AdminError::PlanStale);
            }
            let next = generation.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
            sqlx::query("UPDATE aequora_devices SET status='revoked',binding_generation=$3 WHERE tenant_id=$1 AND device_id=$2")
                .bind(tenant.as_uuid()).bind(device.as_uuid()).bind(next)
                .execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO aequora_admin_device_receipts VALUES ($1,$2,$3,$4,$5,$6)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(tenant.as_uuid()).bind(device.as_uuid())
                .bind(generation).bind(next).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_device_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

async fn lock_binding(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    device: DeviceId,
) -> Result<Binding, AdminError> {
    sqlx::query_as("SELECT actor_id,public_key,binding_generation,status FROM aequora_devices WHERE tenant_id=$1 AND device_id=$2 FOR UPDATE")
        .bind(tenant.as_uuid()).bind(device.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?
        .ok_or(AdminError::InvalidTarget)
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (_, tenant, device, generation) = command_target(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_admin_device_receipts
        WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND device_id=$4 AND source_generation=$5)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice())
        .bind(tenant.as_uuid()).bind(device.as_uuid()).bind(generation).fetch_one(&mut **tx).await.map_err(db_error)
}
