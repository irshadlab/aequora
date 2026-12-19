//! Reviewed logical snapshot expiry under the journal retention lock.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::feed::{ConsumerResetMode, ConsumerResetPlan};
use aequora_types::{SnapshotId, SyncScopeId, TenantId};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0056: &str = r"
CREATE TABLE aequora_admin_snapshot_expiry_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    UNIQUE (tenant_id,snapshot_id)
);
";

type SnapshotState = (Uuid, i64, Option<Uuid>, Option<i64>, String);

fn command_target(
    command: &AdminCommand,
) -> Result<(&AdminTarget, TenantId, SnapshotId), AdminError> {
    let AdminCommand::ExpireSnapshot { target } = command else {
        return Err(AdminError::InvalidTarget);
    };
    if target.kind != "postgres-snapshot-expiry" {
        return Err(AdminError::InvalidTarget);
    }
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let id = target
        .id
        .split(':')
        .nth(2)
        .ok_or(AdminError::InvalidTarget)?;
    Ok((
        target,
        tenant,
        SnapshotId::from_uuid(Uuid::parse_str(id).map_err(|_| AdminError::InvalidTarget)?),
    ))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Loads a reviewed target for logical snapshot expiry.
    ///
    /// # Errors
    /// Rejects missing or already retired snapshots and unavailable storage.
    pub fn snapshot_expiry_target(
        &self,
        tenant: TenantId,
        snapshot: SnapshotId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let state = load_state(&mut tx, tenant, snapshot).await?;
            self.expiry_target(tenant, snapshot, &state)
        })
    }

    fn expiry_target(
        &self,
        tenant: TenantId,
        snapshot: SnapshotId,
        state: &SnapshotState,
    ) -> Result<AdminTarget, AdminError> {
        if state.4 != "published" {
            return Err(AdminError::PostconditionNotVerified);
        }
        let digest = postcard::to_allocvec(state).map_err(|_| AdminError::CanonicalEncoding)?;
        Ok(AdminTarget {
            kind: "postgres-snapshot-expiry".into(),
            id: format!(
                "{}:{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                snapshot,
                blake3::hash(&digest).to_hex()
            ),
            tenant_id: Some(tenant),
        })
    }

    fn expiry_snapshot(&self) -> SafetySnapshot {
        SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        }
    }

    pub(super) fn expiry_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, tenant, snapshot) = command_target(command)?;
        if self.snapshot_expiry_target(tenant, snapshot)? != *target {
            return Err(AdminError::PlanStale);
        }
        Ok(self.expiry_snapshot())
    }

    pub(super) fn execute_snapshot_expiry(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, tenant, snapshot) = command_target(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action==*action && receipt_matches(&mut tx,&record).await? {return Ok(executed(AdminResultCode::IdempotentReplay));}
            if record.status!=AdminOperationStatus::Executing || record.action!=*action || record.payload_digest!=digest {return Err(AdminError::StoreContract);}
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
            let plan=load_live_plan(&mut tx,&record).await?;
            let command=postcard::to_allocvec(&action.command).map_err(|_|AdminError::CanonicalEncoding)?;
            if plan.action_digest!=*blake3::hash(&command).as_bytes(){return Err(AdminError::PlanDigestMismatch);}
            if plan.safety_snapshot!=self.expiry_snapshot(){return Err(AdminError::PlanStale);}
            if super::snapshot_hold_blocks(&mut tx,tenant,snapshot).await.map_err(|error|super::store_error(&error))? {return Err(AdminError::LegalHoldBlocks);}
            let state=load_state(&mut tx,tenant,snapshot).await?;
            let scope=SyncScopeId::from_uuid(state.0);
            crate::feed_store::retention::lock_scope_floor(&mut tx,tenant,scope).await.map_err(|error|super::store_error(&error))?;
            let state=load_state(&mut tx,tenant,snapshot).await?;
            if self.expiry_target(tenant,snapshot,&state)?!=*target{return Err(AdminError::PlanStale);}
            verify_expiry(&mut tx,tenant,snapshot,&state).await?;
            let changed=sqlx::query("UPDATE aequora_snapshots SET publication_status='retired' WHERE tenant_id=$1 AND snapshot_id=$2 AND publication_status='published'")
                .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).execute(&mut *tx).await.map_err(db_error)?;
            if changed.rows_affected()!=1{return Err(AdminError::PlanStale);}
            sqlx::query("INSERT INTO aequora_admin_snapshot_expiry_receipts VALUES($1,$2,$3,$4)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(tenant.as_uuid()).bind(snapshot.as_uuid()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_expiry_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

async fn load_state(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
) -> Result<SnapshotState, AdminError> {
    sqlx::query_as("SELECT scope_id,cursor_sequence,authority_id,authority_epoch,publication_status FROM aequora_snapshots WHERE tenant_id=$1 AND snapshot_id=$2")
        .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::InvalidTarget)
}

async fn verify_expiry(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
    state: &SnapshotState,
) -> Result<(), AdminError> {
    let floor: i64 = sqlx::query_scalar(
        "SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id=$1 AND scope_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(state.0)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let blocked:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_retention_policies WHERE tenant_id=$1 AND scope_id=$2 AND legal_hold)
        OR EXISTS (SELECT 1 FROM aequora_feed_consumers WHERE tenant_id=$1 AND bootstrap_snapshot_id=$3)")
        .bind(tenant.as_uuid()).bind(state.0).bind(snapshot.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)?;
    if blocked {
        return Err(AdminError::PostconditionNotVerified);
    }
    if floor > 0 {
        let replacement:bool=sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_snapshots WHERE tenant_id=$1 AND scope_id=$2 AND snapshot_id<>$3 AND publication_status='published' AND cursor_sequence >= $4 AND authority_id IS NOT DISTINCT FROM $5 AND authority_epoch IS NOT DISTINCT FROM $6)")
            .bind(tenant.as_uuid()).bind(state.0).bind(snapshot.as_uuid()).bind(floor).bind(state.2).bind(state.3).fetch_one(&mut **tx).await.map_err(db_error)?;
        if !replacement {
            return Err(AdminError::PostconditionNotVerified);
        }
    }
    let mut after: Option<Uuid> = None;
    loop {
        let rows:Vec<(Uuid,Vec<u8>)>=sqlx::query_as("SELECT r.consumer_id,r.plan FROM aequora_feed_staged_rebuilds r JOIN aequora_feed_consumers c ON c.consumer_id=r.consumer_id WHERE c.tenant_id=$1 AND c.scope_id=$2 AND ($3::uuid IS NULL OR r.consumer_id>$3) ORDER BY r.consumer_id LIMIT 64")
            .bind(tenant.as_uuid()).bind(state.0).bind(after).fetch_all(&mut **tx).await.map_err(db_error)?;
        if rows.is_empty() {
            break;
        }
        for (consumer, bytes) in rows {
            let plan: ConsumerResetPlan =
                postcard::from_bytes(&bytes).map_err(|_| AdminError::StoreContract)?;
            if plan.mode == ConsumerResetMode::RebuildFromSnapshot(snapshot) {
                return Err(AdminError::PostconditionNotVerified);
            }
            after = Some(consumer);
        }
    }
    Ok(())
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (_, tenant, snapshot) = command_target(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_snapshot_expiry_receipts WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND snapshot_id=$4)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(tenant.as_uuid()).bind(snapshot.as_uuid()).fetch_one(&mut **tx).await.map_err(db_error)
}
