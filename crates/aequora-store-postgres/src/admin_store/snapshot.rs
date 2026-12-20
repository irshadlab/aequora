//! Immutable snapshot publication evidence and reviewed verification receipts.

use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_store::StoreError;
use aequora_types::{SnapshotId, TenantId};
use sqlx::{Postgres, Transaction, types::Uuid};

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, lock_operation, require_audit,
};

pub(crate) const MIGRATION_0055: &str = r"
CREATE TABLE aequora_snapshot_publication_roots (
    tenant_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    root bytea NOT NULL CHECK (octet_length(root)=32),
    PRIMARY KEY (tenant_id,snapshot_id),
    FOREIGN KEY (tenant_id,snapshot_id) REFERENCES aequora_snapshots ON DELETE CASCADE
);
CREATE TABLE aequora_admin_snapshot_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    snapshot_id uuid NOT NULL,
    root bytea NOT NULL CHECK (octet_length(root)=32)
);
";

type Header = (Uuid, i64, Option<Uuid>, Option<i64>);
type Entry = (i64, i32, Uuid, i64, Vec<u8>, bool);

pub(crate) async fn snapshot_root(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
) -> Result<[u8; 32], StoreError> {
    let header: Header = sqlx::query_as("SELECT scope_id,cursor_sequence,authority_id,authority_epoch FROM aequora_snapshots WHERE tenant_id=$1 AND snapshot_id=$2 FOR SHARE")
        .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    let mut hash = blake3::Hasher::new();
    hash.update(b"aequora-snapshot-publication-v1");
    hash.update(
        &postcard::to_allocvec(&(tenant, snapshot, header))
            .map_err(|_| StoreError::permanent("snapshot header encoding failed"))?,
    );
    let mut offset = 0_i64;
    loop {
        let rows: Vec<Entry> = sqlx::query_as("SELECT entity_order,entity_type,entity_id,entity_version,sha256(payload),tombstone
            FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2 AND entity_order>=$3 ORDER BY entity_order LIMIT 256")
            .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).bind(offset)
            .fetch_all(&mut **tx).await.map_err(crate::postgres_error)?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.0 != offset {
                return Err(StoreError::permanent(
                    "snapshot entity sequence is incomplete",
                ));
            }
            offset = offset
                .checked_add(1)
                .ok_or_else(|| StoreError::permanent("snapshot entity count overflow"))?;
            hash.update(
                &postcard::to_allocvec(&row)
                    .map_err(|_| StoreError::permanent("snapshot entity encoding failed"))?,
            );
        }
    }
    hash.update(&offset.to_le_bytes());
    Ok(*hash.finalize().as_bytes())
}

pub(crate) async fn record_snapshot_root(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
) -> Result<(), StoreError> {
    let root = snapshot_root(tx, tenant, snapshot).await?;
    sqlx::query("INSERT INTO aequora_snapshot_publication_roots VALUES ($1,$2,$3)")
        .bind(tenant.as_uuid())
        .bind(snapshot.as_uuid())
        .bind(root.as_slice())
        .execute(&mut **tx)
        .await
        .map_err(crate::postgres_error)?;
    Ok(())
}

fn command_target(
    command: &AdminCommand,
) -> Result<(&AdminTarget, TenantId, SnapshotId), AdminError> {
    let AdminCommand::VerifySnapshot { target } = command else {
        return Err(AdminError::InvalidTarget);
    };
    if target.kind != "postgres-snapshot-verification" {
        return Err(AdminError::InvalidTarget);
    }
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let id = target
        .id
        .split(':')
        .nth(2)
        .ok_or(AdminError::InvalidTarget)?;
    let snapshot =
        SnapshotId::from_uuid(Uuid::parse_str(id).map_err(|_| AdminError::InvalidTarget)?);
    Ok((target, tenant, snapshot))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns a verification target bound to the original snapshot publication root.
    ///
    /// # Errors
    /// Rejects legacy snapshots without a publication root or unavailable storage.
    pub fn snapshot_verification_target(
        &self,
        tenant: TenantId,
        snapshot: SnapshotId,
    ) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let root = published_root(&mut tx, tenant, snapshot).await?;
            Ok(self.snapshot_target(tenant, snapshot, &root))
        })
    }

    fn snapshot_target(
        &self,
        tenant: TenantId,
        snapshot: SnapshotId,
        root: &[u8; 32],
    ) -> AdminTarget {
        AdminTarget {
            kind: "postgres-snapshot-verification".into(),
            id: format!(
                "{}:{}:{}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                snapshot,
                blake3::Hash::from(*root).to_hex()
            ),
            tenant_id: Some(tenant),
        }
    }

    pub(super) fn snapshot_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (target, tenant, snapshot) = command_target(command)?;
        if self.snapshot_verification_target(tenant, snapshot)? != *target {
            return Err(AdminError::PlanStale);
        }
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: 1,
            target_version: 1,
        })
    }

    pub(super) fn execute_snapshot_verification(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (target, tenant, snapshot) = command_target(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.pool.begin().await.map_err(db_error)?;
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            crate::lock_authority_for_write(&mut tx, self.authority)
                .await
                .map_err(|error| super::store_error(&error))?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action == *action && receipt_matches(&mut tx, &record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing
                || record.action != *action
                || record.payload_digest != digest
            {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            let root = published_root(&mut tx, tenant, snapshot).await?;
            if self.snapshot_target(tenant, snapshot, &root) != *target {
                return Err(AdminError::PlanStale);
            }
            if snapshot_root(&mut tx, tenant, snapshot)
                .await
                .map_err(|_| AdminError::PostconditionNotVerified)?
                != root
            {
                return Err(AdminError::PostconditionNotVerified);
            }
            sqlx::query("INSERT INTO aequora_admin_snapshot_receipts VALUES ($1,$2,$3,$4,$5)")
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(tenant.as_uuid())
                .bind(snapshot.as_uuid())
                .bind(root.as_slice())
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_snapshot_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

async fn published_root(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
) -> Result<[u8; 32], AdminError> {
    let root: Vec<u8> = sqlx::query_scalar(
        "SELECT root FROM aequora_snapshot_publication_roots WHERE tenant_id=$1 AND snapshot_id=$2",
    )
    .bind(tenant.as_uuid())
    .bind(snapshot.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?
    .ok_or(AdminError::PostconditionNotVerified)?;
    root.try_into().map_err(|_| AdminError::StoreContract)
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (target, tenant, snapshot) = command_target(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let root = target
        .id
        .split(':')
        .nth(3)
        .ok_or(AdminError::InvalidTarget)?;
    let root = blake3::Hash::from_hex(root).map_err(|_| AdminError::InvalidTarget)?;
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_admin_snapshot_receipts WHERE operation_id=$1 AND action_digest=$2 AND tenant_id=$3 AND snapshot_id=$4 AND root=$5)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(tenant.as_uuid()).bind(snapshot.as_uuid()).bind(root.as_bytes().as_slice()).fetch_one(&mut **tx).await.map_err(db_error)
}
