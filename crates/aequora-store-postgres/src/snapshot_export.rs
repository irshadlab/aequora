//! Bounded canonical exports from one verified published snapshot.

use crate::{
    SqlxPostgresBackend, admin_store::snapshot_root, postgres_error, snapshot_entity_from_row,
    to_i64,
};
use aequora_authority::migration::{CanonicalExport, ExportLimits};
use aequora_protocol::SnapshotEntity;
use aequora_store::{SnapshotDescriptor, StoreError};
use aequora_types::{
    TenantId,
    schema::{CanonicalRecord, SchemaRegistry},
};

/// The host supplies the domain-specific record mapping, including explicit tombstone handling.
pub trait SnapshotRecordMapper: Send + Sync {
    /// # Errors
    /// Rejects unsupported domain entities or incompatible canonical schema.
    fn map(&self, entity: SnapshotEntity) -> Result<CanonicalRecord, StoreError>;
}

#[derive(Clone, Copy, Debug)]
pub struct SnapshotExportRequest {
    pub tenant: TenantId,
    pub snapshot: SnapshotDescriptor,
    pub source_schema_version: u32,
    pub limits: ExportLimits,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedSnapshotExport {
    pub snapshot: SnapshotDescriptor,
    pub publication_root: [u8; 32],
    pub artifact: CanonicalExport,
}

impl SqlxPostgresBackend {
    /// Reads an exact published snapshot in one repeatable-read transaction, verifies its root,
    /// maps every record through the host mapping, and verifies the resulting canonical export.
    /// The caller must authorize the tenant, snapshot, scope, and export recipient.
    ///
    /// # Errors
    /// Rejects changed, expired, unverified or oversized snapshots and invalid canonical records.
    pub async fn export_published_snapshot(
        &self,
        request: SnapshotExportRequest,
        registry: &SchemaRegistry,
        mapper: &dyn SnapshotRecordMapper,
    ) -> Result<VerifiedSnapshotExport, StoreError> {
        let mut tx = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        let result = capture_snapshot_export(&mut tx, request, registry, mapper).await?;
        tx.commit().await.map_err(postgres_error)?;
        Ok(result)
    }
}

pub(crate) async fn capture_snapshot_export(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    request: SnapshotExportRequest,
    registry: &SchemaRegistry,
    mapper: &dyn SnapshotRecordMapper,
) -> Result<VerifiedSnapshotExport, StoreError> {
    let cursor = request.snapshot.cursor;
    let expected: Option<Vec<u8>> = sqlx::query_scalar("SELECT r.root FROM aequora_snapshots s JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id)
            WHERE s.tenant_id=$1 AND s.snapshot_id=$2 AND s.scope_id=$3 AND s.cursor_sequence=$4 AND s.authority_id=$5 AND s.authority_epoch=$6 AND s.publication_status='published' FOR SHARE OF s")
            .bind(request.tenant.as_uuid()).bind(request.snapshot.snapshot_id.as_uuid()).bind(cursor.scope.as_uuid()).bind(to_i64(cursor.sequence.0,"snapshot sequence")?)
            .bind(cursor.authority_id.as_uuid()).bind(to_i64(cursor.authority_epoch.get(),"snapshot epoch")?).fetch_optional(&mut **tx).await.map_err(postgres_error)?;
    let expected: [u8; 32] = expected
        .ok_or_else(|| StoreError::permanent("snapshot publication evidence unavailable"))?
        .try_into()
        .map_err(|_| StoreError::permanent("invalid publication root"))?;
    let (count, bytes): (i64,i64)=sqlx::query_as("SELECT COUNT(*),COALESCE(SUM(octet_length(payload)),0) FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2")
            .bind(request.tenant.as_uuid()).bind(request.snapshot.snapshot_id.as_uuid()).fetch_one(&mut **tx).await.map_err(postgres_error)?;
    let count = usize::try_from(count)
        .map_err(|_| StoreError::permanent("snapshot count exceeds bound"))?;
    let bytes = usize::try_from(bytes)
        .map_err(|_| StoreError::permanent("snapshot payload exceeds bound"))?;
    if count > request.limits.max_records
        || bytes > request.limits.max_bytes
        || request.limits.max_records_per_chunk == 0
        || count.div_ceil(request.limits.max_records_per_chunk) > request.limits.max_chunks
    {
        return Err(StoreError::permanent(
            "snapshot export exceeds reviewed limits",
        ));
    }
    if snapshot_root(tx, request.tenant, request.snapshot.snapshot_id).await? != expected {
        return Err(StoreError::permanent("snapshot publication root changed"));
    }
    let mut records = Vec::with_capacity(count.min(4096));
    let mut mapped_bytes = 0usize;
    let mut offset = 0i64;
    loop {
        use sqlx::Row;
        let rows = sqlx::query("SELECT entity_order,entity_type,entity_id,entity_version,payload,tombstone FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2 AND entity_order >= $3 ORDER BY entity_order LIMIT 256")
                .bind(request.tenant.as_uuid()).bind(request.snapshot.snapshot_id.as_uuid()).bind(offset).fetch_all(&mut **tx).await.map_err(postgres_error)?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let payload = row.try_get("payload").map_err(postgres_error)?;
            let record = mapper.map(snapshot_entity_from_row(&row, payload)?)?;
            record
                .validate(registry)
                .map_err(|_| StoreError::permanent("canonical snapshot mapping is invalid"))?;
            let size = postcard::to_allocvec(&record)
                .map_err(|_| StoreError::permanent("canonical record encoding failed"))?
                .len();
            mapped_bytes = mapped_bytes
                .checked_add(size)
                .ok_or_else(|| StoreError::permanent("canonical export size overflow"))?;
            if mapped_bytes > request.limits.max_bytes {
                return Err(StoreError::permanent(
                    "mapped export exceeds reviewed limit",
                ));
            }
            records.push(record);
            offset += 1;
        }
    }
    if records.len() != count {
        return Err(StoreError::permanent("snapshot changed during export"));
    }
    let artifact = CanonicalExport::build(
        registry,
        "postgresql",
        request.source_schema_version,
        &records,
        request.limits.max_records_per_chunk,
    )
    .map_err(|_| StoreError::permanent("canonical snapshot export failed"))?;
    artifact
        .verify(registry, request.limits)
        .map_err(|_| StoreError::permanent("canonical snapshot export verification failed"))?;
    artifact
        .encode(request.limits)
        .map_err(|_| StoreError::permanent("encoded export exceeds reviewed limits"))?;
    Ok(VerifiedSnapshotExport {
        snapshot: request.snapshot,
        publication_root: expected,
        artifact,
    })
}
