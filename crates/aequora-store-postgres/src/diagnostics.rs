//! Tenant-scoped, metadata-only incident evidence from PostgreSQL authority records.
use aequora_diagnostics::{
    ClassifiedValue, DataClassification, DiagnosticError, DiagnosticProvider, DiagnosticRecord,
    DiagnosticRequest, DiagnosticSection, DiagnosticSectionId, DiagnosticSelector, DiagnosticValue,
    EvidenceConfidence,
};
use aequora_types::TenantId;
use async_trait::async_trait;
use sqlx::{PgPool, Row, postgres::PgRow, types::Uuid};
use std::collections::BTreeMap;

/// Reads only authorized tenant metadata for concrete requested selectors. The host supplies
/// tenant access policy through `ServerDiagnosticCollector`. This provider is additionally
/// bound to one tenant and never selects canonical payloads or job bodies.
pub struct PostgresDiagnosticProvider {
    pool: PgPool,
    tenant: TenantId,
    max_records: u32,
}
impl PostgresDiagnosticProvider {
    /// Registers a tenant and per-section evidence limit.
    ///
    /// # Errors
    /// Rejects an invalid tenant or storage query bound.
    pub fn new(pool: PgPool, tenant: TenantId, max_records: u32) -> Result<Self, DiagnosticError> {
        if tenant.as_uuid().is_nil() || max_records == 0 || max_records > 4096 {
            return Err(DiagnosticError::InvalidLimits);
        }
        Ok(Self {
            pool,
            tenant,
            max_records,
        })
    }
}
fn provider_error(_: impl std::fmt::Display) -> DiagnosticError {
    DiagnosticError::Provider("PostgreSQL diagnostic evidence unavailable".into())
}
fn field(value: DiagnosticValue, classification: DataClassification) -> ClassifiedValue {
    ClassifiedValue {
        classification,
        value,
    }
}
fn operational(value: DiagnosticValue) -> ClassifiedValue {
    field(value, DataClassification::Operational)
}
fn row_record(
    kind: &str,
    row: &PgRow,
    ids: &[&str],
    numbers: &[&str],
    texts: &[&str],
) -> Result<DiagnosticRecord, DiagnosticError> {
    let mut fields = BTreeMap::new();
    for name in ids {
        let value: Option<Uuid> = row.try_get(*name).map_err(provider_error)?;
        if let Some(value) = value {
            let classification = if matches!(*name, "actor_id" | "device_id" | "entity_id") {
                DataClassification::Restricted
            } else {
                DataClassification::Operational
            };
            fields.insert(
                (*name).to_owned(),
                field(
                    DiagnosticValue::Id(value).sanitized(classification, false),
                    classification,
                ),
            );
        }
    }
    for name in numbers {
        let value: Option<i64> = row.try_get(*name).map_err(provider_error)?;
        if let Some(value) = value {
            fields.insert(
                (*name).to_owned(),
                operational(DiagnosticValue::Number(value)),
            );
        }
    }
    for name in texts {
        let value: String = row.try_get(*name).map_err(provider_error)?;
        fields.insert(
            (*name).to_owned(),
            operational(DiagnosticValue::Text(value)),
        );
    }
    Ok(DiagnosticRecord {
        kind: kind.into(),
        confidence: EvidenceConfidence::Authoritative,
        fields,
    })
}
#[async_trait]
impl DiagnosticProvider for PostgresDiagnosticProvider {
    #[allow(clippy::too_many_lines)]
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(true)?;
        if request.tenant_id != self.tenant || !request.requested_sections.contains(&section) {
            return Err(DiagnosticError::Provider(
                "diagnostic tenant or section denied".into(),
            ));
        }
        let operations: Vec<Uuid> = request
            .selectors
            .iter()
            .filter_map(|selector| match selector {
                DiagnosticSelector::Operation(id) => Some(id.as_uuid()),
                _ => None,
            })
            .collect();
        let scopes: Vec<Uuid> = request
            .selectors
            .iter()
            .filter_map(|selector| match selector {
                DiagnosticSelector::Scope(id) => Some(id.as_uuid()),
                _ => None,
            })
            .collect();
        let jobs: Vec<Uuid> = request
            .selectors
            .iter()
            .filter_map(|selector| match selector {
                DiagnosticSelector::Job(id) => Some(id.as_uuid()),
                _ => None,
            })
            .collect();
        let devices: Vec<Uuid> = request
            .selectors
            .iter()
            .filter_map(|selector| match selector {
                DiagnosticSelector::Device(id) => Some(id.as_uuid()),
                _ => None,
            })
            .collect();
        let supported = request.selectors.iter().all(|selector| match section {
            DiagnosticSectionId::Ledger
            | DiagnosticSectionId::Audit
            | DiagnosticSectionId::Outbox => {
                matches!(selector, DiagnosticSelector::Operation(_))
            }
            DiagnosticSectionId::Journal => matches!(
                selector,
                DiagnosticSelector::Operation(_) | DiagnosticSelector::Scope(_)
            ),
            DiagnosticSectionId::Integrity if !scopes.is_empty() => {
                matches!(selector, DiagnosticSelector::Scope(_))
            }
            DiagnosticSectionId::Job | DiagnosticSectionId::Integrity => {
                matches!(selector, DiagnosticSelector::Job(_))
            }
            DiagnosticSectionId::Scope
            | DiagnosticSectionId::Authority
            | DiagnosticSectionId::Compatibility => {
                matches!(selector, DiagnosticSelector::Scope(_))
            }
            DiagnosticSectionId::Crypto => matches!(selector, DiagnosticSelector::Device(_)),
            _ => false,
        });
        if !supported
            || (matches!(
                section,
                DiagnosticSectionId::Job
                    | DiagnosticSectionId::Integrity
                    | DiagnosticSectionId::Scope
                    | DiagnosticSectionId::Authority
                    | DiagnosticSectionId::Compatibility
                    | DiagnosticSectionId::Crypto
                    | DiagnosticSectionId::Outbox
            ) && request.boundary.is_some())
        {
            return Err(DiagnosticError::Provider(
                "unsupported PostgreSQL selector or historical metadata boundary".into(),
            ));
        }
        let (epoch, sequence) = match &request.boundary {
            Some(boundary) => (
                Some(i64::try_from(boundary.authority_epoch.get()).map_err(provider_error)?),
                Some(i64::try_from(boundary.journal_sequence.0).map_err(provider_error)?),
            ),
            None => (None, None),
        };
        let limit = request.policy.max_records_per_section.min(self.max_records);
        let count = i64::from(limit) + 1;
        let tenant = self.tenant.as_uuid();
        let mut tx = self.pool.begin().await.map_err(provider_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(provider_error)?;
        let (rows, kind, ids, numbers, texts) = match section {
            DiagnosticSectionId::Ledger if !operations.is_empty() => {
                let rows=sqlx::query("SELECT operation_id,event_id,scope_id,server_sequence,entity_version,authority_epoch,operation_kind::bigint AS operation_kind FROM aequora_applied_operations WHERE tenant_id=$1 AND operation_id=ANY($2) AND ($4::bigint IS NULL OR (authority_epoch=$4 AND server_sequence<=$5)) ORDER BY operation_id LIMIT $3").bind(tenant).bind(&operations).bind(count).bind(epoch).bind(sequence).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "operation-ledger",
                    &["operation_id", "event_id", "scope_id"][..],
                    &[
                        "server_sequence",
                        "entity_version",
                        "authority_epoch",
                        "operation_kind",
                    ][..],
                    &[][..],
                )
            }
            DiagnosticSectionId::Journal if !operations.is_empty() || !scopes.is_empty() => {
                let rows=sqlx::query("SELECT operation_id,event_id,scope_id,entity_id,sequence,entity_version,authority_epoch,change_kind::bigint AS change_kind FROM aequora_sync_events WHERE tenant_id=$1 AND (operation_id=ANY($2) OR scope_id=ANY($3)) AND ($5::bigint IS NULL OR (authority_epoch=$5 AND sequence<=$6)) ORDER BY scope_id,sequence LIMIT $4").bind(tenant).bind(&operations).bind(&scopes).bind(count).bind(epoch).bind(sequence).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "journal-event",
                    &["operation_id", "event_id", "scope_id", "entity_id"][..],
                    &[
                        "sequence",
                        "entity_version",
                        "authority_epoch",
                        "change_kind",
                    ][..],
                    &[][..],
                )
            }
            DiagnosticSectionId::Audit if !operations.is_empty() => {
                let rows=sqlx::query("SELECT operation_id,event_id,actor_id,device_id,entity_id,audit_offset,entity_version,authority_epoch,operation_kind::bigint AS operation_kind FROM aequora_audit_log a WHERE tenant_id=$1 AND operation_id=ANY($2) AND ($4::bigint IS NULL OR EXISTS(SELECT 1 FROM aequora_applied_operations l WHERE l.tenant_id=a.tenant_id AND l.operation_id=a.operation_id AND l.authority_epoch=$4 AND l.server_sequence<=$5)) ORDER BY audit_offset LIMIT $3").bind(tenant).bind(&operations).bind(count).bind(epoch).bind(sequence).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "operation-audit",
                    &[
                        "operation_id",
                        "event_id",
                        "actor_id",
                        "device_id",
                        "entity_id",
                    ][..],
                    &[
                        "audit_offset",
                        "entity_version",
                        "authority_epoch",
                        "operation_kind",
                    ][..],
                    &[][..],
                )
            }
            DiagnosticSectionId::Job if !jobs.is_empty() => {
                let rows=sqlx::query("SELECT job_id,kind,payload_version::bigint AS payload_version,fence,lease_expires_ms,state FROM aequora_runtime_jobs WHERE tenant_id=$1 AND job_id=ANY($2) ORDER BY job_id LIMIT $3").bind(tenant).bind(&jobs).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "runtime-job",
                    &["job_id"][..],
                    &["kind", "payload_version", "fence", "lease_expires_ms"][..],
                    &["state"][..],
                )
            }
            DiagnosticSectionId::Scope if !scopes.is_empty() => {
                let rows = sqlx::query("SELECT s.scope_id,s.sequence,COALESCE(f.minimum_cursor,0) AS minimum_cursor FROM aequora_scope_sequences s LEFT JOIN aequora_journal_floors f USING(tenant_id,scope_id) WHERE s.tenant_id=$1 AND s.scope_id=ANY($2) ORDER BY s.scope_id LIMIT $3").bind(tenant).bind(&scopes).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "scope-journal-boundary",
                    &["scope_id"][..],
                    &["sequence", "minimum_cursor"][..],
                    &[][..],
                )
            }
            DiagnosticSectionId::Authority if !scopes.is_empty() => {
                let rows = sqlx::query("SELECT authority_id,authority_epoch,authority_instance_id,fence_token,role,runtime_mode FROM aequora_authority_state WHERE singleton AND EXISTS (SELECT 1 FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=ANY($2))").bind(tenant).bind(&scopes).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "current-authority",
                    &["authority_id", "authority_instance_id"][..],
                    &["authority_epoch", "fence_token"][..],
                    &["role", "runtime_mode"][..],
                )
            }
            DiagnosticSectionId::Integrity if !scopes.is_empty() => {
                // Only expose aggregate counters. A page with another row beyond
                // the bound is explicitly partial, never a whole-scope attestation.
                let rows = sqlx::query(
                    r"SELECT s.scope_id, j.inspected AS journal_inspected, j.gaps AS journal_gaps,
                        b.inspected AS snapshots_inspected, b.gaps AS snapshot_gaps, b.missing AS missing_roots,
                        CASE WHEN j.more OR b.more THEN 1::bigint ELSE 0::bigint END AS partial_inventory
                    FROM aequora_scope_sequences s
                    CROSS JOIN LATERAL (
                        SELECT least(count(*),128) AS inspected,count(*) FILTER(WHERE n<=128 AND NOT covered) AS gaps,count(*)>128 AS more
                        FROM (SELECT row_number() OVER (ORDER BY e.sequence) n,
                            EXISTS(SELECT 1 FROM aequora_journal_subject_coverage c WHERE c.tenant_id=e.tenant_id AND c.scope_id=e.scope_id AND c.sequence=e.sequence AND c.event_id=e.event_id AND c.payload_sha256=sha256(e.payload) AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects)) covered
                            FROM aequora_sync_events e WHERE e.tenant_id=s.tenant_id AND e.scope_id=s.scope_id ORDER BY e.sequence LIMIT 129) page
                    ) j
                    CROSS JOIN LATERAL (
                        SELECT least(count(*),8) AS inspected,count(*) FILTER(WHERE n<=8 AND NOT covered) AS gaps,
                            count(*) FILTER(WHERE n<=8 AND root IS NULL) AS missing,count(*)>8 AS more
                        FROM (SELECT row_number() OVER (ORDER BY a.snapshot_id) n,r.root,
                            EXISTS(SELECT 1 FROM aequora_snapshot_subject_coverage c WHERE c.tenant_id=a.tenant_id AND c.snapshot_id=a.snapshot_id AND c.publication_root=r.root AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects)) covered
                            FROM aequora_snapshots a LEFT JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id)
                            WHERE a.tenant_id=s.tenant_id AND a.scope_id=s.scope_id AND a.publication_status='published' ORDER BY a.snapshot_id LIMIT 9) page
                    ) b
                    WHERE s.tenant_id=$1 AND s.scope_id=ANY($2) ORDER BY s.scope_id LIMIT $3")
                    .bind(tenant).bind(&scopes).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "retained-subject-coverage-sample",
                    &["scope_id"][..],
                    &[
                        "journal_inspected",
                        "journal_gaps",
                        "snapshots_inspected",
                        "snapshot_gaps",
                        "missing_roots",
                        "partial_inventory",
                    ][..],
                    &[][..],
                )
            }
            DiagnosticSectionId::Integrity if !jobs.is_empty() => {
                let rows = sqlx::query("SELECT s.job_id,s.operation_id,j.state,CASE WHEN s.result IS NULL THEN 0::bigint ELSE 1::bigint END AS receipt_present FROM aequora_admin_integrity_scans s JOIN aequora_runtime_jobs j ON j.job_id=s.job_id AND j.tenant_id=s.tenant_id WHERE s.tenant_id=$1 AND s.job_id=ANY($2) ORDER BY s.job_id LIMIT $3").bind(tenant).bind(&jobs).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "integrity-scan-status",
                    &["job_id", "operation_id"][..],
                    &["receipt_present"][..],
                    &["state"][..],
                )
            }
            DiagnosticSectionId::Outbox if !operations.is_empty() => {
                let rows = sqlx::query("SELECT job_id,operation_id,kind::bigint AS kind,retry_count::bigint AS retry_count,status FROM aequora_side_effect_jobs WHERE tenant_id=$1 AND operation_id=ANY($2) ORDER BY operation_id,job_id LIMIT $3").bind(tenant).bind(&operations).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "authority-side-effect-intent",
                    &["job_id", "operation_id"][..],
                    &["kind", "retry_count"][..],
                    &["status"][..],
                )
            }
            DiagnosticSectionId::Crypto if !devices.is_empty() => {
                let rows = sqlx::query("SELECT device_id,binding_generation,status FROM aequora_devices WHERE tenant_id=$1 AND device_id=ANY($2) ORDER BY device_id LIMIT $3").bind(tenant).bind(&devices).bind(count).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "device-key-binding-status",
                    &["device_id"][..],
                    &["binding_generation"][..],
                    &["status"][..],
                )
            }
            DiagnosticSectionId::Compatibility if !scopes.is_empty() => {
                let rows = sqlx::query("SELECT generation,CASE WHEN fleet_digest IS NOT NULL THEN 1::bigint ELSE 0::bigint END AS fleet_evidence_present FROM aequora_admin_compatibility_fence WHERE singleton AND EXISTS (SELECT 1 FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=ANY($2))").bind(tenant).bind(&scopes).fetch_all(&mut *tx).await.map_err(provider_error)?;
                (
                    rows,
                    "current-compatibility-generation",
                    &[][..],
                    &["generation", "fleet_evidence_present"][..],
                    &[][..],
                )
            }
            _ => {
                return Err(DiagnosticError::Provider(
                    "no supported selector for requested PostgreSQL metadata section".into(),
                ));
            }
        };
        let mut truncated_records = u64::from(rows.len() > limit as usize);
        if kind == "retained-subject-coverage-sample" {
            for row in rows.iter().take(limit as usize) {
                if row
                    .try_get::<i64, _>("partial_inventory")
                    .map_err(provider_error)?
                    != 0
                {
                    truncated_records += 1;
                }
            }
        }
        let records = rows
            .iter()
            .take(limit as usize)
            .map(|row| row_record(kind, row, ids, numbers, texts))
            .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await.map_err(provider_error)?;
        Ok(DiagnosticSection {
            id: section,
            schema_version: 1,
            confidence: EvidenceConfidence::Authoritative,
            records,
            truncated_records,
        })
    }
}
