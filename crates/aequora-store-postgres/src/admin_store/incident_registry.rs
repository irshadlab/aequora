//! PostgreSQL incident metadata and custody lifecycle, scoped to an authenticated tenant.
use super::{AdminBlockingRuntime, AdminError, db_error, decode, encode, store_error};
use aequora_authority::{
    AuthorityCommitContext,
    admin::{AdminPrincipal, PermissionId},
    governance::{
        IncidentBundleCustodyReceipt, IncidentBundleCustodyRequest, IncidentBundlePurgeReceipt,
    },
};
use aequora_diagnostics::{
    BundlePlan, BundleState, DiagnosticError, IncidentBundleId, IncidentBundleRecord,
    IncidentClass, IncidentId, IncidentRecord, IncidentRegistry, IncidentState,
};
use aequora_types::{JobId, TenantId};
use sqlx::{PgPool, Postgres, Transaction, types::Uuid};

pub(crate) const MIGRATION_0079: &str = r"
CREATE TABLE aequora_incident_records (
 incident_id uuid PRIMARY KEY,
 tenant_id uuid NOT NULL,
 record bytea NOT NULL CHECK(octet_length(record)<=65536),
 UNIQUE(tenant_id,incident_id)
);
CREATE TABLE aequora_incident_bundle_records (
 bundle_id uuid PRIMARY KEY,
 tenant_id uuid NOT NULL,
 incident_id uuid NOT NULL,
 record bytea NOT NULL CHECK(octet_length(record)<=65536),
 FOREIGN KEY(tenant_id,incident_id) REFERENCES aequora_incident_records(tenant_id,incident_id)
);
CREATE INDEX aequora_incident_bundle_tenant ON aequora_incident_bundle_records(tenant_id,incident_id);
CREATE TABLE aequora_incident_registry_audit (
 sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 tenant_id uuid NOT NULL,
 object_id uuid NOT NULL,
 object_kind text NOT NULL CHECK(object_kind IN ('incident','bundle')),
 action text NOT NULL CHECK(action IN ('register','transition','read','custody','purge')),
 actor_id text NOT NULL,
 occurred_at_ms bigint NOT NULL CHECK(occurred_at_ms>0),
 record_digest bytea NOT NULL CHECK(octet_length(record_digest)=32)
);
";

/// Tenant-bound implementation of the neutral incident registry. The host supplies the
/// authenticated administrative principal and a blocking runtime for the synchronous trait.
pub struct PostgresIncidentRegistry<R> {
    pool: PgPool,
    authority: AuthorityCommitContext,
    tenant: TenantId,
    actor: AdminPrincipal,
    runtime: R,
}
impl<R: AdminBlockingRuntime> PostgresIncidentRegistry<R> {
    #[must_use]
    pub const fn new(
        pool: PgPool,
        authority: AuthorityCommitContext,
        tenant: TenantId,
        actor: AdminPrincipal,
        runtime: R,
    ) -> Self {
        Self {
            pool,
            authority,
            tenant,
            actor,
            runtime,
        }
    }
    async fn transaction(
        &self,
        permission: PermissionId,
    ) -> Result<Transaction<'_, Postgres>, AdminError> {
        let mut tx = self.pool.begin().await.map_err(db_error)?;
        crate::lock_authority_for_write(&mut tx, self.authority)
            .await
            .map_err(|error| store_error(&error))?;
        let now = crate::job_store::database_now(&mut tx)
            .await
            .map_err(|_| AdminError::StoreUnavailable)?;
        self.actor.validate(now)?;
        if self.tenant.as_uuid().is_nil()
            || self
                .actor
                .tenant_scope
                .is_some_and(|tenant| tenant != self.tenant)
            || !self.actor.permissions.contains(&permission)
        {
            return Err(AdminError::Forbidden);
        }
        Ok(tx)
    }
}
impl<R: AdminBlockingRuntime> IncidentRegistry for PostgresIncidentRegistry<R> {
    fn put_incident(&self, incident: IncidentRecord) -> Result<(), DiagnosticError> {
        self.runtime
            .wait(async {
                if incident.tenant_id != self.tenant {
                    return Err(AdminError::Forbidden);
                }
                let mut tx = self.transaction(PermissionId::DiagnosticsExport).await?;
                write_incident(&mut tx, &incident, &self.actor.principal_id).await?;
                tx.commit().await.map_err(db_error)
            })
            .map_err(|error| diagnostic_error(&error))
    }
    fn put_bundle(&self, bundle: IncidentBundleRecord) -> Result<(), DiagnosticError> {
        self.runtime
            .wait(async {
                if bundle.tenant_id != self.tenant || bundle.created_by != self.actor.principal_id {
                    return Err(AdminError::Forbidden);
                }
                let mut tx = self.transaction(PermissionId::DiagnosticsExport).await?;
                // Physical completion and expiry are exclusively projected from verified custody receipts.
                if matches!(
                    bundle.state,
                    BundleState::Ready | BundleState::ReadyWithWarnings | BundleState::Expired
                ) || bundle.artifact_ref.is_some()
                    || bundle.digest.is_some()
                    || bundle.durable_job_id.is_some()
                {
                    return Err(AdminError::InvalidTarget);
                }
                write_bundle(&mut tx, &bundle, &self.actor.principal_id, false).await?;
                tx.commit().await.map_err(db_error)
            })
            .map_err(|error| diagnostic_error(&error))
    }
    fn incident(&self, id: IncidentId) -> Result<Option<IncidentRecord>, DiagnosticError> {
        self.runtime.wait(async{
            let mut tx=self.transaction(PermissionId::DiagnosticsView).await?;
            let bytes:Option<Vec<u8>>=sqlx::query_scalar("SELECT record FROM aequora_incident_records WHERE tenant_id=$1 AND incident_id=$2").bind(self.tenant.as_uuid()).bind(id.as_uuid()).fetch_optional(&mut *tx).await.map_err(db_error)?;
            let result=if let Some(bytes)=bytes {let record:IncidentRecord=decode(&bytes)?;if record.tenant_id!=self.tenant || record.incident_id!=id{return Err(AdminError::StoreContract);} audit(&mut tx,self.tenant,id.as_uuid(),"incident","read",&self.actor.principal_id,&bytes).await?;Some(record)}else{None};
            tx.commit().await.map_err(db_error)?;Ok(result)
        }).map_err(|error| diagnostic_error(&error))
    }
    fn bundle(
        &self,
        id: IncidentBundleId,
    ) -> Result<Option<IncidentBundleRecord>, DiagnosticError> {
        self.runtime.wait(async{
            let mut tx=self.transaction(PermissionId::DiagnosticsView).await?;
            let bytes:Option<Vec<u8>>=sqlx::query_scalar("SELECT record FROM aequora_incident_bundle_records WHERE tenant_id=$1 AND bundle_id=$2").bind(self.tenant.as_uuid()).bind(id.as_uuid()).fetch_optional(&mut *tx).await.map_err(db_error)?;
            let result=if let Some(bytes)=bytes {let record:IncidentBundleRecord=decode(&bytes)?;if record.tenant_id!=self.tenant || record.bundle_id!=id{return Err(AdminError::StoreContract);} audit(&mut tx,self.tenant,id.as_uuid(),"bundle","read",&self.actor.principal_id,&bytes).await?;Some(record)}else{None};
            tx.commit().await.map_err(db_error)?;Ok(result)
        }).map_err(|error| diagnostic_error(&error))
    }
}
fn diagnostic_error(error: &AdminError) -> DiagnosticError {
    match error {
        AdminError::StoreUnavailable => DiagnosticError::RegistryUnavailable,
        _ => DiagnosticError::Provider(error.to_string()),
    }
}
fn incident_rank(state: IncidentState) -> u8 {
    match state {
        IncidentState::Open => 0,
        IncidentState::Investigating => 1,
        IncidentState::Mitigated => 2,
        IncidentState::Resolved => 3,
        IncidentState::Closed => 4,
    }
}
async fn write_incident(
    tx: &mut Transaction<'_, Postgres>,
    record: &IncidentRecord,
    actor: &str,
) -> Result<(), AdminError> {
    if record.incident_id.as_uuid().is_nil()
        || record.tenant_id.as_uuid().is_nil()
        || record.opened_at_unix_ms == 0
        || record.summary_digest == Some([0; 32])
    {
        return Err(AdminError::InvalidTarget);
    }
    let bytes = encode(record)?;
    let row: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT record FROM aequora_incident_records WHERE incident_id=$1 FOR UPDATE",
    )
    .bind(record.incident_id.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if let Some(row) = row {
        let previous: IncidentRecord = decode(&row)?;
        if previous == *record {
            return Ok(());
        }
        if previous.tenant_id != record.tenant_id
            || previous.opened_at_unix_ms != record.opened_at_unix_ms
            || (previous.incident_class != record.incident_class
                && previous.incident_class != IncidentClass::Unknown)
            || incident_rank(record.state) < incident_rank(previous.state)
            || previous.state == IncidentState::Closed
            || (previous.state == record.state
                && previous.summary_digest.is_some()
                && previous.summary_digest != record.summary_digest)
        {
            return Err(AdminError::InvalidTarget);
        }
        sqlx::query("UPDATE aequora_incident_records SET record=$2 WHERE incident_id=$1")
            .bind(record.incident_id.as_uuid())
            .bind(&bytes)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        audit(
            tx,
            record.tenant_id,
            record.incident_id.as_uuid(),
            "incident",
            "transition",
            actor,
            &bytes,
        )
        .await
    } else {
        if record.state != IncidentState::Open {
            return Err(AdminError::InvalidTarget);
        }
        sqlx::query("INSERT INTO aequora_incident_records VALUES($1,$2,$3)")
            .bind(record.incident_id.as_uuid())
            .bind(record.tenant_id.as_uuid())
            .bind(&bytes)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        audit(
            tx,
            record.tenant_id,
            record.incident_id.as_uuid(),
            "incident",
            "register",
            actor,
            &bytes,
        )
        .await
    }
}
fn bundle_transition(from: BundleState, to: BundleState) -> bool {
    matches!(
        (from, to),
        (
            BundleState::Planning,
            BundleState::Collecting | BundleState::Failed
        ) | (
            BundleState::Collecting,
            BundleState::Sanitizing | BundleState::Failed
        ) | (
            BundleState::Sanitizing,
            BundleState::Verifying | BundleState::Failed
        ) | (
            BundleState::Verifying,
            BundleState::Failed | BundleState::Ready | BundleState::ReadyWithWarnings
        ) | (
            BundleState::Ready | BundleState::ReadyWithWarnings,
            BundleState::Expired
        )
    )
}
#[allow(clippy::too_many_lines)]
async fn write_bundle(
    tx: &mut Transaction<'_, Postgres>,
    record: &IncidentBundleRecord,
    actor: &str,
    custody: bool,
) -> Result<(), AdminError> {
    if record.bundle_id.as_uuid().is_nil()
        || record.incident_id.as_uuid().is_nil()
        || record.tenant_id.as_uuid().is_nil()
        || record.created_at_unix_ms == 0
        || record.expires_at_unix_ms <= record.created_at_unix_ms
        || record.created_by.trim().is_empty()
        || record.created_by.len() > 512
        || record.digest == Some([0; 32])
    {
        return Err(AdminError::InvalidTarget);
    }
    let bytes = encode(record)?;
    let row: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT record FROM aequora_incident_bundle_records WHERE bundle_id=$1 FOR UPDATE",
    )
    .bind(record.bundle_id.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if let Some(row) = row {
        let previous: IncidentBundleRecord = decode(&row)?;
        if previous == *record {
            return Ok(());
        }
        if previous.tenant_id != record.tenant_id
            || previous.incident_id != record.incident_id
            || previous.mode != record.mode
            || previous.created_at_unix_ms != record.created_at_unix_ms
            || previous.expires_at_unix_ms != record.expires_at_unix_ms
            || previous.created_by != record.created_by
            || (previous.durable_job_id.is_some()
                && previous.durable_job_id != record.durable_job_id)
        {
            return Err(AdminError::InvalidTarget);
        }
        let attach_job = custody
            && previous.state == BundleState::Collecting
            && record.state == BundleState::Collecting
            && previous.durable_job_id.is_none()
            && record.durable_job_id.is_some();
        let transition = attach_job
            || bundle_transition(previous.state, record.state)
            || (custody
                && matches!(
                    (previous.state, record.state),
                    (BundleState::Planning, BundleState::Collecting)
                        | (
                            BundleState::Collecting
                                | BundleState::Sanitizing
                                | BundleState::Verifying,
                            BundleState::Ready
                        )
                ));
        if !transition {
            return Err(AdminError::InvalidTarget);
        }
        sqlx::query("UPDATE aequora_incident_bundle_records SET record=$2 WHERE bundle_id=$1")
            .bind(record.bundle_id.as_uuid())
            .bind(&bytes)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        audit(
            tx,
            record.tenant_id,
            record.bundle_id.as_uuid(),
            "bundle",
            if record.state == BundleState::Expired {
                "purge"
            } else if custody {
                "custody"
            } else {
                "transition"
            },
            actor,
            &bytes,
        )
        .await
    } else {
        if record.state != BundleState::Planning
            && !(custody && record.state == BundleState::Collecting)
        {
            return Err(AdminError::InvalidTarget);
        }
        sqlx::query("INSERT INTO aequora_incident_bundle_records VALUES($1,$2,$3,$4)")
            .bind(record.bundle_id.as_uuid())
            .bind(record.tenant_id.as_uuid())
            .bind(record.incident_id.as_uuid())
            .bind(&bytes)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        audit(
            tx,
            record.tenant_id,
            record.bundle_id.as_uuid(),
            "bundle",
            "register",
            actor,
            &bytes,
        )
        .await
    }
}
async fn audit(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    id: Uuid,
    kind: &str,
    action: &str,
    actor: &str,
    bytes: &[u8],
) -> Result<(), AdminError> {
    sqlx::query("INSERT INTO aequora_incident_registry_audit(tenant_id,object_id,object_kind,action,actor_id,occurred_at_ms,record_digest) VALUES($1,$2,$3,$4,$5,floor(extract(epoch FROM clock_timestamp())*1000)::bigint,$6)")
        .bind(tenant.as_uuid()).bind(id).bind(kind).bind(action).bind(actor).bind(blake3::hash(bytes).as_bytes().as_slice()).execute(&mut **tx).await.map_err(db_error)?;
    Ok(())
}

/// Creates the incident registry projection in the same transaction as accepted custody work.
pub(super) async fn stage_custody(
    tx: &mut Transaction<'_, Postgres>,
    request: &IncidentBundleCustodyRequest,
    job: JobId,
    actor: &str,
) -> Result<(), AdminError> {
    let plan: BundlePlan = decode(&request.plan)?;
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT record FROM aequora_incident_records WHERE incident_id=$1 FOR UPDATE",
    )
    .bind(request.incident_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    if let Some(bytes) = existing {
        let incident: IncidentRecord = decode(&bytes)?;
        if incident.tenant_id != request.tenant_id
            || incident.incident_id.as_uuid() != request.incident_id
        {
            return Err(AdminError::InvalidTarget);
        }
    } else {
        write_incident(
            tx,
            &IncidentRecord {
                incident_id: IncidentId::from_uuid(request.incident_id),
                tenant_id: request.tenant_id,
                incident_class: IncidentClass::Unknown,
                state: IncidentState::Open,
                opened_at_unix_ms: request.requested_at_unix_ms,
                summary_digest: None,
            },
            actor,
        )
        .await?;
    }
    let bundle = IncidentBundleRecord {
        bundle_id: IncidentBundleId::from_uuid(request.bundle_id),
        incident_id: IncidentId::from_uuid(request.incident_id),
        tenant_id: request.tenant_id,
        mode: plan.request.policy.mode,
        state: BundleState::Collecting,
        artifact_ref: None,
        digest: None,
        created_at_unix_ms: request.requested_at_unix_ms,
        expires_at_unix_ms: request.expires_at_unix_ms,
        created_by: actor.to_owned(),
        durable_job_id: Some(job),
    };
    write_bundle(tx, &bundle, actor, true).await
}

/// Materializes verified custody, including receipts created before the registry migration.
pub(super) async fn complete_custody(
    tx: &mut Transaction<'_, Postgres>,
    request: &IncidentBundleCustodyRequest,
    receipt: &IncidentBundleCustodyReceipt,
    job: JobId,
    actor: &str,
) -> Result<(), AdminError> {
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT record FROM aequora_incident_bundle_records WHERE bundle_id=$1 FOR UPDATE",
    )
    .bind(request.bundle_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    let needs_stage = match existing {
        None => true,
        Some(ref bytes) => {
            let record: IncidentBundleRecord = decode(bytes)?;
            record.durable_job_id.is_none()
                && matches!(
                    record.state,
                    BundleState::Planning | BundleState::Collecting
                )
        }
    };
    if needs_stage {
        stage_custody(tx, request, job, actor).await?;
    }
    let bytes: Vec<u8> = sqlx::query_scalar(
        "SELECT record FROM aequora_incident_bundle_records WHERE bundle_id=$1 FOR UPDATE",
    )
    .bind(request.bundle_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let mut bundle: IncidentBundleRecord = decode(&bytes)?;
    if bundle.tenant_id != request.tenant_id
        || bundle.incident_id.as_uuid() != request.incident_id
        || bundle.durable_job_id != Some(job)
        || bundle.created_by != actor
        || bundle.expires_at_unix_ms != request.expires_at_unix_ms
    {
        return Err(AdminError::StoreContract);
    }
    let artifact = hex::encode(receipt.object_digest);
    if bundle.state == BundleState::Expired {
        return if bundle.artifact_ref.as_deref() == Some(&artifact)
            && bundle.digest == Some(receipt.ciphertext_digest)
        {
            Ok(())
        } else {
            Err(AdminError::StoreContract)
        };
    }
    bundle.state = BundleState::Ready;
    bundle.artifact_ref = Some(artifact);
    bundle.digest = Some(receipt.ciphertext_digest);
    write_bundle(tx, &bundle, actor, true).await
}
pub(super) async fn complete_purge(
    tx: &mut Transaction<'_, Postgres>,
    receipt: &IncidentBundlePurgeReceipt,
    actor: &str,
) -> Result<(), AdminError> {
    let bytes:Vec<u8>=sqlx::query_scalar("SELECT record FROM aequora_incident_bundle_records WHERE bundle_id=$1 AND tenant_id=$2 FOR UPDATE").bind(receipt.request.bundle_id).bind(receipt.request.tenant_id.as_uuid()).fetch_optional(&mut **tx).await.map_err(db_error)?.ok_or(AdminError::StoreContract)?;
    let mut bundle: IncidentBundleRecord = decode(&bytes)?;
    if bundle.artifact_ref.as_deref() != Some(&hex::encode(receipt.request.object_digest))
        || bundle.expires_at_unix_ms != receipt.request.expires_at_unix_ms
    {
        return Err(AdminError::StoreContract);
    }
    bundle.state = BundleState::Expired;
    write_bundle(tx, &bundle, actor, true).await
}
