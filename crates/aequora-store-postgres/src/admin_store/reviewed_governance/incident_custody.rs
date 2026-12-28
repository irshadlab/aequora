//! Incident custody on the authority database. The object and effect receipt
//! commit under the same authority, worker and governance locks.
use super::{
    AdminBlockingRuntime, AdminError, AdminOperationId, AdminPrincipal, ExternalGovernanceDispatch,
    ExternalGovernanceProvider, ExternalGovernanceReceipt, ExternalGovernanceResult,
    ExternalGovernanceWork, FencedUpdate, IncidentBundlePurgeRequest, JobState, Postgres,
    PostgresAdminStore, Transaction, authorize_incident_custody_read, db_error, decode, encode,
    load_running_execution, require_unheld, stage, target, verify_work,
};
use aequora_authority::governance::{
    GovernanceError, IncidentArtifactPreparer, IncidentBundlePurgeReceipt,
    IncidentOtherCopiesEvidence, IncidentOtherCopiesVerifier,
};
use async_trait::async_trait;

#[cfg(target_os = "linux")]
mod file_surface;
#[cfg(target_os = "linux")]
pub use file_surface::FileIncidentSurface;

pub(crate) const MIGRATION_0080: &str = r"
CREATE TABLE aequora_incident_custody_artifacts (
 operation_id uuid PRIMARY KEY,
 dispatch_digest bytea NOT NULL CHECK(octet_length(dispatch_digest)=32),
 tenant_id uuid NOT NULL,
 bundle_id uuid NOT NULL,
 object_digest bytea NOT NULL CHECK(octet_length(object_digest)=32),
 protected_bytes bytea CHECK(octet_length(protected_bytes)>0),
 provider_receipt bytea NOT NULL CHECK(octet_length(provider_receipt)<=1048576),
 provider_receipt_digest bytea NOT NULL CHECK(octet_length(provider_receipt_digest)=32),
 UNIQUE(tenant_id,bundle_id),
 FOREIGN KEY(operation_id,dispatch_digest) REFERENCES aequora_governance_provider_attempts(operation_id,dispatch_digest)
);
CREATE TABLE aequora_incident_custody_purges (
 operation_id uuid PRIMARY KEY,
 dispatch_digest bytea NOT NULL CHECK(octet_length(dispatch_digest)=32),
 custody_operation_id uuid NOT NULL UNIQUE REFERENCES aequora_incident_custody_artifacts(operation_id),
 provider_receipt bytea NOT NULL CHECK(octet_length(provider_receipt)<=1048576),
 provider_receipt_digest bytea NOT NULL CHECK(octet_length(provider_receipt_digest)=32),
 external_evidence bytea NOT NULL CHECK(octet_length(external_evidence)<=1048576),
 external_evidence_digest bytea NOT NULL CHECK(octet_length(external_evidence_digest)=32),
 FOREIGN KEY(operation_id,dispatch_digest) REFERENCES aequora_governance_provider_attempts(operation_id,dispatch_digest)
);

";

/// Authority-backed preparation-only adapter for a separately hosted incident assembler.
/// Both checks use the existing durable attempt and live database-time lease locks.
pub struct PostgresFencedIncidentPreparer<R> {
    admin: std::sync::Arc<PostgresAdminStore<R>>,
    preparer: std::sync::Arc<dyn IncidentArtifactPreparer>,
}
impl<R: AdminBlockingRuntime> PostgresFencedIncidentPreparer<R> {
    #[must_use]
    pub fn new(
        admin: std::sync::Arc<PostgresAdminStore<R>>,
        preparer: std::sync::Arc<dyn IncidentArtifactPreparer>,
    ) -> Self {
        Self { admin, preparer }
    }
    async fn check(&self, dispatch: &ExternalGovernanceDispatch) -> Result<(), GovernanceError> {
        let mut tx = self
            .admin
            .transaction()
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        validate_live_dispatch(&mut tx, dispatch)
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)?;
        tx.commit()
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)
    }
}
#[async_trait]
impl<R: AdminBlockingRuntime> IncidentArtifactPreparer for PostgresFencedIncidentPreparer<R> {
    async fn prepare(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<aequora_authority::governance::PreparedIncidentArtifact, GovernanceError> {
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(GovernanceError::InvalidPurgePlan);
        };
        self.check(dispatch).await?;
        let artifact = self.preparer.prepare(dispatch).await?;
        artifact.custody_evidence(request, request.requested_at_unix_ms)?;
        self.check(dispatch).await?;
        Ok(artifact)
    }
}
impl<R: AdminBlockingRuntime> aequora_authority::governance::LiveIncidentArtifactPreparer
    for PostgresFencedIncidentPreparer<R>
{
}

/// A custody provider whose registered storage surface is the same PostgreSQL
/// authority database. External backup/WAL/key-copy removal requires independently
/// verified provider evidence before the local object is removed.
pub struct PostgresIncidentCustodyProvider<R> {
    admin: std::sync::Arc<PostgresAdminStore<R>>,
    preparer: std::sync::Arc<dyn IncidentArtifactPreparer>,
    retention: Option<std::sync::Arc<dyn IncidentOtherCopiesVerifier>>,
    verifier: Option<std::sync::Arc<dyn aequora_authority::governance::IncidentArtifactVerifier>>,
}

impl<R: AdminBlockingRuntime> PostgresIncidentCustodyProvider<R> {
    #[must_use]
    pub fn new(
        admin: std::sync::Arc<PostgresAdminStore<R>>,
        preparer: std::sync::Arc<dyn IncidentArtifactPreparer>,
    ) -> Self {
        Self {
            admin,
            preparer,
            retention: None,
            verifier: None,
        }
    }

    /// Configures independent protection verification before physical custody.
    #[must_use]
    pub fn with_artifact_verifier(
        mut self,
        verifier: std::sync::Arc<dyn aequora_authority::governance::IncidentArtifactVerifier>,
    ) -> Self {
        self.verifier = Some(verifier);
        self
    }

    /// Enables local purge only with a verifier for all other registered
    /// surfaces, including applicable backup and key retention.
    #[must_use]
    pub fn with_other_copies_verifier(
        mut self,
        verifier: std::sync::Arc<dyn IncidentOtherCopiesVerifier>,
    ) -> Self {
        self.retention = Some(verifier);
        self
    }

    async fn execute(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, AdminError> {
        if let ExternalGovernanceWork::PurgeIncidentBundle(request) = &dispatch.work {
            return self.purge(dispatch, *request).await;
        }
        let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
            return Err(AdminError::InvalidTarget);
        };
        if let Some(receipt) = self.lookup(dispatch).await? {
            return Ok(receipt);
        }
        // Do not collect sensitive evidence or call cryptographic providers for
        // an already stale dispatch. The final effect checks the fence again.
        let mut tx = self.admin.transaction().await?;
        validate_live_dispatch(&mut tx, dispatch).await?;
        tx.commit().await.map_err(db_error)?;

        let artifact = self
            .preparer
            .prepare(dispatch)
            .await
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        if let Some(verifier) = &self.verifier {
            verifier
                .verify(dispatch, &artifact)
                .await
                .map_err(|_| AdminError::PostconditionNotVerified)?;
        }
        let mut tx = self.admin.transaction().await?;
        validate_live_dispatch(&mut tx, dispatch).await?;
        if let Some(receipt) = lookup_receipt(&mut tx, dispatch).await? {
            tx.commit().await.map_err(db_error)?;
            return Ok(receipt);
        }
        let update = dispatch_update(dispatch);
        let (_, lease, now) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        if lease != dispatch.lease {
            return Err(AdminError::PlanStale);
        }
        let custody = artifact
            .custody_evidence(request, now)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        let digest = dispatch.digest().map_err(|_| AdminError::InvalidTarget)?;
        let receipt = ExternalGovernanceReceipt {
            dispatch_digest: digest,
            evidence_digest: *blake3::hash(&encode(&custody)?).as_bytes(),
            result: ExternalGovernanceResult::CreateIncidentBundle(Box::new(custody.clone())),
        };
        receipt
            .verify_against(dispatch)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        let bytes = encode(&receipt)?;
        sqlx::query(
            "INSERT INTO aequora_incident_custody_artifacts VALUES($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(dispatch.operation_id.as_uuid())
        .bind(digest.as_slice())
        .bind(request.tenant_id.as_uuid())
        .bind(request.bundle_id)
        .bind(custody.object_digest.as_slice())
        .bind(&artifact.bytes)
        .bind(&bytes)
        .bind(blake3::hash(&bytes).as_bytes().as_slice())
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        // A lease or expiry can pass while inserting a large artifact.
        let (_, current_lease, current_time) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        if current_lease != dispatch.lease || current_time >= request.expires_at_unix_ms {
            return Err(AdminError::PlanStale);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(receipt)
    }

    async fn purge(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        request: IncidentBundlePurgeRequest,
    ) -> Result<ExternalGovernanceReceipt, AdminError> {
        if let Some(receipt) = self.lookup(dispatch).await? {
            return Ok(receipt);
        }
        let verifier = self
            .retention
            .as_ref()
            .ok_or(AdminError::PostconditionNotVerified)?;
        let mut tx = self.admin.transaction().await?;
        validate_live_dispatch(&mut tx, dispatch).await?;
        tx.commit().await.map_err(db_error)?;
        let coverage = verifier
            .verify_removed(dispatch)
            .await
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        coverage
            .verify_against(dispatch)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        let mut tx = self.admin.transaction().await?;
        validate_live_dispatch(&mut tx, dispatch).await?;
        if let Some(receipt) = lookup_receipt(&mut tx, dispatch).await? {
            tx.commit().await.map_err(db_error)?;
            return Ok(receipt);
        }
        let update = dispatch_update(dispatch);
        let (_, lease, now) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        if lease != dispatch.lease || now < request.expires_at_unix_ms {
            return Err(AdminError::PlanStale);
        }
        let changed = sqlx::query("UPDATE aequora_incident_custody_artifacts SET protected_bytes=NULL WHERE operation_id=$1 AND tenant_id=$2 AND bundle_id=$3 AND object_digest=$4 AND protected_bytes IS NOT NULL")
            .bind(request.custody_operation_id.as_uuid()).bind(request.tenant_id.as_uuid()).bind(request.bundle_id).bind(request.object_digest.as_slice())
            .execute(&mut *tx).await.map_err(db_error)?;
        if changed.rows_affected() != 1 {
            return Err(AdminError::PostconditionNotVerified);
        }
        let coverage_bytes = encode(&coverage)?;
        let coverage_hash = *blake3::hash(&coverage_bytes).as_bytes();
        let result = IncidentBundlePurgeReceipt {
            request,
            removed_at_unix_ms: now,
            remaining_registered_copies: 0,
            deletion_evidence_digest: coverage_hash,
        };
        let receipt = ExternalGovernanceReceipt {
            dispatch_digest: coverage.dispatch_digest,
            evidence_digest: *blake3::hash(&encode(&result)?).as_bytes(),
            result: ExternalGovernanceResult::PurgeIncidentBundle(Box::new(result)),
        };
        receipt
            .verify_against(dispatch)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        let bytes = encode(&receipt)?;
        sqlx::query("INSERT INTO aequora_incident_custody_purges VALUES($1,$2,$3,$4,$5,$6,$7)")
            .bind(dispatch.operation_id.as_uuid())
            .bind(coverage.dispatch_digest.as_slice())
            .bind(request.custody_operation_id.as_uuid())
            .bind(&bytes)
            .bind(blake3::hash(&bytes).as_bytes().as_slice())
            .bind(&coverage_bytes)
            .bind(coverage_hash.as_slice())
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        let (_, final_lease, _) = crate::job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| AdminError::PlanStale)?;
        if final_lease != dispatch.lease {
            return Err(AdminError::PlanStale);
        }
        tx.commit().await.map_err(db_error)?;
        Ok(receipt)
    }

    async fn lookup(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, AdminError> {
        let mut tx = self.admin.pool.begin().await.map_err(db_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        let result = lookup_receipt(&mut tx, dispatch).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(result)
    }
}

#[async_trait]
impl<R: AdminBlockingRuntime> ExternalGovernanceProvider for PostgresIncidentCustodyProvider<R> {
    async fn execute_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<ExternalGovernanceReceipt, GovernanceError> {
        self.execute(dispatch)
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)
    }

    async fn lookup_fenced(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<Option<ExternalGovernanceReceipt>, GovernanceError> {
        self.lookup(dispatch)
            .await
            .map_err(|_| GovernanceError::ExternalEffectUnverified)
    }
}

fn dispatch_update(dispatch: &ExternalGovernanceDispatch) -> FencedUpdate {
    FencedUpdate {
        job_id: dispatch.lease.job_id,
        worker_id: dispatch.lease.worker_id,
        fencing_token: dispatch.lease.fencing_token,
        expected_state: JobState::Running,
        now_unix_ms: 0,
    }
}

async fn validate_live_dispatch(
    tx: &mut Transaction<'_, Postgres>,
    dispatch: &ExternalGovernanceDispatch,
) -> Result<(), AdminError> {
    let update = dispatch_update(dispatch);
    let (tenant, stage_digest, record) = load_running_execution(tx, update).await?;
    let (spec, revision) = stage(tx, tenant, stage_digest).await?;
    if target(tenant, stage_digest, &spec.work) != *record.action.command.target() {
        return Err(AdminError::StoreContract);
    }
    require_unheld(tx, tenant, revision).await?;
    verify_work(tx, &spec).await?;
    let (_, lease, _) = crate::job_store::locked_lease(tx, update)
        .await
        .map_err(|_| AdminError::PlanStale)?;
    let expected = ExternalGovernanceDispatch {
        operation_id: record.action.admin_operation_id,
        tenant,
        stage_digest,
        action_digest: record.payload_digest,
        governance_revision: u64::try_from(revision).map_err(|_| AdminError::StoreContract)?,
        lease,
        work: spec.work.external_work().ok_or(AdminError::InvalidTarget)?,
    };
    if &expected != dispatch {
        return Err(AdminError::PlanStale);
    }
    let pending: bool = sqlx::query_scalar(
        "SELECT receipt IS NULL FROM aequora_governance_work_executions WHERE operation_id=$1",
    )
    .bind(dispatch.operation_id.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    if !pending {
        return Err(AdminError::PostconditionNotVerified);
    }
    stored_attempt(tx, dispatch).await
}

async fn stored_attempt(
    tx: &mut Transaction<'_, Postgres>,
    dispatch: &ExternalGovernanceDispatch,
) -> Result<(), AdminError> {
    let digest = dispatch.digest().map_err(|_| AdminError::InvalidTarget)?;
    let bytes: Vec<u8> = sqlx::query_scalar("SELECT dispatch FROM aequora_governance_provider_attempts WHERE operation_id=$1 AND dispatch_digest=$2")
        .bind(dispatch.operation_id.as_uuid()).bind(digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?
        .ok_or(AdminError::PostconditionNotVerified)?;
    if decode::<ExternalGovernanceDispatch>(&bytes)? != *dispatch {
        return Err(AdminError::StoreContract);
    }
    Ok(())
}

type CustodyReceiptRow = (Vec<u8>, Vec<u8>, Vec<u8>, Option<Vec<u8>>, bool);

pub(super) async fn lookup_receipt(
    tx: &mut Transaction<'_, Postgres>,
    dispatch: &ExternalGovernanceDispatch,
) -> Result<Option<ExternalGovernanceReceipt>, AdminError> {
    if let ExternalGovernanceWork::PurgeIncidentBundle(request) = &dispatch.work {
        return lookup_purge(tx, dispatch, *request).await;
    }
    let ExternalGovernanceWork::CreateIncidentBundle(request) = &dispatch.work else {
        return Err(AdminError::InvalidTarget);
    };
    stored_attempt(tx, dispatch).await?;
    let digest = dispatch.digest().map_err(|_| AdminError::InvalidTarget)?;
    let row: Option<CustodyReceiptRow> = sqlx::query_as("SELECT a.provider_receipt,a.provider_receipt_digest,a.object_digest,CASE WHEN octet_length(a.protected_bytes)<=$5 THEN a.protected_bytes ELSE NULL END,a.protected_bytes IS NULL AND EXISTS(SELECT 1 FROM aequora_incident_custody_purges p WHERE p.custody_operation_id=a.operation_id) FROM aequora_incident_custody_artifacts a WHERE a.operation_id=$1 AND a.dispatch_digest=$2 AND a.tenant_id=$3 AND a.bundle_id=$4")
        .bind(dispatch.operation_id.as_uuid()).bind(digest.as_slice()).bind(request.tenant_id.as_uuid()).bind(request.bundle_id)
        .bind(i64::try_from(request.max_bytes).unwrap_or(i64::MAX))
        .fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((bytes, hash, object_digest, protected, tombstone)) = row else {
        return Ok(None);
    };
    match protected {
        Some(bytes) if blake3::hash(&bytes).as_bytes().as_slice() == object_digest => {}
        None if tombstone => {}
        _ => return Err(AdminError::StoreContract),
    }
    if hash.as_slice() != blake3::hash(&bytes).as_bytes() {
        return Err(AdminError::StoreContract);
    }
    let receipt: ExternalGovernanceReceipt = decode(&bytes)?;
    receipt
        .verify_against(dispatch)
        .map_err(|_| AdminError::StoreContract)?;
    let ExternalGovernanceResult::CreateIncidentBundle(custody) = &receipt.result else {
        return Err(AdminError::StoreContract);
    };
    if object_digest.as_slice() != custody.object_digest
        || receipt.evidence_digest != *blake3::hash(&encode(custody)?).as_bytes()
    {
        return Err(AdminError::StoreContract);
    }
    Ok(Some(receipt))
}

type PurgeReceiptRow = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>, bool);

async fn lookup_purge(
    tx: &mut Transaction<'_, Postgres>,
    dispatch: &ExternalGovernanceDispatch,
    request: IncidentBundlePurgeRequest,
) -> Result<Option<ExternalGovernanceReceipt>, AdminError> {
    stored_attempt(tx, dispatch).await?;
    let digest = dispatch.digest().map_err(|_| AdminError::InvalidTarget)?;
    let row: Option<PurgeReceiptRow> = sqlx::query_as("SELECT p.provider_receipt,p.provider_receipt_digest,p.external_evidence,p.external_evidence_digest,a.protected_bytes IS NULL FROM aequora_incident_custody_purges p JOIN aequora_incident_custody_artifacts a ON a.operation_id=p.custody_operation_id WHERE p.operation_id=$1 AND p.dispatch_digest=$2 AND a.operation_id=$3 AND a.tenant_id=$4 AND a.bundle_id=$5 AND a.object_digest=$6")
        .bind(dispatch.operation_id.as_uuid()).bind(digest.as_slice()).bind(request.custody_operation_id.as_uuid()).bind(request.tenant_id.as_uuid())
        .bind(request.bundle_id).bind(request.object_digest.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?;
    let Some((bytes, hash, coverage_bytes, coverage_hash, removed)) = row else {
        return Ok(None);
    };
    if !removed
        || hash.as_slice() != blake3::hash(&bytes).as_bytes()
        || coverage_hash.as_slice() != blake3::hash(&coverage_bytes).as_bytes()
    {
        return Err(AdminError::StoreContract);
    }
    let coverage: IncidentOtherCopiesEvidence = decode(&coverage_bytes)?;
    coverage
        .verify_against(dispatch)
        .map_err(|_| AdminError::StoreContract)?;
    let receipt: ExternalGovernanceReceipt = decode(&bytes)?;
    receipt
        .verify_against(dispatch)
        .map_err(|_| AdminError::StoreContract)?;
    let ExternalGovernanceResult::PurgeIncidentBundle(purge) = &receipt.result else {
        return Err(AdminError::StoreContract);
    };
    if purge.deletion_evidence_digest.as_slice() != coverage_hash
        || receipt.evidence_digest != *blake3::hash(&encode(purge)?).as_bytes()
    {
        return Err(AdminError::StoreContract);
    }
    Ok(Some(receipt))
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Reads protected bytes from the fenced custody surface under the same
    /// authorization and durable audit transaction as the receipt.
    ///
    /// # Errors
    /// Rejects expired or unauthorized access, oversized reads and corrupted storage.
    pub fn read_fenced_incident_artifact(
        &self,
        operation: AdminOperationId,
        actor: &AdminPrincipal,
        max_bytes: u64,
    ) -> Result<Vec<u8>, AdminError> {
        self.with_fenced_incident_artifact(operation, actor, max_bytes, Ok)
    }

    fn with_fenced_incident_artifact<T: Send>(
        &self,
        operation: AdminOperationId,
        actor: &AdminPrincipal,
        max_bytes: u64,
        consume: impl FnOnce(Vec<u8>) -> Result<T, AdminError> + Send,
    ) -> Result<T, AdminError> {
        if max_bytes == 0 {
            return Err(AdminError::InvalidTarget);
        }
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let receipt = authorize_incident_custody_read(&mut tx, operation, actor).await?;
            let bytes: Vec<u8> = sqlx::query_scalar("SELECT protected_bytes FROM aequora_incident_custody_artifacts WHERE operation_id=$1 AND tenant_id=$2 AND bundle_id=$3 AND object_digest=$4 AND octet_length(protected_bytes)<=$5")
                .bind(operation.as_uuid()).bind(receipt.tenant_id.as_uuid()).bind(receipt.bundle_id)
                .bind(receipt.object_digest.as_slice()).bind(i64::try_from(max_bytes).map_err(|_| AdminError::InvalidTarget)?)
                .fetch_optional(&mut *tx).await.map_err(db_error)?.ok_or(AdminError::PostconditionNotVerified)?;
            if *blake3::hash(&bytes).as_bytes() != receipt.object_digest {
                return Err(AdminError::StoreContract);
            }
            let now = crate::job_store::database_now(&mut tx).await.map_err(|_| AdminError::StoreUnavailable)?;
            actor.validate(now)?;
            if now >= receipt.expires_at_unix_ms {
                return Err(AdminError::Forbidden);
            }
            let result = consume(bytes)?;
            tx.commit().await.map_err(db_error)?;
            Ok(result)
        })
    }
}
