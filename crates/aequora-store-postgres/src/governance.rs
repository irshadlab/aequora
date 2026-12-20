//! Restore and governance safety declarations.

use aequora_types::{Sequence, SyncScopeId, TenantId};

/// Tenant/scope retention policy that constrains physical journal compaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresRetentionPolicy {
    /// Tenant whose policy is authoritative.
    pub tenant_id: TenantId,
    /// Scope whose history is protected.
    pub scope_id: SyncScopeId,
    /// Oldest sequence that policy still requires to remain available.
    pub retain_from_sequence: Sequence,
    /// Active legal hold prevents all ordinary journal deletion.
    pub legal_hold: bool,
    /// Monotonic policy update time in Unix milliseconds.
    pub updated_at_unix_ms: u64,
}

/// Requirements that must pass before restored authority serves synchronization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RestoreReadiness {
    /// A new authority epoch was durably recorded.
    pub epoch_advanced: bool,
    /// Completed erasures were reconciled against restored data.
    pub erasures_reconciled: bool,
    /// Revocations were reconciled against restored data.
    pub revocations_reconciled: bool,
}

impl RestoreReadiness {
    /// Whether restored authority can safely become ready.
    #[must_use]
    pub const fn is_ready(self) -> bool {
        self.epoch_advanced && self.erasures_reconciled && self.revocations_reconciled
    }
}

pub(crate) const MIGRATION_0070: &str = r"
CREATE TABLE aequora_subject_classification_heads (
    tenant_id uuid NOT NULL, subject_digest bytea NOT NULL CHECK(octet_length(subject_digest)=32),
    generation bigint NOT NULL CHECK(generation>0),
    graph_digest bytea NOT NULL CHECK(octet_length(graph_digest)=32),
    PRIMARY KEY(tenant_id,subject_digest)
);
CREATE TABLE aequora_subject_classifications (
    tenant_id uuid NOT NULL, subject_digest bytea NOT NULL CHECK(octet_length(subject_digest)=32),
    generation bigint NOT NULL CHECK(generation>0),
    graph bytea NOT NULL CHECK(octet_length(graph) BETWEEN 1 AND 16777216),
    graph_digest bytea NOT NULL CHECK(octet_length(graph_digest)=32),
    PRIMARY KEY(tenant_id,subject_digest,generation),
    FOREIGN KEY(tenant_id,subject_digest) REFERENCES aequora_subject_classification_heads
);
";

use crate::{SqlxPostgresBackend, postgres_error, to_i64};
use aequora_authority::governance::{DataSubjectGraph, DataSubjectRef};
use aequora_store::StoreError;

type ClassificationRow = (i64, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>);

/// A complete graph asserted by the trusted application classifier at one projection generation.
/// Its existence is independent of retention hold coverage for historical artifacts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubjectClassification {
    pub generation: u64,
    pub graph: DataSubjectGraph,
}

fn subject_digest(subject: &DataSubjectRef) -> Result<[u8; 32], StoreError> {
    let encoded = postcard::to_allocvec(subject)
        .map_err(|_| StoreError::permanent("invalid subject identity"))?;
    Ok(*blake3::hash(&encoded).as_bytes())
}

impl SqlxPostgresBackend {
    /// Persists an exact, append-only subject graph and advances its projection generation.
    /// The trusted host classifier supplies all relations, fields and retention classes.
    ///
    /// # Errors
    /// Rejects invalid graphs, stale generations, changed exact replays and storage errors.
    pub async fn publish_subject_classification(
        &self,
        tenant: TenantId,
        classification: &SubjectClassification,
    ) -> Result<(), StoreError> {
        classification
            .graph
            .verify()
            .map_err(|_| StoreError::permanent("invalid subject classification"))?;
        let generation = to_i64(classification.generation, "classification generation")?;
        if generation <= 0 {
            return Err(StoreError::permanent("invalid classification generation"));
        }
        let subject = subject_digest(&classification.graph.subject)?;
        let graph = postcard::to_allocvec(&classification.graph)
            .map_err(|_| StoreError::permanent("classification encoding failed"))?;
        if graph.len() > 16 * 1024 * 1024 {
            return Err(StoreError::permanent(
                "classification exceeds resource bound",
            ));
        }
        let hash = blake3::hash(&graph);
        let mut tx = self.pool().begin().await.map_err(postgres_error)?;
        sqlx::query("INSERT INTO aequora_subject_classification_heads VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING").bind(tenant.as_uuid()).bind(subject.as_slice()).bind(generation).bind(hash.as_bytes().as_slice()).execute(&mut *tx).await.map_err(postgres_error)?;
        let (current,current_digest):(i64,Vec<u8>)=sqlx::query_as("SELECT generation,graph_digest FROM aequora_subject_classification_heads WHERE tenant_id=$1 AND subject_digest=$2 FOR UPDATE")
            .bind(tenant.as_uuid()).bind(subject.as_slice()).fetch_one(&mut *tx).await.map_err(postgres_error)?;
        if current > generation
            || (current == generation && current_digest.as_slice() != hash.as_bytes())
        {
            return Err(StoreError::permanent("classification generation regressed"));
        }
        let previous:Option<(Vec<u8>,Vec<u8>)>=sqlx::query_as("SELECT graph,graph_digest FROM aequora_subject_classifications WHERE tenant_id=$1 AND subject_digest=$2 AND generation=$3")
            .bind(tenant.as_uuid()).bind(subject.as_slice()).bind(generation).fetch_optional(&mut *tx).await.map_err(postgres_error)?;
        if let Some((existing, digest)) = previous {
            if graph != existing || digest.as_slice() != hash.as_bytes() {
                return Err(StoreError::permanent("classification replay changed"));
            }
        } else {
            sqlx::query("INSERT INTO aequora_subject_classifications VALUES($1,$2,$3,$4,$5)")
                .bind(tenant.as_uuid())
                .bind(subject.as_slice())
                .bind(generation)
                .bind(graph)
                .bind(hash.as_bytes().as_slice())
                .execute(&mut *tx)
                .await
                .map_err(postgres_error)?;
        }
        sqlx::query("UPDATE aequora_subject_classification_heads SET generation=$3,graph_digest=$4 WHERE tenant_id=$1 AND subject_digest=$2")
            .bind(tenant.as_uuid()).bind(subject.as_slice()).bind(generation).bind(hash.as_bytes().as_slice()).execute(&mut *tx).await.map_err(postgres_error)?;
        tx.commit().await.map_err(postgres_error)?;
        Ok(())
    }

    /// Reads the latest exact graph after digest and subject validation.
    ///
    /// # Errors
    /// Rejects corrupted or inconsistent classification evidence.
    pub async fn subject_classification(
        &self,
        tenant: TenantId,
        subject: &DataSubjectRef,
    ) -> Result<Option<SubjectClassification>, StoreError> {
        let digest = subject_digest(subject)?;
        let row:Option<ClassificationRow>=sqlx::query_as("SELECT h.generation,h.graph_digest,c.graph,c.graph_digest FROM aequora_subject_classification_heads h
            LEFT JOIN aequora_subject_classifications c USING(tenant_id,subject_digest,generation) WHERE h.tenant_id=$1 AND h.subject_digest=$2")
            .bind(tenant.as_uuid()).bind(digest.as_slice()).fetch_optional(self.pool()).await.map_err(postgres_error)?;
        let Some((generation, expected, bytes, hash)) = row else {
            return Ok(None);
        };
        let bytes = bytes.ok_or_else(|| StoreError::permanent("classification graph missing"))?;
        let hash = hash.ok_or_else(|| StoreError::permanent("classification digest missing"))?;
        let graph: DataSubjectGraph = postcard::from_bytes(&bytes)
            .map_err(|_| StoreError::permanent("invalid stored classification"))?;
        if &graph.subject != subject
            || expected != hash
            || hash.as_slice() != blake3::hash(&bytes).as_bytes()
            || graph.verify().is_err()
        {
            return Err(StoreError::permanent("classification evidence mismatch"));
        }
        Ok(Some(SubjectClassification {
            generation: u64::try_from(generation)
                .map_err(|_| StoreError::permanent("invalid classification generation"))?,
            graph,
        }))
    }
}
