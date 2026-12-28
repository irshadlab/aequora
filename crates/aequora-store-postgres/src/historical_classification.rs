//! Explicit complete subject coverage for immutable historical artifacts.
use crate::{
    SqlxPostgresBackend,
    admin_store::{lock_tenant, snapshot_root},
    postgres_error, to_i64,
};
use aequora_authority::governance::{DataSubjectGraph, DataSubjectRef, HoldSelector};
use aequora_store::StoreError;
use aequora_types::{EventId, Sequence, SnapshotId, SyncScopeId, TenantId};
use sqlx::{Postgres, Row, Transaction};

pub(crate) const MIGRATION_0071: &str = r"
CREATE FUNCTION aequora_subject_coverage_digest(subjects bytea[]) RETURNS bytea
LANGUAGE SQL IMMUTABLE STRICT AS $$
 SELECT sha256(convert_to(COALESCE(string_agg(encode(item,'hex'),',' ORDER BY ord),''),'UTF8'))
 FROM unnest(subjects) WITH ORDINALITY AS items(item,ord)
$$;
CREATE TABLE aequora_journal_subject_coverage(
 tenant_id uuid NOT NULL,scope_id uuid NOT NULL,sequence bigint NOT NULL CHECK(sequence>0),
 event_id uuid NOT NULL,payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
 subjects bytea[] NOT NULL CHECK(cardinality(subjects)<=4096 AND array_position(subjects,NULL) IS NULL),
 subjects_digest bytea NOT NULL CHECK(octet_length(subjects_digest)=32),
 PRIMARY KEY(tenant_id,scope_id,sequence)
);
CREATE TABLE aequora_snapshot_subject_coverage(
 tenant_id uuid NOT NULL,snapshot_id uuid NOT NULL,
 publication_root bytea NOT NULL CHECK(octet_length(publication_root)=32),
 subjects bytea[] NOT NULL CHECK(cardinality(subjects)<=4096 AND array_position(subjects,NULL) IS NULL),
 subjects_digest bytea NOT NULL CHECK(octet_length(subjects_digest)=32),
 PRIMARY KEY(tenant_id,snapshot_id)
);
";

/// Database admission constraints from a host-verified historical mapping approval.
/// This is not a signature. The application checks the reviewed input independently.
#[derive(Clone, Copy, Debug)]
pub struct CoverageAdmission {
    /// Writer identity and fence which must remain valid until coverage commits.
    pub writer: aequora_authority::AuthorityCommitContext,
    /// Inclusive start of the approved interval.
    pub issued_ms: u64,
    /// Exclusive end of the approved interval.
    pub until_ms: u64,
}

impl CoverageAdmission {
    async fn check_time(self, tx: &mut Transaction<'_, Postgres>) -> Result<(), StoreError> {
        let accepted: bool = sqlx::query_scalar(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
                BETWEEN $1::bigint AND ($2::bigint - 1)",
        )
        .bind(to_i64(self.issued_ms, "coverage approval start")?)
        .bind(to_i64(self.until_ms, "coverage approval expiry")?)
        .fetch_one(&mut **tx)
        .await
        .map_err(postgres_error)?;
        if !accepted {
            return Err(StoreError::permanent(
                "historical coverage approval inactive",
            ));
        }
        Ok(())
    }
}

async fn start_publication(
    backend: &SqlxPostgresBackend,
    admission: Option<CoverageAdmission>,
) -> Result<Transaction<'_, Postgres>, StoreError> {
    let mut tx = backend.pool().begin().await.map_err(postgres_error)?;
    if let Some(policy) = admission {
        crate::lock_authority_for_write(&mut tx, policy.writer).await?;
        policy.check_time(&mut tx).await?;
    }
    Ok(tx)
}

async fn finish_publication(
    mut tx: Transaction<'_, Postgres>,
    admission: Option<CoverageAdmission>,
) -> Result<(), StoreError> {
    if let Some(policy) = admission {
        // The tenant and source locks can wait past the original approval.
        policy.check_time(&mut tx).await?;
    }
    tx.commit().await.map_err(postgres_error)
}

/// Exact immutable journal artifact the trusted classifier inspected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalClassificationBoundary {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub sequence: Sequence,
    pub event: EventId,
    pub payload_sha256: [u8; 32],
}

/// Exact event identity and typed metadata used by application classification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoricalJournalEvent {
    pub boundary: JournalClassificationBoundary,
    pub operation_id: aequora_types::OperationId,
    pub entity: aequora_types::EntityRef,
    pub version: aequora_types::EntityVersion,
    pub change_kind: aequora_protocol::ChangeKind,
}

/// Application-owned classifier of the exact retained canonical event payload.
pub trait HistoricalJournalClassifier: Send + Sync {
    /// Returns the complete subject set, or refuses evidence it cannot classify.
    ///
    /// # Errors
    /// Returns an error if the application cannot establish complete coverage.
    fn classify(
        &self,
        boundary: JournalClassificationBoundary,
        payload: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError>;

    /// Classifies an event with its verified typed source metadata. Existing
    /// payload-only classifiers continue to receive the same boundary.
    ///
    /// # Errors
    /// Rejects unsupported or incomplete application evidence.
    fn classify_event(
        &self,
        event: HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        self.classify(event.boundary, payload)
    }
}

/// Exact published snapshot root the trusted classifier inspected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotClassificationBoundary {
    pub tenant: TenantId,
    pub snapshot: SnapshotId,
    pub publication_root: [u8; 32],
}

/// Application-owned classifier of the exact canonical snapshot entity.
pub trait HistoricalSnapshotClassifier: Send + Sync {
    /// Returns the complete subject set of a single snapshot entity, including tombstones.
    ///
    /// # Errors
    /// Rejects evidence the application cannot classify completely.
    fn classify(
        &self,
        boundary: SnapshotClassificationBoundary,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError>;

    /// Classifies a snapshot entity within the verified source scope.
    ///
    /// # Errors
    /// Rejects unsupported or incomplete application evidence.
    fn classify_in_scope(
        &self,
        boundary: SnapshotClassificationBoundary,
        _scope: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        self.classify(boundary, entity)
    }
}

/// Exact application routing key. No wildcard classification is inferred.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct HistoricalClassificationRoute {
    pub tenant: TenantId,
    pub scope: SyncScopeId,
    pub entity_type: aequora_types::EntityType,
}

/// Application handlers own the interpretation of canonical entity data.
pub trait HistoricalEntityClassifier: Send + Sync {
    /// # Errors
    /// Rejects any journal event with incomplete application classification.
    fn journal(
        &self,
        event: HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError>;
    /// # Errors
    /// Rejects any snapshot entity with incomplete application classification.
    fn snapshot(
        &self,
        boundary: SnapshotClassificationBoundary,
        scope: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError>;
}

/// Owned registration shared between retained journal and snapshot workers.
#[derive(Default)]
pub struct HistoricalClassificationRouter {
    handlers: std::collections::BTreeMap<
        HistoricalClassificationRoute,
        std::sync::Arc<dyn HistoricalEntityClassifier>,
    >,
}

impl HistoricalClassificationRouter {
    /// # Errors
    /// Rejects duplicate or invalid route registration.
    pub fn register(
        &mut self,
        route: HistoricalClassificationRoute,
        handler: std::sync::Arc<dyn HistoricalEntityClassifier>,
    ) -> Result<(), StoreError> {
        if route.tenant.as_uuid().is_nil()
            || route.scope.as_uuid().is_nil()
            || self.handlers.contains_key(&route)
        {
            return Err(StoreError::permanent(
                "invalid or duplicate historical classification route",
            ));
        }
        self.handlers.insert(route, handler);
        Ok(())
    }
}
impl HistoricalJournalClassifier for HistoricalClassificationRouter {
    fn classify(
        &self,
        _: JournalClassificationBoundary,
        _: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        Err(StoreError::permanent(
            "typed historical journal metadata required",
        ))
    }
    fn classify_event(
        &self,
        event: HistoricalJournalEvent,
        payload: &[u8],
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        let route = HistoricalClassificationRoute {
            tenant: event.boundary.tenant,
            scope: event.boundary.scope,
            entity_type: event.entity.entity_type,
        };
        self.handlers
            .get(&route)
            .ok_or_else(|| StoreError::permanent("unregistered historical journal route"))?
            .journal(event, payload)
    }
}
impl HistoricalSnapshotClassifier for HistoricalClassificationRouter {
    fn classify(
        &self,
        _: SnapshotClassificationBoundary,
        _: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        Err(StoreError::permanent(
            "verified historical snapshot scope required",
        ))
    }
    fn classify_in_scope(
        &self,
        boundary: SnapshotClassificationBoundary,
        scope: SyncScopeId,
        entity: &aequora_protocol::SnapshotEntity,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        let route = HistoricalClassificationRoute {
            tenant: boundary.tenant,
            scope,
            entity_type: entity.entity.entity_type,
        };
        self.handlers
            .get(&route)
            .ok_or_else(|| StoreError::permanent("unregistered historical snapshot route"))?
            .snapshot(boundary, scope, entity)
    }
}

/// A bounded scan advances by the last source artifact inspected, including covered artifacts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClassificationScan<T, Cursor> {
    pub uncovered: Vec<T>,
    pub last_scanned: Option<Cursor>,
}

/// A published historical snapshot may predate durable publication roots.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UncoveredSnapshot {
    pub snapshot: SnapshotId,
    pub publication_root: Option<[u8; 32]>,
}

/// Independent page and per-snapshot resource bounds for historical coverage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SnapshotClassificationPageLimits {
    pub max_snapshots: u16,
    pub max_entities: u32,
    pub max_payload_bytes: u64,
}

pub(crate) fn selectors(subjects: &[DataSubjectRef]) -> Result<Vec<Vec<u8>>, StoreError> {
    if subjects.len() > 4096 {
        return Err(StoreError::permanent("subject coverage exceeds bound"));
    }
    let mut result = Vec::with_capacity(subjects.len());
    for subject in subjects {
        DataSubjectGraph {
            subject: subject.clone(),
            nodes: Vec::new(),
        }
        .verify()
        .map_err(|_| StoreError::permanent("invalid coverage subject"))?;
        result.push(
            postcard::to_allocvec(&HoldSelector::Subject(subject.clone()))
                .map_err(|_| StoreError::permanent("invalid subject selector encoding"))?,
        );
    }
    result.sort_unstable();
    result.dedup();
    Ok(result)
}

pub(crate) async fn advance_revision(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    revision: i64,
) -> Result<(), StoreError> {
    let next = revision
        .checked_add(1)
        .ok_or_else(|| StoreError::permanent("governance revision exhausted"))?;
    sqlx::query("UPDATE aequora_governance_tenant_fences SET revision=$2 WHERE tenant_id=$1")
        .bind(tenant.as_uuid())
        .bind(next)
        .execute(&mut **tx)
        .await
        .map_err(postgres_error)?;
    Ok(())
}

impl SqlxPostgresBackend {
    /// Locates uncovered retained journal artifacts in one scope, inspecting at most `limit`
    /// source events. A cursor is only a scan position and never advances a consumer cursor.
    ///
    /// # Errors
    /// Rejects invalid scan limits and corrupt source identifiers or digests.
    pub async fn scan_journal_classification_gaps(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        after: Sequence,
        limit: u16,
    ) -> Result<ClassificationScan<JournalClassificationBoundary, Sequence>, StoreError> {
        if limit == 0 || limit > 512 {
            return Err(StoreError::permanent("invalid classification scan limit"));
        }
        let rows: Vec<(i64, uuid::Uuid, Vec<u8>, bool)> = sqlx::query_as("SELECT e.sequence,e.event_id,sha256(e.payload),EXISTS(SELECT 1 FROM aequora_journal_subject_coverage c WHERE c.tenant_id=e.tenant_id AND c.scope_id=e.scope_id AND c.sequence=e.sequence AND c.event_id=e.event_id AND c.payload_sha256=sha256(e.payload) AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects)) FROM aequora_sync_events e WHERE e.tenant_id=$1 AND e.scope_id=$2 AND e.sequence>$3 ORDER BY e.sequence LIMIT $4")
            .bind(tenant.as_uuid()).bind(scope.as_uuid()).bind(to_i64(after.0,"classification cursor")?).bind(i64::from(limit)).fetch_all(self.pool()).await.map_err(postgres_error)?;
        let mut result = ClassificationScan {
            uncovered: Vec::new(),
            last_scanned: None,
        };
        for (sequence, event, digest, covered) in rows {
            let sequence = Sequence(
                u64::try_from(sequence)
                    .map_err(|_| StoreError::permanent("invalid classification sequence"))?,
            );
            result.last_scanned = Some(sequence);
            if !covered {
                result.uncovered.push(JournalClassificationBoundary {
                    tenant,
                    scope,
                    sequence,
                    event: EventId::from_uuid(event),
                    payload_sha256: digest
                        .try_into()
                        .map_err(|_| StoreError::permanent("invalid journal payload digest"))?,
                });
            }
        }
        Ok(result)
    }

    /// Locates published snapshots lacking complete matching classification evidence. Missing
    /// publication roots are surfaced explicitly; classification cannot certify their content.
    ///
    /// # Errors
    /// Rejects invalid bounds and corrupt source roots.
    pub async fn scan_snapshot_classification_gaps(
        &self,
        tenant: TenantId,
        after: Option<SnapshotId>,
        limit: u16,
    ) -> Result<ClassificationScan<UncoveredSnapshot, SnapshotId>, StoreError> {
        self.scan_snapshot_classification_gaps_filtered(tenant, None, after, limit)
            .await
    }

    /// Scans only one explicitly registered scope, preserving independent scan positions.
    /// # Errors
    /// Rejects invalid identities, bounds or source roots.
    pub async fn scan_snapshot_classification_gaps_in_scope(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        after: Option<SnapshotId>,
        limit: u16,
    ) -> Result<ClassificationScan<UncoveredSnapshot, SnapshotId>, StoreError> {
        if tenant.as_uuid().is_nil() || scope.as_uuid().is_nil() {
            return Err(StoreError::permanent("invalid classification scope"));
        }
        self.scan_snapshot_classification_gaps_filtered(tenant, Some(scope), after, limit)
            .await
    }

    async fn scan_snapshot_classification_gaps_filtered(
        &self,
        tenant: TenantId,
        scope: Option<SyncScopeId>,
        after: Option<SnapshotId>,
        limit: u16,
    ) -> Result<ClassificationScan<UncoveredSnapshot, SnapshotId>, StoreError> {
        if limit == 0 || limit > 128 {
            return Err(StoreError::permanent("invalid classification scan limit"));
        }
        let rows: Vec<(uuid::Uuid, Option<Vec<u8>>, bool)> = sqlx::query_as("SELECT s.snapshot_id,r.root,EXISTS(SELECT 1 FROM aequora_snapshot_subject_coverage c WHERE c.tenant_id=s.tenant_id AND c.snapshot_id=s.snapshot_id AND c.publication_root=r.root AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects)) FROM aequora_snapshots s LEFT JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id) WHERE s.tenant_id=$1 AND s.publication_status='published' AND ($2::uuid IS NULL OR s.snapshot_id>$2) AND ($4::uuid IS NULL OR s.scope_id=$4) ORDER BY s.snapshot_id LIMIT $3")
            .bind(tenant.as_uuid()).bind(after.map(SnapshotId::as_uuid)).bind(i64::from(limit)).bind(scope.map(SyncScopeId::as_uuid)).fetch_all(self.pool()).await.map_err(postgres_error)?;
        let mut result = ClassificationScan {
            uncovered: Vec::new(),
            last_scanned: None,
        };
        for (id, root, covered) in rows {
            let snapshot = SnapshotId::from_uuid(id);
            result.last_scanned = Some(snapshot);
            if !covered {
                result.uncovered.push(UncoveredSnapshot {
                    snapshot,
                    publication_root: root
                        .map(|digest| {
                            digest.try_into().map_err(|_| {
                                StoreError::permanent("invalid snapshot publication root")
                            })
                        })
                        .transpose()?,
                });
            }
        }
        Ok(result)
    }

    /// Records a trusted classifier's complete subject set for one retained journal event.
    /// The empty set asserts positively that the entire source artifact contains no subject.
    /// No classification is inferred. Exact replay is accepted; changed evidence is rejected.
    ///
    /// # Errors
    /// Rejects missing, changed or conflicting historical evidence and invalid selectors.
    pub async fn publish_journal_subject_coverage(
        &self,
        boundary: JournalClassificationBoundary,
        subjects: &[DataSubjectRef],
    ) -> Result<(), StoreError> {
        self.publish_journal_coverage(boundary, None, subjects, None)
            .await
    }

    async fn publish_journal_coverage(
        &self,
        boundary: JournalClassificationBoundary,
        event: Option<HistoricalJournalEvent>,
        subjects: &[DataSubjectRef],
        admission: Option<CoverageAdmission>,
    ) -> Result<(), StoreError> {
        let subjects = selectors(subjects)?;
        let mut tx = start_publication(self, admission).await?;
        let revision = lock_tenant(&mut tx, boundary.tenant)
            .await
            .map_err(postgres_error)?;
        let seq = to_i64(boundary.sequence.0, "coverage sequence")?;
        let present:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=$3 AND event_id=$4 AND sha256(payload)=$5)")
            .bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(seq).bind(boundary.event.as_uuid()).bind(boundary.payload_sha256.as_slice()).fetch_one(&mut *tx).await.map_err(postgres_error)?;
        if !present {
            return Err(StoreError::permanent(
                "journal coverage source boundary mismatch",
            ));
        }
        if let Some(event) = event {
            let exact: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=$3 AND event_id=$4 AND operation_id=$5 AND entity_type=$6 AND entity_id=$7 AND entity_version=$8 AND change_kind=$9)")
                .bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(seq).bind(boundary.event.as_uuid())
                .bind(event.operation_id.as_uuid()).bind(i32::from(event.entity.entity_type.get())).bind(event.entity.entity_id.as_uuid())
                .bind(to_i64(event.version.get(),"classification entity version")?).bind(crate::change_kind_code(event.change_kind))
                .fetch_one(&mut *tx).await.map_err(postgres_error)?;
            if !exact {
                return Err(StoreError::permanent(
                    "journal classification metadata changed",
                ));
            }
        }
        let inserted=sqlx::query("INSERT INTO aequora_journal_subject_coverage VALUES($1,$2,$3,$4,$5,$6,aequora_subject_coverage_digest($6)) ON CONFLICT DO NOTHING")
            .bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(seq).bind(boundary.event.as_uuid()).bind(boundary.payload_sha256.as_slice()).bind(&subjects).execute(&mut *tx).await.map_err(postgres_error)?;
        if inserted.rows_affected() == 1 {
            advance_revision(&mut tx, boundary.tenant, revision).await?;
        } else {
            let exact:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_journal_subject_coverage WHERE tenant_id=$1 AND scope_id=$2 AND sequence=$3 AND event_id=$4 AND payload_sha256=$5 AND subjects=$6 AND subjects_digest=aequora_subject_coverage_digest(subjects))")
                .bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid()).bind(seq).bind(boundary.event.as_uuid()).bind(boundary.payload_sha256.as_slice()).bind(&subjects).fetch_one(&mut *tx).await.map_err(postgres_error)?;
            if !exact {
                return Err(StoreError::permanent(
                    "immutable journal coverage conflicts",
                ));
            }
        }
        finish_publication(tx, admission).await
    }

    /// Reads and classifies one bounded retained event, then rechecks its source identity
    /// in the existing governance publication transaction.
    ///
    /// # Errors
    /// Rejects oversized, missing or changed source evidence and classifier failures.
    pub async fn classify_retained_journal_event(
        &self,
        boundary: JournalClassificationBoundary,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<(), StoreError> {
        self.classify_retained_journal_event_inner(None, boundary, max_payload_bytes, classifier)
            .await
    }

    /// Publishes the exact reviewed journal under the writer fence and database clock.
    ///
    /// # Errors
    /// Rejects a changed source, incomplete coverage, stale writer or inactive approval.
    pub async fn classify_retained_journal_event_under_approval(
        &self,
        admission: CoverageAdmission,
        boundary: JournalClassificationBoundary,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<(), StoreError> {
        self.classify_retained_journal_event_inner(
            Some(admission),
            boundary,
            max_payload_bytes,
            classifier,
        )
        .await
    }

    async fn classify_retained_journal_event_inner(
        &self,
        admission: Option<CoverageAdmission>,
        boundary: JournalClassificationBoundary,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<(), StoreError> {
        let (event, subjects) = self
            .evaluate_journal_event(boundary, max_payload_bytes, classifier)
            .await?;
        self.publish_journal_coverage(boundary, Some(event), &subjects, admission)
            .await
    }

    /// Evaluates an exact journal gap without publishing evidence or moving a cursor.
    /// # Errors
    /// Rejects changed, unsupported, or incomplete sources.
    pub async fn preview_journal_subjects(
        &self,
        boundary: JournalClassificationBoundary,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<usize, StoreError> {
        let (_, subjects) = self
            .evaluate_journal_event(boundary, max_payload_bytes, classifier)
            .await?;
        Ok(selectors(&subjects)?.len())
    }

    async fn evaluate_journal_event(
        &self,
        boundary: JournalClassificationBoundary,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<(HistoricalJournalEvent, Vec<DataSubjectRef>), StoreError> {
        if max_payload_bytes == 0 {
            return Err(StoreError::permanent(
                "invalid historical classification byte bound",
            ));
        }
        let row = sqlx::query("SELECT payload,operation_id,entity_type,entity_id,entity_version,change_kind FROM aequora_sync_events WHERE tenant_id=$1 AND scope_id=$2 AND sequence=$3 AND event_id=$4 AND sha256(payload)=$5 AND octet_length(payload)<=$6")
            .bind(boundary.tenant.as_uuid()).bind(boundary.scope.as_uuid())
            .bind(to_i64(boundary.sequence.0,"classification sequence")?)
            .bind(boundary.event.as_uuid()).bind(boundary.payload_sha256.as_slice())
            .bind(i64::from(max_payload_bytes)).fetch_optional(self.pool()).await.map_err(postgres_error)?
            .ok_or_else(||StoreError::permanent("journal classification source unavailable or oversized"))?;
        let payload: Vec<u8> = row.try_get("payload").map_err(postgres_error)?;
        let event = HistoricalJournalEvent {
            boundary,
            operation_id: aequora_types::OperationId::from_uuid(
                row.try_get("operation_id").map_err(postgres_error)?,
            ),
            entity: aequora_types::EntityRef {
                entity_type: crate::entity_type(
                    row.try_get("entity_type").map_err(postgres_error)?,
                )?,
                entity_id: aequora_types::EntityId::from_uuid(
                    row.try_get("entity_id").map_err(postgres_error)?,
                ),
            },
            version: crate::entity_version(row.try_get("entity_version").map_err(postgres_error)?)?,
            change_kind: crate::change_kind(row.try_get("change_kind").map_err(postgres_error)?)?,
        };
        let subjects = classifier.classify_event(event, &payload)?;
        Ok((event, subjects))
    }

    /// Processes a bounded page of retained classification gaps. The returned scan
    /// position may be persisted by a host only after every uncovered event is classified.
    /// A failed pass can be replayed from the previous position without changing any
    /// consumer checkpoint.
    ///
    /// # Errors
    /// Rejects invalid limits, unavailable source evidence and incomplete classifications.
    pub async fn classify_retained_journal_page(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        after: Sequence,
        limit: u16,
        max_payload_bytes: u32,
        classifier: &dyn HistoricalJournalClassifier,
    ) -> Result<Option<Sequence>, StoreError> {
        if max_payload_bytes == 0 {
            return Err(StoreError::permanent(
                "invalid classification page byte bound",
            ));
        }
        let scan = self
            .scan_journal_classification_gaps(tenant, scope, after, limit)
            .await?;
        for boundary in scan.uncovered {
            self.classify_retained_journal_event(boundary, max_payload_bytes, classifier)
                .await?;
        }
        Ok(scan.last_scanned)
    }

    /// Processes one bounded page of published snapshot classification gaps.
    /// The caller persists the scan position only after the entire page succeeds;
    /// earlier exact coverage writes survive a retry without moving a sync cursor.
    /// # Errors
    /// Rejects unverified publication roots, unavailable data or incomplete classifications.
    pub async fn classify_retained_snapshot_page(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        after: Option<SnapshotId>,
        limits: SnapshotClassificationPageLimits,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<Option<SnapshotId>, StoreError> {
        if limits.max_entities == 0 || limits.max_payload_bytes == 0 {
            return Err(StoreError::permanent(
                "invalid snapshot classification bounds",
            ));
        }
        let scan = self
            .scan_snapshot_classification_gaps_in_scope(tenant, scope, after, limits.max_snapshots)
            .await?;
        for gap in scan.uncovered {
            let publication_root = gap.publication_root.ok_or_else(|| {
                StoreError::permanent("snapshot classification publication root unavailable")
            })?;
            self.classify_retained_snapshot(
                SnapshotClassificationBoundary {
                    tenant,
                    snapshot: gap.snapshot,
                    publication_root,
                },
                limits.max_entities,
                limits.max_payload_bytes,
                classifier,
            )
            .await?;
        }
        Ok(scan.last_scanned)
    }

    /// Classifies a complete, bounded published snapshot under a consistent
    /// source view and revalidates its exact publication root before recording
    /// coverage. Partial entity classification never publishes coverage.
    ///
    /// # Errors
    /// Rejects invalid bounds, oversized or unavailable snapshots, changed roots
    /// and incomplete or excessive subject classifications.
    pub async fn classify_retained_snapshot(
        &self,
        boundary: SnapshotClassificationBoundary,
        max_entities: u32,
        max_payload_bytes: u64,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<(), StoreError> {
        self.classify_retained_snapshot_inner(
            None,
            boundary,
            max_entities,
            max_payload_bytes,
            classifier,
        )
        .await
    }

    /// Publishes the exact reviewed snapshot under the writer fence and database clock.
    ///
    /// # Errors
    /// Rejects a changed source, incomplete coverage, stale writer or inactive approval.
    pub async fn classify_retained_snapshot_under_approval(
        &self,
        admission: CoverageAdmission,
        boundary: SnapshotClassificationBoundary,
        max_entities: u32,
        max_payload_bytes: u64,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<(), StoreError> {
        self.classify_retained_snapshot_inner(
            Some(admission),
            boundary,
            max_entities,
            max_payload_bytes,
            classifier,
        )
        .await
    }

    async fn classify_retained_snapshot_inner(
        &self,
        admission: Option<CoverageAdmission>,
        boundary: SnapshotClassificationBoundary,
        max_entities: u32,
        max_payload_bytes: u64,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<(), StoreError> {
        let subjects = self
            .evaluate_snapshot_subjects(boundary, max_entities, max_payload_bytes, classifier)
            .await?;
        self.publish_snapshot_coverage(boundary, &subjects, admission)
            .await
    }

    /// Evaluates a complete root-bound snapshot without publishing any evidence.
    /// # Errors
    /// Refuses unverifiable roots, resource limit violations and incomplete coverage.
    pub async fn preview_snapshot_subjects(
        &self,
        boundary: SnapshotClassificationBoundary,
        max_entities: u32,
        max_payload_bytes: u64,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<usize, StoreError> {
        let subjects = self
            .evaluate_snapshot_subjects(boundary, max_entities, max_payload_bytes, classifier)
            .await?;
        Ok(selectors(&subjects)?.len())
    }

    async fn evaluate_snapshot_subjects(
        &self,
        boundary: SnapshotClassificationBoundary,
        max_entities: u32,
        max_payload_bytes: u64,
        classifier: &dyn HistoricalSnapshotClassifier,
    ) -> Result<Vec<DataSubjectRef>, StoreError> {
        if max_entities == 0 || max_payload_bytes == 0 {
            return Err(StoreError::permanent(
                "invalid snapshot classification bounds",
            ));
        }
        let mut tx = self.pool().begin().await.map_err(postgres_error)?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await
            .map_err(postgres_error)?;
        let scope: Option<uuid::Uuid> = sqlx::query_scalar("SELECT s.scope_id FROM aequora_snapshots s JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id) WHERE s.tenant_id=$1 AND s.snapshot_id=$2 AND s.publication_status='published' AND r.root=$3 FOR SHARE OF s")
            .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(boundary.publication_root.as_slice()).fetch_optional(&mut *tx).await.map_err(postgres_error)?;
        let scope =
            SyncScopeId::from_uuid(scope.ok_or_else(|| {
                StoreError::permanent("snapshot classification source unavailable")
            })?);
        let (count, bytes): (i64,i64) = sqlx::query_as("SELECT count(*),COALESCE(sum(payload_bytes),0)::bigint FROM (SELECT octet_length(payload) AS payload_bytes FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2 ORDER BY entity_order LIMIT $3) bounded")
            .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(i64::from(max_entities)+1).fetch_one(&mut *tx).await.map_err(postgres_error)?;
        if count > i64::from(max_entities)
            || u64::try_from(bytes)
                .map_err(|_| StoreError::permanent("invalid snapshot byte count"))?
                > max_payload_bytes
        {
            return Err(StoreError::permanent(
                "snapshot classification exceeds configured bounds",
            ));
        }
        if snapshot_root(&mut tx, boundary.tenant, boundary.snapshot).await?
            != boundary.publication_root
        {
            return Err(StoreError::permanent(
                "snapshot classification source root mismatch",
            ));
        }
        let mut offset = 0_i64;
        let mut subjects = std::collections::BTreeSet::new();
        while offset < count {
            let rows = sqlx::query("SELECT entity_order,entity_type,entity_id,entity_version,payload,tombstone FROM aequora_snapshot_entities WHERE tenant_id=$1 AND snapshot_id=$2 AND entity_order>=$3 ORDER BY entity_order LIMIT 128")
                .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(offset).fetch_all(&mut *tx).await.map_err(postgres_error)?;
            if rows.is_empty() {
                return Err(StoreError::permanent(
                    "incomplete snapshot classification source",
                ));
            }
            for row in rows {
                if row
                    .try_get::<i64, _>("entity_order")
                    .map_err(postgres_error)?
                    != offset
                {
                    return Err(StoreError::permanent(
                        "incomplete snapshot classification order",
                    ));
                }
                let entity = crate::snapshot_entity_from_row(
                    &row,
                    row.try_get("payload").map_err(postgres_error)?,
                )?;
                let entity_subjects = classifier.classify_in_scope(boundary, scope, &entity)?;
                if entity_subjects.len() > 4096 {
                    return Err(StoreError::permanent(
                        "snapshot subject coverage exceeds bound",
                    ));
                }
                for subject in entity_subjects {
                    DataSubjectGraph {
                        subject: subject.clone(),
                        nodes: Vec::new(),
                    }
                    .verify()
                    .map_err(|_| StoreError::permanent("invalid snapshot subject"))?;
                    subjects.insert(subject);
                    if subjects.len() > 4096 {
                        return Err(StoreError::permanent(
                            "snapshot subject coverage exceeds bound",
                        ));
                    }
                }
                offset += 1;
            }
        }
        tx.commit().await.map_err(postgres_error)?;
        Ok(subjects.into_iter().collect())
    }

    /// Records a trusted complete subject set for one exact published and verified snapshot.
    ///
    /// # Errors
    /// Rejects missing publication evidence, root changes and conflicting coverage.
    pub async fn publish_snapshot_subject_coverage(
        &self,
        boundary: SnapshotClassificationBoundary,
        subjects: &[DataSubjectRef],
    ) -> Result<(), StoreError> {
        self.publish_snapshot_coverage(boundary, subjects, None)
            .await
    }

    async fn publish_snapshot_coverage(
        &self,
        boundary: SnapshotClassificationBoundary,
        subjects: &[DataSubjectRef],
        admission: Option<CoverageAdmission>,
    ) -> Result<(), StoreError> {
        let subjects = selectors(subjects)?;
        let mut tx = start_publication(self, admission).await?;
        let revision = lock_tenant(&mut tx, boundary.tenant)
            .await
            .map_err(postgres_error)?;
        // Same lock order as snapshot expiry: governance fence, then snapshot header.
        let present:Option<i32>=sqlx::query_scalar("SELECT 1 FROM aequora_snapshots s JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id) WHERE s.tenant_id=$1 AND s.snapshot_id=$2 AND s.publication_status='published' AND r.root=$3 FOR SHARE OF s")
            .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(boundary.publication_root.as_slice()).fetch_optional(&mut *tx).await.map_err(postgres_error)?;
        if present.is_none()
            || snapshot_root(&mut tx, boundary.tenant, boundary.snapshot).await?
                != boundary.publication_root
        {
            return Err(StoreError::permanent(
                "snapshot coverage source root mismatch",
            ));
        }
        let inserted=sqlx::query("INSERT INTO aequora_snapshot_subject_coverage VALUES($1,$2,$3,$4,aequora_subject_coverage_digest($4)) ON CONFLICT DO NOTHING")
            .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(boundary.publication_root.as_slice()).bind(&subjects).execute(&mut *tx).await.map_err(postgres_error)?;
        if inserted.rows_affected() == 1 {
            advance_revision(&mut tx, boundary.tenant, revision).await?;
        } else {
            let exact:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_snapshot_subject_coverage WHERE tenant_id=$1 AND snapshot_id=$2 AND publication_root=$3 AND subjects=$4 AND subjects_digest=aequora_subject_coverage_digest(subjects))")
                .bind(boundary.tenant.as_uuid()).bind(boundary.snapshot.as_uuid()).bind(boundary.publication_root.as_slice()).bind(&subjects).fetch_one(&mut *tx).await.map_err(postgres_error)?;
            if !exact {
                return Err(StoreError::permanent(
                    "immutable snapshot coverage conflicts",
                ));
            }
        }
        finish_publication(tx, admission).await
    }
}
