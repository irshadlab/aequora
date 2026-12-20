//! Tenant, entity and time-range legal holds with exact administrative receipts.

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};
use aequora_authority::{
    admin::{AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot},
    governance::{DataSubjectRef, HoldSelector, LegalHoldId},
};
use aequora_store::StoreError;
use aequora_types::{EntityId, EntityRef, EntityType, SnapshotId, SyncScopeId, TenantId};
use sqlx::{Postgres, Transaction, types::Uuid};

pub(crate) const MIGRATION_0060: &str = r"
CREATE TABLE aequora_governance_tenant_fences (
    tenant_id uuid PRIMARY KEY,
    revision bigint NOT NULL CHECK (revision > 0)
);
CREATE TABLE aequora_admin_legal_holds (
    tenant_id uuid NOT NULL,
    hold_id uuid NOT NULL,
    create_operation uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations,
    created_at_ms bigint NOT NULL CHECK (created_at_ms >= 0),
    created_by text NOT NULL,
    release_operation uuid UNIQUE REFERENCES aequora_admin_operations,
    released_at_ms bigint,
    released_by text,
    PRIMARY KEY (tenant_id,hold_id),
    CHECK ((release_operation IS NULL)=(released_at_ms IS NULL)),
    CHECK ((release_operation IS NULL)=(released_by IS NULL)),
    CHECK (released_at_ms IS NULL OR released_at_ms >= created_at_ms)
);
CREATE INDEX aequora_admin_legal_holds_active ON aequora_admin_legal_holds(tenant_id)
    WHERE release_operation IS NULL;
CREATE TABLE aequora_admin_legal_hold_receipts (
    operation_id uuid PRIMARY KEY REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK (octet_length(action_digest)=32),
    tenant_id uuid NOT NULL,
    hold_id uuid NOT NULL,
    source_revision bigint NOT NULL CHECK (source_revision > 0),
    released boolean NOT NULL,
    FOREIGN KEY (tenant_id,hold_id) REFERENCES aequora_admin_legal_holds(tenant_id,hold_id)
);
";

pub(crate) const MIGRATION_0062: &str = r"
ALTER TABLE aequora_admin_legal_holds
    ADD COLUMN selector_kind text NOT NULL DEFAULT 'tenant',
    ADD COLUMN entity_type integer,
    ADD COLUMN entity_id uuid,
    ADD COLUMN from_ms bigint,
    ADD COLUMN through_ms bigint,
    ADD CONSTRAINT aequora_legal_hold_selector CHECK (
        (selector_kind='tenant' AND entity_type IS NULL AND entity_id IS NULL AND from_ms IS NULL AND through_ms IS NULL)
        OR (selector_kind='entity' AND entity_type IS NOT NULL AND entity_type BETWEEN 1 AND 65535 AND entity_id IS NOT NULL AND from_ms IS NULL AND through_ms IS NULL)
        OR (selector_kind='time' AND entity_type IS NULL AND entity_id IS NULL AND from_ms IS NOT NULL AND from_ms>=0 AND through_ms IS NOT NULL AND through_ms>=from_ms)
    );
ALTER TABLE aequora_sync_events ADD COLUMN received_at_unix_ms bigint CHECK(received_at_unix_ms>=0);
ALTER TABLE aequora_sync_events ALTER COLUMN received_at_unix_ms SET DEFAULT (floor(EXTRACT(EPOCH FROM clock_timestamp())*1000)::bigint);
";

/// Persist distinct selectors; without complete domain classification, retain all
/// potentially affected tenant artifacts until an independently reviewed release.
pub(crate) const MIGRATION_0068: &str = r"
ALTER TABLE aequora_admin_legal_holds ADD COLUMN selector_payload bytea;
ALTER TABLE aequora_admin_legal_holds DROP CONSTRAINT aequora_legal_hold_selector;
ALTER TABLE aequora_admin_legal_holds ADD CONSTRAINT aequora_legal_hold_selector CHECK (
    (selector_payload IS NULL AND (
        (selector_kind='tenant' AND entity_type IS NULL AND entity_id IS NULL AND from_ms IS NULL AND through_ms IS NULL)
        OR (selector_kind='entity' AND entity_type IS NOT NULL AND entity_type BETWEEN 1 AND 65535 AND entity_id IS NOT NULL AND from_ms IS NULL AND through_ms IS NULL)
        OR (selector_kind='time' AND entity_type IS NULL AND entity_id IS NULL AND from_ms IS NOT NULL AND from_ms>=0 AND through_ms IS NOT NULL AND through_ms>=from_ms)))
    OR (selector_kind IN ('subject','class','matter') AND selector_payload IS NOT NULL
        AND octet_length(selector_payload) BETWEEN 1 AND 520 AND entity_type IS NULL AND entity_id IS NULL AND from_ms IS NULL AND through_ms IS NULL)
);
";

pub(super) fn supports(command: &AdminCommand) -> bool {
    matches!(
        command,
        AdminCommand::CreateLegalHold { .. } | AdminCommand::ReleaseLegalHold { .. }
    )
}

pub(crate) async fn lock_tenant(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
) -> Result<i64, sqlx::Error> {
    sqlx::query("INSERT INTO aequora_governance_tenant_fences VALUES($1,1) ON CONFLICT DO NOTHING")
        .bind(tenant.as_uuid())
        .execute(&mut **tx)
        .await?;
    sqlx::query_scalar(
        "SELECT revision FROM aequora_governance_tenant_fences WHERE tenant_id=$1 FOR UPDATE",
    )
    .bind(tenant.as_uuid())
    .fetch_one(&mut **tx)
    .await
}

/// Returns a safe prefix bound when a hold exists. The tenant lock is retained
/// until the destructive transaction commits. The committed head caps the result
/// so a concurrent Tx B cannot insert a newly held event below the computed bound.
pub(crate) async fn journal_hold_limit(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
) -> Result<Option<i64>, StoreError> {
    lock_tenant(tx, tenant)
        .await
        .map_err(crate::postgres_error)?;
    let (active, tenant_wide): (bool, bool) = sqlx::query_as(
        "SELECT COUNT(*)>0,COALESCE(bool_or(selector_kind IN ('tenant','class','matter')),FALSE)
         FROM aequora_admin_legal_holds WHERE tenant_id=$1 AND release_operation IS NULL",
    )
    .bind(tenant.as_uuid())
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::postgres_error)?;
    if !active {
        return Ok(None);
    }
    if tenant_wide {
        return Ok(Some(0));
    }
    let (head,first_held): (i64,Option<i64>) = sqlx::query_as(
        "WITH head AS (SELECT COALESCE((SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$2),0) AS sequence)
         SELECT head.sequence,(SELECT MIN(e.sequence) FROM aequora_sync_events e WHERE e.tenant_id=$1 AND e.scope_id=$2 AND e.sequence<=head.sequence
           AND EXISTS(SELECT 1 FROM aequora_admin_legal_holds h WHERE h.tenant_id=e.tenant_id AND h.release_operation IS NULL AND
             ((h.selector_kind='entity' AND h.entity_type=e.entity_type AND h.entity_id=e.entity_id)
              OR (h.selector_kind='time' AND (e.received_at_unix_ms IS NULL OR e.received_at_unix_ms BETWEEN h.from_ms AND h.through_ms))
              OR (h.selector_kind='subject' AND NOT EXISTS(SELECT 1 FROM aequora_journal_subject_coverage c
                WHERE c.tenant_id=e.tenant_id AND c.scope_id=e.scope_id AND c.sequence=e.sequence AND c.event_id=e.event_id
                  AND c.payload_sha256=sha256(e.payload) AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects) AND NOT(h.selector_payload=ANY(c.subjects)))))))
         FROM head")
        .bind(tenant.as_uuid()).bind(scope.as_uuid()).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    Ok(Some(first_held.map_or(head, |sequence| {
        head.min(sequence.saturating_sub(1))
    })))
}

/// Snapshots containing held entities remain published. Time-range holds conservatively
/// retain all tenant snapshots because snapshot rows lack per-version ingestion provenance.
pub(crate) async fn snapshot_hold_blocks(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    snapshot: SnapshotId,
) -> Result<bool, StoreError> {
    lock_tenant(tx, tenant)
        .await
        .map_err(crate::postgres_error)?;
    let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_legal_holds h WHERE h.tenant_id=$1 AND h.release_operation IS NULL
        AND (h.selector_kind IN ('tenant','time','class','matter')
          OR (h.selector_kind='subject' AND NOT EXISTS(SELECT 1 FROM aequora_snapshot_subject_coverage c
             JOIN aequora_snapshot_publication_roots r USING(tenant_id,snapshot_id)
             WHERE c.tenant_id=h.tenant_id AND c.snapshot_id=$2 AND c.publication_root=r.root AND c.subjects_digest=aequora_subject_coverage_digest(c.subjects) AND NOT(h.selector_payload=ANY(c.subjects))))
          OR EXISTS(SELECT 1 FROM aequora_snapshot_entities e
            WHERE e.tenant_id=h.tenant_id AND e.snapshot_id=$2 AND e.entity_type=h.entity_type AND e.entity_id=h.entity_id)))")
        .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    if blocked {
        return Ok(true);
    }
    // If the decision relied on complete subject coverage, verify the current
    // immutable publication contents before permitting a destructive transition.
    let root:Option<Vec<u8>>=sqlx::query_scalar("SELECT publication_root FROM aequora_snapshot_subject_coverage c WHERE c.tenant_id=$1 AND c.snapshot_id=$2 AND EXISTS(SELECT 1 FROM aequora_admin_legal_holds h WHERE h.tenant_id=c.tenant_id AND h.release_operation IS NULL AND h.selector_kind='subject')")
        .bind(tenant.as_uuid()).bind(snapshot.as_uuid()).fetch_optional(&mut **tx).await.map_err(crate::postgres_error)?;
    match root {
        Some(root) => Ok(root.as_slice() != super::snapshot_root(tx, tenant, snapshot).await?),
        None => Ok(false),
    }
}

/// Returns the governance revision and whether an audit export containing the listed entities
/// is held. Time holds conservatively cover export copies without ingestion provenance.
pub(crate) async fn export_hold_guard(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    entities: &[EntityRef],
) -> Result<(i64, bool), StoreError> {
    let revision = lock_tenant(tx, tenant)
        .await
        .map_err(crate::postgres_error)?;
    let types: Vec<_> = entities
        .iter()
        .map(|entity| i32::from(entity.entity_type.get()))
        .collect();
    let ids: Vec<_> = entities
        .iter()
        .map(|entity| entity.entity_id.as_uuid())
        .collect();
    let blocked=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_legal_holds h WHERE h.tenant_id=$1 AND h.release_operation IS NULL
        AND (h.selector_kind IN ('tenant','time','subject','class','matter') OR EXISTS(SELECT 1 FROM UNNEST($2::integer[],$3::uuid[]) AS e(entity_type,entity_id)
            WHERE e.entity_type=h.entity_type AND e.entity_id=h.entity_id)))")
        .bind(tenant.as_uuid()).bind(types).bind(ids).fetch_one(&mut **tx).await.map_err(crate::postgres_error)?;
    Ok((revision, blocked))
}

#[derive(Clone)]
struct SelectorColumns {
    kind: &'static str,
    entity_type: Option<i32>,
    entity_id: Option<Uuid>,
    from: Option<i64>,
    through: Option<i64>,
    payload: Option<Vec<u8>>,
}

fn selector_columns(selector: &HoldSelector) -> Result<SelectorColumns, AdminError> {
    let mut columns = SelectorColumns {
        kind: "tenant",
        entity_type: None,
        entity_id: None,
        from: None,
        through: None,
        payload: None,
    };
    match selector {
        HoldSelector::Tenant => {}
        HoldSelector::Entity(entity)
            if !entity.entity_id.as_uuid().is_nil() && entity.entity_type.get() > 0 =>
        {
            columns.kind = "entity";
            columns.entity_type = Some(i32::from(entity.entity_type.get()));
            columns.entity_id = Some(entity.entity_id.as_uuid());
        }
        HoldSelector::TimeRange {
            from_unix_ms,
            through_unix_ms,
        } if from_unix_ms <= through_unix_ms => {
            columns.kind = "time";
            columns.from =
                Some(i64::try_from(*from_unix_ms).map_err(|_| AdminError::InvalidTarget)?);
            columns.through =
                Some(i64::try_from(*through_unix_ms).map_err(|_| AdminError::InvalidTarget)?);
        }
        HoldSelector::Subject(subject) => {
            let valid = match subject {
                DataSubjectRef::Principal(actor) => !actor.as_uuid().is_nil(),
                DataSubjectRef::Entity(entity) => !entity.entity_id.as_uuid().is_nil(),
                DataSubjectRef::Pseudonymous(digest) => *digest != [0; 32],
                DataSubjectRef::Custom(value) => !value.trim().is_empty() && value.len() <= 512,
            };
            if !valid {
                return Err(AdminError::InvalidTarget);
            }
            columns.kind = "subject";
        }
        HoldSelector::DataClass(_) => columns.kind = "class",
        HoldSelector::LegalMatter(value) if !value.trim().is_empty() && value.len() <= 512 => {
            columns.kind = "matter";
        }
        _ => return Err(AdminError::InvalidTarget),
    }
    if matches!(columns.kind, "subject" | "class" | "matter") {
        let bytes = postcard::to_allocvec(selector).map_err(|_| AdminError::CanonicalEncoding)?;
        if bytes.len() > 520 {
            return Err(AdminError::InvalidTarget);
        }
        columns.payload = Some(bytes);
    }
    Ok(columns)
}

fn target_for(
    tenant: TenantId,
    hold: LegalHoldId,
    revision: i64,
    selector: &HoldSelector,
) -> Result<AdminTarget, AdminError> {
    let columns = selector_columns(selector)?;
    let (kind, id) = match selector {
        HoldSelector::Tenant => (
            "postgres-tenant-legal-hold",
            format!("{}:{revision}", hold.as_uuid()),
        ),
        HoldSelector::Entity(entity) => (
            "postgres-entity-legal-hold",
            format!(
                "{}:{revision}:{}:{}",
                hold.as_uuid(),
                entity.entity_type.get(),
                entity.entity_id
            ),
        ),
        HoldSelector::TimeRange {
            from_unix_ms,
            through_unix_ms,
        } => (
            "postgres-time-legal-hold",
            format!(
                "{}:{revision}:{from_unix_ms}:{through_unix_ms}",
                hold.as_uuid()
            ),
        ),
        HoldSelector::Subject(DataSubjectRef::Custom(value)) => (
            "postgres-subject-legal-hold",
            format!("{}:{revision}:text:{value}", hold.as_uuid()),
        ),
        HoldSelector::LegalMatter(value) => (
            "postgres-matter-legal-hold",
            format!("{}:{revision}:{value}", hold.as_uuid()),
        ),
        HoldSelector::Subject(_) | HoldSelector::DataClass(_) => (
            if columns.kind == "subject" {
                "postgres-subject-legal-hold"
            } else {
                "postgres-class-legal-hold"
            },
            format!(
                "{}:{revision}:{}",
                hold.as_uuid(),
                hex::encode(columns.payload.ok_or(AdminError::InvalidTarget)?)
            ),
        ),
    };
    let target = AdminTarget {
        kind: kind.into(),
        tenant_id: Some(tenant),
        id,
    };
    target.validate()?;
    Ok(target)
}

fn command_parts(
    command: &AdminCommand,
) -> Result<(TenantId, LegalHoldId, i64, bool, HoldSelector), AdminError> {
    let (target, release) = match command {
        AdminCommand::CreateLegalHold { target } => (target, false),
        AdminCommand::ReleaseLegalHold { target } => (target, true),
        _ => return Err(AdminError::InvalidTarget),
    };
    let tenant = target.tenant_id.ok_or(AdminError::InvalidTarget)?;
    let mut parts = target.id.split(':');
    let mut field = || parts.next().ok_or(AdminError::InvalidTarget);
    let hold =
        LegalHoldId::from_uuid(Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?);
    let revision = field()?
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    let selector = match target.kind.as_str() {
        "postgres-tenant-legal-hold" => HoldSelector::Tenant,
        "postgres-entity-legal-hold" => HoldSelector::Entity(EntityRef {
            entity_type: EntityType::new(field()?.parse().map_err(|_| AdminError::InvalidTarget)?)
                .map_err(|_| AdminError::InvalidTarget)?,
            entity_id: EntityId::from_uuid(
                Uuid::parse_str(field()?).map_err(|_| AdminError::InvalidTarget)?,
            ),
        }),
        "postgres-time-legal-hold" => HoldSelector::TimeRange {
            from_unix_ms: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
            through_unix_ms: field()?.parse().map_err(|_| AdminError::InvalidTarget)?,
        },
        "postgres-matter-legal-hold" => {
            let value = target
                .id
                .splitn(3, ':')
                .nth(2)
                .ok_or(AdminError::InvalidTarget)?;
            HoldSelector::LegalMatter(value.into())
        }
        "postgres-subject-legal-hold"
            if target
                .id
                .splitn(3, ':')
                .nth(2)
                .is_some_and(|value| value.starts_with("text:")) =>
        {
            let value = target
                .id
                .splitn(3, ':')
                .nth(2)
                .and_then(|value| value.strip_prefix("text:"))
                .ok_or(AdminError::InvalidTarget)?;
            HoldSelector::Subject(DataSubjectRef::Custom(value.into()))
        }
        "postgres-subject-legal-hold" | "postgres-class-legal-hold" => {
            let bytes = hex::decode(field()?).map_err(|_| AdminError::InvalidTarget)?;
            if bytes.len() > 520 {
                return Err(AdminError::InvalidTarget);
            }
            postcard::from_bytes(&bytes).map_err(|_| AdminError::InvalidTarget)?
        }
        _ => return Err(AdminError::InvalidTarget),
    };
    if hold.as_uuid().is_nil()
        || revision <= 0
        || target_for(tenant, hold, revision, &selector)? != *target
    {
        return Err(AdminError::InvalidTarget);
    }
    Ok((tenant, hold, revision, release, selector))
}

async fn require_hold_state(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    hold: LegalHoldId,
    release: bool,
    selector: &HoldSelector,
) -> Result<(), AdminError> {
    let columns = selector_columns(selector)?;
    let state:Option<(bool,bool)>=sqlx::query_as("SELECT release_operation IS NOT NULL,
        selector_kind=$3 AND entity_type IS NOT DISTINCT FROM $4 AND entity_id IS NOT DISTINCT FROM $5
        AND from_ms IS NOT DISTINCT FROM $6 AND through_ms IS NOT DISTINCT FROM $7 AND selector_payload IS NOT DISTINCT FROM $8
        FROM aequora_admin_legal_holds WHERE tenant_id=$1 AND hold_id=$2")
        .bind(tenant.as_uuid()).bind(hold.as_uuid()).bind(columns.kind).bind(columns.entity_type).bind(columns.entity_id).bind(columns.from).bind(columns.through).bind(columns.payload)
        .fetch_optional(&mut **tx).await.map_err(db_error)?;
    if (release && state != Some((false, true))) || (!release && state.is_some()) {
        return Err(AdminError::PlanStale);
    }
    Ok(())
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Returns a generation-bound tenant-wide hold creation or release target.
    /// # Errors
    /// Rejects existing/released holds, nonexistent release targets or unavailable storage.
    pub fn legal_hold_target(
        &self,
        tenant: TenantId,
        hold: LegalHoldId,
        release: bool,
    ) -> Result<AdminTarget, AdminError> {
        self.legal_hold_selector_target(tenant, hold, &HoldSelector::Tenant, release)
    }

    /// Loads a reviewed legal-hold target. Unclassified subject, class and matter
    /// selectors conservatively retain all potentially affected tenant artifacts.
    /// # Errors
    /// Rejects unknown selectors, stale or mismatched hold identity, or unavailable storage.
    pub fn legal_hold_selector_target(
        &self,
        tenant: TenantId,
        hold: LegalHoldId,
        selector: &HoldSelector,
        release: bool,
    ) -> Result<AdminTarget, AdminError> {
        if hold.as_uuid().is_nil() {
            return Err(AdminError::InvalidTarget);
        }
        selector_columns(selector)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let revision = lock_tenant(&mut tx, tenant).await.map_err(db_error)?;
            require_hold_state(&mut tx, tenant, hold, release, selector).await?;
            target_for(tenant, hold, revision, selector)
        })
    }

    fn hold_snapshot(&self, revision: i64) -> Result<SafetySnapshot, AdminError> {
        let generation = u64::try_from(revision).map_err(|_| AdminError::PlanStale)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::INITIAL,
            governance_generation: generation,
            target_version: generation,
        })
    }

    pub(super) fn legal_hold_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (tenant, hold, revision, release, selector) = command_parts(command)?;
        if self.legal_hold_selector_target(tenant, hold, &selector, release)? != *command.target() {
            return Err(AdminError::PlanStale);
        }
        self.hold_snapshot(revision)
    }

    pub(super) fn execute_legal_hold(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (tenant, hold, revision, release, selector) = command_parts(&action.command)?;
        let columns = selector_columns(&selector)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx=self.transaction().await?;
            let record=lock_operation(&mut tx,id).await?;
            if record.action!=*action || record.payload_digest!=digest { return Err(AdminError::StoreContract); }
            if receipt_matches(&mut tx,&record).await? { return Ok(executed(AdminResultCode::IdempotentReplay)); }
            if record.status!=AdminOperationStatus::Executing { return Err(AdminError::StoreContract); }
            require_audit(&mut tx,id,AdminAuditEventKind::Executing).await?;
            if lock_tenant(&mut tx,tenant).await.map_err(db_error)?!=revision { return Err(AdminError::PlanStale); }
            require_hold_state(&mut tx,tenant,hold,release,&selector).await?;
            if release {
                require_audit(&mut tx,id,AdminAuditEventKind::Approved).await?;
                let plan=load_live_plan(&mut tx,&record).await?;
                let bytes=postcard::to_allocvec(&action.command).map_err(|_|AdminError::CanonicalEncoding)?;
                if plan.action_digest!=*blake3::hash(&bytes).as_bytes() { return Err(AdminError::PlanDigestMismatch); }
                if plan.safety_snapshot!=self.hold_snapshot(revision)? { return Err(AdminError::PlanStale); }
            }
            let now=crate::job_store::database_now(&mut tx).await.map_err(|_|AdminError::StoreUnavailable)?;
            let now=i64::try_from(now).map_err(|_|AdminError::StoreContract)?;
            if release {
                sqlx::query("UPDATE aequora_admin_legal_holds SET release_operation=$3,released_at_ms=$4,released_by=$5 WHERE tenant_id=$1 AND hold_id=$2 AND release_operation IS NULL")
                    .bind(tenant.as_uuid()).bind(hold.as_uuid()).bind(id.as_uuid()).bind(now).bind(&action.actor.principal_id)
                    .execute(&mut *tx).await.map_err(db_error)?;
            } else {
                sqlx::query("INSERT INTO aequora_admin_legal_holds(tenant_id,hold_id,create_operation,created_at_ms,created_by,selector_kind,entity_type,entity_id,from_ms,through_ms,selector_payload) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)")
                    .bind(tenant.as_uuid()).bind(hold.as_uuid()).bind(id.as_uuid()).bind(now).bind(&action.actor.principal_id).bind(columns.kind).bind(columns.entity_type).bind(columns.entity_id).bind(columns.from).bind(columns.through).bind(columns.payload)
                    .execute(&mut *tx).await.map_err(db_error)?;
            }
            let next=revision.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
            sqlx::query("UPDATE aequora_governance_tenant_fences SET revision=$2 WHERE tenant_id=$1")
                .bind(tenant.as_uuid()).bind(next).execute(&mut *tx).await.map_err(db_error)?;
            sqlx::query("INSERT INTO aequora_admin_legal_hold_receipts VALUES($1,$2,$3,$4,$5,$6)")
                .bind(id.as_uuid()).bind(digest.as_slice()).bind(tenant.as_uuid()).bind(hold.as_uuid()).bind(revision).bind(release)
                .execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_legal_hold_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (tenant, hold, revision, release, selector) = command_parts(&record.action.command)?;
    let columns = selector_columns(&selector)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_legal_hold_receipts r
         JOIN aequora_admin_legal_holds h ON h.tenant_id=r.tenant_id AND h.hold_id=r.hold_id
         WHERE r.operation_id=$1 AND r.action_digest=$2 AND r.tenant_id=$3 AND r.hold_id=$4
         AND r.source_revision=$5 AND r.released=$6
         AND h.selector_kind=$7 AND h.entity_type IS NOT DISTINCT FROM $8 AND h.entity_id IS NOT DISTINCT FROM $9
         AND h.from_ms IS NOT DISTINCT FROM $10 AND h.through_ms IS NOT DISTINCT FROM $11 AND h.selector_payload IS NOT DISTINCT FROM $12
         AND CASE WHEN r.released THEN h.release_operation=r.operation_id ELSE h.create_operation=r.operation_id END)")
        .bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(tenant.as_uuid())
        .bind(hold.as_uuid()).bind(revision).bind(release).bind(columns.kind).bind(columns.entity_type).bind(columns.entity_id).bind(columns.from).bind(columns.through).bind(columns.payload).fetch_one(&mut **tx).await.map_err(db_error)
}
