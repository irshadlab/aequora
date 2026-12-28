//! Operator admission for one bounded attendance coverage page on an existing writer.
use super::{Failure, attendance_classifier, registration};
use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
use aequora_store_postgres::{
    SqlxPostgresBackend,
    historical_classification::{
        CoverageAdmission, HistoricalClassificationRouter, JournalClassificationBoundary,
        SnapshotClassificationBoundary,
    },
};
use aequora_types::{Sequence, SyncScopeId, TenantId};
use std::fmt::Write;

const MAPPING: &str = "attendance-v1 entity=20 postcard-v1 student_id=entity teacher_id=principal school_day=attribute present=attribute reject=tombstones";
const MAX_ENTITIES: u32 = 2048;
const MAX_BYTES: u64 = 8 * 1024 * 1024;

enum Page {
    Journal(Vec<JournalClassificationBoundary>),
    Snapshots(Vec<SnapshotClassificationBoundary>),
}

impl Page {
    fn is_empty(&self) -> bool {
        match self {
            Self::Journal(rows) => rows.is_empty(),
            Self::Snapshots(rows) => rows.is_empty(),
        }
    }

    fn inventory(&self, route: &str) -> Result<String, Failure> {
        let mut input = format!("{MAPPING}\n{route}\n");
        match self {
            Self::Journal(rows) => {
                for row in rows {
                    writeln!(
                        input,
                        "event {} {} {}",
                        row.sequence.0,
                        row.event,
                        hex::encode(row.payload_sha256)
                    )?;
                }
            }
            Self::Snapshots(rows) => {
                for row in rows {
                    writeln!(
                        input,
                        "snapshot {} {}",
                        row.snapshot,
                        hex::encode(row.publication_root)
                    )?;
                }
            }
        }
        Ok(input)
    }

    async fn publish(
        &self,
        backend: &SqlxPostgresBackend,
        classifier: &HistoricalClassificationRouter,
        approval: &registration::Registration,
        admission: CoverageAdmission,
    ) -> Result<(), Failure> {
        match self {
            Self::Journal(rows) => {
                for row in rows {
                    approval.remaining()?;
                    backend
                        .classify_retained_journal_event_under_approval(
                            admission, *row, 128, classifier,
                        )
                        .await?;
                }
            }
            Self::Snapshots(rows) => {
                for row in rows {
                    approval.remaining()?;
                    backend
                        .classify_retained_snapshot_under_approval(
                            admission,
                            *row,
                            MAX_ENTITIES,
                            MAX_BYTES,
                            classifier,
                        )
                        .await?;
                }
            }
        }
        Ok(())
    }
}

async fn preflight(
    backend: &SqlxPostgresBackend,
    router: &HistoricalClassificationRouter,
    source: &str,
    tenant: TenantId,
    scope: SyncScopeId,
    after: &str,
) -> Result<(Page, Option<String>), Failure> {
    let scanned = if source == "journal" {
        let cursor = Sequence(after.parse()?);
        if cursor.0.to_string() != after {
            return Err("noncanonical journal position".into());
        }
        let scan = backend
            .scan_journal_classification_gaps(tenant, scope, cursor, 128)
            .await?;
        for gap in &scan.uncovered {
            backend.preview_journal_subjects(*gap, 128, router).await?;
        }
        (
            Page::Journal(scan.uncovered),
            scan.last_scanned.map(|v| v.0.to_string()),
        )
    } else {
        let cursor: Option<aequora_types::SnapshotId> =
            (after != "start").then(|| after.parse()).transpose()?;
        if cursor.is_some_and(|id| id.as_uuid().is_nil() || id.to_string() != after) {
            return Err("noncanonical snapshot position".into());
        }
        let scan = backend
            .scan_snapshot_classification_gaps_in_scope(tenant, scope, cursor, 8)
            .await?;
        let mut rows = Vec::new();
        for gap in scan.uncovered {
            let boundary = SnapshotClassificationBoundary {
                tenant,
                snapshot: gap.snapshot,
                publication_root: gap.publication_root.ok_or("missing publication root")?,
            };
            backend
                .preview_snapshot_subjects(boundary, MAX_ENTITIES, MAX_BYTES, router)
                .await?;
            rows.push(boundary);
        }
        (
            Page::Snapshots(rows),
            scan.last_scanned.map(|id| id.to_string()),
        )
    };
    Ok(scanned)
}

pub(super) async fn run(args: &[String]) -> Result<(), Failure> {
    let [mode, tenant, scope, after] = args else {
        return Err("expected mode, tenant UUID, scope UUID and scan position".into());
    };
    let tenant: TenantId = tenant.parse()?;
    let scope: SyncScopeId = scope.parse()?;
    let router = attendance_classifier(tenant, scope)?;
    let (action, source) = mode
        .strip_prefix("--")
        .and_then(|mode| mode.split_once("-attendance-"))
        .ok_or("invalid attendance mode")?;
    if !matches!(action, "preview" | "request" | "classify")
        || !matches!(source, "journal" | "snapshots")
    {
        return Err("unknown attendance command".into());
    }
    let expected = registration::target_authority()?;
    let backend = SqlxPostgresBackend::open_existing_runtime(
        &registration::runtime_url("AEQUORA_SCHOOL_RUNTIME_DATABASE_URL")?,
        2,
    )
    .await?;
    let state = backend
        .load_authority_state()
        .await?
        .ok_or("attendance authority uninitialized")?;
    if state.authority_id != expected {
        return Err("attendance authority mismatch".into());
    }
    let route = format!(
        "--classify-attendance-{source}/{tenant}/{scope}/{after}/{}/{}/{}",
        state.instance_id,
        state.epoch.get(),
        state.fence_token.get()
    );
    let (page, next) = preflight(&backend, &router, source, tenant, scope, after).await?;
    let evidence = page.inventory(&route)?;
    if action == "preview" {
        print!("{evidence}");
        eprintln!("last_scanned={}", next.as_deref().unwrap_or("none"));
        return Ok(());
    }
    if page.is_empty() {
        return Err("no uncovered attendance records on this page".into());
    }
    let approval = registration::Registration::for_authority(
        "attendance-review",
        &route,
        evidence.as_bytes(),
    )?;
    if action == "request" {
        approval.request();
        return Ok(());
    }
    approval.authorize()?;
    if backend.load_authority_state().await? != Some(state)
        || !backend.readiness().await?.is_ready()
    {
        return Err("attendance writer changed or unavailable".into());
    }
    let writer =
        AuthorityController::new(state, AuthorityPromotionPolicy::default()).authorize_write()?;
    page.publish(
        &backend,
        &router,
        &approval,
        CoverageAdmission {
            writer,
            issued_ms: approval.issued,
            until_ms: approval.until,
        },
    )
    .await?;
    println!("last_scanned={}", next.as_deref().unwrap_or("none"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_types::{EventId, SnapshotId};

    #[test]
    fn approval_evidence_changes_with_route_source_identity_or_payload() -> Result<(), Failure> {
        let boundary = JournalClassificationBoundary {
            tenant: TenantId::new(),
            scope: SyncScopeId::new(),
            sequence: Sequence(1),
            event: EventId::new(),
            payload_sha256: [7; 32],
        };
        let route = "--classify-attendance-journal/tenant/scope/0/instance/1/1";
        let page = Page::Journal(vec![boundary]);
        let evidence = page.inventory(route)?;
        assert_eq!(evidence.lines().count(), 3);
        assert_eq!(page.inventory(route)?, evidence);
        assert_ne!(page.inventory(&route.replace("/1", "/2"))?, evidence);
        for changed in [
            JournalClassificationBoundary {
                event: EventId::new(),
                ..boundary
            },
            JournalClassificationBoundary {
                sequence: Sequence(2),
                ..boundary
            },
            JournalClassificationBoundary {
                payload_sha256: [8; 32],
                ..boundary
            },
        ] {
            assert_ne!(Page::Journal(vec![changed]).inventory(route)?, evidence);
        }
        assert_ne!(Page::Journal(Vec::new()).inventory(route)?, evidence);
        let snapshot = SnapshotClassificationBoundary {
            tenant: boundary.tenant,
            snapshot: SnapshotId::new(),
            publication_root: [1; 32],
        };
        let snapshot_route = "--classify-attendance-snapshots/tenant/scope/start/instance/1/1";
        let original = Page::Snapshots(vec![snapshot]).inventory(snapshot_route)?;
        for change in [
            SnapshotClassificationBoundary {
                snapshot: SnapshotId::new(),
                ..snapshot
            },
            SnapshotClassificationBoundary {
                publication_root: [3; 32],
                ..snapshot
            },
        ] {
            assert_ne!(
                Page::Snapshots(vec![change]).inventory(snapshot_route)?,
                original
            );
        }
        Ok(())
    }
}
