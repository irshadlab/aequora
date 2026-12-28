use super::*;
use aequora_authority::jobs::{FencingToken, JobLease, WorkerId};
use aequora_types::{JobId, TenantId};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, symlink},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

struct Fixture {
    root: tempfile::TempDir,
    path: PathBuf,
    provider: FileIncidentSurface,
    operation: AdminOperationId,
    dispatch: ExternalGovernanceDispatch,
}

const BODY: &[u8] = b"private protected bytes";

impl Fixture {
    fn new() -> TestResult<Self> {
        let root = tempfile::tempdir()?;
        fs::set_permissions(
            root.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )?;
        let operation = AdminOperationId::new();
        let path = root.path().join("7").join(operation.as_uuid().to_string());
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&path)?;
        let provider =
            FileIncidentSurface::new(root.path().to_owned(), StorageSurfaceId::new(7)?, 1024)?;
        let tenant = TenantId::new();
        let operation_id = AdminOperationId::new();
        let dispatch = ExternalGovernanceDispatch {
            operation_id,
            tenant,
            stage_digest: [1; 32],
            action_digest: [2; 32],
            governance_revision: 9,
            lease: JobLease {
                job_id: JobId::from_uuid(operation_id.as_uuid()),
                worker_id: WorkerId::new(),
                fencing_token: FencingToken::INITIAL,
                expires_at_unix_ms: u64::MAX,
            },
            work: ExternalGovernanceWork::PurgeIncidentBundle(IncidentBundlePurgeRequest {
                tenant_id: tenant,
                custody_operation_id: operation,
                bundle_id: AdminOperationId::new().as_uuid(),
                object_digest: *blake3::hash(BODY).as_bytes(),
                custody_receipt_digest: [4; 32],
                expires_at_unix_ms: 10,
            }),
        };
        Ok(Self {
            root,
            path,
            provider,
            operation,
            dispatch,
        })
    }

    fn lock(&self) -> io::Result<Slot> {
        self.provider.lock(self.operation)
    }
}

#[test]
fn private_slot_excludes_concurrent_owners_and_bounds_reads() -> TestResult {
    let fixture = Fixture::new()?;
    let slot = fixture.lock()?;
    assert!(fixture.lock().is_err());
    slot.publish(BODY)?;
    slot.publish(BODY)?;
    assert!(slot.publish(b"different").is_err());
    drop(slot);
    let mut constrained = fixture.provider.clone();
    constrained.max_bytes = 1;
    assert!(
        constrained
            .lock(fixture.operation)?
            .object_digest()
            .is_err()
    );
    fs::set_permissions(
        &fixture.path,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )?;
    assert!(fixture.lock().is_err());
    Ok(())
}

#[test]
fn aliases_substitutions_and_unknown_copies_block_evidence() -> TestResult {
    let fixture = Fixture::new()?;
    let slot = fixture.lock()?;
    let (request, statement) = fixture.provider.statement(&fixture.dispatch)?;
    assert!(slot.inspect(request, &statement).is_err());
    let file = fixture.path.join("protected");
    let alias = fixture.root.path().join("other");
    slot.publish(BODY)?;
    fs::hard_link(&file, &alias)?;
    assert!(slot.inspect(request, &statement).is_err());
    fs::remove_file(&file)?;
    symlink(&alias, &file)?;
    assert!(slot.inspect(request, &statement).is_err());
    fs::remove_file(&file)?;
    slot.publish(b"changed")?;
    assert!(slot.inspect(request, &statement).is_err());
    fs::remove_file(&file)?;
    slot.publish(BODY)?;
    slot.record("unexpected", BODY)?;
    assert!(slot.inspect(request, &statement).is_err());
    assert_eq!(fs::read(file)?, BODY);
    Ok(())
}

#[tokio::test]
async fn interrupted_unlink_requires_exact_intent_and_fresh_evidence() -> TestResult {
    let fixture = Fixture::new()?;
    let provider = &fixture.provider;
    let dispatch = &fixture.dispatch;
    let (request, statement) = provider.statement(dispatch)?;
    let slot = fixture.lock()?;
    slot.publish(BODY)?;
    assert_eq!(slot.inspect(request, &statement)?, State::Present);
    slot.record("intent", &statement)?;
    assert_eq!(slot.inspect(request, &statement)?, State::Prepared);
    assert!(slot.inspect(request, &[0; 96]).is_err());
    unlinkat(&slot.dir, "protected", AtFlags::empty())?;
    drop(slot);
    assert!(
        provider
            .verify_surface_removed(dispatch, provider.surface)
            .await
            .is_err()
    );
    let slot = fixture.lock()?;
    let state = slot.inspect(request, &statement)?;
    assert_eq!(state, State::Unlinked);
    slot.finish(state, &statement)?;
    assert!(slot.publish(BODY).is_err());
    drop(slot);
    provider
        .verify_surface_removed(dispatch, provider.surface)
        .await?;
    assert!(
        provider
            .verify_surface_removed(dispatch, StorageSurfaceId::new(8)?)
            .await
            .is_err()
    );
    let mut reclaimed = dispatch.clone();
    reclaimed.lease.fencing_token = FencingToken::new(2)?;
    assert!(
        provider
            .verify_surface_removed(&reclaimed, provider.surface)
            .await
            .is_err()
    );
    let (_, new_statement) = provider.statement(&reclaimed)?;
    let slot = fixture.lock()?;
    slot.record("intent", &new_statement)?;
    drop(slot);
    let slot = fixture.lock()?;
    let state = slot.inspect(request, &new_statement)?;
    assert_eq!(state, State::Reattesting);
    slot.finish(state, &new_statement)?;
    drop(slot);
    provider
        .verify_surface_removed(&reclaimed, provider.surface)
        .await?;
    assert!(
        provider
            .verify_surface_removed(dispatch, provider.surface)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn missing_corrupt_or_resurrected_slots_never_prove_purge() -> TestResult {
    let fixture = Fixture::new()?;
    let provider = &fixture.provider;
    let (request, statement) = provider.statement(&fixture.dispatch)?;
    let slot = fixture.lock()?;
    slot.publish(BODY)?;
    slot.record("intent", &statement)?;
    slot.finish(State::Prepared, &statement)?;
    drop(slot);
    let slot = fixture.lock()?;
    slot.record("protected", BODY)?;
    drop(slot);
    assert!(
        provider
            .verify_surface_removed(&fixture.dispatch, provider.surface)
            .await
            .is_err()
    );
    let slot = fixture.lock()?;
    assert!(slot.inspect(request, &statement).is_err());
    fs::remove_file(fixture.path.join("protected"))?;
    let mut damaged = statement;
    damaged[33] ^= 1;
    fs::write(fixture.path.join("removed"), damaged)?;
    assert!(slot.inspect(request, &statement).is_err());
    fs::remove_file(fixture.path.join("removed"))?;
    assert!(slot.inspect(request, &statement).is_err());
    Ok(())
}
