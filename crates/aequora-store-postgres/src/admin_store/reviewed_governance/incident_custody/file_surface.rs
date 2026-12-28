//! One operator-provisioned slot per registered encrypted replica on private Linux storage.
//! The storage owner is the sole writer. The directory lock spans authority validation,
//! the destructive effect and durable acknowledgement. Readers never start a purge.
use super::{
    AdminBlockingRuntime, AdminError, AdminOperationId, AdminPrincipal, ExternalGovernanceDispatch,
    ExternalGovernanceWork, GovernanceError, IncidentBundlePurgeRequest,
    IncidentOtherCopiesEvidence, PostgresAdminStore, db_error, dispatch_update, encode,
    validate_live_dispatch,
};
use aequora_authority::governance::{
    IncidentSurfaceRemovalEvidence, IncidentSurfaceRemovalVerifier, StorageSurfaceId,
};
use async_trait::async_trait;
use rustix::fs::{
    AtFlags, Dir, FileType, FlockOperation, Mode, OFlags, flock, openat, renameat, unlinkat,
};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

/// One private filesystem namespace registered in the incident retention inventory.
/// Run replication and destruction on a blocking worker. Only lookup is asynchronous.
#[derive(Clone)]
pub struct FileIncidentSurface {
    root: PathBuf,
    surface: StorageSurfaceId,
    max_bytes: u64,
}

impl FileIncidentSurface {
    /// The operator provisions `root/<surface number>/<custody operation UUID>` with mode 0700.
    /// The root and all its ancestors must be trusted, stable local directories.
    ///
    /// # Errors
    /// Rejects relative paths, zero identities and unbounded reads.
    pub fn new(
        root: PathBuf,
        surface: StorageSurfaceId,
        max_bytes: u64,
    ) -> Result<Self, AdminError> {
        if !root.is_absolute()
            || surface.get() == 0
            || max_bytes == 0
            || max_bytes > i64::MAX as u64
        {
            return Err(AdminError::InvalidTarget);
        }
        Ok(Self {
            root,
            surface,
            max_bytes,
        })
    }

    fn lock(&self, operation: AdminOperationId) -> io::Result<Slot> {
        let root = directory(rustix::fs::CWD, &self.root)?;
        let namespace = directory(&root, Path::new(&self.surface.get().to_string()))?;
        let slot = directory(&namespace, Path::new(&operation.as_uuid().to_string()))?;
        flock(&slot, FlockOperation::NonBlockingLockExclusive)?;
        Ok(Slot {
            dir: slot,
            max_bytes: self.max_bytes,
        })
    }

    /// Copies the exact protected envelope under the original administrator's read authorization.
    /// A completed removal permanently closes this slot.
    ///
    /// # Errors
    /// Refuses expired custody, conflicting bytes, unexpected entries and lock contention.
    pub fn replicate<R: AdminBlockingRuntime>(
        &self,
        admin: &PostgresAdminStore<R>,
        operation: AdminOperationId,
        actor: &AdminPrincipal,
    ) -> Result<(), AdminError> {
        let slot = self.lock(operation).map_err(unavailable)?;
        admin.with_fenced_incident_artifact(operation, actor, self.max_bytes, |bytes| {
            slot.publish(&bytes).map_err(unavailable)
        })
    }

    /// Unlinks this surface's registered copy after checking the reviewed authority dispatch.
    /// Call independently for every configured surface before authority-local purge.
    ///
    /// # Errors
    /// Refuses stale plans, active holds, expired leases and incomplete storage evidence.
    pub fn remove_fenced<R: AdminBlockingRuntime>(
        &self,
        admin: &PostgresAdminStore<R>,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<IncidentSurfaceRemovalEvidence, AdminError> {
        let (request, statement) = self.statement(dispatch)?;
        let slot = self
            .lock(request.custody_operation_id)
            .map_err(unavailable)?;

        admin.runtime.wait(async {
            let mut tx = admin.transaction().await?;
            validate_live_dispatch(&mut tx, dispatch).await?;
            let state = slot.inspect(request, &statement).map_err(unavailable)?;
            if matches!(
                state,
                State::Prepared | State::Unlinked | State::Reattesting
            ) {
                slot.open("intent")
                    .and_then(|file| file.sync_all())
                    .map_err(unavailable)?;
                slot.dir.sync_all().map_err(unavailable)?;
            }
            if state == State::Present {
                slot.record("intent", &statement).map_err(unavailable)?;
            }
            let (_, lease, now) =
                crate::job_store::locked_lease(&mut tx, dispatch_update(dispatch))
                    .await
                    .map_err(|_| AdminError::PlanStale)?;
            if lease != dispatch.lease || now < request.expires_at_unix_ms {
                return Err(AdminError::PlanStale);
            }
            slot.finish(state, &statement).map_err(unavailable)?;
            // A slow directory sync can outlive the lease. A reclaimed worker can
            // reconcile the durable effect, but the expired attempt cannot return it.
            crate::job_store::locked_lease(&mut tx, dispatch_update(dispatch))
                .await
                .map_err(|_| AdminError::PlanStale)?;
            tx.commit().await.map_err(db_error)?;
            self.evidence(dispatch, request, &statement)
        })
    }

    fn statement(
        &self,
        dispatch: &ExternalGovernanceDispatch,
    ) -> Result<(IncidentBundlePurgeRequest, [u8; 96]), AdminError> {
        let ExternalGovernanceWork::PurgeIncidentBundle(request) = dispatch.work else {
            return Err(AdminError::InvalidTarget);
        };
        let binding = encode(&("aequora-file-retention-v1", self.surface, request))?;
        // Durable target binding survives lease turnover. The verifier also requires the
        // exact authorized dispatch and the checksum of both fields.
        let mut statement = [0; 96];
        statement[..32].copy_from_slice(blake3::hash(&binding).as_bytes());
        statement[32..64]
            .copy_from_slice(&dispatch.digest().map_err(|_| AdminError::InvalidTarget)?);
        let checksum = blake3::hash(&statement[..64]);
        statement[64..].copy_from_slice(checksum.as_bytes());
        Ok((request, statement))
    }

    fn evidence(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        request: IncidentBundlePurgeRequest,
        statement: &[u8; 96],
    ) -> Result<IncidentSurfaceRemovalEvidence, AdminError> {
        let evidence = IncidentSurfaceRemovalEvidence {
            surface: self.surface,
            evidence: IncidentOtherCopiesEvidence {
                request,
                dispatch_digest: dispatch.digest().map_err(|_| AdminError::InvalidTarget)?,
                remaining_other_registered_copies: 0,
                verification_digest: *blake3::hash(statement).as_bytes(),
            },
        };
        evidence
            .verify_against(dispatch, self.surface)
            .map_err(|_| AdminError::PostconditionNotVerified)?;
        Ok(evidence)
    }
}

#[async_trait]
impl IncidentSurfaceRemovalVerifier for FileIncidentSurface {
    async fn verify_surface_removed(
        &self,
        dispatch: &ExternalGovernanceDispatch,
        surface: StorageSurfaceId,
    ) -> Result<IncidentSurfaceRemovalEvidence, GovernanceError> {
        use GovernanceError::ExternalEffectUnverified as denied;
        if surface != self.surface {
            return Err(denied);
        }
        let (request, statement) = self.statement(dispatch).map_err(|_| denied)?;
        let provider = self.clone();
        tokio::runtime::Handle::try_current()
            .map_err(|_| denied)?
            .spawn_blocking(move || {
                let slot = provider.lock(request.custody_operation_id)?;
                if slot.entries()? != [b"removed"] || slot.read_record("removed")? != statement {
                    return Err(invalid());
                }
                slot.dir.sync_all()
            })
            .await
            .map_err(|_| denied)?
            .map_err(|_| denied)?;
        self.evidence(dispatch, request, &statement)
            .map_err(|_| denied)
    }
}

fn unavailable(_: io::Error) -> AdminError {
    AdminError::PostconditionNotVerified
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn directory(parent: impl std::os::fd::AsFd, path: &Path) -> io::Result<File> {
    let dir = File::from(openat(
        parent,
        path,
        OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = dir.metadata()?;
    if metadata.mode() & 0o077 != 0 || metadata.uid() != rustix::process::geteuid().as_raw() {
        return Err(invalid());
    }
    Ok(dir)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Present,
    Prepared,
    Unlinked,
    Removed,
    Reattesting,
}

struct Slot {
    dir: File,
    max_bytes: u64,
}

impl Slot {
    fn entries(&self) -> io::Result<Vec<Vec<u8>>> {
        let mut entries = Vec::new();
        for entry in Dir::read_from(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name().to_bytes();
            if name != b"." && name != b".." {
                if entries.len() == 2 {
                    return Err(invalid());
                }
                entries.push(name.to_vec());
            }
        }
        entries.sort();
        Ok(entries)
    }

    fn open(&self, name: &str) -> io::Result<File> {
        let file = File::from(openat(
            &self.dir,
            name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )?);
        let meta = file.metadata()?;
        if FileType::from_raw_mode(meta.mode()) != FileType::RegularFile
            || meta.nlink() != 1
            || meta.mode() & 0o077 != 0
            || meta.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(invalid());
        }
        Ok(file)
    }

    fn object_digest(&self) -> io::Result<[u8; 32]> {
        let file = self.open("protected")?;
        let len = file.metadata()?.len();
        if len == 0 || len > self.max_bytes {
            return Err(invalid());
        }
        let mut hash = blake3::Hasher::new();
        if io::copy(&mut file.take(len + 1), &mut hash)? != len {
            return Err(invalid());
        }
        Ok(*hash.finalize().as_bytes())
    }

    fn record(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let mut file = File::from(openat(&self.dir, name, flags, Mode::RUSR | Mode::WUSR)?);
        file.write_all(bytes)?;
        file.sync_all()?;
        self.dir.sync_all()
    }

    fn publish(&self, bytes: &[u8]) -> io::Result<()> {
        let entries = self.entries()?;
        if entries.is_empty() {
            self.record("protected", bytes)?;
        } else if entries != [b"protected"] {
            return Err(invalid());
        }
        if self.object_digest()? != *blake3::hash(bytes).as_bytes() {
            return Err(invalid());
        }
        self.open("protected")?.sync_all()?;
        self.dir.sync_all()
    }

    fn read_record(&self, name: &str) -> io::Result<[u8; 96]> {
        let mut file = self.open(name)?;
        let mut bytes = [0; 96];
        file.read_exact(&mut bytes)?;
        if file.metadata()?.len() != 96 || bytes[64..] != *blake3::hash(&bytes[..64]).as_bytes() {
            return Err(invalid());
        }
        Ok(bytes)
    }

    fn inspect(
        &self,
        request: IncidentBundlePurgeRequest,
        statement: &[u8; 96],
    ) -> io::Result<State> {
        let names = self.entries()?;
        let state = if names == [b"protected"] {
            State::Present
        } else if names == [b"intent".as_slice(), b"protected"] {
            State::Prepared
        } else if names == [b"intent"] {
            State::Unlinked
        } else if names == [b"intent".as_slice(), b"removed"] {
            if self.read_record("removed")?[..32] != statement[..32] {
                return Err(invalid());
            }
            State::Reattesting
        } else if names == [b"removed"] {
            State::Removed
        } else {
            return Err(invalid());
        };
        if matches!(state, State::Present | State::Prepared)
            && self.object_digest()? != request.object_digest
        {
            return Err(invalid());
        }
        if state != State::Present {
            let name = if state == State::Removed {
                "removed"
            } else {
                "intent"
            };
            if self.read_record(name)?[..32] != statement[..32] {
                return Err(invalid());
            }
        }
        Ok(state)
    }

    fn finish(&self, state: State, statement: &[u8; 96]) -> io::Result<()> {
        if matches!(state, State::Present | State::Prepared) {
            unlinkat(&self.dir, "protected", AtFlags::empty())?;
        }
        self.dir.sync_all()?;
        // A reclaimed job can attest the same tombstone under its freshly checked lease.
        // Keep the original marker until the replacement is durable.
        if state != State::Removed {
            renameat(&self.dir, "intent", &self.dir, "removed")?;
            self.dir.sync_all()?;
        }
        if self.entries()? != [b"removed"] {
            return Err(invalid());
        }
        if self.read_record("removed")? == *statement {
            return Ok(());
        }
        self.record("intent", statement)?;
        renameat(&self.dir, "intent", &self.dir, "removed")?;
        self.dir.sync_all()?;
        if self.entries()? != [b"removed"] || self.read_record("removed")? != *statement {
            return Err(invalid());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
