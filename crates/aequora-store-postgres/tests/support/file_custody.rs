use super::{AdminOperationId, AdminPrincipal, Arc, PostgresAdminStore, Runtime, TestResult};
use aequora_authority::governance::{
    ExternalGovernanceDispatch, IncidentRetentionInventory, IncidentSurfaceRemovalVerifier,
    StorageSurfaceId,
};
use aequora_store_postgres::admin_store::FileIncidentSurface;
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::PathBuf,
};

pub(super) struct FileCopies {
    _roots: [tempfile::TempDir; 2],
    slots: Vec<(StorageSurfaceId, Arc<FileIncidentSurface>, PathBuf)>,
}

impl FileCopies {
    pub(super) async fn register(
        admin: Arc<PostgresAdminStore<Runtime>>,
        operation: AdminOperationId,
        actor: AdminPrincipal,
        digest: [u8; 32],
    ) -> TestResult<Self> {
        let primary = tempfile::tempdir()?;
        let secondary = if let Some(parent) = std::env::var_os("AEQUORA_TEST_RETENTION_SECOND_ROOT")
        {
            let other = tempfile::tempdir_in(parent)?;
            assert_ne!(
                primary.path().metadata()?.dev(),
                other.path().metadata()?.dev(),
                "requested independent filesystem uses the first device"
            );
            other
        } else {
            tempfile::tempdir()?
        };
        let roots = [primary, secondary];
        let mut slots = Vec::new();
        for (id, root) in [4, 9].into_iter().zip(&roots) {
            fs::set_permissions(root.path(), fs::Permissions::from_mode(0o700))?;
            let surface = StorageSurfaceId::new(id)?;
            let path = root
                .path()
                .join(id.to_string())
                .join(operation.as_uuid().to_string());
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&path)?;
            let provider = Arc::new(FileIncidentSurface::new(
                root.path().to_owned(),
                surface,
                1024,
            )?);
            let client = provider.clone();
            let admin = admin.clone();
            let actor = actor.clone();
            tokio::task::spawn_blocking(move || {
                let mut other = actor.clone();
                other.principal_id = "unauthorized-copy".into();
                assert!(client.replicate(&admin, operation, &other).is_err());
                client.replicate(&admin, operation, &actor)?;
                client.replicate(&admin, operation, &actor)
            })
            .await??;
            assert_eq!(
                *blake3::hash(&fs::read(path.join("protected"))?).as_bytes(),
                digest
            );
            slots.push((surface, provider, path));
        }
        Ok(Self {
            _roots: roots,
            slots,
        })
    }

    pub(super) async fn remove(
        &self,
        admin: Arc<PostgresAdminStore<Runtime>>,
        dispatch: &ExternalGovernanceDispatch,
    ) -> TestResult<IncidentRetentionInventory> {
        let registrations = self.slots.iter().map(|(id, provider, _)| {
            (
                *id,
                provider.clone() as Arc<dyn IncidentSurfaceRemovalVerifier>,
            )
        });
        let inventory = IncidentRetentionInventory::new(
            &self.slots.iter().map(|s| s.0).collect(),
            registrations,
        )?;
        for (id, provider, path) in &self.slots {
            assert!(inventory.verify_coverage(dispatch).await.is_err());
            assert!(path.join("protected").is_file());
            let client = provider.clone();
            let admin = admin.clone();
            let live = dispatch.clone();
            let proof = tokio::task::spawn_blocking(move || {
                let mut forged = live.clone();
                forged.governance_revision += 1;
                assert!(client.remove_fenced(&admin, &forged).is_err());
                let mut stale = live.clone();
                stale.lease.fencing_token = aequora_authority::jobs::FencingToken::new(42)
                    .map_err(|_| super::AdminError::InvalidTarget)?;
                assert!(client.remove_fenced(&admin, &stale).is_err());
                let mut mismatched = live.clone();
                mismatched.action_digest[0] ^= 1;
                assert!(client.remove_fenced(&admin, &mismatched).is_err());
                let first = client.remove_fenced(&admin, &live)?;
                assert_eq!(first, client.remove_fenced(&admin, &live)?);
                Ok::<_, super::AdminError>(first)
            })
            .await??;
            assert!(!path.join("protected").try_exists()?);
            assert!(path.join("removed").is_file());
            assert_eq!(proof, provider.verify_surface_removed(dispatch, *id).await?);
        }
        assert_eq!(inventory.verify_coverage(dispatch).await?.len(), 2);
        Ok(inventory)
    }
}
