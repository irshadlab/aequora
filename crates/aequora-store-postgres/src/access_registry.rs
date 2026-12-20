//! Host-managed opaque credential and explicit scope-grant authority.

use crate::{SqlxPostgresBackend, postgres_error, to_i64};
use aequora_authority::executor::{
    AuthContext, BoundCredentialError, BoundCredentialVerifier, BoundSyncIdentity, ExecutionError,
    ScopeAuthorizer,
};
use aequora_protocol::{Partition, SessionMetadata};
use aequora_store::StoreError;
use aequora_types::{ActorId, DeviceId, SyncScopeId, TenantId};
use async_trait::async_trait;
use sqlx::types::Uuid;

pub(crate) const MIGRATION_0069: &str = r"
CREATE TABLE aequora_opaque_credentials (
    digest bytea PRIMARY KEY CHECK(octet_length(digest)=32),
    tenant_id uuid NOT NULL, actor_id uuid NOT NULL, device_id uuid NOT NULL,
    binding_generation bigint NOT NULL CHECK(binding_generation>0),
    expires_ms bigint NOT NULL CHECK(expires_ms>0),
    revoked boolean NOT NULL DEFAULT false
);
CREATE TABLE aequora_scope_membership_heads (
    tenant_id uuid NOT NULL, actor_id uuid NOT NULL, device_id uuid NOT NULL,
    binding_generation bigint NOT NULL CHECK(binding_generation>0),
    scope_id uuid NOT NULL, policy_generation bigint NOT NULL CHECK(policy_generation>0),
    projection_digest bytea NOT NULL CHECK(octet_length(projection_digest)=32),
    PRIMARY KEY(tenant_id,actor_id,device_id,binding_generation,scope_id)
);
CREATE TABLE aequora_explicit_scope_grants (
    tenant_id uuid NOT NULL, actor_id uuid NOT NULL, device_id uuid NOT NULL,
    binding_generation bigint NOT NULL,
    scope_id uuid NOT NULL, partition_digest bytea NOT NULL CHECK(octet_length(partition_digest)=32),
    PRIMARY KEY(tenant_id,actor_id,device_id,binding_generation,scope_id,partition_digest),
    FOREIGN KEY(tenant_id,actor_id,device_id,binding_generation,scope_id) REFERENCES aequora_scope_membership_heads
);
";

/// Derives the registration digest from a host-generated 256-bit random opaque token.
/// Tokens are lower-case hex and are never persisted by this registry.
#[must_use]
pub fn opaque_credential_digest(bearer: &str) -> Option<[u8; 32]> {
    if bearer.len() != 64
        || bearer
            .bytes()
            .any(|byte| !byte.is_ascii_digit() && !(b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let mut raw = [0; 32];
    hex::decode_to_slice(bearer, &mut raw).ok()?;
    if raw == [0; 32] {
        return None;
    }
    Some(blake3::derive_key(
        "aequora opaque sync credential v1",
        &raw,
    ))
}

fn partition_digest(partitions: &[Partition]) -> Result<[u8; 32], StoreError> {
    let encoded = postcard::to_allocvec(partitions)
        .map_err(|_| StoreError::permanent("invalid scope partition selection"))?;
    if encoded.len() > 64 * 1024 {
        return Err(StoreError::permanent(
            "scope partition selection exceeds bound",
        ));
    }
    Ok(*blake3::hash(&encoded).as_bytes())
}

/// Complete membership projection for a device binding and scope.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScopeMembershipProjection {
    pub identity: BoundSyncIdentity,
    pub scope: SyncScopeId,
    pub policy_generation: u64,
}

impl SqlxPostgresBackend {
    /// Registers a digest provisioned by a trusted host. Exact replay is accepted;
    /// digest reuse with different identity, expiry, or a revoked token is rejected.
    ///
    /// # Errors
    /// Rejects invalid or inactive identity, expired credentials and digest conflicts.
    pub async fn register_opaque_credential(
        &self,
        digest: [u8; 32],
        identity: BoundSyncIdentity,
        expires_ms: u64,
    ) -> Result<(), StoreError> {
        if digest == [0; 32]
            || !self
                .registered_sync_identity_is_allowed(
                    identity.auth.tenant_id,
                    identity.auth.device_id,
                    identity.auth.actor_id,
                    identity.binding_generation,
                )
                .await?
        {
            return Err(StoreError::permanent("credential binding is not active"));
        }
        let auth = identity.auth;
        let generation = to_i64(identity.binding_generation, "credential binding generation")?;
        let expiry = to_i64(expires_ms, "credential expiry")?;
        let inserted = sqlx::query("INSERT INTO aequora_opaque_credentials(digest,tenant_id,actor_id,device_id,binding_generation,expires_ms)
            SELECT $1,$2,$3,$4,$5,$6 WHERE $6>floor(extract(epoch FROM clock_timestamp())*1000)::bigint
            ON CONFLICT(digest) DO UPDATE SET expires_ms=EXCLUDED.expires_ms
            WHERE aequora_opaque_credentials.tenant_id=EXCLUDED.tenant_id
              AND aequora_opaque_credentials.actor_id=EXCLUDED.actor_id AND aequora_opaque_credentials.device_id=EXCLUDED.device_id
              AND aequora_opaque_credentials.binding_generation=EXCLUDED.binding_generation
              AND aequora_opaque_credentials.expires_ms=EXCLUDED.expires_ms AND NOT aequora_opaque_credentials.revoked
              AND EXCLUDED.expires_ms>floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
            .bind(digest.as_slice()).bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(generation).bind(expiry)
            .execute(self.pool()).await.map_err(postgres_error)?;
        if inserted.rows_affected() != 1 {
            return Err(StoreError::permanent(
                "credential digest conflict or expiry",
            ));
        }
        Ok(())
    }

    /// Irreversibly revokes a registered credential digest in the specified tenant.
    ///
    /// # Errors
    /// Rejects unavailable storage.
    pub async fn revoke_opaque_credential(
        &self,
        tenant: TenantId,
        digest: [u8; 32],
    ) -> Result<bool, StoreError> {
        let result = sqlx::query(
            "UPDATE aequora_opaque_credentials SET revoked=true WHERE tenant_id=$1 AND digest=$2",
        )
        .bind(tenant.as_uuid())
        .bind(digest.as_slice())
        .execute(self.pool())
        .await
        .map_err(postgres_error)?;
        Ok(result.rows_affected() == 1)
    }

    /// Atomically replaces all granted partition selections for a device binding and scope.
    /// An empty list denies the entire scope. Stale or changed same-generation replay fails.
    ///
    /// # Errors
    /// Rejects invalid or duplicate selections, stale policy and storage failures.
    pub async fn publish_scope_membership(
        &self,
        projection: ScopeMembershipProjection,
        selections: &[Vec<Partition>],
    ) -> Result<(), StoreError> {
        if projection.identity.binding_generation == 0
            || projection.policy_generation == 0
            || projection.scope.as_uuid().is_nil()
            || selections.len() > 1024
        {
            return Err(StoreError::permanent("invalid scope membership projection"));
        }
        let mut digests = selections
            .iter()
            .map(|selection| partition_digest(selection))
            .collect::<Result<Vec<_>, _>>()?;
        digests.sort_unstable();
        if digests.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(StoreError::permanent("duplicate scope selection"));
        }
        let digest = blake3::hash(
            &postcard::to_allocvec(&digests)
                .map_err(|_| StoreError::permanent("scope projection encoding failed"))?,
        );
        let auth = projection.identity.auth;
        let binding = to_i64(
            projection.identity.binding_generation,
            "scope binding generation",
        )?;
        let generation = to_i64(projection.policy_generation, "scope policy generation")?;
        let mut tx = self.pool().begin().await.map_err(postgres_error)?;
        if !digests.is_empty() {
            let active:Option<i32> = sqlx::query_scalar("SELECT 1 FROM aequora_devices d WHERE d.tenant_id=$1 AND d.actor_id=$2 AND d.device_id=$3 AND d.binding_generation=$4 AND d.status='active'
                AND NOT EXISTS(SELECT 1 FROM aequora_admin_tenant_access t WHERE t.tenant_id=d.tenant_id AND t.mode='suspended') FOR SHARE OF d")
                .bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(binding).fetch_optional(&mut *tx).await.map_err(postgres_error)?;
            if active.is_none() {
                return Err(StoreError::permanent(
                    "scope membership binding is not active",
                ));
            }
        }

        let changed=sqlx::query("INSERT INTO aequora_scope_membership_heads VALUES($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT(tenant_id,actor_id,device_id,binding_generation,scope_id)
            DO UPDATE SET policy_generation=EXCLUDED.policy_generation,projection_digest=EXCLUDED.projection_digest
            WHERE aequora_scope_membership_heads.policy_generation<EXCLUDED.policy_generation
              OR (aequora_scope_membership_heads.policy_generation=EXCLUDED.policy_generation AND aequora_scope_membership_heads.projection_digest=EXCLUDED.projection_digest)")
            .bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(binding)
            .bind(projection.scope.as_uuid()).bind(generation).bind(digest.as_bytes().as_slice()).execute(&mut *tx).await.map_err(postgres_error)?;
        if changed.rows_affected() != 1 {
            return Err(StoreError::permanent(
                "scope projection is stale or conflicting",
            ));
        }
        sqlx::query("DELETE FROM aequora_explicit_scope_grants WHERE tenant_id=$1 AND actor_id=$2 AND device_id=$3 AND binding_generation=$4 AND scope_id=$5")
            .bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(binding).bind(projection.scope.as_uuid()).execute(&mut *tx).await.map_err(postgres_error)?;
        for selection in digests {
            sqlx::query("INSERT INTO aequora_explicit_scope_grants VALUES($1,$2,$3,$4,$5,$6)")
                .bind(auth.tenant_id.as_uuid())
                .bind(auth.actor_id.as_uuid())
                .bind(auth.device_id.as_uuid())
                .bind(binding)
                .bind(projection.scope.as_uuid())
                .bind(selection.as_slice())
                .execute(&mut *tx)
                .await
                .map_err(postgres_error)?;
        }
        tx.commit().await.map_err(postgres_error)
    }
}

#[async_trait]
impl BoundCredentialVerifier for SqlxPostgresBackend {
    async fn verify_bearer(&self, bearer: &str) -> Result<BoundSyncIdentity, BoundCredentialError> {
        let digest = opaque_credential_digest(bearer).ok_or(BoundCredentialError::Invalid)?;
        let row: Option<(Uuid,Uuid,Uuid,i64,bool,bool)> = sqlx::query_as("SELECT c.tenant_id,c.actor_id,c.device_id,c.binding_generation,
            c.revoked OR NOT EXISTS(SELECT 1 FROM aequora_devices d WHERE d.tenant_id=c.tenant_id AND d.device_id=c.device_id AND d.actor_id=c.actor_id AND d.binding_generation=c.binding_generation AND d.status='active')
                OR EXISTS(SELECT 1 FROM aequora_admin_tenant_access t WHERE t.tenant_id=c.tenant_id AND t.mode='suspended'),
            c.expires_ms<=floor(extract(epoch FROM clock_timestamp())*1000)::bigint FROM aequora_opaque_credentials c WHERE digest=$1")
            .bind(digest.as_slice()).fetch_optional(self.pool()).await.map_err(|_|BoundCredentialError::Unavailable)?;
        let (tenant, actor, device, generation, revoked, expired) =
            row.ok_or(BoundCredentialError::Invalid)?;
        if revoked {
            return Err(BoundCredentialError::Revoked);
        }
        if expired {
            return Err(BoundCredentialError::Expired);
        }
        Ok(BoundSyncIdentity {
            auth: AuthContext {
                tenant_id: TenantId::from_uuid(tenant),
                actor_id: ActorId::from_uuid(actor),
                device_id: DeviceId::from_uuid(device),
            },
            binding_generation: u64::try_from(generation)
                .map_err(|_| BoundCredentialError::Unavailable)?,
        })
    }
}

#[async_trait]
impl ScopeAuthorizer for SqlxPostgresBackend {
    async fn authorize_scope(
        &self,
        auth: &AuthContext,
        session: &SessionMetadata,
    ) -> Result<(), ExecutionError> {
        if auth.tenant_id != session.tenant_id
            || auth.actor_id != session.actor_id
            || auth.device_id != session.device_id
        {
            return Err(ExecutionError::identity_mismatch("scope identity mismatch"));
        }
        let digest = partition_digest(&session.partitions)
            .map_err(|_| ExecutionError::unauthorized("invalid partition selection"))?;
        let authorized: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_explicit_scope_grants g JOIN aequora_devices d
            ON d.tenant_id=g.tenant_id AND d.device_id=g.device_id AND d.actor_id=g.actor_id AND d.binding_generation=g.binding_generation AND d.status='active'
            WHERE g.tenant_id=$1 AND g.actor_id=$2 AND g.device_id=$3 AND g.scope_id=$4 AND g.partition_digest=$5)
            AND NOT EXISTS(SELECT 1 FROM aequora_admin_tenant_access t WHERE t.tenant_id=$1 AND t.mode='suspended')")
            .bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(session.scope_id.as_uuid()).bind(digest.as_slice())
            .fetch_one(self.pool()).await.map_err(|_|ExecutionError::unauthorized("scope authority unavailable"))?;
        if authorized {
            Ok(())
        } else {
            Err(ExecutionError::unauthorized("scope is not granted"))
        }
    }
}

pub(crate) const MIGRATION_0073: &str = r"
CREATE TABLE aequora_external_identity_bindings(
 digest bytea PRIMARY KEY CHECK(octet_length(digest)=32),
 tenant_id uuid NOT NULL,actor_id uuid NOT NULL,device_id uuid NOT NULL,
 binding_generation bigint NOT NULL CHECK(binding_generation>0),
 policy_generation bigint NOT NULL CHECK(policy_generation>0),allowed boolean NOT NULL
);
";

impl SqlxPostgresBackend {
    /// Installs or revokes an exact binding to an authenticated external provider identity.
    /// The trusted host owns provisioning; stale and changed same-generation replay fail.
    ///
    /// # Errors
    /// Rejects invalid provider identity, generation, inactive bindings and conflicts.
    pub async fn publish_external_identity_binding(
        &self,
        key: &aequora_authority::executor::ExternalIdentityKey,
        identity: BoundSyncIdentity,
        policy_generation: u64,
        allowed: bool,
    ) -> Result<(), StoreError> {
        let digest = key
            .digest()
            .map_err(|_| StoreError::permanent("invalid external identity"))?;
        if policy_generation == 0 || identity.binding_generation == 0 {
            return Err(StoreError::permanent("invalid external binding generation"));
        }
        let auth = identity.auth;
        if allowed
            && !self
                .registered_sync_identity_is_allowed(
                    auth.tenant_id,
                    auth.device_id,
                    auth.actor_id,
                    identity.binding_generation,
                )
                .await?
        {
            return Err(StoreError::permanent("external device binding inactive"));
        }
        let result=sqlx::query("INSERT INTO aequora_external_identity_bindings VALUES($1,$2,$3,$4,$5,$6,$7)
          ON CONFLICT(digest) DO UPDATE SET tenant_id=EXCLUDED.tenant_id,actor_id=EXCLUDED.actor_id,device_id=EXCLUDED.device_id,binding_generation=EXCLUDED.binding_generation,policy_generation=EXCLUDED.policy_generation,allowed=EXCLUDED.allowed
          WHERE aequora_external_identity_bindings.policy_generation<EXCLUDED.policy_generation
            OR (aequora_external_identity_bindings.policy_generation=EXCLUDED.policy_generation AND aequora_external_identity_bindings.tenant_id=EXCLUDED.tenant_id AND aequora_external_identity_bindings.actor_id=EXCLUDED.actor_id AND aequora_external_identity_bindings.device_id=EXCLUDED.device_id AND aequora_external_identity_bindings.binding_generation=EXCLUDED.binding_generation AND aequora_external_identity_bindings.allowed=EXCLUDED.allowed)")
          .bind(digest.as_slice()).bind(auth.tenant_id.as_uuid()).bind(auth.actor_id.as_uuid()).bind(auth.device_id.as_uuid()).bind(to_i64(identity.binding_generation,"external binding")?).bind(to_i64(policy_generation,"external policy")?).bind(allowed).execute(self.pool()).await.map_err(postgres_error)?;
        if result.rows_affected() != 1 {
            return Err(StoreError::permanent(
                "external identity binding stale or conflicting",
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl aequora_authority::executor::ExternalIdentityResolver for SqlxPostgresBackend {
    async fn resolve_external_identity(
        &self,
        assertion: &aequora_authority::executor::ExternalIdentityAssertion,
    ) -> Result<BoundSyncIdentity, BoundCredentialError> {
        let digest = assertion.key.digest()?;
        let expiration_ms = i64::try_from(assertion.expires_at_unix_ms)
            .map_err(|_| BoundCredentialError::Invalid)?;
        let row:Option<(Uuid,Uuid,Uuid,i64,bool,bool)>=sqlx::query_as("SELECT b.tenant_id,b.actor_id,b.device_id,b.binding_generation,
          NOT b.allowed OR NOT EXISTS(SELECT 1 FROM aequora_devices d WHERE d.tenant_id=b.tenant_id AND d.actor_id=b.actor_id AND d.device_id=b.device_id AND d.binding_generation=b.binding_generation AND d.status='active')
             OR EXISTS(SELECT 1 FROM aequora_admin_tenant_access t WHERE t.tenant_id=b.tenant_id AND t.mode='suspended'),
          $2<=floor(extract(epoch FROM clock_timestamp())*1000)::bigint FROM aequora_external_identity_bindings b WHERE digest=$1")
            .bind(digest.as_slice()).bind(expiration_ms).fetch_optional(self.pool()).await.map_err(|_|BoundCredentialError::Unavailable)?;
        let (tenant, actor, device, generation, revoked, expired) =
            row.ok_or(BoundCredentialError::Invalid)?;
        if revoked {
            return Err(BoundCredentialError::Revoked);
        }
        if expired {
            return Err(BoundCredentialError::Expired);
        }
        Ok(BoundSyncIdentity {
            auth: AuthContext {
                tenant_id: TenantId::from_uuid(tenant),
                actor_id: ActorId::from_uuid(actor),
                device_id: DeviceId::from_uuid(device),
            },
            binding_generation: u64::try_from(generation)
                .map_err(|_| BoundCredentialError::Unavailable)?,
        })
    }
}
