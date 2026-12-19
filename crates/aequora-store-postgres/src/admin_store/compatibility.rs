//! Reviewed compatibility policy publication and historical completion receipts.

use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::compat::{
    CompatibilityPolicy, FleetCapabilities, SupportStatus, canonical_registry,
};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};

pub(crate) const MIGRATION_0061: &str = r"
CREATE TABLE aequora_admin_compatibility_fence (
    singleton boolean PRIMARY KEY CHECK(singleton),
    generation bigint NOT NULL CHECK(generation>=0),
    fleet bytea CHECK(octet_length(fleet)<=262144),
    fleet_digest bytea CHECK(octet_length(fleet_digest)=32),
    CHECK ((fleet IS NULL)=(fleet_digest IS NULL))
);
INSERT INTO aequora_admin_compatibility_fence(singleton,generation) VALUES (TRUE,0);
CREATE TABLE aequora_admin_compatibility_candidates (
    policy_digest bytea NOT NULL CHECK(octet_length(policy_digest)=32),
    fleet_digest bytea NOT NULL CHECK(octet_length(fleet_digest)=32),
    policy bytea NOT NULL CHECK(octet_length(policy)<=262144),
    fleet bytea NOT NULL CHECK(octet_length(fleet)<=262144),
    PRIMARY KEY(policy_digest,fleet_digest)
);
CREATE TABLE aequora_admin_compatibility_history (
    generation bigint PRIMARY KEY CHECK(generation>0),
    operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations,
    action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
    policy_digest bytea NOT NULL,
    fleet_digest bytea NOT NULL,
    FOREIGN KEY(policy_digest,fleet_digest) REFERENCES aequora_admin_compatibility_candidates
);
";

/// Immutable publication evidence. Fleet observations are supplied by the authenticated host.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PublishedCompatibilityPolicy {
    pub policy: CompatibilityPolicy,
    pub fleet: FleetCapabilities,
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, AdminError> {
    let bytes = postcard::to_allocvec(value).map_err(|_| AdminError::CanonicalEncoding)?;
    if bytes.len() > aequora_authority::admin::MAX_DYNAMIC_POLICY_BYTES {
        return Err(AdminError::InvalidTarget);
    }
    Ok(bytes)
}

fn validate(candidate: &PublishedCompatibilityPolicy) -> Result<(), AdminError> {
    let fleet = &candidate.fleet;
    let common = fleet.common_serving_capabilities();
    let nodes = fleet
        .nodes
        .iter()
        .map(|node| node.node_id)
        .collect::<std::collections::BTreeSet<_>>();
    if nodes.len() != fleet.nodes.len()
        || fleet.nodes.iter().any(|node| node.build_number == 0)
        || !candidate.policy.enabled_capabilities.is_subset(&common)
    {
        return Err(AdminError::PostconditionNotVerified);
    }
    candidate
        .policy
        .validate(Some(&common))
        .map_err(|_| AdminError::PostconditionNotVerified)?;
    let registry = canonical_registry().map_err(|_| AdminError::StoreContract)?;
    if candidate.policy.protocols.supported.iter().any(|version| {
        !registry
            .protocols
            .iter()
            .any(|entry| entry.version == *version && entry.status != SupportStatus::Removed)
    }) || candidate.policy.capability_requirements.keys().any(|id| {
        !registry
            .capabilities
            .iter()
            .any(|entry| entry.id == *id && entry.status != SupportStatus::Removed)
    }) || candidate.policy.enabled_capabilities.iter().any(|id| {
        !registry.capabilities.iter().any(|entry| {
            entry.id == *id
                && entry.status != SupportStatus::Removed
                && (!entry.requirement.is_required()
                    || candidate
                        .policy
                        .capability_requirements
                        .get(id)
                        .is_some_and(|kind| kind.is_required()))
        })
    }) {
        return Err(AdminError::PostconditionNotVerified);
    }
    Ok(())
}

type Digests = ([u8; 32], [u8; 32]);

fn decode_candidate(
    policy: &[u8],
    fleet: &[u8],
    digests: Digests,
) -> Result<PublishedCompatibilityPolicy, AdminError> {
    if blake3::hash(policy).as_bytes() != &digests.0 || blake3::hash(fleet).as_bytes() != &digests.1
    {
        return Err(AdminError::StoreContract);
    }
    let candidate = PublishedCompatibilityPolicy {
        policy: postcard::from_bytes(policy).map_err(|_| AdminError::StoreContract)?,
        fleet: postcard::from_bytes(fleet).map_err(|_| AdminError::StoreContract)?,
    };
    // Historical evidence is immutable; current registry validation is performed
    // at planning, publication and runtime reload.
    Ok(candidate)
}

async fn lock_generation(tx: &mut Transaction<'_, Postgres>) -> Result<i64, AdminError> {
    sqlx::query_scalar(
        "SELECT generation FROM aequora_admin_compatibility_fence WHERE singleton=TRUE FOR UPDATE",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)
}

async fn observed_fleet(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<(FleetCapabilities, [u8; 32]), AdminError> {
    let (bytes, digest): (Option<Vec<u8>>, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT fleet,fleet_digest FROM aequora_admin_compatibility_fence WHERE singleton=TRUE",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)?;
    let (Some(bytes), Some(digest)) = (bytes, digest) else {
        return Err(AdminError::PostconditionNotVerified);
    };
    let digest: [u8; 32] = digest.try_into().map_err(|_| AdminError::StoreContract)?;
    if blake3::hash(&bytes).as_bytes() != &digest {
        return Err(AdminError::StoreContract);
    }
    Ok((
        postcard::from_bytes(&bytes).map_err(|_| AdminError::StoreContract)?,
        digest,
    ))
}

async fn require_observed_fleet(
    tx: &mut Transaction<'_, Postgres>,
    expected: [u8; 32],
) -> Result<(), AdminError> {
    if observed_fleet(tx).await?.1 != expected {
        return Err(AdminError::PlanStale);
    }
    Ok(())
}

async fn load_candidate(
    tx: &mut Transaction<'_, Postgres>,
    digests: Digests,
) -> Result<PublishedCompatibilityPolicy, AdminError> {
    let (policy,fleet):(Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT policy,fleet FROM aequora_admin_compatibility_candidates WHERE policy_digest=$1 AND fleet_digest=$2")
        .bind(digests.0.as_slice()).bind(digests.1.as_slice()).fetch_optional(&mut **tx).await.map_err(db_error)?
        .ok_or(AdminError::InvalidTarget)?;
    decode_candidate(&policy, &fleet, digests)
}

impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    fn compatibility_target(&self, generation: i64, fleet_digest: [u8; 32]) -> AdminTarget {
        AdminTarget {
            kind: "postgres-compatibility-policy".into(),
            tenant_id: None,
            id: format!(
                "{}:{}:{generation}:{}",
                self.authority.authority_id,
                self.authority.epoch.get(),
                hex::encode(fleet_digest)
            ),
        }
    }

    fn compatibility_parts(&self, command: &AdminCommand) -> Result<(i64, Digests), AdminError> {
        let AdminCommand::UpdateCompatibility {
            target,
            policy_digest,
        } = command
        else {
            return Err(AdminError::InvalidTarget);
        };
        let mut parts = target.id.split(':');
        let _ = parts.next().ok_or(AdminError::InvalidTarget)?;
        let _ = parts.next().ok_or(AdminError::InvalidTarget)?;
        let generation = parts
            .next()
            .ok_or(AdminError::InvalidTarget)?
            .parse::<i64>()
            .map_err(|_| AdminError::InvalidTarget)?;
        let fleet: [u8; 32] = hex::decode(parts.next().ok_or(AdminError::InvalidTarget)?)
            .map_err(|_| AdminError::InvalidTarget)?
            .try_into()
            .map_err(|_| AdminError::InvalidTarget)?;
        if generation < 0 || self.compatibility_target(generation, fleet) != *target {
            return Err(AdminError::PlanStale);
        }
        Ok((generation, (*policy_digest, fleet)))
    }

    fn compatibility_snapshot(&self, generation: i64) -> Result<SafetySnapshot, AdminError> {
        let generation = u64::try_from(generation).map_err(|_| AdminError::PlanStale)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::new(generation.max(1))?,
            governance_generation: 1,
            target_version: generation,
        })
    }

    /// Records the authenticated host's latest complete serving-fleet observation.
    /// Membership changes must be recorded before admitting changed serving paths.
    /// # Errors
    /// Rejects oversized or unavailable observations.
    pub fn observe_compatibility_fleet(&self, fleet: &FleetCapabilities) -> Result<(), AdminError> {
        let bytes = encode(fleet)?;
        let digest = blake3::hash(&bytes);
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            lock_generation(&mut tx).await?;
            sqlx::query("UPDATE aequora_admin_compatibility_fence SET fleet=$1,fleet_digest=$2 WHERE singleton=TRUE")
                .bind(bytes).bind(digest.as_bytes().as_slice()).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }

    /// Stages a bounded candidate and the host's fleet observation, returning the exact reviewed command.
    /// Staging does not publish policy. The host must authenticate fleet observations.
    /// # Errors
    /// Rejects stale generation, invalid registry/fleet capability data and storage errors.
    pub fn stage_compatibility_policy(
        &self,
        policy: CompatibilityPolicy,
        fleet: FleetCapabilities,
    ) -> Result<AdminCommand, AdminError> {
        let candidate = PublishedCompatibilityPolicy { policy, fleet };
        validate(&candidate)?;
        let policy = encode(&candidate.policy)?;
        let fleet = encode(&candidate.fleet)?;
        let digests = (
            *blake3::hash(&policy).as_bytes(),
            *blake3::hash(&fleet).as_bytes(),
        );
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let head=lock_generation(&mut tx).await?;
            require_observed_fleet(&mut tx,digests.1).await?;
            next_generation(head,&candidate)?;
            sqlx::query("INSERT INTO aequora_admin_compatibility_candidates VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING")
                .bind(digests.0.as_slice()).bind(digests.1.as_slice()).bind(policy).bind(fleet).execute(&mut *tx).await.map_err(db_error)?;
            if load_candidate(&mut tx,digests).await?!=candidate{return Err(AdminError::StoreContract);}
            tx.commit().await.map_err(db_error)?;
            Ok(AdminCommand::UpdateCompatibility{target:self.compatibility_target(head,digests.1),policy_digest:digests.0})
        })
    }

    /// Reads the most recently published verified compatibility policy for host runtime reload.
    /// # Errors
    /// Rejects corrupt evidence and storage failures.
    pub fn current_compatibility_policy(
        &self,
    ) -> Result<Option<PublishedCompatibilityPolicy>, AdminError> {
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            let head=lock_generation(&mut tx).await?;
            if head==0{return Ok(None);}
            let (policy,fleet):(Vec<u8>,Vec<u8>)=sqlx::query_as("SELECT policy_digest,fleet_digest FROM aequora_admin_compatibility_history WHERE generation=$1")
                .bind(head).fetch_one(&mut *tx).await.map_err(db_error)?;
            let digests=(policy.try_into().map_err(|_|AdminError::StoreContract)?,fleet.try_into().map_err(|_|AdminError::StoreContract)?);
            let candidate=load_candidate(&mut tx,digests).await?;
            if i64::try_from(candidate.policy.generation.0).ok()!=Some(head){return Err(AdminError::StoreContract);}
            let (fleet,_)=observed_fleet(&mut tx).await?;
            validate(&PublishedCompatibilityPolicy{policy:candidate.policy.clone(),fleet})?;
            Ok(Some(candidate))
        })
    }

    pub(super) fn compatibility_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (head, digests) = self.compatibility_parts(command)?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            if lock_generation(&mut tx).await? != head {
                return Err(AdminError::PlanStale);
            }
            require_observed_fleet(&mut tx, digests.1).await?;
            let candidate = load_candidate(&mut tx, digests).await?;
            validate(&candidate)?;
            next_generation(head, &candidate)?;
            self.compatibility_snapshot(head)
        })
    }

    pub(super) fn execute_compatibility(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (head, digests) = self.compatibility_parts(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action != *action || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            if receipt_matches(&mut tx, &record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            if lock_generation(&mut tx).await? != head {
                return Err(AdminError::PlanStale);
            }
            require_observed_fleet(&mut tx, digests.1).await?;
            let candidate = load_candidate(&mut tx, digests).await?;
            validate(&candidate)?;
            let next = next_generation(head, &candidate)?;
            let plan = load_live_plan(&mut tx, &record).await?;
            if plan.action_digest != *blake3::hash(&encode(&action.command)?).as_bytes() {
                return Err(AdminError::PlanDigestMismatch);
            }
            if plan.safety_snapshot != self.compatibility_snapshot(head)? {
                return Err(AdminError::PlanStale);
            }
            sqlx::query("INSERT INTO aequora_admin_compatibility_history VALUES($1,$2,$3,$4,$5)")
                .bind(next)
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(digests.0.as_slice())
                .bind(digests.1.as_slice())
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            sqlx::query(
                "UPDATE aequora_admin_compatibility_fence SET generation=$1 WHERE singleton=TRUE",
            )
            .bind(next)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }

    pub(super) fn verifies_compatibility_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt_matches(&mut tx, record).await
        })
    }
}

fn next_generation(head: i64, candidate: &PublishedCompatibilityPolicy) -> Result<i64, AdminError> {
    let next = head.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
    if i64::try_from(candidate.policy.generation.0).ok() != Some(next) {
        return Err(AdminError::PlanStale);
    }
    Ok(next)
}

async fn receipt_matches(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let AdminCommand::UpdateCompatibility {
        target,
        policy_digest,
    } = &record.action.command
    else {
        return Ok(false);
    };
    let mut parts = target.id.rsplit(':');
    let fleet: [u8; 32] = hex::decode(parts.next().ok_or(AdminError::InvalidTarget)?)
        .map_err(|_| AdminError::InvalidTarget)?
        .try_into()
        .map_err(|_| AdminError::InvalidTarget)?;
    let head = parts
        .next()
        .ok_or(AdminError::InvalidTarget)?
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    let generation = head.checked_add(1).ok_or(AdminError::GenerationExhausted)?;
    let exists:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_compatibility_history WHERE generation=$1 AND operation_id=$2 AND action_digest=$3 AND policy_digest=$4 AND fleet_digest=$5)")
        .bind(generation).bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(policy_digest.as_slice()).bind(fleet.as_slice())
        .fetch_one(&mut **tx).await.map_err(db_error)?;
    if !exists {
        return Ok(false);
    }
    Ok(next_generation(head, &load_candidate(tx, (*policy_digest, fleet)).await?)? == generation)
}
