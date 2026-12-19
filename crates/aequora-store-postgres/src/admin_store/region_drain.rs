//! Reviewed regional replica routing and region-pinned job admission drains.
use super::{
    AdminAuditEventKind, AdminBlockingRuntime, AdminError, AdminOperationRecord,
    AdminOperationStatus, AdminResultCode, ConfigGeneration, PostgresAdminStore,
    consumer_status::executed, db_error, load_live_plan, lock_operation, require_audit,
};
use aequora_authority::admin::{
    AdminAction, AdminCommand, AdminTarget, ExecutionResult, SafetySnapshot,
};
use aequora_protocol::region::RegionalDrainPolicy;
use aequora_types::RegionId;
use sqlx::{Postgres, Transaction, types::Uuid};
use std::collections::BTreeSet;

pub(crate) const MIGRATION_0065: &str = r"
CREATE TABLE aequora_admin_region_topology (
 singleton boolean PRIMARY KEY CHECK(singleton),
 authority_id uuid NOT NULL,
 authority_epoch bigint NOT NULL CHECK(authority_epoch>0),
 generation bigint NOT NULL CHECK(generation>0),
 primary_region integer NOT NULL,
 regions integer[] NOT NULL CHECK(primary_region=ANY(regions))
);
CREATE TABLE aequora_admin_drained_regions (
 region_id integer PRIMARY KEY CHECK(region_id BETWEEN 0 AND 65535),
 operation_id uuid NOT NULL UNIQUE REFERENCES aequora_admin_operations,
 action_digest bytea NOT NULL CHECK(octet_length(action_digest)=32),
 source_generation bigint NOT NULL CHECK(source_generation>0)
);
";

type Topology = (Uuid, i64, i64, i32, Vec<i32>);
async fn topology(tx: &mut Transaction<'_, Postgres>) -> Result<Option<Topology>, AdminError> {
    sqlx::query_as("SELECT authority_id,authority_epoch,generation,primary_region,regions FROM aequora_admin_region_topology WHERE singleton=TRUE FOR UPDATE")
        .fetch_optional(&mut **tx).await.map_err(db_error)
}
async fn serialize_admission(tx: &mut Transaction<'_, Postgres>) -> Result<(), AdminError> {
    sqlx::query("UPDATE aequora_authority_write_fence SET tenant_policy_revision=tenant_policy_revision+1 WHERE singleton=TRUE")
        .execute(&mut **tx).await.map_err(db_error)?;
    Ok(())
}
async fn drained(tx: &mut Transaction<'_, Postgres>, region: i32) -> Result<bool, AdminError> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM aequora_admin_drained_regions WHERE region_id=$1)",
    )
    .bind(region)
    .fetch_one(&mut **tx)
    .await
    .map_err(db_error)
}
fn parts(command: &AdminCommand) -> Result<(RegionId, i64), AdminError> {
    let AdminCommand::DrainRegion { target } = command else {
        return Err(AdminError::InvalidTarget);
    };
    let (region, revision) = target.id.split_once(':').ok_or(AdminError::InvalidTarget)?;
    let region = RegionId::new(region.parse().map_err(|_| AdminError::InvalidTarget)?);
    let revision = revision
        .parse::<i64>()
        .map_err(|_| AdminError::InvalidTarget)?;
    if target.kind != "postgres-region-drain"
        || target.tenant_id.is_some()
        || revision <= 0
        || target.id != format!("{region}:{revision}")
    {
        return Err(AdminError::InvalidTarget);
    }
    Ok((region, revision))
}
fn target(region: RegionId, generation: i64) -> AdminTarget {
    AdminTarget {
        kind: "postgres-region-drain".into(),
        tenant_id: None,
        id: format!("{region}:{generation}"),
    }
}
impl<R: AdminBlockingRuntime> PostgresAdminStore<R> {
    /// Records the trusted deployment topology for the current authority timeline.
    /// Drained regions remain fenced across topology refreshes.
    /// # Errors
    /// Rejects unknown or drained primary regions, stale authority and storage failure.
    pub fn observe_region_topology(
        &self,
        primary: RegionId,
        regions: &BTreeSet<RegionId>,
    ) -> Result<(), AdminError> {
        if !regions.contains(&primary) {
            return Err(AdminError::InvalidTarget);
        }
        let primary = i32::from(primary.get());
        let regions: Vec<_> = regions.iter().map(|r| i32::from(r.get())).collect();
        self.runtime.wait(async{
            let mut tx=self.transaction().await?;
            serialize_admission(&mut tx).await?;
            if drained(&mut tx,primary).await?{return Err(AdminError::UnsafeOperation);}
            let epoch=i64::try_from(self.authority.epoch.get()).map_err(|_|AdminError::StoreContract)?;
            let current=topology(&mut tx).await?;
            let generation=match current{
                Some((id,old_epoch,generation,old_primary,old_regions))=>{
                    if id==self.authority.authority_id.as_uuid()&&old_epoch==epoch&&old_primary==primary&&old_regions==regions{return Ok(());}
                    generation.checked_add(1).ok_or(AdminError::GenerationExhausted)?
                },
                None=>1,
            };
            sqlx::query("INSERT INTO aequora_admin_region_topology VALUES(TRUE,$1,$2,$3,$4,$5) ON CONFLICT(singleton) DO UPDATE SET authority_id=EXCLUDED.authority_id,authority_epoch=EXCLUDED.authority_epoch,generation=EXCLUDED.generation,primary_region=EXCLUDED.primary_region,regions=EXCLUDED.regions")
                .bind(self.authority.authority_id.as_uuid()).bind(epoch).bind(generation).bind(primary).bind(regions).execute(&mut *tx).await.map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(())
        })
    }
    async fn current_topology(
        &self,
        tx: &mut Transaction<'_, Postgres>,
    ) -> Result<Topology, AdminError> {
        let row = topology(tx)
            .await?
            .ok_or(AdminError::PostconditionNotVerified)?;
        if row.0 != self.authority.authority_id.as_uuid()
            || u64::try_from(row.1).ok() != Some(self.authority.epoch.get())
        {
            return Err(AdminError::PlanStale);
        }
        Ok(row)
    }
    async fn eligible_region(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        region: RegionId,
    ) -> Result<i64, AdminError> {
        let row = self.current_topology(tx).await?;
        let value = i32::from(region.get());
        if row.3 == value || !row.4.contains(&value) || drained(tx, value).await? {
            return Err(AdminError::UnsafeOperation);
        }
        Ok(row.2)
    }
    /// Returns a reviewed non-writer region drain target.
    /// # Errors
    /// Rejects stale topology, the writer region, unknown or already drained regions.
    pub fn region_drain_target(&self, region: RegionId) -> Result<AdminTarget, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            Ok(target(region, self.eligible_region(&mut tx, region).await?))
        })
    }
    fn drain_snapshot(&self, generation: i64) -> Result<SafetySnapshot, AdminError> {
        let generation = u64::try_from(generation).map_err(|_| AdminError::StoreContract)?;
        Ok(SafetySnapshot {
            authority_epoch: self.authority.epoch,
            policy_generation: ConfigGeneration::new(generation)?,
            governance_generation: 1,
            target_version: generation,
        })
    }
    pub(super) fn region_drain_safety_snapshot(
        &self,
        command: &AdminCommand,
    ) -> Result<SafetySnapshot, AdminError> {
        let (region, generation) = parts(command)?;
        if self.region_drain_target(region)? != *command.target() {
            return Err(AdminError::PlanStale);
        }
        self.drain_snapshot(generation)
    }
    pub(super) fn execute_region_drain(
        &self,
        action: &AdminAction,
    ) -> Result<ExecutionResult, AdminError> {
        let (region, generation) = parts(&action.command)?;
        let id = action.admin_operation_id;
        let digest = action.digest()?;
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let record = lock_operation(&mut tx, id).await?;
            if record.action != *action || record.payload_digest != digest {
                return Err(AdminError::StoreContract);
            }
            if receipt(&mut tx, &record).await? {
                return Ok(executed(AdminResultCode::IdempotentReplay));
            }
            if record.status != AdminOperationStatus::Executing {
                return Err(AdminError::StoreContract);
            }
            require_audit(&mut tx, id, AdminAuditEventKind::Executing).await?;
            serialize_admission(&mut tx).await?;
            if self.eligible_region(&mut tx, region).await? != generation {
                return Err(AdminError::PlanStale);
            }
            let plan = load_live_plan(&mut tx, &record).await?;
            let bytes = postcard::to_allocvec(&action.command)
                .map_err(|_| AdminError::CanonicalEncoding)?;
            if plan.action_digest != *blake3::hash(&bytes).as_bytes() {
                return Err(AdminError::PlanDigestMismatch);
            }
            if plan.safety_snapshot != self.drain_snapshot(generation)? {
                return Err(AdminError::PlanStale);
            }
            sqlx::query("INSERT INTO aequora_admin_drained_regions VALUES($1,$2,$3,$4)")
                .bind(i32::from(region.get()))
                .bind(id.as_uuid())
                .bind(digest.as_slice())
                .bind(generation)
                .execute(&mut *tx)
                .await
                .map_err(db_error)?;
            let next = generation
                .checked_add(1)
                .ok_or(AdminError::GenerationExhausted)?;
            sqlx::query(
                "UPDATE aequora_admin_region_topology SET generation=$1 WHERE singleton=TRUE",
            )
            .bind(next)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
            tx.commit().await.map_err(db_error)?;
            Ok(executed(AdminResultCode::Applied))
        })
    }
    /// Reads the current durable replica-routing drain policy.
    /// # Errors
    /// Rejects stale topology or unavailable storage.
    pub fn regional_drain_policy(&self) -> Result<RegionalDrainPolicy, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            let row = self.current_topology(&mut tx).await?;
            let values: Vec<i32> =
                sqlx::query_scalar("SELECT region_id FROM aequora_admin_drained_regions")
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_error)?;
            let regions = values
                .into_iter()
                .map(|value| {
                    u16::try_from(value)
                        .map(RegionId::new)
                        .map_err(|_| AdminError::StoreContract)
                })
                .collect::<Result<_, _>>()?;
            Ok(RegionalDrainPolicy {
                authority_id: self.authority.authority_id,
                authority_epoch: self.authority.epoch,
                generation: u64::try_from(row.2).map_err(|_| AdminError::StoreContract)?,
                regions,
            })
        })
    }
    pub(super) fn verifies_region_drain_completion(
        &self,
        record: &AdminOperationRecord,
    ) -> Result<bool, AdminError> {
        self.runtime.wait(async {
            let mut tx = self.transaction().await?;
            receipt(&mut tx, record).await
        })
    }
}
async fn receipt(
    tx: &mut Transaction<'_, Postgres>,
    record: &AdminOperationRecord,
) -> Result<bool, AdminError> {
    let (region, generation) = parts(&record.action.command)?;
    if record.action.digest()? != record.payload_digest {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM aequora_admin_drained_regions WHERE region_id=$1 AND operation_id=$2 AND action_digest=$3 AND source_generation=$4)")
        .bind(i32::from(region.get())).bind(record.action.admin_operation_id.as_uuid()).bind(record.payload_digest.as_slice()).bind(generation).fetch_one(&mut **tx).await.map_err(db_error)
}
