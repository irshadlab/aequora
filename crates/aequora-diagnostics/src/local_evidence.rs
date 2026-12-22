//! Tenant-bound current runtime and bounded flight-recorder diagnostic sources.
use super::{
    ClassifiedValue, DIAGNOSTIC_SECTION_SCHEMA_VERSION, DataClassification,
    DefaultDiagnosticSanitizer, DiagnosticError, DiagnosticEvent, DiagnosticEventKind,
    DiagnosticProvider, DiagnosticRecord, DiagnosticRequest, DiagnosticRing, DiagnosticRingLimits,
    DiagnosticSanitizer, DiagnosticSection, DiagnosticSectionId, DiagnosticSelector,
    DiagnosticValue, EvidenceConfidence, MAX_DETAIL_FIELDS, RuntimeInventory, TimeRange,
};
use aequora_types::{SyncScopeId, TenantId};
use async_trait::async_trait;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

/// Combines dedicated diagnostic providers by their supported section. Each
/// provider remains responsible for tenant scoping and exact selector semantics.
#[derive(Default)]
pub struct DiagnosticProviderRouter {
    sections: BTreeMap<DiagnosticSectionId, Arc<dyn DiagnosticProvider>>,
}

impl DiagnosticProviderRouter {
    /// # Errors
    /// Rejects duplicate section registration without replacing the existing provider.
    pub fn register(
        &mut self,
        section: DiagnosticSectionId,
        provider: Arc<dyn DiagnosticProvider>,
    ) -> Result<(), DiagnosticError> {
        if self.sections.contains_key(&section) {
            return Err(DiagnosticError::Provider(
                "duplicate diagnostic provider section".into(),
            ));
        }
        self.sections.insert(section, provider);
        Ok(())
    }
}

#[async_trait]
impl DiagnosticProvider for DiagnosticProviderRouter {
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(true)?;
        if !request.requested_sections.contains(&section) {
            return Err(DiagnosticError::InvalidSectionCount);
        }
        let provider = self.sections.get(&section).ok_or_else(|| {
            DiagnosticError::Provider("diagnostic provider section unavailable".into())
        })?;
        let result = provider.diagnostics(request, section).await?;
        if result.id != section {
            return Err(DiagnosticError::InvalidSectionCount);
        }
        DefaultDiagnosticSanitizer.sanitize(result, &request.policy)
    }
}

/// Bounded structured telemetry for exactly one tenant. Raw secret, restricted
/// and personal detail values are sanitized before they enter this recorder.
pub struct TenantFlightRecorder {
    tenant: TenantId,
    max_age_ms: u64,
    ring: Mutex<DiagnosticRing>,
}

impl TenantFlightRecorder {
    /// # Errors
    /// Rejects invalid tenant or ring limits.
    pub fn new(tenant: TenantId, limits: DiagnosticRingLimits) -> Result<Self, DiagnosticError> {
        if tenant.as_uuid().is_nil() {
            return Err(DiagnosticError::InvalidInventory);
        }
        Ok(Self {
            tenant,
            max_age_ms: limits.max_age_ms,
            ring: Mutex::new(DiagnosticRing::new(limits)?),
        })
    }

    /// Records a trusted host event. Five reserved fields are used for event
    /// identity and correlation metadata in the diagnostic record.
    ///
    /// # Errors
    /// Rejects a mismatched tenant, future event, or oversized details.
    pub fn record(
        &self,
        tenant: TenantId,
        mut event: DiagnosticEvent,
        now_unix_ms: u64,
    ) -> Result<(), DiagnosticError> {
        if tenant != self.tenant || event.occurred_at_unix_ms > now_unix_ms {
            return Err(DiagnosticError::InvalidTimeRange);
        }
        event.validate()?;
        if event.details.len() > MAX_DETAIL_FIELDS - 5
            || event.details.keys().any(|key| key.len() > 121)
        {
            return Err(DiagnosticError::LimitExceeded("flight recorder details"));
        }
        if event.occurred_at_unix_ms < now_unix_ms.saturating_sub(self.max_age_ms) {
            return Err(DiagnosticError::InvalidTimeRange);
        }
        for value in event.details.values_mut() {
            value.value = value.value.clone().sanitized(value.classification, false);
        }
        self.ring
            .lock()
            .map_err(|_| DiagnosticError::RegistryUnavailable)?
            .push(event)
    }

    /// Collects current trace or structured error records using a trusted host time.
    /// Multiple selectors of a category are alternatives; distinct categories
    /// must all match. Historical journal boundaries are not supported here.
    ///
    /// # Errors
    /// Rejects unrelated tenant/sections, unsupported selectors and disabled logs.
    pub fn collect_at(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
        now_unix_ms: u64,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(true)?;
        if request.tenant_id != self.tenant
            || !request.requested_sections.contains(&section)
            || !matches!(
                section,
                DiagnosticSectionId::Trace | DiagnosticSectionId::Logs
            )
            || request.boundary.is_some()
            || (section == DiagnosticSectionId::Logs && !request.policy.include_logs.is_included())
        {
            return Err(DiagnosticError::Provider(
                "flight recorder request denied".into(),
            ));
        }
        let mut operations = BTreeSet::new();
        let mut scopes = BTreeSet::new();
        let mut windows = Vec::new();
        for selector in &request.selectors {
            match selector {
                DiagnosticSelector::Operation(id) => {
                    operations.insert(*id);
                }
                DiagnosticSelector::Scope(id) => {
                    scopes.insert(*id);
                }
                DiagnosticSelector::TimeWindow(range) => windows.push(*range),
                _ => return Err(DiagnosticError::InvalidSelectorCount),
            }
        }
        let ring = self
            .ring
            .lock()
            .map_err(|_| DiagnosticError::RegistryUnavailable)?;
        let cutoff =
            now_unix_ms.saturating_sub(self.max_age_ms.min(request.policy.max_time_window_ms));
        let mut records = Vec::new();
        let mut truncated_records = 0_u64;
        for event in &ring.events {
            if event.occurred_at_unix_ms < cutoff
                || event.occurred_at_unix_ms > now_unix_ms
                || (section == DiagnosticSectionId::Logs
                    && event.kind != DiagnosticEventKind::Error)
                || (!operations.is_empty()
                    && event
                        .operation_id
                        .is_none_or(|id| !operations.contains(&id)))
                || (!scopes.is_empty() && event.scope_id.is_none_or(|id| !scopes.contains(&id)))
                || (!windows.is_empty()
                    && !windows
                        .iter()
                        .any(|range| within(*range, event.occurred_at_unix_ms)))
            {
                continue;
            }
            if records.len() >= request.policy.max_records_per_section as usize {
                truncated_records += 1;
                continue;
            }
            records.push(event_record(event)?);
        }
        DefaultDiagnosticSanitizer.sanitize(
            DiagnosticSection {
                id: section,
                schema_version: DIAGNOSTIC_SECTION_SCHEMA_VERSION,
                confidence: EvidenceConfidence::BestEffort,
                records,
                truncated_records,
            },
            &request.policy,
        )
    }
}

fn within(range: TimeRange, timestamp: u64) -> bool {
    timestamp >= range.start_unix_ms && timestamp <= range.end_unix_ms
}

fn operational(value: DiagnosticValue) -> ClassifiedValue {
    ClassifiedValue {
        classification: DataClassification::Operational,
        value,
    }
}

fn event_record(event: &DiagnosticEvent) -> Result<DiagnosticRecord, DiagnosticError> {
    let mut fields = BTreeMap::from([
        (
            "event_id".into(),
            operational(DiagnosticValue::Id(event.event_id.as_uuid())),
        ),
        (
            "occurred_at_ms".into(),
            operational(DiagnosticValue::Number(
                i64::try_from(event.occurred_at_unix_ms)
                    .map_err(|_| DiagnosticError::InvalidTimeRange)?,
            )),
        ),
    ]);
    for (name, id) in [
        (
            "operation_id",
            event.operation_id.map(aequora_types::OperationId::as_uuid),
        ),
        (
            "scope_id",
            event.scope_id.map(aequora_types::SyncScopeId::as_uuid),
        ),
        (
            "correlation_id",
            event
                .correlation_id
                .map(aequora_types::CorrelationId::as_uuid),
        ),
    ] {
        if let Some(id) = id {
            fields.insert(name.into(), operational(DiagnosticValue::Id(id)));
        }
    }
    for (key, value) in &event.details {
        fields.insert(format!("detail.{key}"), value.clone());
    }
    Ok(DiagnosticRecord {
        kind: format!("{:?}", event.kind),
        confidence: EvidenceConfidence::BestEffort,
        fields,
    })
}

#[async_trait]
impl DiagnosticProvider for TenantFlightRecorder {
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| DiagnosticError::InvalidTimeRange)?;
        self.collect_at(
            request,
            section,
            u64::try_from(now.as_millis()).map_err(|_| DiagnosticError::InvalidTimeRange)?,
        )
    }
}

/// Current runtime inventory for explicitly registered tenant scopes. The host
/// supplies operational build/capability metadata and the applicable scopes.
pub struct TenantRuntimeInventory {
    tenant: TenantId,
    scopes: BTreeSet<SyncScopeId>,
    records: Vec<DiagnosticRecord>,
}

impl TenantRuntimeInventory {
    /// # Errors
    /// Rejects missing identity, invalid inventory or entries exceeding the
    /// host's configured inventory record bound.
    pub fn new(
        tenant: TenantId,
        scopes: BTreeSet<SyncScopeId>,
        inventory: &RuntimeInventory,
        max_records: usize,
    ) -> Result<Self, DiagnosticError> {
        inventory.validate()?;
        if tenant.as_uuid().is_nil()
            || scopes.is_empty()
            || scopes.iter().any(|scope| scope.as_uuid().is_nil())
            || max_records == 0
            || inventory.protocol_version == 0
        {
            return Err(DiagnosticError::InvalidInventory);
        }
        let count = 1_usize
            .saturating_add(inventory.schema_versions.len())
            .saturating_add(inventory.capability_ids.len())
            .saturating_add(inventory.enabled_features.len());
        if count > max_records {
            return Err(DiagnosticError::LimitExceeded("runtime inventory records"));
        }
        let fields = inventory_build_fields(inventory)?;
        let mut records = vec![runtime_record("runtime-build", fields)];
        for (name, version) in &inventory.schema_versions {
            records.push(runtime_record(
                "runtime-schema",
                [
                    (
                        "schema".into(),
                        operational(DiagnosticValue::Text(name.clone())),
                    ),
                    (
                        "version".into(),
                        operational(DiagnosticValue::Number(i64::from(*version))),
                    ),
                ]
                .into(),
            ));
        }
        for capability in &inventory.capability_ids {
            records.push(runtime_record(
                "runtime-capability",
                [(
                    "capability_id".into(),
                    operational(DiagnosticValue::Number(i64::from(*capability))),
                )]
                .into(),
            ));
        }
        for feature in &inventory.enabled_features {
            records.push(runtime_record(
                "runtime-feature",
                [(
                    "feature".into(),
                    operational(DiagnosticValue::Text(feature.clone())),
                )]
                .into(),
            ));
        }
        // Validate field sizes at registration, independently of request limits.
        for record in &records {
            for value in record.fields.values() {
                value.value.validate()?;
            }
        }
        Ok(Self {
            tenant,
            scopes,
            records,
        })
    }
}

fn inventory_build_fields(
    inventory: &RuntimeInventory,
) -> Result<super::DiagnosticDetails, DiagnosticError> {
    let mut fields = BTreeMap::from([
        (
            "version".into(),
            operational(DiagnosticValue::Text(
                inventory.producer_build.version.clone(),
            )),
        ),
        (
            "build_id".into(),
            operational(DiagnosticValue::Text(
                inventory.producer_build.build_id.clone(),
            )),
        ),
        (
            "operating_system".into(),
            operational(DiagnosticValue::Text(inventory.operating_system.clone())),
        ),
        (
            "architecture".into(),
            operational(DiagnosticValue::Text(inventory.architecture.clone())),
        ),
        (
            "adapter_kind".into(),
            operational(DiagnosticValue::Text(inventory.adapter_kind.clone())),
        ),
        (
            "adapter_version".into(),
            operational(DiagnosticValue::Text(inventory.adapter_version.clone())),
        ),
        (
            "protocol_version".into(),
            operational(DiagnosticValue::Number(i64::from(
                inventory.protocol_version,
            ))),
        ),
    ]);
    if let Some(commit) = &inventory.producer_build.git_commit {
        fields.insert(
            "git_commit".into(),
            operational(DiagnosticValue::Text(commit.clone())),
        );
    }
    if let Some(epoch) = inventory.authority_epoch {
        fields.insert(
            "authority_epoch".into(),
            operational(DiagnosticValue::Number(
                i64::try_from(epoch.get()).map_err(|_| DiagnosticError::InvalidInventory)?,
            )),
        );
    }
    if let Some(generation) = inventory.config_generation {
        fields.insert(
            "config_generation".into(),
            operational(DiagnosticValue::Number(
                i64::try_from(generation).map_err(|_| DiagnosticError::InvalidInventory)?,
            )),
        );
    }
    if let Some(digest) = inventory.cargo_lock_digest {
        fields.insert(
            "cargo_lock_digest".into(),
            operational(DiagnosticValue::Digest(digest)),
        );
    }
    Ok(fields)
}

fn runtime_record(kind: &str, fields: super::DiagnosticDetails) -> DiagnosticRecord {
    DiagnosticRecord {
        kind: kind.into(),
        confidence: EvidenceConfidence::BestEffort,
        fields,
    }
}

#[async_trait]
impl DiagnosticProvider for TenantRuntimeInventory {
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(true)?;
        if request.tenant_id != self.tenant || section != DiagnosticSectionId::Runtime
            || !request.requested_sections.contains(&section) || request.boundary.is_some()
            || !request.selectors.iter().all(|selector| matches!(selector, DiagnosticSelector::Scope(scope) if self.scopes.contains(scope))) {
            return Err(DiagnosticError::Provider("runtime inventory request denied".into()));
        }
        let limit = request.policy.max_records_per_section as usize;
        let truncated_records = self.records.len().saturating_sub(limit) as u64;
        let records = self.records.iter().take(limit).cloned().collect();
        DefaultDiagnosticSanitizer.sanitize(
            DiagnosticSection {
                id: section,
                schema_version: DIAGNOSTIC_SECTION_SCHEMA_VERSION,
                confidence: EvidenceConfidence::BestEffort,
                records,
                truncated_records,
            },
            &request.policy,
        )
    }
}

/// Bounded, incident-specific metadata from an explicitly isolated replay sandbox.
/// Collection only reads previously recorded reports; it never executes replay.
pub struct TenantReplayEvidence {
    tenant: TenantId,
    max_incidents: usize,
    replay_slot: Mutex<()>,
    reports: Mutex<BTreeMap<super::IncidentId, (DiagnosticRequest, DiagnosticRecord)>>,
}

impl TenantReplayEvidence {
    /// # Errors
    /// Rejects invalid tenant identity or capacity.
    pub fn new(tenant: TenantId, max_incidents: usize) -> Result<Self, DiagnosticError> {
        if tenant.as_uuid().is_nil() || max_incidents == 0 || max_incidents > 4096 {
            return Err(DiagnosticError::InvalidLimits);
        }
        Ok(Self {
            tenant,
            max_incidents,
            replay_slot: Mutex::new(()),
            reports: Mutex::new(BTreeMap::new()),
        })
    }

    /// Executes replay in the supplied isolated sandbox and stores only derived
    /// metadata, bound to the exact incident request and historical boundary.
    /// # Errors
    /// Rejects unbound, unbounded, conflicting or production-attached replay.
    pub fn record_replay(
        &self,
        request: &DiagnosticRequest,
        sandbox: &mut dyn super::ReplaySandbox,
        manifest: &super::ReplayManifest,
        available_handler_version: &str,
    ) -> Result<(), DiagnosticError> {
        request.validate(true)?;
        if request.tenant_id != self.tenant
            || request.incident_id.as_uuid().is_nil()
            || !request
                .requested_sections
                .contains(&DiagnosticSectionId::Replay)
            || request.boundary.is_none()
            || manifest.handler_version.is_empty()
            || manifest.handler_version.len() > 128
            || available_handler_version.len() > 128
            || manifest.expected_plan_digest == [0; 32]
            || manifest.expected_outcome_digest == Some([0; 32])
            || manifest.faults.len() > 256
        {
            return Err(DiagnosticError::InvalidManifest);
        }
        if sandbox.is_production_attached() {
            return Err(DiagnosticError::ProductionReplayForbidden);
        }
        let total_delay = manifest
            .faults
            .iter()
            .try_fold(0_u64, |total, fault| match fault {
                super::FaultAction::DelayResponse { millis } => total.checked_add(*millis),
                _ => Some(total),
            })
            .ok_or(DiagnosticError::InvalidManifest)?;
        if total_delay > request.policy.max_time_window_ms {
            return Err(DiagnosticError::LimitExceeded("replay fault delay"));
        }
        let _replay_slot = self
            .replay_slot
            .try_lock()
            .map_err(|_| DiagnosticError::LimitExceeded("concurrent replay"))?;
        {
            let reports = self
                .reports
                .lock()
                .map_err(|_| DiagnosticError::RegistryUnavailable)?;
            if reports.contains_key(&request.incident_id) || reports.len() >= self.max_incidents {
                return Err(DiagnosticError::LimitExceeded(
                    "replay evidence capacity or duplicate incident",
                ));
            }
        }
        let report = super::replay_in_sandbox(sandbox, manifest, available_handler_version)?;
        let mut fields = BTreeMap::from([
            (
                "expected_plan_digest".into(),
                operational(DiagnosticValue::Digest(manifest.expected_plan_digest)),
            ),
            (
                "exact_handler".into(),
                operational(DiagnosticValue::Number(i64::from(report.exact_handler))),
            ),
            (
                "plan_matches".into(),
                operational(DiagnosticValue::Number(i64::from(report.plan_matches))),
            ),
            (
                "simulated_side_effects".into(),
                operational(DiagnosticValue::Number(
                    i64::try_from(report.simulated_side_effect_count)
                        .map_err(|_| DiagnosticError::InvalidManifest)?,
                )),
            ),
            (
                "fault_count".into(),
                operational(DiagnosticValue::Number(
                    i64::try_from(manifest.faults.len())
                        .map_err(|_| DiagnosticError::InvalidManifest)?,
                )),
            ),
        ]);
        if let Some(matches) = report.outcome_matches {
            fields.insert(
                "outcome_matches".into(),
                operational(DiagnosticValue::Number(i64::from(matches))),
            );
        }
        let record = DiagnosticRecord {
            kind: "isolated-replay-report".into(),
            confidence: EvidenceConfidence::Derived,
            fields,
        };
        let mut reports = self
            .reports
            .lock()
            .map_err(|_| DiagnosticError::RegistryUnavailable)?;
        reports.insert(request.incident_id, (request.clone(), record));
        Ok(())
    }
}

#[async_trait]
impl DiagnosticProvider for TenantReplayEvidence {
    async fn diagnostics(
        &self,
        request: &DiagnosticRequest,
        section: DiagnosticSectionId,
    ) -> Result<DiagnosticSection, DiagnosticError> {
        request.validate(true)?;
        if request.tenant_id != self.tenant
            || section != DiagnosticSectionId::Replay
            || !request.requested_sections.contains(&section)
        {
            return Err(DiagnosticError::InvalidSectionCount);
        }
        let reports = self
            .reports
            .lock()
            .map_err(|_| DiagnosticError::RegistryUnavailable)?;
        let (bound_request, record) = reports
            .get(&request.incident_id)
            .ok_or(DiagnosticError::RegistryUnavailable)?;
        if bound_request != request {
            return Err(DiagnosticError::PlanDigestMismatch);
        }
        let result = DiagnosticSection {
            id: section,
            schema_version: DIAGNOSTIC_SECTION_SCHEMA_VERSION,
            confidence: EvidenceConfidence::Derived,
            records: vec![record.clone()],
            truncated_records: 0,
        };
        DefaultDiagnosticSanitizer.sanitize(result, &request.policy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BuildIdentity, DiagnosticEventId, DiagnosticPolicy, IncidentId};
    use aequora_types::OperationId;

    fn event(
        scope: SyncScopeId,
        operation: OperationId,
        at: u64,
        kind: DiagnosticEventKind,
    ) -> DiagnosticEvent {
        DiagnosticEvent {
            event_id: DiagnosticEventId::new(),
            kind,
            occurred_at_unix_ms: at,
            scope_id: Some(scope),
            operation_id: Some(operation),
            correlation_id: None,
            details: [
                (
                    "secret".into(),
                    ClassifiedValue {
                        classification: DataClassification::Secret,
                        value: DiagnosticValue::Text("fixture secret".into()),
                    },
                ),
                (
                    "personal".into(),
                    ClassifiedValue {
                        classification: DataClassification::Personal,
                        value: DiagnosticValue::Text("fixture personal".into()),
                    },
                ),
            ]
            .into(),
        }
    }
    fn request(
        tenant: TenantId,
        scope: SyncScopeId,
        section: DiagnosticSectionId,
    ) -> DiagnosticRequest {
        DiagnosticRequest {
            tenant_id: tenant,
            incident_id: IncidentId::new(),
            selectors: vec![DiagnosticSelector::Scope(scope)],
            requested_sections: [section].into(),
            boundary: None,
            policy: DiagnosticPolicy::support_minimal(),
        }
    }
    struct ReplayFixture {
        production: bool,
        calls: usize,
    }
    impl crate::ReplaySandbox for ReplayFixture {
        fn replay(
            &mut self,
            _: &crate::ReplayManifest,
        ) -> Result<crate::ReplayOutcome, DiagnosticError> {
            self.calls += 1;
            Ok(crate::ReplayOutcome {
                plan_digest: [1; 32],
                outcome_digest: [2; 32],
                simulated_side_effects: Vec::new(),
            })
        }
        fn is_production_attached(&self) -> bool {
            self.production
        }
    }
    #[test]
    fn replay_evidence_is_isolated_bounded_and_bound_to_exact_incident()
    -> Result<(), DiagnosticError> {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let provider = TenantReplayEvidence::new(tenant, 1)?;
        let mut query = request(tenant, scope, DiagnosticSectionId::Replay);
        query.boundary = Some(crate::BundleBoundary {
            authority_epoch: aequora_types::AuthorityEpoch::INITIAL,
            journal_sequence: aequora_types::Sequence(1),
        });
        let manifest = crate::ReplayManifest {
            level: crate::ReproductionLevel::ProtocolReplay,
            seed: 1,
            handler_version: "v1".into(),
            expected_plan_digest: [1; 32],
            expected_outcome_digest: Some([2; 32]),
            faults: vec![crate::FaultAction::DropResponse],
        };
        let mut sandbox = ReplayFixture {
            production: true,
            calls: 0,
        };
        assert!(
            provider
                .record_replay(&query, &mut sandbox, &manifest, "v1")
                .is_err()
        );
        assert_eq!(sandbox.calls, 0);
        sandbox.production = false;
        provider.record_replay(&query, &mut sandbox, &manifest, "v1")?;
        let result = ready(provider.diagnostics(&query, DiagnosticSectionId::Replay))?;
        assert_eq!(result.records.len(), 1);
        assert_eq!(result.confidence, EvidenceConfidence::Derived);
        assert_eq!(sandbox.calls, 1);
        assert!(
            provider
                .record_replay(&query, &mut sandbox, &manifest, "v1")
                .is_err()
        );
        let mut changed = query.clone();
        changed.selectors = vec![DiagnosticSelector::Scope(SyncScopeId::new())];
        assert!(ready(provider.diagnostics(&changed, DiagnosticSectionId::Replay)).is_err());
        changed = query.clone();
        changed.tenant_id = TenantId::new();
        assert!(ready(provider.diagnostics(&changed, DiagnosticSectionId::Replay)).is_err());
        changed = query;
        changed.incident_id = IncidentId::new();
        assert!(
            provider
                .record_replay(&changed, &mut sandbox, &manifest, "v1")
                .is_err()
        );
        assert_eq!(sandbox.calls, 1);
        Ok(())
    }
    #[test]
    fn flight_recorder_scopes_filters_sanitizes_and_bounds_current_evidence()
    -> Result<(), DiagnosticError> {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let operation = OperationId::new();
        let recorder = TenantFlightRecorder::new(
            tenant,
            DiagnosticRingLimits {
                max_events: 8,
                max_bytes: 4096,
                max_age_ms: 100,
            },
        )?;
        assert!(
            recorder
                .record(
                    TenantId::new(),
                    event(scope, operation, 10, DiagnosticEventKind::Error),
                    10
                )
                .is_err()
        );
        recorder.record(
            tenant,
            event(scope, operation, 10, DiagnosticEventKind::Error),
            10,
        )?;
        recorder.record(
            tenant,
            event(scope, operation, 20, DiagnosticEventKind::SyncStarted),
            20,
        )?;
        recorder.record(
            tenant,
            event(
                SyncScopeId::new(),
                operation,
                30,
                DiagnosticEventKind::Error,
            ),
            30,
        )?;
        let mut query = request(tenant, scope, DiagnosticSectionId::Trace);
        query
            .selectors
            .push(DiagnosticSelector::Operation(operation));
        query.policy.max_records_per_section = 1;
        let section = recorder.collect_at(&query, DiagnosticSectionId::Trace, 30)?;
        assert_eq!(section.records.len(), 1);
        assert_eq!(section.truncated_records, 1);
        assert_eq!(
            section.records[0].fields["detail.secret"].value,
            DiagnosticValue::Redacted
        );
        assert!(matches!(
            section.records[0].fields["detail.personal"].value,
            DiagnosticValue::Digest(_)
        ));
        assert_eq!(
            recorder
                .collect_at(&query, DiagnosticSectionId::Trace, 200)?
                .records
                .len(),
            0
        );
        query.requested_sections = [DiagnosticSectionId::Logs].into();
        assert!(
            recorder
                .collect_at(&query, DiagnosticSectionId::Logs, 30)
                .is_err()
        );
        query.policy = DiagnosticPolicy::support_standard();
        query
            .selectors
            .push(DiagnosticSelector::TimeWindow(TimeRange {
                start_unix_ms: 0,
                end_unix_ms: 15,
            }));
        assert_eq!(
            recorder
                .collect_at(&query, DiagnosticSectionId::Logs, 30)?
                .records
                .len(),
            1
        );
        query.tenant_id = TenantId::new();
        assert!(
            recorder
                .collect_at(&query, DiagnosticSectionId::Logs, 30)
                .is_err()
        );
        Ok(())
    }

    fn ready<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(result) => result,
            std::task::Poll::Pending => panic!("fixture provider unexpectedly pending"),
        }
    }

    #[test]
    fn runtime_inventory_router_denies_unknown_scopes_and_duplicates() -> Result<(), DiagnosticError>
    {
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let inventory = RuntimeInventory {
            producer_build: BuildIdentity {
                version: "1".into(),
                git_commit: None,
                build_id: "build".into(),
            },
            operating_system: "linux".into(),
            architecture: "fixture".into(),
            adapter_kind: "postgres".into(),
            adapter_version: "80".into(),
            protocol_version: 1,
            schema_versions: [("schema".into(), 1)].into(),
            capability_ids: [1].into(),
            authority_epoch: None,
            config_generation: None,
            cargo_lock_digest: None,
            enabled_features: ["fixture".into()].into(),
        };
        assert!(TenantRuntimeInventory::new(tenant, [scope].into(), &inventory, 1).is_err());
        let provider = Arc::new(TenantRuntimeInventory::new(
            tenant,
            [scope].into(),
            &inventory,
            4,
        )?);
        let mut router = DiagnosticProviderRouter::default();
        router.register(DiagnosticSectionId::Runtime, provider.clone())?;
        assert!(
            router
                .register(DiagnosticSectionId::Runtime, provider)
                .is_err()
        );
        let mut query = request(tenant, scope, DiagnosticSectionId::Runtime);
        query.policy.max_records_per_section = 2;
        let evidence = ready(router.diagnostics(&query, DiagnosticSectionId::Runtime))?;
        assert_eq!(evidence.records.len(), 2);
        assert_eq!(evidence.truncated_records, 2);
        query.selectors = [DiagnosticSelector::Scope(SyncScopeId::new())].into();
        assert!(ready(router.diagnostics(&query, DiagnosticSectionId::Runtime)).is_err());
        query.requested_sections = [DiagnosticSectionId::Trace].into();
        assert!(ready(router.diagnostics(&query, DiagnosticSectionId::Trace)).is_err());
        Ok(())
    }
}
