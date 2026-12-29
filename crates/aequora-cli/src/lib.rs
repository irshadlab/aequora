//! Application composition for the `aequora` command-line client.

pub mod cli_core;

pub mod devtools;

pub mod inspect;

use crate::cli_core::{
    CliErrorEnvelope, CliExitCode, CliRequest, ErrorCode, MachineEnvelope, OutputFormat,
    RetryClass, render_machine,
};
use aequora_authority::admin::{ADMIN_API_VERSION, AdminAction, AdminListenerPolicy};
use aequora_authority::migration::{
    CanonicalExport, CutoverBlocker, CutoverEvidence, ExportError, ExportLimits, ImportJob,
    verify_cutover,
};
use aequora_authority::{
    AuthorityController, AuthorityError, AuthorityPromotionPlan, AuthorityPromotionPolicy,
    AuthorityState, CheckpointComparison, JournalCheckpoint, PromotionEvidence,
    RecoveryVerification, compare_checkpoints,
};
use aequora_config::{
    AdapterCapabilities, ConfigSource, RawDeploymentConfig, diff_effective, explain_setting,
};
use aequora_deployment::{DeploymentDescriptor, DeploymentError};
use aequora_diagnostics::{
    DiagnosticError, DiagnosticPolicy, IncidentBundleManifest, OperationExplanationInput,
    explain_operation,
};
use aequora_observability::{INITIAL_METRICS, ObservabilityConfig};
use aequora_protocol::bootstrap::{BootstrapError, BootstrapJob, SnapshotManifest};
use aequora_protocol::compat::{
    ClientHello, CompatibilityError, CompatibilityPolicy, CompatibilityRegistry,
    CompatibilityResult, ServerAuthorityContext, SupportStatus, canonical_registry, negotiate,
};
use aequora_protocol::feed::{ConsumerRegistration, FEED_INVARIANTS, FeedError};
use aequora_protocol::integrity::{
    CURRENT_HASH_SCHEMA, CURRENT_INTEGRITY_GENERATION, IntegrityError, IntegritySnapshot,
    PartitionScheme, RepairPlan,
};
use aequora_protocol::legacy::{
    BridgeHealth, CutoverReadiness, CutoverVerification, LegacyMigrationManifest,
    LegacyRetirementManifest, LegacySystemManifest, ShadowMatch, ShadowResult,
};
use aequora_protocol::queue::{
    CompactionPlan as QueueCompactionPlan, MutationMutability, OptimizationRegistry, QueueEntry,
    QueueError, plan_compaction,
};
use aequora_protocol::region::{
    AuthorityLocation, RegionError, RegionalReadRequest, RegionalRouter, RegionalRouterConfig,
    ReplicaObservation,
};
use aequora_release::productization::{
    DecisionCheck, GaReadinessManifest, ProductizationError, V1Scope,
};
use aequora_release::{CryptoTimestamp, ReleaseError, ReleaseTrustStore, SignedReleaseManifest};
use aequora_security::policy::ConfigGeneration;
use aequora_security::{
    ATTACKER_CLASSES, SECURITY_ASSETS, SECURITY_INVARIANTS, SecurityError, SecurityPolicy,
    TRUST_BOUNDARIES,
};
use aequora_store::{
    AdapterCompatibilityError, AdapterManifest, AdapterRequirements, ProductionAdapterPair,
};
use aequora_store_postgres::POSTGRES_ADAPTER_MANIFEST;
use aequora_store_sqlite::SQLITE_ADAPTER_MANIFEST;
use aequora_store_stoolap::STOOLAP_ADAPTER_MANIFEST;
use aequora_supply_chain::{DependencyPolicy, ReleaseEvidence, SbomDocument, SupplyChainError};
use aequora_testkit::benchkit::{
    BenchmarkError, BenchmarkResult, MetricDirection, RegressionPolicy, compare,
};
use aequora_testkit::certification::verification::{
    Qualification, QualityGateManifest, VerificationError, VerificationReport,
};
use aequora_testkit::certification::{
    CertificationArtifact, CertificationRequest, ConformanceDomain, ConformanceError,
    REFERENCE_TESTS, markdown_report,
};
use aequora_testkit::loadgen::LoadGenerator;
use aequora_testkit::model::{
    ClientId, ExploreError, FailureTrace, Model, ModelAction, ModelCorrelationId, ModelEntityId,
    ModelError, ModelOperation, ModelOperationId, ReplayError, SearchBounds, explore,
};
use aequora_types::schema::{SchemaError, SchemaRegistry};
use aequora_workload::{WorkloadError, WorkloadSpec};
use std::{
    collections::BTreeMap,
    env,
    ffi::OsString,
    fs::{self, File},
    io::{self, Read},
    path::Path,
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

/// Parses process arguments, executes one typed command, renders its result, and returns a stable
/// exit category.
#[must_use]
pub fn run_main() -> ExitCode {
    let raw_arguments = env::args_os().collect::<Vec<_>>();
    let parsed = match CliRequest::parse_os(raw_arguments.iter().cloned()) {
        Ok(parsed) => parsed,
        Err(error) => {
            let output_hint = output_format_hint(raw_arguments.get(1..).unwrap_or_default());
            if output_hint == OutputFormat::Human {
                eprintln!("aequora: {error}");
            } else {
                let envelope = CliErrorEnvelope::new(
                    ErrorCode::InvalidUsage,
                    RetryClass::Never,
                    "invalid command usage or configuration",
                );
                match render_machine(output_hint, &envelope) {
                    Ok(rendered) => eprintln!("{rendered}"),
                    Err(render_error) => eprintln!("aequora: {render_error}"),
                }
            }
            return ExitCode::from(CliExitCode::UsageOrConfiguration as u8);
        }
    };
    if let (
        OutputFormat::Human,
        cli_core::Command::Invoke {
            name: cli_core::CommandName::Conform,
            arguments,
        },
    ) = (parsed.global.output, &parsed.command)
    {
        return conform_main(arguments);
    }
    match execute(&parsed.command) {
        Ok(output) => {
            if parsed.global.output == OutputFormat::Human {
                println!("{output}");
            } else {
                let envelope = MachineEnvelope::new(command_name(&parsed), output);
                match render_machine(parsed.global.output, &envelope) {
                    Ok(rendered) => println!("{rendered}"),
                    Err(error) => {
                        eprintln!("aequora: {error}");
                        return ExitCode::from(CliExitCode::OperationFailed as u8);
                    }
                }
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            if parsed.global.output == OutputFormat::Human {
                eprintln!("aequora: {error}");
            } else {
                let envelope = machine_error(&error);
                match render_machine(parsed.global.output, &envelope) {
                    Ok(rendered) => eprintln!("{rendered}"),
                    Err(render_error) => eprintln!("aequora: {render_error}"),
                }
            }
            ExitCode::from(machine_error(&error).exit_code() as u8)
        }
    }
}

fn output_format_hint(arguments: &[OsString]) -> OutputFormat {
    arguments
        .iter()
        .enumerate()
        .find_map(|(index, argument)| {
            let argument = argument.to_str()?;
            if argument == "--output" {
                return arguments.get(index + 1)?.to_str()?.parse().ok();
            }
            argument.strip_prefix("--output=")?.parse().ok()
        })
        .unwrap_or(OutputFormat::Human)
}

fn command_name(request: &CliRequest) -> &'static str {
    match &request.command {
        crate::cli_core::Command::Help => "help",
        crate::cli_core::Command::Invoke { name, .. } => name.as_str(),
    }
}

fn machine_error(error: &CliError) -> CliErrorEnvelope {
    match error {
        CliError::Usage(_)
        | CliError::UnknownAdapter(_)
        | CliError::UnknownProfile(_)
        | CliError::InvalidPackageName(_)
        | CliError::MissingParent(_) => CliErrorEnvelope::new(
            ErrorCode::InvalidUsage,
            RetryClass::Never,
            "invalid command usage or configuration",
        ),
        CliError::Compatibility(_) | CliError::ProtocolCompatibility(_) => CliErrorEnvelope::new(
            ErrorCode::Incompatible,
            RetryClass::Never,
            "compatibility verification failed",
        ),
        CliError::Conformance(_)
        | CliError::Verification(_)
        | CliError::ReleaseBlocked(_)
        | CliError::Schema(_)
        | CliError::SchemaRon(_)
        | CliError::TraceRon(_)
        | CliError::IntegrityRon(_)
        | CliError::QueueRon(_)
        | CliError::Model(_)
        | CliError::Explore(_)
        | CliError::Replay(_)
        | CliError::SupplyChain(_)
        | CliError::Productization(_) => CliErrorEnvelope::new(
            ErrorCode::ValidationFailed,
            RetryClass::Never,
            "validation or conformance failed",
        ),
        _ => CliErrorEnvelope::new(
            ErrorCode::OperationFailed,
            RetryClass::InspectBeforeRetry,
            "operation failed; inspect safe diagnostics before retrying",
        ),
    }
}

#[cfg(test)]
fn command(arguments: impl IntoIterator<Item = String>) -> Result<String, CliError> {
    let request =
        CliRequest::parse(arguments).map_err(|error| CliError::Usage(error.to_string()))?;
    execute(&request.command)
}

fn execute(command: &cli_core::Command) -> Result<String, CliError> {
    use cli_core::CommandName;

    let cli_core::Command::Invoke { name, arguments } = command else {
        return Ok(help());
    };
    let mut arguments = arguments.iter().map(String::as_str);
    match name {
        CommandName::Version => version(arguments.next().is_some()),
        CommandName::Completions => {
            let shell = arguments
                .next()
                .and_then(|value| value.parse::<clap_complete::Shell>().ok())
                .ok_or_else(|| {
                    CliError::Usage(
                        "aequora completions <bash|elvish|fish|powershell|zsh>".to_owned(),
                    )
                })?;
            let mut output = Vec::new();
            clap_complete::generate(
                shell,
                &mut cli_core::argument_schema(),
                "aequora",
                &mut output,
            );
            String::from_utf8(output).map_err(|error| CliError::Usage(error.to_string()))
        }
        CommandName::Man => {
            let mut output = Vec::new();
            clap_mangen::Man::new(cli_core::argument_schema()).render(&mut output)?;
            String::from_utf8(output).map_err(|error| CliError::Usage(error.to_string()))
        }
        CommandName::Doctor => doctor(arguments.next(), arguments.next()),
        CommandName::Diagnostics => diagnostics_command(arguments.next(), arguments.next()),
        CommandName::Inspect => inspect(arguments.next(), arguments.next()),
        CommandName::Verify => verify(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Init => initialize(arguments.next(), arguments.next()),
        CommandName::Integrity => integrity(arguments.next(), arguments.next()),
        CommandName::Queue => queue(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Import => {
            migration_command(arguments.next(), arguments.next(), arguments.next())
        }
        CommandName::Bootstrap => bootstrap_command(arguments.next(), arguments.next()),
        CommandName::Authority => {
            authority_command(arguments.next(), arguments.next(), arguments.next())
        }
        CommandName::Region => region_command(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Compat => compat_command(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Compatibility => compatibility_command(arguments.next(), arguments.next()),
        CommandName::Conform => conform_command(arguments.next(), arguments.next()),
        CommandName::Admin => admin_command(arguments.next(), arguments.next()),
        CommandName::Incident => {
            incident_command(arguments.next(), arguments.next(), arguments.next())
        }
        CommandName::Security => security_command(arguments.next(), arguments.next()),
        CommandName::Feed => feed_command(arguments.next(), arguments.next()),
        CommandName::Legacy => legacy_command(arguments.next(), arguments.next()),
        CommandName::Config => config_command(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Release => release_command(
            arguments.next(),
            arguments.next(),
            arguments.next(),
            arguments.next(),
        ),
        CommandName::Bench => bench_command(arguments.next(), arguments.next(), arguments.next()),
        CommandName::Load => load_command(arguments.next(), arguments.next()),
        CommandName::Capacity => capacity_command(arguments.next(), arguments.next()),
        CommandName::Deps => deps_command(arguments.next(), arguments.next(), arguments.next()),
        CommandName::SupplyChain => supply_chain_command(
            arguments.next(),
            arguments.next(),
            arguments.next(),
            arguments.next(),
        ),
        other => Err(CliError::Usage(format!(
            "unknown command {other:?}; run `aequora help`"
        ))),
    }
}

fn help() -> String {
    format!(
        "{}\naequora doctor deployment <descriptor.ron>\naequora diagnostics summary\naequora diagnostics metrics\naequora diagnostics trace <trace-id>\naequora release verify <manifest.ron> <trust.ron> <artifact-directory>\naequora release readiness <readiness.ron>\naequora release v1-scope <scope.ron>\naequora compatibility check [registry.ron]\naequora verify release <quality-gates.ron>\naequora verify report <verification-report.ron>\naequora verify replay <model-failure.ron>\naequora bench list\naequora bench compare <baseline.ron> <candidate.ron>\naequora bench report <result.ron>\naequora load run <workload.ron>\naequora capacity estimate <workload.ron>\naequora completions <shell>\naequora man\naequora deps verify <policy.ron>\naequora deps explain <crate> <policy.ron>\naequora supply-chain summary <policy.ron>\naequora supply-chain sbom <policy.ron> <sbom.ron>\naequora supply-chain verify <policy.ron> <sbom.ron> <release-evidence.ron>",
        base_help()
    )
}

fn policy_at_current_time(path: &str) -> Result<DependencyPolicy, CliError> {
    let policy: DependencyPolicy = read_ron(path, 16 * 1024 * 1024)?;
    policy.validate(current_unix_seconds()?)?;
    Ok(policy)
}

fn current_unix_seconds() -> Result<u64, CliError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CliError::ReleaseClock)
        .map(|duration| duration.as_secs())
}

fn deps_command(
    action: Option<&str>,
    first: Option<&str>,
    second: Option<&str>,
) -> Result<String, CliError> {
    match (action, first, second) {
        (Some("verify"), Some(policy_path), None) => {
            let policy = policy_at_current_time(policy_path)?;
            Ok(format!(
                "dependency policy: valid reviewed={} tier2_or_tier3={} exceptions={} risk_acceptances={}",
                policy.dependencies.len(),
                policy
                    .dependencies
                    .iter()
                    .filter(|dependency| dependency.risk >= aequora_supply_chain::RiskTier::Tier2)
                    .count(),
                policy.exceptions.len(),
                policy.risk_acceptances.len(),
            ))
        }
        (Some("explain"), Some(package), Some(policy_path)) => {
            let policy = policy_at_current_time(policy_path)?;
            let dependency = policy.dependency(package).ok_or_else(|| {
                CliError::SupplyChain(SupplyChainError::UnreviewedDependency(package.to_owned()))
            })?;
            Ok(format!(
                "dependency: {}\nclass: {:?}\nrisk: {:?}\nlicense: {}\nsource: {}\nowner: {}\ncapability: {}\nreplacement: {}\nnative_code: {}\nbuild_script: {}\nproc_macro: {}",
                dependency.package,
                dependency.class,
                dependency.risk,
                dependency.license_expression,
                dependency.source,
                dependency.owner,
                dependency.capability,
                dependency.replacement,
                dependency.native_code,
                dependency.build_script,
                dependency.proc_macro,
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora deps <verify <policy.ron>|explain <crate> <policy.ron>>".to_owned(),
        )),
    }
}

fn supply_chain_command(
    action: Option<&str>,
    policy_path: Option<&str>,
    sbom_path: Option<&str>,
    evidence_path: Option<&str>,
) -> Result<String, CliError> {
    let policy_path = policy_path.ok_or_else(|| {
        CliError::Usage(
            "usage: aequora supply-chain <summary|sbom|verify> <policy.ron> ...".to_owned(),
        )
    })?;
    let policy = policy_at_current_time(policy_path)?;
    match (action, sbom_path, evidence_path) {
        (Some("summary"), None, None) => Ok(format!(
            "supply-chain: policy-valid\nreviewed_dependencies: {}\napproved_sources: {}\nexceptions: {}\nrisk_acceptances: {}",
            policy.dependencies.len(),
            policy.approved_sources.len(),
            policy.exceptions.len(),
            policy.risk_acceptances.len(),
        )),
        (Some("sbom"), Some(sbom_path), None) => {
            let sbom: SbomDocument = read_ron(sbom_path, 64 * 1024 * 1024)?;
            sbom.validate(&policy)?;
            Ok(format!(
                "sbom: valid\nartifact: {}\nprofile: {:?}\ncomponents: {}\nbuild: {}",
                sbom.artifact,
                sbom.profile,
                sbom.components.len(),
                sbom.build_id,
            ))
        }
        (Some("verify"), Some(sbom_path), Some(evidence_path)) => {
            let sbom: SbomDocument = read_ron(sbom_path, 64 * 1024 * 1024)?;
            let evidence: ReleaseEvidence = read_ron(evidence_path, 16 * 1024 * 1024)?;
            sbom.validate(&policy)?;
            evidence.validate()?;
            evidence.verify_sbom(&sbom)?;
            Ok(format!(
                "supply-chain: verified\nartifact: {}\nbuild: {}\nsource: {}\noffline_after_staging: true\nsigning_credentials_isolated: true",
                sbom.artifact, sbom.build_id, sbom.source_commit,
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora supply-chain <summary <policy.ron>|sbom <policy.ron> <sbom.ron>|verify <policy.ron> <sbom.ron> <release-evidence.ron>>".to_owned(),
        )),
    }
}

const BUILT_IN_WORKLOADS: [&str; 8] = [
    "generic_small/v1",
    "generic_medium/v1",
    "school_standard/v1",
    "finance_append_only/v1",
    "mobile_offline/v1",
    "reconnect_storm/v1",
    "hot_tenant/v1",
    "bootstrap_large/v1",
];

fn bench_command(
    action: Option<&str>,
    first_path: Option<&str>,
    second_path: Option<&str>,
) -> Result<String, CliError> {
    match (action, first_path, second_path) {
        (Some("list"), None, None) => Ok(BUILT_IN_WORKLOADS.join("\n")),
        (Some("report"), Some(path), None) => {
            let result: BenchmarkResult = read_benchmark_ron(path)?;
            result.validate()?;
            Ok(format!(
                "benchmark: {}\nscenario: {}\ngoodput: {}\np99_micros: {}\ncorrectness: passed\nenvironment: bound",
                result.manifest.benchmark_id.as_str(),
                result.manifest.scenario.as_str(),
                result.counters.goodput,
                result.latency.p99_micros,
            ))
        }
        (Some("compare"), Some(baseline_path), Some(candidate_path)) => {
            let baseline: BenchmarkResult = read_benchmark_ron(baseline_path)?;
            let candidate: BenchmarkResult = read_benchmark_ron(candidate_path)?;
            let comparison = compare(
                &baseline,
                &candidate,
                &RegressionPolicy {
                    direction: MetricDirection::LowerIsBetter,
                    warning_basis_points: 500,
                    failure_basis_points: 1_000,
                    minimum_samples: 30,
                    maximum_noise_basis_points: 100,
                },
            )?;
            Ok(format!(
                "benchmark: {}\ndecision: {:?}\nsignificance: {:?}\ndelta_basis_points: {}",
                comparison.benchmark_id.as_str(),
                comparison.decision,
                comparison.significance,
                comparison.delta_basis_points,
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora bench <list|report <result.ron>|compare <baseline.ron> <candidate.ron>>"
                .to_owned(),
        )),
    }
}

fn load_command(action: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    if action != Some("run") {
        return Err(CliError::Usage(
            "usage: aequora load run <workload.ron>".to_owned(),
        ));
    }
    let path = path.ok_or_else(|| CliError::Usage("workload path is required".to_owned()))?;
    let workload = read_workload(path)?;
    let generator = LoadGenerator::new(workload.clone())?;
    Ok(format!(
        "load plan validated: {}\noffered_operations: {}\nmaximum_in_flight: {}\nmaximum_queue_depth: {}\nproduction_target: denied by default\nexecution: supply an explicitly authorized runtime adapter",
        workload.scenario.as_str(),
        workload.total_offered_operations(),
        workload.maximum_in_flight,
        workload.maximum_queue_depth,
    ) + if generator.preserves_offered_load() {
        "\nload_model: open"
    } else {
        "\nload_model: closed"
    })
}

fn capacity_command(action: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    if action != Some("estimate") {
        return Err(CliError::Usage(
            "usage: aequora capacity estimate <workload.ron>".to_owned(),
        ));
    }
    let path = path.ok_or_else(|| CliError::Usage("workload path is required".to_owned()))?;
    let workload = read_workload(path)?;
    Ok(format!(
        "scenario: {}\nevidence: Unknown\ncertified: false\nmeasured_sustainable_capacity: Unknown\nrecommended_topology: Not Yet Certified\nplanning_offered_load: {} operations over {} seconds",
        workload.scenario.as_str(),
        workload.total_offered_operations(),
        workload.duration_seconds,
    ))
}

fn read_workload(path: &str) -> Result<WorkloadSpec, CliError> {
    let bytes = read_bounded(Path::new(path), 1024 * 1024)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| CliError::BenchmarkEncoding)?;
    let workload =
        ron::from_str(text).map_err(|error| CliError::BenchmarkRon(error.to_string()))?;
    Ok(workload)
}

fn read_benchmark_ron<T: serde::de::DeserializeOwned>(path: &str) -> Result<T, CliError> {
    let bytes = read_bounded(Path::new(path), 16 * 1024 * 1024)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| CliError::BenchmarkEncoding)?;
    ron::from_str(text).map_err(|error| CliError::BenchmarkRon(error.to_string()))
}

fn diagnostics_command(action: Option<&str>, identity: Option<&str>) -> Result<String, CliError> {
    match (action, identity) {
        (Some("summary"), None) => Ok(format!(
            "observability status: configured\nexport: {:?}\nqueue_capacity: {}\nbatch_size: {}\nmetric_series_budget: {}\nforensic_truth: ledger,journal,audit,jobs,authority-metadata",
            ObservabilityConfig::PRODUCTION.export,
            ObservabilityConfig::PRODUCTION.queue_capacity,
            ObservabilityConfig::PRODUCTION.batch_size,
            ObservabilityConfig::PRODUCTION.maximum_metric_series,
        )),
        (Some("metrics"), None) => Ok(INITIAL_METRICS
            .iter()
            .map(|metric| format!("{} {:?}", metric.name(), metric.kind()))
            .collect::<Vec<_>>()
            .join("\n")),
        (Some("trace"), Some(trace_id)) => {
            let _ = trace_id.parse::<u128>().map_err(|_| {
                CliError::Usage("trace ID must be an unsigned 128-bit integer".to_owned())
            })?;
            Ok(format!(
                "trace lookup: best-effort trace {trace_id} is not present in the local process snapshot\nfallback: query durable operation ledger, journal, audit, jobs, and authority metadata"
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora diagnostics <summary|metrics|trace <trace-id>>".to_owned(),
        )),
    }
}

fn base_help() -> &'static str {
    "global: --output human|json|ron --color auto|always|never --log-format human|json --log-level <level> --trace-id <id>\naequora version [--verbose]\naequora doctor adapters\naequora inspect adapters\naequora inspect adapter <stoolap|sqlite|postgresql>\naequora verify pair <local> <authority>\naequora verify export <artifact.postcard> <schema.ron>\naequora verify model\naequora verify trace <failure.ron>\naequora integrity status\naequora integrity verify <snapshot.ron>\naequora integrity explain <repair-plan.ron>\naequora queue status <entries.ron>\naequora queue verify <entries.ron>\naequora queue compact <entries.ron> <registry.ron>\naequora queue explain <plan.ron>\naequora import plan <artifact.postcard> <schema.ron>\naequora import validate <artifact.postcard> <schema.ron>\naequora import status <job.ron>\naequora import cutover <evidence.ron>\naequora import explain\naequora bootstrap inspect <manifest.ron>\naequora bootstrap status <job.ron>\naequora bootstrap explain\naequora authority status <state.ron>\naequora authority readiness <evidence.ron>\naequora authority promote <plan.ron>\naequora authority demote <state.ron>\naequora authority restore-plan <state.ron>\naequora authority recover <state.ron> --new-epoch\naequora authority verify <verification.ron>\naequora authority fork-check <local.ron> <peer.ron>\naequora authority explain\naequora region status <topology.ron>\naequora region route <topology.ron> <request.ron>\naequora region explain\naequora compat show\naequora compat matrix\naequora compat deprecated\naequora compat check-client <hello.ron> <policy.ron>\naequora compat registry [registry.ron]\naequora conform run <request.ron>\naequora conform storage|protocol|client|server\naequora conform report <artifact.ron>\naequora conform verify <artifact.ron>\naequora admin capabilities\naequora admin validate-listener <policy.ron>\naequora admin inspect-action <action.ron>\naequora admin explain\naequora incident inspect <manifest.ron> <policy.ron>\naequora incident explain-operation <input.ron>\naequora incident explain\naequora security show\naequora security validate <policy.ron>\naequora security explain\naequora feed show\naequora feed validate <consumer.ron>\naequora feed explain\naequora legacy discover <system-manifest.ron>\naequora legacy map-verify <migration-manifest.ron>\naequora legacy bridge-status <health.ron>\naequora legacy shadow-report <results.ron>\naequora legacy cutover-plan <readiness.ron>\naequora legacy verify <verification.ron>\naequora legacy retire <retirement-manifest.ron>\naequora config check <config.ron>\naequora config effective <config.ron>\naequora config explain <setting>\naequora config diff <current.ron> <candidate.ron>\naequora init <new-directory> <client|server>"
}

fn release_command(
    action: Option<&str>,
    manifest_path: Option<&str>,
    trust_path: Option<&str>,
    artifact_directory: Option<&str>,
) -> Result<String, CliError> {
    const USAGE: &str = "usage: aequora release <verify <manifest.ron> <trust.ron> <artifact-directory>|readiness <readiness.ron>|v1-scope <scope.ron>>";
    if action == Some("readiness") {
        let path = manifest_path.ok_or_else(|| CliError::Usage(USAGE.to_owned()))?;
        if trust_path.is_some() || artifact_directory.is_some() {
            return Err(CliError::Usage(USAGE.to_owned()));
        }
        let manifest: GaReadinessManifest = read_ron(path, 8 * 1024 * 1024)?;
        let decision = manifest.evaluate()?;
        return Ok(format!(
            "readiness: eligible={} release={} blocking_gates={} blocking_defects={} blocking_risks={} blocking_milestones={} exact_candidate={} upgrades={} reviews={} writes=0",
            decision.is_eligible(),
            manifest.release_id,
            decision.blocking_gates.len(),
            decision.blocking_defects.len(),
            decision.blocking_risks.len(),
            decision.blocking_milestones.len(),
            decision.exact_candidate_artifact == DecisionCheck::Satisfied,
            decision.upgrade_evidence == DecisionCheck::Satisfied,
            decision.readiness_reviews == DecisionCheck::Satisfied,
        ));
    }
    if action == Some("v1-scope") {
        let path = manifest_path.ok_or_else(|| CliError::Usage(USAGE.to_owned()))?;
        if trust_path.is_some() || artifact_directory.is_some() {
            return Err(CliError::Usage(USAGE.to_owned()));
        }
        let scope: V1Scope = read_ron(path, 2 * 1024 * 1024)?;
        scope.validate()?;
        return Ok(format!(
            "v1-scope: frozen authority={:?} transport={:?} official_local={} conditional_local={} writes=0",
            scope.authority,
            scope.transport,
            scope.official_local_adapters.len(),
            scope.conditional_local_adapters.len(),
        ));
    }
    if action != Some("verify") {
        return Err(CliError::Usage(USAGE.to_owned()));
    }
    let manifest_path = manifest_path.ok_or_else(|| CliError::Usage(USAGE.to_owned()))?;
    let trust_path = trust_path.ok_or_else(|| CliError::Usage(USAGE.to_owned()))?;
    let artifact_directory = artifact_directory.ok_or_else(|| CliError::Usage(USAGE.to_owned()))?;
    let manifest_bytes = read_bounded(Path::new(manifest_path), 8 * 1024 * 1024)?;
    let trust_bytes = read_bounded(Path::new(trust_path), 1024 * 1024)?;
    let manifest: SignedReleaseManifest =
        ron::from_str(std::str::from_utf8(&manifest_bytes).map_err(|_| CliError::ReleaseEncoding)?)
            .map_err(|error| CliError::ReleaseRon(error.to_string()))?;
    let trust: ReleaseTrustStore =
        ron::from_str(std::str::from_utf8(&trust_bytes).map_err(|_| CliError::ReleaseEncoding)?)
            .map_err(|error| CliError::ReleaseRon(error.to_string()))?;
    let unix_seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| CliError::ReleaseClock)?
        .as_secs();
    let now = CryptoTimestamp(i64::try_from(unix_seconds).map_err(|_| CliError::ReleaseClock)?);
    manifest.verify_manifest(&trust, now)?;
    let root = Path::new(artifact_directory);
    for descriptor in &manifest.manifest.artifact_set {
        let maximum = usize::try_from(descriptor.size)
            .map_err(|_| CliError::Release(ReleaseError::InvalidManifest("artifact too large")))?;
        let bytes = read_bounded(&root.join(&descriptor.name), maximum)?;
        descriptor.verify(&bytes, &trust, now)?;
    }
    Ok(format!(
        "release: verified id={} version={} artifacts={} source={} build={}",
        manifest.manifest.release_id,
        manifest.manifest.release_version,
        manifest.manifest.artifact_set.len(),
        manifest.manifest.provenance.git_commit,
        manifest.manifest.provenance.build_id,
    ))
}

fn config_capabilities() -> AdapterCapabilities {
    AdapterCapabilities {
        authoritative_transactions: true,
        local_atomicity: true,
        snapshot_generation_swap: true,
    }
}

fn load_effective_config(path: &str) -> Result<aequora_config::EffectiveConfig, CliError> {
    let bytes = read_bounded(Path::new(path), 8 * 1024 * 1024)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| CliError::ConfigEncoding)?;
    RawDeploymentConfig::from_ron(text, config_capabilities())?
        .effective(
            ConfigGeneration(1),
            BTreeMap::from([(
                "document".to_owned(),
                ConfigSource::BaseRon(path.to_owned()),
            )]),
        )
        .map_err(Into::into)
}

fn config_command(
    action: Option<&str>,
    first: Option<&str>,
    second: Option<&str>,
) -> Result<String, CliError> {
    match action {
        Some("check") if second.is_none() => {
            let path = first.ok_or_else(|| {
                CliError::Usage("usage: aequora config check <config.ron>".to_owned())
            })?;
            let config = load_effective_config(path)?;
            Ok(format!(
                "config: ok schema=1 generation={} digest={} environment={:?}",
                config.generation.0, config.digest, config.environment
            ))
        }
        Some("effective") if second.is_none() => {
            let path = first.ok_or_else(|| {
                CliError::Usage("usage: aequora config effective <config.ron>".to_owned())
            })?;
            load_effective_config(path)?
                .sanitized_ron()
                .map_err(Into::into)
        }
        Some("explain") if second.is_none() => {
            let key = first.ok_or_else(|| {
                CliError::Usage("usage: aequora config explain <setting>".to_owned())
            })?;
            let setting = explain_setting(key)
                .ok_or_else(|| CliError::Usage(format!("unknown configuration setting {key:?}")))?;
            Ok(format!(
                "{}: {} default={} allowed={} mutability={:?} sensitive={} safety={}",
                setting.key,
                setting.meaning,
                setting.default,
                setting.allowed,
                setting.mutability,
                setting.sensitive,
                setting.safety
            ))
        }
        Some("diff") => {
            let current = first.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora config diff <current.ron> <candidate.ron>".to_owned(),
                )
            })?;
            let candidate = second.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora config diff <current.ron> <candidate.ron>".to_owned(),
                )
            })?;
            let changes = diff_effective(
                &load_effective_config(current)?,
                &load_effective_config(candidate)?,
            );
            if changes.is_empty() {
                Ok("config diff: no semantic changes".to_owned())
            } else {
                Ok(changes
                    .into_iter()
                    .map(|change| format!("{}={:?}", change.key, change.class))
                    .collect::<Vec<_>>()
                    .join("\n"))
            }
        }
        _ => Err(CliError::Usage(
            "usage: aequora config <check|effective|explain|diff> ...".to_owned(),
        )),
    }
}

fn version(verbose: bool) -> Result<String, CliError> {
    if verbose {
        let registry = canonical_registry()?;
        return Ok(format!(
            "aequora-cli={}\ncommit={}\ntarget={}-{}\nrust-msrv={}\nprotocol-generation={}\nregistry-generation={}\nstore-format=adapter-versioned\nconfiguration-schema=1\nprofile-version=registry-governed",
            env!("CARGO_PKG_VERSION"),
            option_env!("AEQUORA_BUILD_COMMIT").unwrap_or("unknown"),
            env::consts::ARCH,
            env::consts::OS,
            env!("CARGO_PKG_RUST_VERSION"),
            registry
                .protocols
                .iter()
                .map(|entry| entry.version.0)
                .max()
                .unwrap_or(0),
            registry.registry_generation,
        ));
    }
    Ok(format!(
        "aequora-cli={} commit={} target={}-{} features=static-toolchain protocol=registry-governed",
        env!("CARGO_PKG_VERSION"),
        option_env!("AEQUORA_BUILD_COMMIT").unwrap_or("unknown"),
        env::consts::ARCH,
        env::consts::OS,
    ))
}

fn compatibility_command(action: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    if action != Some("check") {
        return Err(CliError::Usage(
            "usage: aequora compatibility check [registry.ron]".to_owned(),
        ));
    }
    let registry = match path {
        Some(path) => read_ron::<CompatibilityRegistry>(path, 2 * 1024 * 1024)?,
        None => canonical_registry()?,
    };
    registry.validate()?;
    Ok(format!(
        "compatibility: compatible registry-generation={} protocols={} operations={} writes=0",
        registry.registry_generation,
        registry.protocols.len(),
        registry.operations.len(),
    ))
}

fn conform_main(arguments: &[String]) -> ExitCode {
    match conform_command(
        arguments.first().map(String::as_str),
        arguments.get(1).map(String::as_str),
    ) {
        Ok(output) => {
            println!("{output}");
            if output.contains("result=Failed") {
                ExitCode::from(1)
            } else if output.contains("result=Unsupported") {
                ExitCode::from(3)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            eprintln!("aequora: {error}");
            match error {
                CliError::Conformance(ConformanceError::UnsupportedFormat) => ExitCode::from(3),
                CliError::Conformance(_) => ExitCode::from(1),
                _ => ExitCode::from(2),
            }
        }
    }
}

fn conform_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("run") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora conform run <request.ron>".to_owned())
            })?;
            let artifact = read_ron::<CertificationRequest>(path, 16 * 1024 * 1024)?.execute()?;
            let encoded = ron::ser::to_string_pretty(&artifact, ron::ser::PrettyConfig::default())
                .map_err(|error| CliError::Serialize(error.to_string()))?;
            Ok(format!(
                "conformance artifact: result={:?}\n{encoded}",
                artifact.result
            ))
        }
        Some("report") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora conform report <artifact.ron>".to_owned())
            })?;
            let artifact = read_ron::<CertificationArtifact>(path, 16 * 1024 * 1024)?;
            artifact.verify_identity()?;
            Ok(markdown_report(&artifact))
        }
        Some("verify") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora conform verify <artifact.ron>".to_owned())
            })?;
            let artifact = read_ron::<CertificationArtifact>(path, 16 * 1024 * 1024)?;
            artifact.verify_identity()?;
            Ok(format!(
                "conformance: valid=true certification={} suite={} profile={:?} tier={:?} result={:?} writes=0",
                artifact.certification_id,
                artifact.suite_version,
                artifact.profile,
                artifact.tier,
                artifact.result
            ))
        }
        Some("storage" | "protocol" | "client" | "server") if path.is_none() => {
            let domain = match subject {
                Some("storage") => ConformanceDomain::StorageAdapter,
                Some("protocol") => ConformanceDomain::ProtocolImplementation,
                Some("client") => ConformanceDomain::ClientRuntime,
                Some("server") => ConformanceDomain::ServerRuntime,
                _ => {
                    return Err(CliError::Usage("unknown conformance domain".to_owned()));
                }
            };
            let tests = REFERENCE_TESTS
                .iter()
                .filter(|test| test.domain == domain)
                .map(|test| format!("{}:{}", test.id.0, test.name))
                .collect::<Vec<_>>()
                .join(",");
            Ok(format!(
                "conformance domain: {domain:?} tests=[{tests}] writes=0"
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora conform <run|storage|protocol|client|server|report|verify> ..."
                .to_owned(),
        )),
    }
}

fn security_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("show") if path.is_none() => Ok(format!(
            "security: schema=1 assets={} attackers={} boundaries={} invariants={} writes=0",
            SECURITY_ASSETS.len(),
            ATTACKER_CLASSES.len(),
            TRUST_BOUNDARIES.len(),
            SECURITY_INVARIANTS.len()
        )),
        Some("validate") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora security validate <policy.ron>".to_owned())
            })?;
            let policy: SecurityPolicy = read_ron(path, 256 * 1024)?;
            policy.validate()?;
            Ok(format!(
                "security policy: valid=true level={:?} frame_bytes={} operations={} redirects={} writes=0",
                policy.level,
                policy.protocol.max_frame_bytes,
                policy.protocol.max_operations_per_batch,
                policy.egress.max_redirects
            ))
        }
        Some("explain") if path.is_none() => Ok(
            "security: deny-by-default identity and tenant binding, bounded inputs, immutable operation semantics, rollback resistance, private admin, SSRF-safe egress, redacted secrets, and explicit side-effect reconciliation"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora security <show|validate|explain> [policy.ron]".to_owned(),
        )),
    }
}

fn feed_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("show") if path.is_none() => Ok(format!(
            "feed: schema=1 invariants={} source=authoritative-journal delivery=at-least-once writes=0",
            FEED_INVARIANTS.len()
        )),
        Some("validate") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora feed validate <consumer.ron>".to_owned())
            })?;
            let registration: ConsumerRegistration = read_ron(path, 256 * 1024)?;
            registration.validate()?;
            Ok(format!(
                "feed consumer: valid=true id={} status={:?} ordering={:?} retention={:?} writes=0",
                registration.consumer_id.as_uuid(),
                registration.status,
                registration.ordering,
                registration.retention
            ))
        }
        Some("explain") if path.is_none() => Ok(
            "feed: journal-derived consumers have independent epoch-bound cursors, durable-effect-before-ACK, fenced leases, explicit ordering/retention/failure policy, bounded replay, and no authority over domain state"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora feed <show|validate|explain> [consumer.ron]".to_owned(),
        )),
    }
}

fn legacy_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    let usage = "usage: aequora legacy <discover|map-verify|bridge-status|shadow-report|cutover-plan|verify|retire> <evidence.ron>";
    let path = path.ok_or_else(|| CliError::Usage(usage.to_owned()))?;
    match subject {
        Some("discover") => {
            let manifest: LegacySystemManifest = read_ron(path, 4 * 1024 * 1024)?;
            Ok(format!(
                "legacy discover: collections={} triggers={} procedures={} writers={} writes=0",
                manifest.collections.len(),
                manifest.triggers.len(),
                manifest.procedures.len(),
                manifest.scheduled_writers.len()
            ))
        }
        Some("map-verify") => {
            let manifest: LegacyMigrationManifest = read_ron(path, 4 * 1024 * 1024)?;
            Ok(format!(
                "legacy map verify: aggregates={} mapping_version={} decoder_version={} writes=0",
                manifest.aggregate_types.len(),
                manifest.mapping_version.get(),
                manifest.decoder_version
            ))
        }
        Some("bridge-status") => {
            let health: BridgeHealth = read_ron(path, 1024 * 1024)?;
            Ok(format!(
                "legacy bridge status: state={:?} lag={} quarantine={} writes=0",
                health.state, health.lag, health.quarantine_count
            ))
        }
        Some("shadow-report") => {
            let results: Vec<ShadowResult> = read_ron(path, 8 * 1024 * 1024)?;
            let unexpected = results
                .iter()
                .filter(|result| result.match_state == ShadowMatch::UnexpectedDifference)
                .count();
            Ok(format!(
                "legacy shadow report: samples={} unexpected={} writes=0",
                results.len(),
                unexpected
            ))
        }
        Some("cutover-plan") => {
            let readiness: CutoverReadiness = read_ron(path, 4 * 1024 * 1024)?;
            let blockers = readiness.blockers();
            Ok(format!(
                "legacy cutover plan: ready={} blockers={} writes=0",
                blockers.is_empty(),
                blockers.len()
            ))
        }
        Some("verify") => {
            let verification: CutoverVerification = read_ron(path, 1024 * 1024)?;
            Ok(format!(
                "legacy verify: complete={} writes=0",
                verification.complete()
            ))
        }
        Some("retire") => {
            let manifest: LegacyRetirementManifest = read_ron(path, 1024 * 1024)?;
            Ok(format!(
                "legacy retire: archive={} retain_id_map={} writes=0",
                manifest.archive_reference, manifest.retain_id_map
            ))
        }
        _ => Err(CliError::Usage(usage.to_owned())),
    }
}

fn incident_command(
    subject: Option<&str>,
    path: Option<&str>,
    policy_path: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("inspect") => {
            let manifest_path = path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora incident inspect <manifest.ron> <policy.ron>".to_owned(),
                )
            })?;
            let policy_path = policy_path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora incident inspect <manifest.ron> <policy.ron>".to_owned(),
                )
            })?;
            let manifest: IncidentBundleManifest = read_ron(manifest_path, 2 * 1024 * 1024)?;
            let policy: DiagnosticPolicy = read_ron(policy_path, 256 * 1024)?;
            manifest.validate(&policy)?;
            Ok(format!(
                "incident bundle: id={} incident={} producer={:?} mode={:?} complete={} state={:?} writes=0",
                manifest.bundle_id.as_uuid(),
                manifest.incident_id.as_uuid(),
                manifest.producer,
                manifest.mode,
                manifest.completeness.is_complete(),
                manifest.state,
            ))
        }
        Some("explain-operation") if policy_path.is_none() => {
            let input_path = path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora incident explain-operation <input.ron>".to_owned(),
                )
            })?;
            let input: OperationExplanationInput = read_ron(input_path, 256 * 1024)?;
            let summary = explain_operation(input);
            Ok(format!(
                "incident operation: classification={:?} confidence={:?} evidence={} writes=0",
                summary.classification,
                summary.confidence,
                summary.supporting_refs.len(),
            ))
        }
        Some("explain") if path.is_none() && policy_path.is_none() => Ok(
            "incident: collection is bounded, tenant-authorized, sanitized before export, encryption-required in production, signed in forensic mode, and replay is isolated from production side effects"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora incident <inspect|explain-operation|explain> ...".to_owned(),
        )),
    }
}

fn admin_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("capabilities") if path.is_none() => Ok(format!(
            "admin: api_version={ADMIN_API_VERSION} formats=postcard,ron,json mutations=require-auth writes=0"
        )),
        Some("validate-listener") => {
            let path = path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora admin validate-listener <policy.ron>".to_owned(),
                )
            })?;
            let policy: AdminListenerPolicy = read_ron(path, 256 * 1024)?;
            policy.validate()?;
            Ok(format!(
                "admin listener: valid=true state={:?} scope={:?} destructive={:?} writes=0",
                policy.state, policy.bind_scope, policy.destructive_actions
            ))
        }
        Some("inspect-action") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora admin inspect-action <action.ron>".to_owned())
            })?;
            let action: AdminAction = read_ron(path, 512 * 1024)?;
            let digest = action.digest()?;
            Ok(format!(
                "admin action: id={} kind={:?} risk={:?} permission={:?} digest={} plan_required={} writes=0",
                action.admin_operation_id.as_uuid(),
                action.command.kind(),
                action.command.risk(),
                action.command.permission(),
                hex::encode(digest),
                aequora_authority::admin::requires_plan(&action.command),
            ))
        }
        Some("explain") if path.is_none() => Ok(
            "admin: mutations require a private listener, strong authentication, server-side permission checks, stable AdminOperationId, exact plan digest when high risk, second-person approval when destructive, subsystem guards, verified postconditions, and durable audit"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora admin <capabilities|validate-listener|inspect-action|explain> ..."
                .to_owned(),
        )),
    }
}

fn compat_command(
    subject: Option<&str>,
    path: Option<&str>,
    policy_path: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("show") if path.is_none() && policy_path.is_none() => {
            let report = canonical_registry()?.report();
            Ok(format!(
                "compat: generation={} protocols={} capabilities={} operations={} writes=0",
                report.registry_generation,
                report.protocol_count,
                report.capability_count,
                report.operation_count
            ))
        }
        Some("matrix") if path.is_none() && policy_path.is_none() => {
            let registry = canonical_registry()?;
            let rows = registry
                .protocols
                .iter()
                .map(|entry| format!("v{}:{:?}", entry.version.0, entry.status))
                .collect::<Vec<_>>()
                .join(",");
            Ok(format!("compat matrix: {rows} writes=0"))
        }
        Some("deprecated") if path.is_none() && policy_path.is_none() => {
            let registry = canonical_registry()?;
            let count = registry
                .protocols
                .iter()
                .filter(|entry| entry.status == SupportStatus::Deprecated)
                .count();
            Ok(format!("compat deprecated: protocols={count} writes=0"))
        }
        Some("registry") if policy_path.is_none() => {
            let registry = match path {
                Some(path) => read_ron::<CompatibilityRegistry>(path, 2 * 1024 * 1024)?,
                None => canonical_registry()?,
            };
            registry.validate()?;
            Ok(format!(
                "compat registry: ok generation={} writes=0",
                registry.registry_generation
            ))
        }
        Some("check-client") => {
            let hello_path = path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora compat check-client <hello.ron> <policy.ron>".to_owned(),
                )
            })?;
            let policy_path = policy_path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora compat check-client <hello.ron> <policy.ron>".to_owned(),
                )
            })?;
            let hello: ClientHello = read_ron(hello_path, 2 * 1024 * 1024)?;
            let policy: CompatibilityPolicy = read_ron(policy_path, 2 * 1024 * 1024)?;
            let result = negotiate(
                &hello,
                &policy,
                ServerAuthorityContext {
                    authority_id: aequora_types::AuthorityId::LOCAL_DEVELOPMENT,
                    authority_epoch: aequora_types::AuthorityEpoch::INITIAL,
                },
            )?;
            let status = match result {
                CompatibilityResult::Compatible(_) => "compatible",
                CompatibilityResult::UpgradeRecommended { .. } => "upgrade-recommended",
                CompatibilityResult::UpgradeRequired(_) => "upgrade-required",
            };
            Ok(format!("compat check-client: {status} writes=0"))
        }
        _ => Err(CliError::Usage(
            "usage: aequora compat <show|matrix|deprecated|check-client|registry> ...".to_owned(),
        )),
    }
}

#[derive(serde::Deserialize)]
struct RegionalTopology {
    authority: AuthorityLocation,
    authority_available: bool,
    config: RegionalRouterConfig,
    replicas: Vec<ReplicaObservation>,
}

fn region_command(
    subject: Option<&str>,
    path: Option<&str>,
    request_path: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("status") if request_path.is_none() => {
            let topology = read_region_topology(path, "status <topology.ron>")?;
            let current = topology
                .replicas
                .iter()
                .filter(|replica| {
                    replica.watermark.authority_id == topology.authority.authority_id
                        && replica.watermark.authority_epoch == topology.authority.authority_epoch
                })
                .count();
            let wrong_epoch = topology.replicas.len().saturating_sub(current);
            let _router = build_region_router(topology)?;
            Ok(format!(
                "region status: current_replicas={current} wrong_epoch_replicas={wrong_epoch} writes=0"
            ))
        }
        Some("route") => {
            let topology = read_region_topology(path, "route <topology.ron> <request.ron>")?;
            let request_path = request_path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora region route <topology.ron> <request.ron>".to_owned(),
                )
            })?;
            let request: RegionalReadRequest = read_ron(request_path, 2 * 1024 * 1024)?;
            let decision = build_region_router(topology)?.route(request)?;
            Ok(format!(
                "region route: target={:?} consistency={:?} downgraded={} wait={:?} writes=0",
                decision.target,
                decision.effective_consistency,
                decision.downgraded,
                decision.wait_before_fallback.map(|wait| wait.timeout),
            ))
        }
        Some("explain") if path.is_none() && request_path.is_none() => Ok(
            "region: reads require current-epoch durable apply watermarks; session and AtLeast reads wait only within a bound then fall back by explicit policy; all writes remain authority-only"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora region <status|route|explain> ...".to_owned(),
        )),
    }
}

fn read_region_topology(path: Option<&str>, usage: &str) -> Result<RegionalTopology, CliError> {
    let path = path.ok_or_else(|| CliError::Usage(format!("usage: aequora region {usage}")))?;
    read_ron(path, 8 * 1024 * 1024)
}

fn build_region_router(topology: RegionalTopology) -> Result<RegionalRouter, CliError> {
    let mut router = RegionalRouter::new(
        topology.authority,
        topology.authority_available,
        topology.config,
    )?;
    for replica in topology.replicas {
        router.observe(replica)?;
    }
    Ok(router)
}

fn authority_command(
    subject: Option<&str>,
    path: Option<&str>,
    peer: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("status") => {
            let state: AuthorityState = read_authority(path, "status <state.ron>")?;
            Ok(format!(
                "authority: id={} epoch={} instance={} role={:?} mode={:?} fence={} transition={} writes=0",
                state.authority_id,
                state.epoch.get(),
                state.instance_id,
                state.role,
                state.runtime_mode,
                state.fence_token.get(),
                state.transition_id,
            ))
        }
        Some("readiness") => {
            let evidence: PromotionEvidence = read_authority(path, "readiness <evidence.ron>")?;
            Ok(format!(
                "authority readiness: status={:?} lossless_continuity={} external_fence={} lag={:?} writes=0",
                evidence.readiness(),
                evidence.proves_lossless(),
                evidence.old_primary_externally_fenced,
                evidence.replication_lag,
            ))
        }
        Some("promote") => {
            let plan: AuthorityPromotionPlan = read_authority(path, "promote <plan.ron>")?;
            let outcome = plan.evaluate()?;
            outcome.transition.verify()?;
            Ok(format!(
                "authority promotion dry-run: class={:?} old_epoch={} new_epoch={} fence={} mode={:?} approval=validated writes=0",
                outcome.transition.promotion_class,
                outcome.transition.old_epoch.get(),
                outcome.transition.new_epoch.get(),
                outcome.transition.fence_token.get(),
                outcome.state.runtime_mode,
            ))
        }
        Some("demote") => {
            let state: AuthorityState = read_authority(path, "demote <state.ron>")?;
            let controller = AuthorityController::new(state, AuthorityPromotionPolicy::default());
            let demoted = controller.demote(state.updated_at_unix_ms.saturating_add(1))?;
            Ok(format!(
                "authority demotion dry-run: old_role={:?} new_role={:?} new_fence={} writes=0",
                state.role,
                demoted.role,
                demoted.fence_token.get(),
            ))
        }
        Some("restore-plan") => authority_restore_plan(path),
        Some("recover") => authority_recover(path, peer == Some("--new-epoch")),
        Some("verify") => {
            let verification: RecoveryVerification =
                read_authority(path, "verify <verification.ron>")?;
            if !verification.is_complete() {
                return Err(AuthorityError::RecoveryVerificationIncomplete.into());
            }
            Ok("authority recovery verification: complete=true writes=0".to_owned())
        }
        Some("fork-check") => {
            let local: JournalCheckpoint = read_authority(path, "fork-check <local.ron>")?;
            let peer: JournalCheckpoint = peer
                .ok_or_else(|| {
                    CliError::Usage(
                        "usage: aequora authority fork-check <local.ron> <peer.ron>".to_owned(),
                    )
                })
                .and_then(|path| read_ron(path, 2 * 1024 * 1024))?;
            let comparison = compare_checkpoints(local, peer);
            let action = if comparison == CheckpointComparison::ForkDetected {
                "WRITES_MUST_STOP"
            } else {
                "none"
            };
            Ok(format!(
                "authority fork-check: status={comparison:?} sequence={} action={action} writes=0",
                local.sequence.0,
            ))
        }
        Some("explain") if path.is_none() && peer.is_none() => Ok(
            "authority: commands are read-only dry-runs; the host control plane must fence the old primary and atomically persist the approved transition before recovery verification enables writes"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora authority <status|readiness|promote|demote|restore-plan|recover|verify|fork-check|explain> ..."
                .to_owned(),
        )),
    }
}

fn authority_restore_plan(path: Option<&str>) -> Result<String, CliError> {
    let state: AuthorityState = read_authority(path, "restore-plan <state.ron>")?;
    let next = state
        .epoch
        .checked_next()
        .ok_or(AuthorityError::EpochExhausted)?;
    Ok(format!(
        "authority restore plan: old_epoch={} required_new_epoch={} mode=ReadOnlyVerification governance_reconciliation=required side_effect_reconciliation=required writes=0",
        state.epoch.get(),
        next.get(),
    ))
}

fn authority_recover(path: Option<&str>, new_epoch_confirmed: bool) -> Result<String, CliError> {
    if !new_epoch_confirmed {
        return Err(CliError::Usage(
            "usage: aequora authority recover <state.ron> --new-epoch".to_owned(),
        ));
    }
    let state: AuthorityState = read_authority(path, "recover <state.ron> --new-epoch")?;
    let next = state
        .epoch
        .checked_next()
        .ok_or(AuthorityError::EpochExhausted)?;
    Ok(format!(
        "authority recovery dry-run: old_epoch={} new_epoch={} mode=ReadOnlyVerification verification=required writes=0",
        state.epoch.get(),
        next.get(),
    ))
}

fn read_authority<T: serde::de::DeserializeOwned>(
    path: Option<&str>,
    usage: &str,
) -> Result<T, CliError> {
    let path = path.ok_or_else(|| CliError::Usage(format!("usage: aequora authority {usage}")))?;
    read_ron(path, 2 * 1024 * 1024)
}

fn bootstrap_command(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("inspect") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora bootstrap inspect <manifest.ron>".to_owned())
            })?;
            let manifest: SnapshotManifest = read_ron(path, 32 * 1024 * 1024)?;
            manifest.verify()?;
            Ok(format!(
                "bootstrap manifest: valid=true snapshot={} chunks={} records={} bytes={} boundary_sequence={} writes=0",
                manifest.snapshot_id,
                manifest.chunks.len(),
                manifest.record_count,
                manifest.total_uncompressed_bytes,
                manifest.boundary.sequence.0,
            ))
        }
        Some("status") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora bootstrap status <job.ron>".to_owned())
            })?;
            let job: BootstrapJob = read_ron(path, 8 * 1024 * 1024)?;
            let status = job.status();
            Ok(format!(
                "bootstrap status: state={:?} chunks={}/{} bytes_downloaded={} boundary_sequence={} writes=0",
                status.state,
                status.chunks_complete,
                status.chunks_total,
                status.bytes_downloaded,
                job.boundary.sequence.0,
            ))
        }
        Some("explain") if path.is_none() => Ok(
            "bootstrap: inspect/status are read-only; transfer and staging are bounded and resumable; activation requires a current lease, scope, authority epoch, complete verified generation, and unchanged pending-intent digest"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora bootstrap <inspect|status|explain> ...".to_owned(),
        )),
    }
}

fn migration_command(
    subject: Option<&str>,
    path: Option<&str>,
    schema: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("plan" | "validate") => {
            let path = path.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora import <plan|validate> <artifact.postcard> <schema.ron>"
                        .to_owned(),
                )
            })?;
            let schema = schema.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora import <plan|validate> <artifact.postcard> <schema.ron>"
                        .to_owned(),
                )
            })?;
            let (records, root, chunks) = inspect_export(path, schema)?;
            Ok(format!(
                "import {}: dry_run=true records={records} chunks={chunks} root={} writes=0",
                subject.unwrap_or_default(),
                hex::encode(root)
            ))
        }
        Some("status") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora import status <job.ron>".to_owned())
            })?;
            let job: ImportJob = read_ron(path, 2 * 1024 * 1024)?;
            Ok(format!(
                "import status: state={:?} mode={:?} committed_batches={} committed_records={} source_offset={} mapping_version={} policy_version={}",
                job.state,
                job.mode,
                job.checkpoint.committed_batches,
                job.checkpoint.committed_records,
                job.checkpoint.source_offset,
                job.mapping_version,
                job.policy_version,
            ))
        }
        Some("cutover") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora import cutover <evidence.ron>".to_owned())
            })?;
            let evidence: CutoverEvidence = read_ron(path, 2 * 1024 * 1024)?;
            verify_cutover(&evidence)?;
            Ok("import cutover: ready=true activation=not-executed".to_owned())
        }
        Some("explain") if path.is_none() && schema.is_none() => Ok(
            "import: plan/validate are read-only; run/resume/cutover activation require a host authority adapter; checkpoints commit with batches; source fingerprint and single-writer fence are mandatory"
                .to_owned(),
        ),
        _ => Err(CliError::Usage(
            "usage: aequora import <plan|validate|status|cutover|explain> ...".to_owned(),
        )),
    }
}

fn queue(
    subject: Option<&str>,
    path: Option<&str>,
    registry: Option<&str>,
) -> Result<String, CliError> {
    let path = path.ok_or_else(|| {
        CliError::Usage(
            "usage: aequora queue <status|verify|compact|explain> <file.ron>".to_owned(),
        )
    })?;
    match subject {
        Some("status") => {
            let entries = read_queue_entries(path)?;
            let mutable = entries
                .iter()
                .filter(|entry| entry.mutability == MutationMutability::MutableUnsent)
                .count();
            let immutable = entries.len().saturating_sub(mutable);
            Ok(format!(
                "queue: operations={} mutable_unsent={} immutable_or_finalized={}",
                entries.len(),
                mutable,
                immutable
            ))
        }
        Some("verify") => {
            let entries = read_queue_entries(path)?;
            let plan = plan_compaction(&entries, &OptimizationRegistry::default(), entries.len())?;
            Ok(format!(
                "queue: valid operations={} dependencies=resolved immutable_hashes=valid",
                plan.operations_before
            ))
        }
        Some("compact") => {
            let registry = registry.ok_or_else(|| {
                CliError::Usage(
                    "usage: aequora queue compact <entries.ron> <registry.ron>".to_owned(),
                )
            })?;
            let entries = read_queue_entries(path)?;
            let registry: OptimizationRegistry = read_ron(registry, 4 * 1024 * 1024)?;
            let plan = plan_compaction(&entries, &registry, entries.len())?;
            Ok(format!(
                "queue dry-run: before={} after={} removed={} bytes_saved={} barriers={} sensitive_preserved={}",
                plan.operations_before,
                plan.operations_after,
                plan.remove_operations.len(),
                plan.bytes_saved,
                plan.barriers,
                plan.sensitive_preserved
            ))
        }
        Some("explain") => {
            let plan: QueueCompactionPlan = read_ron(path, 8 * 1024 * 1024)?;
            Ok(format!(
                "queue plan: removed={} supersessions={} barriers={} sensitive_preserved={}",
                plan.remove_operations.len(),
                plan.supersessions.len(),
                plan.barriers,
                plan.sensitive_preserved
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora queue <status|verify|compact|explain> ...".to_owned(),
        )),
    }
}

fn read_queue_entries(path: &str) -> Result<Vec<QueueEntry>, CliError> {
    read_ron(path, 16 * 1024 * 1024)
}

fn read_ron<T: serde::de::DeserializeOwned>(path: &str, limit: usize) -> Result<T, CliError> {
    let bytes = read_bounded(Path::new(path), limit)?;
    let text = std::str::from_utf8(&bytes).map_err(|_| CliError::QueueEncoding)?;
    ron::from_str(text).map_err(|error| CliError::QueueRon(error.to_string()))
}

fn integrity(subject: Option<&str>, path: Option<&str>) -> Result<String, CliError> {
    match subject {
        Some("status") if path.is_none() => Ok(format!(
            "integrity: supported generation={} hash_schema={} max_partitions={}",
            CURRENT_INTEGRITY_GENERATION.0,
            CURRENT_HASH_SCHEMA.0,
            PartitionScheme::MAX_BUCKETS
        )),
        Some("verify") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora integrity verify <snapshot.ron>".to_owned())
            })?;
            let bytes = read_bounded(Path::new(path), 16 * 1024 * 1024)?;
            let text = std::str::from_utf8(&bytes).map_err(|_| CliError::IntegrityEncoding)?;
            let snapshot: IntegritySnapshot =
                ron::from_str(text).map_err(|error| CliError::IntegrityRon(error.to_string()))?;
            snapshot.verify_structure()?;
            Ok(format!(
                "integrity: ok generation={} partitions={} entities={} root={}",
                snapshot.manifest.generation.0,
                snapshot.manifest.partition_count,
                snapshot.manifest.entity_count,
                snapshot.manifest.root_hash
            ))
        }
        Some("explain") => {
            let path = path.ok_or_else(|| {
                CliError::Usage("usage: aequora integrity explain <repair-plan.ron>".to_owned())
            })?;
            let bytes = read_bounded(Path::new(path), 4 * 1024 * 1024)?;
            let text = std::str::from_utf8(&bytes).map_err(|_| CliError::IntegrityEncoding)?;
            let plan: RepairPlan =
                ron::from_str(text).map_err(|error| CliError::IntegrityRon(error.to_string()))?;
            Ok(format!(
                "integrity repair: strategy={:?} affected_entities={} boundary_sequence={} scope={}",
                plan.strategy,
                plan.affected_entities.len(),
                plan.boundary.sequence.0,
                plan.boundary.scope
            ))
        }
        _ => Err(CliError::Usage(
            "usage: aequora integrity <status|verify|explain> ...".to_owned(),
        )),
    }
}

fn doctor(subject: Option<&str>, descriptor_path: Option<&str>) -> Result<String, CliError> {
    if subject == Some("deployment") {
        let path = descriptor_path.ok_or_else(|| {
            CliError::Usage("usage: aequora doctor deployment <descriptor.ron>".to_owned())
        })?;
        let bytes = read_bounded(Path::new(path), 1024 * 1024)?;
        let text = std::str::from_utf8(&bytes).map_err(|_| CliError::DeploymentEncoding)?;
        let descriptor = DeploymentDescriptor::from_ron(text)?;
        let report = descriptor.doctor();
        if !report.is_ready() {
            return Err(CliError::DeploymentDoctor(format!("{:?}", report.findings)));
        }
        return Ok(format!(
            "deployment status: ready\ntopology: {:?}\nnodes: {}\nauthority_scopes: {}\nconnection_budget: {}/{}",
            descriptor.topology,
            descriptor.nodes.len(),
            descriptor.authorities.len(),
            descriptor.connections.planned().unwrap_or(u32::MAX),
            descriptor.connections.database_capacity,
        ));
    }
    if subject.is_some_and(|value| value != "adapters") || descriptor_path.is_some() {
        return Err(CliError::Usage(
            "usage: aequora doctor <adapters|deployment <descriptor.ron>>".to_owned(),
        ));
    }
    AdapterRequirements::PRODUCTION_LOCAL.verify(STOOLAP_ADAPTER_MANIFEST)?;
    AdapterRequirements::PRODUCTION_AUTHORITATIVE.verify(POSTGRES_ADAPTER_MANIFEST)?;
    ProductionAdapterPair::verify(STOOLAP_ADAPTER_MANIFEST, POSTGRES_ADAPTER_MANIFEST)?;
    ProductionAdapterPair::verify(SQLITE_ADAPTER_MANIFEST, POSTGRES_ADAPTER_MANIFEST)?;
    Ok(format!(
        "adapter status: ok\nlocal: {} {} tier={:?} db={}\nauthority: {} {} tier={:?} db={}\npair: database-neutral production requirements satisfied",
        STOOLAP_ADAPTER_MANIFEST.name,
        STOOLAP_ADAPTER_MANIFEST.adapter_version,
        STOOLAP_ADAPTER_MANIFEST.tier,
        STOOLAP_ADAPTER_MANIFEST.tested_database_versions.join(","),
        POSTGRES_ADAPTER_MANIFEST.name,
        POSTGRES_ADAPTER_MANIFEST.adapter_version,
        POSTGRES_ADAPTER_MANIFEST.tier,
        POSTGRES_ADAPTER_MANIFEST.tested_database_versions.join(","),
    ))
}

fn inspect(subject: Option<&str>, name: Option<&str>) -> Result<String, CliError> {
    let pretty = ron::ser::PrettyConfig::default();
    match subject {
        Some("adapters") if name.is_none() => {
            let manifests = [
                STOOLAP_ADAPTER_MANIFEST,
                POSTGRES_ADAPTER_MANIFEST,
                SQLITE_ADAPTER_MANIFEST,
            ];
            for manifest in manifests {
                manifest.validate()?;
            }
            ron::ser::to_string_pretty(&manifests, pretty)
                .map_err(|error| CliError::Serialize(error.to_string()))
        }
        Some("adapter") => {
            let manifest = named_manifest(name)?;
            manifest.validate()?;
            ron::ser::to_string_pretty(&manifest, pretty)
                .map_err(|error| CliError::Serialize(error.to_string()))
        }
        _ => Err(CliError::Usage(
            "usage: aequora inspect adapters | aequora inspect adapter <stoolap|sqlite|postgresql>"
                .to_owned(),
        )),
    }
}

fn verify(
    subject: Option<&str>,
    local: Option<&str>,
    authority: Option<&str>,
) -> Result<String, CliError> {
    match subject {
        Some("pair") => {
            let local = named_manifest(local)?;
            let authority = named_manifest(authority)?;
            ProductionAdapterPair::verify(local, authority)?;
            Ok(format!(
                "pair: ok local={} authority={}",
                local.name, authority.name
            ))
        }
        Some("export") => verify_export(local, authority),
        Some("model") if local.is_none() && authority.is_none() => verify_model(),
        Some("trace" | "replay") if authority.is_none() => verify_trace(local),
        Some("release") if authority.is_none() => verify_release(local),
        Some("report") if authority.is_none() => verify_report(local),
        _ => Err(CliError::Usage(
            "usage: aequora verify <pair|export|model|trace|replay|release|report> ...".to_owned(),
        )),
    }
}

fn verify_release(path: Option<&str>) -> Result<String, CliError> {
    let path = path.ok_or_else(|| {
        CliError::Usage("usage: aequora verify release <quality-gates.ron>".to_owned())
    })?;
    let manifest: QualityGateManifest = read_ron(path, 16 * 1024 * 1024)?;
    match manifest.evaluate()? {
        Qualification::Passed => Ok(format!(
            "release: qualified profile={:?} required_suites={} waivers=0",
            manifest.profile,
            manifest.required_suites.len()
        )),
        Qualification::PassedWithWaivers { suites } => Ok(format!(
            "release: qualified-with-waivers profile={:?} required_suites={} waivers={}",
            manifest.profile,
            manifest.required_suites.len(),
            suites.len()
        )),
        Qualification::Blocked { suites } => Err(CliError::ReleaseBlocked(format!(
            "profile={:?} blocked_suites={suites:?}",
            manifest.profile
        ))),
    }
}

fn verify_report(path: Option<&str>) -> Result<String, CliError> {
    let path = path.ok_or_else(|| {
        CliError::Usage("usage: aequora verify report <verification-report.ron>".to_owned())
    })?;
    let report: VerificationReport = read_ron(path, 16 * 1024 * 1024)?;
    report.validate()?;
    Ok(format!(
        "verification report: valid suite={:?} results={} build={}",
        report.suite,
        report.results.len(),
        report.build
    ))
}

fn verify_model() -> Result<String, CliError> {
    let mut model = Model::new(1);
    model.apply(ModelAction::LocalMutate {
        client: ClientId(0),
        operation: ModelOperation {
            id: ModelOperationId(1),
            correlation_id: ModelCorrelationId(1),
            entity: ModelEntityId(1),
            expected_version: None,
            value: 1,
        },
    })?;
    let report = explore(model, SearchBounds::default())?;
    Ok(format!(
        "model: ok version={} states={} transitions={} depth={}",
        aequora_testkit::model::MODEL_VERSION,
        report.visited_states,
        report.explored_transitions,
        report.maximum_depth
    ))
}

fn verify_trace(path: Option<&str>) -> Result<String, CliError> {
    let path = path
        .ok_or_else(|| CliError::Usage("usage: aequora verify trace <failure.ron>".to_owned()))?;
    let bytes = read_bounded(Path::new(path), 16 * 1024 * 1024)?;
    let encoded = std::str::from_utf8(&bytes).map_err(|_| CliError::TraceEncoding)?;
    let trace =
        FailureTrace::from_ron(encoded).map_err(|error| CliError::TraceRon(error.to_string()))?;
    let violation = trace.replay()?;
    Ok(format!(
        "trace: reproduced invariant={} actions={}",
        violation.invariant,
        trace.actions.len()
    ))
}

fn verify_export(artifact: Option<&str>, schema: Option<&str>) -> Result<String, CliError> {
    let artifact = artifact.ok_or_else(|| {
        CliError::Usage("usage: aequora verify export <artifact.postcard> <schema.ron>".to_owned())
    })?;
    let schema = schema.ok_or_else(|| {
        CliError::Usage("usage: aequora verify export <artifact.postcard> <schema.ron>".to_owned())
    })?;
    let limits = ExportLimits::default();
    let schema_bytes = read_bounded(Path::new(schema), 8 * 1024 * 1024)?;
    let schema_text = std::str::from_utf8(&schema_bytes).map_err(|_| CliError::SchemaEncoding)?;
    let registry: SchemaRegistry =
        ron::from_str(schema_text).map_err(|error| CliError::SchemaRon(error.to_string()))?;
    registry.validate()?;
    let artifact_bytes = read_bounded(Path::new(artifact), limits.max_bytes)?;
    let artifact = CanonicalExport::decode(&artifact_bytes, limits)?;
    let verified = artifact.verify(&registry, limits)?;
    Ok(format!(
        "export: ok records={} root={}",
        verified.len(),
        hex::encode(verified.root_digest())
    ))
}

fn inspect_export(artifact: &str, schema: &str) -> Result<(u64, [u8; 32], usize), CliError> {
    let limits = ExportLimits::default();
    let registry: SchemaRegistry = read_ron(schema, 8 * 1024 * 1024)?;
    registry.validate()?;
    let artifact_bytes = read_bounded(Path::new(artifact), limits.max_bytes)?;
    let artifact = CanonicalExport::decode(&artifact_bytes, limits)?;
    let chunks = artifact.chunks.len();
    let verified = artifact.verify(&registry, limits)?;
    Ok((verified.len(), verified.root_digest(), chunks))
}

fn read_bounded(path: &Path, maximum: usize) -> Result<Vec<u8>, CliError> {
    let read_limit = maximum.checked_add(1).ok_or_else(|| CliError::InputLimit {
        path: path.display().to_string(),
        maximum,
    })?;
    let mut bytes = Vec::with_capacity(maximum.min(64 * 1_024));
    File::open(path)?
        .take(u64::try_from(read_limit).unwrap_or(u64::MAX))
        .read_to_end(&mut bytes)?;
    if bytes.len() > maximum {
        return Err(CliError::InputLimit {
            path: path.display().to_string(),
            maximum,
        });
    }
    Ok(bytes)
}

fn named_manifest(name: Option<&str>) -> Result<AdapterManifest, CliError> {
    match name {
        Some("stoolap") => Ok(STOOLAP_ADAPTER_MANIFEST),
        Some("sqlite") => Ok(SQLITE_ADAPTER_MANIFEST),
        Some("postgres" | "postgresql") => Ok(POSTGRES_ADAPTER_MANIFEST),
        Some(other) => Err(CliError::UnknownAdapter(other.to_owned())),
        None => Err(CliError::Usage("adapter name is required".to_owned())),
    }
}

fn initialize(target: Option<&str>, profile: Option<&str>) -> Result<String, CliError> {
    let target = target.ok_or_else(|| {
        CliError::Usage("usage: aequora init <new-directory> <client|server>".to_owned())
    })?;
    let profile = match profile {
        Some("client") => StarterProfile::Client,
        Some("server") => StarterProfile::Server,
        Some(other) => return Err(CliError::UnknownProfile(other.to_owned())),
        None => {
            return Err(CliError::Usage(
                "usage: aequora init <new-directory> <client|server>".to_owned(),
            ));
        }
    };
    let target = Path::new(target);
    if target.exists() {
        return Err(CliError::TargetExists(target.display().to_string()));
    }
    let parent = target
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if !parent.is_dir() {
        return Err(CliError::MissingParent(parent.display().to_string()));
    }
    let package_name = target
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| valid_package_name(name))
        .ok_or_else(|| CliError::InvalidPackageName(target.display().to_string()))?;

    let temporary = tempfile::Builder::new()
        .prefix(".aequora-init-")
        .tempdir_in(parent)?;
    fs::create_dir(temporary.path().join("src"))?;
    fs::write(
        temporary.path().join("Cargo.toml"),
        profile.cargo_toml(package_name),
    )?;
    fs::write(temporary.path().join("src/main.rs"), profile.main_rs())?;
    fs::write(temporary.path().join("README.md"), profile.readme())?;
    fs::rename(temporary.path(), target)?;

    Ok(format!(
        "created {} starter at {} without overwriting existing files",
        profile.name(),
        target.display()
    ))
}

fn valid_package_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

#[derive(Clone, Copy)]
enum StarterProfile {
    Client,
    Server,
}

impl StarterProfile {
    const fn name(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Server => "server",
        }
    }

    fn cargo_toml(self, package_name: &str) -> String {
        let features = match self {
            Self::Client => "stoolap,http-client",
            Self::Server => "postgres,axum",
        };
        format!(
            "[package]\nname = \"{package_name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\naequora = {{ version = \"0.1\", features = [\"{}\", \"{}\"] }}\n",
            features
                .split_once(',')
                .map_or(features, |(first, _)| first),
            features
                .split_once(',')
                .map_or(features, |(_, second)| second),
        )
    }

    const fn main_rs(self) -> &'static str {
        match self {
            Self::Client => include_str!("../templates/client.rs"),
            Self::Server => include_str!("../templates/server.rs"),
        }
    }

    const fn readme(self) -> &'static str {
        match self {
            Self::Client => {
                "# Aequora client starter\n\nThis non-destructive starter wires no credentials. Add application authentication, a Stoolap domain transaction, and an HTTP transport explicitly.\n"
            }
            Self::Server => {
                "# Aequora server starter\n\nThis non-destructive starter includes no allow-all authentication. Add the application identity boundary, handlers, PostgreSQL configuration, and Axum routes explicitly.\n"
            }
        }
    }
}

#[derive(Debug, Error)]
enum CliError {
    #[error("{0}")]
    Usage(String),
    #[error(transparent)]
    Conformance(#[from] ConformanceError),
    #[error(transparent)]
    Verification(#[from] VerificationError),
    #[error("release qualification blocked: {0}")]
    ReleaseBlocked(String),
    #[error("unknown built-in adapter {0:?}")]
    UnknownAdapter(String),
    #[error(transparent)]
    Admin(#[from] aequora_authority::admin::AdminError),
    #[error(transparent)]
    Diagnostic(#[from] DiagnosticError),
    #[error(transparent)]
    Security(#[from] SecurityError),
    #[error(transparent)]
    Feed(#[from] FeedError),
    #[error(transparent)]
    Compatibility(#[from] AdapterCompatibilityError),
    #[error(transparent)]
    ProtocolCompatibility(#[from] CompatibilityError),
    #[error("manifest serialization failed: {0}")]
    Serialize(String),
    #[error("schema RON is malformed: {0}")]
    SchemaRon(String),
    #[error("schema file must contain UTF-8 RON")]
    SchemaEncoding,
    #[error("model trace is malformed: {0}")]
    TraceRon(String),
    #[error("model trace file must contain UTF-8 RON")]
    TraceEncoding,
    #[error("integrity evidence is malformed: {0}")]
    IntegrityRon(String),
    #[error("integrity evidence must contain UTF-8 RON")]
    IntegrityEncoding,
    #[error("input {path} exceeds the {maximum}-byte safety limit")]
    InputLimit { path: String, maximum: usize },
    #[error(transparent)]
    Schema(#[from] SchemaError),
    #[error(transparent)]
    Export(#[from] ExportError),
    #[error(transparent)]
    Model(#[from] ModelError),
    #[error(transparent)]
    Explore(#[from] ExploreError),
    #[error(transparent)]
    Replay(#[from] ReplayError),
    #[error(transparent)]
    Integrity(#[from] IntegrityError),
    #[error("queue evidence is malformed: {0}")]
    QueueRon(String),
    #[error("queue evidence must contain UTF-8 RON")]
    QueueEncoding,
    #[error(transparent)]
    Queue(#[from] QueueError),
    #[error(transparent)]
    Cutover(#[from] CutoverBlocker),
    #[error(transparent)]
    Bootstrap(#[from] BootstrapError),
    #[error(transparent)]
    Authority(#[from] AuthorityError),
    #[error(transparent)]
    Region(#[from] RegionError),
    #[error(transparent)]
    Configuration(#[from] aequora_config::ConfigurationError),
    #[error(transparent)]
    Release(#[from] ReleaseError),
    #[error(transparent)]
    Benchmark(#[from] BenchmarkError),
    #[error(transparent)]
    Workload(#[from] WorkloadError),
    #[error(transparent)]
    Loadgen(#[from] aequora_testkit::loadgen::LoadgenError),
    #[error(transparent)]
    SupplyChain(#[from] SupplyChainError),
    #[error(transparent)]
    Productization(#[from] ProductizationError),
    #[error("benchmark or workload RON is malformed: {0}")]
    BenchmarkRon(String),
    #[error("benchmark or workload file must contain UTF-8 RON")]
    BenchmarkEncoding,
    #[error("release metadata is malformed: {0}")]
    ReleaseRon(String),
    #[error("release metadata must contain UTF-8 RON")]
    ReleaseEncoding,
    #[error("system clock cannot represent release verification time")]
    ReleaseClock,
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error("deployment descriptor must contain UTF-8 RON")]
    DeploymentEncoding,
    #[error("deployment doctor failed: {0}")]
    DeploymentDoctor(String),
    #[error("configuration file must contain UTF-8 RON")]
    ConfigEncoding,
    #[error("starter target already exists: {0}")]
    TargetExists(String),
    #[error("starter parent directory does not exist: {0}")]
    MissingParent(String),
    #[error("starter directory name is not a valid Cargo package name: {0}")]
    InvalidPackageName(String),
    #[error("unknown starter profile {0:?}; expected client or server")]
    UnknownProfile(String),
    #[error(transparent)]
    Io(#[from] io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use aequora_types::schema::{
        CanonicalEntityId, CanonicalFieldId, CanonicalRecord, CanonicalType, CanonicalValue,
        EntitySchema, FieldSchema,
    };
    use std::collections::BTreeMap;

    fn fixture_dir() -> tempfile::TempDir {
        let executable = std::env::current_exe()
            .unwrap_or_else(|error| panic!("test executable path failed: {error}"));
        let output = executable
            .parent()
            .unwrap_or_else(|| panic!("test executable has no parent directory"));
        tempfile::tempdir_in(output)
            .unwrap_or_else(|error| panic!("temporary directory failed: {error}"))
    }

    fn args<'a>(values: &'a [&'a str]) -> impl Iterator<Item = String> + 'a {
        values.iter().map(ToString::to_string)
    }

    #[test]
    fn legacy_verify_reads_cutover_evidence_without_mutation()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = fixture_dir();
        let file = dir.path().join("cutover.ron");
        let path = file.to_str().ok_or("test path must be UTF-8")?;
        for (boundary, complete) in [("Passed", true), ("Failed", false)] {
            let evidence = format!(
                "(writers_fenced:Passed,final_boundary_applied:{boundary},count_checks:Passed,\
                 referential_checks:Passed,domain_invariants:Passed,canonical_digest:Passed)"
            );
            std::fs::write(&file, &evidence)?;
            let output = command(args(&["legacy", "verify", path]))?;
            assert_eq!(
                output,
                format!("legacy verify: complete={complete} writes=0")
            );
            assert_eq!(std::fs::read_to_string(&file)?, evidence);
        }
        std::fs::write(&file, "(writers_fenced:Passed)")?;
        assert!(command(args(&["legacy", "verify", path])).is_err());
        assert!(command(args(&["legacy", "verify"])).is_err());
        Ok(())
    }

    #[test]
    fn doctor_verifies_built_in_pair_without_secrets() {
        let output = command(args(&["doctor", "adapters"]))
            .unwrap_or_else(|error| panic!("doctor failed: {error}"));
        assert!(output.contains("adapter status: ok"));
        assert!(!output.contains("postgres://"));
    }

    #[test]
    fn inspect_emits_serialized_manifest() {
        let output = command(args(&["inspect", "adapter", "stoolap"]))
            .unwrap_or_else(|error| panic!("inspect failed: {error}"));
        assert!(output.contains("name: \"stoolap\""));
        assert!(output.contains("LocalWritable"));
    }

    #[test]
    fn inspect_adapters_generates_complete_static_support_data() {
        let output = command(args(&["inspect", "adapters"]))
            .unwrap_or_else(|error| panic!("support data generation failed: {error}"));
        assert!(output.contains("name: \"stoolap\""));
        assert!(output.contains("name: \"postgresql\""));
        assert!(output.contains("name: \"sqlite\""));
        assert!(!output.contains("postgres://"));
    }

    #[test]
    fn sqlite_is_inspectable_and_verifies_only_as_the_local_role() {
        let output = command(args(&["inspect", "adapter", "sqlite"]))
            .unwrap_or_else(|error| panic!("inspect failed: {error}"));
        assert!(output.contains("name: \"sqlite\""));
        let pair = command(args(&["verify", "pair", "sqlite", "postgresql"]))
            .unwrap_or_else(|error| panic!("pair verification failed: {error}"));
        assert_eq!(pair, "pair: ok local=sqlite authority=postgresql");
        assert!(command(args(&["verify", "pair", "stoolap", "sqlite"])).is_err());
    }

    #[test]
    fn reversed_pair_fails_closed() {
        assert!(command(args(&["verify", "pair", "postgresql", "stoolap"])).is_err());
    }

    #[test]
    fn verify_model_runs_the_bounded_failure_interleaving_search() {
        let output = command(args(&["verify", "model"]))
            .unwrap_or_else(|error| panic!("model verification failed: {error}"));
        assert!(output.contains("model: ok version="));
        assert!(output.contains("states="));
    }

    #[test]
    fn verify_release_accepts_only_complete_quality_gate_evidence() {
        let path = format!(
            "{}/../../tests/fixtures/part48/core-library-pass.ron",
            env!("CARGO_MANIFEST_DIR")
        );
        let output = verify_release(Some(&path))
            .unwrap_or_else(|error| panic!("quality gate verification failed: {error}"));
        assert!(output.contains("release: qualified"));
        assert!(output.contains("required_suites=6"));
    }

    #[test]
    fn integrity_status_is_payload_free_and_reports_supported_generation() {
        let output = command(args(&["integrity", "status"]))
            .unwrap_or_else(|error| panic!("integrity status failed: {error}"));
        assert!(output.contains("integrity: supported generation=1"));
        assert!(output.contains("max_partitions=4096"));
    }

    #[test]
    fn compatibility_registry_command_is_read_only_and_validated() {
        let output = command(args(&["compat", "registry"]))
            .unwrap_or_else(|error| panic!("compatibility registry failed: {error}"));
        assert!(output.contains("compat registry: ok generation=1"));
        assert!(output.contains("writes=0"));
    }

    #[test]
    fn configuration_commands_validate_explain_and_redact() {
        let usage = command(args(&["help"]))
            .unwrap_or_else(|error| panic!("configuration help failed: {error}"));
        assert!(usage.contains("aequora config check <config.ron>"));
        assert!(usage.contains("aequora config diff <current.ron> <candidate.ron>"));
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/production.ron")
            .to_string_lossy()
            .into_owned();
        let checked = command(vec!["config".to_owned(), "check".to_owned(), path.clone()])
            .unwrap_or_else(|error| panic!("configuration check failed: {error}"));
        assert!(checked.contains("config: ok schema=1"));
        let effective = command(vec!["config".to_owned(), "effective".to_owned(), path])
            .unwrap_or_else(|error| panic!("effective configuration failed: {error}"));
        assert!(effective.contains("<redacted>"));
        assert!(!effective.contains("AEQUORA_DATABASE_URL"));
        let explanation = command(args(&["config", "explain", "runtime.batch_size"]))
            .unwrap_or_else(|error| panic!("configuration explanation failed: {error}"));
        assert!(explanation.contains("mutability=Reloadable"));
        assert!(explanation.contains("1..=4096"));
    }

    #[test]
    fn incident_explain_describes_fail_closed_read_only_boundary() {
        let output = command(args(&["incident", "explain"]))
            .unwrap_or_else(|error| panic!("incident explanation failed: {error}"));
        assert!(output.contains("tenant-authorized"));
        assert!(output.contains("replay is isolated"));
    }

    #[test]
    fn import_explain_keeps_mutation_host_owned() {
        let output = command(args(&["import", "explain"]))
            .unwrap_or_else(|error| panic!("import explanation failed: {error}"));
        assert!(output.contains("plan/validate are read-only"));
        assert!(output.contains("host authority adapter"));
    }

    #[test]
    fn bootstrap_explain_is_read_only_and_fail_closed() {
        let output = command(args(&["bootstrap", "explain"]))
            .unwrap_or_else(|error| panic!("bootstrap explanation failed: {error}"));
        assert!(output.contains("inspect/status are read-only"));
        assert!(output.contains("unchanged pending-intent digest"));
    }

    #[test]
    fn init_is_non_destructive_and_writes_a_safe_starter() {
        let root = fixture_dir();
        let target = root.path().join("client-app");
        let target_text = target.to_string_lossy().into_owned();
        command(vec![
            "init".to_owned(),
            target_text.clone(),
            "client".to_owned(),
        ])
        .unwrap_or_else(|error| panic!("starter generation failed: {error}"));
        let main = fs::read_to_string(target.join("src/main.rs"))
            .unwrap_or_else(|error| panic!("starter read failed: {error}"));
        assert!(main.contains("AequoraClient::builder"));
        assert!(command(vec!["init".to_owned(), target_text, "client".to_owned()]).is_err());
    }

    #[test]
    fn verify_export_checks_schema_records_and_digests() {
        let entity = CanonicalEntityId::new(1)
            .unwrap_or_else(|error| panic!("entity fixture failed: {error}"));
        let field = CanonicalFieldId::new(1)
            .unwrap_or_else(|error| panic!("field fixture failed: {error}"));
        let mut registry = SchemaRegistry::new();
        registry
            .register(EntitySchema {
                id: entity,
                name: "student".to_owned(),
                fields: vec![FieldSchema {
                    id: field,
                    name: "name".to_owned(),
                    field_type: CanonicalType::Text,
                    nullable: false,
                }],
            })
            .unwrap_or_else(|error| panic!("schema fixture failed: {error}"));
        let records = [CanonicalRecord {
            entity,
            key: CanonicalValue::Unsigned(1),
            fields: BTreeMap::from([(field, CanonicalValue::Text("Ada".to_owned()))]),
        }];
        let artifact = CanonicalExport::build(&registry, "fixture", 1, &records, 1)
            .unwrap_or_else(|error| panic!("artifact fixture failed: {error}"));
        let root = fixture_dir();
        let artifact_path = root.path().join("export.postcard");
        let schema_path = root.path().join("schema.ron");
        fs::write(
            &artifact_path,
            artifact
                .encode(ExportLimits::default())
                .unwrap_or_else(|error| panic!("artifact encoding failed: {error}")),
        )
        .unwrap_or_else(|error| panic!("artifact write failed: {error}"));
        fs::write(
            &schema_path,
            ron::ser::to_string_pretty(&registry, ron::ser::PrettyConfig::default())
                .unwrap_or_else(|error| panic!("schema encoding failed: {error}")),
        )
        .unwrap_or_else(|error| panic!("schema write failed: {error}"));
        let output = command(vec![
            "verify".to_owned(),
            "export".to_owned(),
            artifact_path.to_string_lossy().into_owned(),
            schema_path.to_string_lossy().into_owned(),
        ])
        .unwrap_or_else(|error| panic!("export verification failed: {error}"));
        assert!(output.contains("export: ok records=1"));
        let plan = command(vec![
            "import".to_owned(),
            "plan".to_owned(),
            artifact_path.to_string_lossy().into_owned(),
            schema_path.to_string_lossy().into_owned(),
        ])
        .unwrap_or_else(|error| panic!("import planning failed: {error}"));
        assert!(plan.contains("dry_run=true records=1 chunks=1"));
        assert!(plan.contains("writes=0"));
    }

    #[test]
    fn bounded_reader_stops_after_the_limit() {
        let root = fixture_dir();
        let path = root.path().join("oversized.ron");
        fs::write(&path, vec![b'x'; 1_025])
            .unwrap_or_else(|error| panic!("fixture write failed: {error}"));
        assert!(matches!(
            read_bounded(&path, 1_024),
            Err(CliError::InputLimit { maximum: 1_024, .. })
        ));
    }

    #[test]
    fn productization_commands_are_read_only_and_fail_closed() {
        let scope = concat!(env!("CARGO_MANIFEST_DIR"), "/../../release/v1-scope.ron");
        let readiness = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../release/v1-readiness.ron"
        );
        let scope_output = command(vec![
            "release".to_owned(),
            "v1-scope".to_owned(),
            scope.to_owned(),
        ])
        .unwrap_or_else(|error| panic!("scope command failed: {error}"));
        assert!(scope_output.contains("v1-scope: frozen"));
        assert!(scope_output.contains("writes=0"));

        let readiness_output = command(vec![
            "release".to_owned(),
            "readiness".to_owned(),
            readiness.to_owned(),
        ])
        .unwrap_or_else(|error| panic!("readiness command failed: {error}"));
        assert!(readiness_output.contains("eligible=false"));
        assert!(readiness_output.contains("writes=0"));

        let compatibility = command(vec!["compatibility".to_owned(), "check".to_owned()])
            .unwrap_or_else(|error| panic!("compatibility command failed: {error}"));
        assert!(compatibility.contains("compatibility: compatible"));

        let verbose = command(vec!["version".to_owned(), "--verbose".to_owned()])
            .unwrap_or_else(|error| panic!("verbose version command failed: {error}"));
        assert!(verbose.contains("registry-generation="));
        assert!(verbose.contains("store-format=adapter-versioned"));
    }
}
