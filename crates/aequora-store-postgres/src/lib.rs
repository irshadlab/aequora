//! `PostgreSQL` authoritative-store boundary and schema.
//!
//! The backend contract is deliberately transaction-oriented. A `SQLx` implementation can
//! satisfy it without exposing `sqlx::Transaction` to the rest of Aequora.

pub mod access_registry;
pub mod admin_store;
pub mod audit;
pub mod capabilities;
pub mod config;
pub mod device;
pub mod diagnostics;
pub mod epoch_witness;
pub mod errors;
pub mod feed_store;
pub mod governance;
pub mod health;
pub mod historical_classification;
pub mod job_store;
pub mod jobs;
pub mod journal;
pub mod ledger;
pub mod maintenance_workers;
pub mod migration;
pub mod neon;
pub mod object_store;
pub mod observability;
pub mod pool;
pub mod retention;
pub mod schedule_store;
pub mod scope;
pub mod side_effect_store;
pub mod snapshot;
pub mod snapshot_export;
pub mod tx;
pub mod version;
pub mod workflow_store;

pub use capabilities::{
    NEON_OPERATIONAL_PROFILE, POSTGRES_ADAPTER_IDENTITY, POSTGRES_AUTHORITY_FULL_PROFILE,
};
pub use config::{PostgresAdapterConfig, PostgresJournalConfig, PostgresTransactionConfig};
pub use device::{PostgresDeviceRecord, PostgresDeviceStatus};
pub use governance::PostgresRetentionPolicy;
pub use health::{PostgresReadiness, ReadinessCheck};
pub use jobs::{PostgresSideEffectIntent, PostgresSideEffectStatus};
pub use observability::{PostgresMetrics, PostgresMetricsSnapshot};
pub use retention::{PostgresRetentionDecision, PostgresRetentionLease};

use aequora_adapter_sdk as adapter_sdk;
use aequora_authority::executor::CurrentEntity;
use aequora_authority::side_effects::SideEffectIntent;
use aequora_authority::{
    AuthorityController, AuthorityPromotionPolicy, AuthorityRole, AuthorityRuntimeMode,
    AuthorityState, AuthorityTransitionManifest, ExternalEpochRegistry, PromotionClass,
    RecoveryVerification, TransitionReason,
};
use aequora_live::{HintBroker, HintSubscription, LiveError, LiveFailureKind, SyncHint};
use aequora_protocol::integrity::{
    CURRENT_HASH_SCHEMA, CanonicalEntity, IntegrityGeneration, IntegritySnapshot, IntegritySupport,
    PartitionScheme,
};
use aequora_protocol::{
    ChangeKind, OperationAck, OperationRejection, Partition, RemoteChange, SnapshotEntity,
};
use aequora_store::{
    AdapterCapabilities, AdapterManifest, AdapterManifestProvider, AdapterRole, AdapterTier,
    AuditLog, AuditOffset, AuditPage, AuthoritativeIntegritySource, ChangeJournal, ChangePage,
    CommitOperation, CommitOutcome, CorrelationLog, EntityReader, EntitySnapshot,
    IntegrityCapabilityProvider, JournalCompactor, OperationLedger, SnapshotDescriptor,
    SnapshotPage, SnapshotStore, StoreError, StoreErrorReason, TransactionCapabilities,
    TransactionCapabilityProvider,
};
use aequora_types::{
    ActorId, AuthorityEpoch, AuthorityId, AuthorityInstanceId, AuthorityTransitionId,
    CorrelationId, Cursor, DeviceId, EntityId, EntityRef, EntityType, EntityVersion, EventId,
    HybridTimestamp, LineageContext, LineageRef, NodeId, OperationId, Sequence, SnapshotId,
    SyncScopeId, TenantId,
};
use async_trait::async_trait;
use sqlx::{
    PgConnection, PgPool, Postgres, Row, Transaction,
    postgres::{PgConnectOptions, PgListener, PgPoolOptions, PgSslMode},
};
use std::time::Instant;
use std::{fmt, str::FromStr, sync::Arc, time::Duration};

/// `PostgreSQL` `LISTEN/NOTIFY` adapter for ephemeral, post-commit live hints.
///
/// The durable transaction must commit before [`HintBroker::publish`] is called. A notification
/// failure is deliberately independent from authoritative commit success.
#[derive(Clone, Debug)]
pub struct PostgresNotifyHintBroker {
    pool: PgPool,
    channel: Arc<str>,
}

impl PostgresNotifyHintBroker {
    /// Creates a broker on one fixed deployment channel.
    ///
    /// # Errors
    ///
    /// Rejects unsafe or empty channel identifiers.
    pub fn new(pool: PgPool, channel: impl Into<Arc<str>>) -> Result<Self, LiveError> {
        let channel = channel.into();
        if channel.is_empty()
            || channel.len() > 63
            || !channel
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(LiveError::new(
                LiveFailureKind::PermanentConfig,
                "invalid PostgreSQL notification channel",
            ));
        }
        Ok(Self { pool, channel })
    }

    fn encode(hint: SyncHint) -> Result<String, LiveError> {
        let bytes = postcard::to_stdvec(&hint)
            .map_err(|error| LiveError::new(LiveFailureKind::PermanentConfig, error.to_string()))?;
        let payload = hex::encode(bytes);
        if payload.len() >= 8_000 {
            return Err(LiveError::new(
                LiveFailureKind::PermanentConfig,
                "PostgreSQL notification payload exceeds limit",
            ));
        }
        Ok(payload)
    }

    fn decode(payload: &str) -> Result<SyncHint, LiveError> {
        let bytes = hex::decode(payload).map_err(|error| {
            LiveError::new(LiveFailureKind::ProtocolMismatch, error.to_string())
        })?;
        postcard::from_bytes(&bytes)
            .map_err(|error| LiveError::new(LiveFailureKind::ProtocolMismatch, error.to_string()))
    }
}

struct PostgresHintSubscription {
    listener: PgListener,
}

#[async_trait]
impl HintSubscription for PostgresHintSubscription {
    async fn next_hint(&mut self) -> Result<Option<SyncHint>, LiveError> {
        let notification = self.listener.recv().await.map_err(|error| {
            LiveError::new(LiveFailureKind::OptionalUnavailable, error.to_string())
        })?;
        PostgresNotifyHintBroker::decode(notification.payload()).map(Some)
    }
}

#[async_trait]
impl HintBroker for PostgresNotifyHintBroker {
    async fn publish(&self, hint: SyncHint) -> Result<(), LiveError> {
        let payload = Self::encode(hint)?;
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(self.channel.as_ref())
            .bind(payload)
            .execute(&self.pool)
            .await
            .map_err(|error| {
                LiveError::new(LiveFailureKind::OptionalUnavailable, error.to_string())
            })?;
        Ok(())
    }

    async fn subscribe(&self) -> Result<Box<dyn HintSubscription>, LiveError> {
        let mut listener = PgListener::connect_with(&self.pool)
            .await
            .map_err(|error| {
                LiveError::new(LiveFailureKind::OptionalUnavailable, error.to_string())
            })?;
        listener.listen(&self.channel).await.map_err(|error| {
            LiveError::new(LiveFailureKind::OptionalUnavailable, error.to_string())
        })?;
        Ok(Box::new(PostgresHintSubscription { listener }))
    }
}

/// `PostgreSQL` schema for opaque authoritative snapshots, scoped journals, and operation ledger.
/// Applications may include this migration in their own migration runner.
pub const MIGRATION_0001: &str = r"
CREATE TABLE IF NOT EXISTS aequora_entities (
    tenant_id UUID NOT NULL,
    entity_type INTEGER NOT NULL CHECK (entity_type BETWEEN 1 AND 65535),
    entity_id UUID NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    payload BYTEA NOT NULL,
    tombstone BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tenant_id, entity_type, entity_id)
);

CREATE TABLE IF NOT EXISTS aequora_scope_sequences (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence >= 0),
    PRIMARY KEY (tenant_id, scope_id)
);

CREATE TABLE IF NOT EXISTS aequora_journal_floors (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    minimum_cursor BIGINT NOT NULL CHECK (minimum_cursor >= 0),
    PRIMARY KEY (tenant_id, scope_id)
);

CREATE TABLE IF NOT EXISTS aequora_sync_events (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    operation_id UUID NOT NULL,
    entity_type INTEGER NOT NULL CHECK (entity_type BETWEEN 1 AND 65535),
    entity_id UUID NOT NULL,
    entity_version BIGINT NOT NULL CHECK (entity_version > 0),
    change_kind SMALLINT NOT NULL,
    payload BYTEA NOT NULL,
    physical_ms BIGINT NOT NULL,
    logical_clock INTEGER NOT NULL CHECK (logical_clock >= 0),
    clock_node UUID NOT NULL,
    PRIMARY KEY (tenant_id, scope_id, sequence),
    UNIQUE (tenant_id, operation_id)
);
CREATE INDEX IF NOT EXISTS aequora_sync_events_entity_idx
    ON aequora_sync_events (tenant_id, entity_type, entity_id);

CREATE TABLE IF NOT EXISTS aequora_entity_scopes (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    entity_type INTEGER NOT NULL CHECK (entity_type BETWEEN 1 AND 65535),
    entity_id UUID NOT NULL,
    PRIMARY KEY (tenant_id, scope_id, entity_type, entity_id),
    FOREIGN KEY (tenant_id, entity_type, entity_id)
        REFERENCES aequora_entities (tenant_id, entity_type, entity_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS aequora_applied_operations (
    tenant_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    entity_version BIGINT NOT NULL CHECK (entity_version > 0),
    scope_id UUID NOT NULL,
    server_sequence BIGINT NOT NULL CHECK (server_sequence > 0),
    PRIMARY KEY (tenant_id, operation_id)
);

CREATE TABLE IF NOT EXISTS aequora_audit_log (
    audit_offset BIGSERIAL PRIMARY KEY,
    tenant_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    actor_id UUID NOT NULL,
    device_id UUID NOT NULL,
    operation_kind INTEGER NOT NULL CHECK (operation_kind BETWEEN 0 AND 65535),
    entity_type INTEGER NOT NULL CHECK (entity_type BETWEEN 1 AND 65535),
    entity_id UUID NOT NULL,
    entity_version BIGINT NOT NULL CHECK (entity_version > 0),
    command_digest BYTEA NOT NULL CHECK (octet_length(command_digest) = 32),
    physical_ms BIGINT NOT NULL,
    logical_clock INTEGER NOT NULL CHECK (logical_clock >= 0),
    clock_node UUID NOT NULL,
    UNIQUE (tenant_id, operation_id)
);
CREATE INDEX IF NOT EXISTS aequora_audit_log_tenant_offset_idx
    ON aequora_audit_log (tenant_id, audit_offset);

CREATE TABLE IF NOT EXISTS aequora_snapshots (
    tenant_id UUID NOT NULL,
    snapshot_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    cursor_sequence BIGINT NOT NULL CHECK (cursor_sequence >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, snapshot_id)
);

CREATE TABLE IF NOT EXISTS aequora_snapshot_entities (
    tenant_id UUID NOT NULL,
    snapshot_id UUID NOT NULL,
    entity_order BIGINT NOT NULL CHECK (entity_order >= 0),
    entity_type INTEGER NOT NULL CHECK (entity_type BETWEEN 1 AND 65535),
    entity_id UUID NOT NULL,
    entity_version BIGINT NOT NULL CHECK (entity_version > 0),
    payload BYTEA NOT NULL,
    tombstone BOOLEAN NOT NULL,
    PRIMARY KEY (tenant_id, snapshot_id, entity_order),
    FOREIGN KEY (tenant_id, snapshot_id)
        REFERENCES aequora_snapshots (tenant_id, snapshot_id) ON DELETE CASCADE
);
";

/// Adds durable operation and event lineage to the ledger, journal, and audit log.
pub const MIGRATION_0002: &str = r"
ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS event_id UUID;
ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS correlation_id UUID;
ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS caused_by_kind SMALLINT;
ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS caused_by_id UUID;
UPDATE aequora_sync_events
SET event_id = operation_id,
    correlation_id = operation_id,
    caused_by_kind = 1,
    caused_by_id = operation_id
WHERE event_id IS NULL OR correlation_id IS NULL;
ALTER TABLE aequora_sync_events ALTER COLUMN event_id SET NOT NULL;
ALTER TABLE aequora_sync_events ALTER COLUMN correlation_id SET NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS aequora_sync_events_event_idx
    ON aequora_sync_events (tenant_id, event_id);

ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS event_id UUID;
ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS correlation_id UUID;
ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS caused_by_kind SMALLINT;
ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS caused_by_id UUID;
UPDATE aequora_applied_operations
SET event_id = operation_id,
    correlation_id = operation_id
WHERE event_id IS NULL OR correlation_id IS NULL;
ALTER TABLE aequora_applied_operations ALTER COLUMN event_id SET NOT NULL;
ALTER TABLE aequora_applied_operations ALTER COLUMN correlation_id SET NOT NULL;

ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS event_id UUID;
ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS correlation_id UUID;
ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS caused_by_kind SMALLINT;
ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS caused_by_id UUID;
UPDATE aequora_audit_log
SET event_id = operation_id,
    correlation_id = operation_id
WHERE event_id IS NULL OR correlation_id IS NULL;
ALTER TABLE aequora_audit_log ALTER COLUMN event_id SET NOT NULL;
ALTER TABLE aequora_audit_log ALTER COLUMN correlation_id SET NOT NULL;
CREATE INDEX IF NOT EXISTS aequora_audit_log_correlation_idx
    ON aequora_audit_log (tenant_id, correlation_id, audit_offset);
";

/// Adds durable authority metadata, commit fencing, and epoch-bound artifacts.
pub const MIGRATION_0003: &str = r"
CREATE TABLE IF NOT EXISTS aequora_authority_state (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    authority_id UUID NOT NULL,
    authority_epoch BIGINT NOT NULL CHECK (authority_epoch > 0),
    authority_instance_id UUID NOT NULL,
    role TEXT NOT NULL,
    fence_token BIGINT NOT NULL CHECK (fence_token > 0),
    runtime_mode TEXT NOT NULL,
    promotion_class TEXT NOT NULL,
    transition_id UUID NOT NULL,
    updated_at_unix_ms BIGINT NOT NULL CHECK (updated_at_unix_ms >= 0)
);

CREATE TABLE IF NOT EXISTS aequora_authority_transitions (
    transition_id UUID PRIMARY KEY,
    authority_id UUID NOT NULL,
    old_epoch BIGINT NOT NULL CHECK (old_epoch > 0),
    new_epoch BIGINT NOT NULL CHECK (new_epoch > 0),
    promotion_class TEXT NOT NULL,
    old_final_sequence BIGINT,
    new_base_sequence BIGINT NOT NULL CHECK (new_base_sequence >= 0),
    reason TEXT NOT NULL,
    created_at_unix_ms BIGINT NOT NULL CHECK (created_at_unix_ms >= 0),
    fence_token BIGINT NOT NULL CHECK (fence_token > 0),
    manifest_digest BYTEA NOT NULL CHECK (octet_length(manifest_digest) = 32)
);

ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS authority_id UUID;
ALTER TABLE aequora_sync_events ADD COLUMN IF NOT EXISTS authority_epoch BIGINT CHECK (authority_epoch > 0);
ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS authority_id UUID;
ALTER TABLE aequora_applied_operations ADD COLUMN IF NOT EXISTS authority_epoch BIGINT CHECK (authority_epoch > 0);
ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS authority_id UUID;
ALTER TABLE aequora_audit_log ADD COLUMN IF NOT EXISTS authority_epoch BIGINT CHECK (authority_epoch > 0);
ALTER TABLE aequora_snapshots ADD COLUMN IF NOT EXISTS authority_id UUID;
ALTER TABLE aequora_snapshots ADD COLUMN IF NOT EXISTS authority_epoch BIGINT CHECK (authority_epoch > 0);
";

/// Adds the detailed Part 37 ledger binding, durable intents, devices, retention, and metadata.
pub const MIGRATION_0004: &str = r"
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS payload_digest BYTEA;
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS operation_kind INTEGER;
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS schema_version INTEGER NOT NULL DEFAULT 1;
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'committed';
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS outcome_bytes BYTEA;
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS handler_version INTEGER NOT NULL DEFAULT 1;
ALTER TABLE aequora_applied_operations
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now();
UPDATE aequora_applied_operations ledger
   SET payload_digest = audit.command_digest,
       operation_kind = audit.operation_kind
  FROM aequora_audit_log audit
 WHERE ledger.tenant_id = audit.tenant_id
   AND ledger.operation_id = audit.operation_id
   AND (ledger.payload_digest IS NULL OR ledger.operation_kind IS NULL);
ALTER TABLE aequora_applied_operations
    ADD CONSTRAINT aequora_operation_payload_digest_size
    CHECK (octet_length(payload_digest) = 32) NOT VALID;
ALTER TABLE aequora_applied_operations
    VALIDATE CONSTRAINT aequora_operation_payload_digest_size;
ALTER TABLE aequora_applied_operations ALTER COLUMN payload_digest SET NOT NULL;
ALTER TABLE aequora_applied_operations ALTER COLUMN operation_kind SET NOT NULL;

CREATE TABLE IF NOT EXISTS aequora_side_effect_jobs (
    tenant_id UUID NOT NULL,
    job_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    kind INTEGER NOT NULL CHECK (kind BETWEEN 0 AND 65535),
    payload BYTEA NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending','in_flight','completed','failed')),
    retry_count INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, job_id),
    CONSTRAINT aequora_side_effect_operation_fk
        FOREIGN KEY (tenant_id, operation_id)
        REFERENCES aequora_applied_operations (tenant_id, operation_id)
        ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS aequora_side_effect_claim_idx
    ON aequora_side_effect_jobs (status, available_at, tenant_id);

CREATE TABLE IF NOT EXISTS aequora_devices (
    tenant_id UUID NOT NULL,
    device_id UUID NOT NULL,
    actor_id UUID NOT NULL,
    public_key BYTEA NOT NULL,
    binding_generation BIGINT NOT NULL CHECK (binding_generation > 0),
    status TEXT NOT NULL CHECK (status IN ('active','revoked','retired')),
    last_seen_unix_ms BIGINT NOT NULL CHECK (last_seen_unix_ms >= 0),
    last_ack_sequence BIGINT NOT NULL CHECK (last_ack_sequence >= 0),
    PRIMARY KEY (tenant_id, device_id)
);

CREATE TABLE IF NOT EXISTS aequora_retention_leases (
    tenant_id UUID NOT NULL,
    device_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    ack_sequence BIGINT NOT NULL CHECK (ack_sequence >= 0),
    last_active_unix_ms BIGINT NOT NULL CHECK (last_active_unix_ms >= 0),
    lease_expiry_unix_ms BIGINT NOT NULL CHECK (lease_expiry_unix_ms >= last_active_unix_ms),
    PRIMARY KEY (tenant_id, device_id, scope_id),
    CONSTRAINT aequora_retention_device_fk
        FOREIGN KEY (tenant_id, device_id)
        REFERENCES aequora_devices (tenant_id, device_id)
        ON DELETE RESTRICT
);
CREATE INDEX IF NOT EXISTS aequora_retention_floor_idx
    ON aequora_retention_leases (tenant_id, scope_id, ack_sequence);

CREATE TABLE IF NOT EXISTS aequora_retention_policies (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    retain_from_sequence BIGINT NOT NULL CHECK (retain_from_sequence >= 0),
    legal_hold BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at_unix_ms BIGINT NOT NULL CHECK (updated_at_unix_ms >= 0),
    PRIMARY KEY (tenant_id, scope_id)
);

ALTER TABLE aequora_snapshots ADD COLUMN IF NOT EXISTS manifest_digest BYTEA;
ALTER TABLE aequora_snapshots ADD COLUMN IF NOT EXISTS object_keys BYTEA;
ALTER TABLE aequora_snapshots
    ADD COLUMN IF NOT EXISTS publication_status TEXT NOT NULL DEFAULT 'published'
    CHECK (publication_status IN ('staged','verified','published','retired'));

CREATE TABLE IF NOT EXISTS aequora_archive_ranges (
    tenant_id UUID NOT NULL,
    scope_id UUID NOT NULL,
    authority_epoch BIGINT NOT NULL CHECK (authority_epoch > 0),
    start_sequence BIGINT NOT NULL CHECK (start_sequence >= 0),
    end_sequence BIGINT NOT NULL CHECK (end_sequence >= start_sequence),
    object_key TEXT NOT NULL,
    digest BYTEA NOT NULL CHECK (octet_length(digest) = 32),
    PRIMARY KEY (tenant_id, scope_id, authority_epoch, start_sequence)
);
";

const MIGRATION_LEDGER_SQL: &str = r"
CREATE TABLE IF NOT EXISTS aequora_schema_migrations (
    version INTEGER PRIMARY KEY CHECK (version > 0),
    name TEXT NOT NULL,
    checksum BYTEA NOT NULL CHECK (octet_length(checksum) = 32),
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
";

/// Latest `PostgreSQL` schema revision understood by this Aequora release.
pub const POSTGRES_SCHEMA_VERSION: u32 = POSTGRES_MIGRATIONS[POSTGRES_MIGRATIONS.len() - 1].version;

/// Versioned role and capability declaration for the built-in `PostgreSQL` authority adapter.
pub const POSTGRES_ADAPTER_MANIFEST: AdapterManifest = AdapterManifest {
    name: "postgresql",
    adapter_version: env!("CARGO_PKG_VERSION"),
    tested_aequora_version: env!("CARGO_PKG_VERSION"),
    tested_database_versions: &["18"],
    roles: &[
        AdapterRole::AuthoritativeWritable,
        AdapterRole::ReadOnlySource,
        AdapterRole::SnapshotSource,
    ],
    tier: AdapterTier::FullProduction,
    capabilities: AdapterCapabilities::FULL_AUTHORITATIVE,
    limitations: &[],
};

const POSTGRES_SDK_ROLES: &[adapter_sdk::AdapterRole] = &[
    adapter_sdk::AdapterRole::AuthoritativeStore,
    adapter_sdk::AdapterRole::JournalStore,
    adapter_sdk::AdapterRole::OperationLedgerStore,
    adapter_sdk::AdapterRole::SnapshotStore,
    adapter_sdk::AdapterRole::IntegrityStore,
];

const POSTGRES_SDK_CAPABILITIES: &[adapter_sdk::AdapterCapability] = &[
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::ATOMIC_AUTHORITATIVE_COMMIT),
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::COMPARE_AND_SWAP),
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::JOURNAL),
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::OPERATION_LEDGER),
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::MIGRATIONS),
    adapter_sdk::AdapterCapability {
        id: adapter_sdk::CapabilityId::SNAPSHOT,
        version: adapter_sdk::CapabilityVersion::V1,
        level: adapter_sdk::CapabilityLevel::Snapshot(adapter_sdk::SnapshotLevel::Streaming),
    },
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::INTEGRITY),
    adapter_sdk::AdapterCapability::v1(adapter_sdk::CapabilityId::AUDIT),
];

/// Part 36 machine-readable manifest for the official `PostgreSQL` authority adapter.
///
/// A deployment must still supply a matching [`adapter_sdk::CertifiedEnvironment`] before these
/// claims satisfy production startup requirements. Neon is certified as a separate deployment
/// environment even though it uses this adapter implementation.
pub const POSTGRES_STORAGE_ADAPTER_MANIFEST: adapter_sdk::AdapterManifest =
    adapter_sdk::AdapterManifest {
        descriptor: adapter_sdk::AdapterDescriptor {
            adapter_id: adapter_sdk::AdapterId(0xae01),
            name: "aequora-postgresql-authority",
            version: adapter_sdk::AdapterVersion::new(0, 1, 0),
            store_kind: adapter_sdk::StoreKind::NetworkDatabase,
        },
        roles: POSTGRES_SDK_ROLES,
        capabilities: POSTGRES_SDK_CAPABILITIES,
        support: adapter_sdk::AdapterSupport::Official,
        supported_engine_versions: &["PostgreSQL 18"],
        supported_targets: &["x86_64-unknown-linux-gnu"],
        known_limitations: &[
            "Neon and other managed PostgreSQL services require deployment-specific certification",
            "fencing is composed through the authority epoch store rather than this manifest",
        ],
        concurrency: adapter_sdk::ConcurrencyModel::MultiWriter,
        maintainer_owned: true,
        release_evidence_complete: true,
    };

#[derive(Clone, Copy)]
struct PostgresMigration {
    version: u32,
    name: &'static str,
    sql: &'static str,
}

struct AppliedMigration {
    version: i32,
    name: String,
    checksum: Vec<u8>,
}

const POSTGRES_MIGRATIONS: &[PostgresMigration] = &[
    PostgresMigration {
        version: 1,
        name: "initial_authoritative_schema",
        sql: MIGRATION_0001,
    },
    PostgresMigration {
        version: 2,
        name: "durable_causality_and_lineage",
        sql: MIGRATION_0002,
    },
    PostgresMigration {
        version: 3,
        name: "authority_failover_and_epoch_binding",
        sql: MIGRATION_0003,
    },
    PostgresMigration {
        version: 4,
        name: "postgres_authority_full_profile",
        sql: MIGRATION_0004,
    },
    PostgresMigration {
        version: 5,
        name: "durable_job_store",
        sql: job_store::MIGRATION_0005,
    },
    PostgresMigration {
        version: 6,
        name: "durable_recurring_schedules",
        sql: schedule_store::MIGRATION_0006,
    },
    PostgresMigration {
        version: 7,
        name: "side_effect_execution_fences",
        sql: side_effect_store::MIGRATION_0007,
    },
    PostgresMigration {
        version: 8,
        name: "durable_admin_store",
        sql: admin_store::MIGRATION_0008,
    },
    PostgresMigration {
        version: 9,
        name: "durable_dynamic_policy_history",
        sql: admin_store::MIGRATION_0009,
    },
    PostgresMigration {
        version: 10,
        name: "durable_scope_change_feed",
        sql: feed_store::MIGRATION_0010,
    },
    PostgresMigration {
        version: 11,
        name: "durable_feed_recovery",
        sql: feed_store::MIGRATION_0011,
    },
    PostgresMigration {
        version: 12,
        name: "durable_feed_reviewed_boundary",
        sql: feed_store::MIGRATION_0012,
    },
    PostgresMigration {
        version: 13,
        name: "bounded_feed_retention_pins",
        sql: feed_store::retention::MIGRATION_0013,
    },
    PostgresMigration {
        version: 14,
        name: "durable_staged_feed_rebuild",
        sql: feed_store::MIGRATION_0014,
    },
    PostgresMigration {
        version: 15,
        name: "durable_workflow_event_receipts",
        sql: workflow_store::MIGRATION_0015,
    },
    PostgresMigration {
        version: 16,
        name: "staged_feed_initial_bootstrap",
        sql: feed_store::MIGRATION_0016,
    },
    PostgresMigration {
        version: 17,
        name: "reviewed_feed_retention_renewals",
        sql: feed_store::retention::MIGRATION_0017,
    },
    PostgresMigration {
        version: 18,
        name: "durable_workflow_timer_delivery",
        sql: workflow_store::MIGRATION_0018,
    },
    PostgresMigration {
        version: 19,
        name: "durable_internal_feed_archive_receipts",
        sql: feed_store::MIGRATION_0019,
    },
    PostgresMigration {
        version: 20,
        name: "required_feed_archive_compaction",
        sql: feed_store::MIGRATION_0020,
    },
    PostgresMigration {
        version: 21,
        name: "durable_feed_broker_outbox",
        sql: feed_store::MIGRATION_0021,
    },
    PostgresMigration {
        version: 22,
        name: "reviewed_prior_epoch_feed_broker_receipts",
        sql: feed_store::MIGRATION_0022,
    },
    PostgresMigration {
        version: 23,
        name: "reviewed_fenced_broker_retry",
        sql: feed_store::MIGRATION_0023,
    },
    PostgresMigration {
        version: 24,
        name: "reviewed_prior_epoch_broker_disposition",
        sql: feed_store::MIGRATION_0024,
    },
    PostgresMigration {
        version: 25,
        name: "attested_feed_epoch_boundaries",
        sql: feed_store::MIGRATION_0025,
    },
    PostgresMigration {
        version: 26,
        name: "compaction_safe_feed_epoch_prefixes",
        sql: feed_store::MIGRATION_0026,
    },
    PostgresMigration {
        version: 27,
        name: "durable_feed_partition_membership",
        sql: feed_store::MIGRATION_0027,
    },
    PostgresMigration {
        version: 28,
        name: "durable_feed_scope_groups",
        sql: feed_store::MIGRATION_0028,
    },
    PostgresMigration {
        version: 29,
        name: "pending_workflow_timer_discovery",
        sql: workflow_store::MIGRATION_0029,
    },
    PostgresMigration {
        version: 30,
        name: "durable_provider_result_commands",
        sql: side_effect_store::MIGRATION_0030,
    },
    PostgresMigration {
        version: 31,
        name: "reviewed_feed_partition_cutovers",
        sql: feed_store::MIGRATION_0031,
    },
    PostgresMigration {
        version: 32,
        name: "feed_partition_drain_barriers",
        sql: feed_store::MIGRATION_0032,
    },
    PostgresMigration {
        version: 33,
        name: "ordered_cross_scope_feed",
        sql: feed_store::MIGRATION_0033,
    },
    PostgresMigration {
        version: 34,
        name: "ordered_feed_compaction_boundary",
        sql: feed_store::MIGRATION_0034,
    },
    PostgresMigration {
        version: 35,
        name: "archive_order_evidence",
        sql: feed_store::MIGRATION_0035,
    },
    PostgresMigration {
        version: 36,
        name: "ordered_feed_broker_outbox",
        sql: feed_store::MIGRATION_0036,
    },
    PostgresMigration {
        version: 37,
        name: "ordered_feed_broker_retry",
        sql: feed_store::MIGRATION_0037,
    },
    PostgresMigration {
        version: 38,
        name: "ordered_feed_broker_rollover",
        sql: feed_store::MIGRATION_0038,
    },
    PostgresMigration {
        version: 39,
        name: "ordered_broker_prior_receipt",
        sql: feed_store::MIGRATION_0039,
    },
    PostgresMigration {
        version: 40,
        name: "feed_quarantine_rebuild_evidence",
        sql: feed_store::MIGRATION_0040,
    },
    PostgresMigration {
        version: 41,
        name: "ordered_broker_prior_disposition",
        sql: feed_store::MIGRATION_0041,
    },
    PostgresMigration {
        version: 42,
        name: "feed_quarantine_audited_disposition",
        sql: feed_store::MIGRATION_0042,
    },
    PostgresMigration {
        version: 43,
        name: "feed_quarantine_archive_repair",
        sql: feed_store::MIGRATION_0043,
    },
    PostgresMigration {
        version: 44,
        name: "feed_partition_cutover_schedule",
        sql: feed_store::MIGRATION_0044,
    },
    PostgresMigration {
        version: 45,
        name: "admin_feed_consumer_status",
        sql: admin_store::MIGRATION_0045,
    },
    PostgresMigration {
        version: 46,
        name: "admin_maintenance_receipts",
        sql: admin_store::MIGRATION_0046,
    },
    PostgresMigration {
        version: 47,
        name: "authority_emergency_write_fence",
        sql: admin_store::MIGRATION_0047,
    },
    PostgresMigration {
        version: 48,
        name: "authority_maintenance_write_policy",
        sql: admin_store::MIGRATION_0048,
    },
    PostgresMigration {
        version: 49,
        name: "admin_job_receipts",
        sql: admin_store::MIGRATION_0049,
    },
    PostgresMigration {
        version: 50,
        name: "admin_provider_lookup_only",
        sql: admin_store::MIGRATION_0050,
    },
    PostgresMigration {
        version: 51,
        name: "admin_dynamic_policy_receipts",
        sql: admin_store::MIGRATION_0051,
    },
    PostgresMigration {
        version: 52,
        name: "provider_lookup_deadline_fence",
        sql: admin_store::MIGRATION_0052,
    },
    PostgresMigration {
        version: 53,
        name: "admin_device_revocation",
        sql: admin_store::MIGRATION_0053,
    },
    PostgresMigration {
        version: 54,
        name: "admin_tenant_access",
        sql: admin_store::MIGRATION_0054,
    },
    PostgresMigration {
        version: 55,
        name: "snapshot_publication_verification",
        sql: admin_store::MIGRATION_0055,
    },
    PostgresMigration {
        version: 56,
        name: "admin_snapshot_expiry",
        sql: admin_store::MIGRATION_0056,
    },
    PostgresMigration {
        version: 57,
        name: "admin_snapshot_build_jobs",
        sql: admin_store::MIGRATION_0057,
    },
    PostgresMigration {
        version: 58,
        name: "admin_integrity_scan_jobs",
        sql: admin_store::MIGRATION_0058,
    },
    PostgresMigration {
        version: 59,
        name: "admin_remote_integrity_repairs",
        sql: admin_store::MIGRATION_0059,
    },
    PostgresMigration {
        version: 60,
        name: "admin_tenant_legal_holds",
        sql: admin_store::MIGRATION_0060,
    },
    PostgresMigration {
        version: 61,
        name: "admin_compatibility_policy_publication",
        sql: admin_store::MIGRATION_0061,
    },
    PostgresMigration {
        version: 62,
        name: "admin_legal_hold_selectors",
        sql: admin_store::MIGRATION_0062,
    },
    PostgresMigration {
        version: 63,
        name: "admin_bounded_audit_export",
        sql: admin_store::MIGRATION_0063,
    },
    PostgresMigration {
        version: 64,
        name: "admin_expired_audit_export_purge",
        sql: admin_store::MIGRATION_0064,
    },
    PostgresMigration {
        version: 65,
        name: "admin_regional_drain",
        sql: admin_store::MIGRATION_0065,
    },
    PostgresMigration {
        version: 66,
        name: "admin_device_rebootstrap",
        sql: admin_store::MIGRATION_0066,
    },
    PostgresMigration {
        version: 67,
        name: "admin_scope_generation",
        sql: admin_store::MIGRATION_0067,
    },
    PostgresMigration {
        version: 68,
        name: "admin_classified_legal_holds",
        sql: admin_store::MIGRATION_0068,
    },
    PostgresMigration {
        version: 69,
        name: "opaque_credentials_and_scope_grants",
        sql: access_registry::MIGRATION_0069,
    },
    PostgresMigration {
        version: 70,
        name: "subject_classification_history",
        sql: governance::MIGRATION_0070,
    },
    PostgresMigration {
        version: 71,
        name: "historical_subject_coverage",
        sql: historical_classification::MIGRATION_0071,
    },
    PostgresMigration {
        version: 72,
        name: "admin_snapshot_export_custody",
        sql: admin_store::MIGRATION_0072,
    },
    PostgresMigration {
        version: 73,
        name: "external_identity_binding",
        sql: access_registry::MIGRATION_0073,
    },
    PostgresMigration {
        version: 74,
        name: "promotion_host_receipts",
        sql: epoch_witness::MIGRATION_0074,
    },
    PostgresMigration {
        version: 75,
        name: "reviewed_governance_work",
        sql: admin_store::MIGRATION_0075,
    },
    PostgresMigration {
        version: 76,
        name: "archive_subject_coverage",
        sql: feed_store::MIGRATION_0076,
    },
    PostgresMigration {
        version: 77,
        name: "incident_bundle_custody_access",
        sql: admin_store::MIGRATION_0077,
    },
    PostgresMigration {
        version: 78,
        name: "reviewed_promotion_admin",
        sql: admin_store::MIGRATION_0078,
    },
    PostgresMigration {
        version: 79,
        name: "incident_registry",
        sql: admin_store::MIGRATION_0079,
    },
    PostgresMigration {
        version: 80,
        name: "fenced_incident_custody",
        sql: admin_store::MIGRATION_0080,
    },
];

/// Applied and expected `PostgreSQL` schema revisions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresSchemaStatus {
    /// Highest migration recorded by the connected database.
    pub applied_version: u32,
    /// Highest migration supported by this Aequora build.
    pub expected_version: u32,
}

impl PostgresSchemaStatus {
    /// Whether the database is ready for this Aequora build.
    #[must_use]
    pub const fn is_current(self) -> bool {
        self.applied_version == self.expected_version
    }
}

/// Authoritative projection produced by an application-owned `PostgreSQL` commit hook.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PostgresCommitHookOutcome {
    authoritative_payload: Vec<u8>,
    side_effect_intents: Vec<PostgresSideEffectIntent>,
    typed_side_effect_intents: Vec<SideEffectIntent>,
}

/// Failure returned by an application-owned commit hook.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PostgresCommitHookError {
    /// Expected authorization/business validation failure that must be returned to the client.
    Rejected(OperationRejection),
    /// Storage failure that follows the ordinary adapter retry/permanence rules.
    Store(StoreError),
}

impl From<StoreError> for PostgresCommitHookError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl PostgresCommitHookOutcome {
    /// Wraps the application projection that Aequora must persist and journal after the hook's
    /// domain mutation succeeds.
    #[must_use]
    pub fn new(authoritative_payload: Vec<u8>) -> Self {
        Self {
            authoritative_payload,
            side_effect_intents: Vec::new(),
            typed_side_effect_intents: Vec::new(),
        }
    }

    /// Adds retry-stable external side-effect intents that must commit with Tx B.
    #[must_use]
    pub fn with_side_effect_intents(
        mut self,
        side_effect_intents: Vec<PostgresSideEffectIntent>,
    ) -> Self {
        self.side_effect_intents = side_effect_intents;
        self
    }

    /// Adds typed intents to the authoritative publication. Each intent must match the
    /// committing tenant, operation ID, and correlation ID.
    #[must_use]
    pub fn with_typed_side_effect_intents(mut self, intents: Vec<SideEffectIntent>) -> Self {
        self.typed_side_effect_intents = intents;
        self
    }
}

/// Application-owned domain mutation joined to Aequora's authoritative transaction.
///
/// The hook runs only for a new operation, after operation/entity locks and version validation,
/// and before any Aequora entity, journal, ledger, or audit write. Returning an error rolls back
/// the complete transaction. Implementations must therefore be deterministic and safe to invoke
/// again when `PostgreSQL` requests a whole-transaction retry.
///
/// The hook deliberately lives in the `PostgreSQL` edge adapter: Aequora's protocol and store
/// traits remain independent of `SQLx` and of application domain tables.
#[async_trait]
pub trait PostgresCommitHook: Send + Sync {
    /// Applies and validates the application-owned effect in `transaction`.
    async fn apply(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        commit: &CommitOperation,
    ) -> Result<PostgresCommitHookOutcome, PostgresCommitHookError>;
}

/// Application-owned bootstrap materialization joined to Aequora's repeatable-read snapshot.
///
/// The hook may project authoritative application tables into Aequora by calling
/// [`materialize_snapshot_entity`]. It runs after snapshot isolation is established and before
/// the journal cursor and entity view are captured, so the resulting snapshot cannot miss a
/// concurrent change while claiming a later cursor.
#[async_trait]
pub trait PostgresSnapshotHook: Send + Sync {
    /// Materializes every entity visible in the requested tenant, scope, and partitions.
    async fn materialize(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
    ) -> Result<(), StoreError>;
}

/// One additional authorized scope delivery for a server-originated projection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresFanoutDelivery {
    /// Scope whose journal receives the projection.
    pub scope_id: SyncScopeId,
    /// Unique event identity for this delivery.
    pub operation_id: OperationId,
    /// Stable identity of this derived fan-out journal event.
    pub event_id: EventId,
}

#[derive(Clone, Copy, Debug, Default)]
struct NoopPostgresCommitHook;

#[async_trait]
impl PostgresCommitHook for NoopPostgresCommitHook {
    async fn apply(
        &self,
        _transaction: &mut Transaction<'_, Postgres>,
        commit: &CommitOperation,
    ) -> Result<PostgresCommitHookOutcome, PostgresCommitHookError> {
        Ok(PostgresCommitHookOutcome::new(commit.payload.clone()))
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct NoopPostgresSnapshotHook;

#[async_trait]
impl PostgresSnapshotHook for NoopPostgresSnapshotHook {
    async fn materialize(
        &self,
        _transaction: &mut Transaction<'_, Postgres>,
        _tenant: TenantId,
        _scope: SyncScopeId,
        _partitions: &[Partition],
    ) -> Result<(), StoreError> {
        Ok(())
    }
}

/// Concrete `SQLx` `PostgreSQL` backend implementing every authoritative storage capability.
#[derive(Clone)]
pub struct SqlxPostgresBackend {
    pool: PgPool,
    commit_hook: Arc<dyn PostgresCommitHook>,
    snapshot_hook: Arc<dyn PostgresSnapshotHook>,
    transaction_config: PostgresTransactionConfig,
    transaction_pooling: bool,
    journal_config: PostgresJournalConfig,
    metrics: PostgresMetrics,
    failure_observer: Option<Arc<dyn Fn(PostgresCommitFailure) + Send + Sync>>,
}

impl fmt::Debug for SqlxPostgresBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqlxPostgresBackend")
            .field("pool", &self.pool)
            .field("commit_hook", &"application-owned")
            .field("snapshot_hook", &"application-owned")
            .field("transaction_config", &self.transaction_config)
            .field("transaction_pooling", &self.transaction_pooling)
            .field("journal_config", &self.journal_config)
            .field("metrics", &self.metrics.snapshot())
            .field("failure_observer", &self.failure_observer.is_some())
            .finish()
    }
}

impl TransactionCapabilityProvider for SqlxPostgresBackend {
    fn transaction_capabilities(&self) -> TransactionCapabilities {
        TransactionCapabilities::FULL_AUTHORITATIVE
    }
}

impl IntegrityCapabilityProvider for SqlxPostgresBackend {
    fn integrity_support(&self) -> IntegritySupport {
        IntegritySupport::SnapshotOnly
    }
}

impl AdapterManifestProvider for SqlxPostgresBackend {
    fn adapter_manifest(&self) -> AdapterManifest {
        POSTGRES_ADAPTER_MANIFEST
    }
}

/// Bounded application-side pool behavior for regular and serverless `PostgreSQL` deployments.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PostgresPoolConfig {
    /// Maximum connections opened by one Aequora process.
    pub max_connections: u32,
    /// Warm connections retained even when the application is idle.
    pub min_connections: u32,
    /// Maximum time to wait for a healthy pooled connection.
    pub acquire_timeout: Duration,
    /// Maximum time an unused connection remains open.
    pub idle_timeout: Option<Duration>,
    /// Maximum lifetime of one underlying database connection.
    pub max_lifetime: Option<Duration>,
}

impl PostgresPoolConfig {
    /// Creates a conservative pool for an ordinary long-running `PostgreSQL` server.
    #[must_use]
    pub const fn new(max_connections: u32) -> Self {
        Self {
            max_connections,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(30),
            idle_timeout: Some(Duration::from_secs(10 * 60)),
            max_lifetime: Some(Duration::from_secs(30 * 60)),
        }
    }

    /// Creates a scale-to-zero-friendly pool for a Neon pooled runtime endpoint.
    ///
    /// Keeping no minimum connections and reaping idle connections allows the Neon compute to
    /// suspend. Callers should still size `max_connections` across all application replicas.
    #[must_use]
    pub const fn neon(max_connections: u32) -> Self {
        Self {
            max_connections,
            min_connections: 0,
            acquire_timeout: Duration::from_secs(30),
            idle_timeout: Some(Duration::from_secs(5 * 60)),
            max_lifetime: Some(Duration::from_secs(30 * 60)),
        }
    }
}

impl Default for PostgresPoolConfig {
    fn default() -> Self {
        Self::new(10)
    }
}

#[async_trait]
impl aequora_authority::executor::SyncBindingAuthorizer for SqlxPostgresBackend {
    async fn binding_is_allowed(
        &self,
        identity: aequora_authority::executor::BoundSyncIdentity,
    ) -> Result<bool, aequora_authority::admin::AdminError> {
        self.registered_sync_identity_is_allowed(
            identity.auth.tenant_id,
            identity.auth.device_id,
            identity.auth.actor_id,
            identity.binding_generation,
        )
        .await
        .map_err(|_| aequora_authority::admin::AdminError::StoreUnavailable)
    }
}

impl SqlxPostgresBackend {
    /// Connects a bounded `SQLx` pool and installs the Aequora schema.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when the pool cannot connect or migration fails.
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self, StoreError> {
        Self::connect_with_config(database_url, PostgresPoolConfig::new(max_connections)).await
    }

    /// Connects using explicit pool lifecycle settings and migrates through the same URL.
    ///
    /// This is appropriate for ordinary `PostgreSQL` servers. For Neon, use
    /// [`Self::connect_neon`] so schema installation uses the direct endpoint.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when URL parsing, migration, or runtime connection fails.
    pub async fn connect_with_config(
        database_url: &str,
        config: PostgresPoolConfig,
    ) -> Result<Self, StoreError> {
        Self::connect_with_adapter_config(
            database_url,
            database_url,
            PostgresAdapterConfig {
                pool: config,
                ..PostgresAdapterConfig::default()
            },
            false,
        )
        .await
    }

    /// Migrates through a direct/admin URL, closes it, then opens the runtime pool separately.
    ///
    /// This supports deployments where schema changes and application traffic intentionally use
    /// different connection endpoints or roles.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when either URL is invalid, migration fails, or the runtime pool
    /// cannot connect.
    pub async fn connect_with_migration_url(
        runtime_database_url: &str,
        migration_database_url: &str,
        config: PostgresPoolConfig,
    ) -> Result<Self, StoreError> {
        Self::connect_with_adapter_config(
            runtime_database_url,
            migration_database_url,
            PostgresAdapterConfig {
                pool: config,
                ..PostgresAdapterConfig::default()
            },
            false,
        )
        .await
    }

    /// Connects to Neon using a pooled runtime URL and a direct migration URL.
    ///
    /// Both URLs are forced to `verify-full`, regardless of their query parameters, so TLS
    /// certificate and hostname validation cannot silently fall back. The pooled connection is
    /// used only for normal transactions; the direct pool is closed immediately after migration.
    /// The hostnames must identify the same endpoint with and without the `-pooler` suffix,
    /// and both URLs must select the same database. Migration and runtime roles may differ.
    /// Transaction-scoped advisory locks remain compatible with Neon transaction pooling.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when either Neon URL is invalid, migration fails, or the pooled
    /// runtime connection cannot be established.
    pub async fn connect_neon(
        pooled_database_url: &str,
        direct_database_url: &str,
        max_connections: u32,
    ) -> Result<Self, StoreError> {
        Self::connect_neon_with_config(
            pooled_database_url,
            direct_database_url,
            PostgresPoolConfig::neon(max_connections),
        )
        .await
    }

    /// Connects to Neon with caller-controlled scale-to-zero pool limits.
    ///
    /// Start with [`PostgresPoolConfig::neon`] and adjust its public fields only when deployment
    /// concurrency or cold-start measurements justify a different value.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when either Neon URL is invalid, migration fails, or the pooled
    /// runtime connection cannot be established.
    pub async fn connect_neon_with_config(
        pooled_database_url: &str,
        direct_database_url: &str,
        config: PostgresPoolConfig,
    ) -> Result<Self, StoreError> {
        let config = PostgresAdapterConfig {
            pool: config,
            ..PostgresAdapterConfig::default()
        };
        config.validate().map_err(corrupt)?;
        let runtime = parse_connect_options(pooled_database_url, true)?;
        let migration = parse_connect_options(direct_database_url, true)?;
        validate_neon_endpoints(&runtime, &migration)?;
        connect_separate(runtime, migration, config, true).await
    }

    /// Connects with the complete typed Part 37 configuration.
    ///
    /// The DSNs remain separate secret inputs and are never stored in the configuration value or
    /// emitted through `Debug`. Set `verify_full` to require verified TLS on both endpoints.
    /// Use [`Self::connect_neon_with_config`] for Neon transaction pooling.
    ///
    /// # Errors
    ///
    /// Returns a permanent error for unsafe bounds or a typed storage error for connection and
    /// migration failures.
    pub async fn connect_with_adapter_config(
        runtime_database_url: &str,
        migration_database_url: &str,
        config: PostgresAdapterConfig,
        verify_full: bool,
    ) -> Result<Self, StoreError> {
        config.validate().map_err(corrupt)?;
        let runtime = parse_connect_options(runtime_database_url, verify_full)?;
        let migration = parse_connect_options(migration_database_url, verify_full)?;
        connect_separate(runtime, migration, config, false).await
    }

    async fn begin_authority_transaction(
        &self,
        begin: &'static str,
    ) -> Result<Transaction<'static, Postgres>, StoreError> {
        let mut transaction = self.pool.begin_with(begin).await.map_err(postgres_error)?;
        if self.transaction_pooling {
            apply_transaction_timeouts(&mut transaction, self.transaction_config, true)
                .await
                .map_err(postgres_error)?;
        }
        Ok(transaction)
    }

    /// Connects a runtime-only role to an already migrated PostgreSQL authority.
    /// A pooled Neon endpoint requires verified TLS and transaction-pool settings.
    /// No DDL or migration credential is used. Local plaintext is limited to loopback.
    ///
    /// # Errors
    /// Rejects unsafe endpoints, unavailable pools or incomplete migration history.
    pub async fn open_existing_runtime(url: &str, capacity: u32) -> Result<Self, StoreError> {
        let authority = url
            .strip_prefix("postgresql://")
            .or_else(|| url.strip_prefix("postgres://"))
            .and_then(|s| s.split(['/', '?', '#']).next())
            .and_then(|s| s.rsplit('@').next())
            .unwrap_or_default();
        if authority.is_empty() || authority.starts_with(':') {
            return Err(corrupt("missing PostgreSQL runtime host"));
        }
        let mut runtime = parse_connect_options(url, false)?;
        let host = runtime
            .get_host()
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let local = host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
        if runtime.get_socket().is_some() || host.is_empty() {
            return Err(corrupt("expected explicit PostgreSQL runtime hostname"));
        }
        if !local {
            runtime = runtime.ssl_mode(PgSslMode::VerifyFull);
        }
        let pooled = host
            .split('.')
            .next()
            .is_some_and(|name| name.ends_with("-pooler"));
        let config = PostgresAdapterConfig {
            pool: if pooled {
                PostgresPoolConfig::neon(capacity)
            } else {
                PostgresPoolConfig::new(capacity)
            },
            ..PostgresAdapterConfig::default()
        };
        config.validate().map_err(corrupt)?;
        let pool = pool_options(config, pooled)
            .connect_with(runtime)
            .await
            .map_err(postgres_error)?;
        let mut backend = Self::from_pool(pool);
        backend.transaction_pooling = pooled;
        backend.transaction_config = config.transaction;
        backend.journal_config = config.journal;
        if !backend.schema_status().await?.is_current() {
            return Err(corrupt(
                "classification requires the current PostgreSQL schema",
            ));
        }
        Ok(backend)
    }

    /// Wraps an application-owned pool. Call [`Self::migrate`] before serving traffic.
    #[must_use]
    pub fn from_pool(pool: PgPool) -> Self {
        Self {
            pool,
            commit_hook: Arc::new(NoopPostgresCommitHook),
            snapshot_hook: Arc::new(NoopPostgresSnapshotHook),
            transaction_config: PostgresTransactionConfig::default(),
            transaction_pooling: false,
            journal_config: PostgresJournalConfig::default(),
            metrics: PostgresMetrics::default(),
            failure_observer: None,
        }
    }

    /// Installs an application-owned domain hook for authoritative commits.
    ///
    /// This consumes the backend so the hook cannot be changed while it is serving traffic.
    /// Duplicate operation deliveries return their original acknowledgement without invoking the
    /// hook again.
    #[must_use]
    pub fn with_commit_hook(mut self, hook: impl PostgresCommitHook + 'static) -> Self {
        self.commit_hook = Arc::new(hook);
        self
    }

    /// Installs an application-owned materializer for consistent bootstrap snapshots.
    ///
    /// This consumes the backend so the hook cannot be changed while it is serving traffic.
    #[must_use]
    pub fn with_snapshot_hook(mut self, hook: impl PostgresSnapshotHook + 'static) -> Self {
        self.snapshot_hook = Arc::new(hook);
        self
    }

    /// Borrows the application-owned `SQLx` pool.
    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Samples busy PostgreSQL pool slots as permille of configured capacity.
    ///
    /// Hosts can supply this local observation as the database component of admission load
    /// signals. Closing the pool reports full pressure.
    #[must_use]
    pub fn pool_pressure_permille(&self) -> u16 {
        if self.pool.is_closed() {
            return 1_000;
        }
        let idle = u64::try_from(self.pool.num_idle()).unwrap_or(u64::MAX);
        let busy = u64::from(self.pool.size()).saturating_sub(idle);
        let capacity = u64::from(self.pool.options().get_max_connections());
        let pressure = busy
            .saturating_mul(1_000)
            .checked_div(capacity)
            .unwrap_or(1_000);
        u16::try_from(pressure.min(1_000)).unwrap_or(1_000)
    }

    /// Installs a payload-free observer on adapter-owned Tx B failures.
    ///
    /// These identifiers are high-cardinality. Restrict their use to authorized
    /// diagnostic sinks, never metric labels. The callback must not block or panic.
    #[must_use]
    pub fn with_commit_failure_observer(
        mut self,
        observer: impl Fn(PostgresCommitFailure) + Send + Sync + 'static,
    ) -> Self {
        self.failure_observer = Some(Arc::new(observer));
        self
    }

    /// Borrows the payload-free adapter metric recorder.
    #[must_use]
    pub const fn metrics(&self) -> &PostgresMetrics {
        &self.metrics
    }

    /// Initializes the singleton authority metadata row or verifies the existing identity.
    ///
    /// # Errors
    ///
    /// Rejects a database already initialized for a different authority or timeline.
    pub async fn initialize_authority_state(
        &self,
        state: AuthorityState,
    ) -> Result<AuthorityState, StoreError> {
        sqlx::query(
            "INSERT INTO aequora_authority_state
                (singleton,authority_id,authority_epoch,authority_instance_id,role,fence_token,
                 runtime_mode,promotion_class,transition_id,updated_at_unix_ms)
             VALUES (TRUE,$1,$2,$3,$4,$5,$6,$7,$8,$9)
             ON CONFLICT (singleton) DO NOTHING",
        )
        .bind(state.authority_id.as_uuid())
        .bind(to_i64(state.epoch.get(), "authority epoch")?)
        .bind(state.instance_id.as_uuid())
        .bind(authority_role_name(state.role))
        .bind(to_i64(state.fence_token.get(), "authority fence token")?)
        .bind(runtime_mode_name(state.runtime_mode))
        .bind(promotion_class_name(state.last_promotion_class))
        .bind(state.transition_id.as_uuid())
        .bind(to_i64(
            state.updated_at_unix_ms,
            "authority update timestamp",
        )?)
        .execute(&self.pool)
        .await
        .map_err(postgres_error)?;
        let stored = self
            .load_authority_state()
            .await?
            .ok_or_else(|| corrupt("PostgreSQL authority state was not initialized"))?;
        if stored != state {
            return Err(corrupt(
                "PostgreSQL authority state already belongs to different metadata",
            ));
        }
        Ok(stored)
    }

    /// Loads the durable singleton authority state used by startup validation.
    ///
    /// # Errors
    ///
    /// Returns a typed store error when the query fails or persisted metadata is invalid.
    pub async fn load_authority_state(&self) -> Result<Option<AuthorityState>, StoreError> {
        let row = sqlx::query(
            "SELECT authority_id,authority_epoch,authority_instance_id,role,fence_token,
                    runtime_mode,promotion_class,transition_id,updated_at_unix_ms
               FROM aequora_authority_state WHERE singleton=TRUE",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?;
        row.map(|row| authority_state_from_row(&row)).transpose()
    }

    /// Atomically replaces authority state under the old instance/epoch/fence and records the
    /// immutable transition manifest in the same transaction.
    ///
    /// # Errors
    ///
    /// Returns a typed store error for an invalid manifest, stale expected fence, or transaction
    /// failure.
    pub async fn persist_authority_transition(
        &self,
        expected: AuthorityState,
        replacement: AuthorityState,
        manifest: AuthorityTransitionManifest,
    ) -> Result<(), StoreError> {
        manifest
            .verify()
            .map_err(|error| corrupt(error.to_string()))?;
        if replacement.authority_id != expected.authority_id
            || manifest.authority_id != expected.authority_id
            || manifest.old_epoch != expected.epoch
            || replacement.transition_id != manifest.transition_id
            || replacement.epoch != manifest.new_epoch
            || replacement.fence_token != manifest.fence_token
            || replacement.fence_token.get() <= expected.fence_token.get()
            || replacement.last_promotion_class != manifest.promotion_class
            || replacement.role != AuthorityRole::Primary
            || replacement.runtime_mode != AuthorityRuntimeMode::ReadOnlyVerification
        {
            return Err(corrupt(
                "authority replacement state does not match its transition manifest",
            ));
        }
        let mut transaction = self.begin_authority_transaction("BEGIN").await?;
        let changed = sqlx::query(
            "UPDATE aequora_authority_state
                SET authority_epoch=$1,authority_instance_id=$2,role=$3,fence_token=$4,
                    runtime_mode=$5,promotion_class=$6,transition_id=$7,updated_at_unix_ms=$8
              WHERE singleton=TRUE AND authority_id=$9 AND authority_epoch=$10
                AND authority_instance_id=$11 AND fence_token=$12 AND transition_id=$13
                AND role=$14 AND runtime_mode=$15 AND promotion_class=$16
                AND updated_at_unix_ms=$17",
        )
        .bind(to_i64(replacement.epoch.get(), "authority epoch")?)
        .bind(replacement.instance_id.as_uuid())
        .bind(authority_role_name(replacement.role))
        .bind(to_i64(
            replacement.fence_token.get(),
            "authority fence token",
        )?)
        .bind(runtime_mode_name(replacement.runtime_mode))
        .bind(promotion_class_name(replacement.last_promotion_class))
        .bind(replacement.transition_id.as_uuid())
        .bind(to_i64(
            replacement.updated_at_unix_ms,
            "authority update timestamp",
        )?)
        .bind(expected.authority_id.as_uuid())
        .bind(to_i64(expected.epoch.get(), "expected authority epoch")?)
        .bind(expected.instance_id.as_uuid())
        .bind(to_i64(
            expected.fence_token.get(),
            "expected authority fence token",
        )?)
        .bind(expected.transition_id.as_uuid())
        .bind(authority_role_name(expected.role))
        .bind(runtime_mode_name(expected.runtime_mode))
        .bind(promotion_class_name(expected.last_promotion_class))
        .bind(to_i64(
            expected.updated_at_unix_ms,
            "expected authority update timestamp",
        )?)
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
        if changed.rows_affected() != 1 {
            return Err(StoreError::leadership_lost(
                "authority transition lost its epoch or fencing compare-and-swap",
            ));
        }
        sqlx::query(
            "INSERT INTO aequora_authority_transitions
                (transition_id,authority_id,old_epoch,new_epoch,promotion_class,
                 old_final_sequence,new_base_sequence,reason,created_at_unix_ms,fence_token,
                 manifest_digest)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
        )
        .bind(manifest.transition_id.as_uuid())
        .bind(manifest.authority_id.as_uuid())
        .bind(to_i64(manifest.old_epoch.get(), "old authority epoch")?)
        .bind(to_i64(manifest.new_epoch.get(), "new authority epoch")?)
        .bind(promotion_class_name(manifest.promotion_class))
        .bind(
            manifest
                .old_final_sequence
                .map(|sequence| to_i64(sequence.0, "old final sequence"))
                .transpose()?,
        )
        .bind(to_i64(manifest.new_base_sequence.0, "new base sequence")?)
        .bind(transition_reason_name(manifest.reason))
        .bind(to_i64(manifest.created_at_unix_ms, "transition timestamp")?)
        .bind(to_i64(
            manifest.fence_token.get(),
            "transition fence token",
        )?)
        .bind(manifest.canonical_digest().as_slice())
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
        transaction.commit().await.map_err(postgres_error)
    }

    /// Publishes an application/server-originated authoritative change inside an existing
    /// application transaction.
    ///
    /// This is the write-side counterpart to [`PostgresCommitHook`]: use it when the application
    /// already owns the domain transaction instead of receiving a client operation through
    /// Aequora. Entity comparison, journal append, idempotency evidence, and audit evidence are
    /// still atomic with the caller's domain writes. The caller remains responsible for committing
    /// or rolling back `transaction`; the configured client-operation hook is not invoked.
    ///
    /// # Errors
    ///
    /// Returns a storage error for invalid version transitions or rejected `PostgreSQL` writes.
    pub async fn publish_in_transaction(
        transaction: &mut Transaction<'_, Postgres>,
        commit: &CommitOperation,
        authoritative_payload: &[u8],
    ) -> Result<CommitOutcome, StoreError> {
        validate_commit(commit)?;
        if let Some(outcome) = prepare_commit_in_transaction(transaction, commit)
            .await
            .map_err(|error| error.storage)?
        {
            return Ok(outcome);
        }
        persist_commit_in_transaction(transaction, commit, authoritative_payload, &[])
            .await
            .map(CommitOutcome::Applied)
            .map_err(|error| error.storage)
    }

    /// Publishes one server-originated entity change to every authorized scope atomically.
    ///
    /// `commit.scope_id` is the primary delivery. Additional deliveries allocate independent
    /// monotonic sequences and event IDs without mutating the entity or command ledger again.
    /// A duplicate primary operation proves the earlier transaction, including all deliveries,
    /// committed and therefore returns without appending regenerated fan-out IDs.
    ///
    /// # Errors
    ///
    /// Returns a storage error for repeated scopes/event IDs, invalid versions, or rejected
    /// `PostgreSQL` writes. The caller owns the surrounding commit/rollback.
    pub async fn publish_to_scopes_in_transaction(
        transaction: &mut Transaction<'_, Postgres>,
        commit: &CommitOperation,
        authoritative_payload: &[u8],
        additional_deliveries: &[PostgresFanoutDelivery],
    ) -> Result<CommitOutcome, StoreError> {
        let mut scopes = std::collections::BTreeSet::new();
        scopes.insert(commit.scope_id);
        let mut operation_ids = std::collections::BTreeSet::new();
        operation_ids.insert(commit.operation_id);
        for delivery in additional_deliveries {
            if !scopes.insert(delivery.scope_id) || !operation_ids.insert(delivery.operation_id) {
                return Err(corrupt(
                    "fan-out deliveries must have unique scopes and event IDs",
                ));
            }
        }
        let outcome =
            Self::publish_in_transaction(transaction, commit, authoritative_payload).await?;
        if matches!(outcome, CommitOutcome::Applied(_)) {
            for delivery in additional_deliveries {
                append_fanout_event_in_transaction(
                    transaction,
                    commit,
                    authoritative_payload,
                    *delivery,
                )
                .await?;
            }
        }
        Ok(outcome)
    }

    /// Records a tenant-bound device and advances only monotonic binding/acknowledgement state.
    ///
    /// # Errors
    ///
    /// Rejects empty public keys, zero generations, decreasing generations/cursors, and database
    /// failures.
    pub async fn upsert_device(&self, device: &PostgresDeviceRecord) -> Result<(), StoreError> {
        if device.public_key.is_empty() || device.binding_generation == 0 {
            return Err(corrupt(
                "PostgreSQL device binding requires a public key and non-zero generation",
            ));
        }
        let changed = sqlx::query(
            "INSERT INTO aequora_devices
                (tenant_id,device_id,actor_id,public_key,binding_generation,status,
                 last_seen_unix_ms,last_ack_sequence)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
             ON CONFLICT (tenant_id,device_id) DO UPDATE SET
                actor_id=EXCLUDED.actor_id,
                public_key=EXCLUDED.public_key,
                binding_generation=EXCLUDED.binding_generation,
                status=EXCLUDED.status,
                last_seen_unix_ms=GREATEST(aequora_devices.last_seen_unix_ms,
                                           EXCLUDED.last_seen_unix_ms),
                last_ack_sequence=GREATEST(aequora_devices.last_ack_sequence,
                                           EXCLUDED.last_ack_sequence)
             WHERE aequora_devices.binding_generation <= EXCLUDED.binding_generation",
        )
        .bind(device.tenant_id.as_uuid())
        .bind(device.device_id.as_uuid())
        .bind(device.actor_id.as_uuid())
        .bind(&device.public_key)
        .bind(to_i64(
            device.binding_generation,
            "device binding generation",
        )?)
        .bind(device.status.as_str())
        .bind(to_i64(device.last_seen_unix_ms, "device last-seen time")?)
        .bind(to_i64(
            device.last_ack_sequence.0,
            "device acknowledgement",
        )?)
        .execute(&self.pool)
        .await
        .map_err(postgres_error)?;
        if changed.rows_affected() != 1 {
            return Err(corrupt("device binding generation cannot move backward"));
        }
        Ok(())
    }

    /// Reads coherent persisted maintenance and emergency-latch evidence for host admission.
    ///
    /// # Errors
    /// Rejects inconsistent records or unavailable storage.
    pub async fn runtime_maintenance_state(
        &self,
    ) -> Result<Option<aequora_authority::admin::RuntimeMaintenanceState>, StoreError> {
        let (stopped, record): (bool, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT stopped_by IS NOT NULL,maintenance_record FROM aequora_authority_write_fence WHERE singleton=TRUE",
        ).fetch_one(&self.pool).await.map_err(postgres_error)?;
        match record {
            Some(bytes) => {
                let state = postcard::from_bytes(&bytes)
                    .map_err(|_| corrupt("invalid runtime maintenance state"))?;
                Ok(Some(aequora_authority::admin::RuntimeMaintenanceState {
                    state,
                    emergency_writes_stopped: stopped,
                }))
            }
            None if stopped => Err(corrupt("emergency latch has no maintenance record")),
            None => Ok(None),
        }
    }

    /// Reads durable tenant admission state for host authorization and read routing.
    ///
    /// # Errors
    /// Rejects invalid persisted state or unavailable storage.
    pub async fn tenant_access_mode(
        &self,
        tenant: TenantId,
    ) -> Result<admin_store::TenantAccessMode, StoreError> {
        admin_store::current_tenant_access(&self.pool, tenant)
            .await
            .map_err(|_| StoreError::transient("cannot read authoritative tenant access"))
    }

    /// Checks a credential's exact registered binding and current tenant authorization together.
    ///
    /// A suspended tenant or stale/inactive binding returns false. The host must authenticate
    /// the credential and its binding generation before calling this method.
    ///
    /// # Errors
    /// Rejects zero generations and unavailable storage.
    pub async fn registered_sync_identity_is_allowed(
        &self,
        tenant: TenantId,
        device: DeviceId,
        actor: ActorId,
        binding_generation: u64,
    ) -> Result<bool, StoreError> {
        if binding_generation == 0 {
            return Err(corrupt("device binding generation must be non-zero"));
        }
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM aequora_devices
            WHERE tenant_id=$1 AND device_id=$2 AND actor_id=$3 AND binding_generation=$4 AND status='active')
            AND NOT EXISTS (SELECT 1 FROM aequora_admin_tenant_access WHERE tenant_id=$1 AND mode='suspended')")
            .bind(tenant.as_uuid()).bind(device.as_uuid()).bind(actor.as_uuid())
            .bind(to_i64(binding_generation,"device binding generation")?)
            .fetch_one(&self.pool).await.map_err(postgres_error)
    }

    /// Checks the current registered binding for a credential verified by the host.
    ///
    /// # Errors
    /// Rejects invalid generations and storage failures.
    pub async fn device_binding_is_active(
        &self,
        tenant: TenantId,
        device: DeviceId,
        actor: ActorId,
        binding_generation: u64,
    ) -> Result<bool, StoreError> {
        if binding_generation == 0 {
            return Err(corrupt("device binding generation must be non-zero"));
        }
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM aequora_devices
             WHERE tenant_id=$1 AND device_id=$2 AND actor_id=$3
             AND binding_generation=$4 AND status='active')",
        )
        .bind(tenant.as_uuid())
        .bind(device.as_uuid())
        .bind(actor.as_uuid())
        .bind(to_i64(binding_generation, "device binding generation")?)
        .fetch_one(&self.pool)
        .await
        .map_err(postgres_error)
    }

    /// Creates or renews an active-consumer retention lease.
    ///
    /// # Errors
    ///
    /// Rejects invalid time ordering, cursor regression, an unknown device, or database failure.
    pub async fn upsert_retention_lease(
        &self,
        lease: PostgresRetentionLease,
    ) -> Result<(), StoreError> {
        if lease.lease_expiry_unix_ms < lease.last_active_unix_ms {
            return Err(corrupt("retention lease expires before its last activity"));
        }
        let changed = sqlx::query(
            "INSERT INTO aequora_retention_leases
                (tenant_id,device_id,scope_id,ack_sequence,last_active_unix_ms,
                 lease_expiry_unix_ms)
             VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT (tenant_id,device_id,scope_id) DO UPDATE SET
                ack_sequence=EXCLUDED.ack_sequence,
                last_active_unix_ms=EXCLUDED.last_active_unix_ms,
                lease_expiry_unix_ms=EXCLUDED.lease_expiry_unix_ms
             WHERE aequora_retention_leases.ack_sequence <= EXCLUDED.ack_sequence
               AND aequora_retention_leases.last_active_unix_ms <= EXCLUDED.last_active_unix_ms",
        )
        .bind(lease.tenant_id.as_uuid())
        .bind(lease.device_id.as_uuid())
        .bind(lease.scope_id.as_uuid())
        .bind(to_i64(lease.ack_sequence.0, "retention acknowledgement")?)
        .bind(to_i64(
            lease.last_active_unix_ms,
            "retention last-active time",
        )?)
        .bind(to_i64(
            lease.lease_expiry_unix_ms,
            "retention lease expiry",
        )?)
        .execute(&self.pool)
        .await
        .map_err(postgres_error)?;
        if changed.rows_affected() != 1 {
            return Err(corrupt("retention lease cursor or activity cannot regress"));
        }
        Ok(())
    }

    /// Persists a monotonic governance retention policy for one tenant/scope.
    ///
    /// # Errors
    ///
    /// Rejects an older policy update or a database failure.
    pub async fn upsert_retention_policy(
        &self,
        policy: PostgresRetentionPolicy,
    ) -> Result<(), StoreError> {
        let changed = sqlx::query(
            "INSERT INTO aequora_retention_policies
                (tenant_id,scope_id,retain_from_sequence,legal_hold,updated_at_unix_ms)
             VALUES ($1,$2,$3,$4,$5)
             ON CONFLICT (tenant_id,scope_id) DO UPDATE SET
                retain_from_sequence=EXCLUDED.retain_from_sequence,
                legal_hold=EXCLUDED.legal_hold,
                updated_at_unix_ms=EXCLUDED.updated_at_unix_ms
             WHERE aequora_retention_policies.updated_at_unix_ms
                   <= EXCLUDED.updated_at_unix_ms",
        )
        .bind(policy.tenant_id.as_uuid())
        .bind(policy.scope_id.as_uuid())
        .bind(to_i64(
            policy.retain_from_sequence.0,
            "policy retention floor",
        )?)
        .bind(policy.legal_hold)
        .bind(to_i64(policy.updated_at_unix_ms, "policy update time")?)
        .execute(&self.pool)
        .await
        .map_err(postgres_error)?;
        if changed.rows_affected() != 1 {
            return Err(corrupt("retention policy update time cannot regress"));
        }
        Ok(())
    }

    /// Returns structured readiness without logging credentials or customer payloads.
    ///
    /// # Errors
    ///
    /// Returns a typed storage error when the database cannot answer the readiness query.
    pub async fn readiness(&self) -> Result<PostgresReadiness, StoreError> {
        let mut transaction = self.begin_authority_transaction("BEGIN").await?;
        let row = sqlx::query(
            "SELECT
                NOT pg_is_in_recovery()
                    AND current_setting('transaction_read_only') = 'off' AS writer_available,
                current_setting('statement_timeout') <> '0'
                    AND current_setting('lock_timeout') <> '0'
                    AND current_setting('idle_in_transaction_session_timeout') <> '0'
                    AS settings_safe,
                EXISTS(SELECT 1 FROM aequora_authority_state WHERE singleton=TRUE)
                    AS authority_initialized",
        )
        .fetch_one(&mut *transaction)
        .await
        .map_err(postgres_error)?;
        transaction.rollback().await.map_err(postgres_error)?;
        Ok(PostgresReadiness {
            reachable: true.into(),
            writer_available: row
                .try_get::<bool, _>("writer_available")
                .map_err(postgres_error)?
                .into(),
            schema_current: self.schema_status().await?.is_current().into(),
            settings_safe: row
                .try_get::<bool, _>("settings_safe")
                .map_err(postgres_error)?
                .into(),
            authority_initialized: row
                .try_get::<bool, _>("authority_initialized")
                .map_err(postgres_error)?
                .into(),
        })
    }

    /// Persists a restore transition that must open a strictly newer authority epoch.
    ///
    /// # Errors
    ///
    /// Rejects non-restore promotions, non-increasing epochs, inconsistent manifests, or a stale
    /// authority fence.
    pub async fn record_restore_epoch_transition(
        &self,
        expected: AuthorityState,
        replacement: AuthorityState,
        manifest: AuthorityTransitionManifest,
    ) -> Result<(), StoreError> {
        if !matches!(manifest.promotion_class, PromotionClass::RestoredTimeline)
            || manifest.new_epoch <= manifest.old_epoch
            || replacement.epoch <= expected.epoch
        {
            return Err(corrupt(
                "PITR/restore must create a strictly newer restored authority epoch",
            ));
        }
        self.persist_authority_transition(expected, replacement, manifest)
            .await
    }

    /// Enables writes after verification for the exact durable restored authority transition.
    ///
    /// # Errors
    /// Rejects incomplete verification, an unavailable or mismatched witness, a stale
    /// transition or fence, and failed database updates.
    pub async fn complete_restore_recovery(
        &self,
        expected: AuthorityState,
        verification: RecoveryVerification,
        registry: Arc<dyn ExternalEpochRegistry>,
        updated_at_unix_ms: u64,
    ) -> Result<AuthorityState, StoreError> {
        if expected.last_promotion_class != PromotionClass::RestoredTimeline {
            return Err(corrupt("invalid authority state for restore completion"));
        }
        self.complete_authority_recovery(expected, verification, registry, updated_at_unix_ms)
            .await
    }

    async fn complete_authority_recovery(
        &self,
        expected: AuthorityState,
        verification: RecoveryVerification,
        registry: Arc<dyn ExternalEpochRegistry>,
        updated_at_unix_ms: u64,
    ) -> Result<AuthorityState, StoreError> {
        if expected.role != AuthorityRole::Primary
            || expected.runtime_mode != AuthorityRuntimeMode::ReadOnlyVerification
            || updated_at_unix_ms < expected.updated_at_unix_ms
        {
            return Err(corrupt("invalid authority state for recovery completion"));
        }
        let controller = AuthorityController::new(expected, AuthorityPromotionPolicy::default())
            .with_epoch_registry(registry);
        controller
            .complete_recovery(verification, updated_at_unix_ms)
            .map_err(|error| StoreError::leadership_lost(error.to_string()))?;
        let serving = controller
            .state()
            .map_err(|error| corrupt(error.to_string()))?;
        let changed = sqlx::query(
            "UPDATE aequora_authority_state SET runtime_mode='serving',updated_at_unix_ms=$1
             WHERE singleton=TRUE AND authority_id=$2 AND authority_epoch=$3
               AND authority_instance_id=$4 AND fence_token=$5 AND transition_id=$6
               AND role='primary' AND runtime_mode='read_only_verification'
               AND promotion_class=$7 AND updated_at_unix_ms=$8",
        )
        .bind(to_i64(updated_at_unix_ms, "recovery completion timestamp")?)
        .bind(expected.authority_id.as_uuid())
        .bind(to_i64(expected.epoch.get(), "witnessed restore epoch")?)
        .bind(expected.instance_id.as_uuid())
        .bind(to_i64(expected.fence_token.get(), "restore fence token")?)
        .bind(expected.transition_id.as_uuid())
        .bind(promotion_class_name(expected.last_promotion_class))
        .bind(to_i64(
            expected.updated_at_unix_ms,
            "restore verification timestamp",
        )?)
        .execute(&self.pool)
        .await
        .map_err(postgres_error)?;
        if changed.rows_affected() == 1 || self.load_authority_state().await? == Some(serving) {
            return Ok(serving);
        }
        Err(StoreError::leadership_lost(
            "restore recovery lost its authority compare-and-swap",
        ))
    }

    /// Verifies that the runtime pool can acquire a healthy connection, the schema is current,
    /// and a transaction can access and no-op-write critical journal/ledger metadata before an
    /// explicit rollback. The probe never inserts or changes domain state.
    ///
    /// This is suitable for application readiness checks, including after a Neon compute wakes
    /// from suspension.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when no healthy connection can be acquired or queried.
    pub async fn health_check(&self) -> Result<(), StoreError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(postgres_error)?;
        let status = self.schema_status().await?;
        if !status.is_current() {
            return Err(corrupt(format!(
                "PostgreSQL schema is at version {}, but Aequora requires version {}",
                status.applied_version, status.expected_version
            )));
        }
        let mut transaction = self.begin_authority_transaction("BEGIN").await?;
        sqlx::query("UPDATE aequora_sync_events SET sequence = sequence WHERE FALSE")
            .execute(&mut *transaction)
            .await
            .map_err(postgres_error)?;
        sqlx::query(
            "UPDATE aequora_applied_operations SET server_sequence = server_sequence WHERE FALSE",
        )
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
        sqlx::query("SELECT minimum_cursor FROM aequora_journal_floors LIMIT 0")
            .execute(&mut *transaction)
            .await
            .map_err(postgres_error)?;
        transaction.rollback().await.map_err(postgres_error)?;
        Ok(())
    }

    /// Reads the durable migration ledger for readiness and deployment diagnostics.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when the ledger is unavailable, corrupt, or newer than this build.
    pub async fn schema_status(&self) -> Result<PostgresSchemaStatus, StoreError> {
        let rows = sqlx::query(
            "SELECT version, name, checksum FROM aequora_schema_migrations ORDER BY version",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(postgres_error)?;
        let history = decode_migration_rows(rows)?;
        let applied_version = verify_migration_history(&history)?;
        Ok(PostgresSchemaStatus {
            applied_version,
            expected_version: POSTGRES_SCHEMA_VERSION,
        })
    }

    /// Installs or upgrades the idempotent Aequora schema.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] when `PostgreSQL` rejects the migration.
    pub async fn migrate(&self) -> Result<(), StoreError> {
        migrate_pool(&self.pool).await
    }
}

fn parse_connect_options(
    database_url: &str,
    verify_full: bool,
) -> Result<PgConnectOptions, StoreError> {
    let options = PgConnectOptions::from_str(database_url).map_err(postgres_error)?;
    Ok(if verify_full {
        options.ssl_mode(PgSslMode::VerifyFull)
    } else {
        options
    })
}

fn validate_neon_endpoints(
    runtime: &PgConnectOptions,
    migration: &PgConnectOptions,
) -> Result<(), StoreError> {
    let host = |options: &PgConnectOptions| {
        options
            .get_host()
            .trim_end_matches('.')
            .to_ascii_lowercase()
    };
    let direct_host = host(migration);
    let (endpoint, domain) = direct_host
        .split_once('.')
        .ok_or_else(|| corrupt("Neon migration URL requires a direct endpoint hostname"))?;
    if endpoint.is_empty()
        || domain.is_empty()
        || endpoint.ends_with("-pooler")
        || host(runtime) != format!("{endpoint}-pooler.{domain}")
        || runtime.get_socket().is_some()
        || migration.get_socket().is_some()
        || runtime.get_port() != migration.get_port()
        || runtime.get_database().unwrap_or(runtime.get_username())
            != migration.get_database().unwrap_or(migration.get_username())
    {
        return Err(corrupt(
            "Neon URLs must use pooled and direct endpoints for the same database",
        ));
    }
    Ok(())
}

async fn apply_transaction_timeouts(
    connection: &mut PgConnection,
    config: PostgresTransactionConfig,
    transaction_local: bool,
) -> Result<(), sqlx::Error> {
    let statement_ms = i64::try_from(config.statement_timeout.as_millis())
        .map_err(|_| sqlx::Error::Protocol("statement timeout overflow".into()))?;
    let lock_ms = i64::try_from(config.lock_timeout.as_millis())
        .map_err(|_| sqlx::Error::Protocol("lock timeout overflow".into()))?;
    let idle_ms = i64::try_from(config.idle_in_transaction_timeout.as_millis())
        .map_err(|_| sqlx::Error::Protocol("idle transaction timeout overflow".into()))?;
    sqlx::query(
        "SELECT set_config('statement_timeout', $1, $4),
                set_config('lock_timeout', $2, $4),
                set_config('idle_in_transaction_session_timeout', $3, $4)",
    )
    .bind(format!("{statement_ms}ms"))
    .bind(format!("{lock_ms}ms"))
    .bind(format!("{idle_ms}ms"))
    .bind(transaction_local)
    .execute(connection)
    .await?;
    Ok(())
}

fn pool_options(config: PostgresAdapterConfig, transaction_pooling: bool) -> PgPoolOptions {
    let pool = config.pool;
    let options = PgPoolOptions::new()
        .max_connections(pool.max_connections)
        .min_connections(pool.min_connections)
        .acquire_timeout(pool.acquire_timeout)
        .idle_timeout(pool.idle_timeout)
        .max_lifetime(pool.max_lifetime)
        .test_before_acquire(true);
    if transaction_pooling {
        // A PgBouncer backend can change after every transaction.
        return options;
    }
    options.after_connect(move |connection, _metadata| {
        Box::pin(apply_transaction_timeouts(
            connection,
            config.transaction,
            false,
        ))
    })
}

async fn connect_separate(
    runtime: PgConnectOptions,
    migration: PgConnectOptions,
    config: PostgresAdapterConfig,
    transaction_pooling: bool,
) -> Result<SqlxPostgresBackend, StoreError> {
    let migration_pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(0)
        .acquire_timeout(config.pool.acquire_timeout)
        .connect_with(migration)
        .await
        .map_err(postgres_error)?;
    let migration_result = migrate_pool(&migration_pool).await;
    migration_pool.close().await;
    migration_result?;

    let pool = pool_options(config, transaction_pooling)
        .connect_with(runtime)
        .await
        .map_err(postgres_error)?;
    Ok(SqlxPostgresBackend {
        pool,
        commit_hook: Arc::new(NoopPostgresCommitHook),
        snapshot_hook: Arc::new(NoopPostgresSnapshotHook),
        transaction_config: config.transaction,
        transaction_pooling,
        journal_config: config.journal,
        metrics: PostgresMetrics::default(),
        failure_observer: None,
    })
}

async fn migrate_pool(pool: &PgPool) -> Result<(), StoreError> {
    let mut transaction = pool.begin().await.map_err(postgres_error)?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('aequora-schema-migration', 0))")
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
    sqlx::raw_sql(MIGRATION_LEDGER_SQL)
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;

    let rows = sqlx::query(
        "SELECT version, name, checksum FROM aequora_schema_migrations ORDER BY version",
    )
    .fetch_all(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    let history = decode_migration_rows(rows)?;
    verify_migration_history(&history)?;

    for migration in POSTGRES_MIGRATIONS {
        let existing =
            sqlx::query("SELECT name, checksum FROM aequora_schema_migrations WHERE version = $1")
                .bind(
                    i32::try_from(migration.version)
                        .map_err(|_| corrupt("migration version overflow"))?,
                )
                .fetch_optional(&mut *transaction)
                .await
                .map_err(postgres_error)?;
        if let Some(row) = existing {
            let name = row.try_get::<String, _>("name").map_err(postgres_error)?;
            let checksum = row
                .try_get::<Vec<u8>, _>("checksum")
                .map_err(postgres_error)?;
            verify_migration_record(*migration, &name, &checksum)?;
            continue;
        }

        sqlx::raw_sql(migration.sql)
            .execute(&mut *transaction)
            .await
            .map_err(postgres_error)?;
        sqlx::query(
            "INSERT INTO aequora_schema_migrations (version, name, checksum) VALUES ($1, $2, $3)",
        )
        .bind(i32::try_from(migration.version).map_err(|_| corrupt("migration version overflow"))?)
        .bind(migration.name)
        .bind(migration_checksum(migration.sql).as_slice())
        .execute(&mut *transaction)
        .await
        .map_err(postgres_error)?;
    }
    transaction.commit().await.map_err(postgres_error)
}

fn migration_checksum(sql: &str) -> [u8; 32] {
    *blake3::hash(sql.as_bytes()).as_bytes()
}

fn decode_migration_rows(
    rows: Vec<sqlx::postgres::PgRow>,
) -> Result<Vec<AppliedMigration>, StoreError> {
    rows.into_iter()
        .map(|row| {
            Ok(AppliedMigration {
                version: row.try_get::<i32, _>("version").map_err(postgres_error)?,
                name: row.try_get::<String, _>("name").map_err(postgres_error)?,
                checksum: row
                    .try_get::<Vec<u8>, _>("checksum")
                    .map_err(postgres_error)?,
            })
        })
        .collect()
}

fn verify_migration_history(history: &[AppliedMigration]) -> Result<u32, StoreError> {
    let mut previous = 0_u32;
    for applied in history {
        let version = u32::try_from(applied.version)
            .map_err(|_| corrupt("negative PostgreSQL schema migration version"))?;
        if version != previous.saturating_add(1) {
            return Err(corrupt(format!(
                "PostgreSQL migration history is not contiguous at version {version}"
            )));
        }
        let Some(migration) = POSTGRES_MIGRATIONS
            .iter()
            .find(|migration| migration.version == version)
        else {
            return Err(corrupt(format!(
                "PostgreSQL schema version {version} is newer than supported version {POSTGRES_SCHEMA_VERSION}"
            )));
        };
        verify_migration_record(*migration, &applied.name, &applied.checksum)?;
        previous = version;
    }
    Ok(previous)
}

fn verify_migration_record(
    migration: PostgresMigration,
    applied_name: &str,
    applied_checksum: &[u8],
) -> Result<(), StoreError> {
    if applied_name != migration.name {
        return Err(corrupt(format!(
            "PostgreSQL migration {} name drift: expected {}, found {applied_name}",
            migration.version, migration.name
        )));
    }
    if applied_checksum != migration_checksum(migration.sql) {
        return Err(corrupt(format!(
            "PostgreSQL migration {} checksum drift detected",
            migration.version
        )));
    }
    Ok(())
}

#[allow(clippy::needless_pass_by_value)]
fn authority_role_name(role: AuthorityRole) -> &'static str {
    match role {
        AuthorityRole::Primary => "primary",
        AuthorityRole::Standby => "standby",
        AuthorityRole::ReadReplica => "read_replica",
        AuthorityRole::Recovering => "recovering",
        AuthorityRole::Demoted => "demoted",
    }
}

fn runtime_mode_name(mode: AuthorityRuntimeMode) -> &'static str {
    match mode {
        AuthorityRuntimeMode::Serving => "serving",
        AuthorityRuntimeMode::Recovering => "recovering",
        AuthorityRuntimeMode::ReadOnlyVerification => "read_only_verification",
        AuthorityRuntimeMode::PromotionPending => "promotion_pending",
        AuthorityRuntimeMode::Quarantined => "quarantined",
    }
}

fn promotion_class_name(class: PromotionClass) -> &'static str {
    match class {
        PromotionClass::LosslessContinuation => "lossless_continuation",
        PromotionClass::PotentialDataLoss => "potential_data_loss",
        PromotionClass::RestoredTimeline => "restored_timeline",
        PromotionClass::NewAuthorityMigration => "new_authority_migration",
    }
}

fn transition_reason_name(reason: TransitionReason) -> &'static str {
    match reason {
        TransitionReason::PlannedMigration => "planned_migration",
        TransitionReason::RegionFailover => "region_failover",
        TransitionReason::PointInTimeRestore => "point_in_time_restore",
        TransitionReason::CorruptionRecovery => "corruption_recovery",
        TransitionReason::StandbyPromotion => "standby_promotion",
        TransitionReason::ForkResolution => "fork_resolution",
        TransitionReason::OperatorDemotion => "operator_demotion",
    }
}

fn authority_state_from_row(row: &sqlx::postgres::PgRow) -> Result<AuthorityState, StoreError> {
    let epoch = AuthorityEpoch::new(from_i64(
        row.try_get("authority_epoch").map_err(postgres_error)?,
        "authority epoch",
    )?)
    .map_err(|error| corrupt(error.to_string()))?;
    let fence_token = aequora_authority::AuthorityFenceToken::new(from_i64(
        row.try_get("fence_token").map_err(postgres_error)?,
        "authority fence token",
    )?)
    .map_err(|error| corrupt(error.to_string()))?;
    let role = match row
        .try_get::<String, _>("role")
        .map_err(postgres_error)?
        .as_str()
    {
        "primary" => AuthorityRole::Primary,
        "standby" => AuthorityRole::Standby,
        "read_replica" => AuthorityRole::ReadReplica,
        "recovering" => AuthorityRole::Recovering,
        "demoted" => AuthorityRole::Demoted,
        _ => return Err(corrupt("unknown PostgreSQL authority role")),
    };
    let runtime_mode = match row
        .try_get::<String, _>("runtime_mode")
        .map_err(postgres_error)?
        .as_str()
    {
        "serving" => AuthorityRuntimeMode::Serving,
        "recovering" => AuthorityRuntimeMode::Recovering,
        "read_only_verification" => AuthorityRuntimeMode::ReadOnlyVerification,
        "promotion_pending" => AuthorityRuntimeMode::PromotionPending,
        "quarantined" => AuthorityRuntimeMode::Quarantined,
        _ => return Err(corrupt("unknown PostgreSQL authority runtime mode")),
    };
    let last_promotion_class = match row
        .try_get::<String, _>("promotion_class")
        .map_err(postgres_error)?
        .as_str()
    {
        "lossless_continuation" => PromotionClass::LosslessContinuation,
        "potential_data_loss" => PromotionClass::PotentialDataLoss,
        "restored_timeline" => PromotionClass::RestoredTimeline,
        "new_authority_migration" => PromotionClass::NewAuthorityMigration,
        _ => return Err(corrupt("unknown PostgreSQL authority promotion class")),
    };
    Ok(AuthorityState {
        authority_id: AuthorityId::from_uuid(row.try_get("authority_id").map_err(postgres_error)?),
        epoch,
        role,
        instance_id: AuthorityInstanceId::from_uuid(
            row.try_get("authority_instance_id")
                .map_err(postgres_error)?,
        ),
        fence_token,
        runtime_mode,
        last_promotion_class,
        transition_id: AuthorityTransitionId::from_uuid(
            row.try_get("transition_id").map_err(postgres_error)?,
        ),
        updated_at_unix_ms: from_i64(
            row.try_get("updated_at_unix_ms").map_err(postgres_error)?,
            "authority update timestamp",
        )?,
    })
}

#[allow(clippy::needless_pass_by_value)]
fn postgres_error(error: sqlx::Error) -> StoreError {
    let code = error
        .as_database_error()
        .and_then(sqlx::error::DatabaseError::code)
        .map(std::borrow::Cow::into_owned);
    match code.as_deref().map(errors::classify_sqlstate) {
        Some(errors::PostgresErrorClass::RetryTransaction) => {
            let reason = code
                .as_deref()
                .and_then(postgres_transaction_retry_reason)
                .unwrap_or(StoreErrorReason::Unspecified);
            StoreError::transient_with_reason(
                reason,
                format!("PostgreSQL transaction aborted: {error}"),
            )
        }
        Some(errors::PostgresErrorClass::Permanent) => StoreError::permanent(format!(
            "PostgreSQL constraint rejected the operation: {error}"
        )),
        Some(errors::PostgresErrorClass::ResolveAmbiguousCommit) => StoreError::transient(
            "PostgreSQL connection failed around transaction completion; retry the same OperationId to resolve the ledger outcome",
        ),
        Some(errors::PostgresErrorClass::Transient) | None => {
            StoreError::transient(format!("PostgreSQL operation failed: {error}"))
        }
    }
}

fn postgres_transaction_retry_reason(code: &str) -> Option<StoreErrorReason> {
    match code {
        "40001" => Some(StoreErrorReason::SerializationFailure),
        "40P01" => Some(StoreErrorReason::Deadlock),
        _ => None,
    }
}

fn corrupt(message: impl Into<String>) -> StoreError {
    StoreError::permanent(message)
}

fn validate_commit(commit: &CommitOperation) -> Result<(), StoreError> {
    if !commit.has_valid_version_transition() {
        return Err(corrupt(
            "authoritative entity version must advance by exactly one",
        ));
    }
    Ok(())
}

fn to_i64(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| corrupt(format!("{field} exceeds PostgreSQL BIGINT range")))
}

fn from_i64(value: i64, field: &str) -> Result<u64, StoreError> {
    u64::try_from(value).map_err(|_| corrupt(format!("negative {field} in PostgreSQL")))
}

fn entity_type(value: i32) -> Result<EntityType, StoreError> {
    let value = u16::try_from(value).map_err(|_| corrupt("negative PostgreSQL entity type"))?;
    EntityType::new(value).map_err(|_| corrupt("zero PostgreSQL entity type"))
}

fn entity_version(value: i64) -> Result<EntityVersion, StoreError> {
    EntityVersion::new(from_i64(value, "entity version")?)
        .map_err(|_| corrupt("zero PostgreSQL entity version"))
}

fn node_id(row: &sqlx::postgres::PgRow, column: &str) -> Result<NodeId, StoreError> {
    row.try_get::<uuid::Uuid, _>(column)
        .map(NodeId::from_uuid)
        .map_err(postgres_error)
}

fn change_kind(value: i16) -> Result<ChangeKind, StoreError> {
    match value {
        1 => Ok(ChangeKind::Upsert),
        2 => Ok(ChangeKind::Tombstone),
        _ => Err(corrupt("invalid PostgreSQL change kind")),
    }
}

const fn change_kind_code(value: ChangeKind) -> i16 {
    match value {
        ChangeKind::Upsert => 1,
        ChangeKind::Tombstone => 2,
    }
}

/// Materializes one application-owned entity for a consistent snapshot.
///
/// Call this only from [`PostgresSnapshotHook::materialize`] using the transaction supplied to
/// that hook. Existing payloads are replaced because the application tables are authoritative,
/// while an existing Aequora version is never regressed by a lower application row version. No
/// journal entry is appended: the entity is delivered by the snapshot whose boundary is captured
/// after materialization.
///
/// # Errors
///
/// Returns a storage error if `PostgreSQL` rejects either the entity or scope write.
pub async fn materialize_snapshot_entity(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    entity: &SnapshotEntity,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO aequora_entities
            (tenant_id, entity_type, entity_id, version, payload, tombstone)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (tenant_id, entity_type, entity_id) DO UPDATE SET
            version = GREATEST(aequora_entities.version, EXCLUDED.version),
            payload = EXCLUDED.payload,
            tombstone = EXCLUDED.tombstone",
    )
    .bind(tenant.as_uuid())
    .bind(i32::from(entity.entity.entity_type.get()))
    .bind(entity.entity.entity_id.as_uuid())
    .bind(to_i64(entity.version.get(), "snapshot entity version")?)
    .bind(&entity.payload)
    .bind(entity.tombstone)
    .execute(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    sqlx::query(
        "INSERT INTO aequora_entity_scopes
            (tenant_id, scope_id, entity_type, entity_id)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT DO NOTHING",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(i32::from(entity.entity.entity_type.get()))
    .bind(entity.entity.entity_id.as_uuid())
    .execute(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    Ok(())
}

async fn lock_authority_for_write(
    transaction: &mut Transaction<'_, Postgres>,
    authority: aequora_authority::AuthorityCommitContext,
) -> Result<(), StoreError> {
    // Keep the validated fence stable until Tx B commits. Multiple writers can hold a
    // shared row lock; an authority transition must wait for all admitted transactions.
    let current: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM aequora_authority_state
         WHERE singleton=TRUE AND authority_id=$1 AND authority_epoch=$2
           AND authority_instance_id=$3 AND fence_token=$4
           AND role='primary' AND runtime_mode='serving' FOR SHARE",
    )
    .bind(authority.authority_id.as_uuid())
    .bind(to_i64(authority.epoch.get(), "commit authority epoch")?)
    .bind(authority.instance_id.as_uuid())
    .bind(to_i64(
        authority.fence_token.get(),
        "commit authority fence token",
    )?)
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    if current.is_none() {
        return Err(StoreError::leadership_lost(
            "authoritative commit presented a stale database authority fence",
        ));
    }
    Ok(())
}

/// Diagnostic metadata for a failed adapter-owned authority attempt.
/// Excludes statements, arguments, payloads, credentials and database messages.
#[derive(Clone, Debug)]
pub struct PostgresCommitFailure {
    /// Stable identity across retries and duplicate delivery.
    pub operation_id: OperationId,
    /// Tenant owning the operation.
    pub tenant_id: TenantId,
    /// Journal scope of the operation.
    pub scope_id: SyncScopeId,
    /// Correlation carried in the original operation lineage.
    pub correlation_id: CorrelationId,
    /// Fixed phase label for the failing operation.
    pub phase: &'static str,
    /// Validated database code if the failing statement supplied one.
    pub sqlstate: Option<String>,
    /// One-based attempt within this adapter call.
    pub attempt: u32,
    /// Whether the adapter will replay the complete transaction.
    pub retrying: bool,
    /// Time spent on the failing attempt.
    pub elapsed: Duration,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Contention {
    Advisory,
    ScopeSequence,
}

struct CommitAttemptError {
    storage: StoreError,
    sqlstate: Option<String>,
    contention: Option<Contention>,
}

impl From<StoreError> for CommitAttemptError {
    fn from(storage: StoreError) -> Self {
        Self {
            storage,
            sqlstate: None,
            contention: None,
        }
    }
}

impl CommitAttemptError {
    fn sql(error: sqlx::Error) -> Self {
        let sqlstate = error
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .filter(|code| {
                code.len() == 5
                    && code
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            })
            .map(std::borrow::Cow::into_owned);
        Self {
            storage: postgres_error(error),
            sqlstate,
            contention: None,
        }
    }

    // 55P03 also means NOWAIT refusal. Only these blocking statements in a
    // backend-owned Tx B can opt in, after a confirmed full rollback.
    fn lock(error: sqlx::Error, site: Contention) -> Self {
        let mut result = Self::sql(error);
        if result.sqlstate.as_deref() == Some("55P03") {
            result.contention = Some(site);
        }
        result
    }

    fn should_retry(&self) -> bool {
        self.contention.is_some() || self.storage.requires_transaction_retry()
    }
}

#[allow(clippy::too_many_lines)]
async fn prepare_commit_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
) -> Result<Option<CommitOutcome>, CommitAttemptError> {
    if let Some(authority) = commit.authority {
        lock_authority_for_write(transaction, authority).await?;
    } else {
        // Serialize the legacy, uninitialized path against first-time authority initialization.
        sqlx::query("LOCK TABLE aequora_authority_state IN SHARE MODE")
            .execute(&mut **transaction)
            .await
            .map_err(CommitAttemptError::sql)?;
        let initialized: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM aequora_authority_state WHERE singleton=TRUE)",
        )
        .fetch_one(&mut **transaction)
        .await
        .map_err(CommitAttemptError::sql)?;
        if initialized {
            return Err(StoreError::leadership_lost(
                "authoritative commit omitted the database authority fence",
            )
            .into());
        }
    }
    let operation_lock_key = format!("operation:{}:{}", commit.tenant_id, commit.operation_id);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(operation_lock_key)
        .execute(&mut **transaction)
        .await
        .map_err(|error| CommitAttemptError::lock(error, Contention::Advisory))?;
    let entity_lock_key = format!(
        "entity:{}:{}:{}",
        commit.tenant_id,
        commit.entity.entity_type.get(),
        commit.entity.entity_id
    );
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(entity_lock_key)
        .execute(&mut **transaction)
        .await
        .map_err(|error| CommitAttemptError::lock(error, Contention::Advisory))?;
    if let Some(row) = sqlx::query(
        "SELECT entity_version, server_sequence, event_id, correlation_id,
                caused_by_kind, caused_by_id, payload_digest, operation_kind
           FROM aequora_applied_operations
          WHERE tenant_id = $1 AND operation_id = $2",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.operation_id.as_uuid())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?
    {
        let stored_lineage = LineageContext {
            correlation_id: CorrelationId::from_uuid(
                row.try_get("correlation_id")
                    .map_err(CommitAttemptError::sql)?,
            ),
            caused_by: lineage_ref_from_row(&row)?,
        };
        if stored_lineage != commit.operation_lineage {
            return Err(StoreError::permanent(
                "retry changed operation lineage for an existing OperationId",
            )
            .into());
        }
        let payload_digest = row
            .try_get::<Vec<u8>, _>("payload_digest")
            .map_err(CommitAttemptError::sql)?;
        let operation_kind = row
            .try_get::<i32, _>("operation_kind")
            .map_err(CommitAttemptError::sql)?;
        if !ledger::same_payload(&payload_digest, &commit.command_digest)
            || operation_kind != i32::from(commit.operation_kind)
        {
            return Err(StoreError::permanent(
                "OperationId reuse changed the canonical payload digest or operation kind",
            )
            .into());
        }
        return Ok(Some(CommitOutcome::Duplicate(ack_from_row(
            commit.operation_id,
            &row,
            true,
        )?)));
    }
    admin_store::authorize_domain_erasure_commit(transaction, commit).await?;
    let current = sqlx::query(
        "SELECT version FROM aequora_entities
          WHERE tenant_id = $1 AND entity_type = $2 AND entity_id = $3
          FOR UPDATE",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?
    .map(|row| {
        row.try_get::<i64, _>("version")
            .map_err(postgres_error)
            .and_then(entity_version)
    })
    .transpose()?;
    if current != commit.expected_version {
        return Ok(Some(CommitOutcome::VersionChanged { current }));
    }
    admin_store::check_maintenance_write_fence(transaction, commit).await?;
    Ok(None)
}

#[allow(clippy::too_many_lines)]
async fn persist_commit_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
    authoritative_payload: &[u8],
    side_effect_intents: &[PostgresSideEffectIntent],
) -> Result<OperationAck, CommitAttemptError> {
    let next_version = to_i64(commit.next_version.get(), "next entity version")?;
    let (operation_cause_kind, operation_cause_id) = lineage_ref_columns(commit.operation_lineage);
    let event_lineage = commit.event_lineage();
    let (event_cause_kind, event_cause_id) = lineage_ref_columns(event_lineage);
    let authority_id = commit
        .authority
        .map(|authority| authority.authority_id.as_uuid());
    let authority_epoch = commit
        .authority
        .map(|authority| to_i64(authority.epoch.get(), "commit authority epoch"))
        .transpose()?;
    sqlx::query(
        "INSERT INTO aequora_entities (tenant_id, entity_type, entity_id, version, payload, tombstone) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (tenant_id, entity_type, entity_id) DO UPDATE SET version = EXCLUDED.version, payload = EXCLUDED.payload, tombstone = EXCLUDED.tombstone",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .bind(next_version)
    .bind(authoritative_payload)
    .bind(matches!(commit.change_kind, ChangeKind::Tombstone))
    .execute(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?;
    sqlx::query(
        "INSERT INTO aequora_entity_scopes (tenant_id, scope_id, entity_type, entity_id) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.scope_id.as_uuid())
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .execute(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?;
    let sequence: i64 = sqlx::query_scalar(
        "INSERT INTO aequora_scope_sequences (tenant_id, scope_id, sequence) VALUES ($1, $2, 1) ON CONFLICT (tenant_id, scope_id) DO UPDATE SET sequence = aequora_scope_sequences.sequence + 1 RETURNING sequence",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.scope_id.as_uuid())
    .fetch_one(&mut **transaction)
    .await
    .map_err(|error| CommitAttemptError::lock(error, Contention::ScopeSequence))?;
    sqlx::query(
        "INSERT INTO aequora_sync_events (tenant_id, scope_id, sequence, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, entity_type, entity_id, entity_version, change_kind, payload, physical_ms, logical_clock, clock_node, authority_id, authority_epoch) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.scope_id.as_uuid())
    .bind(sequence)
    .bind(commit.operation_id.as_uuid())
    .bind(commit.event_id.as_uuid())
    .bind(event_lineage.correlation_id.as_uuid())
    .bind(event_cause_kind)
    .bind(event_cause_id)
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .bind(next_version)
    .bind(change_kind_code(commit.change_kind))
    .bind(authoritative_payload)
    .bind(commit.timestamp.physical_ms)
    .bind(
        i32::try_from(commit.timestamp.logical)
            .map_err(|_| corrupt("logical clock exceeds PostgreSQL INTEGER"))?,
    )
    .bind(commit.timestamp.node.as_uuid())
    .bind(authority_id)
    .bind(authority_epoch)
    .execute(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?;
    sqlx::query(
        "INSERT INTO aequora_applied_operations
            (tenant_id, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id,
             entity_version, scope_id, server_sequence, authority_id, authority_epoch,
             payload_digest, operation_kind, schema_version, status, outcome_bytes,
             handler_version)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,1,'committed',$14,1)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.operation_id.as_uuid())
    .bind(commit.event_id.as_uuid())
    .bind(commit.operation_lineage.correlation_id.as_uuid())
    .bind(operation_cause_kind)
    .bind(operation_cause_id)
    .bind(next_version)
    .bind(commit.scope_id.as_uuid())
    .bind(sequence)
    .bind(authority_id)
    .bind(authority_epoch)
    .bind(commit.command_digest.as_slice())
    .bind(i32::from(commit.operation_kind))
    .bind(authoritative_payload)
    .execute(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?;
    let mut unique_jobs = std::collections::BTreeSet::new();
    for intent in side_effect_intents {
        if !unique_jobs.insert(intent.job_id) {
            return Err(
                corrupt("side-effect intent job IDs must be unique within one operation").into(),
            );
        }
        sqlx::query(
            "INSERT INTO aequora_side_effect_jobs
                (tenant_id,job_id,operation_id,kind,payload,status)
             VALUES ($1,$2,$3,$4,$5,'pending')",
        )
        .bind(commit.tenant_id.as_uuid())
        .bind(intent.job_id.as_uuid())
        .bind(commit.operation_id.as_uuid())
        .bind(i32::from(intent.kind))
        .bind(&intent.payload)
        .execute(&mut **transaction)
        .await
        .map_err(CommitAttemptError::sql)?;
    }
    sqlx::query(
        "INSERT INTO aequora_audit_log (tenant_id, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, actor_id, device_id, operation_kind, entity_type, entity_id, entity_version, command_digest, physical_ms, logical_clock, clock_node, authority_id, authority_epoch) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(commit.operation_id.as_uuid())
    .bind(commit.event_id.as_uuid())
    .bind(commit.operation_lineage.correlation_id.as_uuid())
    .bind(operation_cause_kind)
    .bind(operation_cause_id)
    .bind(commit.actor_id.as_uuid())
    .bind(commit.device_id.as_uuid())
    .bind(i32::from(commit.operation_kind))
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .bind(next_version)
    .bind(commit.command_digest.as_slice())
    .bind(commit.timestamp.physical_ms)
    .bind(
        i32::try_from(commit.timestamp.logical)
            .map_err(|_| corrupt("logical clock exceeds PostgreSQL INTEGER"))?,
    )
    .bind(commit.timestamp.node.as_uuid())
    .bind(authority_id)
    .bind(authority_epoch)
    .execute(&mut **transaction)
    .await
    .map_err(CommitAttemptError::sql)?;
    admin_store::record_domain_erasure_commit(transaction, commit).await?;
    Ok(OperationAck {
        operation_id: commit.operation_id,
        event_id: commit.event_id,
        lineage: event_lineage,
        entity_version: commit.next_version,
        sequence: Sequence(from_i64(sequence, "server sequence")?),
        duplicate: false,
    })
}

async fn append_fanout_event_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    commit: &CommitOperation,
    authoritative_payload: &[u8],
    delivery: PostgresFanoutDelivery,
) -> Result<(), StoreError> {
    sqlx::query(
        "INSERT INTO aequora_entity_scopes (tenant_id,scope_id,entity_type,entity_id)
         VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(delivery.scope_id.as_uuid())
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .execute(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    let sequence: i64 = sqlx::query_scalar(
        "INSERT INTO aequora_scope_sequences (tenant_id,scope_id,sequence)
         VALUES ($1,$2,1)
         ON CONFLICT (tenant_id,scope_id) DO UPDATE
             SET sequence=aequora_scope_sequences.sequence+1
         RETURNING sequence",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(delivery.scope_id.as_uuid())
    .fetch_one(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    let lineage = commit
        .event_lineage()
        .derived(LineageRef::Event(commit.event_id));
    let (cause_kind, cause_id) = lineage_ref_columns(lineage);
    let authority_id = commit
        .authority
        .map(|authority| authority.authority_id.as_uuid());
    let authority_epoch = commit
        .authority
        .map(|authority| to_i64(authority.epoch.get(), "fan-out authority epoch"))
        .transpose()?;
    sqlx::query(
        "INSERT INTO aequora_sync_events
            (tenant_id,scope_id,sequence,operation_id,event_id,correlation_id,caused_by_kind,
             caused_by_id,entity_type,entity_id,entity_version,change_kind,payload,physical_ms,
             logical_clock,clock_node,authority_id,authority_epoch)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)",
    )
    .bind(commit.tenant_id.as_uuid())
    .bind(delivery.scope_id.as_uuid())
    .bind(sequence)
    .bind(delivery.operation_id.as_uuid())
    .bind(delivery.event_id.as_uuid())
    .bind(lineage.correlation_id.as_uuid())
    .bind(cause_kind)
    .bind(cause_id)
    .bind(i32::from(commit.entity.entity_type.get()))
    .bind(commit.entity.entity_id.as_uuid())
    .bind(to_i64(commit.next_version.get(), "fan-out entity version")?)
    .bind(change_kind_code(commit.change_kind))
    .bind(authoritative_payload)
    .bind(commit.timestamp.physical_ms)
    .bind(
        i32::try_from(commit.timestamp.logical)
            .map_err(|_| corrupt("logical clock exceeds PostgreSQL INTEGER"))?,
    )
    .bind(commit.timestamp.node.as_uuid())
    .bind(authority_id)
    .bind(authority_epoch)
    .execute(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    Ok(())
}

/// Database-specific implementation point. `commit_operation` must run version comparison,
/// entity mutation, scoped sequence allocation, journal append, and ledger insert in one
/// `PostgreSQL` transaction. It should serialize concurrent retries by operation ID.
#[async_trait]
pub trait PostgresBackend: Send + Sync {
    /// Reads one authoritative entity.
    async fn read_entity(
        &self,
        tenant: TenantId,
        entity: EntityRef,
    ) -> Result<Option<EntitySnapshot>, StoreError>;
    /// Reads an idempotency-ledger result.
    async fn operation_result(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<aequora_protocol::OperationAck>, StoreError>;
    /// Reads the original operation lineage used to reject altered retries.
    async fn operation_lineage(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<LineageContext>, StoreError>;
    /// Performs the critical authoritative atomic transaction.
    async fn commit_operation(&self, commit: CommitOperation) -> Result<CommitOutcome, StoreError>;
    /// Loads the oldest cursor from which retained journal history is complete.
    async fn minimum_retained_cursor(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<Sequence, StoreError>;
    async fn scope_recovery_floor(
        &self,
        _tenant: TenantId,
        _device: DeviceId,
        _scope: SyncScopeId,
    ) -> Result<Option<Cursor>, StoreError> {
        Ok(None)
    }
    async fn device_rebootstrap_pending(
        &self,
        _tenant: TenantId,
        _device: DeviceId,
        _scope: SyncScopeId,
    ) -> Result<bool, StoreError> {
        Ok(false)
    }
    /// Reads an ordered, tenant- and scope-bounded journal page.
    async fn read_changes_after(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        sequence: Sequence,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<ChangePage, StoreError>;
    /// Captures a consistent partial-scope snapshot.
    async fn create_snapshot(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
    ) -> Result<SnapshotDescriptor, StoreError>;
    /// Captures a snapshot bound to an explicit authority timeline.
    async fn create_snapshot_in_timeline(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
        authority_id: AuthorityId,
        authority_epoch: AuthorityEpoch,
    ) -> Result<SnapshotDescriptor, StoreError> {
        let mut descriptor = self.create_snapshot(tenant, scope, partitions).await?;
        descriptor.cursor.authority_id = authority_id;
        descriptor.cursor.authority_epoch = authority_epoch;
        Ok(descriptor)
    }
    /// Reads a bounded page from a captured snapshot.
    async fn read_snapshot(
        &self,
        tenant: TenantId,
        snapshot_id: SnapshotId,
        offset: u64,
        max_entities: usize,
        max_payload_bytes: usize,
    ) -> Result<SnapshotPage, StoreError>;
    /// Deletes compactable synchronization events without touching the operation ledger/audit.
    async fn compact_journal(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        through: Sequence,
    ) -> Result<u64, StoreError>;
    /// Reads immutable accountability records independently of journal retention.
    async fn read_audit_after(
        &self,
        tenant: TenantId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError>;
    /// Reads a tenant-bounded causal chain from durable audit evidence.
    async fn read_correlation(
        &self,
        tenant: TenantId,
        correlation_id: CorrelationId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError>;
    /// Computes a canonical digest tree from one repeatable-read authoritative boundary.
    async fn capture_authoritative_integrity(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        boundary: Cursor,
        generation: IntegrityGeneration,
        scheme: PartitionScheme,
        max_entities: usize,
    ) -> Result<IntegritySnapshot, StoreError>;
}

pub(crate) async fn compact_scope_journal(
    mut transaction: Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    through: Sequence,
    proof: Option<&feed_store::ArchiveCompactionProof>,
) -> Result<u64, StoreError> {
    if let Some(proof) = proof {
        lock_authority_for_write(&mut transaction, proof.authority()).await?;
    }
    let hold_limit = admin_store::journal_hold_limit(&mut transaction, tenant, scope).await?;
    if hold_limit == Some(0) {
        transaction.commit().await.map_err(postgres_error)?;
        return Ok(0);
    }
    feed_store::retention::lock_scope_floor(&mut transaction, tenant, scope).await?;
    let requested = to_i64(through.0, "compaction cursor")?;
    let requested = hold_limit.map_or(requested, |limit| limit.min(requested));
    let Some(requested) =
        feed_store::archive_compaction_limit(&mut transaction, tenant, scope, requested, proof)
            .await?
    else {
        transaction.commit().await.map_err(postgres_error)?;
        return Ok(0);
    };
    let now_unix_ms: i64 =
        sqlx::query_scalar("SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT")
            .fetch_one(&mut *transaction)
            .await
            .map_err(postgres_error)?;
    let active_floor = sqlx::query_scalar::<_, Option<i64>>(
        "SELECT MIN(ack_sequence) FROM aequora_retention_leases
          WHERE tenant_id=$1 AND scope_id=$2 AND lease_expiry_unix_ms>$3",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(now_unix_ms)
    .fetch_one(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    let policy = sqlx::query(
        "SELECT retain_from_sequence,legal_hold FROM aequora_retention_policies
          WHERE tenant_id=$1 AND scope_id=$2 FOR UPDATE",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .fetch_optional(&mut *transaction)
    .await
    .map_err(postgres_error)?;
    let mut safe_through = active_floor.map_or(requested, |floor| requested.min(floor));
    if let Some(feed_floor) =
        feed_store::retention::minimum_pinning_cursor(&mut transaction, tenant, scope, now_unix_ms)
            .await?
    {
        safe_through = safe_through.min(feed_floor);
    }

    if let Some(policy) = policy {
        if policy
            .try_get::<bool, _>("legal_hold")
            .map_err(postgres_error)?
        {
            safe_through = 0;
        } else {
            let retain_from = policy
                .try_get::<i64, _>("retain_from_sequence")
                .map_err(postgres_error)?;
            safe_through = safe_through.min(retain_from.saturating_sub(1).max(0));
        }
    }
    if safe_through > 0 {
        let bootstrap_available: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM aequora_snapshots
                 WHERE tenant_id=$1 AND scope_id=$2
                   AND publication_status='published' AND cursor_sequence >= $3
             )",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .bind(safe_through)
        .fetch_one(&mut *transaction)
        .await
        .map_err(postgres_error)?;
        if !bootstrap_available {
            return Err(StoreError::permanent(
                "journal compaction requires a published bootstrap path at the safe floor",
            ));
        }
    }
    let removed =
        delete_compacted_scope_prefix(&mut transaction, tenant, scope, safe_through).await?;
    transaction.commit().await.map_err(postgres_error)?;
    Ok(removed)
}

async fn delete_compacted_scope_prefix(
    tx: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    safe_through: i64,
) -> Result<u64, StoreError> {
    feed_store::preserve_compacted_prefix(tx, tenant, scope, safe_through)
        .await
        .map_err(|error| match error {
            aequora_protocol::feed::FeedError::StoreUnavailable
            | aequora_protocol::feed::FeedError::CheckpointConflict => {
                StoreError::transient(error.to_string())
            }
            _ => StoreError::permanent(error.to_string()),
        })?;
    sqlx::query(
        "INSERT INTO aequora_journal_floors
           (tenant_id,scope_id,minimum_cursor,ordered_authority_id,ordered_epoch,ordered_position)
         SELECT $1,$2,$3,event.authority_id,event.authority_epoch,event.feed_order
         FROM (SELECT 1) AS request
         LEFT JOIN aequora_sync_events AS event
           ON event.tenant_id=$1 AND event.scope_id=$2 AND event.sequence=$3
           AND event.feed_order IS NOT NULL AND event.authority_id IS NOT NULL
           AND event.authority_epoch IS NOT NULL
         ON CONFLICT (tenant_id,scope_id) DO UPDATE SET
           minimum_cursor=EXCLUDED.minimum_cursor,
           ordered_authority_id=EXCLUDED.ordered_authority_id,
           ordered_epoch=EXCLUDED.ordered_epoch,
           ordered_position=EXCLUDED.ordered_position
         WHERE EXCLUDED.minimum_cursor > aequora_journal_floors.minimum_cursor",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(safe_through)
    .execute(&mut **tx)
    .await
    .map_err(postgres_error)?;
    let removed = sqlx::query(
        "DELETE FROM aequora_sync_events WHERE tenant_id = $1 AND scope_id = $2 AND sequence <= $3",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(safe_through)
    .execute(&mut **tx)
    .await
    .map_err(postgres_error)?
    .rows_affected();
    Ok(removed)
}

impl SqlxPostgresBackend {
    async fn materialize_snapshot(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
        timeline: (AuthorityId, AuthorityEpoch),
        snapshot_id: SnapshotId,
    ) -> Result<SnapshotDescriptor, StoreError> {
        let (authority_id, authority_epoch) = timeline;
        self.snapshot_hook
            .materialize(transaction, tenant, scope, partitions)
            .await?;
        let sequence = sqlx::query_scalar::<_, i64>(
            "SELECT sequence FROM aequora_scope_sequences WHERE tenant_id = $1 AND scope_id = $2",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .fetch_optional(&mut **transaction)
        .await
        .map_err(postgres_error)?
        .unwrap_or(0);
        sqlx::query(
            "INSERT INTO aequora_snapshots (tenant_id, snapshot_id, scope_id, cursor_sequence, authority_id, authority_epoch) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(tenant.as_uuid())
        .bind(snapshot_id.as_uuid())
        .bind(scope.as_uuid())
        .bind(sequence)
        .bind(authority_id.as_uuid())
        .bind(to_i64(authority_epoch.get(), "snapshot authority epoch")?)
        .execute(&mut **transaction)
        .await
        .map_err(postgres_error)?;
        sqlx::query(
            "INSERT INTO aequora_snapshot_entities (tenant_id, snapshot_id, entity_order, entity_type, entity_id, entity_version, payload, tombstone) SELECT e.tenant_id, $2, ROW_NUMBER() OVER (ORDER BY e.entity_type, e.entity_id) - 1, e.entity_type, e.entity_id, e.version, e.payload, e.tombstone FROM aequora_entities e JOIN aequora_entity_scopes s ON s.tenant_id = e.tenant_id AND s.entity_type = e.entity_type AND s.entity_id = e.entity_id WHERE e.tenant_id = $1 AND s.scope_id = $3",
        )
        .bind(tenant.as_uuid())
        .bind(snapshot_id.as_uuid())
        .bind(scope.as_uuid())
        .execute(&mut **transaction)
        .await
        .map_err(postgres_error)?;
        admin_store::record_snapshot_root(transaction, tenant, snapshot_id).await?;
        Ok(SnapshotDescriptor {
            snapshot_id,
            cursor: Cursor::new(
                authority_id,
                authority_epoch,
                scope,
                Sequence(from_i64(sequence, "snapshot cursor")?),
            ),
        })
    }

    /// Executes one scheduled snapshot using its current Part 23 worker lease.
    ///
    /// # Errors
    /// Rejects stale leases, epoch or partition mismatches, and storage failures.
    pub async fn run_scheduled_snapshot(
        &self,
        authority: aequora_authority::AuthorityCommitContext,
        update: aequora_authority::jobs::FencedUpdate,
        partitions: &[Partition],
    ) -> Result<SnapshotDescriptor, StoreError> {
        use admin_store::snapshot_build::{SnapshotBuildRequest, finish_build, lock_build};
        use aequora_authority::jobs::{JobPayloadRef, JobState};
        if update.expected_state != JobState::Running {
            return Err(StoreError::permanent(
                "snapshot build requires a running lease",
            ));
        }
        let mut tx = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        lock_authority_for_write(&mut tx, authority).await?;
        let (stored, _, _) = job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| StoreError::transient("snapshot build lease lost"))?;
        let (bytes, result, sequence) = lock_build(&mut tx, update.job_id)
            .await
            .map_err(postgres_error)?;
        let request: SnapshotBuildRequest =
            postcard::from_bytes(&bytes).map_err(|_| corrupt("invalid snapshot build request"))?;
        if stored.job.tenant_id != request.tenant
            || stored.job.payload != JobPayloadRef::Inline(bytes)
            || request.authority_id != authority.authority_id
            || request.authority_epoch != authority.epoch
            || SnapshotBuildRequest::partition_digest(partitions)
                .map_err(|_| corrupt("invalid snapshot partition selection"))?
                != request.partition_digest
        {
            return Err(StoreError::permanent(
                "snapshot build does not match reviewed request",
            ));
        }
        if let (Some(id), Some(sequence)) = (result, sequence) {
            return Ok(SnapshotDescriptor {
                snapshot_id: SnapshotId::from_uuid(id),
                cursor: Cursor::new(
                    request.authority_id,
                    request.authority_epoch,
                    request.scope,
                    Sequence(from_i64(sequence, "snapshot cursor")?),
                ),
            });
        }
        let snapshot = self
            .materialize_snapshot(
                &mut tx,
                request.tenant,
                request.scope,
                partitions,
                (request.authority_id, request.authority_epoch),
                SnapshotId::from_uuid(update.job_id.as_uuid()),
            )
            .await?;
        job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| StoreError::transient("snapshot build lease lost before publication"))?;
        finish_build(
            &mut tx,
            update.job_id,
            snapshot.snapshot_id,
            to_i64(snapshot.cursor.sequence.0, "snapshot cursor")?,
        )
        .await
        .map_err(postgres_error)?;
        tx.commit().await.map_err(postgres_error)?;
        Ok(snapshot)
    }
}

#[async_trait]
impl PostgresBackend for SqlxPostgresBackend {
    async fn read_entity(
        &self,
        tenant: TenantId,
        entity: EntityRef,
    ) -> Result<Option<EntitySnapshot>, StoreError> {
        let row = sqlx::query(
            "SELECT version, payload, tombstone FROM aequora_entities WHERE tenant_id = $1 AND entity_type = $2 AND entity_id = $3",
        )
        .bind(tenant.as_uuid())
        .bind(i32::from(entity.entity_type.get()))
        .bind(entity.entity_id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?;
        row.map(|row| {
            Ok(EntitySnapshot {
                entity,
                tenant_id: tenant,
                current: CurrentEntity {
                    version: entity_version(
                        row.try_get::<i64, _>("version").map_err(postgres_error)?,
                    )?,
                    payload: row
                        .try_get::<Vec<u8>, _>("payload")
                        .map_err(postgres_error)?,
                    tombstone: row
                        .try_get::<bool, _>("tombstone")
                        .map_err(postgres_error)?,
                },
            })
        })
        .transpose()
    }

    async fn operation_result(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<OperationAck>, StoreError> {
        let row = sqlx::query(
            "SELECT entity_version, server_sequence, event_id, correlation_id FROM aequora_applied_operations WHERE tenant_id = $1 AND operation_id = $2",
        )
        .bind(tenant.as_uuid())
        .bind(operation_id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?;
        row.map(|row| ack_from_row(operation_id, &row, false))
            .transpose()
    }

    async fn operation_lineage(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<LineageContext>, StoreError> {
        let row = sqlx::query(
            "SELECT correlation_id, caused_by_kind, caused_by_id FROM aequora_applied_operations WHERE tenant_id = $1 AND operation_id = $2",
        )
        .bind(tenant.as_uuid())
        .bind(operation_id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?;
        row.map(|row| {
            Ok(LineageContext {
                correlation_id: CorrelationId::from_uuid(
                    row.try_get("correlation_id").map_err(postgres_error)?,
                ),
                caused_by: lineage_ref_from_row(&row)?,
            })
        })
        .transpose()
    }

    #[allow(clippy::too_many_lines)]
    async fn commit_operation(&self, commit: CommitOperation) -> Result<CommitOutcome, StoreError> {
        validate_commit(&commit)?;
        let transaction_started = Instant::now();
        let mut attempt = 1_u32;
        loop {
            let mut phase = "acquire";
            let attempt_started = Instant::now();
            let result: Result<CommitOutcome, CommitAttemptError> = async {
                let acquire_started = Instant::now();
                let mut transaction = self.begin_authority_transaction("BEGIN").await?;
                self.metrics.record_pool_wait(acquire_started.elapsed());
                phase = "prepare";
                match prepare_commit_in_transaction(&mut transaction, &commit).await {
                    Ok(Some(outcome)) => {
                        phase = "commit";
                        transaction
                            .commit()
                            .await
                            .map_err(CommitAttemptError::sql)?;
                        return Ok(outcome);
                    }
                    Ok(None) => {}
                    Err(error) if error.contention.is_some() => {
                        phase = "rollback";
                        transaction
                            .rollback()
                            .await
                            .map_err(CommitAttemptError::sql)?;
                        phase = "advisory_lock";
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
                phase = "domain_hook";
                let outcome = match self.commit_hook.apply(&mut transaction, &commit).await {
                    Ok(outcome) => outcome,
                    Err(PostgresCommitHookError::Rejected(rejection)) => {
                        transaction.rollback().await.map_err(postgres_error)?;
                        return Ok(CommitOutcome::Rejected(rejection));
                    }
                    Err(PostgresCommitHookError::Store(error)) => return Err(error.into()),
                };
                phase = "persist";
                let acknowledgement = match persist_commit_in_transaction(
                    &mut transaction,
                    &commit,
                    &outcome.authoritative_payload,
                    &outcome.side_effect_intents,
                )
                .await
                {
                    Ok(ack) => ack,
                    Err(error) if error.contention == Some(Contention::ScopeSequence) => {
                        // Undo the hook, entity and membership before considering replay.
                        phase = "rollback";
                        transaction
                            .rollback()
                            .await
                            .map_err(CommitAttemptError::sql)?;
                        phase = "scope_sequence";
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                phase = "typed_intents";
                side_effect_store::stage_commit_intents(
                    &mut transaction,
                    &commit,
                    &outcome.typed_side_effect_intents,
                )
                .await?;
                phase = "commit";
                transaction
                    .commit()
                    .await
                    .map_err(CommitAttemptError::sql)?;
                Ok(CommitOutcome::Applied(acknowledgement))
            }
            .await;
            let retrying = attempt < self.transaction_config.retry_limit
                && result.as_ref().is_err_and(CommitAttemptError::should_retry);
            if let (Err(error), Some(observe)) = (&result, &self.failure_observer) {
                observe(PostgresCommitFailure {
                    operation_id: commit.operation_id,
                    tenant_id: commit.tenant_id,
                    scope_id: commit.scope_id,
                    correlation_id: commit.operation_lineage.correlation_id,
                    phase,
                    sqlstate: error.sqlstate.clone(),
                    attempt,
                    retrying,
                    elapsed: attempt_started.elapsed(),
                });
            }
            match result {
                Err(error) if retrying => {
                    match error.contention {
                        Some(Contention::Advisory) => self.metrics.record_advisory_lock_retry(),
                        Some(Contention::ScopeSequence) => {
                            self.metrics.record_scope_sequence_retry();
                        }
                        None => self.metrics.retry(error.storage.reason),
                    }
                    attempt = attempt.saturating_add(1);
                }
                result => {
                    self.metrics
                        .record_transaction(transaction_started.elapsed());
                    if let Ok(outcome) = &result {
                        match outcome {
                            CommitOutcome::Applied(_) => self.metrics.committed(),
                            CommitOutcome::Duplicate(_) => self.metrics.duplicate(),
                            CommitOutcome::VersionChanged { .. } | CommitOutcome::Rejected(_) => {}
                        }
                    }
                    return result.map_err(|error| error.storage);
                }
            }
        }
    }

    async fn scope_recovery_floor(
        &self,
        tenant: TenantId,
        device: DeviceId,
        scope: SyncScopeId,
    ) -> Result<Option<Cursor>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(postgres_error)?;
        admin_store::recovery_floor(&mut tx, tenant, device, scope).await
    }
    async fn device_rebootstrap_pending(
        &self,
        tenant: TenantId,
        device: DeviceId,
        scope: SyncScopeId,
    ) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(postgres_error)?;
        admin_store::rebootstrap_pending(&mut tx, tenant, device, scope)
            .await
            .map_err(postgres_error)
    }
    async fn minimum_retained_cursor(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<Sequence, StoreError> {
        let value = sqlx::query_scalar::<_, i64>(
            "SELECT minimum_cursor FROM aequora_journal_floors WHERE tenant_id = $1 AND scope_id = $2",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?
        .unwrap_or(0);
        Ok(Sequence(from_i64(value, "journal floor")?))
    }

    async fn read_changes_after(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        sequence: Sequence,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<ChangePage, StoreError> {
        let scan_started = Instant::now();
        let limit = limit.min(self.journal_config.pull_batch_limit);
        let max_payload_bytes = max_payload_bytes.min(self.journal_config.pull_payload_bytes);
        let query_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let rows = sqlx::query(
            "SELECT sequence, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, entity_type, entity_id, entity_version, change_kind, payload, physical_ms, logical_clock, clock_node, MAX(sequence) OVER () AS journal_head FROM aequora_sync_events WHERE tenant_id = $1 AND scope_id = $2 AND sequence > $3 ORDER BY sequence LIMIT $4",
        )
        .bind(tenant.as_uuid())
        .bind(scope.as_uuid())
        .bind(to_i64(sequence.0, "journal cursor")?)
        .bind(query_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(postgres_error)?;
        let journal_head = rows
            .first()
            .map(|row| {
                row.try_get::<i64, _>("journal_head")
                    .map_err(postgres_error)
                    .and_then(|value| from_i64(value, "journal head"))
                    .map(Sequence)
            })
            .transpose()?
            .unwrap_or(sequence)
            .max(sequence);
        let mut changes = Vec::with_capacity(rows.len().min(limit));
        let mut payload_bytes = 0_usize;
        let mut has_more = rows.len() > limit;
        for row in rows.into_iter().take(limit) {
            let payload = row
                .try_get::<Vec<u8>, _>("payload")
                .map_err(postgres_error)?;
            if payload_bytes.saturating_add(payload.len()) > max_payload_bytes {
                has_more = true;
                break;
            }
            payload_bytes = payload_bytes.saturating_add(payload.len());
            changes.push(remote_change_from_row(tenant, scope, &row, payload)?);
        }
        let next_sequence = changes.last().map_or(sequence, |change| change.sequence);
        let page = ChangePage {
            changes,
            next_sequence,
            journal_head,
            has_more,
        };
        self.metrics.record_cursor_scan(scan_started.elapsed());
        Ok(page)
    }

    async fn create_snapshot(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
    ) -> Result<SnapshotDescriptor, StoreError> {
        self.create_snapshot_in_timeline(
            tenant,
            scope,
            partitions,
            AuthorityId::LEGACY_UNBOUND,
            AuthorityEpoch::INITIAL,
        )
        .await
    }

    async fn create_snapshot_in_timeline(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
        authority_id: AuthorityId,
        authority_epoch: AuthorityEpoch,
    ) -> Result<SnapshotDescriptor, StoreError> {
        let mut transaction = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        let result = self
            .materialize_snapshot(
                &mut transaction,
                tenant,
                scope,
                partitions,
                (authority_id, authority_epoch),
                SnapshotId::new(),
            )
            .await?;
        transaction.commit().await.map_err(postgres_error)?;
        Ok(result)
    }

    async fn read_snapshot(
        &self,
        tenant: TenantId,
        snapshot_id: SnapshotId,
        offset: u64,
        max_entities: usize,
        max_payload_bytes: usize,
    ) -> Result<SnapshotPage, StoreError> {
        let descriptor_row = sqlx::query(
            "SELECT scope_id, cursor_sequence, authority_id, authority_epoch FROM aequora_snapshots WHERE tenant_id = $1 AND snapshot_id = $2 AND publication_status='published'",
        )
        .bind(tenant.as_uuid())
        .bind(snapshot_id.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?
        .ok_or_else(|| corrupt("PostgreSQL snapshot does not exist"))?;
        let scope = SyncScopeId::from_uuid(
            descriptor_row
                .try_get::<uuid::Uuid, _>("scope_id")
                .map_err(postgres_error)?,
        );
        let cursor_sequence = descriptor_row
            .try_get::<i64, _>("cursor_sequence")
            .map_err(postgres_error)?;
        let authority_id = descriptor_row
            .try_get::<Option<uuid::Uuid>, _>("authority_id")
            .map_err(postgres_error)?
            .map_or(AuthorityId::LEGACY_UNBOUND, AuthorityId::from_uuid);
        let authority_epoch = descriptor_row
            .try_get::<Option<i64>, _>("authority_epoch")
            .map_err(postgres_error)?
            .map(|value| {
                AuthorityEpoch::new(from_i64(value, "snapshot authority epoch")?)
                    .map_err(|error| corrupt(error.to_string()))
            })
            .transpose()?
            .unwrap_or(AuthorityEpoch::INITIAL);
        let rows = sqlx::query(
            "SELECT entity_type, entity_id, entity_version, payload, tombstone FROM aequora_snapshot_entities WHERE tenant_id = $1 AND snapshot_id = $2 AND entity_order >= $3 ORDER BY entity_order LIMIT $4",
        )
        .bind(tenant.as_uuid())
        .bind(snapshot_id.as_uuid())
        .bind(to_i64(offset, "snapshot offset")?)
        .bind(i64::try_from(max_entities.saturating_add(1)).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(postgres_error)?;
        let mut entities = Vec::with_capacity(rows.len().min(max_entities));
        let mut payload_bytes = 0_usize;
        let mut has_more = rows.len() > max_entities;
        for row in rows.into_iter().take(max_entities) {
            let payload = row
                .try_get::<Vec<u8>, _>("payload")
                .map_err(postgres_error)?;
            if payload_bytes.saturating_add(payload.len()) > max_payload_bytes {
                has_more = true;
                break;
            }
            payload_bytes = payload_bytes.saturating_add(payload.len());
            entities.push(snapshot_entity_from_row(&row, payload)?);
        }
        let next_offset = offset.saturating_add(u64::try_from(entities.len()).unwrap_or(u64::MAX));
        Ok(SnapshotPage {
            descriptor: SnapshotDescriptor {
                snapshot_id,
                cursor: Cursor::new(
                    authority_id,
                    authority_epoch,
                    scope,
                    Sequence(from_i64(cursor_sequence, "snapshot cursor")?),
                ),
            },
            entities,
            next_offset,
            has_more,
        })
    }

    async fn compact_journal(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        through: Sequence,
    ) -> Result<u64, StoreError> {
        let transaction = self.begin_authority_transaction("BEGIN").await?;
        compact_scope_journal(transaction, tenant, scope, through, None).await
    }

    async fn read_audit_after(
        &self,
        tenant: TenantId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError> {
        let rows = sqlx::query(
            "SELECT audit_offset, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, actor_id, device_id, operation_kind, entity_type, entity_id, entity_version, command_digest, physical_ms, logical_clock, clock_node, authority_id, authority_epoch FROM aequora_audit_log WHERE tenant_id = $1 AND audit_offset > $2 ORDER BY audit_offset LIMIT $3",
        )
        .bind(tenant.as_uuid())
        .bind(to_i64(offset.0, "audit offset")?)
        .bind(i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(postgres_error)?;
        let has_more = rows.len() > limit;
        let mut records = Vec::with_capacity(rows.len().min(limit));
        for row in rows.into_iter().take(limit) {
            records.push(audit_from_row(tenant, &row)?);
        }
        let next_offset = records.last().map_or(offset, |record| record.offset);
        Ok(AuditPage {
            records,
            next_offset,
            has_more,
        })
    }

    async fn read_correlation(
        &self,
        tenant: TenantId,
        correlation_id: CorrelationId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError> {
        let rows = sqlx::query(
            "SELECT audit_offset, operation_id, event_id, correlation_id, caused_by_kind, caused_by_id, actor_id, device_id, operation_kind, entity_type, entity_id, entity_version, command_digest, physical_ms, logical_clock, clock_node, authority_id, authority_epoch FROM aequora_audit_log WHERE tenant_id = $1 AND correlation_id = $2 AND audit_offset > $3 ORDER BY audit_offset LIMIT $4",
        )
        .bind(tenant.as_uuid())
        .bind(correlation_id.as_uuid())
        .bind(to_i64(offset.0, "audit offset")?)
        .bind(i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(postgres_error)?;
        let has_more = rows.len() > limit;
        let mut records = Vec::with_capacity(rows.len().min(limit));
        for row in rows.into_iter().take(limit) {
            records.push(audit_from_row(tenant, &row)?);
        }
        let next_offset = records.last().map_or(offset, |record| record.offset);
        Ok(AuditPage {
            records,
            next_offset,
            has_more,
        })
    }

    async fn capture_authoritative_integrity(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        boundary: Cursor,
        generation: IntegrityGeneration,
        scheme: PartitionScheme,
        max_entities: usize,
    ) -> Result<IntegritySnapshot, StoreError> {
        if boundary.scope != scope {
            return Err(StoreError::permanent(
                "integrity boundary belongs to another scope",
            ));
        }
        let mut transaction = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await?;
        let snapshot = capture_integrity_in_transaction(
            &mut transaction,
            tenant,
            scope,
            boundary,
            generation,
            scheme,
            max_entities,
        )
        .await?;
        transaction.commit().await.map_err(postgres_error)?;
        Ok(snapshot)
    }
}

async fn capture_integrity_in_transaction(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    boundary: Cursor,
    generation: IntegrityGeneration,
    scheme: PartitionScheme,
    max_entities: usize,
) -> Result<IntegritySnapshot, StoreError> {
    let entities =
        read_integrity_entities(transaction, tenant, scope, boundary, max_entities).await?;
    IntegritySnapshot::build(scope, boundary, generation, scheme, entities, max_entities)
        .map_err(|error| StoreError::permanent(error.to_string()))
}

async fn read_integrity_entities(
    transaction: &mut Transaction<'_, Postgres>,
    tenant: TenantId,
    scope: SyncScopeId,
    boundary: Cursor,
    max_entities: usize,
) -> Result<Vec<CanonicalEntity>, StoreError> {
    let head = sqlx::query_scalar::<_, i64>(
        "SELECT sequence FROM aequora_scope_sequences WHERE tenant_id = $1 AND scope_id = $2",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .fetch_optional(&mut **transaction)
    .await
    .map_err(postgres_error)?
    .unwrap_or(0);
    if Sequence(from_i64(head, "integrity boundary")?) != boundary.sequence {
        return Err(StoreError::permanent(
            "integrity capture requires the current repeatable-read scope boundary",
        ));
    }
    let rows = sqlx::query(
        "SELECT e.entity_type, e.entity_id, e.version, e.payload, e.tombstone
               FROM aequora_entities e
               JOIN aequora_entity_scopes s
                 ON s.tenant_id = e.tenant_id
                AND s.entity_type = e.entity_type
                AND s.entity_id = e.entity_id
              WHERE e.tenant_id = $1 AND s.scope_id = $2
              ORDER BY e.entity_type, e.entity_id
              LIMIT $3",
    )
    .bind(tenant.as_uuid())
    .bind(scope.as_uuid())
    .bind(i64::try_from(max_entities.saturating_add(1)).unwrap_or(i64::MAX))
    .fetch_all(&mut **transaction)
    .await
    .map_err(postgres_error)?;
    if rows.len() > max_entities {
        return Err(StoreError::permanent(
            "integrity input exceeds the configured entity bound",
        ));
    }
    let mut entities = Vec::with_capacity(rows.len());
    for row in rows {
        entities.push(CanonicalEntity {
            entity: EntityRef {
                entity_type: entity_type(
                    row.try_get::<i32, _>("entity_type")
                        .map_err(postgres_error)?,
                )?,
                entity_id: EntityId::from_uuid(
                    row.try_get::<uuid::Uuid, _>("entity_id")
                        .map_err(postgres_error)?,
                ),
            },
            version: entity_version(row.try_get::<i64, _>("version").map_err(postgres_error)?)?,
            hash_schema: CURRENT_HASH_SCHEMA,
            payload: row
                .try_get::<Vec<u8>, _>("payload")
                .map_err(postgres_error)?,
            tombstone: row
                .try_get::<bool, _>("tombstone")
                .map_err(postgres_error)?,
        });
    }
    Ok(entities)
}

impl SqlxPostgresBackend {
    /// Loads a completed scoped integrity scan for an authorized host caller.
    ///
    /// # Errors
    /// Rejects inconsistent evidence and unavailable storage.
    pub async fn integrity_scan_result(
        &self,
        tenant: TenantId,
        operation: aequora_authority::admin::AdminOperationId,
    ) -> Result<Option<IntegritySnapshot>, StoreError> {
        let row: Option<(Vec<u8>, Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT request,result,result_digest FROM aequora_admin_integrity_scans
             WHERE tenant_id=$1 AND operation_id=$2 AND result IS NOT NULL",
        )
        .bind(tenant.as_uuid())
        .bind(operation.as_uuid())
        .fetch_optional(&self.pool)
        .await
        .map_err(postgres_error)?;
        let Some((request, result, digest)) = row else {
            return Ok(None);
        };
        let request: admin_store::IntegrityScanRequest = postcard::from_bytes(&request)
            .map_err(|_| corrupt("invalid integrity scan request"))?;
        request
            .validate()
            .map_err(|_| corrupt("invalid scan bounds"))?;
        if request.tenant != tenant {
            return Err(corrupt("scan tenant mismatch"));
        }
        admin_store::integrity_scan::decode_result(&request, &result, &digest).map(Some)
    }

    /// Returns complete canonical data for selected partitions of a completed scan,
    /// only while its exact authority and scope boundary can still be proven.
    /// Hosts must authorize the tenant, scope, scan operation and recipient.
    ///
    /// # Errors
    /// Rejects stale authority, unavailable scan evidence, invalid partitions and changed roots.
    pub async fn integrity_scan_partition_data(
        &self,
        authority: aequora_authority::AuthorityCommitContext,
        tenant: TenantId,
        operation: aequora_authority::admin::AdminOperationId,
        partitions: &[aequora_protocol::integrity::IntegrityPartitionId],
    ) -> Result<Vec<CanonicalEntity>, StoreError> {
        let mut tx = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        lock_authority_for_write(&mut tx, authority).await?;
        let selected_entities = integrity_scan_partition_data_in_transaction(
            &mut tx, authority, tenant, operation, partitions,
        )
        .await?;
        tx.commit().await.map_err(postgres_error)?;
        Ok(selected_entities)
    }

    /// Runs a reviewed integrity scan under a current job lease, publishing the bounded
    /// digest tree and its completion evidence together. Replays read the same result.
    ///
    /// # Errors
    /// Rejects stale leases, mismatched scope/authority, exceeded bounds or storage failures.
    pub async fn run_scheduled_integrity_scan(
        &self,
        authority: aequora_authority::AuthorityCommitContext,
        update: aequora_authority::jobs::FencedUpdate,
    ) -> Result<IntegritySnapshot, StoreError> {
        use admin_store::integrity_scan::{
            IntegrityScanRequest, decode_result, finish_scan, lock_scan,
        };
        use aequora_authority::jobs::{JobPayloadRef, JobState};
        if update.expected_state != JobState::Running {
            return Err(StoreError::permanent(
                "integrity scan requires running lease",
            ));
        }
        let mut tx = self
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ")
            .await?;
        lock_authority_for_write(&mut tx, authority).await?;
        let (stored, _, _) = job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| StoreError::transient("integrity scan lease lost"))?;
        let (bytes, result, digest) = lock_scan(&mut tx, update.job_id)
            .await
            .map_err(postgres_error)?;
        let request: IntegrityScanRequest =
            postcard::from_bytes(&bytes).map_err(|_| corrupt("invalid integrity scan request"))?;
        request
            .validate()
            .map_err(|_| corrupt("invalid integrity scan bounds"))?;
        if stored.job.tenant_id != request.tenant
            || stored.job.payload != JobPayloadRef::Inline(bytes)
            || request.authority_id != authority.authority_id
            || request.authority_epoch != authority.epoch
        {
            return Err(StoreError::permanent(
                "integrity scan does not match reviewed request",
            ));
        }
        if let (Some(result), Some(digest)) = (result, digest) {
            return decode_result(&request, &result, &digest);
        }
        let head:i64=sqlx::query_scalar("SELECT COALESCE((SELECT sequence FROM aequora_scope_sequences WHERE tenant_id=$1 AND scope_id=$2),0)")
            .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).fetch_one(&mut *tx).await.map_err(postgres_error)?;
        verify_scan_resource_bounds(&mut tx, &request).await?;
        let cursor = Cursor::new(
            request.authority_id,
            request.authority_epoch,
            request.scope,
            Sequence(from_i64(head, "integrity boundary")?),
        );
        let result = capture_integrity_in_transaction(
            &mut tx,
            request.tenant,
            request.scope,
            cursor,
            request.generation,
            request.scheme,
            usize::try_from(request.max_entities).map_err(|_| corrupt("integrity entity limit"))?,
        )
        .await?;
        job_store::locked_lease(&mut tx, update)
            .await
            .map_err(|_| StoreError::transient("integrity scan lease lost before publication"))?;
        finish_scan(&mut tx, update.job_id, &result).await?;
        tx.commit().await.map_err(postgres_error)?;
        Ok(result)
    }
}

async fn integrity_scan_partition_data_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    authority: aequora_authority::AuthorityCommitContext,
    tenant: TenantId,
    operation: aequora_authority::admin::AdminOperationId,
    partitions: &[aequora_protocol::integrity::IntegrityPartitionId],
) -> Result<Vec<CanonicalEntity>, StoreError> {
    use admin_store::integrity_scan::{IntegrityScanRequest, decode_result};
    let (request, result, digest): (Vec<u8>, Vec<u8>, Vec<u8>) = sqlx::query_as(
        "SELECT request,result,result_digest FROM aequora_admin_integrity_scans
             WHERE tenant_id=$1 AND operation_id=$2 AND result IS NOT NULL",
    )
    .bind(tenant.as_uuid())
    .bind(operation.as_uuid())
    .fetch_optional(&mut **tx)
    .await
    .map_err(postgres_error)?
    .ok_or_else(|| StoreError::permanent("completed integrity scan is unavailable"))?;
    let request: IntegrityScanRequest =
        postcard::from_bytes(&request).map_err(|_| corrupt("invalid integrity scan request"))?;
    request
        .validate()
        .map_err(|_| corrupt("invalid scan bounds"))?;
    let evidence = decode_result(&request, &result, &digest)?;
    let selected = partitions
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    if request.tenant != tenant
        || request.authority_id != authority.authority_id
        || request.authority_epoch != authority.epoch
        || selected.is_empty()
        || selected.len() != partitions.len()
        || selected
            .iter()
            .any(|partition| partition.0 >= request.scheme.bucket_count())
    {
        return Err(StoreError::permanent(
            "invalid integrity scan partition request",
        ));
    }
    verify_scan_resource_bounds(tx, &request).await?;
    let limit =
        usize::try_from(request.max_entities).map_err(|_| corrupt("integrity entity limit"))?;
    let entities =
        read_integrity_entities(tx, tenant, request.scope, evidence.manifest.boundary, limit)
            .await?;
    let computed = IntegritySnapshot::build(
        request.scope,
        evidence.manifest.boundary,
        request.generation,
        request.scheme,
        entities.iter().cloned(),
        limit,
    )
    .map_err(|error| StoreError::permanent(error.to_string()))?;
    if computed != evidence {
        return Err(StoreError::permanent(
            "canonical data no longer matches completed scan",
        ));
    }
    let selected_entities = entities
        .into_iter()
        .filter(|entity| selected.contains(&request.scheme.partition(entity.entity)))
        .collect();
    Ok(selected_entities)
}

async fn verify_scan_resource_bounds(
    tx: &mut Transaction<'_, Postgres>,
    request: &admin_store::IntegrityScanRequest,
) -> Result<(), StoreError> {
    let (count,payload_bytes):(i64,i64)=sqlx::query_as("SELECT COUNT(*),COALESCE(SUM(bytes),0) FROM (SELECT octet_length(e.payload) AS bytes FROM aequora_entities e JOIN aequora_entity_scopes s ON s.tenant_id=e.tenant_id AND s.entity_type=e.entity_type AND s.entity_id=e.entity_id WHERE e.tenant_id=$1 AND s.scope_id=$2 LIMIT $3) bounded")
            .bind(request.tenant.as_uuid()).bind(request.scope.as_uuid()).bind(i64::from(request.max_entities)+1).fetch_one(&mut **tx).await.map_err(postgres_error)?;
    if count > i64::from(request.max_entities)
        || from_i64(payload_bytes, "scan payload")? > request.max_payload_bytes
    {
        return Err(StoreError::permanent(
            "integrity scan exceeds reviewed resource bounds",
        ));
    }
    Ok(())
}

fn lineage_ref_columns(lineage: LineageContext) -> (Option<i16>, Option<uuid::Uuid>) {
    match lineage.caused_by {
        None => (None, None),
        Some(LineageRef::Operation(id)) => (Some(1), Some(id.as_uuid())),
        Some(LineageRef::Event(id)) => (Some(2), Some(id.as_uuid())),
        Some(LineageRef::Job(id)) => (Some(3), Some(id.as_uuid())),
    }
}

fn lineage_ref_from_row(row: &sqlx::postgres::PgRow) -> Result<Option<LineageRef>, StoreError> {
    let kind = row
        .try_get::<Option<i16>, _>("caused_by_kind")
        .map_err(postgres_error)?;
    let id = row
        .try_get::<Option<uuid::Uuid>, _>("caused_by_id")
        .map_err(postgres_error)?;
    match (kind, id) {
        (None, None) => Ok(None),
        (Some(1), Some(id)) => Ok(Some(LineageRef::Operation(OperationId::from_uuid(id)))),
        (Some(2), Some(id)) => Ok(Some(LineageRef::Event(EventId::from_uuid(id)))),
        (Some(3), Some(id)) => Ok(Some(LineageRef::Job(aequora_types::JobId::from_uuid(id)))),
        _ => Err(corrupt("invalid PostgreSQL lineage reference")),
    }
}

fn ack_from_row(
    operation_id: OperationId,
    row: &sqlx::postgres::PgRow,
    duplicate: bool,
) -> Result<OperationAck, StoreError> {
    Ok(OperationAck {
        operation_id,
        event_id: EventId::from_uuid(
            row.try_get::<uuid::Uuid, _>("event_id")
                .map_err(postgres_error)?,
        ),
        lineage: LineageContext {
            correlation_id: CorrelationId::from_uuid(
                row.try_get::<uuid::Uuid, _>("correlation_id")
                    .map_err(postgres_error)?,
            ),
            caused_by: Some(LineageRef::Operation(operation_id)),
        },
        entity_version: entity_version(
            row.try_get::<i64, _>("entity_version")
                .map_err(postgres_error)?,
        )?,
        sequence: Sequence(from_i64(
            row.try_get::<i64, _>("server_sequence")
                .map_err(postgres_error)?,
            "server sequence",
        )?),
        duplicate,
    })
}

fn remote_change_from_row(
    tenant: TenantId,
    scope: SyncScopeId,
    row: &sqlx::postgres::PgRow,
    payload: Vec<u8>,
) -> Result<RemoteChange, StoreError> {
    let logical = row
        .try_get::<i32, _>("logical_clock")
        .map_err(postgres_error)?;
    Ok(RemoteChange {
        tenant_id: tenant,
        scope_id: scope,
        sequence: Sequence(from_i64(
            row.try_get::<i64, _>("sequence").map_err(postgres_error)?,
            "journal sequence",
        )?),
        operation_id: OperationId::from_uuid(
            row.try_get::<uuid::Uuid, _>("operation_id")
                .map_err(postgres_error)?,
        ),
        event_id: EventId::from_uuid(
            row.try_get::<uuid::Uuid, _>("event_id")
                .map_err(postgres_error)?,
        ),
        lineage: LineageContext {
            correlation_id: CorrelationId::from_uuid(
                row.try_get::<uuid::Uuid, _>("correlation_id")
                    .map_err(postgres_error)?,
            ),
            caused_by: lineage_ref_from_row(row)?,
        },
        entity: EntityRef {
            entity_type: entity_type(
                row.try_get::<i32, _>("entity_type")
                    .map_err(postgres_error)?,
            )?,
            entity_id: EntityId::from_uuid(
                row.try_get::<uuid::Uuid, _>("entity_id")
                    .map_err(postgres_error)?,
            ),
        },
        version: entity_version(
            row.try_get::<i64, _>("entity_version")
                .map_err(postgres_error)?,
        )?,
        change_kind: change_kind(
            row.try_get::<i16, _>("change_kind")
                .map_err(postgres_error)?,
        )?,
        payload,
        timestamp: HybridTimestamp {
            physical_ms: row
                .try_get::<i64, _>("physical_ms")
                .map_err(postgres_error)?,
            logical: u32::try_from(logical)
                .map_err(|_| corrupt("negative PostgreSQL logical clock"))?,
            node: node_id(row, "clock_node")?,
        },
    })
}

fn snapshot_entity_from_row(
    row: &sqlx::postgres::PgRow,
    payload: Vec<u8>,
) -> Result<SnapshotEntity, StoreError> {
    Ok(SnapshotEntity {
        entity: EntityRef {
            entity_type: entity_type(
                row.try_get::<i32, _>("entity_type")
                    .map_err(postgres_error)?,
            )?,
            entity_id: EntityId::from_uuid(
                row.try_get::<uuid::Uuid, _>("entity_id")
                    .map_err(postgres_error)?,
            ),
        },
        version: entity_version(
            row.try_get::<i64, _>("entity_version")
                .map_err(postgres_error)?,
        )?,
        payload,
        tombstone: row
            .try_get::<bool, _>("tombstone")
            .map_err(postgres_error)?,
    })
}

fn audit_from_row(
    tenant: TenantId,
    row: &sqlx::postgres::PgRow,
) -> Result<aequora_store::AuditRecord, StoreError> {
    let digest = row
        .try_get::<Vec<u8>, _>("command_digest")
        .map_err(postgres_error)?;
    let command_digest: [u8; 32] = digest
        .try_into()
        .map_err(|_| corrupt("invalid PostgreSQL audit digest length"))?;
    let operation_kind = row
        .try_get::<i32, _>("operation_kind")
        .map_err(postgres_error)?;
    let logical = row
        .try_get::<i32, _>("logical_clock")
        .map_err(postgres_error)?;
    let authority_id = row
        .try_get::<Option<uuid::Uuid>, _>("authority_id")
        .map_err(postgres_error)?;
    let authority_epoch = row
        .try_get::<Option<i64>, _>("authority_epoch")
        .map_err(postgres_error)?;
    let authority = match (authority_id, authority_epoch) {
        (Some(authority_id), Some(authority_epoch)) => Some(aequora_types::AuthorityTimeline {
            authority_id: AuthorityId::from_uuid(authority_id),
            epoch: AuthorityEpoch::new(from_i64(authority_epoch, "audit authority epoch")?)
                .map_err(|error| corrupt(error.to_string()))?,
        }),
        (None, None) => None,
        _ => return Err(corrupt("partial PostgreSQL audit authority binding")),
    };
    Ok(aequora_store::AuditRecord {
        authority,
        offset: AuditOffset(from_i64(
            row.try_get::<i64, _>("audit_offset")
                .map_err(postgres_error)?,
            "audit offset",
        )?),
        tenant_id: tenant,
        operation_id: OperationId::from_uuid(
            row.try_get::<uuid::Uuid, _>("operation_id")
                .map_err(postgres_error)?,
        ),
        event_id: EventId::from_uuid(
            row.try_get::<uuid::Uuid, _>("event_id")
                .map_err(postgres_error)?,
        ),
        operation_lineage: LineageContext {
            correlation_id: CorrelationId::from_uuid(
                row.try_get::<uuid::Uuid, _>("correlation_id")
                    .map_err(postgres_error)?,
            ),
            caused_by: lineage_ref_from_row(row)?,
        },
        actor_id: ActorId::from_uuid(
            row.try_get::<uuid::Uuid, _>("actor_id")
                .map_err(postgres_error)?,
        ),
        device_id: DeviceId::from_uuid(
            row.try_get::<uuid::Uuid, _>("device_id")
                .map_err(postgres_error)?,
        ),
        operation_kind: u16::try_from(operation_kind)
            .map_err(|_| corrupt("invalid PostgreSQL operation kind"))?,
        entity: EntityRef {
            entity_type: entity_type(
                row.try_get::<i32, _>("entity_type")
                    .map_err(postgres_error)?,
            )?,
            entity_id: EntityId::from_uuid(
                row.try_get::<uuid::Uuid, _>("entity_id")
                    .map_err(postgres_error)?,
            ),
        },
        entity_version: entity_version(
            row.try_get::<i64, _>("entity_version")
                .map_err(postgres_error)?,
        )?,
        command_digest,
        timestamp: HybridTimestamp {
            physical_ms: row
                .try_get::<i64, _>("physical_ms")
                .map_err(postgres_error)?,
            logical: u32::try_from(logical)
                .map_err(|_| corrupt("negative PostgreSQL logical clock"))?,
            node: node_id(row, "clock_node")?,
        },
    })
}

/// Aequora authoritative-store adapter over an application-owned `PostgreSQL` backend.
pub struct PostgresStore<B> {
    backend: B,
}

/// Official Part 37 authoritative PostgreSQL/Neon adapter composition.
pub type PostgresAuthorityStore = PostgresStore<SqlxPostgresBackend>;

impl<B> PostgresStore<B> {
    /// Wraps a `PostgreSQL` backend without leaking its connection types.
    #[must_use]
    pub const fn new(backend: B) -> Self {
        Self { backend }
    }
    /// Borrows the backend for migration or pool lifecycle operations.
    #[must_use]
    pub const fn backend(&self) -> &B {
        &self.backend
    }
}

impl<B: TransactionCapabilityProvider> TransactionCapabilityProvider for PostgresStore<B> {
    fn transaction_capabilities(&self) -> TransactionCapabilities {
        self.backend.transaction_capabilities()
    }
}

impl<B: IntegrityCapabilityProvider> IntegrityCapabilityProvider for PostgresStore<B> {
    fn integrity_support(&self) -> IntegritySupport {
        self.backend.integrity_support()
    }
}

impl<B: AdapterManifestProvider> AdapterManifestProvider for PostgresStore<B> {
    fn adapter_manifest(&self) -> AdapterManifest {
        self.backend.adapter_manifest()
    }
}

#[async_trait]
impl<B: PostgresBackend> EntityReader for PostgresStore<B> {
    async fn read_entity(
        &self,
        tenant: TenantId,
        entity: EntityRef,
    ) -> Result<Option<EntitySnapshot>, StoreError> {
        self.backend.read_entity(tenant, entity).await
    }
}

#[async_trait]
impl<B: PostgresBackend> OperationLedger for PostgresStore<B> {
    async fn operation_result(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<aequora_protocol::OperationAck>, StoreError> {
        self.backend.operation_result(tenant, operation_id).await
    }
    async fn operation_lineage(
        &self,
        tenant: TenantId,
        operation_id: OperationId,
    ) -> Result<Option<LineageContext>, StoreError> {
        self.backend.operation_lineage(tenant, operation_id).await
    }
    async fn commit_operation(&self, commit: CommitOperation) -> Result<CommitOutcome, StoreError> {
        self.backend.commit_operation(commit).await
    }
}

#[async_trait]
impl<B: PostgresBackend> ChangeJournal for PostgresStore<B> {
    async fn scope_recovery_floor(
        &self,
        tenant: TenantId,
        device: DeviceId,
        scope: SyncScopeId,
    ) -> Result<Option<Cursor>, StoreError> {
        self.backend
            .scope_recovery_floor(tenant, device, scope)
            .await
    }
    async fn device_rebootstrap_pending(
        &self,
        tenant: TenantId,
        device: DeviceId,
        scope: SyncScopeId,
    ) -> Result<bool, StoreError> {
        self.backend
            .device_rebootstrap_pending(tenant, device, scope)
            .await
    }
    async fn minimum_retained_cursor(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
    ) -> Result<Sequence, StoreError> {
        self.backend.minimum_retained_cursor(tenant, scope).await
    }

    async fn read_changes_after(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        sequence: Sequence,
        limit: usize,
        max_payload_bytes: usize,
    ) -> Result<ChangePage, StoreError> {
        self.backend
            .read_changes_after(tenant, scope, sequence, limit, max_payload_bytes)
            .await
    }
}

#[async_trait]
impl<B: PostgresBackend> SnapshotStore for PostgresStore<B> {
    async fn create_snapshot(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
    ) -> Result<SnapshotDescriptor, StoreError> {
        self.backend
            .create_snapshot(tenant, scope, partitions)
            .await
    }

    async fn create_snapshot_in_timeline(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        partitions: &[Partition],
        authority_id: AuthorityId,
        authority_epoch: AuthorityEpoch,
    ) -> Result<SnapshotDescriptor, StoreError> {
        self.backend
            .create_snapshot_in_timeline(tenant, scope, partitions, authority_id, authority_epoch)
            .await
    }

    async fn read_snapshot(
        &self,
        tenant: TenantId,
        snapshot_id: SnapshotId,
        offset: u64,
        max_entities: usize,
        max_payload_bytes: usize,
    ) -> Result<SnapshotPage, StoreError> {
        self.backend
            .read_snapshot(tenant, snapshot_id, offset, max_entities, max_payload_bytes)
            .await
    }
}

#[async_trait]
impl<B: PostgresBackend> JournalCompactor for PostgresStore<B> {
    async fn compact_journal(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        through: Sequence,
    ) -> Result<u64, StoreError> {
        self.backend.compact_journal(tenant, scope, through).await
    }
}

#[async_trait]
impl<B: PostgresBackend> AuditLog for PostgresStore<B> {
    async fn read_audit_after(
        &self,
        tenant: TenantId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError> {
        self.backend.read_audit_after(tenant, offset, limit).await
    }
}

#[async_trait]
impl<B: PostgresBackend> CorrelationLog for PostgresStore<B> {
    async fn read_correlation(
        &self,
        tenant: TenantId,
        correlation_id: CorrelationId,
        offset: AuditOffset,
        limit: usize,
    ) -> Result<AuditPage, StoreError> {
        self.backend
            .read_correlation(tenant, correlation_id, offset, limit)
            .await
    }
}

#[async_trait]
impl<B: PostgresBackend> AuthoritativeIntegritySource for PostgresStore<B> {
    async fn capture_authoritative_integrity(
        &self,
        tenant: TenantId,
        scope: SyncScopeId,
        boundary: Cursor,
        generation: IntegrityGeneration,
        scheme: PartitionScheme,
        max_entities: usize,
    ) -> Result<IntegritySnapshot, StoreError> {
        self.backend
            .capture_authoritative_integrity(
                tenant,
                scope,
                boundary,
                generation,
                scheme,
                max_entities,
            )
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        NEON_OPERATIONAL_PROFILE, POSTGRES_AUTHORITY_FULL_PROFILE, POSTGRES_MIGRATIONS,
        POSTGRES_STORAGE_ADAPTER_MANIFEST, PgSslMode, PostgresAdapterConfig,
        PostgresNotifyHintBroker, PostgresPoolConfig, adapter_sdk, connect_separate,
        migration_checksum, parse_connect_options, postgres_transaction_retry_reason,
        validate_neon_endpoints, verify_migration_record,
    };
    use aequora_live::{SyncHint, SyncHintReason};
    use aequora_store::{StoreErrorKind, StoreErrorReason};
    use aequora_types::{Sequence, SyncScopeId, TenantId};
    use std::time::Duration;

    #[tokio::test]
    async fn runtime_requires_an_explicit_endpoint_before_pool_creation() {
        for url in [
            "postgres:///implicit",
            "postgresql://user@:5432/implicit",
            "postgres://?host=localhost",
            "postgresql://%2Ftmp/runtime",
        ] {
            let result = super::SqlxPostgresBackend::open_existing_runtime(url, 1).await;
            assert!(matches!(result, Err(error) if error.kind == StoreErrorKind::Permanent));
        }
    }

    #[test]
    fn part_36_manifest_is_structurally_valid_and_explicit() {
        POSTGRES_STORAGE_ADAPTER_MANIFEST
            .validate()
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(
            POSTGRES_STORAGE_ADAPTER_MANIFEST
                .supports_role(adapter_sdk::AdapterRole::AuthoritativeStore)
        );
        assert_ne!(POSTGRES_STORAGE_ADAPTER_MANIFEST.known_limitations.len(), 0);
    }

    #[test]
    fn part_37_profiles_and_default_configuration_are_safe() {
        assert_eq!(POSTGRES_AUTHORITY_FULL_PROFILE, "PostgresAuthorityFull");
        assert_eq!(NEON_OPERATIONAL_PROFILE, "NeonOperationalProfile");
        assert!(PostgresAdapterConfig::default().validate().is_ok());

        let mut invalid = PostgresAdapterConfig::default();
        invalid.pool.max_connections = 0;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn notify_hint_codec_is_small_and_exact() {
        let hint = SyncHint::v1(
            TenantId::new(),
            SyncScopeId::new(),
            Some(Sequence(42)),
            SyncHintReason::NewAuthoritativeChange,
        );
        let encoded = PostgresNotifyHintBroker::encode(hint);
        assert!(encoded.is_ok());
        let encoded = encoded.unwrap_or_default();
        assert!(encoded.len() < 8_000);
        assert_eq!(PostgresNotifyHintBroker::decode(&encoded), Ok(hint));
    }

    #[test]
    fn neon_urls_force_hostname_verified_tls_and_scale_to_zero_pooling() {
        let options = parse_connect_options(
            "postgresql://user:secret@ep-example-pooler.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require",
            true,
        )
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(
            options.get_host(),
            "ep-example-pooler.us-east-2.aws.neon.tech"
        );
        assert!(matches!(options.get_ssl_mode(), PgSslMode::VerifyFull));

        let config = PostgresPoolConfig::neon(5);
        assert_eq!(config.max_connections, 5);
        assert_eq!(config.min_connections, 0);
    }

    #[test]
    fn neon_rejects_mismatched_endpoint_pairs_before_migration() {
        let options =
            |url| parse_connect_options(url, true).unwrap_or_else(|error| panic!("{error}"));
        let direct = options("postgresql://migration@ep-example.us-east-2.aws.neon.tech/neondb");
        let runtime =
            options("postgresql://runtime@ep-example-pooler.us-east-2.aws.neon.tech/neondb");
        assert!(validate_neon_endpoints(&runtime, &direct).is_ok());
        assert!(validate_neon_endpoints(&direct, &direct).is_err());
        assert!(validate_neon_endpoints(&runtime, &runtime).is_err());
        for url in [
            "postgresql://runtime@ep-other-pooler.us-east-2.aws.neon.tech/neondb",
            "postgresql://runtime@ep-example-pooler.us-east-2.aws.neon.tech/otherdb",
        ] {
            assert!(validate_neon_endpoints(&options(url), &direct).is_err());
        }
    }

    #[tokio::test]
    #[ignore = "requires a disposable PostgreSQL database"]
    async fn pooled_authority_timeouts_are_transaction_local() {
        let url = std::env::var("AEQUORA_TEST_POSTGRES_URL")
            .unwrap_or_else(|_| panic!("set AEQUORA_TEST_POSTGRES_URL"));
        let options = parse_connect_options(&url, false).unwrap_or_else(|error| panic!("{error}"));
        let config = PostgresAdapterConfig {
            pool: PostgresPoolConfig::new(1),
            ..PostgresAdapterConfig::default()
        };
        let backend = connect_separate(options.clone(), options, config, true)
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let settings = "SELECT current_setting('statement_timeout'),
                               current_setting('lock_timeout'),
                               current_setting('idle_in_transaction_session_timeout')";
        let before: (String, String, String) = sqlx::query_as(settings)
            .fetch_one(backend.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let mut transaction = backend
            .begin_authority_transaction("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let applied: (i32, i32, i32, String, String) = sqlx::query_as(
            "SELECT (SELECT setting::integer FROM pg_settings WHERE name='statement_timeout'),
                    (SELECT setting::integer FROM pg_settings WHERE name='lock_timeout'),
                    (SELECT setting::integer FROM pg_settings WHERE name='idle_in_transaction_session_timeout'),
                    current_setting('transaction_isolation'), current_setting('transaction_read_only')",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
        let millis = |duration: Duration| i32::try_from(duration.as_millis()).unwrap_or_default();
        assert_eq!(
            applied,
            (
                millis(config.transaction.statement_timeout),
                millis(config.transaction.lock_timeout),
                millis(config.transaction.idle_in_transaction_timeout),
                "repeatable read".into(),
                "on".into(),
            )
        );
        transaction
            .commit()
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        let after = sqlx::query_as(settings)
            .fetch_one(backend.pool())
            .await
            .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(before, after);
    }

    #[test]
    fn migration_records_reject_name_and_checksum_drift_permanently() {
        let migration = POSTGRES_MIGRATIONS[0];
        assert!(
            verify_migration_record(
                migration,
                migration.name,
                &migration_checksum(migration.sql),
            )
            .is_ok()
        );

        let Err(name_error) =
            verify_migration_record(migration, "renamed", &migration_checksum(migration.sql))
        else {
            panic!("renamed migration was accepted");
        };
        assert_eq!(name_error.kind, StoreErrorKind::Permanent);

        let Err(checksum_error) = verify_migration_record(migration, migration.name, &[0; 32])
        else {
            panic!("modified migration was accepted");
        };
        assert_eq!(checksum_error.kind, StoreErrorKind::Permanent);
    }

    #[test]
    fn only_serialization_and_deadlock_sqlstates_request_whole_transaction_retry() {
        assert_eq!(
            postgres_transaction_retry_reason("40001"),
            Some(StoreErrorReason::SerializationFailure)
        );
        assert_eq!(
            postgres_transaction_retry_reason("40P01"),
            Some(StoreErrorReason::Deadlock)
        );
        assert_eq!(postgres_transaction_retry_reason("23505"), None);
        assert_eq!(postgres_transaction_retry_reason("55P03"), None);
    }
}
