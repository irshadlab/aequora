//! Short-lived single-incident metadata collector. Mount only behind an authenticated
//! private TLS proxy. The grant file is provisioned out of band by the approving host.
#[path = "support/managed.rs"]
mod managed;
#[path = "support/registration.rs"]
mod registration;
#[path = "support/supervision.rs"]
mod supervision;
use aequora_axum::provider_control::{
    ProviderControlAuthorizer, ProviderControlConfig, ProviderControlRequest,
    diagnostic_control_router,
};
use aequora_diagnostics::{
    DiagnosticPolicy, DiagnosticRequest, DiagnosticSectionId, DiagnosticSelector, IncidentId,
    RemoteDiagnosticRequest,
};
use aequora_store_postgres::{SqlxPostgresBackend, diagnostics::PostgresDiagnosticProvider};
use aequora_types::{SyncScopeId, TenantId};
use axum::http::{HeaderMap, header::AUTHORIZATION};
use std::{
    env,
    io::Read,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
type Failure = Box<dyn std::error::Error + Send + Sync>;
struct ApprovedCollection {
    expected: RemoteDiagnosticRequest,
    bearer_digest: blake3::Hash,
    expiry: u64,
}
fn unix_ms() -> Result<u64, Failure> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}
impl ApprovedCollection {
    fn load(line: &str, now: u64) -> Result<Self, Failure> {
        if line.len() > 512 {
            return Err("oversize grant".into());
        }
        let parts: Vec<_> = line.split_ascii_whitespace().collect();
        let [
            "collector-v1",
            tenant,
            scope,
            incident,
            section,
            expiry,
            digest,
        ] = parts.as_slice()
        else {
            return Err("invalid collector grant".into());
        };
        let tenant_id: TenantId = tenant.parse()?;
        let scope: SyncScopeId = scope.parse()?;
        let incident_id: IncidentId = IncidentId::from_uuid(incident.parse()?);
        let section = match *section {
            "integrity" => DiagnosticSectionId::Integrity,
            "scope" => DiagnosticSectionId::Scope,
            "authority" => DiagnosticSectionId::Authority,
            "compatibility" => DiagnosticSectionId::Compatibility,
            _ => return Err("unapproved collector section".into()),
        };
        let expiry: u64 = expiry.parse()?;
        let bearer_digest = blake3::Hash::from_hex(digest)?;
        if tenant_id.as_uuid().is_nil()
            || incident_id.as_uuid().is_nil()
            || scope.as_uuid().is_nil()
            || expiry <= now
            || expiry - now > 900_000
            || bearer_digest.as_bytes() == &[0; 32]
        {
            return Err("invalid scope, expiry or credential digest".into());
        }
        let expected = RemoteDiagnosticRequest {
            request: DiagnosticRequest {
                tenant_id,
                incident_id,
                selectors: vec![DiagnosticSelector::Scope(scope)],
                requested_sections: [section].into(),
                boundary: None,
                policy: DiagnosticPolicy::support_minimal(),
            },
            section,
        };
        expected.verify()?;
        Ok(Self {
            expected,
            bearer_digest,
            expiry,
        })
    }
    fn permits(&self, headers: &HeaderMap, query: &RemoteDiagnosticRequest, now: u64) -> bool {
        let mut credentials = headers.get_all(AUTHORIZATION).iter();
        let Some(token) = credentials
            .next()
            .and_then(|value| value.as_bytes().strip_prefix(b"Bearer "))
        else {
            return false;
        };
        credentials.next().is_none()
            && token.len() == 64
            && token.iter().all(u8::is_ascii_hexdigit)
            && self.expiry > now
            && query == &self.expected
            && blake3::hash(token) == self.bearer_digest
    }
}
#[async_trait::async_trait]
impl ProviderControlAuthorizer for ApprovedCollection {
    async fn authorize(&self, headers: &HeaderMap, request: ProviderControlRequest<'_>) -> bool {
        let ProviderControlRequest::CollectDiagnostic(query) = request else {
            return false;
        };
        unix_ms().is_ok_and(|now| self.permits(headers, query, now))
    }
}
fn build(
    backend: &SqlxPostgresBackend,
    grant: ApprovedCollection,
) -> Result<axum::Router, Failure> {
    let tenant = grant.expected.request.tenant_id;
    let provider = PostgresDiagnosticProvider::new(backend.pool().clone(), tenant, 1)?;
    diagnostic_control_router(
        tenant,
        [grant.expected.section].into(),
        Arc::new(provider),
        Arc::new(grant),
        ProviderControlConfig {
            max_request_bytes: 8192,
            max_response_bytes: 16384,
            max_in_flight: 2,
            body_timeout: Duration::from_secs(3),
        },
        Duration::from_secs(5),
        DiagnosticPolicy::support_minimal(),
    )
    .map_err(|_| "invalid diagnostic registration".into())
}
#[tokio::main]
async fn main() -> Result<(), Failure> {
    let settings = managed::Settings::load(&["AEQUORA_COLLECTOR_LOOPBACK"])?;
    let (addr, grant_path): (SocketAddr, std::path::PathBuf) = match &settings {
        Some(settings) => (settings.route[0].parse()?, settings.path("grant")),
        None => (
            env::var("AEQUORA_COLLECTOR_LOOPBACK")?.parse()?,
            env::var("AEQUORA_COLLECTOR_GRANT_FILE")?.into(),
        ),
    };
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err("explicit loopback listener required".into());
    }
    let mut line = String::new();
    std::fs::File::open(grant_path)?
        .take(513)
        .read_to_string(&mut line)?;
    let grant = ApprovedCollection::load(&line, unix_ms()?)?;
    let approval = managed::approval(
        settings.as_ref(),
        "collector",
        &addr.to_string(),
        line.as_bytes(),
    )?;
    let mode = env::args().skip(1).collect::<Vec<_>>();
    match mode.as_slice() {
        [arg] if arg == "--request" => {
            approval.request();
            return Ok(());
        }
        [arg] if arg == "--check" || arg == "--check-renewal" || arg == "--run" => {}
        [] => {}
        _ => return Err("expected --request, --check-renewal, --check or --run".into()),
    }
    managed::authorize(settings.as_ref(), &approval)?;
    let mut grant = grant;
    grant.expiry = grant.expiry.min(approval.until);
    let backend = SqlxPostgresBackend::open_existing_runtime(
        &registration::runtime_url("AEQUORA_COLLECTOR_RUNTIME_URL")?,
        2,
    )
    .await
    .map_err(|_| "collector runtime database unavailable")?;
    let expected = managed::authority(settings.as_ref())?;
    let authority = backend
        .load_authority_state()
        .await?
        .ok_or("uninitialized review authority")?;
    if authority.authority_id != expected {
        return Err("registration authority mismatch".into());
    }
    if !backend.readiness().await?.is_ready() {
        return Err("collector requires current authority metadata on the writer".into());
    }
    let grant_expiry = grant.expiry;
    let app = build(&backend, grant)?;
    if mode.first().is_some_and(|arg| arg == "--check-renewal") {
        // The serving collector still owns this address during approval rotation.
        approval.check_renewal(grant_expiry)?;
        println!("Replacement collector grant verified. Listener availability checked at startup.");
        return Ok(());
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    approval.remaining()?;
    let remaining = grant_expiry
        .checked_sub(unix_ms()?)
        .filter(|ms| *ms > 0)
        .ok_or("collector approval expired")?;
    if mode.first().is_some_and(|arg| arg == "--check") {
        println!("Collector registration verified.");
        return Ok(());
    }
    #[cfg(unix)]
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let manager = supervision::Supervision::ready()?;
    let terminate = async move {
        #[cfg(unix)]
        term.recv().await;
        #[cfg(not(unix))]
        std::future::pending::<()>().await;
    };
    let (report, status) = tokio::sync::oneshot::channel();
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let reason = manager
                .until_stop(async move {
                    tokio::select! {
                        () = tokio::time::sleep(Duration::from_millis(remaining)) => Ok(()),
                        result = tokio::signal::ctrl_c() => result,
                        () = terminate => Ok(()),
                    }
                })
                .await;
            let _ = report.send(reason);
        })
        .await?;
    status.await??;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    use aequora_diagnostics::{DiagnosticValue, RemoteDiagnosticResponse};
    const TOKEN: &str = "fbd3435bfdaa64022f4fe1f3fcaa8982e00084472660868865b6a99d3eb5db8a";
    fn line(tenant: TenantId, scope: SyncScopeId, now: u64) -> String {
        format!(
            "collector-v1 {tenant} {scope} {} integrity {} {}",
            IncidentId::new().as_uuid(),
            now + 60_000,
            blake3::hash(TOKEN.as_bytes()).to_hex()
        )
    }
    #[test]
    fn expired_duplicate_and_substituted_grants_are_rejected() -> Result<(), Failure> {
        let value = line(TenantId::new(), SyncScopeId::new(), 100);
        for index in 1..=3 {
            let mut fields: Vec<_> = value.split_ascii_whitespace().collect();
            fields[index] = "00000000-0000-0000-0000-000000000000";
            assert!(ApprovedCollection::load(&fields.join(" "), 100).is_err());
        }
        assert!(ApprovedCollection::load(&value, 60_100).is_err());
        assert!(ApprovedCollection::load(&format!("{value} extra"), 100).is_err());
        let grant = ApprovedCollection::load(&value, 100)?;
        let mut headers = HeaderMap::new();
        headers.insert(AUTHORIZATION, format!("Bearer {TOKEN}").parse()?);
        assert!(grant.permits(&headers, &grant.expected, 101));
        assert!(!grant.permits(&headers, &grant.expected, 60_100));
        let mut changed = grant.expected.clone();
        changed.request.incident_id = IncidentId::new();
        assert!(!grant.permits(&headers, &changed, 101));
        changed = grant.expected.clone();
        changed.request.selectors = vec![DiagnosticSelector::Scope(SyncScopeId::new())];
        assert!(!grant.permits(&headers, &changed, 101));
        headers.append(AUTHORIZATION, format!("Bearer {TOKEN}").parse()?);
        assert!(!grant.permits(&headers, &grant.expected, 101));
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires a disposable database and loopback listener"]
    async fn live_external_collector_refuses_wrong_incident_and_marks_partial_coverage()
    -> Result<(), Failure> {
        use aequora_authority::{AuthorityController, AuthorityPromotionPolicy};
        use aequora_store::{CommitOperation, CommitOutcome};
        use aequora_store_postgres::PostgresBackend;
        use aequora_types::{
            ActorId, DeviceId, EntityId, EntityRef, EntityType, EntityVersion, EventId,
            HybridTimestamp, LineageContext, NodeId, OperationId,
        };
        let url = env::var("AEQUORA_TEST_POSTGRES_URL")?;
        let backend = SqlxPostgresBackend::connect(&url, 3).await?;
        let context = backend
            .load_authority_state()
            .await?
            .map(|state| {
                AuthorityController::new(state, AuthorityPromotionPolicy::default())
                    .authorize_write()
            })
            .transpose()?;
        let tenant = TenantId::new();
        let scope = SyncScopeId::new();
        let actor_id = ActorId::new();
        let device_id = DeviceId::new();
        let node = NodeId::new();
        for physical_ms in 1..=129 {
            let payload = b"collector fixture private evidence".to_vec();
            let result = backend
                .commit_operation(CommitOperation {
                    authority: context,
                    operation_id: OperationId::new(),
                    event_id: EventId::new(),
                    operation_lineage: LineageContext::root(),
                    actor_id,
                    device_id,
                    operation_kind: 1,
                    tenant_id: tenant,
                    scope_id: scope,
                    entity: EntityRef {
                        entity_type: EntityType::new(1)?,
                        entity_id: EntityId::new(),
                    },
                    expected_version: None,
                    next_version: EntityVersion::INITIAL,
                    change_kind: aequora_protocol::ChangeKind::Upsert,
                    command_digest: *blake3::hash(&payload).as_bytes(),
                    payload,
                    timestamp: HybridTimestamp {
                        physical_ms,
                        logical: 0,
                        node,
                    },
                })
                .await?;
            assert!(matches!(result, CommitOutcome::Applied(_)));
        }
        let _snapshot = backend.create_snapshot(tenant, scope, &[]).await?;
        let now = unix_ms()?;
        let grant = ApprovedCollection::load(&line(tenant, scope, now), now)?;
        let query = grant.expected.clone();
        let backend = SqlxPostgresBackend::open_existing_runtime(&url, 2).await?;
        let grant_expiry = grant.expiry;
        let app = build(&backend, grant)?;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()?;
        let post = |q: &RemoteDiagnosticRequest| -> Result<_, Failure> {
            Ok(client
                .post(format!("http://{addr}/diagnostics/v1/collect-section"))
                .header("content-type", "application/json")
                .bearer_auth(TOKEN)
                .body(aequora_codec::to_json(q)?))
        };
        let mut other = query.clone();
        other.request.incident_id = IncidentId::new();
        assert_eq!(post(&other)?.send().await?.status(), 403);
        let response = post(&query)?.send().await?.error_for_status()?;
        assert_eq!(response.headers()["cache-control"], "no-store");
        let bytes = response.bytes().await?;
        let _ = tx.send(());
        server.await??;
        let wire = std::str::from_utf8(&bytes)?;
        assert!(!wire.contains("private evidence"));
        let response: RemoteDiagnosticResponse = aequora_codec::from_json(wire)?;
        response.verify_against(&query)?;
        assert_eq!(response.evidence.truncated_records, 1);
        let fields = &response.evidence.records[0].fields;
        for (k, n) in [
            ("journal_inspected", 128),
            ("journal_gaps", 128),
            ("snapshots_inspected", 1),
            ("snapshot_gaps", 1),
            ("missing_roots", 0),
            ("partial_inventory", 1),
        ] {
            assert_eq!(fields[k].value, DiagnosticValue::Number(n));
        }
        Ok(())
    }
}
