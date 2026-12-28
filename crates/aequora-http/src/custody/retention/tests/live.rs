//! Explicit loopback-only integration with a temporary HTTPS evidence ledger.
use super::*;
use crate::custody::tests::test_transit;
use aequora_authority::governance::IncidentOtherCopiesVerifier;
use std::collections::BTreeSet;
use std::path::Path;

#[tokio::test]
#[ignore = "requires a disposable TLS Transit service and two dedicated local HTTPS receipt directories"]
async fn two_independent_signed_receipts_gate_external_copy_acceptance() -> Result<(), Failure> {
    let plan = dispatch();
    let mut pins = Vec::new();
    let mut required = BTreeSet::new();
    let mut paths = Vec::new();
    for (n, role) in [(1, "ARCHIVE"), (2, "REPLICA")] {
        let (transit, policy) = test_transit(n)?;
        let surface = StorageSurfaceId::new(u16::try_from(n)?)?;
        let statement =
            SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &transit, policy.key_id)
                .await?;
        let base = std::env::var(format!("AEQUORA_TEST_{role}_LEDGER"))?;
        let ca = std::fs::read(std::env::var("AEQUORA_TEST_LEDGER_CA")?)?;
        let host = Url::parse(&base)?;
        if host.host_str() != Some("127.0.0.1") {
            return Err("loopback test origin required".into());
        }
        let verifier = SignedRetentionSurface::new(
            Client::builder()
                .no_proxy()
                .add_root_certificate(reqwest::Certificate::from_pem(&ca)?),
            &host,
            Arc::new(NoRequestHeaders),
            surface,
            policy.key_id,
            policy.public,
        )?;
        let mut digest = String::new();
        for byte in plan.digest()? {
            use std::fmt::Write as _;
            write!(&mut digest, "{byte:02x}")?;
        }
        let dir = std::env::var(format!("AEQUORA_TEST_{role}_DIRECTORY"))?;
        let root = Path::new(&dir)
            .join("v1/retention/incident")
            .join(n.to_string());
        let file = root.join(digest);
        let published = verifier.publish_once(&plan, &statement).await?;
        let first = std::fs::read(&file)?;
        let replay =
            SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &transit, policy.key_id)
                .await?;
        assert_eq!(published, verifier.publish_once(&plan, &replay).await?);
        assert_eq!(std::fs::read(&file)?, first);
        // Another valid signature with a conflicting physical deletion
        // digest must not displace or reinterpret the durable winner.
        let mut conflicting = statement.clone();
        conflicting.removal.evidence.verification_digest[0] ^= 1;
        conflicting.signature = transit
            .sign(policy.purpose, policy.key_id, conflicting.digest()?)
            .await?;
        assert!(verifier.publish_once(&plan, &conflicting).await.is_err());
        assert_eq!(std::fs::read(&file)?, first);
        let mut substitution = statement;
        substitution.removal.evidence.verification_digest[1] ^= 1;
        assert!(verifier.publish_once(&plan, &substitution).await.is_err());
        paths.push(file);
        pins.push(verifier);
        required.insert(surface);
    }
    let inventory = signed_inventory(&required, pins)?;
    let first = inventory.verify_removed(&plan).await?;
    first.verify_against(&plan)?;
    assert_eq!(first, inventory.verify_removed(&plan).await?);
    let mut replaced = plan.clone();
    replaced.lease.fencing_token = FencingToken::new(3)?;
    assert!(inventory.verify_removed(&replaced).await.is_err());
    std::fs::copy(&paths[0], &paths[1])?;
    assert!(inventory.verify_removed(&plan).await.is_err());
    std::fs::write(&paths[1], vec![1; 16_385])?;
    assert!(inventory.verify_removed(&plan).await.is_err());
    std::fs::remove_file(&paths[1])?;
    assert!(inventory.verify_removed(&plan).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires an isolated TLS signing fixture with two enabled versions and a create-only archive"]
async fn retired_writer_reconciles_an_immutable_receipt_without_creating_another()
-> Result<(), Failure> {
    let plan = dispatch();
    let (previous, old) = test_transit(1)?;
    let (active, new) = test_transit(2)?;
    let surface = StorageSurfaceId::new(1)?;
    let host = Url::parse(&std::env::var("AEQUORA_TEST_ARCHIVE_LEDGER")?)?;
    if host.host_str() != Some("127.0.0.1") {
        return Err("loopback only".into());
    }
    let ca = std::fs::read(std::env::var("AEQUORA_TEST_LEDGER_CA")?)?;
    let build = |id, pin| -> Result<_, Failure> {
        Ok(SignedRetentionSurface::new(
            Client::builder()
                .no_proxy()
                .add_root_certificate(reqwest::Certificate::from_pem(&ca)?),
            &host,
            Arc::new(NoRequestHeaders),
            surface,
            id,
            pin,
        )?)
    };
    let receipt =
        SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &previous, old.key_id).await?;
    let cutover = receipt.observed_at_unix_ms + 1;
    let rotated = build(new.key_id, new.public)?.with_previous_witness(
        old.key_id,
        old.public,
        cutover,
        cutover + 60_000,
    )?;
    // No receipt has been stored. A stale issuer must never create it.
    assert!(rotated.publish_once(&plan, &receipt).await.is_err());
    let stored = build(old.key_id, old.public)?
        .publish_once(&plan, &receipt)
        .await?;
    assert_eq!(rotated.publish_once(&plan, &receipt).await?, stored);
    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    let fresh =
        SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &active, new.key_id).await?;
    assert_eq!(rotated.publish_once(&plan, &fresh).await?, stored);
    assert!(
        build(new.key_id, new.public)?
            .verify_surface_removed(&plan, surface)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires separate read-only and create-only credentials on a disposable HTTPS receipt endpoint"]
async fn receipt_writer_is_never_used_for_authority_readback() -> Result<(), Failure> {
    use crate::StaticRequestHeaders;
    use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
    let root = Url::parse(&std::env::var("AEQUORA_TEST_SPLIT_LEDGER")?)?;
    if root.host_str() != Some("127.0.0.1") {
        return Err("loopback only".into());
    }
    let ca = std::fs::read(std::env::var("AEQUORA_TEST_LEDGER_CA")?)?;
    let credentials = |role: &str| -> Result<_, Failure> {
        let token = std::fs::read(std::env::var(format!("AEQUORA_TEST_LEDGER_{role}_FILE"))?)?;
        if token.is_empty() || token.len() > 4096 {
            return Err("expected a bounded bearer".into());
        }
        let mut headers = HeaderMap::new();
        let mut auth = HeaderValue::from_str(&format!("Bearer {}", std::str::from_utf8(&token)?))?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);
        Ok(Arc::new(StaticRequestHeaders::new(headers)))
    };
    let (transit, policy) = test_transit(2)?;
    let surface = StorageSurfaceId::new(1)?;
    let plan = dispatch();
    let receipt =
        SignedSurfaceReceipt::observe(&Ledger(0), &plan, surface, &transit, policy.key_id).await?;
    let reader = credentials("READER")?;
    let writer = credentials("WRITER")?;
    let bind = |headers| {
        SignedRetentionSurface::new(
            Client::builder()
                .no_proxy()
                .tls_built_in_root_certs(false)
                .add_root_certificate(reqwest::Certificate::from_pem(&ca).map_err(|_| DENIED)?),
            &root,
            headers,
            surface,
            policy.key_id,
            policy.public,
        )
    };
    let provider = bind(reader)?;
    assert!(provider.publish_once(&plan, &receipt).await.is_err());
    let evidence = provider
        .publish_with_writer(&plan, &receipt, writer.as_ref())
        .await?;
    assert_eq!(
        provider
            .publish_with_writer(&plan, &receipt, writer.as_ref())
            .await?,
        evidence
    );
    assert_eq!(
        provider.verify_surface_removed(&plan, surface).await?,
        evidence
    );
    assert!(
        bind(writer)?
            .verify_surface_removed(&plan, surface)
            .await
            .is_err()
    );
    Ok(())
}
