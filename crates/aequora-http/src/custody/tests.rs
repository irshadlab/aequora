use super::*;
use crate::{NoRequestHeaders, StaticRequestHeaders};
use ed25519_dalek::{Signer, SigningKey};

type Failure = Box<dyn std::error::Error>;

fn binding(public: [u8; 32]) -> TransitBinding {
    TransitBinding {
        key_id: SigningKeyId::new(),
        purpose: KeyPurpose::AuditCheckpointSigning,
        version: NonZeroU32::MIN,
        public: PublicKeyBytes(public),
    }
}

#[tokio::test]
async fn admission_denies_untrusted_routes_and_unrelated_keys() -> Result<(), Failure> {
    let key = SigningKey::from_bytes(&[7; 32]);
    let policy = binding(key.verifying_key().to_bytes());
    for url in [
        "http://127.0.0.1/",
        "https://a:b@example.org/",
        "https://example.org/path",
        "https://example.org/?q=1",
        "https://example.org/#key",
    ] {
        assert!(
            TransitSigner::new(
                Client::builder(),
                &Url::parse(url)?,
                Arc::new(NoRequestHeaders),
                "scan",
                policy
            )
            .is_err()
        );
    }
    let endpoint = Url::parse("https://example.org/")?;
    for name in ["", "..", "x/y", "%2f"] {
        assert!(
            TransitSigner::new(
                Client::builder(),
                &endpoint,
                Arc::new(NoRequestHeaders),
                name,
                policy
            )
            .is_err()
        );
    }
    for bad in [
        TransitBinding {
            purpose: KeyPurpose::TenantDataEncryption,
            ..policy
        },
        TransitBinding {
            public: PublicKeyBytes([0; 32]),
            ..policy
        },
    ] {
        assert!(
            TransitSigner::new(
                Client::builder(),
                &endpoint,
                Arc::new(NoRequestHeaders),
                "scan",
                bad
            )
            .is_err()
        );
    }
    let signer = TransitSigner::new(
        Client::builder(),
        &endpoint,
        Arc::new(NoRequestHeaders),
        "scan",
        policy,
    )?;
    assert_eq!(signer.public_key(policy.key_id).await?, policy.public);
    assert_eq!(
        signer
            .sign(KeyPurpose::RegistrySigning, policy.key_id, [0; 32])
            .await,
        Err(SigningError::PurposeMismatch)
    );
    assert_eq!(
        signer
            .sign(policy.purpose, SigningKeyId::new(), [0; 32])
            .await,
        Err(SigningError::KeyUnknown)
    );
    assert!(signer.transit.headers().is_err());
    Ok(())
}

#[test]
fn response_requires_exact_version_key_signature_and_digest() -> Result<(), Failure> {
    let key = SigningKey::from_bytes(&[27; 32]);
    let policy = binding(key.verifying_key().to_bytes());
    let signer = TransitSigner::new(
        Client::builder(),
        &Url::parse("https://example.org")?,
        Arc::new(NoRequestHeaders),
        "key",
        policy,
    )?;
    let digest = [8; 32];
    let bytes = key.sign(&digest).to_bytes();
    let reply = |version: u32, signature: &[u8]| {
        format!(
            r#"{{"data":{{"signature":"vault:v{version}:{}"}}}}"#,
            STANDARD.encode(signature)
        )
    };
    let valid = reply(1, &bytes);
    assert_eq!(signer.transit.decode(valid.as_bytes(), &digest)?.0, bytes);
    assert!(signer.transit.decode(valid.as_bytes(), &[9; 32]).is_err());
    for invalid in [
        reply(2, &bytes),
        reply(1, &bytes[..63]),
        reply(1, &[9; 65]),
        reply(1, &[0; 64]),
        format!("{valid}x"),
        reply(
            1,
            &SigningKey::from_bytes(&[13; 32]).sign(&digest).to_bytes(),
        ),
    ] {
        assert!(signer.transit.decode(invalid.as_bytes(), &digest).is_err());
    }
    Ok(())
}

#[test]
fn credentials_are_sensitive_unique_and_cannot_retarget_requests() -> Result<(), Failure> {
    let key = SigningKey::from_bytes(&[5; 32]);
    let pin = binding(key.verifying_key().to_bytes());
    let endpoint = Url::parse("https://example.org")?;
    let signer = |headers| {
        TransitSigner::new(
            Client::builder(),
            &endpoint,
            Arc::new(StaticRequestHeaders::new(headers)),
            "sign",
            pin,
        )
    };
    let mut headers = HeaderMap::new();
    headers.insert("x-vault-token", HeaderValue::from_static("fixture"));
    headers.insert("host", HeaderValue::from_static("other.invalid"));
    let filtered = signer(headers.clone())?.transit.headers()?;
    assert_eq!(filtered.len(), 2);
    assert!(filtered["x-vault-token"].is_sensitive());
    headers.append("x-vault-token", HeaderValue::from_static("second"));
    assert!(signer(headers)?.transit.headers().is_err());
    Ok(())
}

#[tokio::test]
async fn host_approval_rechecks_role_route_time_and_review_before_contact() -> Result<(), Failure> {
    let public = PublicKeyBytes(SigningKey::from_bytes(&[5; 32]).verifying_key().to_bytes());
    let endpoint = Url::parse("https://approval.invalid")?;
    let make = |role| {
        TransitApprover::new(
            Client::builder(),
            &endpoint,
            Arc::new(NoRequestHeaders),
            role,
            NonZeroU32::MIN,
            public,
        )
    };
    let role = make("task-review")?;
    let route = format!(
        "{}/--task-publish-journal/application",
        aequora_types::AuthorityId::new()
    );
    let message = role.expected(&route, 1, 2, &[0x12; 32])?;
    assert!(message.starts_with("aequora-host-v1 task-review "));
    assert!(message.ends_with(&format!(" {}\n", "12".repeat(32))));
    let attendance = make("attendance-review")?;
    let page = format!(
        "{}/--classify-attendance-journal/tenant/scope/0",
        aequora_types::AuthorityId::new()
    );
    let message = attendance.expected(&page, 1, 2, &[3; 32])?;
    assert!(message.starts_with("aequora-host-v1 attendance-review "));
    assert_ne!(role.expected(&page, 1, 2, &[3; 32])?, message);
    assert!(
        attendance
            .approve(message.as_bytes(), &page, 1, 2, [4; 32])
            .await
            .is_err()
    );
    assert!(make("deployment-root").is_err());
    assert!(
        TransitSigner::new(
            Client::builder(),
            &endpoint,
            Arc::new(NoRequestHeaders),
            "host-approval-task-review",
            binding(public.0)
        )
        .is_err()
    );
    for invalid in [
        "",
        "tenant",
        "bad/scope",
        "00000000-0000-0000-0000-000000000000/root",
    ] {
        assert!(role.expected(invalid, 1, 2, &[1; 32]).is_err());
    }
    assert!(role.expected(&route, 1, 86_400_002, &[1; 32]).is_err());
    assert!(role.expected(&route, 1, 2, &[0; 32]).is_err());
    assert!(
        role.approve(message.as_bytes(), &route, 1, 2, [0x12; 32])
            .await
            .is_err()
    );
    assert!(
        make("collector")?
            .approve(message.as_bytes(), &route, 1, 2, [0x12; 32])
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn only_explicit_key_version_refusal_is_classified_as_a_policy_denial() -> Result<(), Failure> {
    let floor = "requested version for signing is less than the minimum encryption key version";
    for detail in [
        floor.to_owned(),
        format!("1 error occurred:\n\t* {floor}\n\n"),
    ] {
        let error = aequora_codec::to_json(&[detail])?;
        let body = format!(r#"{{"errors":{error}}}"#);
        assert_eq!(
            signing_failure(body.as_bytes()),
            SigningError::ProviderDenied
        );
    }
    for body in [
        r#"{"errors":["unavailable"]}"#,
        r#"{"errors":[]}"#,
        r#"{"errors":["busy","denied"]}"#,
        "error",
    ] {
        assert_eq!(
            signing_failure(body.as_bytes()),
            SigningError::ProviderUnavailable
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable provider with version one disabled for new signatures"]
async fn disabled_version_cannot_silently_upgrade() -> Result<(), Failure> {
    let (old, policy) = test_transit(1)?;
    assert_eq!(
        old.sign(policy.purpose, policy.key_id, [0x54; 32]).await,
        Err(SigningError::ProviderDenied),
    );
    let (new, policy) = test_transit(2)?;
    new.sign(policy.purpose, policy.key_id, [0x54; 32]).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "disposable TLS Transit endpoint with a sign-only test token"]
async fn live_transit_signs_exact_version_and_refuses_bad_custody() -> Result<(), Failure> {
    let version = std::env::var("AEQUORA_TEST_TRANSIT_VERSION")?.parse()?;
    let (host, policy) = test_transit(version)?;
    let digest = [0x54; 32];
    let first = host.sign(policy.purpose, policy.key_id, digest).await?;
    assert_eq!(
        first,
        host.sign(policy.purpose, policy.key_id, digest).await?
    );
    let (denied, _) = build_transit(version, Some(b"denied"), None)?;
    assert!(
        denied
            .sign(policy.purpose, policy.key_id, digest)
            .await
            .is_err()
    );
    let pin = SigningKey::from_bytes(&[14; 32]).verifying_key().to_bytes();
    let (foreign, foreign_policy) = build_transit(version, None, Some(pin))?;
    assert_eq!(
        foreign
            .sign(foreign_policy.purpose, foreign_policy.key_id, digest)
            .await,
        Err(SigningError::ProviderDenied)
    );
    Ok(())
}

pub(super) fn test_transit(version: u32) -> Result<(TransitSigner, TransitBinding), Failure> {
    build_transit(version, None, None)
}

fn build_transit(
    version: u32,
    override_token: Option<&[u8]>,
    override_pin: Option<[u8; 32]>,
) -> Result<(TransitSigner, TransitBinding), Failure> {
    let endpoint = Url::parse(&std::env::var("AEQUORA_TEST_TRANSIT_ORIGIN")?)?;
    let ca = std::fs::read(std::env::var("AEQUORA_TEST_TRANSIT_CA")?)?;
    let token = std::fs::read(std::env::var("AEQUORA_TEST_TRANSIT_TOKEN_FILE")?)?;
    let mut public = [0; 32];
    STANDARD.decode_slice(
        std::env::var(format!("AEQUORA_TEST_TRANSIT_PIN_{version}"))?,
        &mut public,
    )?;
    let mut policy = binding(override_pin.unwrap_or(public));
    policy.version = version.try_into()?;
    policy.purpose = KeyPurpose::ServerArtifactSigning;
    let build = |pin, token: &[u8]| -> Result<_, Failure> {
        let mut headers = HeaderMap::new();
        headers.insert("x-vault-token", HeaderValue::from_bytes(token)?);
        Ok(TransitSigner::new(
            Client::builder()
                .no_proxy()
                .add_root_certificate(reqwest::Certificate::from_pem(&ca)?),
            &endpoint,
            Arc::new(StaticRequestHeaders::new(headers)),
            "aequora-scan",
            pin,
        )?)
    };
    Ok((build(policy, override_token.unwrap_or(&token))?, policy))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "bounded 6,000-signature qualification against a disposable TLS Transit service"]
async fn six_clients_complete_a_bounded_provider_run() -> Result<(), Failure> {
    let binding_version = std::env::var("AEQUORA_TEST_TRANSIT_VERSION")?.parse()?;
    let (provider, policy) = test_transit(binding_version)?;
    let provider = Arc::new(provider);
    let started = std::time::Instant::now();
    let mut workers = tokio::task::JoinSet::new();
    for client in 0_u8..6 {
        let remote = provider.clone();
        workers.spawn(async move {
            let mut timings = Vec::with_capacity(1000);
            for index in 0_u32..1000 {
                let payload = aequora_security::crypto::domain_digest(
                    "AEQUORA:LOOPBACK-TRANSIT-PROBE:v1",
                    &[&[client][..], &index.to_be_bytes()].concat(),
                );
                let before = std::time::Instant::now();
                remote.sign(policy.purpose, policy.key_id, payload).await?;
                timings.push(before.elapsed().as_micros());
            }
            Ok::<_, SigningError>(timings)
        });
    }
    let mut samples = Vec::with_capacity(6000);
    while let Some(result) = workers.join_next().await {
        samples.extend(result??);
    }
    let elapsed = started.elapsed();
    samples.sort_unstable();
    assert_eq!(samples.len(), 6000);
    println!(
        "local Transit signatures={} elapsed_ms={} p50_us={} p95_us={} p99_us={}",
        samples.len(),
        elapsed.as_millis(),
        samples[2999],
        samples[5699],
        samples[5939]
    );
    Ok(())
}
