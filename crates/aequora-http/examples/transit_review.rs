//! Separate reviewer process. Inputs come from the operator's trusted registry and the
//! original application evidence. Send stdout to a new private staging file.
use aequora_http::{StaticRequestHeaders, custody::TransitApprover};
use aequora_security::crypto::PublicKeyBytes;
use http::{HeaderMap, HeaderValue};
use reqwest::{Client, Url};
use std::{
    env,
    fs::File,
    io::{Read, Write},
    num::NonZeroU32,
    sync::Arc,
};

type Failure = Box<dyn std::error::Error>;

fn bounded(path: &str, limit: u64) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || u64::try_from(bytes.len())? > limit {
        return Err("invalid input size".into());
    }
    Ok(bytes)
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [role, reviewed_route, issued, until, original, request] = args.as_slice() else {
        return Err(
            "expected ROLE AUTHORITY/ROUTE ISSUED_MS UNTIL_MS REVIEWED_FILE REQUEST".into(),
        );
    };
    let limit = match role.as_str() {
        "attendance-review" => 32_768,
        "task-review" => 1_048_576,
        "collector" => 512,
        "integrity-worker" => 16_384,
        _ => return Err("unknown review role".into()),
    };
    let message = bounded(request, 1024)?;
    let reviewed = bounded(original, limit)?;
    let pin = bounded(&env::var("AEQUORA_APPROVER_KEY_FILE")?, 32)?;
    let token = bounded(&env::var("AEQUORA_TRANSIT_TOKEN_FILE")?, 4096)?;
    let mut headers = HeaderMap::new();
    let token = std::str::from_utf8(&token)
        .map_err(|_| "invalid credential encoding")?
        .trim();
    if token.is_empty() {
        return Err("empty Transit credential".into());
    }
    let mut bearer =
        HeaderValue::from_bytes(token.as_bytes()).map_err(|_| "invalid Transit credential")?;
    bearer.set_sensitive(true);
    headers.insert("x-vault-token", bearer);
    let mut tls = Client::builder().no_proxy();
    if let Some(ca) = env::var_os("AEQUORA_TRANSIT_CA_FILE") {
        let pem = bounded(ca.to_str().ok_or("expected UTF-8 CA path")?, 65_536)?;
        tls = tls
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&pem)?);
    }
    let endpoint = Url::parse(&env::var("AEQUORA_TRANSIT_ORIGIN")?)?;
    let version: NonZeroU32 = env::var("AEQUORA_TRANSIT_VERSION")?.parse()?;
    let provider = TransitApprover::new(
        tls,
        &endpoint,
        Arc::new(StaticRequestHeaders::new(headers)),
        role,
        version,
        PublicKeyBytes(pin.as_slice().try_into()?),
    )?;
    let signature = provider
        .approve(
            &message,
            reviewed_route,
            issued.parse()?,
            until.parse()?,
            *blake3::hash(&reviewed).as_bytes(),
        )
        .await?;
    if let Some(staged) = env::var_os("AEQUORA_REVIEW_OUTPUT") {
        // Never truncate a prior review on retry. The deployment operator
        // verifies and promotes the finished file separately from the signer.
        let mut output = File::create_new(staged)?;
        output.write_all(&signature.0)?;
        output.sync_all()?;
    } else {
        std::io::stdout().lock().write_all(&signature.0)?;
    }
    Ok(())
}
