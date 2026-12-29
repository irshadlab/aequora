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
    path::{Path, PathBuf},
    sync::Arc,
};

type Failure = Box<dyn std::error::Error>;

fn bounded(path: impl AsRef<Path>, limit: u64) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || u64::try_from(bytes.len())? > limit {
        return Err("invalid input size".into());
    }
    Ok(bytes)
}

struct Review {
    role: String,
    route: String,
    issued: u64,
    until: u64,
    original: PathBuf,
    request: PathBuf,
    pin: PathBuf,
    token: PathBuf,
    ca: Option<PathBuf>,
    endpoint: Url,
    version: NonZeroU32,
    output: Option<PathBuf>,
}

impl Review {
    fn load(args: &[String]) -> Result<Self, Failure> {
        if let Some(dir) = env::var_os("CREDENTIALS_DIRECTORY") {
            let [role] = args else {
                return Err("managed review requires only the role".into());
            };
            let dir = PathBuf::from(dir);
            let state =
                PathBuf::from(env::var_os("STATE_DIRECTORY").ok_or("missing review state")?);
            if !dir.is_absolute() || !state.is_absolute() {
                return Err("absolute manager paths required".into());
            }
            let policy = bounded(dir.join("policy.env"), 4096)?;
            return Self::managed(role, &dir, &state, std::str::from_utf8(&policy)?);
        }
        let [role, route, issued, until, original, request] = args else {
            return Err(
                "expected ROLE AUTHORITY/ROUTE ISSUED_MS UNTIL_MS REVIEWED_FILE REQUEST".into(),
            );
        };
        Ok(Self {
            role: role.clone(),
            route: route.clone(),
            issued: issued.parse()?,
            until: until.parse()?,
            original: original.into(),
            request: request.into(),
            pin: env::var("AEQUORA_APPROVER_KEY_FILE")?.into(),
            token: env::var("AEQUORA_TRANSIT_TOKEN_FILE")?.into(),
            ca: env::var_os("AEQUORA_TRANSIT_CA_FILE").map(PathBuf::from),
            endpoint: Url::parse(&env::var("AEQUORA_TRANSIT_ORIGIN")?)?,
            version: env::var("AEQUORA_TRANSIT_VERSION")?.parse()?,
            output: env::var_os("AEQUORA_REVIEW_OUTPUT").map(PathBuf::from),
        })
    }

    fn managed(role: &str, dir: &Path, state: &Path, policy: &str) -> Result<Self, Failure> {
        let mut fields = std::collections::BTreeMap::new();
        for line in policy
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let (name, value) = line.split_once('=').ok_or("expected policy assignment")?;
            if value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_graphic())
                || fields.insert(name, value).is_some()
            {
                return Err("invalid or duplicate review policy assignment".into());
            }
        }
        let mut take = |name: &str| fields.remove(name).ok_or("missing review policy field");
        let endpoint = Url::parse(take("AEQUORA_TRANSIT_ORIGIN")?)?;
        let version = take("AEQUORA_TRANSIT_VERSION")?.parse()?;
        let route = take("REVIEWED_ROUTE")?.to_owned();
        let issued = take("AEQUORA_APPROVED_FROM_MS")?.parse()?;
        let until = take("AEQUORA_APPROVED_UNTIL_MS")?.parse()?;
        if !fields.is_empty() {
            return Err("unexpected policy field".into());
        }
        Ok(Self {
            role: role.to_owned(),
            route,
            issued,
            until,
            endpoint,
            version,
            original: dir.join("original"),
            request: dir.join("request"),
            pin: dir.join("approver"),
            token: dir.join("token"),
            ca: Some(dir.join("ca")),
            output: Some(state.join("approval.sig")),
        })
    }
}

#[tokio::main]
async fn main() -> Result<(), Failure> {
    let review = Review::load(&env::args().skip(1).collect::<Vec<_>>())?;
    let limit = match review.role.as_str() {
        "attendance-review" => 32_768,
        "task-review" => 1_048_576,
        "collector" => 512,
        "integrity-worker" => 16_384,
        _ => return Err("unknown review role".into()),
    };
    let message = bounded(review.request, 1024)?;
    let reviewed = bounded(review.original, limit)?;
    let pin = bounded(review.pin, 32)?;
    let token = bounded(review.token, 4096)?;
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
    if let Some(ca) = review.ca {
        let pem = bounded(ca, 65_536)?;
        tls = tls
            .tls_built_in_root_certs(false)
            .add_root_certificate(reqwest::Certificate::from_pem(&pem)?);
    }
    let provider = TransitApprover::new(
        tls,
        &review.endpoint,
        Arc::new(StaticRequestHeaders::new(headers)),
        &review.role,
        review.version,
        PublicKeyBytes(pin.as_slice().try_into()?),
    )?;
    if let Some(staged) = &review.output
        && staged.try_exists()?
    {
        return Err("previous review still staged".into());
    }
    let signature = provider
        .approve(
            &message,
            &review.route,
            review.issued,
            review.until,
            *blake3::hash(&reviewed).as_bytes(),
        )
        .await?;
    if let Some(staged) = review.output {
        stage_signature(&staged, signature.0.as_slice().try_into()?)?;
    } else {
        std::io::stdout().lock().write_all(&signature.0)?;
    }
    Ok(())
}

// Only link a complete, flushed decision into the handoff path. An interrupted
// write leaves the pending file for operator inspection. Neither name may replace
// an existing file, including when two reviewers finish concurrently.
fn stage_signature(path: &Path, signature: &[u8; 64]) -> Result<(), Failure> {
    let pending = path.with_extension("sig.pending");
    let mut output = File::create_new(&pending)?;
    output.write_all(signature)?;
    output.sync_all()?;
    drop(output);
    std::fs::hard_link(&pending, path)?;
    std::fs::remove_file(pending)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_or_concurrent_approvals_preserve_the_first_decision() -> Result<(), Failure> {
        let dir = env::temp_dir().join(format!("aequora-review-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let path = dir.join("approval.sig");
        let pending = dir.join("approval.sig.pending");
        std::fs::write(&pending, [7; 5])?;
        assert!(stage_signature(&path, &[2; 64]).is_err());
        assert!(!path.exists());
        std::fs::remove_file(&pending)?;
        stage_signature(&path, &[1; 64])?;
        assert!(!pending.exists());
        assert!(stage_signature(&path, &[2; 64]).is_err());
        assert_eq!(std::fs::read(&path)?, [1; 64]);
        assert_eq!(std::fs::read(&pending)?, [2; 64]);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn managed_policy_cannot_redirect_provider_credentials_or_review_output() -> Result<(), Failure>
    {
        let parse = |policy: &str| {
            Review::managed(
                "task-review",
                Path::new("/run/cred"),
                Path::new("/private"),
                policy,
            )
        };
        let policy = "AEQUORA_TRANSIT_ORIGIN=https://provider.invalid\nAEQUORA_TRANSIT_VERSION=3\nREVIEWED_ROUTE=authority/route\nAEQUORA_APPROVED_FROM_MS=100\nAEQUORA_APPROVED_UNTIL_MS=200\n";
        let review = parse(policy)?;
        assert_eq!(review.pin, Path::new("/run/cred/approver"));
        assert_eq!(review.ca.as_deref(), Some(Path::new("/run/cred/ca")));
        assert_eq!(review.token, Path::new("/run/cred/token"));
        assert_eq!(
            review.output.as_deref(),
            Some(Path::new("/private/approval.sig"))
        );
        for name in [
            "AEQUORA_TRANSIT_TOKEN_FILE",
            "AEQUORA_TRANSIT_CA_FILE",
            "AEQUORA_REVIEW_OUTPUT",
            "AEQUORA_APPROVER_KEY_FILE",
            "REVIEWED_ROUTE",
            "LD_PRELOAD",
        ] {
            assert!(parse(&format!("{policy}{name}=/tmp/substitution\n")).is_err());
        }
        assert!(parse(&policy.replace("VERSION=3", "VERSION=0")).is_err());
        Ok(())
    }
}
