//! Detached host authorization for one exact reviewed input and deployment.
use ed25519_dalek::{Signature, VerifyingKey};
use std::{
    env,
    fs::File,
    io::Read,
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::Failure;

pub(super) fn bounded(path: &Path, max: u64) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    File::open(path)?.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.is_empty() || bytes.len() as u64 > max {
        return Err("invalid host credential size".into());
    }
    Ok(bytes)
}

/// Read a service manager credential or an explicitly supplied development URL.
pub(super) fn runtime_url(variable: &str) -> Result<String, Failure> {
    if let Some(dir) = env::var_os("CREDENTIALS_DIRECTORY") {
        let bytes = bounded(&Path::new(&dir).join("runtime-url"), 8192)?;
        let url = std::str::from_utf8(&bytes)
            .map_err(|_| "invalid runtime credential")?
            .trim();
        if url.is_empty() || env::var_os(variable).is_some() {
            return Err("missing or ambiguous runtime credential".into());
        }
        return Ok(url.to_owned());
    }
    Ok(env::var(variable)?)
}

pub(super) fn now_ms() -> Result<u64, Failure> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

pub(super) fn target_authority() -> Result<aequora_types::AuthorityId, Failure> {
    let id: aequora_types::AuthorityId = env::var("AEQUORA_APPROVED_AUTHORITY")?.parse()?;
    if id.as_uuid().is_nil() {
        return Err("nil approval authority".into());
    }
    Ok(id)
}

/// The deployment owns the public-key pin separately from submitted approvals.
/// Each role has its own signature domain, including for identical inputs.
pub(super) struct Registration {
    message: String,
    pub(super) issued: u64,
    pub(super) until: u64,
}

impl Registration {
    pub(super) fn for_authority(role: &str, route: &str, input: &[u8]) -> Result<Self, Failure> {
        let authority = target_authority()?;
        Self::new(role, &format!("{authority}/{route}"), input)
    }

    fn new(role: &str, route: &str, input: &[u8]) -> Result<Self, Failure> {
        let issued = env::var("AEQUORA_APPROVED_FROM_MS")?.parse()?;
        let until = env::var("AEQUORA_APPROVED_UNTIL_MS")?.parse()?;
        Self::create(role, route, input, issued, until)
    }

    pub(super) fn create(
        role: &str,
        route: &str,
        input: &[u8],
        issued: u64,
        until: u64,
    ) -> Result<Self, Failure> {
        if issued == 0
            || issued >= until
            || until - issued > 86_400_000
            || role.is_empty()
            || route.is_empty()
            || input.is_empty()
            || !role
                .bytes()
                .chain(route.bytes())
                .all(|b| b.is_ascii_graphic())
        {
            return Err("invalid approval interval or route".into());
        }
        let digest = blake3::hash(input);
        Ok(Self {
            message: format!("aequora-host-v1 {role} {route} {issued} {until} {digest}\n"),
            issued,
            until,
        })
    }

    pub(super) fn request(&self) {
        print!("{}", self.message);
    }

    pub(super) fn verify(&self, public: &[u8], signature: &[u8], now: u64) -> Result<(), Failure> {
        self.remaining_at(now)?;
        let key = VerifyingKey::from_bytes(public.try_into()?)?;
        key.verify_strict(self.message.as_bytes(), &Signature::from_slice(signature)?)
            .map_err(|_| "host approval signature mismatch")?;
        Ok(())
    }

    pub(super) fn authorize(&self) -> Result<(), Failure> {
        let pin = bounded(Path::new(&env::var("AEQUORA_APPROVER_KEY_FILE")?), 32)?;
        let signature = bounded(Path::new(&env::var("AEQUORA_APPROVAL_FILE")?), 64)?;
        self.verify(&pin, &signature, now_ms()?)
    }

    fn remaining_at(&self, now: u64) -> Result<Duration, Failure> {
        if now < self.issued || now >= self.until {
            return Err("host registration inactive".into());
        }
        Ok(Duration::from_millis(self.until - now))
    }

    // Reserve the full unit startup timeout after staging. The real start still
    // verifies the signature, current time, database and listener independently.
    #[allow(dead_code)] // Batch-only examples do not stage a service restart.
    pub(super) fn check_renewal(&self, role_expiry: u64) -> Result<(), Failure> {
        self.check_renewal_at(role_expiry, now_ms()?)
    }

    fn check_renewal_at(&self, role_expiry: u64, now: u64) -> Result<(), Failure> {
        self.remaining_at(now)?;
        if self.until.min(role_expiry).saturating_sub(now) <= 60_000 {
            return Err("renewal leaves insufficient startup time".into());
        }
        Ok(())
    }

    pub(super) fn remaining(&self) -> Result<Duration, Failure> {
        self.remaining_at(now_ms()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    #[test]
    fn renewal_requires_a_full_startup_window_for_both_grants() -> Result<(), Failure> {
        let approval = Registration::create("collector", "a", b"grant", 100, 61_000)?;
        approval.check_renewal_at(60_101, 100)?;
        assert!(approval.check_renewal_at(60_100, 100).is_err());
        assert!(approval.check_renewal_at(99, 100).is_err());
        assert!(approval.check_renewal_at(u64::MAX, 99).is_err());
        assert!(approval.check_renewal_at(u64::MAX, 1000).is_err());
        assert!(approval.check_renewal_at(u64::MAX, 61_000).is_err());
        Ok(())
    }

    #[test]
    fn registration_is_bound_to_role_route_input_and_interval() -> Result<(), Failure> {
        let key = SigningKey::from_bytes(&[17; 32]);
        let pin = key.verifying_key().to_bytes();
        let grant = Registration::create("worker", "a", b"approved", 100, 200)?;
        let signature = key.sign(grant.message.as_bytes()).to_bytes();
        grant.verify(&pin, &signature, 100)?;
        for invalid in [
            Registration::create("collector", "a", b"approved", 100, 200)?,
            Registration::create("worker", "b", b"approved", 100, 200)?,
            Registration::create("worker", "a", b"changed", 100, 200)?,
            Registration::create("worker", "a", b"approved", 100, 201)?,
        ] {
            assert!(invalid.verify(&pin, &signature, 101).is_err());
        }
        assert!(grant.verify(&pin, &signature, 99).is_err());
        assert!(grant.verify(&pin, &signature, 200).is_err());
        assert!(grant.verify(&pin, &signature[..63], 110).is_err());
        assert!(
            grant
                .verify(
                    &SigningKey::from_bytes(&[18; 32]).verifying_key().to_bytes(),
                    &signature,
                    110
                )
                .is_err()
        );
        assert!(Registration::create("worker", "a", b"x", 10, 86_400_011).is_err());
        assert!(Registration::create("worker", "a\nb", b"x", 10, 11).is_err());
        Ok(())
    }
}
