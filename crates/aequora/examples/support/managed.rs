//! Treat staged metadata as data. Only the service manager selects credential paths.
use super::{
    Failure,
    registration::{self, Registration},
};
use aequora_types::AuthorityId;
use std::{collections::BTreeMap, env, path::PathBuf};

pub(super) struct Settings {
    directory: PathBuf,
    authority: AuthorityId,
    issued: u64,
    until: u64,
    pub(super) route: Vec<String>,
}

impl Settings {
    pub(super) fn load(fields: &[&str]) -> Result<Option<Self>, Failure> {
        let Some(dir) = env::var_os("CREDENTIALS_DIRECTORY") else {
            return Ok(None);
        };
        let directory = PathBuf::from(dir);
        if !directory.is_absolute() {
            return Err("absolute manager credential directory required".into());
        }
        let bytes = registration::bounded(&directory.join("registration.env"), 4096)?;
        Self::parse(directory, fields, std::str::from_utf8(&bytes)?).map(Some)
    }

    fn parse(directory: PathBuf, fields: &[&str], input: &str) -> Result<Self, Failure> {
        let mut values = BTreeMap::new();
        for line in input
            .lines()
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            let (name, value) = line
                .split_once('=')
                .ok_or("expected registration assignment")?;
            if value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_graphic())
                || values.insert(name, value).is_some()
            {
                return Err("invalid or duplicate registration assignment".into());
            }
        }
        let mut take = |name: &str| values.remove(name).ok_or("missing registration field");
        let authority: AuthorityId = take("AEQUORA_APPROVED_AUTHORITY")?.parse()?;
        let issued = take("AEQUORA_APPROVED_FROM_MS")?.parse()?;
        let until = take("AEQUORA_APPROVED_UNTIL_MS")?.parse()?;
        let mut route = Vec::with_capacity(fields.len());
        for name in fields {
            route.push(take(name)?.to_owned());
        }
        if authority.as_uuid().is_nil() || !values.is_empty() {
            return Err("invalid authority or unexpected registration field".into());
        }
        Ok(Self {
            directory,
            authority,
            issued,
            until,
            route,
        })
    }

    pub(super) fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }
}

pub(super) fn authority(settings: Option<&Settings>) -> Result<AuthorityId, Failure> {
    settings.map_or_else(registration::target_authority, |s| Ok(s.authority))
}

pub(super) fn approval(
    settings: Option<&Settings>,
    role: &str,
    route: &str,
    input: &[u8],
) -> Result<Registration, Failure> {
    match settings {
        Some(s) => Registration::create(
            role,
            &format!("{}/{route}", s.authority),
            input,
            s.issued,
            s.until,
        ),
        None => Registration::for_authority(role, route, input),
    }
}

pub(super) fn authorize(
    settings: Option<&Settings>,
    approval: &Registration,
) -> Result<(), Failure> {
    let Some(settings) = settings else {
        return approval.authorize();
    };
    let pin = registration::bounded(&settings.path("approver.ed25519"), 32)?;
    let signature = registration::bounded(&settings.path("approval.sig"), 64)?;
    approval.verify(&pin, &signature, registration::now_ms()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    const COMMON: &str = "AEQUORA_APPROVED_AUTHORITY=11111111-1111-1111-1111-111111111111\nAEQUORA_APPROVED_FROM_MS=100\nAEQUORA_APPROVED_UNTIL_MS=200\n";

    #[test]
    fn staged_files_cannot_select_trust_or_process_environment() {
        for extra in [
            "AEQUORA_APPROVER_KEY_FILE",
            "AEQUORA_APPROVAL_FILE",
            "AEQUORA_COLLECTOR_GRANT_FILE",
            "CREDENTIALS_DIRECTORY",
            "LD_PRELOAD",
            "PGSERVICE",
            "AEQUORA_APPROVED_FROM_MS",
            "AUTHORITY",
        ] {
            let input = format!("{COMMON}AUTHORITY=a\n{extra}=/tmp/override\n");
            assert!(Settings::parse("/run".into(), &["AUTHORITY"], &input).is_err());
        }
    }

    #[test]
    fn route_has_fixed_order_and_required_role_fields() -> Result<(), Failure> {
        let fields = ["AUTHORITY", "INSTANCE", "EPOCH", "REGION"];
        let input = format!("{COMMON}REGION=4\nEPOCH=3\nAUTHORITY=a\nINSTANCE=b\n");
        let worker = Settings::parse("/run".into(), &fields, &input)?;
        assert_eq!(worker.route, ["a", "b", "3", "4"]);
        assert!(Settings::parse("/run".into(), &["AEQUORA_COLLECTOR_LOOPBACK"], &input).is_err());
        assert!(Settings::parse("/run".into(), &fields, COMMON).is_err());
        let invalid = input.replace("EPOCH=3", "EPOCH=3\0");
        assert!(Settings::parse("/run".into(), &fields, &invalid).is_err());
        Ok(())
    }
}
