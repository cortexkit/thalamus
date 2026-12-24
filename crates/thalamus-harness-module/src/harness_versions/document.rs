use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use jiff::Timestamp;
use serde::{Deserialize, Deserializer};

use super::{compare_versions, safe_version_component, Harness, Label};

const FORMAT: &str = "harness-versions/v1";
pub(super) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
pub const HARNESS_LIST_LEVEL: u64 = 1;

/// A structurally valid document. Parsing does not establish signature authorization or
/// sequence eligibility; the signed-list reader must check those before using it.
#[derive(Debug, Clone)]
pub struct Document {
    seq: u64,
    issued_at: Timestamp,
    valid_until: Timestamp,
    harnesses: Arc<Harnesses>,
}

impl Document {
    pub fn parse(json: &str, now: Timestamp) -> Result<Self, String> {
        if !json.trim_start().starts_with('{') {
            return Err("list document must be a JSON object".into());
        }
        let mut reader = serde_json::Deserializer::from_str(json);
        let wire: WireDocument = serde_path_to_error::deserialize(&mut reader)
            .map_err(|why| format!("invalid list document: {why}"))?;
        reader
            .end()
            .map_err(|why| format!("invalid list document: {why}"))?;
        if wire.format != FORMAT {
            return Err(format!("list format must be {FORMAT}"));
        }
        if !(1..=MAX_SAFE_INTEGER).contains(&wire.seq) {
            return Err("list seq must be a positive safe integer".into());
        }
        let document = Self {
            seq: wire.seq,
            issued_at: wire
                .issued_at
                .parse()
                .map_err(|why| format!("invalid list issued_at: {why}"))?,
            valid_until: wire
                .valid_until
                .parse()
                .map_err(|why| format!("invalid list valid_until: {why}"))?,
            harnesses: Arc::new(wire.harnesses),
        };
        document.check_current(now)?;
        for harness in [
            Harness::ClaudeCode,
            Harness::Antigravity,
            Harness::OpenCode,
            Harness::Pi,
        ] {
            if let Some(versions) = document.harnesses.get(harness) {
                versions.validate(harness)?;
            }
        }
        Ok(document)
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Recheck the time window before using an already parsed document.
    pub fn check_current(&self, now: Timestamp) -> Result<(), String> {
        if now < self.issued_at {
            return Err("list issued_at is in the future".into());
        }
        if now >= self.valid_until {
            return Err("list valid_until has passed".into());
        }
        Ok(())
    }

    pub fn label(&self, harness: Harness, version: &str, now: Timestamp) -> Label<'_> {
        if self.check_current(now).is_err() {
            return Label::NotVerifiedYet;
        }
        self.harnesses
            .get(harness)
            .and_then(|versions| versions.find(version))
            .filter(|entry| entry.min_level <= HARNESS_LIST_LEVEL)
            .map_or(Label::NotVerifiedYet, |entry| match entry.label {
                EntryLabel::Verified => Label::Verified,
                EntryLabel::KnownBroken { ref reason } => Label::KnownBroken { reason },
            })
    }

    /// Pick only the named default. Labels do not depend on install eligibility.
    pub fn eligible_default(
        &self,
        harness: Harness,
        platform: &str,
        now: Timestamp,
    ) -> Result<EligibleDefault<'_>, DefaultRefusal> {
        if !harness.managed() {
            return Err(DefaultRefusal::UnsupportedHarness);
        }
        self.check_current(now)
            .map_err(|_| DefaultRefusal::NoList)?;
        let versions = self
            .harnesses
            .get(harness)
            .ok_or(DefaultRefusal::NotListed)?;
        let entry = versions
            .find(&versions.default)
            .expect("validated list default");
        if entry.min_level > HARNESS_LIST_LEVEL {
            return Err(DefaultRefusal::UpdateRequired);
        }
        let accepted = accepted_artifacts(harness, platform);
        let artifact = entry
            .artifacts
            .get(platform)
            .filter(|artifact| accepted.contains(&(&*artifact.kind, &*artifact.entry)))
            .ok_or(DefaultRefusal::UnsupportedPlatform)?;
        Ok(EligibleDefault {
            version: &entry.version,
            artifact,
        })
    }

    pub fn update_available(
        &self,
        harness: Harness,
        platform: &str,
        probed: Option<&str>,
        now: Timestamp,
    ) -> Option<bool> {
        let probed = probed?;
        let default = self.eligible_default(harness, platform, now).ok()?;
        Some(compare_versions(default.version, probed) == Some(Ordering::Greater))
    }
}

#[derive(Debug, Deserialize)]
struct WireDocument {
    format: String,
    seq: u64,
    issued_at: String,
    valid_until: String,
    harnesses: Harnesses,
}

// Name only the harnesses we read, so unknown harness bodies need not follow our schema.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Harnesses {
    #[serde(default, deserialize_with = "deserialize_listed")]
    claude_code: Option<HarnessList>,
    #[serde(default, deserialize_with = "deserialize_listed")]
    antigravity: Option<HarnessList>,
    #[serde(default, deserialize_with = "deserialize_listed")]
    opencode: Option<HarnessList>,
    #[serde(default, deserialize_with = "deserialize_listed")]
    pi: Option<HarnessList>,
}

fn deserialize_listed<'de, D: Deserializer<'de>>(
    reader: D,
) -> Result<Option<HarnessList>, D::Error> {
    // A missing harness is allowed, but a named harness must be an object, not null.
    HarnessList::deserialize(reader).map(Some)
}

impl Harnesses {
    fn get(&self, harness: Harness) -> Option<&HarnessList> {
        match harness {
            Harness::ClaudeCode => self.claude_code.as_ref(),
            Harness::Antigravity => self.antigravity.as_ref(),
            Harness::OpenCode => self.opencode.as_ref(),
            Harness::Pi => self.pi.as_ref(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct HarnessList {
    default: String,
    versions: Vec<Entry>,
}

impl HarnessList {
    fn find(&self, version: &str) -> Option<&Entry> {
        self.versions.iter().find(|entry| entry.version == version)
    }

    fn validate(&self, harness: Harness) -> Result<(), String> {
        let name = harness.as_str();
        let mut exact = HashSet::new();
        let mut folded = HashSet::new();
        for entry in &self.versions {
            let version = entry.version.as_str();
            if !exact.insert(version) {
                return Err(format!("{name} has duplicate version {version:?}"));
            }
            if harness.managed() {
                if !safe_version_component(version) {
                    return Err(format!("{name} has unsafe version {version:?}"));
                }
                if !folded.insert(version.to_ascii_lowercase()) {
                    return Err(format!("{name} version {version:?} collides ignoring case"));
                }
            }
            if !(1..=MAX_SAFE_INTEGER).contains(&entry.min_level) {
                return Err(format!(
                    "{name} version {version:?} min_level must be a positive safe integer"
                ));
            }
            if matches!(&entry.label, EntryLabel::KnownBroken { reason } if reason.trim().is_empty())
            {
                return Err(format!(
                    "{name} known_broken version {version:?} lacks a reason"
                ));
            }
        }
        if !self
            .find(&self.default)
            .is_some_and(|entry| matches!(entry.label, EntryLabel::Verified))
        {
            return Err(format!(
                "{name} default {:?} must name a verified entry",
                self.default
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
struct Entry {
    version: String,
    #[serde(flatten)]
    label: EntryLabel,
    #[serde(default = "first_level")]
    min_level: u64,
    #[serde(default)]
    artifacts: HashMap<String, Artifact>,
}

fn first_level() -> u64 {
    1
}

#[derive(Debug, Deserialize)]
#[serde(tag = "label", rename_all = "snake_case")]
enum EntryLabel {
    Verified,
    KnownBroken { reason: String },
}

#[derive(Debug, Deserialize)]
pub struct Artifact {
    pub url: String,
    pub kind: String,
    pub sha256: String,
    pub entry: String,
    /// The size of the download, in bytes. Lists published before it existed omit it.
    #[serde(default, deserialize_with = "deserialize_bytes")]
    pub bytes: Option<u64>,
}

fn deserialize_bytes<'de, D: Deserializer<'de>>(reader: D) -> Result<Option<u64>, D::Error> {
    let bytes = u64::deserialize(reader)?;
    if (1..=MAX_SAFE_INTEGER).contains(&bytes) {
        Ok(Some(bytes))
    } else {
        Err(serde::de::Error::custom(
            "artifact bytes must be a positive safe integer",
        ))
    }
}

#[derive(Debug)]
pub struct EligibleDefault<'a> {
    pub version: &'a str,
    pub artifact: &'a Artifact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultRefusal {
    UnsupportedHarness,
    NoList,
    ListDamaged,
    NotListed,
    UpdateRequired,
    UnsupportedPlatform,
}

impl DefaultRefusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::UnsupportedHarness => "unsupported_harness",
            Self::NoList => "no_list",
            Self::ListDamaged => "list_damaged",
            Self::NotListed => "not_listed",
            Self::UpdateRequired => "update_required",
            Self::UnsupportedPlatform => "unsupported_platform",
        }
    }
}

impl fmt::Display for DefaultRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::UnsupportedHarness => "this harness does not support a private install",
            Self::NoList => "no current harness version list",
            Self::ListDamaged => "the harness version list high-water record is damaged",
            Self::NotListed => "the current list does not name this harness",
            Self::UpdateRequired => "the default requires a newer harness list level",
            Self::UnsupportedPlatform => "the default has no supported artifact for this platform",
        })
    }
}

impl std::error::Error for DefaultRefusal {}

/// The archives of `harness` for `platform` that this build can install, as the list's `kind` and
/// `entry`.
pub(crate) fn accepted_artifacts(
    harness: Harness,
    platform: &str,
) -> &'static [(&'static str, &'static str)] {
    match (harness, platform) {
        (Harness::ClaudeCode, "darwin-arm64" | "linux-x64" | "linux-arm64") => {
            &[("tgz", "package/claude")]
        }
        (Harness::ClaudeCode, "win32-x64" | "win32-arm64") => &[("tgz", "package/claude.exe")],
        (Harness::Antigravity, "darwin-arm64" | "linux-x64" | "linux-arm64") => {
            &[("tar.gz", "antigravity")]
        }
        // Google's own releases are zips, the ones for the ACP registry bare programs.
        (Harness::Antigravity, "win32-x64") => {
            &[("zip", "antigravity.exe"), ("file", "cli_windows_x64.exe")]
        }
        (Harness::Antigravity, "win32-arm64") => &[
            ("zip", "antigravity.exe"),
            ("file", "cli_windows_arm64.exe"),
        ],
        _ => &[],
    }
}
