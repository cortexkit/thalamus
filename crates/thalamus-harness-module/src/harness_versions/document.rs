use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Deserializer};

use super::{
    compare_versions, safe_version_component,
    sign_ins::{self, PiSignIns, SignIns},
    Harness, Label,
};

const FORMAT: &str = "harness-versions/v1";
pub(super) const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
/// Level 2 added OpenCode's sign-in plugins ([`SignIns`]), level 3 Pi's ([`PiSignIns`]). Level 4
/// adds nothing to read: it marks the builds that can run OpenCode 2.7, so that a listed 2.7
/// doesn't reach older ones, which can't bring a chat into it.
pub const HARNESS_LIST_LEVEL: u64 = 4;

/// How long after a list's end something may still be installed from it. Its files are named by
/// their digests, so an old list can't bring a wrong one, only an old one. It doesn't know what
/// was found to be harmful since, so this can't go on for ever.
const GRACE: SignedDuration = SignedDuration::from_hours(90 * 24);

/// How far a computer's clock may be behind the one of the list's signer.
const CLOCK_TOLERANCE: SignedDuration = SignedDuration::from_hours(24);

/// A structurally valid document. Parsing establishes neither its signature and sequence nor
/// that its time is right; the signed-list reader must check those before using it.
#[derive(Debug, Clone)]
pub struct Document {
    seq: u64,
    issued_at: Timestamp,
    valid_until: Timestamp,
    harnesses: Arc<Harnesses>,
}

impl Document {
    pub fn parse(json: &str) -> Result<Self, String> {
        if !json.trim_start().starts_with('{') {
            return Err("list document must be a JSON object".into());
        }
        let mut reader = serde_json::Deserializer::from_str(json);
        let mut wire: WireDocument = serde_path_to_error::deserialize(&mut reader)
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
        let mut document = Self {
            seq: wire.seq,
            issued_at: wire
                .issued_at
                .parse()
                .map_err(|why| format!("invalid list issued_at: {why}"))?,
            valid_until: wire
                .valid_until
                .parse()
                .map_err(|why| format!("invalid list valid_until: {why}"))?,
            harnesses: Arc::default(),
        };
        for harness in [
            Harness::ClaudeCode,
            Harness::Antigravity,
            Harness::OpenCode,
            Harness::Pi,
        ] {
            if let Some(versions) = wire.harnesses.get_mut(harness) {
                versions.validate(harness)?;
            }
        }
        document.harnesses = Arc::new(wire.harnesses);
        Ok(document)
    }

    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Whether a list that this computer has never accepted may be accepted now.
    pub fn check_current(&self, now: Timestamp) -> Result<(), String> {
        if self.is_ahead(now) {
            return Err("list issued_at is in the future".into());
        }
        if self.ran_out(now) {
            return Err("list valid_until has passed".into());
        }
        Ok(())
    }

    fn is_ahead(&self, now: Timestamp) -> bool {
        self.issued_at.duration_since(now) > CLOCK_TOLERANCE
    }

    pub fn ran_out(&self, now: Timestamp) -> bool {
        now >= self.valid_until
    }

    /// Whether files that this list names may still be fetched. What it says of versions
    /// ([`Self::label`]) goes on counting after that.
    pub fn check_offers(&self, now: Timestamp) -> Result<(), DefaultRefusal> {
        if self.is_ahead(now) {
            Err(DefaultRefusal::ClockWrong(now))
        } else if now.duration_since(self.valid_until) >= GRACE {
            Err(DefaultRefusal::ListExpired(self.valid_until))
        } else {
            Ok(())
        }
    }

    /// Why nothing can be fetched when only this list was offered and its time isn't right.
    pub(super) fn refused_for_its_time(&self, now: Timestamp) -> Option<DefaultRefusal> {
        if self.is_ahead(now) {
            Some(DefaultRefusal::ClockWrong(now))
        } else {
            self.ran_out(now)
                .then_some(DefaultRefusal::ListExpired(self.valid_until))
        }
    }

    /// What the list says of `version`, at any age: a version that was broken stays so.
    pub fn label(&self, harness: Harness, version: &str) -> Label<'_> {
        self.harnesses
            .get(harness)
            .and_then(|versions| versions.find(version))
            .filter(|entry| entry.min_level <= HARNESS_LIST_LEVEL)
            .map_or(Label::NotVerifiedYet, |entry| match entry.label {
                EntryLabel::Verified => Label::Verified,
                EntryLabel::KnownBroken { ref reason } => Label::KnownBroken { reason },
            })
    }

    /// The version an install takes: the named default, or the newest one that this build knows
    /// when the default needs a newer build. For OpenCode always the newest one that this build
    /// can run. Labels do not depend on install eligibility.
    pub fn eligible_default(
        &self,
        harness: Harness,
        platform: &str,
        now: Timestamp,
    ) -> Result<EligibleDefault<'_>, DefaultRefusal> {
        if !harness.managed() {
            return Err(DefaultRefusal::UnsupportedHarness);
        }
        self.check_offers(now)?;
        let versions = self
            .harnesses
            .get(harness)
            .ok_or(DefaultRefusal::NotListed)?;
        let entry = versions
            .find(&versions.default)
            .expect("validated list default");
        if harness == Harness::OpenCode {
            return versions.newest_offered(harness, platform);
        }
        if entry.min_level > HARNESS_LIST_LEVEL {
            let known = versions.newest_offered(harness, platform);
            return known.or(Err(DefaultRefusal::UpdateRequired));
        }
        entry.eligible(harness, platform)
    }

    /// The version that people are told to have: the one an install takes, and for Pi, which
    /// they install themselves, the default.
    pub fn advised(&self, harness: Harness, platform: &str, now: Timestamp) -> Option<&str> {
        if harness != Harness::Pi {
            let default = self.eligible_default(harness, platform, now);
            return default.ok().map(|default| default.version);
        }
        self.check_offers(now).ok()?;
        self.harnesses
            .get(harness)
            .map(|versions| &*versions.default)
    }

    /// The sets of Pi's sign-in plugins.
    pub fn pi_sign_ins(&self, now: Timestamp) -> Result<&PiSignIns, DefaultRefusal> {
        self.check_offers(now)?;
        let pi = self.harnesses.pi.as_ref();
        pi.map(|pi| &pi.pi_sign_ins)
            .ok_or(DefaultRefusal::NotListed)
    }

    /// The sign-in plugins for a person's own OpenCode `version`: those listed with exactly
    /// that version, else those of the newest listed one that this build runs
    /// (`thalamus_harness_opencode::host::runs`).
    pub fn sign_ins_for(
        &self,
        version: &str,
        now: Timestamp,
    ) -> Result<ListedSignIns<'_>, DefaultRefusal> {
        self.check_offers(now)?;
        self.harnesses
            .get(Harness::OpenCode)
            .ok_or(DefaultRefusal::NotListed)?
            .sign_ins_for(version)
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
#[derive(Debug, Default, Deserialize)]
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

    fn get_mut(&mut self, harness: Harness) -> Option<&mut HarnessList> {
        match harness {
            Harness::ClaudeCode => self.claude_code.as_mut(),
            Harness::Antigravity => self.antigravity.as_mut(),
            Harness::OpenCode => self.opencode.as_mut(),
            Harness::Pi => self.pi.as_mut(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct HarnessList {
    default: String,
    versions: Vec<Entry>,
    /// Only `pi` has them here. As the list has them; read by [`Self::validate`].
    #[serde(default, rename = "sign_ins", deserialize_with = "deserialize_any")]
    listed_sign_ins: Option<serde_json::Value>,
    #[serde(skip)]
    pi_sign_ins: PiSignIns,
}

impl HarnessList {
    fn find(&self, version: &str) -> Option<&Entry> {
        self.versions.iter().find(|entry| entry.version == version)
    }

    /// The newest version of `harness` that the list has for a build of this level. A version that
    /// needs a newer CortexKit has a later level, so it doesn't take a working one from this build.
    fn newest_offered(
        &self,
        harness: Harness,
        platform: &str,
    ) -> Result<EligibleDefault<'_>, DefaultRefusal> {
        let opencode = harness == Harness::OpenCode;
        let newer_level = |entry: &Entry| entry.min_level > HARNESS_LIST_LEVEL;
        // OpenCode is installed only together with its sign-in plugins, so an entry without
        // them offers nothing. What an entry of a later level has isn't read.
        let mut offers = self
            .versions
            .iter()
            .filter(|entry| matches!(entry.label, EntryLabel::Verified))
            .filter(|entry| !opencode || entry.sign_ins.is_some() || newer_level(entry))
            .peekable();
        if offers.peek().is_none() {
            return Err(DefaultRefusal::NotListed);
        }
        let mut refusal = DefaultRefusal::UpdateRequired;
        let mut newest: Option<EligibleDefault<'_>> = None;
        for entry in offers.filter(|entry| {
            !newer_level(entry)
                && (!opencode || thalamus_harness_opencode::host::runs(&entry.version))
        }) {
            match entry.eligible(harness, platform) {
                Ok(found) => {
                    if !newest.as_ref().is_some_and(|newest| {
                        compare_versions(found.version, newest.version) != Some(Ordering::Greater)
                    }) {
                        newest = Some(found);
                    }
                }
                Err(why) => refusal = why,
            }
        }
        newest.ok_or(refusal)
    }

    fn sign_ins_for(&self, version: &str) -> Result<ListedSignIns<'_>, DefaultRefusal> {
        let listed = |entry: &'_ Entry| {
            matches!(entry.label, EntryLabel::Verified) && entry.min_level <= HARNESS_LIST_LEVEL
        };
        let mut newest: Option<ListedSignIns<'_>> = None;
        for entry in self.versions.iter().filter(|entry| listed(entry)) {
            let Some(sign_ins) = &entry.sign_ins else {
                continue;
            };
            let found = ListedSignIns {
                version: &entry.version,
                sign_ins,
            };
            if found.version == version {
                return Ok(found);
            }
            if thalamus_harness_opencode::host::runs(found.version)
                && !newest.as_ref().is_some_and(|newest| {
                    compare_versions(found.version, newest.version) != Some(Ordering::Greater)
                })
            {
                newest = Some(found);
            }
        }
        newest.ok_or(DefaultRefusal::NotListed)
    }

    fn validate(&mut self, harness: Harness) -> Result<(), String> {
        let name = harness.as_str();
        // Builds that know no sign-ins here ignore the member, and so does this one for the
        // other harnesses.
        if let Some(listed) = self
            .listed_sign_ins
            .take()
            .filter(|_| harness == Harness::Pi)
        {
            self.pi_sign_ins = PiSignIns::read(listed, HARNESS_LIST_LEVEL)
                .map_err(|why| format!("{name} {why}"))?;
        }
        for entry in &mut self.versions {
            entry
                .read_sign_ins(harness)
                .map_err(|why| format!("{name} version {:?} {why}", entry.version))?;
        }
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
    /// As the list has them. A later level may give them another form, so they are read only
    /// once the entry's level is known.
    #[serde(default, rename = "sign_ins", deserialize_with = "deserialize_any")]
    listed_sign_ins: Option<serde_json::Value>,
    #[serde(skip)]
    sign_ins: Option<SignIns>,
}

impl Entry {
    fn eligible(
        &self,
        harness: Harness,
        platform: &str,
    ) -> Result<EligibleDefault<'_>, DefaultRefusal> {
        let accepted = accepted_artifacts(harness, platform);
        let artifact = self
            .artifacts
            .get(platform)
            .filter(|artifact| accepted.contains(&(&*artifact.kind, &*artifact.entry)))
            .ok_or(DefaultRefusal::UnsupportedPlatform)?;
        Ok(EligibleDefault {
            version: &self.version,
            artifact,
            sign_ins: self.sign_ins.as_ref(),
        })
    }

    fn read_sign_ins(&mut self, harness: Harness) -> Result<(), String> {
        let Some(listed) = self.listed_sign_ins.take() else {
            return Ok(());
        };
        if self.min_level > HARNESS_LIST_LEVEL {
            return Ok(());
        }
        if harness != Harness::OpenCode {
            return Err("names sign_ins, which only opencode has".into());
        }
        if self.min_level < sign_ins::LEVEL {
            return Err(format!(
                "names sign_ins below min_level {}",
                sign_ins::LEVEL
            ));
        }
        self.sign_ins = Some(SignIns::read(listed, &self.version)?);
        Ok(())
    }
}

fn deserialize_any<'de, D: Deserializer<'de>>(
    reader: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    // Null is a wrong value here, not a missing one.
    serde_json::Value::deserialize(reader).map(Some)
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
    download_size(reader).map(Some)
}

pub(super) fn download_size<'de, D: Deserializer<'de>>(reader: D) -> Result<u64, D::Error> {
    let bytes = u64::deserialize(reader)?;
    if (1..=MAX_SAFE_INTEGER).contains(&bytes) {
        Ok(bytes)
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
    /// The plugins installed with the program. Always there for OpenCode, and only there.
    pub sign_ins: Option<&'a SignIns>,
}

impl EligibleDefault<'_> {
    /// The name of the folder an install puts this version in.
    pub fn folder(&self) -> String {
        match self.sign_ins {
            Some(sign_ins) => sign_ins.folder(self.version),
            None => self.version.to_owned(),
        }
    }

    /// Whether this is the installed `version` of the program with other sign-in plugins.
    /// `folder` is the installed version's folder. The list names one set per version, so a
    /// set other than its own is an older one.
    pub fn renews_sign_ins(&self, version: &str, folder: &str) -> bool {
        self.sign_ins.is_some()
            && (version == self.version
                || compare_versions(self.version, version) == Some(Ordering::Equal))
            && folder != self.folder()
    }
}

/// A set of sign-in plugins with the OpenCode version it's listed with.
#[derive(Debug)]
pub struct ListedSignIns<'a> {
    pub version: &'a str,
    pub sign_ins: &'a SignIns,
}

impl ListedSignIns<'_> {
    /// The name of the folder an install puts this set in.
    pub fn folder(&self) -> String {
        self.sign_ins.folder(self.version)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultRefusal {
    UnsupportedHarness,
    NoList,
    /// The list ran out at this time, too long ago to install from it.
    ListExpired(Timestamp),
    /// The list is from the future, going by this computer's clock, which says this.
    ClockWrong(Timestamp),
    ListDamaged,
    NotListed,
    UpdateRequired,
    UnsupportedPlatform,
}

impl DefaultRefusal {
    pub(crate) fn harness_cause(
        self,
        program: crate::causes::Thing,
    ) -> Option<crate::causes::HarnessCause> {
        use crate::causes::{HarnessCause as Cause, Time};
        Some(match self {
            Self::UnsupportedHarness | Self::NotListed => Cause::ProgramNotOffered { program },
            Self::NoList => Cause::VersionListMissing,
            Self::ListExpired(end) => Cause::VersionListOld {
                since: Time(end.as_millisecond().try_into().ok()?),
            },
            Self::ClockWrong(now) => Cause::ClockWrong {
                shown: Time(now.as_millisecond().try_into().ok()?),
            },
            Self::ListDamaged => Cause::VersionListDamaged,
            Self::UpdateRequired => Cause::NewerCortexkitNeeded {
                program: Some(program),
            },
            Self::UnsupportedPlatform => Cause::ProgramNotForSystem { program },
        })
    }

    pub fn code(self) -> &'static str {
        match self {
            Self::UnsupportedHarness => "unsupported_harness",
            Self::NoList => "no_list",
            Self::ListExpired(_) => "list_expired",
            Self::ClockWrong(_) => "clock_wrong",
            Self::ListDamaged => "list_damaged",
            Self::NotListed => "not_listed",
            Self::UpdateRequired => "update_required",
            Self::UnsupportedPlatform => "unsupported_platform",
        }
    }
}

impl fmt::Display for DefaultRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The two sentences about time are shown to people as they are.
        let day = |time: &Timestamp| time.strftime("%-d %B %Y").to_string();
        f.write_str(match self {
            Self::ListExpired(end) => return write!(
                f,
                "CortexKit's list of tested versions ran out on {}, and no newer one could be fetched. If your internet connection works, it isn't your computer's fault: try again later.",
                day(end)
            ),
            Self::ClockWrong(now) => return write!(
                f,
                "This computer's clock seems to be wrong: it says {}.",
                day(now)
            ),
            Self::UnsupportedHarness => "this harness does not support a private install",
            Self::NoList => "no current harness version list",
            Self::ListDamaged => "the harness version list high-water record is damaged",
            Self::NotListed => "the current list does not name this harness",
            Self::UpdateRequired => "the listed version requires a newer build of CortexKit",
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
        (Harness::ClaudeCode, "darwin-arm64" | "darwin-x64" | "linux-x64" | "linux-arm64") => {
            &[("tgz", "package/claude")]
        }
        (Harness::ClaudeCode, "win32-x64" | "win32-arm64") => &[("tgz", "package/claude.exe")],
        (Harness::Antigravity, "darwin-arm64" | "darwin-x64" | "linux-x64" | "linux-arm64") => {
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
        (Harness::OpenCode, "darwin-arm64" | "darwin-x64" | "linux-x64" | "linux-arm64") => {
            &[("tgz", "package/bin/opencode")]
        }
        (Harness::OpenCode, "win32-x64" | "win32-arm64") => &[("tgz", "package/bin/opencode.exe")],
        _ => &[],
    }
}
