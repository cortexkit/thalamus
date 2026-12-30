//! Probe syntax, signed version-list state and its refresh, independent of host launch.

mod client;
mod document;
mod envelope;
mod high_water;
mod list;
mod pi;
mod range;
mod sign_ins;
mod trust;
mod version;

pub use client::{ListClient, ListEndpoint};
pub(crate) use document::accepted_artifacts;
pub use document::{
    Artifact, DefaultRefusal, Document, EligibleDefault, ListedSignIns, HARNESS_LIST_LEVEL,
};
pub(crate) use high_water::{read_file, replace_file};
pub use list::{ListError, ListState};
pub use pi::{pi_refusal, OLDEST_PI};
pub use range::{in_range, older_than};
pub use sign_ins::{Package, PiSignIns, SignIn, SignIns};
pub use trust::Trust;
pub use version::{
    compare_versions, parse_claude_code_version_output, parse_opencode_version_output,
    parse_pi_version_output, safe_version_component, valid_version_token, ProbeVersionError,
};

/// A harness understood by this build; Pi has labels but no managed installs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Harness {
    ClaudeCode,
    Antigravity,
    OpenCode,
    Pi,
}

impl Harness {
    /// Own apps need the local plugin directory and a compatible personal-store layout.
    pub(crate) fn personal_version_refusal(self, version: &str) -> Option<&'static str> {
        let (floor, ceiling) = match self {
            Self::OpenCode => ("2.6.7", "3.0.0"),
            Self::Pi => (OLDEST_PI, "2.0.0"),
            _ => return None,
        };
        let number = version.split('+').next()?;
        let release = number.split('-').next()?;
        match compare_versions(release, floor)? {
            std::cmp::Ordering::Less => return Some("too_old"),
            std::cmp::Ordering::Equal if number.contains('-') => return Some("too_old"),
            _ => {}
        }
        compare_versions(release, ceiling)
            .filter(|order| !order.is_lt())
            .map(|_| "too_new")
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Antigravity => "antigravity",
            Self::OpenCode => "opencode",
            Self::Pi => "pi",
        }
    }

    /// The name a person reads.
    pub fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "Claude Code",
            Self::Antigravity => "Antigravity",
            Self::OpenCode => "OpenCode",
            Self::Pi => "Pi",
        }
    }

    /// The vault id prefixes of the sign-ins that need this harness, so an app can tell
    /// which sign-in an install belongs to. Empty when no sign-in needs it.
    pub fn sign_ins(self) -> &'static [&'static str] {
        match self {
            Self::ClaudeCode => &["oauth:anthropic"],
            Self::Antigravity => &["antigravity:google"],
            Self::OpenCode | Self::Pi => &[],
        }
    }

    /// Why this build can't run `version` whatever a list says, as a text for the person: no
    /// list says so of every version ever published.
    pub fn unsupported(self, version: &str) -> Option<String> {
        let oldest = match self {
            Self::ClaudeCode => "2.1.330",
            Self::Antigravity => "1.5.29",
            Self::OpenCode => return thalamus_harness_opencode::host::unsupported(version),
            Self::Pi => return pi_refusal(version),
        };
        (compare_versions(version, oldest) == Some(std::cmp::Ordering::Less))
            .then(|| "It is too old for CortexKit.".into())
    }

    pub(crate) fn unsupported_cause(self, version: &str) -> Option<crate::causes::HarnessCause> {
        use crate::causes::{HarnessCause, Thing};
        let needed = match self {
            Self::ClaudeCode => Some("2.1.330"),
            Self::Antigravity => Some("1.5.29"),
            Self::OpenCode => None,
            Self::Pi if pi::below_floor(version) == Some(true) => Some(pi::OLDEST_PI),
            Self::Pi => return None,
        };
        Some(HarnessCause::ProgramTooOld {
            program: Thing(self.as_str()),
            version: safe_version_component(version).then(|| version.to_owned()),
            needed: needed.map(str::to_owned),
        })
    }

    fn managed(self) -> bool {
        !matches!(self, Self::Pi)
    }
}

/// Compatibility label for an exact, successfully probed version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Label<'a> {
    Verified,
    KnownBroken {
        reason: &'a str,
    },
    #[default]
    NotVerifiedYet,
}

impl Label<'_> {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Verified => "verified",
            Self::KnownBroken { .. } => "known_broken",
            Self::NotVerifiedYet => "not_verified_yet",
        }
    }
}

#[cfg(test)]
pub(crate) mod list_tests;
#[cfg(test)]
mod tests;
