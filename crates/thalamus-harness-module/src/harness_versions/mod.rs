//! Probe syntax, signed version-list state and its refresh, independent of host launch.

mod client;
mod document;
mod envelope;
mod high_water;
mod list;
mod sign_ins;
mod trust;
mod version;

pub use client::{ListClient, ListEndpoint};
pub(crate) use document::accepted_artifacts;
pub use document::{Artifact, DefaultRefusal, Document, EligibleDefault, HARNESS_LIST_LEVEL};
pub use list::{ListError, ListState};
pub use sign_ins::{Package, SignIn, SignIns};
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
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Antigravity => "antigravity",
            Self::OpenCode => "opencode",
            Self::Pi => "pi",
        }
    }

    /// The vault id prefixes of the sign-ins that need this harness, so an app can tell
    /// which sign-in an install belongs to. Empty when no sign-in needs it.
    pub fn sign_ins(self) -> &'static [&'static str] {
        match self {
            Self::ClaudeCode => &["oauth:anthropic"],
            Self::Antigravity => &["antigravity:google"],
            Self::OpenCode => &["apikey:opencode-zen"],
            Self::Pi => &[],
        }
    }

    /// Whether `version` is older than any this build was made to work with. No list is needed
    /// to know that, and no list says so of every version ever published.
    pub fn too_old(self, version: &str) -> bool {
        let oldest = match self {
            Self::ClaudeCode => "2.1.330",
            Self::Antigravity => "1.5.29",
            // Not looked for among the programs a person installed: the deployment file names
            // them, or the signed list chose the version.
            Self::OpenCode | Self::Pi => return false,
        };
        compare_versions(version, oldest) == Some(std::cmp::Ordering::Less)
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
