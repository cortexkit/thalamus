//! Why a session's Claude Code process didn't start.
use super::*;

/// Why a session's process didn't start for a delivery.
#[derive(Debug)]
pub(super) enum StartError {
    /// The Claude Code launched before for the session isn't proven gone yet; nothing was
    /// started, and the delivery is held until it is.
    Held,
    Failed(String),
    Permanent(LaunchPrerequisite, String),
}

/// Admission and a later process start check the same prerequisites. Keep their
/// refusal codes together so a relaunch cannot turn a permanent failure into an outage.
#[derive(Debug, Clone, Copy)]
pub(super) enum LaunchPrerequisite {
    Configuration,
    Version,
    /// No program can run, with the code the runner refuses a new send with.
    Program(&'static str),
}

impl LaunchPrerequisite {
    pub(super) fn code(self) -> &'static str {
        match self {
            Self::Configuration => "host_configuration_invalid",
            Self::Version => "host_version_unsupported",
            Self::Program(code) => code,
        }
    }

    pub(super) fn start_error(self, why: String) -> StartError {
        StartError::Permanent(self, why)
    }

    pub(super) fn refusal(self, why: impl std::fmt::Display) -> Value {
        refusal(self.code(), why)
    }
}

impl From<String> for StartError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<&str> for StartError {
    fn from(error: &str) -> Self {
        Self::Failed(error.to_owned())
    }
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held => f.write_str("the session's earlier Claude Code isn't proven gone yet"),
            Self::Failed(error) => f.write_str(error),
            Self::Permanent(_, error) => f.write_str(error),
        }
    }
}
