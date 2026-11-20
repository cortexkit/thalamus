//! Which host the module runs the kit's sessions on: a shared OpenCode 2 server, the
//! default, or one headless Claude Code or Pi process per session. A run chooses with
//! `KIT_HOST` (`opencode2`, `claude-code` or `pi`); every route the rig opens, and every store
//! row it reads, names that host's harness.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Host {
    OpenCode2,
    ClaudeCode,
    Pi,
}

/// The environment variable that chooses the host.
pub const HOST_ENV: &str = "KIT_HOST";

impl Host {
    /// The host this run chose. An unset or empty `KIT_HOST` is OpenCode 2; any value
    /// other than the harness names stops the run, so a typo never quietly runs the
    /// kit against the other host.
    pub fn selected() -> Self {
        match std::env::var(HOST_ENV).ok().as_deref() {
            None | Some("") | Some("opencode2") => Self::OpenCode2,
            Some("claude-code") => Self::ClaudeCode,
            Some("pi") => Self::Pi,
            Some(other) => panic!("{HOST_ENV}={other:?}: name opencode2, claude-code or pi"),
        }
    }

    /// The harness name the module binds the host's sessions under.
    pub fn harness(self) -> &'static str {
        match self {
            Self::OpenCode2 => "opencode2",
            Self::ClaudeCode => "claude-code",
            Self::Pi => "pi",
        }
    }
}
