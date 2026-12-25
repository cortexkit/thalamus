//! The capability groups about step-transform hooks that each harness declares.
//!
//! The rules behind them hold in the shared send path and tool lane. A harness is listed once
//! its own tests, with the real program, show them: that a word a module took out is in none of
//! the harness's files, say.
use super::host;
use cortexkit_role_llm_runner::capabilities;

/// The groups of a session on `harness`.
pub(super) fn declared(harness: &str) -> &'static [&'static str] {
    match harness {
        host::OPENCODE2 | host::PI | host::CLAUDE_CODE | host::ANTIGRAVITY => &[
            capabilities::HOOK_PLAN_ID,
            capabilities::HOOK_STRUCTURED,
            capabilities::HOOKS_AT_ACCEPTANCE,
            capabilities::PRE_USER_REPLACE,
        ],
        _ => &[],
    }
}
