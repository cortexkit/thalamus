//! Forks on Pi heads.

/// What a Pi fork's own session id starts with. The session names the fork's model
/// request to the auth plugin and to billing; no Pi or journal ever holds it.
pub(crate) const SESSION_PREFIX: &str = "pi-fork-";

/// Whether `session` is a Pi fork's own session.
pub(crate) fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
}
