//! Why a host relaunch failed.
use super::*;

#[derive(Debug)]
pub struct Failure {
    pub reason: String,
    pub permanent: bool,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}
impl std::error::Error for Failure {}
impl Failure {
    pub(super) fn transient(reason: &str) -> Self {
        Self {
            reason: reason.into(),
            permanent: false,
        }
    }
    pub fn refusal(reply: &Value) -> Self {
        let reason = reply["error"]
            .as_str()
            .or_else(|| reply["ended"].as_str())
            .unwrap_or("resume_unavailable");
        Self {
            reason: reason.into(),
            permanent: Self::is_permanent_reason(reason),
        }
    }

    /// Classify a host refusal's reason, including when read back from a stored failure.
    pub(super) fn is_permanent_reason(reason: &str) -> bool {
        // Every operator fault a host launch can answer is permanent here too, so a code
        // added to that list can't leave a restart retrying a relaunch that can't succeed.
        super::send::OPERATOR_FAULTS.contains(&reason)
            || matches!(
                reason,
                "plan_stale"
                    | "session_closed"
                    | "session_gone"
                    | "closed"
                    | "invalid_inventory"
                    | "invalid_open_reply"
                    | "model_required"
                    | "project_root_not_allowed"
                    | "project_root_missing"
                    | "invalid_working_directory"
                    | "project_root_not_applied"
                    | "project_root_mismatch"
                    | "bootstrap_invalid"
                    | "bootstrap_unsupported"
                    | "unsupported_policy"
                    | "resume_unsupported"
                    // A send that would start a Pi session can be retried once the
                    // deployment hosts Pi sessions, but a restart can't make that happen.
                    | "pi_sessions_not_configured"
                    | "pi_session_file_lost"
                    | "no_adapter"
                    | "native_preset_invalid"
                    | "native_tool_name_collision"
                    | "scope_not_carrier"
            )
    }
}

/// How a run ends whose session's host can't be started again for `reason`, the host's code.
/// People read the message, so a chat's `folder` that isn't there is named: it can lie on a
/// drive that isn't connected.
pub(super) fn relaunch_error(
    reason: &str,
    folder: &str,
) -> cortexkit_role_llm_runner::run::RunError {
    let class = cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
    let error =
        |message: String| cortexkit_role_llm_runner::run::RunError::new(class, message, class);
    match reason {
        "project_root_missing" => error(format!(
            "This chat's folder isn't on this computer: {folder}"
        ))
        .with_cause(reason),
        _ => error(reason.to_owned()),
    }
}
