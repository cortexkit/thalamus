//! Why a host relaunch failed.
use super::*;

#[derive(Debug)]
pub(super) struct Failure {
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
    pub(super) fn refusal(reply: &Value) -> Self {
        let reason = reply["error"]
            .as_str()
            .or_else(|| reply["ended"].as_str())
            .unwrap_or("resume_unavailable");
        let permanent = matches!(
            reason,
            "plan_stale"
                | "session_closed"
                | "session_gone"
                | "closed"
                | "invalid_inventory"
                | "invalid_open_reply"
                | "host_configuration_invalid"
                | "host_version_unsupported"
                | "host_executable_missing"
                | "host_platform_unsupported"
                | "model_required"
                | "project_root_not_allowed"
                | "project_root_missing"
                | "project_root_not_applied"
                | "project_root_mismatch"
                | "bootstrap_invalid"
                | "bootstrap_unsupported"
                | "unsupported_policy"
                | "resume_unsupported"
                | "pi_session_file_lost"
                | "pi_session_path_taken"
                | "pi_owner_session_taken"
                | "no_adapter"
                | "native_preset_invalid"
                | "native_tool_name_collision"
                | "scope_not_carrier"
        );
        Self {
            reason: reason.into(),
            permanent,
        }
    }
}
