//! Why a host relaunch failed, and where the runner's view edits land once crash edits
//! removed parts of a host message.
use super::*;
use crate::bridge::shim::Edit;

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

pub(super) fn hide_dropped(
    crash_edits: &[super::store::transcript::CrashEdit],
    edits: &mut Vec<Edit>,
) {
    if crash_edits.is_empty() {
        return;
    }
    // The runner's edits address the transcript with crash-recovery edits applied (the
    // calls a restart cut off are removed); the OpenCode plugin still addresses parts by
    // their index in OpenCode's own message, removed parts included.
    for edit in edits.iter_mut() {
        let (mid, part) = match edit {
            Edit::Prepend { mid, part, .. }
            | Edit::Append { mid, part, .. }
            | Edit::ReplaceText { mid, part, .. }
            | Edit::RemovePart { mid, part }
            | Edit::ReplacePart { mid, part, .. } => (mid, part),
            _ => continue,
        };
        let mut removed: Vec<_> = crash_edits
            .iter()
            .filter(|edit| edit.mid == *mid && edit.part_key != "*")
            .filter_map(|edit| edit.native_position)
            .collect();
        removed.sort_unstable();
        removed.dedup();
        for removed in removed {
            if removed <= *part {
                *part += 1;
            }
        }
    }
    edits.extend(crash_edits.iter().filter_map(|edit| {
        if edit.part_key == "*" {
            Some(Edit::RemoveMessage {
                mid: edit.mid.clone(),
            })
        } else {
            edit.native_position.map(|part| Edit::RemovePart {
                mid: edit.mid.clone(),
                part,
            })
        }
    }));
}
