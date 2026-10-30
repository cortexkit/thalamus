//! Fleet diagnostics contain local reason labels and codes, never request or host output.
use crate::MODULE_ID;
use std::path::PathBuf;

/// Follow the daemon's data home, just as the gateway does. No path is resolved
/// until the CLI has accepted a run command. Each module identity this binary runs
/// as keeps its logs under its own data folder.
fn logs_dir(module_id: &str) -> Option<PathBuf> {
    std::env::var_os("XDG_DATA_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".local/share"))
        })
        .map(|home| home.join("cortexkit").join(module_id).join("logs"))
}

/// Logging failure must not take the harness offline. Stderr is the only
/// remaining diagnostic sink if the fleet writer cannot be installed.
pub fn install() -> Option<cortexkit_log::Handle> {
    install_for(MODULE_ID)
}

/// [`install`] for the module identity this process runs as.
pub fn install_for(module_id: &str) -> Option<cortexkit_log::Handle> {
    let result = logs_dir(module_id)
        .ok_or_else(|| "data_home_unavailable".to_owned())
        .and_then(|dir| {
            cortexkit_log::init(cortexkit_log::Config::in_dir(module_id, dir))
                .map_err(|_| "logger_init_failed".to_owned())
        });
    match result {
        Ok(handle) => Some(handle),
        Err(reason) => {
            // An I/O error may contain a path or a launch secret; report only a local label.
            eprintln!("{module_id} could not install the fleet logger: {reason}");
            None
        }
    }
}

/// Only locally constructed management/bridge responses may enter here. Extract
/// the error tag, not enum contents such as a moving session's holder.
pub(crate) fn refusal(target: &'static str, body: &serde_json::Value) {
    if body["decision"] == "deny" {
        tracing::warn!(target: "admission", component = target, reason = "request_refused", code = body["reason"].as_str().unwrap_or("not_admitted"), "harness admission denied");
        return;
    }
    let Some(error) = body.get("error") else {
        return;
    };
    // UI errors have a separate typed origin; their module code and message are
    // upstream data, not local admission labels.
    if error.get("source").is_some() {
        return;
    }
    let code = error
        .as_str()
        .or_else(|| {
            error
                .as_object()
                .and_then(|object| object.keys().next().map(String::as_str))
        })
        .unwrap_or("request_refused");
    tracing::warn!(target: "admission", component = target, reason = "request_refused", code, "harness request refused");
}

pub(crate) fn transition(component: &'static str, was_ready: bool, ready: bool) {
    if was_ready != ready {
        tracing::info!(target: "health", component, ready, reason = "health_transition", "harness component readiness changed");
    }
}

pub(crate) fn ui_failure(error: &thalamus_harness::mc_ui::UiError) {
    use thalamus_harness::mc_ui::ErrorOrigin;
    let code = match &error.origin {
        ErrorOrigin::Relay { code } => serde_json::to_value(code).expect("relay code serializes"),
        // Module messages, identifiers and free-form codes can contain upstream secrets.
        ErrorOrigin::Module { .. } => serde_json::json!("module_error"),
    };
    tracing::warn!(target: "mc_ui", reason = "ui_relay_refused", code = code.as_str(), "UI relay request refused");
}
