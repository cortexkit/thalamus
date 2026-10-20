use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use subc_client_rs::{CallError, CallOptions, CloseRouteOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{
    AttemptResult, ClaimedCommand, CommandWakeSink, DeferredCommandStore, KEY_DELIM,
    MAX_WRAPUP_REQUEST_BUDGET_SECS,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

const RECONCILE_INTERVAL: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_DELIVERIES: usize = 4;

pub struct CommandWakeHints {
    sender: mpsc::UnboundedSender<String>,
}

impl CommandWakeSink for CommandWakeHints {
    fn wake(&self, command_id: &str) {
        let _ = self.sender.send(command_id.to_string());
    }
}

#[derive(Debug, Deserialize)]
struct WrapupResponse {
    disposition: String,
    /// Present on terminal dispositions; the recoverable `retryable` shape
    /// carries only `disposition` and `reason`, so this must stay optional.
    #[serde(default, rename = "rounds")]
    _rounds: Option<u64>,
    #[serde(default)]
    reason: Option<String>,
}

/// Start periodic durable reconciliation and return its transport-neutral wake sink.
pub fn spawn_command_worker(
    consumer: Arc<SubcConsumer>,
    module_id: String,
    commands: Arc<DeferredCommandStore>,
) -> Arc<CommandWakeHints> {
    let (sender, mut receiver) = mpsc::unbounded_channel::<String>();
    let wake = Arc::new(CommandWakeHints { sender });
    let keepalive = Arc::clone(&wake);
    tokio::spawn(async move {
        let _keepalive = keepalive;
        let stats = commands.stats();
        let _liveness = stats.reconciler_running();
        let boot_now = now_ms();
        if let Err(error) = commands.promote_waiting_on_boot(boot_now) {
            stats.record_error(format!("boot promotion: {error:?}"), boot_now);
        }

        let mut ticker = tokio::time::interval(RECONCILE_INTERVAL);
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                hint = receiver.recv() => {
                    if hint.is_none() {
                        break;
                    }
                }
                Some(_) = tasks.join_next(), if !tasks.is_empty() => {
                    continue;
                }
            }

            let available = MAX_CONCURRENT_DELIVERIES.saturating_sub(tasks.len());
            if available == 0 {
                continue;
            }
            let scan_now = now_ms();
            match commands.reconcile_due(scan_now, available) {
                Ok(command_ids) => {
                    stats.record_scan(scan_now);
                    for command_id in command_ids {
                        let consumer = Arc::clone(&consumer);
                        let module_id = module_id.clone();
                        let commands = Arc::clone(&commands);
                        tasks.spawn(async move {
                            deliver_one(consumer, module_id, commands, command_id).await;
                        });
                    }
                }
                Err(error) => stats.record_error(format!("reconcile scan: {error:?}"), scan_now),
            }
        }
    });
    wake
}

async fn deliver_one(
    consumer: Arc<SubcConsumer>,
    module_id: String,
    commands: Arc<DeferredCommandStore>,
    command_id: String,
) {
    let claimed = match commands.claim(&command_id, now_ms()) {
        Ok(Some(claimed)) => claimed,
        Ok(None) => return,
        Err(error) => {
            commands
                .stats()
                .record_error(format!("claim {command_id}: {error}"), now_ms());
            return;
        }
    };
    let body = match wrapup_body(&claimed) {
        Ok(body) => body,
        Err(error) => {
            finish_retry(&commands, &claimed, &error);
            return;
        }
    };
    let target = RouteTarget::ToolProvider {
        module_id: module_id.clone(),
    };
    let identity = BindIdentity::new(
        PathBuf::from(&claimed.project_root),
        claimed.harness.clone(),
        claimed.scope_key.clone(),
    );
    let timeout = Duration::from_secs(MAX_WRAPUP_REQUEST_BUDGET_SECS);
    let options = CallOptions {
        timeout,
        ..CallOptions::default()
    };
    let call = consumer.call(target.clone(), identity.clone(), body, options);
    match tokio::time::timeout(timeout, call).await {
        Ok(Ok(bytes)) => apply_response(&commands, &claimed, &bytes),
        Ok(Err(error)) => {
            if should_close_route(&error) {
                let close = consumer.close_route(target, identity, CloseRouteOptions::default());
                let _ = tokio::time::timeout(Duration::from_secs(10), close).await;
            }
            finish_retry(&commands, &claimed, &error.to_string());
        }
        Err(_) => finish_retry(
            &commands,
            &claimed,
            "session.wrapup outcome unknown at timeout",
        ),
    }
}

/// Deferred commands are bound to a parent lineage key, which gains an epoch suffix after
/// `/clear`. Magic Context identifies the wrap-up by the stable Claude Code session instead.
fn wrapup_session_id(scope_key: &str) -> String {
    let native_session = scope_key
        .split_once(KEY_DELIM)
        .map_or(scope_key, |(session, _)| session);
    crate::async_compaction::admission::session_string(native_session, None)
}

fn wrapup_body(claimed: &ClaimedCommand) -> Result<Vec<u8>, String> {
    serde_json::to_vec(&serde_json::json!({
        "method": "session.wrapup",
        "v": 1,
        "session_id": wrapup_session_id(&claimed.scope_key),
        "command_id": claimed.command_id,
        "keep": claimed.keep,
    }))
    .map_err(|error| format!("encode session.wrapup request: {error}"))
}

fn apply_response(commands: &DeferredCommandStore, claimed: &ClaimedCommand, bytes: &[u8]) {
    let response: WrapupResponse = match serde_json::from_slice(bytes) {
        Ok(response) => response,
        Err(error) => {
            finish_retry(
                commands,
                claimed,
                &format!("decode session.wrapup response: {error}"),
            );
            return;
        }
    };
    let reason_text;
    let (result, error) = match response.disposition.as_str() {
        "completed" => (AttemptResult::Completed, None),
        "nothing_to_compact" => (AttemptResult::NothingToCompact, None),
        "already_in_progress" => (AttemptResult::AlreadyInProgress, None),
        "failed" => (
            AttemptResult::Failed,
            Some(failed_message(response.reason.as_deref())),
        ),
        "retryable" => {
            reason_text = format!(
                "magic-context retryable: {}",
                response.reason.as_deref().unwrap_or("no reason given")
            );
            finish_retry(commands, claimed, &reason_text);
            return;
        }
        other => {
            finish_retry(
                commands,
                claimed,
                &format!("unknown wrapup disposition: {other}"),
            );
            return;
        }
    };
    let finished_at = now_ms();
    match commands.finish_attempt(
        &claimed.command_id,
        claimed.attempt_count,
        result,
        finished_at,
        error,
    ) {
        Ok(true) if result == AttemptResult::Failed => commands.stats().record_error(
            error.unwrap_or("magic-context reported failed"),
            finished_at,
        ),
        Ok(_) => {}
        Err(store_error) => commands.stats().record_error(
            format!("finish {}: {store_error:?}", claimed.command_id),
            finished_at,
        ),
    }
}

fn failed_message(reason: Option<&str>) -> &'static str {
    if reason == Some("transform_not_observed") {
        "wrap-up isn't available on this lane yet"
    } else {
        "magic-context reported failed"
    }
}

fn finish_retry(commands: &DeferredCommandStore, claimed: &ClaimedCommand, error: &str) {
    let finished_at = now_ms();
    match commands.finish_attempt(
        &claimed.command_id,
        claimed.attempt_count,
        AttemptResult::Retry,
        finished_at,
        Some(error),
    ) {
        Ok(true) => commands.stats().record_error(error, finished_at),
        Ok(false) => {}
        Err(store_error) => commands.stats().record_error(
            format!("retry {}: {store_error:?}", claimed.command_id),
            finished_at,
        ),
    }
}

fn should_close_route(error: &CallError) -> bool {
    matches!(error, CallError::Module(body) if body.code == "route_unbound")
        || matches!(error, CallError::StaleRouteHandle(_))
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claimed() -> ClaimedCommand {
        ClaimedCommand {
            command_id: "cmd-1".into(),
            attempt_count: 3,
            scope_key: "session-key".into(),
            project_root: "/tmp/project".into(),
            harness: "claude-code".into(),
            keep: 20,
        }
    }

    #[test]
    fn payload_uses_immutable_bound_identity_and_command() {
        let value: serde_json::Value =
            serde_json::from_slice(&wrapup_body(&claimed()).unwrap()).unwrap();
        assert_eq!(value["method"], "session.wrapup");
        assert_eq!(value["session_id"], "session-key");
        assert_eq!(value["command_id"], "cmd-1");
        assert_eq!(value["keep"], 20);
    }

    #[test]
    fn wrapup_after_clear_sends_the_stable_session_id() {
        let mut claimed = claimed();
        claimed.scope_key = format!("session-key{KEY_DELIM}4");
        let value: serde_json::Value =
            serde_json::from_slice(&wrapup_body(&claimed).unwrap()).unwrap();
        assert_eq!(value["session_id"], "session-key");
    }

    #[test]
    fn transform_not_observed_reports_wrapup_as_not_available() {
        assert_eq!(
            failed_message(Some("transform_not_observed")),
            "wrap-up isn't available on this lane yet"
        );
    }

    #[test]
    fn another_wrapup_refusal_still_reports_as_a_failure() {
        assert_eq!(
            failed_message(Some("provider_refused")),
            "magic-context reported failed"
        );
    }

    #[test]
    fn response_requires_machine_disposition() {
        assert!(serde_json::from_slice::<WrapupResponse>(
            br#"{"disposition":"completed","rounds":2}"#
        )
        .is_ok());
        assert!(serde_json::from_slice::<WrapupResponse>(br#"{"summary":"done"}"#).is_err());
    }

    #[test]
    fn retryable_response_decodes_without_rounds_and_keeps_reason() {
        let response: WrapupResponse = serde_json::from_slice(
            br#"{"ok":false,"disposition":"retryable","reason":"snapshot_stale"}"#,
        )
        .unwrap();
        assert_eq!(response.disposition, "retryable");
        assert_eq!(response._rounds, None);
        assert_eq!(response.reason.as_deref(), Some("snapshot_stale"));
    }
}
