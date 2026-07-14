use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use serde::Deserialize;
use subc_client_rs::{CallError, CallOptions, CloseRouteOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{ReduceCall, ReduceQueueError, ReduceSink, ReduceStats};
use tokio::sync::mpsc;

const REDUCE_QUEUE_CAPACITY: usize = 1024;
const MAX_ATTEMPTS: usize = 3;
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
const METHOD: &str = "agent_drops.append";

struct Work {
    conversation_key: String,
    calls: Vec<ReduceCall>,
}

/// Nonblocking response-tee endpoint. A dedicated async worker owns every subc call.
pub struct ReduceEnqueueSink {
    sender: mpsc::Sender<Work>,
}

impl ReduceSink for ReduceEnqueueSink {
    fn try_enqueue(
        &self,
        conversation_key: String,
        calls: Vec<ReduceCall>,
    ) -> Result<(), ReduceQueueError> {
        self.sender
            .try_send(Work {
                conversation_key,
                calls,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ReduceQueueError::Full,
                mpsc::error::TrySendError::Closed(_) => ReduceQueueError::Closed,
            })
    }
}

#[derive(Deserialize)]
struct EnqueueResponse {
    ok: bool,
    #[serde(default)]
    queued: u64,
    #[serde(default)]
    duplicate: bool,
}

/// Start the bounded response-tee worker and return its nonblocking sink.
pub fn spawn_reduce_sink(
    consumer: Arc<SubcConsumer>,
    module_id: String,
    harness: String,
    bind_root: PathBuf,
    stats: Arc<ReduceStats>,
) -> Arc<ReduceEnqueueSink> {
    let (sender, mut receiver) = mpsc::channel::<Work>(REDUCE_QUEUE_CAPACITY);
    tokio::spawn(async move {
        while let Some(work) = receiver.recv().await {
            for call in work.calls {
                match enqueue_one(
                    &consumer,
                    &module_id,
                    &harness,
                    &bind_root,
                    &work.conversation_key,
                    &call.tool_use_id,
                    &call.drop_ranges_raw,
                )
                .await
                {
                    Ok((queued, duplicate)) => stats.record_enqueue_result(queued, duplicate),
                    Err(error) => {
                        stats.record_enqueue_failure(1);
                        eprintln!(
                            "thalamus ctx_reduce enqueue failed (session={}, tool_use_id={}): {error}",
                            work.conversation_key, call.tool_use_id
                        );
                    }
                }
            }
        }
    });
    Arc::new(ReduceEnqueueSink { sender })
}

fn enqueue_request_body(
    conversation_key: &str,
    command_id: &str,
    drop_ranges_raw: &str,
) -> Result<Vec<u8>, String> {
    serde_json::to_vec(&serde_json::json!({
        "method": METHOD,
        "v": 1,
        "session_id": conversation_key,
        "command_id": command_id,
        "drop": drop_ranges_raw,
    }))
    .map_err(|error| format!("encode request: {error}"))
}

async fn enqueue_one(
    consumer: &SubcConsumer,
    module_id: &str,
    harness: &str,
    bind_root: &Path,
    conversation_key: &str,
    command_id: &str,
    drop_ranges_raw: &str,
) -> Result<(u64, bool), String> {
    let target = RouteTarget::ToolProvider {
        module_id: module_id.to_string(),
    };
    let identity = BindIdentity {
        project_root: bind_root.to_path_buf(),
        harness: harness.to_string(),
        session: conversation_key.to_string(),
    };
    let body = enqueue_request_body(conversation_key, command_id, drop_ranges_raw)?;

    for attempt in 0..MAX_ATTEMPTS {
        let options = CallOptions {
            timeout: ATTEMPT_TIMEOUT,
            ..CallOptions::default()
        };
        let call = consumer.call(target.clone(), identity.clone(), body.clone(), options);
        match tokio::time::timeout(ATTEMPT_TIMEOUT, call).await {
            Ok(Ok(bytes)) => {
                let response: EnqueueResponse = serde_json::from_slice(&bytes)
                    .map_err(|error| format!("decode response: {error}"))?;
                if !response.ok {
                    return Err("server returned ok=false".to_string());
                }
                if response.duplicate && response.queued != 0 {
                    return Err("server returned duplicate=true with queued>0".to_string());
                }
                return Ok((response.queued, response.duplicate));
            }
            Ok(Err(error)) if attempt + 1 < MAX_ATTEMPTS && retryable(&error) => {
                if matches!(&error, CallError::Module(body) if body.code == "route_unbound") {
                    let close = consumer.close_route(
                        target.clone(),
                        identity.clone(),
                        CloseRouteOptions::default(),
                    );
                    let _ = tokio::time::timeout(ATTEMPT_TIMEOUT, close).await;
                }
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Ok(Err(error)) => return Err(error.to_string()),
            Err(_) if attempt + 1 < MAX_ATTEMPTS => {
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Err(_) => {
                return Err(format!(
                    "agent_drops.append timed out after {}ms",
                    ATTEMPT_TIMEOUT.as_millis()
                ))
            }
        }
    }
    Err("retry loop exhausted".to_string())
}

fn retryable(error: &CallError) -> bool {
    match error {
        CallError::NotSent(_) | CallError::StaleRouteHandle(_) => true,
        CallError::OutcomeUnknown(_) => true,
        CallError::Module(body) => retryable_module_code(&body.code),
        CallError::SubscriptionBackpressure(_) => false,
    }
}

fn retryable_module_code(code: &str) -> bool {
    matches!(
        code,
        "store_unavailable" | "store_write_failed" | "route_unbound"
    )
}

fn retry_delay(attempt: usize) -> Duration {
    match attempt {
        0 => Duration::from_millis(100),
        _ => Duration::from_millis(250),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_codes_are_narrow_and_explicit() {
        for code in ["store_unavailable", "store_write_failed", "route_unbound"] {
            assert!(retryable_module_code(code), "{code}");
        }
        for code in [
            "bad_request",
            "session_mismatch",
            "non_shadow_op_on_shadow_binding",
            "transform_failed",
        ] {
            assert!(!retryable_module_code(code), "{code}");
        }
    }

    #[test]
    fn response_contract_requires_ok_and_defaults_optional_fields() {
        let response: EnqueueResponse = serde_json::from_slice(br#"{"ok":true}"#).unwrap();
        assert!(response.ok);
        assert_eq!(response.queued, 0);
        assert!(!response.duplicate);
        let duplicate: EnqueueResponse =
            serde_json::from_slice(br#"{"ok":true,"queued":0,"duplicate":true}"#).unwrap();
        assert!(duplicate.duplicate);
        assert!(serde_json::from_slice::<EnqueueResponse>(br#"{"queued":1}"#).is_err());
    }

    #[test]
    fn request_uses_tool_use_id_as_durable_command_id() {
        let body = enqueue_request_body("scope␟7", "toolu_abc", "3-5,9").unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["method"], "agent_drops.append");
        assert_eq!(value["session_id"], "scope␟7");
        assert_eq!(value["command_id"], "toolu_abc");
        assert_eq!(value["drop"], "3-5,9");
    }
}
