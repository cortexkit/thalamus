//! Engram's `session-door` reached through the subc daemon as this module's attested
//! consumer. Engram admits only daemon-attested module callers. Without a registration
//! channel or fallback launch nonce, calls answer `caller_forbidden` before sending.
use super::door::{DoorError, Transport};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

/// Reply deadline for every door method but `session.cover`.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Reply deadline for `session.cover`. Cover uploads everything admitted before it
/// answers, and a first fill covers up to the first-fill window at once: Engram's direct
/// fold of a 1 GiB window can take several minutes.
pub const COVER_TIMEOUT: Duration = Duration::from_secs(20 * 60);

/// Longest message kept from a failure, so one odd failure can't flood the log.
const TEXT_LIMIT: usize = 512;

pub fn call_timeout(method: &str) -> Duration {
    match method {
        "session.cover" => COVER_TIMEOUT,
        _ => CALL_TIMEOUT,
    }
}

pub struct SubcDoor {
    connection_file: PathBuf,
    attested: bool,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
    unavailable: AtomicBool,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
}

impl SubcDoor {
    pub fn new(connection_file: PathBuf, nonce: Option<&subc_os::LaunchNonce>) -> Self {
        Self::with_upgrade(connection_file, nonce, Default::default())
    }

    pub(crate) fn with_upgrade(
        connection_file: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Self {
        Self {
            connection_file,
            attested: nonce.is_some() || subc_os::registration_channel::supervised(),
            consumer: tokio::sync::Mutex::new(None),
            unavailable: AtomicBool::new(false),
            upgrade,
        }
    }

    #[cfg(test)]
    pub(super) fn attested_for_test(connection_file: PathBuf) -> Self {
        Self {
            attested: true,
            ..Self::new(connection_file, None)
        }
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, CallError> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = slot.as_ref() {
            return Ok(consumer.clone());
        }
        let consumer = Arc::new(
            SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                .await
                .map_err(|error| {
                    crate::runner::daemon_upgrade::transport_unavailable(format!(
                        "daemon connect: {error}"
                    ))
                })?,
        );
        *slot = Some(consumer.clone());
        Ok(consumer)
    }

    fn report(
        &self,
        method: &str,
        params: &Value,
        elapsed: Duration,
        result: &Result<Value, DoorError>,
    ) {
        match result {
            Err(error) if error.code == "unavailable" => {
                if !self.unavailable.swap(true, Ordering::Relaxed) {
                    tracing::info!(target: "agent_streams", reason = %error.message,
                        "session-door unavailable; retrying in the background");
                }
            }
            result => {
                self.unavailable.store(false, Ordering::Relaxed);
                if let Err(error) = result {
                    log_failure(method, params, elapsed, error);
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl Transport for SubcDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        // Never fall back to an unattested consumer: Engram refuses every other caller.
        if !self.attested {
            return Err(DoorError::new(
                "caller_forbidden",
                "no launch nonce: the module can't attest a session-door call",
            ));
        }
        let started = std::time::Instant::now();
        let result = async {
            use crate::runner::daemon_upgrade::Budget;
            let body = serde_json::to_vec(&json!({"method": method, "params": params}))
                .map_err(|error| DoorError::new("unavailable", error.to_string()))?;
            // Door writes identify their position by offset. An answer lost in the
            // upgrade can be replayed; offset reconciliation still verifies the bytes.
            let reply = self
                .upgrade
                .replay(Budget::Attempt(call_timeout(method)), true, |budget| {
                    let body = body.clone();
                    async move {
                        self.consumer()
                            .await?
                            .call(
                                RouteTarget::InternalService {
                                    module_id: "engram".into(),
                                    service_id: "session-door".into(),
                                },
                                BindIdentity::new(crate::MODULE_ID, "agent-streams"),
                                body,
                                CallOptions {
                                    timeout: budget,
                                    ..CallOptions::default()
                                },
                            )
                            .await
                    }
                })
                .await
                .map_err(|error| call_failure(&error))?;
            reply_result(method, &reply)
        }
        .await;
        self.report(method, &params, started.elapsed(), &result);
        result
    }
}

/// A failed subc call as the door's error: Engram's own refusal keeps its code and
/// detail; anything else (the daemon refused the route, the call timed out) is
/// `unavailable`, which retries.
fn call_failure(error: &CallError) -> DoorError {
    if let Some(body) = error.route_open_refusal() {
        return DoorError::new(
            "unavailable",
            truncated(&format!("{}: {}", body.code, body.message)),
        );
    }
    match error {
        CallError::Module(body) => DoorError {
            code: body.code.clone(),
            detail: body.detail.clone(),
            message: truncated(&body.message),
        },
        other => DoorError::new("unavailable", truncated(&other.to_string())),
    }
}

/// The reply's `result`, or its `error` member as a refusal.
fn reply_result(method: &str, reply: &[u8]) -> Result<Value, DoorError> {
    let mut value: Value =
        serde_json::from_slice(reply).map_err(|error| DoorError::malformed(method, error))?;
    if let Some(result) = value.get_mut("result") {
        return Ok(result.take());
    }
    let error = value
        .get("error")
        .filter(|error| error["code"].is_string())
        .ok_or_else(|| DoorError::malformed(method, "neither a result nor an error"))?;
    Err(DoorError {
        code: error["code"].as_str().unwrap_or_default().to_owned(),
        detail: error.get("detail").cloned(),
        message: truncated(error["message"].as_str().unwrap_or_default()),
    })
}

fn truncated(text: &str) -> String {
    text.chars().take(TEXT_LIMIT).collect()
}

/// A warning for a door refusal other than `unavailable`. The request's
/// `bytes` are reduced to a count: payloads never reach the log.
fn log_failure(method: &str, params: &Value, elapsed: Duration, error: &DoorError) {
    let container = params.get("sessionRef").and_then(|value| value.as_str());
    let from_offset = params.get("fromOffset").and_then(|value| value.as_u64());
    let byte_count = params
        .get("bytes")
        .and_then(|value| value.as_str())
        .map(|hex| hex.len() as u64 / 2);
    tracing::warn!(
        target: "agent_streams",
        method,
        container,
        from_offset,
        byte_count,
        elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX),
        code = %error.code,
        detail = error.detail.as_ref().map(|detail| truncated(&detail.to_string())),
        message = %error.message,
        "session-door call failed"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reply_error_member_keeps_engrams_code_and_detail() {
        let refused = reply_result(
            "session.admit",
            br#"{"error":{"code":"offset_mismatch","message":"m","detail":{"expectedOffset":7}}}"#,
        )
        .unwrap_err();
        assert_eq!(refused.code, "offset_mismatch");
        assert_eq!(refused.detail_u64("expectedOffset"), Some(7));
        assert_eq!(
            reply_result("session.admit", br#"{"result":{"a":1}}"#).unwrap(),
            json!({"a":1})
        );
        assert_eq!(
            reply_result("session.admit", b"not json").unwrap_err().code,
            "unavailable"
        );
    }

    #[tokio::test]
    async fn an_unattested_module_never_calls_the_door() {
        let door = SubcDoor::new("unused.json".into(), None);
        let refused = door
            .call("session.offsets", json!({"sessionRef": "00"}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "caller_forbidden");
        assert!(door.consumer.lock().await.is_none());
    }

    #[test]
    fn cover_waits_longer_than_every_other_method() {
        assert_eq!(call_timeout("session.cover"), COVER_TIMEOUT);
        assert_eq!(call_timeout("session.admit"), CALL_TIMEOUT);
    }
}
