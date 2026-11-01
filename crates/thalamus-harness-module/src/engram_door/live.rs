use super::{CauseKind, Client, DoorCause, DoorError};
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant},
};
use subc_client_rs::{CallError, CallOptions, ConsumerIdentity, ConsumerOptions, SubcConsumer};
use subc_protocol::{BindIdentity, ErrorBody as FrameError, RouteTarget};

/// Longest display text or error message kept from a failure. The daemon and
/// Engram write these; a bound keeps one odd failure from flooding the log.
const TEXT_LIMIT: usize = 512;

/// Reply deadline for every session-door method except `session.cover`.
pub const CALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Reply deadline for `session.cover`. Cover is a flush-and-wait call: Engram
/// runs its cloud writer for the session and uploads every record admitted so
/// far before it replies, so right after a fresh 64 MiB batch it can
/// legitimately take minutes. A 60 s deadline would report such a cover as
/// failed although Engram goes on to finish the upload. Only moves call cover;
/// background backup reads positions with `session.offsets`, which answers
/// at once and keeps the 60 s deadline.
pub const COVER_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// The reply deadline for one call to `method`.
pub fn call_timeout(method: &str) -> Duration {
    match method {
        "session.cover" => COVER_TIMEOUT,
        _ => CALL_TIMEOUT,
    }
}

/// Carries one encoded session-door request and returns Engram's raw reply.
/// Separated from [`LiveClient`] so every failure path can be exercised
/// without a running daemon.
pub trait Transport: Send + Sync {
    /// Wait at most `timeout` for the reply. A failure leaves
    /// `cause.elapsed_ms` at zero; the client fills in the time it measured
    /// around the whole call.
    fn send(&self, body: Vec<u8>, timeout: Duration) -> Result<Vec<u8>, DoorError>;
}

/// Engram's `session-door` service reached through the subc daemon, as an
/// attested module consumer.
pub struct SubcTransport {
    connection_file: PathBuf,
    options: CallOptions,
    runtime: tokio::runtime::Handle,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl SubcTransport {
    /// The shared consumer options with this call's own reply deadline.
    fn call_options(&self, timeout: Duration) -> CallOptions {
        CallOptions {
            timeout,
            ..self.options.clone()
        }
    }
    async fn send_async(&self, body: Vec<u8>, timeout: Duration) -> Result<Vec<u8>, DoorError> {
        // Never fall back to a direct consumer: Engram admits only attested modules.
        if self.options.consumer_identity.is_none() {
            return Err(failure(
                "caller_forbidden",
                None,
                cause(
                    CauseKind::Unattested,
                    "caller_forbidden",
                    "no launch nonce: refusing an unattested session-door call",
                ),
            ));
        }
        let mut slot = self.consumer.lock().await;
        let consumer = match slot.as_ref() {
            Some(consumer) => consumer.clone(),
            None => {
                let consumer = Arc::new(
                    SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                        .await
                        .map_err(|error| {
                            failure(
                                "unavailable",
                                None,
                                cause(
                                    CauseKind::ConnectFailed,
                                    "door_connect_failed",
                                    &error.to_string(),
                                ),
                            )
                        })?,
                );
                *slot = Some(consumer.clone());
                consumer
            }
        };
        drop(slot);
        consumer
            .call(
                RouteTarget::InternalService {
                    module_id: "engram".into(),
                    service_id: "session-door".into(),
                },
                BindIdentity::new("thalamus-harness", "agent-data"),
                body,
                self.call_options(timeout),
            )
            .await
            .map_err(|error| call_failure(&error, error.route_open_refusal()))
    }
}
impl Transport for SubcTransport {
    fn send(&self, body: Vec<u8>, timeout: Duration) -> Result<Vec<u8>, DoorError> {
        self.runtime.block_on(self.send_async(body, timeout))
    }
}

pub struct LiveClient<T = SubcTransport> {
    transport: T,
    #[cfg(test)]
    clock: Option<Arc<dyn Fn() -> Instant + Send + Sync>>,
}
impl LiveClient<SubcTransport> {
    pub fn new(
        connection_file: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self::with_transport(SubcTransport {
            connection_file,
            options: CallOptions {
                consumer_identity: nonce.map(|nonce| ConsumerIdentity {
                    module_id: crate::MODULE_ID.into(),
                    launch_nonce: nonce.value().into(),
                }),
                timeout: CALL_TIMEOUT,
                ..CallOptions::default()
            },
            runtime: tokio::runtime::Handle::current(),
            consumer: tokio::sync::Mutex::new(None),
        })
    }
}
impl<T: Transport> LiveClient<T> {
    pub fn with_transport(transport: T) -> Self {
        Self {
            transport,
            #[cfg(test)]
            clock: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) -> Self {
        self.clock = Some(clock);
        self
    }
    fn now(&self) -> Instant {
        #[cfg(test)]
        if let Some(clock) = &self.clock {
            return clock();
        }
        Instant::now()
    }
    fn invoke(&self, method: &str, params: &Value) -> Result<Value, DoorError> {
        let body =
            serde_json::to_vec(&json!({"method":method,"params":params})).map_err(|error| {
                failure(
                    "unavailable",
                    None,
                    cause(
                        CauseKind::NotSent,
                        "door_request_unencodable",
                        &error.to_string(),
                    ),
                )
            })?;
        let reply = self.transport.send(body, call_timeout(method))?;
        reply_result(&reply)
    }
}
impl<T: Transport> Client for LiveClient<T> {
    fn call(&self, method: &str, params: Value) -> Result<Value, DoorError> {
        let started = self.now();
        let mut result = self.invoke(method, &params);
        if let Err(error) = &mut result {
            let elapsed_ms =
                u64::try_from(self.now().duration_since(started).as_millis()).unwrap_or(u64::MAX);
            if let Some(cause) = error.cause.as_mut() {
                cause.elapsed_ms = elapsed_ms;
            }
            // The trimming probe deliberately sends an empty checkpoint. Head
            // backup reports its expected answers at info, not as call failures.
            let expected_probe = method == "session.checkpoint"
                && params["start"] == 0
                && params["end"] == 0
                && (matches!(
                    super::raw_code(error),
                    "checkpoint_invalid_offsets" | "plane_version_unsupported"
                ) || super::checkpoint_not_served(error));
            if !expected_probe {
                log_failure(method, &params, elapsed_ms, error);
            }
        }
        result
    }
}

/// Map a failed subc call to the door's error. `refusal` is the daemon's
/// route-open refusal body, read through `CallError::route_open_refusal`; it is
/// a separate argument because that body can only be attached inside the
/// client library, so tests supply it directly.
pub(crate) fn call_failure(error: &CallError, refusal: Option<&FrameError>) -> DoorError {
    let text = error.to_string();
    // Only the codes `CallError::code` reports decide what happens next, as
    // they always have; every other failure is a retryable `unavailable`.
    let decides = error.code().unwrap_or("unavailable");
    let (kind, own_code) = match error {
        CallError::NotSent(_) => (CauseKind::NotSent, "door_not_sent"),
        // The client refuses to open a route before sending anything when the daemon
        // reports a version older than it supports, so nothing reached Engram.
        CallError::DaemonTooOld { .. } => (CauseKind::NotSent, decides),
        CallError::OutcomeUnknown(_) => (CauseKind::OutcomeUnknown, "door_outcome_unknown"),
        CallError::Module(_) => (CauseKind::ModuleError, "door_module_error"),
        CallError::StaleRouteHandle(_) => (CauseKind::StaleRouteHandle, "door_stale_route_handle"),
        CallError::SubscriptionBackpressure(_) => (
            CauseKind::SubscriptionBackpressure,
            "door_subscription_backpressure",
        ),
        CallError::CapabilityUnprovided { .. }
        | CallError::CapabilityAmbiguous { .. }
        | CallError::InvalidCapabilityIdentifier { .. } => {
            (CauseKind::CapabilityResolution, decides)
        }
    };
    let mut cause = cause(kind, own_code, &text);
    cause.outcome = error.outcome_cause().map(|reason| format!("{reason:?}"));
    let mut expected_offset = None;
    let frame = match error {
        CallError::Module(body) => {
            // Engram reports the durable end it expected on `offset_mismatch`.
            expected_offset = body
                .detail
                .as_ref()
                .and_then(|detail| detail.get("expectedOffset"))
                .and_then(Value::as_u64);
            Some(body)
        }
        CallError::NotSent(_) => {
            cause.route_open_code = refusal.map(|body| body.code.clone());
            refusal
        }
        _ => None,
    };
    if let Some(body) = frame {
        cause.code = body.code.clone();
        cause.message = Some(truncated(&body.message));
        cause.detail = body.detail.clone();
    }
    failure(decides, expected_offset, cause)
}

/// Take `result` from a door reply, retaining explicit ownership refusals.
fn reply_result(reply: &[u8]) -> Result<Value, DoorError> {
    let mut value: Value = serde_json::from_slice(reply).map_err(|error| {
        // serde_json's message names a line and column, never the reply's bytes.
        failure(
            "unavailable",
            None,
            cause(
                CauseKind::ReplyUnparseable,
                "door_reply_unparseable",
                &format!("session-door reply is not JSON: {error}"),
            ),
        )
    })?;
    if let Some(result) = value.get_mut("result") {
        return Ok(result.take());
    }
    let error_member = value
        .get("error")
        .filter(|error| error.get("code").is_some_and(Value::is_string));
    let Some(error) = error_member else {
        return Err(failure(
            "unavailable",
            None,
            cause(
                CauseKind::ReplyUnrecognized,
                "door_reply_unrecognized",
                "session-door reply has neither a result nor an error member",
            ),
        ));
    };
    let code = error["code"].as_str().unwrap_or_default();
    let message = error.get("message").and_then(Value::as_str);
    let mut cause = cause(
        CauseKind::ReplyError,
        code,
        &format!(
            "session-door reply error {code}: {}",
            message.unwrap_or_default()
        ),
    );
    cause.message = message.map(truncated);
    cause.detail = error.get("detail").cloned();
    let decision = if super::stop_for_code(code).is_some() {
        code
    } else {
        "unavailable"
    };
    let expected = error
        .get("expectedOffset")
        .and_then(Value::as_u64)
        .or_else(|| {
            error
                .get("detail")
                .and_then(|v| v.get("expectedOffset"))
                .and_then(Value::as_u64)
        });
    Err(failure(decision, expected, cause))
}

fn cause(kind: CauseKind, code: &str, text: &str) -> DoorCause {
    DoorCause {
        kind,
        code: code.into(),
        route_open_code: None,
        outcome: None,
        message: None,
        detail: None,
        text: truncated(text),
        elapsed_ms: 0,
    }
}

fn failure(code: &str, expected_offset: Option<u64>, cause: DoorCause) -> DoorError {
    DoorError {
        code: code.into(),
        expected_offset,
        cause: Some(Box::new(cause)),
    }
}

fn truncated(text: &str) -> String {
    text.chars().take(TEXT_LIMIT).collect()
}

/// One warning per failed call, carrying where in the stream it was and why it
/// failed. The request's `bytes` are reduced to a count: payloads never reach
/// the log.
fn log_failure(method: &str, params: &Value, elapsed_ms: u64, error: &DoorError) {
    // The session ref is a 32-hex container id, not a secret; anything else is
    // not a ref the door would accept and is left out.
    let session_ref = params
        .get("sessionRef")
        .and_then(Value::as_str)
        .filter(|reference| {
            reference.len() == 32
                && reference
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        });
    let from_offset = params.get("fromOffset").and_then(Value::as_u64);
    let byte_count = params
        .get("bytes")
        .and_then(Value::as_str)
        .map(|hex| hex.len() as u64 / 2);
    let end_offset = from_offset
        .zip(byte_count)
        .map(|(from, count)| from + count);
    let limit = params.get("limit").and_then(Value::as_u64);
    let cause = error.cause.as_deref();
    let detail = cause
        .and_then(|cause| cause.detail.as_ref())
        .map(|detail| truncated(&detail.to_string()));
    tracing::warn!(
        target: "head_backup",
        method,
        session_ref,
        from_offset,
        end_offset,
        limit,
        elapsed_ms,
        timeout_ms = u64::try_from(call_timeout(method).as_millis()).unwrap_or(u64::MAX),
        decision = error.code.as_str(),
        cause_kind = cause.map(|cause| cause.kind.as_str()),
        cause_code = cause.map(|cause| cause.code.as_str()),
        route_open_code = cause.and_then(|cause| cause.route_open_code.as_deref()),
        outcome = cause.and_then(|cause| cause.outcome.as_deref()),
        error_message = cause.and_then(|cause| cause.message.as_deref()),
        error_detail = detail.as_deref(),
        error_text = cause.map(|cause| cause.text.as_str()),
        "engram session door call failed"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn subc_transport_passes_each_calls_deadline_to_the_consumer() {
        let client = LiveClient::new("unused.connection".into(), None);
        let transport = &client.transport;
        assert_eq!(transport.options.timeout, CALL_TIMEOUT);
        assert_eq!(
            transport
                .call_options(call_timeout("session.cover"))
                .timeout,
            Duration::from_secs(600)
        );
        assert_eq!(
            transport
                .call_options(call_timeout("session.admit"))
                .timeout,
            Duration::from_secs(60)
        );
    }
}
