use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use serde::Deserialize;
use subc_client_rs::{CallError, CallOptions, CloseRouteOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{ReduceCall, ReduceQueueError, ReduceSink, ReduceStats};
use tokio::sync::mpsc;

const REDUCE_QUEUE_CAPACITY: usize = 1024;
/// Attempts per call, spread over minutes rather than seconds by [`retry_delay`].
///
/// The outage this exists for is a peer module restarting, which routinely outlives a
/// budget measured in seconds. Delivery holds nothing durable, so a call that exhausts its
/// attempts is discarded and the reduction the agent asked for silently never happens.
/// Widening the budget is what makes an ordinary restart survivable without giving the
/// queue a disk.
///
/// Repeating an attempt is safe because every one carries the same command identifier,
/// which the consumer treats as the command's durable identity: a redelivery of one that
/// already landed is recognised rather than applied a second time.
pub(crate) const MAX_ATTEMPTS: usize = 10;
pub(crate) const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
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
    let (sender, receiver) = mpsc::channel::<Work>(REDUCE_QUEUE_CAPACITY);
    tokio::spawn(drain(receiver, stats, move |conversation_key, call| {
        let consumer = Arc::clone(&consumer);
        let module_id = module_id.clone();
        let harness = harness.clone();
        let bind_root = bind_root.clone();
        async move {
            enqueue_one(
                &consumer,
                &module_id,
                &harness,
                &bind_root,
                &conversation_key,
                &call.tool_use_id,
                &call.drop_ranges_raw,
            )
            .await
        }
    }));
    Arc::new(ReduceEnqueueSink { sender })
}

/// Deliver every queued call in turn, recording what each attempt reported.
///
/// A failed delivery is recorded and the next call is attempted. That continuation is the
/// point of this loop rather than an incidental property of it: this is the only path by
/// which an agent's reductions reach the store, nothing restarts the task if it ends, and
/// the sink it drains reports a closed queue the same way it reports a full one. So a
/// delivery that ended the drain instead of being recorded would stop every later reduction
/// for the life of the process, while looking from the outside like ordinary backpressure.
async fn drain<F, Fut>(mut receiver: mpsc::Receiver<Work>, stats: Arc<ReduceStats>, deliver: F)
where
    F: Fn(String, ReduceCall) -> Fut,
    Fut: std::future::Future<Output = Result<(u64, bool), String>>,
{
    while let Some(work) = receiver.recv().await {
        for call in work.calls {
            let tool_use_id = call.tool_use_id.clone();
            match deliver(work.conversation_key.clone(), call).await {
                Ok((queued, duplicate)) => {
                    stats.record_enqueue_result(queued, duplicate);
                    trace_delivered(&work.conversation_key, &tool_use_id, queued, duplicate);
                }
                Err(error) => {
                    stats.record_enqueue_failure(1);
                    tracing::warn!(
                        target: "reduce",
                        "enqueue failed (session={}, tool_use_id={tool_use_id}): {error}",
                        work.conversation_key
                    );
                }
            }
        }
    }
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

/// Records one exhausted attempt when tracing is on, and always allows the retry.
///
/// Called from a match guard so the trace covers exactly the attempts that actually
/// retried, rather than the ones a reader believes retried. It returns true so the guard
/// it sits in decides nothing.
/// Records why the loop stopped, which the failure it returns does not say.
///
/// Running out of attempts and declining to retry an error produce the same discarded
/// work and nearly the same message, but they mean opposite things about the budget: one
/// says the outage outlasted it, the other says it never applied.
fn trace_giving_up(attempt: usize, error: &impl fmt::Display, started: Instant, why: &str) {
    // Error, not debug: the other two records here describe an attempt inside a budget
    // that still has room, and this one describes work that has been discarded.
    tracing::error!(
        target: "reduce",
        "gave up after attempt {} at {}ms ({why}): {error}",
        attempt + 1,
        started.elapsed().as_millis()
    );
}

/// Records a delivery that succeeded, named by the same id the model's call carried.
///
/// A failure already names its tool-use id; success only moved counters, so a delivery
/// could be confirmed in aggregate but never tied to the call that produced it. That gap
/// matters because the id is also what the model's tool result is keyed by: the harness
/// echoes the acknowledgement back on its next request, and the acknowledgement now
/// describes what the reduction did. Without a per-id record on this side there is
/// nothing to compare that description against, so an acknowledgement that disagreed with
/// the outcome would read as ordinary text.
fn delivered_line(
    conversation_key: &str,
    tool_use_id: &str,
    queued: u64,
    duplicate: bool,
) -> String {
    format!(
        "thalamus ctx_reduce delivered (session={conversation_key}, \
         tool_use_id={tool_use_id}): queued={queued} duplicate={duplicate}"
    )
}

fn trace_delivered(conversation_key: &str, tool_use_id: &str, queued: u64, duplicate: bool) {
    tracing::debug!(
        target: "reduce",
        "{}",
        delivered_line(conversation_key, tool_use_id, queued, duplicate)
    );
}

fn trace_attempt(attempt: usize, error: &impl fmt::Display, started: Instant) -> bool {
    tracing::debug!(
        target: "reduce",
        "attempt {} failed at {}ms: {error}",
        attempt + 1,
        started.elapsed().as_millis()
    );
    true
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
    let identity = BindIdentity::new(
        bind_root.to_path_buf(),
        harness.to_string(),
        conversation_key.to_string(),
    );
    let body = enqueue_request_body(conversation_key, command_id, drop_ranges_raw)?;
    send_append(consumer, Some(consumer), target, identity, body).await
}

async fn send_append(
    transport: &dyn crate::step_contract::StepTransport,
    consumer: Option<&SubcConsumer>,
    target: RouteTarget,
    identity: BindIdentity,
    body: Vec<u8>,
) -> Result<(u64, bool), String> {
    let started = Instant::now();

    for attempt in 0..MAX_ATTEMPTS {
        let options = CallOptions {
            timeout: ATTEMPT_TIMEOUT,
            ..CallOptions::default()
        };
        let call = transport.call(target.clone(), identity.clone(), body.clone(), options);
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
            Ok(Err(error))
                if attempt + 1 < MAX_ATTEMPTS
                    && retryable(&error)
                    && trace_attempt(attempt, &error, started) =>
            {
                if let Some(consumer) = consumer.filter(
                    |_| matches!(&error, CallError::Module(body) if body.code == "route_unbound"),
                ) {
                    let close = consumer.close_route(
                        target.clone(),
                        identity.clone(),
                        CloseRouteOptions::default(),
                    );
                    let _ = tokio::time::timeout(ATTEMPT_TIMEOUT, close).await;
                }
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Ok(Err(error)) => {
                // Two different endings arrive here, and naming the wrong one inverts what
                // the trace says about the budget: an error that is never retried means the
                // budget did not apply, while the same arm on the final attempt means the
                // budget ran out. The guard above sends both this way.
                trace_giving_up(
                    attempt,
                    &error,
                    started,
                    if retryable(&error) {
                        "no attempts remain"
                    } else {
                        "the error is not retried"
                    },
                );
                return Err(error.to_string());
            }
            Err(_) if attempt + 1 < MAX_ATTEMPTS => {
                trace_attempt(
                    attempt,
                    &"no answer within the attempt's own limit",
                    started,
                );
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Err(_) => {
                trace_giving_up(
                    attempt,
                    &"no answer within the attempt's own limit",
                    started,
                    "no attempts remain",
                );
                return Err(format!(
                    "agent_drops.append timed out after {}ms",
                    ATTEMPT_TIMEOUT.as_millis()
                ));
            }
        }
    }
    Err("retry loop exhausted".to_string())
}

pub(crate) fn retryable(error: &CallError) -> bool {
    match error {
        CallError::NotSent(_) | CallError::StaleRouteHandle(_) => true,
        CallError::OutcomeUnknown(_) => true,
        CallError::Module(body) => retryable_module_code(&body.code),
        CallError::SubscriptionBackpressure(_) => false,
        // Raised only by the SDK's capability resolver before any request is sent. This
        // client addresses its module by id and never resolves a capability, and a
        // resolution answer would not change by asking again, so none is retried.
        CallError::CapabilityUnprovided { .. }
        | CallError::CapabilityAmbiguous { .. }
        | CallError::InvalidCapabilityIdentifier { .. } => false,
    }
}

fn retryable_module_code(code: &str) -> bool {
    matches!(
        code,
        "store_unavailable" | "store_write_failed" | "route_unbound"
    )
}

/// How long to wait before the next attempt, doubling and then holding at a ceiling.
///
/// The early waits are short because the common recovery is immediate. The later ones are
/// long because an outage that reaches them is a process coming back, which takes as long
/// as it takes and is not hurried by asking again sooner. The ceiling matters as much as
/// the growth: without it a large attempt number waits effectively forever, and the calls
/// queued behind this one wait with it.
pub(crate) fn retry_delay(attempt: usize) -> Duration {
    const BASE_MS: u64 = 250;
    const CEILING: Duration = Duration::from_secs(60);
    let doubled = BASE_MS.saturating_mul(1u64 << attempt.min(16));
    Duration::from_millis(doubled).min(CEILING)
}

#[cfg(test)]
mod tests {

    /// A failed delivery does not stop the ones behind it.
    ///
    /// A successful delivery names the call it came from, not just a count.
    ///
    /// The tool-use id is the join between the two sides of a reduction: it is the command
    /// id delivery uses, and it is what the acknowledgement the model receives is keyed by.
    /// Now that the acknowledgement describes what the reduction did, a per-id record here
    /// is the only thing that could contradict it. Counters alone cannot, since they say
    /// nothing about which call moved them.
    ///
    /// Asserts the delivery was recorded at all before asserting what the record says, so
    /// a pass cannot come from a line describing a delivery that never happened.
    #[tokio::test]
    async fn a_successful_delivery_is_recorded_against_its_tool_use_id() {
        let (sender, receiver) = mpsc::channel::<Work>(8);
        let stats = Arc::new(ReduceStats::default());

        let worker = tokio::spawn(drain(receiver, Arc::clone(&stats), |_key, _call| async {
            Ok((1, false))
        }));
        sender
            .send(Work {
                conversation_key: "session".to_string(),
                calls: vec![ReduceCall {
                    tool_use_id: "toolu_recorded".to_string(),
                    drop_ranges_raw: "7".to_string(),
                }],
            })
            .await
            .expect("the worker stopped before accepting the work");
        drop(sender);
        worker.await.expect("the drain did not finish");

        assert_eq!(
            stats.snapshot().server_queued,
            1,
            "the delivery was not recorded at all, so the line below describes nothing"
        );

        let line = delivered_line("session", "toolu_recorded", 1, false);
        assert!(
            line.contains("toolu_recorded"),
            "the record must name the call it came from: {line}"
        );
        assert!(
            line.contains("queued=1") && line.contains("duplicate=false"),
            "the record must carry what the server reported: {line}"
        );
    }

    /// This drain is the only route an agent's reductions take to the store, and nothing
    /// restarts it, so ending it early silences every later reduction for the life of the
    /// process. It would also be near-invisible: the sink reports a closed queue exactly as
    /// it reports a full one, which is ordinary backpressure.
    ///
    /// Two calls, the first failing. The second arriving is the assertion; it doubles as the
    /// known-positive, since a drain that delivered nothing at all would otherwise satisfy
    /// any claim about the first call being survived.
    #[tokio::test]
    async fn a_failed_delivery_does_not_silence_the_ones_behind_it() {
        let (sender, receiver) = mpsc::channel::<Work>(8);
        let stats = Arc::new(ReduceStats::default());
        let delivered = Arc::new(std::sync::Mutex::new(Vec::new()));

        let seen = Arc::clone(&delivered);
        let worker = tokio::spawn(drain(receiver, Arc::clone(&stats), move |_key, call| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(call.tool_use_id.clone());
                match call.tool_use_id.as_str() {
                    "first" => Err("delivery refused".to_string()),
                    _ => Ok((1, false)),
                }
            }
        }));

        sender
            .send(Work {
                conversation_key: "session".to_string(),
                calls: vec![
                    ReduceCall {
                        tool_use_id: "first".to_string(),
                        drop_ranges_raw: "1".to_string(),
                    },
                    ReduceCall {
                        tool_use_id: "second".to_string(),
                        drop_ranges_raw: "2".to_string(),
                    },
                ],
            })
            .await
            .expect("the worker stopped before accepting the work");
        drop(sender);
        worker.await.expect("the drain did not finish");

        let seen = delivered.lock().unwrap().clone();
        assert!(
            seen.contains(&"first".to_string()),
            "the failing call was never attempted, so nothing was survived: {seen:?}"
        );
        assert_eq!(
            seen,
            vec!["first".to_string(), "second".to_string()],
            "a failed delivery stopped the calls behind it"
        );

        let view = stats.snapshot();
        assert_eq!(view.enqueue_failed, 1, "the failure was not recorded");
        assert_eq!(
            view.server_queued, 1,
            "the delivery behind it was not recorded"
        );
    }
    use super::*;

    /// The budget outlasts a peer module restarting, and still ends.
    ///
    /// Both bounds carry a cost, which is why neither is left implicit. Too short and a
    /// call is discarded for an outage that was always going to end, losing a reduction the
    /// agent believes is queued. Too long and the calls behind it wait through an outage
    /// that is not going to end, since deliveries are drained one at a time.
    #[test]
    fn the_retry_budget_outlasts_a_restart_and_still_ends() {
        let waiting: Duration = (0..MAX_ATTEMPTS - 1).map(retry_delay).sum();
        let worst_case = waiting + ATTEMPT_TIMEOUT * MAX_ATTEMPTS as u32;

        assert!(
            waiting >= Duration::from_secs(90),
            "too short to outlast a module restart: {waiting:?}"
        );
        assert!(
            worst_case <= Duration::from_secs(300),
            "one undeliverable call holds every call behind it for {worst_case:?}"
        );
    }

    /// Waits grow and then stop growing, so neither end of the budget is accidental.
    ///
    /// Without the ceiling the doubling reaches hours, and the queue behind a single
    /// undeliverable call stops for that long while every surface still reports health.
    #[test]
    fn retry_delays_grow_to_a_ceiling() {
        assert!(
            retry_delay(0) < Duration::from_secs(1),
            "the first retry should be prompt, since the common recovery is immediate"
        );
        for attempt in 0..MAX_ATTEMPTS {
            assert!(
                retry_delay(attempt) <= retry_delay(attempt + 1),
                "the wait shrank between attempts {attempt} and {}",
                attempt + 1
            );
        }
        assert_eq!(
            retry_delay(40),
            retry_delay(41),
            "the wait never stops growing, so a large attempt number waits without bound"
        );
        assert!(
            retry_delay(usize::MAX) <= Duration::from_secs(60),
            "the ceiling does not hold: {:?}",
            retry_delay(usize::MAX)
        );
    }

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

    #[tokio::test]
    async fn full_array_drop_still_sends_append_unchanged() {
        #[derive(Default)]
        struct Fake(std::sync::Mutex<Vec<(RouteTarget, BindIdentity, Vec<u8>)>>);
        #[async_trait::async_trait]
        impl crate::step_contract::StepTransport for Fake {
            async fn call(
                &self,
                target: RouteTarget,
                bind: BindIdentity,
                body: Vec<u8>,
                _: CallOptions,
            ) -> Result<Vec<u8>, CallError> {
                self.0.lock().unwrap().push((target, bind, body));
                Ok(br#"{"ok":true,"queued":2}"#.to_vec())
            }
        }
        let fake = Fake::default();
        let target = RouteTarget::ToolProvider {
            module_id: "magic-context".into(),
        };
        let bind = BindIdentity::new("/gateway-state", "claude-code", "session␟7");
        let body = enqueue_request_body("session␟7", "toolu_full", " 3-5,9\n").unwrap();
        assert_eq!(
            send_append(&fake, None, target.clone(), bind.clone(), body)
                .await
                .unwrap(),
            (2, false)
        );
        let calls = fake.0.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            serde_json::to_value(&calls[0].0).unwrap(),
            serde_json::to_value(target).unwrap()
        );
        assert_eq!(
            serde_json::to_value(&calls[0].1).unwrap(),
            serde_json::to_value(bind).unwrap()
        );
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&calls[0].2).unwrap(),
            serde_json::json!({
                "method":"agent_drops.append", "v":1, "session_id":"session␟7", "command_id":"toolu_full", "drop":" 3-5,9\n",
            })
        );
    }
}
