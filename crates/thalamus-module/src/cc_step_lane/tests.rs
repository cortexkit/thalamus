//! End-to-end proxy tests for the step lane against a fake Magic Context (MC).
//!
//! The fake answers the role operations with shapes taken from the published 0.2.0
//! Claude Code vectors (`step_contract/vectors/`): the bundle, the describe/declare
//! bases and the compaction answer, with request ids, lineage ids, endpoints and digests
//! rebuilt for the live conversation. Setup returns an empty identity using the role's
//! CompactionMessage type. A real proxy listener
//! forwards to a recording mock provider, so every assertion is about what reached
//! the provider (or that nothing did).

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use cortexkit_role_compaction_provider as compaction;
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, Request, Response};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::{
    build_upstream_client, default_connection_semaphore, empty_guidance_slot, empty_pipeline_slot,
    empty_reduce_sink_slot, proxy::ProxyState, run_listener, CaptureSink, DecisionLog,
    DeferredCommandStore, FailureSink, IngressAllocator, MidStore, ReduceStats,
    ResponseObservationStore, TransformPipeline, Upstream, UsageStore,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::{Budgets, CommandIntegration, StepLane, StepLaneConfig};
use crate::step_contract::StepTransport;

#[path = "completion_tests.rs"]
mod completion_tests;

#[path = "watermark_tests.rs"]
mod watermark_tests;

#[path = "burns_tests.rs"]
mod burns_tests;

#[path = "freshness_tests.rs"]
mod freshness_tests;

#[path = "descent_tests.rs"]
mod descent_tests;

#[path = "guidance_hookcut_status_tests.rs"]
mod guidance_hookcut_status_tests;

#[path = "reduce_tests.rs"]
mod reduce_tests;

fn vector(name: &str) -> Value {
    serde_json::from_str(match name {
        "transform" => include_str!("../step_contract/vectors/transform.json"),
        "compaction" => include_str!("../step_contract/vectors/compaction.json"),
        _ => panic!("unknown vector"),
    })
    .unwrap()
}

fn bundle() -> Value {
    vector("transform")["bundle"].clone()
}

fn sha256(bytes: &[u8]) -> String {
    cortexkit_role_compaction_provider::view::sha256(bytes)
}

/// What the fake answers to the next `compaction.step`.
#[derive(Clone)]
enum StepScript {
    Noop,
    Notice,
    /// The compaction-hook replacement: cover ordinals `[0, end]` with a synthetic head
    /// and keep everything after `end`. The kept message's engine handle is `h2`, the
    /// handle the test's hook request gives that message.
    Cut {
        end: u64,
    },
    RefuseProtected,
    ModuleError(&'static str),
    /// A view whose version is not above the last applied one: not applied.
    Stale,
    /// Fold ordinal 0 into a synthetic head, covering `[0, 1)`.
    Fold,
    FoldThrough {
        end: u64,
        part: u64,
    },
    HeadThrough {
        end: u64,
        part: u64,
        head: String,
    },
    EndpointRangeMismatch,
    HeadWithSource(String),
    Identity,
    UnfrozenInsertion,
}

#[derive(Default)]
struct FakeMc {
    route_calls: Mutex<Vec<(Value, Value, Value)>>,
    reduce_replies: Mutex<VecDeque<Result<Value, CallError>>>,
    reduce_gate: Mutex<Option<ReduceGate>>,
    selected_bundle: Option<Value>,
    setup_descends_from: Mutex<Option<bool>>,
    script: Mutex<VecDeque<StepScript>>,
    statuses: Mutex<Vec<Value>>,
    hooks: Mutex<Vec<Value>>,
    hook_counter: AtomicUsize,
    setups: AtomicUsize,
    setup_requests: Mutex<Vec<Value>>,
    declares: Mutex<Vec<Value>>,
    setup_answers: Mutex<Vec<Value>>,
    enforce_lineage: std::sync::atomic::AtomicBool,
    conversations: Mutex<HashMap<String, FakeConversation>>,
    /// Every role call fails as an outage (`store_unavailable`) while set.
    down: std::sync::atomic::AtomicBool,
    empty_hooks: std::sync::atomic::AtomicBool,
    pass_hooks: std::sync::atomic::AtomicBool,
    hook_ops: Mutex<HashMap<String, Value>>,
    hook_failures: Mutex<HashMap<String, HookFailure>>,
    hook_gate: Mutex<Option<CallGate>>,
    setup_gate: Mutex<Option<CallGate>>,
    refuse_unavailable: std::sync::atomic::AtomicBool,
    post_tool_hooks: std::sync::atomic::AtomicBool,
    enforce_pairing: std::sync::atomic::AtomicBool,
    call_delays_ms: [std::sync::atomic::AtomicU64; 3],
    hook_delays_ms: [std::sync::atomic::AtomicU64; 3],
    /// `ordinal -> mid`, learned from status pages, so a scripted view can name the
    /// gateway's own message ids.
    mids: Mutex<Vec<(u64, String)>>,
    /// Runs synchronously on every role call before it is answered, so a test can read
    /// gateway state (such as the ledger head) at the instant the call was sent.
    call_probe: Mutex<Option<CallProbe>>,
}

type CallProbe = Box<dyn Fn(&Value) + Send + Sync>;

#[derive(Clone, Copy)]
enum HookFailure {
    Timeout,
    Partial,
    LostReply,
}

struct CallGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

struct ReduceGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[derive(Default)]
struct FakeConversation {
    compaction_id: String,
    lineage_id: String,
    range_to: u64,
    pending_identity: Value,
    sources: BTreeMap<u64, Value>,
}

impl FakeMc {
    fn bundle(&self) -> Value {
        self.selected_bundle.clone().unwrap_or_else(bundle)
    }
    fn push(&self, script: StepScript) {
        self.script.lock().unwrap().push_back(script);
    }

    fn mid(&self, ordinal: u64) -> String {
        self.mids
            .lock()
            .unwrap()
            .iter()
            .find(|(known, _)| *known == ordinal)
            .map(|(_, mid)| mid.clone())
            .expect("the fake has seen this ordinal")
    }

    fn step_answer(&self, params: &Value) -> Result<Value, CallError> {
        let request_id = params["request_id"].clone();
        for message in params["messages"].as_array().into_iter().flatten() {
            self.mids.lock().unwrap().push((
                message["ordinal"].as_u64().unwrap(),
                message["mid"].as_str().unwrap().to_string(),
            ));
        }
        self.statuses.lock().unwrap().push(params.clone());
        if self.enforce_lineage.load(Ordering::SeqCst) {
            let mut conversations = self.conversations.lock().unwrap();
            let state = conversations
                .get_mut(params["session"].as_str().unwrap())
                .unwrap();
            if params["lineage_id"] != state.lineage_id && state.range_to != 0 {
                let parent = &params["descends_from"];
                if parent["lineage_id"] != state.lineage_id
                    || parent["through_ordinal"]
                        .as_u64()
                        .is_none_or(|ordinal| ordinal < state.range_to - 1)
                {
                    return Err(CallError::Module(subc_protocol::ErrorBody {
                        code: "invalid_params".into(),
                        message: "invalid provider lineage_id".into(),
                        detail: None,
                    }));
                }
                for ordinal in 0..=parent["through_ordinal"].as_u64().unwrap() {
                    let retained = params["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|message| message["ordinal"] == ordinal)
                        .unwrap();
                    assert_eq!(
                        state.sources.get(&ordinal),
                        Some(retained),
                        "descent must retain source bytes and MID at the same ordinal"
                    );
                }
            }
            if params["last_applied"]["compaction_id"] == state.pending_identity["compaction_id"]
                && params["last_applied"]["version"] == state.pending_identity["version"]
            {
                state.lineage_id = params["lineage_id"].as_str().unwrap().into();
                state.range_to = 0;
            }
            for message in params["messages"].as_array().unwrap() {
                state
                    .sources
                    .insert(message["ordinal"].as_u64().unwrap(), message.clone());
            }
        }
        let script = self
            .script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(StepScript::Noop);
        let answer = match script {
            StepScript::Noop => json!({"answer": "noop", "request_id": request_id}),
            StepScript::Identity | StepScript::UnfrozenInsertion => {
                let replacement = if matches!(script, StepScript::UnfrozenInsertion) {
                    vec![json!({"role": "user", "content": "unfrozen"})]
                } else {
                    vec![]
                };
                let compaction = compaction::answer::CompactionMessage::new(
                    "identity-step",
                    2,
                    compaction::answer::Range::new(0, 0),
                    replacement,
                );
                json!({"answer": "compaction_message", "request_id": request_id, "compaction": compaction})
            }
            StepScript::Notice => {
                let mut answer = vector("compaction")["noop"].clone();
                answer["request_id"] = request_id;
                answer
            }
            StepScript::RefuseProtected => json!({
                "answer": "refuse",
                "request_id": request_id,
                "code": "window_too_small",
                "reason": "Protected tool results exceed the context window.",
                "provider_code": "protected_tool_results_over_limit",
            }),
            StepScript::ModuleError(code) => {
                return Err(CallError::Module(subc_protocol::ErrorBody {
                    code: code.into(),
                    message: "a failure this gateway has never seen".into(),
                    detail: None,
                }))
            }
            StepScript::Stale
            | StepScript::Fold
            | StepScript::FoldThrough { .. }
            | StepScript::HeadThrough { .. }
            | StepScript::EndpointRangeMismatch
            | StepScript::HeadWithSource(_) => {
                let stale = matches!(script, StepScript::Stale);
                let mismatch = matches!(script, StepScript::EndpointRangeMismatch);
                let ordinal = match script {
                    StepScript::FoldThrough { end, .. } | StepScript::HeadThrough { end, .. } => {
                        end
                    }
                    _ if mismatch => 8,
                    _ => 0,
                };
                let lineage = params["lineage_id"].clone();
                let mid = self.mid(ordinal);
                let (bytes, part_index) = match &script {
                    StepScript::EndpointRangeMismatch => (
                        r#"[{"role":"user","content":"refused head"}]"#.to_string(),
                        1,
                    ),
                    StepScript::HeadWithSource(source) => (
                        format!(r#"[{{"role":"user","content":"managed head"}},{source}]"#),
                        1,
                    ),
                    StepScript::FoldThrough { part, .. } => {
                        (r#"[{"role":"user","content":"folded"}]"#.to_string(), *part)
                    }
                    StepScript::HeadThrough { head, part, .. } => (head.clone(), *part),
                    _ => (r#"[{"role":"user","content":"folded"}]"#.to_string(), 0),
                };
                let version = if matches!(script, StepScript::HeadWithSource(_)) {
                    3
                } else if stale {
                    1
                } else {
                    params["last_applied"]["version"].as_u64().unwrap() + 1
                };
                let mut answer = vector("compaction")["replacement"].clone();
                answer.as_object_mut().unwrap().remove("channel2_directive");
                answer["request_id"] = request_id;
                let compaction = &mut answer["compaction"];
                compaction["compaction_id"] = if mismatch { "bad-endpoint" } else { "fold" }.into();
                compaction["version"] = version.into();
                compaction["range"] =
                    json!({"from": 0, "to": if mismatch { 11 } else { ordinal + 1 }});
                compaction["replacement"] = serde_json::from_str(&bytes).unwrap();
                let raw = compaction["raw_view"].as_object_mut().unwrap();
                raw.remove("cut_replacement_ref");
                raw.remove("retained_tail");
                raw.insert("view_id".into(), "fold-view".into());
                raw.insert("version".into(), version.into());
                raw.insert("byte_length".into(), bytes.len().into());
                raw.insert("sha256".into(), sha256(bytes.as_bytes()).into());
                raw.insert("lineage_id".into(), lineage);
                raw.insert(
                    "endpoint".into(),
                    json!({"message_id": mid, "part_index": part_index}),
                );
                raw.insert("payload".into(), json!({"kind": "inline", "bytes": bytes}));
                answer["coverage"] = json!({
                    "end_mid": mid, "ordinal": ordinal,
                    "endpoint": {"message_id": mid, "part_index": part_index},
                });
                answer
            }
            StepScript::Cut { end } => {
                let lineage = params["lineage_id"].clone();
                let end_mid = self.mid(end);
                let kept = self.mid(end + 1);
                let bytes = r#"[{"role":"user","content":"summary"}]"#;
                let view = json!({
                    "view_id": "cut-view", "version": 2,
                    "byte_length": bytes.len(), "sha256": sha256(bytes.as_bytes()),
                });
                let mut answer = vector("compaction")["replacement"].clone();
                answer.as_object_mut().unwrap().remove("channel2_directive");
                answer["request_id"] = request_id;
                let compaction = &mut answer["compaction"];
                compaction["compaction_id"] = "c2".into();
                compaction["version"] = 2.into();
                compaction["range"] = json!({"from": 0, "to": end + 1});
                compaction["replacement"] = json!([{"role": "user", "content": "summary"}]);
                let raw = &mut compaction["raw_view"];
                for key in ["view_id", "version", "byte_length", "sha256"] {
                    raw[key] = view[key].clone();
                }
                raw["lineage_id"] = lineage;
                raw["endpoint"] = json!({"message_id": end_mid, "part_index": 0});
                raw["payload"] = json!({"kind": "inline", "bytes": bytes});
                raw["cut_replacement_ref"] = view;
                raw["retained_tail"] = json!([{
                    "endpoint": {"message_id": kept, "part_index": 0},
                    "engine_handle": "h2",
                }]);
                answer["coverage"] = json!({
                    "end_mid": end_mid, "ordinal": end,
                    "endpoint": {"message_id": end_mid, "part_index": 0},
                });
                answer
            }
        };
        if self.enforce_lineage.load(Ordering::SeqCst) && answer["answer"] == "compaction_message" {
            let mut conversations = self.conversations.lock().unwrap();
            let state = conversations
                .get_mut(params["session"].as_str().unwrap())
                .unwrap();
            state.compaction_id = answer["compaction"]["compaction_id"]
                .as_str()
                .unwrap()
                .into();
            state.lineage_id = params["lineage_id"].as_str().unwrap().into();
            state.range_to = answer["compaction"]["range"]["to"].as_u64().unwrap();
        }
        Ok(answer)
    }
}

#[async_trait]
impl StepTransport for FakeMc {
    async fn call(
        &self,
        _target: RouteTarget,
        _bind: BindIdentity,
        body: Vec<u8>,
        _options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let op: Value = serde_json::from_slice(&body).unwrap();
        self.route_calls.lock().unwrap().push((
            op.clone(),
            serde_json::to_value(&_target).unwrap(),
            serde_json::to_value(&_bind).unwrap(),
        ));
        if let Some(probe) = self.call_probe.lock().unwrap().as_ref() {
            probe(&op);
        }
        if op["method"] == "agent_drops.append" {
            return Ok(br#"{"ok":true,"queued":1}"#.to_vec());
        }
        if op["name"] == "ctx_reduce" {
            let gate = self.reduce_gate.lock().unwrap().take();
            if let Some(gate) = gate {
                let _ = gate.entered.send(());
                let _ = gate.release.await;
            }
            let reply = self.reduce_replies.lock().unwrap().pop_front()
                .unwrap_or_else(|| Ok(json!({"content":[{"type":"text","text":"2 tags stamped. tags 99 not found."}],"isError":false})));
            if matches!(&reply, Ok(reply) if reply["lose_reply"] == true) {
                return std::future::pending().await;
            }
            return reply.map(|reply| serde_json::to_vec(&reply).unwrap());
        }
        #[cfg(feature = "replay-harness")]
        {
            if op["method"] == "session.status" {
                return Ok(b" { \"admission_tags\" : {\"enabled\":true,\"reason\":\"enabled\"}, \"cc_pending\":null }\n".to_vec());
            }
        }
        let params = &op["params"];
        let delay = match op["method"].as_str().unwrap() {
            "compaction.setup" => Some(0),
            "compaction.step" => Some(1),
            "transform.hook" => Some(2),
            _ => None,
        };
        if let Some(index) = delay {
            let millis = self.call_delays_ms[index].load(Ordering::SeqCst);
            if millis > 0 {
                tokio::time::sleep(Duration::from_millis(millis)).await;
            }
        }
        if op["method"] == "transform.hook" {
            let index = match params["hook"].as_str() {
                Some("pre_user") => Some(0),
                Some("post_assistant") => Some(1),
                Some("post_tool") => Some(2),
                _ => None,
            };
            if let Some(index) = index {
                let millis = self.hook_delays_ms[index].load(Ordering::SeqCst);
                if millis > 0 {
                    tokio::time::sleep(Duration::from_millis(millis)).await;
                }
            }
        }
        if self.down.load(Ordering::SeqCst) {
            return Err(CallError::Module(subc_protocol::ErrorBody {
                code: "store_unavailable".into(),
                message: "Magic Context is restarting".into(),
                detail: None,
            }));
        }
        let answer = match op["method"].as_str().unwrap() {
            "role.describe" => {
                let mut describe = vector("transform")["describe_base"].clone();
                describe["majors"].as_array_mut().unwrap().push(json!({
                    "version": "compaction-provider/v1",
                    "ops": ["role.describe", "compaction.setup", "compaction.step"],
                    "stability": "alpha",
                }));
                describe["claude_code"] = self.bundle();
                if let Some(enabled) = *self.setup_descends_from.lock().unwrap() {
                    describe["setup_descends_from"] = enabled.into();
                }
                describe
            }
            "transform.declare" => {
                self.declares.lock().unwrap().push(params.clone());
                let mut declaration = json!({
                "claude_code": self.bundle(),
                "subscriptions": [
                    {"hook": "pre_user", "ops": ["prepend", "append", "replace"],
                     "budget_ms": 1500, "on_unavailable": "pass"},
                    {"hook": "post_assistant", "ops": ["prepend", "append", "replace"],
                     "budget_ms": 1500, "on_unavailable": "pass"},
                ],
                });
                if self.post_tool_hooks.load(Ordering::SeqCst) {
                    declaration["subscriptions"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!({
                            "hook": "post_tool", "ops": ["prepend", "append", "replace"],
                            "budget_ms": 1500, "on_unavailable": "pass"
                        }));
                }
                if self.refuse_unavailable.load(Ordering::SeqCst) {
                    for subscription in declaration["subscriptions"].as_array_mut().unwrap() {
                        // The contract mandates pass for post_assistant even when
                        // every other hook refuses unavailable calls.
                        if subscription["hook"] != "post_assistant" {
                            subscription["on_unavailable"] = json!("refuse");
                        }
                    }
                }
                declaration
            }
            "compaction.setup" => {
                let gate = self.setup_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.entered.send(()).unwrap();
                    gate.release.await.unwrap();
                }
                let count = self.setups.fetch_add(1, Ordering::SeqCst) + 1;
                self.setup_requests.lock().unwrap().push(params.clone());
                let (id, version) = if self.enforce_lineage.load(Ordering::SeqCst) {
                    let mut conversations = self.conversations.lock().unwrap();
                    let session = params["session"].as_str().unwrap();
                    let state =
                        conversations
                            .entry(session.into())
                            .or_insert_with(|| FakeConversation {
                                compaction_id: format!("initial-{session}"),
                                lineage_id: params["lineage_id"].as_str().unwrap().into(),
                                ..FakeConversation::default()
                            });
                    (state.compaction_id.clone(), (count * 2) as u64)
                } else {
                    ("initial".into(), 1)
                };
                let initial = compaction::answer::CompactionMessage::new(
                    id,
                    version,
                    compaction::answer::Range::new(0, 0),
                    vec![],
                );
                let answer = json!({
                    "answer": "ready", "request_id": params["request_id"],
                    "initial": initial,
                });
                if self.enforce_lineage.load(Ordering::SeqCst) {
                    self.conversations
                        .lock()
                        .unwrap()
                        .get_mut(params["session"].as_str().unwrap())
                        .unwrap()
                        .pending_identity = answer["initial"].clone();
                }
                self.setup_answers.lock().unwrap().push(answer.clone());
                answer
            }
            "transform.hook" => {
                let gate = self.hook_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.entered.send(()).unwrap();
                    tokio::time::timeout(Duration::from_secs(30), gate.release)
                        .await
                        .expect("hook barrier released")
                        .unwrap();
                }
                let paired = {
                    let mut hooks = self.hooks.lock().unwrap();
                    let paired = params["hook"] != "post_tool"
                        || hooks.iter().any(|hook| {
                            hook["hook"] == "post_assistant"
                                && hook["session"] == params["session"]
                                && hook["lineage_id"] == params["lineage_id"]
                                && hook["message"]["content"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .any(|block| {
                                        block["type"] == "tool_use"
                                            && block["id"] == params["tool_call_id"]
                                    })
                        });
                    hooks.push(params.clone());
                    paired
                };
                if self.enforce_pairing.load(Ordering::SeqCst) && !paired {
                    return Err(CallError::Module(subc_protocol::ErrorBody {
                        code: "unpaired_tool_result".into(),
                        message: "No post_assistant for this tool call in this lineage".into(),
                        detail: None,
                    }));
                }
                let tag = self.hook_counter.fetch_add(1, Ordering::SeqCst) + 1;
                let key = params["subject_part"]
                    .as_str()
                    .unwrap_or_else(|| params["hook"].as_str().unwrap());
                let failure = self.hook_failures.lock().unwrap().get(key).copied();
                match failure {
                    Some(HookFailure::Timeout) => std::future::pending::<()>().await,
                    Some(HookFailure::Partial) => return Ok(br#"{"answer":"ops","ops":["#.to_vec()),
                    Some(HookFailure::LostReply) => {
                        return Err(CallError::Module(subc_protocol::ErrorBody {
                            code: "store_unavailable".into(),
                            message: "reply lost after tag allocation".into(),
                            detail: None,
                        }));
                    }
                    None => {}
                }
                let scripted = self.hook_ops.lock().unwrap().get(key).cloned();
                if self.pass_hooks.load(Ordering::SeqCst) {
                    json!({"answer": "pass"})
                } else if let Some(ops) = scripted {
                    json!({"answer": "ops", "ops": ops})
                } else if self.empty_hooks.load(Ordering::SeqCst)
                    || params["blocks"].as_array().is_some_and(Vec::is_empty)
                {
                    json!({"answer": "ops", "ops": []})
                } else {
                    json!({"answer": "ops", "ops": [{"op": "prepend", "block": 0, "text": format!("§{tag}§ ")}]})
                }
            }
            "compaction.step" => self.step_answer(params)?,
            other => panic!("unexpected role call {other}"),
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

#[cfg(feature = "replay-harness")]
#[path = "replay_status_tests.rs"]
mod replay_status_tests;

#[path = "replay_retry_tests.rs"]
mod replay_retry_tests;

struct Wake;
impl thalamus_core::CommandWakeSink for Wake {
    fn wake(&self, _command_id: &str) {}
}

/// A recording provider. Each request takes the next scripted status (200 when the
/// script is empty) and is recorded whatever it gets.
struct Provider {
    responses: Arc<Mutex<VecDeque<Vec<u8>>>>,
    port: u16,
    bodies: Arc<Mutex<Vec<Vec<u8>>>>,
    headers: Arc<Mutex<Vec<hyper::HeaderMap>>>,
    statuses: Arc<Mutex<VecDeque<u16>>>,
    eof_gate: Arc<Mutex<Option<tokio::sync::oneshot::Receiver<()>>>>,
    reject_connections: Arc<std::sync::atomic::AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

struct GatedProviderBody {
    data: Option<Bytes>,
    eof: tokio::sync::oneshot::Receiver<()>,
}

impl hyper::body::Body for GatedProviderBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
        if let Some(data) = self.data.take() {
            return std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(data))));
        }
        std::future::Future::poll(std::pin::Pin::new(&mut self.eof), cx).map(|_| None)
    }
}

async fn provider() -> Provider {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let headers = Arc::new(Mutex::new(Vec::new()));
    let observed_headers = headers.clone();
    let statuses = Arc::new(Mutex::new(VecDeque::new()));
    let eof_gate = Arc::new(Mutex::new(None));
    let response_gate = Arc::clone(&eof_gate);
    let reject_connections = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reject = Arc::clone(&reject_connections);
    let responses = Arc::new(Mutex::new(VecDeque::new()));
    let response_script = Arc::clone(&responses);
    let (seen, script) = (Arc::clone(&bodies), Arc::clone(&statuses));
    let task = tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            if reject.load(Ordering::SeqCst) {
                drop(stream);
                continue;
            }
            let (seen, script) = (Arc::clone(&seen), Arc::clone(&script));
            let observed_headers = observed_headers.clone();
            let response_gate = Arc::clone(&response_gate);
            let response_script = Arc::clone(&response_script);
            tokio::spawn(async move {
                let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                    let (seen, script) = (Arc::clone(&seen), Arc::clone(&script));
                    let observed_headers = observed_headers.clone();
                    let response_gate = Arc::clone(&response_gate);
                    let response_script = Arc::clone(&response_script);
                    async move {
                        observed_headers.lock().unwrap().push(req.headers().clone());
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        seen.lock().unwrap().push(body.to_vec());
                        let status = script.lock().unwrap().pop_front().unwrap_or(200);
                        // Script the pre-detector 200 + b"ok" reply with no content type.
                        const LEGACY_PLAIN_OK: u16 = 0;
                        let legacy_plain_ok = status == LEGACY_PLAIN_OK;
                        let response = if legacy_plain_ok {
                            b"ok".as_slice()
                        } else {
                            concat!(
                                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"claude-sonnet-5\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":1,\"output_tokens\":0}}}\n\n",
                                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
                                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":1}}\n\n",
                                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
                            ).as_bytes()
                        };
                        let response = response_script
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(|| response.to_vec());
                        let eof = response_gate.lock().unwrap().take();
                        let response_body = match eof {
                            Some(eof) => GatedProviderBody {
                                data: Some(Bytes::from(response)),
                                eof,
                            }
                            .boxed(),
                            None => Full::new(Bytes::from(response)).boxed(),
                        };
                        let response =
                            Response::builder().status(if legacy_plain_ok { 200 } else { status });
                        let response = if legacy_plain_ok {
                            response
                        } else {
                            response.header("content-type", "text/event-stream")
                        };
                        Ok::<_, Infallible>(response.body(response_body).unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Provider {
        responses,
        port,
        bodies,
        headers,
        statuses,
        eof_gate,
        reject_connections,
        task,
    }
}

struct Rig {
    reduce_stats: Arc<ReduceStats>,
    guidance: thalamus_core::proxy::GuidanceSlot,
    plugin_secret: String,
    dir: std::path::PathBuf,
    credentials:
        Arc<std::sync::RwLock<Option<Arc<thalamus_core::upstream_credential::GatewayCredentials>>>>,
    inner: Arc<super::LaneInner>,
    mc: Arc<FakeMc>,
    mids: Arc<MidStore>,
    usage: UsageStore,
    provider: Provider,
    proxy: tokio::task::JoinHandle<()>,
    port: u16,
    decision_log: DecisionLog,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.proxy.abort();
        self.provider.task.abort();
    }
}

async fn rig() -> Rig {
    rig_with_bundle(bundle()).await
}

async fn rig_with_bundle(selected_bundle: Value) -> Rig {
    let dir = thalamus_core::test_scratch_dir("step-lane");
    let mc = Arc::new(FakeMc {
        selected_bundle: Some(selected_bundle.clone()),
        ..FakeMc::default()
    });
    rig_in_dir(dir, selected_bundle, mc).await
}

async fn rig_in_dir(dir: std::path::PathBuf, selected_bundle: Value, mc: Arc<FakeMc>) -> Rig {
    std::fs::create_dir_all(&dir).unwrap();
    let descriptor = cortexkit_store_types::StorageDescriptor {
        module_id: "thalamus".into(),
        storage_namespace: "thalamus".into(),
        isolation: cortexkit_store_types::Isolation::Module,
        backend: cortexkit_store_types::StorageBackend::Sqlite {
            path: dir.join("store.db").to_string_lossy().into_owned(),
        },
    };
    let mids = Arc::new(MidStore::open(&descriptor).unwrap());
    let commands = Arc::new(DeferredCommandStore::from_shared(mids.shared_store()).unwrap());
    let usage = UsageStore::new();
    let reduce_stats = Arc::new(ReduceStats::default());
    let lane = StepLane::new(StepLaneConfig {
        reduce_stats: Arc::clone(&reduce_stats),
        transport: Arc::clone(&mc) as Arc<dyn StepTransport>,
        module_id: "magic-context".into(),
        mids: Arc::clone(&mids),
        usage_store: usage.clone(),
        commands: CommandIntegration {
            commands,
            wake: Arc::new(Wake),
            response_observations: ResponseObservationStore::new(),
        },
        expected_bundle: serde_json::from_value(selected_bundle).unwrap(),
        budgets: Budgets::default(),
    })
    .unwrap();
    let inner = Arc::clone(&lane.inner);
    let provider = provider().await;
    let upstream = Upstream::http_loopback(provider.port);
    let decision_log = DecisionLog::to_dir(dir.join("decisions"), "test");
    let credentials = Arc::new(std::sync::RwLock::new(None));
    let plugin_auth = thalamus_core::plugin_auth::PluginAuth::create(&dir).unwrap();
    let plugin_secret =
        std::fs::read_to_string(dir.join(thalamus_core::plugin_auth::PLUGIN_SECRET_FILE)).unwrap();
    let guidance = empty_guidance_slot();
    let state = ProxyState {
        plugin_auth,
        credentials: credentials.clone(),
        transform_required: true,
        channel2_ledger: Default::default(),
        upstream: upstream.clone(),
        client: build_upstream_client(&upstream),
        capture: CaptureSink::disabled(),
        failure: Arc::new(Mutex::new(FailureSink::open(dir.join("failure.json")))),
        pipeline: empty_pipeline_slot(),
        usage_store: Some(usage.clone()),
        instance_map: None,
        context_limit_tokens: thalamus_core::proxy::DEFAULT_CONTEXT_LIMIT_TOKENS,
        subagent_parse_miss: Default::default(),
        compaction_seen: Default::default(),
        compaction_observations: Default::default(),
        transcript_reads_before_compaction: Default::default(),
        transcript_reads_after_compaction: Default::default(),
        decision_log: decision_log.clone(),
        context_1m_seen: Default::default(),
        connection_semaphore: default_connection_semaphore(),
        guidance: Arc::clone(&guidance),
        reduce_sink: empty_reduce_sink_slot(),
        reduce_stats: Arc::clone(&reduce_stats),
        ingress_allocator: Arc::new(IngressAllocator::new()),
        codex: thalamus_core::proxy::empty_codex_route_slot(),
    };
    *state.pipeline.write().unwrap() = Some(Arc::new(TransformPipeline::new(Box::new(lane))));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(async move {
        let _ = run_listener(listener, state).await;
    });
    Rig {
        reduce_stats,
        guidance,
        plugin_secret,
        dir,
        credentials,
        inner,
        mc,
        mids,
        usage,
        provider,
        proxy,
        port,
        decision_log,
    }
}

const MAX_TOKENS: u64 = 1000;

#[tokio::test]
async fn warm_message_caches_forward_exactly_the_same_bytes_as_cold_caches() {
    let warm = rig().await;
    let cold = rig().await;
    let first = r#"{"role":"assistant","content":[{ "type":"thinking", "thinking":"x", "signature":"s\u0041" },{"type":"tool_use","id":"t","name":"read","input":{}}]}"#;
    let result = r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"result","unknown":1e+2}]}"#;
    let base = format!(r#"{{"role":"user","content":"start"}},{first},{result}"#);
    let scenarios = [
        format!("[{base}]"),
        format!("[{base}]"),
        format!(r#"[{base},{{"role":"user","content":"next"}}]"#),
        format!(
            r#"[{base},{{"role":"user","content":[{{"type":"text","text":"next","cache_control":{{"type":"ephemeral"}}}}]}}]"#
        ),
        format!(
            r#"[{{"role":"user","content":"start"}},{},{}]"#,
            first.replace("read", "edited"),
            result.replace("\"content\":\"result\"", "\"content\":\"changed\"")
        ),
    ];
    for messages in scenarios {
        *cold.inner.message_cache.lock().unwrap() = Default::default();
        let response = warm.turn(&messages).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let response = cold.turn(&messages).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_eq!(warm.forwarded_raw(), cold.forwarded_raw());
    }
    let malformed = format!(
        "[{}]",
        first.replace(
            "\"role\":\"assistant\"",
            "\"role\":\"assistant\",\"role\":\"assistant\""
        )
    );
    let count = warm.forwarded_raw().len();
    assert!(warm.turn(&malformed).await.starts_with("HTTP/1.1 503"));
    assert_eq!(warm.forwarded_raw().len(), count);
}

fn body(messages: &str) -> Vec<u8> {
    format!(
        r#"{{"model":"claude-sonnet-5","max_tokens":{MAX_TOKENS},"system":[{{"type":"text","text":"Primary working directory: /w/p"}}],"messages":{messages}}}"#
    )
    .into_bytes()
}

impl Rig {
    async fn decision_rows(&self, count: usize) -> Vec<Value> {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let rows: Vec<Value> = std::fs::read_to_string(self.decision_log.path().unwrap())
                    .unwrap_or_default()
                    .lines()
                    .filter_map(|line| serde_json::from_str(line).ok())
                    .collect();
                if rows.len() >= count {
                    return rows;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("decision writer drained")
    }
    async fn post(&self, path: &str, body: &[u8]) -> String {
        let headers = if path.starts_with("/thalamus/v1/") {
            format!("x-thalamus-plugin-secret: {}\r\n", self.plugin_secret)
        } else {
            String::new()
        };
        self.post_headers(path, body, &headers).await
    }

    async fn post_headers(&self, path: &str, body: &[u8], headers: &str) -> String {
        let mut client = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: api.anthropic.com\r\n\
             X-Claude-Code-Session-Id: step-session\r\nContent-Type: application/json\r\n\
             {headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body).await.unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), client.read_to_end(&mut response))
            .await
            .expect("the proxy answered")
            .unwrap();
        String::from_utf8_lossy(&response).into_owned()
    }

    async fn turn(&self, messages: &str) -> String {
        let response = self.post("/v1/messages", &body(messages)).await;
        // HTTP EOF precedes the detached completion transaction. Ordinary turns need
        // its durable evidence before appending an assistant or reopening the store.
        // Wait only for this turn's newest row, not an earlier deliberately live send.
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        if self.inner.ledger.head(&key).unwrap().is_some() {
            let scope = self.inner.ledger.current_scope("/w/p", &key).unwrap();
            let rows = {
                let held = self.inner.ledger.hold(scope).await.unwrap();
                held.actor().completions().unwrap()
            };
            if let Some(row) = rows.last() {
                // Synthetic and reconciled rows have no live completion writer.
                if super::turn::completion::live_request_ids().contains(&row.request_id) {
                    super::turn::completion::wait_for_terminal(&row.request_id).await;
                }
            }
        }
        response
    }

    async fn sources(&self) -> Vec<thalamus_core::mid::cc_step_state::SourceMessage> {
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        let scope = self.inner.ledger.current_scope("/w/p", &key).unwrap();
        self.inner
            .ledger
            .hold(scope)
            .await
            .unwrap()
            .actor()
            .sources()
            .unwrap()
    }

    async fn cut_record(&self) -> Value {
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        let scope = self.inner.ledger.current_scope("/w/p", &key).unwrap();
        let held = self.inner.ledger.hold(scope).await.unwrap();
        let journal =
            thalamus_core::hook_cut::CutJournal::from_shared(self.mids.shared_store()).unwrap();
        serde_json::to_value(journal.load(&held.actor()).unwrap()).unwrap()
    }

    async fn hook_outcomes(&self) -> Vec<thalamus_core::mid::cc_step_state::MessageOutcome> {
        self.hook_records()
            .await
            .into_iter()
            .filter_map(|step| step.answer.map(|answer| answer.outcome))
            .collect()
    }

    async fn hook_records(&self) -> Vec<thalamus_core::mid::cc_step_state::StepRecord> {
        let key = self
            .mids
            .current_conversation_key("step-session", None)
            .unwrap();
        let scope = self.inner.ledger.current_scope("/w/p", &key).unwrap();
        self.inner
            .ledger
            .hold(scope)
            .await
            .unwrap()
            .actor()
            .steps()
            .unwrap()
    }

    fn forwarded(&self) -> Vec<Value> {
        self.provider
            .bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| serde_json::from_slice(body).unwrap())
            .collect()
    }

    fn forwarded_raw(&self) -> Vec<String> {
        self.provider
            .bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| String::from_utf8(body.clone()).unwrap())
            .collect()
    }
}

fn texts(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| match &message["content"] {
            Value::String(text) => text.clone(),
            Value::Array(blocks) => blocks
                .iter()
                .filter_map(|block| block["text"].as_str())
                .collect::<Vec<_>>()
                .join("|"),
            _ => String::new(),
        })
        .collect()
}

const ASSISTANT_TOOL_TURN: &str = r#"[{"role":"assistant","content":[{"type":"thinking","thinking":"private","signature":"signed"},{"type":"text","text":"reading"},{"type":"tool_use","id":"call-1","name":"Read","input":{"file_path":"source.rs"}},{"type":"text","text":"now"}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"source bytes"}]}]"#;

// A media-only prompt has no text for a pre_user hook to tag. Completing its response
// cleanly provides the evidence needed to tag the next single newly admitted reply.
async fn prime_assistant(rig: &Rig, messages: &str) -> String {
    const PROMPT: &str = r#"[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}}]}]"#;
    assert!(rig.turn(PROMPT).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        freshness_tests::terminal(rig).await.state,
        thalamus_core::mid::cc_step_state::CompletionState::Clean
    );
    rig.provider.bodies.lock().unwrap().clear();
    format!(
        "{},{}",
        PROMPT.trim_end_matches(']'),
        messages.trim_start_matches('[')
    )
}

async fn admission_messages(rig: &Rig, message: &str) -> (String, usize) {
    let value: Value = serde_json::from_str(message).unwrap();
    if value["role"] == "assistant" {
        return (prime_assistant(rig, &format!("[{message}]")).await, 1);
    }
    let calls: Vec<Value> = value["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .map(|block| json!({"type": "tool_use", "id": block["tool_use_id"], "name": "Read", "input": {}}))
        .collect();
    if calls.is_empty() {
        (format!("[{message}]"), 0)
    } else {
        let assistant = json!({"role": "assistant", "content": calls});
        (format!("[{assistant},{message}]"), 1)
    }
}

async fn assert_applicator_refusal(
    message: &str,
    part: &str,
    ops: Value,
    reason: super::render::ApplicatorRefusal,
    parts: &[&str],
) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        rig.mc.empty_hooks.store(true, Ordering::SeqCst);
        rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
        rig.mc.refuse_unavailable.store(true, Ordering::SeqCst);
        rig.mc.hook_ops.lock().unwrap().insert(part.into(), ops);
        if part == "t2" {
            // A valid first subject must roll back with the refused second subject.
            rig.mc.hook_ops.lock().unwrap().insert(
                "t1".into(),
                json!([{"op":"prepend","block":0,"text":"§1§ "}]),
            );
        }
        let (messages, index) = admission_messages(&rig, message).await;
        let response = rig.turn(&messages).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        let sources = rig.sources().await;
        let records = rig.hook_records().await;
        let record = records
            .iter()
            .find(|record| record.fence.source_mid == sources[index].mid)
            .unwrap();
        assert_eq!(record.format, 2);
        assert_eq!(record.fence.parts, parts);
        assert_eq!(
            record.answer.as_ref().unwrap().outcome,
            thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable {
                reason: reason.reason().into()
            }
        );
        assert_eq!(
            record.served.as_ref().unwrap().bytes.as_bytes(),
            sources[index].ingest
        );
        assert_eq!(sources[index].ingest, message.as_bytes());
        let forwarded =
            crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
        assert_eq!(forwarded[index].raw().get(), message);
        let expected = if part == "t2" {
            json!([
                {"subject_mid":sources[index].mid,"hook":"post_tool","subject_part":"t1"},
                {"subject_mid":sources[index].mid,"hook":"post_tool","subject_part":"t2"}
            ])
        } else {
            json!([{"subject_mid":sources[index].mid,"hook":part}])
        };
        let reports: Vec<Value> = rig
            .mc
            .hooks
            .lock()
            .unwrap()
            .iter()
            .chain(rig.mc.statuses.lock().unwrap().iter())
            .filter_map(|call| call.get("unserved_subjects").cloned())
            .collect();
        assert_eq!(
            reports,
            vec![expected],
            "every subject of an applicator refusal is reported once at freeze"
        );
        assert!(record.reported);
        let hooks = rig.mc.hooks.lock().unwrap().len();
        assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
        assert_eq!(
            rig.mc.hooks.lock().unwrap().len(),
            hooks,
            "refused messages are never re-hooked"
        );
        assert_eq!(rig.hook_records().await, records);
    })
    .await
    .expect("applicator refusal turn completed");
}

#[tokio::test]
async fn applicator_refuses_append() {
    assert_applicator_refusal(
        r#"{"role":"user","content":"raw\u0041"}"#,
        "pre_user",
        json!([{"op":"append","block":0,"text":"§1§ "}]),
        super::render::ApplicatorRefusal::Append,
        &["user"],
    )
    .await;
}

#[tokio::test]
async fn applicator_refuses_replace() {
    assert_applicator_refusal(
        r#"{"role":"user","content":"raw\u0041"}"#,
        "pre_user",
        json!([{"op":"replace","block":0,"value":"§1§ "}]),
        super::render::ApplicatorRefusal::Replace,
        &["user"],
    )
    .await;
}

#[tokio::test]
async fn applicator_refuses_non_fresh_assistant_and_reports_unserved() {
    let rig = rig().await;
    let message = r#"{ "role" : "assistant", "content" : [{"type":"thinking","thinking":"private","signature":"signed"},{"type":"text","text":"old reply"}] }"#;
    let messages = format!(r#"[{message},{{"role":"user","content":"next"}}]"#);
    let response = rig.turn(&messages).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let sources = rig.sources().await;
    let records = rig.hook_records().await;
    let record = records
        .iter()
        .find(|record| record.fence.source_mid == sources[0].mid)
        .expect("non-fresh assistant was offered");
    assert_eq!(record.fence.parts, ["assistant"]);
    assert_eq!(
        record.answer.as_ref().unwrap().outcome,
        thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable {
            reason: "applicator_refused:not_fresh".into()
        }
    );
    assert_eq!(
        record.served.as_ref().unwrap().bytes.as_bytes(),
        message.as_bytes()
    );
    assert_eq!(sources[0].ingest, message.as_bytes());
    let forwarded =
        crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
    assert_eq!(forwarded[0].raw().get(), message);
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0]["hook"], "post_assistant");
    assert_eq!(hooks[1]["hook"], "pre_user");
    assert_eq!(
        hooks[1]["unserved_subjects"],
        json!([
            {"subject_mid": sources[0].mid, "hook": "post_assistant"}
        ])
    );
    assert!(record.reported);
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(*rig.mc.hooks.lock().unwrap(), hooks);
    assert_eq!(rig.hook_records().await, records);
}

#[tokio::test]
async fn non_fresh_assistant_empty_or_pass_is_applied_untagged() {
    for pass in [false, true] {
        let rig = rig().await;
        rig.mc.empty_hooks.store(!pass, Ordering::SeqCst);
        rig.mc.pass_hooks.store(pass, Ordering::SeqCst);
        let messages = r#"[{"role":"assistant","content":"old reply"}]"#;
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        let hooks = rig.mc.hooks.lock().unwrap().clone();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0]["hook"], "post_assistant");
        let records = rig.hook_records().await;
        assert_eq!(records.len(), 1);
        let thalamus_core::mid::cc_step_state::MessageOutcome::Applied(outcomes) =
            &records[0].answer.as_ref().unwrap().outcome
        else {
            panic!("empty or pass must not be refused")
        };
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].part, "assistant");
        assert_eq!(outcomes[0].operations, b"[]");
        let forwarded =
            crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
        assert_eq!(
            forwarded[0].raw().get(),
            r#"{"role":"assistant","content":"old reply"}"#
        );
        assert!(rig
            .mc
            .statuses
            .lock()
            .unwrap()
            .iter()
            .all(|status| status.get("unserved_subjects").is_none()));
    }
}

#[tokio::test]
async fn applicator_refuses_second_op_on_one_subject() {
    assert_applicator_refusal(
        r#"{"role":"user","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}"#,
        "pre_user",
        json!([{"op":"prepend","block":0,"text":"§1§ "},{"op":"prepend","block":0,"text":"§2§ "}]),
        super::render::ApplicatorRefusal::SecondOp,
        &["user"],
    )
    .await;
}

#[tokio::test]
async fn applicator_bad_second_op_discards_all_edits_and_burns_all_subjects() {
    assert_applicator_refusal(
        r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"one"},{"type":"tool_result","tool_use_id":"t2","content":[{"type":"text","text":"first"},{"type":"text","text":"later"}]}]}"#,
        "t2",
        json!([{"op":"prepend","block":0,"text":"§2§ "},{"op":"append","block":1,"text":"§3§ "}]),
        super::render::ApplicatorRefusal::Append,
        &["t1", "t2"],
    ).await;
}

#[tokio::test]
async fn applicator_refuses_later_tool_result_text_and_rolls_back_whole_message() {
    assert_applicator_refusal(r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"one"},{"type":"tool_result","tool_use_id":"t2","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}},{"type":"text","text":"first"},{"type":"text","text":"later"}]}]}"#, "t2",
        json!([{"op":"prepend","block":1,"text":"§2§ "}]), super::render::ApplicatorRefusal::LaterToolResultText, &["t1", "t2"]).await;
}

#[tokio::test]
async fn applicator_refuses_text_before_later_signature() {
    for signed in [
        r#"{"type":"thinking","thinking":"private","signature":"signed\u0041"}"#,
        r#"{"type":"redacted_thinking","data":"opaque"}"#,
    ] {
        let message = format!(
            r#"{{"role":"assistant","content":[{{"type":"text","text":"before"}},{signed},{{"type":"text","text":"after"}}]}}"#
        );
        assert_applicator_refusal(
            &message,
            "post_assistant",
            json!([{"op":"prepend","block":0,"text":"§1§ "}]),
            super::render::ApplicatorRefusal::BeforeSignature,
            &["assistant"],
        )
        .await;
        assert_applicator_refusal(
            &message,
            "post_assistant",
            json!([{"op":"prepend","block":1,"text":"§2§ "},{"op":"prepend","block":0,"text":"§1§ "}]),
            super::render::ApplicatorRefusal::BeforeSignature,
            &["assistant"],
        )
        .await;
    }
}

#[tokio::test]
async fn applicator_refuses_noncanonical_tag() {
    for text in [
        "prefix ",
        "§01§ ",
        "§+1§ ",
        "§-1§ ",
        "§18446744073709551616§ ",
        "§1§",
        "§1§  ",
        "§1§\n",
    ] {
        assert_applicator_refusal(
            r#"{"role":"user","content":"raw\u0041"}"#,
            "pre_user",
            json!([{"op":"prepend","block":0,"text":text}]),
            super::render::ApplicatorRefusal::InvalidTag,
            &["user"],
        )
        .await;
    }
}

#[tokio::test]
async fn out_of_range_hook_index_is_contract_failure_not_applicator_refusal() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for refuse in [false, true] {
            for message in [r#"{"role":"user","content":"text"}"#, r#"{"role":"assistant","content":[{"type":"thinking","thinking":"private","signature":"signed"}]}"#, r#"{"role":"assistant","content":[{"type":"redacted_thinking","data":"opaque"}]}"#, r#"{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Read","input":{"path":"private"}}]}"#] {
                let rig = rig().await;
                rig.mc.refuse_unavailable.store(refuse, Ordering::SeqCst);
                let hook = if message.contains("assistant") { "post_assistant" } else { "pre_user" };
                let refuses_call = refuse && hook != "post_assistant";
                rig.mc.hook_ops.lock().unwrap().insert(hook.into(), json!([{"op":"prepend","block":99,"text":"§1§ "}]));
                let messages = if message.contains("tool_use") {
                    format!(r#"[{message},{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t1","content":"result"}}]}}]"#)
                } else {
                    format!("[{message}]")
                };
                let (messages, index) = if hook == "post_assistant" {
                    (prime_assistant(&rig, &messages).await, 1)
                } else { (messages, 0) };
                let response = rig.turn(&messages).await;
                assert!(response.starts_with(if refuses_call { "HTTP/1.1 503" } else { "HTTP/1.1 200" }), "{message}, refuse={refuse}: {response}; {:?}", rig.decision_rows(1).await);
                if refuses_call {
                    assert!(rig.forwarded_raw().is_empty());
                    assert!(rig.hook_records().await.iter().all(|record| record.answer.is_none()));
                } else {
                    let records = rig.hook_records().await;
                    let record = &records[0];
                    let thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable { reason } = &record.answer.as_ref().unwrap().outcome else { panic!("contract failure must freeze unavailable") };
                    assert!(reason.contains("disallowed_hook_answer"), "{reason}");
                    assert!(!reason.starts_with("applicator_refused:"));
                    assert!(record.served.is_none());
                    let forwarded = crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
                    assert_eq!(forwarded[index].raw().get(), message);
                }
            }
        }
    }).await.expect("contract failure turns completed");
}

#[tokio::test]
async fn applicator_freezes_vector_splices_before_forwarding() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let vectors: Vec<crate::cc_step_codec::tests::AdmissionTagVector> =
            serde_json::from_str(include_str!("../cc_step_codec/vectors/admission-tags.json"))
                .unwrap();
        for vector in vectors {
            let message = vector.raw_message.as_str();
            let value: Value = serde_json::from_str(message).unwrap();
            let specs = super::render::subjects(&value, |_| Some("Read".into()));
            let mut hooks: HashMap<String, Vec<Value>> = HashMap::new();
            for (native, number) in vector.edits().unwrap() {
                let (spec, block) = specs
                    .iter()
                    .find_map(|spec| {
                        spec.paths.iter().enumerate().find_map(|(block, path)| {
                            let index = match path.get(1) {
                                Some(super::render::Step::Index(index)) => *index,
                                _ => 0,
                            };
                            (index == native).then_some((spec, block))
                        })
                    })
                    .unwrap();
                let key = if spec.tool.is_some() {
                    spec.part.as_str()
                } else if spec.part == "user" {
                    "pre_user"
                } else {
                    "post_assistant"
                };
                hooks
                    .entry(key.into())
                    .or_default()
                    .push(json!({"op":"prepend","block":block,"text":format!("§{number}§ ")}));
            }
            let rig = rig().await;
            rig.mc.empty_hooks.store(true, Ordering::SeqCst);
            rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
            rig.mc
                .hook_ops
                .lock()
                .unwrap()
                .extend(hooks.into_iter().map(|(key, ops)| (key, json!(ops))));
            let (messages, index) = admission_messages(&rig, message).await;
            let response = rig.turn(&messages).await;
            assert!(
                response.starts_with("HTTP/1.1 200"),
                "{}: {response}",
                vector.name
            );
            let sources = rig.sources().await;
            let records = rig.hook_records().await;
            let record = records
                .iter()
                .find(|record| record.fence.source_mid == sources[index].mid)
                .unwrap();
            assert_eq!(record.format, 2);
            assert!(matches!(
                record.answer.as_ref().unwrap().outcome,
                thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
            ));
            let served = record.served.as_ref().unwrap();
            assert_eq!(served.bytes, vector.expected, "{}", vector.name);
            assert_eq!(
                served.digest,
                thalamus_core::mid::cc_step_state::ServedMessage::digest_for(
                    &sources[index].mid,
                    served.bytes.as_bytes()
                )
            );
            assert_eq!(sources[index].ingest, message.as_bytes());
            let forwarded =
                crate::cc_step_codec::ingest_request(rig.forwarded_raw()[0].as_bytes()).unwrap();
            assert_eq!(
                forwarded[index].raw().get(),
                served.bytes,
                "{}",
                vector.name
            );
        }
    })
    .await
    .expect("vector applicator turns completed");
}

#[tokio::test]
async fn format2_served_replay_fences_corrupt_records() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for warm in [false, true] {
            for corruption in ["missing", "digest", "role", "json"] {
                let rig = rig().await;
                let messages = r#"[{"role":"user","content":"original"}]"#;
                assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
                let mut record = rig.hook_records().await.remove(0);
                match corruption {
                    "missing" => record.served = None,
                    "digest" => record.served.as_mut().unwrap().digest = "wrong".into(),
                    "role" | "json" => {
                        let bytes = if corruption == "role" {
                            r#"{"role":"assistant","content":"wrong role"}"#
                        } else {
                            "invalid JSON"
                        };
                        record.served =
                            Some(thalamus_core::mid::cc_step_state::ServedMessage::new(
                                &record.fence.source_mid,
                                bytes.into(),
                            ));
                    }
                    _ => unreachable!(),
                }
                rig.mids
                    .shared_store()
                    .with_conn(|conn| {
                        conn.execute(
                            "UPDATE cc_step_record SET record_json = ?1 WHERE source_mid = ?2",
                            [
                                serde_json::to_string(&record).unwrap(),
                                record.fence.source_mid.clone(),
                            ],
                        )?;
                        Ok(())
                    })
                    .unwrap();
                if !warm {
                    rig.inner.verified_served.lock().unwrap().clear();
                }
                let response = rig.turn(messages).await;
                assert!(
                    response.starts_with("HTTP/1.1 503"),
                    "{corruption}: {response}"
                );
                assert_eq!(
                    rig.forwarded_raw().len(),
                    1,
                    "{corruption}: corrupt replay never forwards"
                );
                assert_eq!(
                    rig.mc.hooks.lock().unwrap().len(),
                    1,
                    "no repair by re-hooking"
                );
            }
        }
    })
    .await
    .expect("corrupt replay turns completed");
}

fn replace_step_record(rig: &Rig, record: &thalamus_core::mid::cc_step_state::StepRecord) {
    rig.mids
        .shared_store()
        .with_conn(|conn| {
            let changed = conn.execute(
                "UPDATE cc_step_record SET record_json = ?1 WHERE source_mid = ?2",
                [
                    serde_json::to_string(record).unwrap(),
                    record.fence.source_mid.clone(),
                ],
            )?;
            assert_eq!(changed, 1);
            Ok(())
        })
        .unwrap();
}

async fn assert_served_swap_fences(warm: bool, replace_digest: bool) {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let messages = r#"[{"role":"user","content":"original"},{"role":"assistant","content":"reply"},{"role":"user","content":"another"}]"#;
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        let records = rig.hook_records().await;
        let sources = rig.sources().await;
        let mut record = records.iter().find(|record| record.fence.source_mid == sources[0].mid).unwrap().clone();
        let donor = records.iter().find(|record| record.fence.source_mid == sources[2].mid).unwrap();
        let original = record.served.as_ref().unwrap().clone();
        let cached = rig.inner.verified_served.lock().unwrap()[&record.fence.source_mid]
            .bytes.clone();
        assert_eq!(cached.get(), original.bytes);
        assert_ne!(original.bytes, donor.served.as_ref().unwrap().bytes);
        record.served.as_mut().unwrap().bytes = donor.served.as_ref().unwrap().bytes.clone();
        if replace_digest {
            record.served.as_mut().unwrap().digest = donor.served.as_ref().unwrap().digest.clone();
        }
        replace_step_record(&rig, &record);
        if !warm {
            rig.inner.verified_served.lock().unwrap().clear();
        }
        let hooks = rig.mc.hooks.lock().unwrap().len();
        let response = rig.turn(messages).await;
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(response.contains("overloaded_error"), "{response}");
        assert!(response.contains("Retry later. (raw_only_fence)"), "{response}");
        assert_eq!(rig.forwarded_raw().len(), 1, "corrupt replay must not dispatch");
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), hooks, "no repair by re-hooking");
        if warm {
            assert!(Arc::ptr_eq(&cached, &rig.inner.verified_served.lock().unwrap()[&record.fence.source_mid].bytes));
        }
    }).await.expect("served swap turns completed");
}

#[tokio::test]
async fn format2_cold_same_role_bytes_and_digest_swap_fences() {
    assert_served_swap_fences(false, true).await;
}

#[tokio::test]
async fn format2_warm_changed_bytes_with_original_digest_fences() {
    assert_served_swap_fences(true, false).await;
}

#[tokio::test]
async fn format2_warm_same_role_bytes_and_digest_swap_fences() {
    assert_served_swap_fences(true, true).await;
}

#[tokio::test]
async fn format2_warm_changed_digest_with_original_bytes_fences() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let messages = r#"[{"role":"user","content":"original"}]"#;
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        let mut record = rig.hook_records().await.remove(0);
        record.served.as_mut().unwrap().digest = "wrong".into();
        replace_step_record(&rig, &record);
        let response = rig.turn(messages).await;
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert_eq!(
            rig.forwarded_raw().len(),
            1,
            "corrupt replay must not dispatch"
        );
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
    })
    .await
    .expect("digest tamper turns completed");
}

#[tokio::test]
async fn format2_replay_uses_verified_buffer_without_reading_ops() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let messages = r#"[{"role":"user","content":"literal \u00e9 and \ud83d\ude80"}]"#;
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        let mut record = rig.hook_records().await.remove(0);
        let served = record.served.as_ref().unwrap().bytes.clone();
        let thalamus_core::mid::cc_step_state::MessageOutcome::Applied(subjects) =
            &mut record.answer.as_mut().unwrap().outcome
        else {
            panic!("expected Applied")
        };
        // Opaque operations must never be decoded or re-applied once served bytes exist.
        subjects[0].operations = b"not JSON".to_vec();
        replace_step_record(&rig, &record);
        rig.inner.verified_served.lock().unwrap().clear();
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        let cached = rig.inner.verified_served.lock().unwrap()[&record.fence.source_mid]
            .bytes
            .clone();
        assert_eq!(cached.get(), served);
        assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
        assert!(Arc::ptr_eq(
            &cached,
            &rig.inner.verified_served.lock().unwrap()[&record.fence.source_mid].bytes
        ));
        for body in rig.forwarded_raw() {
            let envelope: HashMap<String, Box<serde_json::value::RawValue>> =
                serde_json::from_str(&body).unwrap();
            let messages: Vec<Box<serde_json::value::RawValue>> =
                serde_json::from_str(envelope["messages"].get()).unwrap();
            let normalized = crate::cc_step_codec::IngestMessage::from_raw(&messages[0]).unwrap();
            assert_eq!(normalized.raw().get(), served, "{body}");
        }
        assert_eq!(
            rig.mc.hooks.lock().unwrap().len(),
            1,
            "splice runs only at admission"
        );
    })
    .await
    .expect("verified buffer replay turns completed");
}

#[tokio::test]
async fn post_assistant_pairs_tool_results_and_replays_edits() {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    let messages = prime_assistant(&rig, ASSISTANT_TOOL_TURN).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let outcomes = rig.hook_outcomes().await;
    assert!(
        outcomes.iter().all(|outcome| matches!(
            outcome,
            thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
        )),
        "both hooks must pass, not freeze unavailable: {outcomes:?}"
    );
    assert_eq!(outcomes.len(), 2);
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0]["hook"], "post_assistant");
    assert_eq!(hooks[0]["blocks"], json!(["reading", "now"]));
    assert_eq!(hooks[1]["hook"], "post_tool");
    assert_eq!(hooks[1]["blocks"], json!(["source bytes"]));
    assert_eq!(hooks[0]["lineage_id"], hooks[1]["lineage_id"]);
    let forwarded = rig.forwarded();
    let content = &forwarded[0]["messages"][1]["content"];
    assert_eq!(content[1]["text"], "§1§ reading");
    assert_eq!(content[3]["text"], "now");
    assert_eq!(content[0], hooks[0]["message"]["content"][0]);
    assert_eq!(content[2], hooks[0]["message"]["content"][2]);
    assert_eq!(
        forwarded[0]["messages"][2]["content"][0]["content"],
        "§2§ source bytes"
    );
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(rig.mc.hooks.lock().unwrap().as_slice(), hooks.as_slice());
    assert_eq!(rig.forwarded_raw()[0], rig.forwarded_raw()[1]);
}

#[tokio::test]
async fn post_assistant_order_is_per_message() {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    let messages = r#"[{"role":"assistant","content":[{"type":"text","text":"first"},{"type":"tool_use","id":"call-1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"one"}]},{"role":"assistant","content":[{"type":"text","text":"second"},{"type":"tool_use","id":"call-2","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-2","content":"two"}]}]"#;
    let messages = prime_assistant(&rig, messages).await;
    let value: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(&messages).unwrap();
    let first = format!(
        "[{}]",
        value[..3]
            .iter()
            .map(|raw| raw.get())
            .collect::<Vec<_>>()
            .join(",")
    );
    assert!(rig.turn(&first).await.starts_with("HTTP/1.1 200"));
    freshness_tests::terminal(&rig).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    let order: Vec<_> = hooks
        .iter()
        .map(|hook| (hook["hook"].clone(), hook["subject_ordinal"].clone()))
        .collect();
    assert_eq!(
        order,
        vec![
            (json!("post_assistant"), json!(1)),
            (json!("post_tool"), json!(2)),
            (json!("post_assistant"), json!(3)),
            (json!("post_tool"), json!(4)),
        ]
    );
    assert_eq!(hooks[1]["tool_call_id"], "call-1");
    assert_eq!(hooks[3]["tool_call_id"], "call-2");
    let outcomes = rig.hook_outcomes().await;
    assert_eq!(outcomes.len(), 4);
    assert!(outcomes.iter().all(|outcome| matches!(
        outcome,
        thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
    )));
}

const BULK_TOOL_TURNS: &str = r#"[{"role":"assistant","content":[{"type":"thinking","thinking":"private","signature":"signed"},{"type":"text","text":"first"},{"type":"tool_use","id":"bulk-1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"bulk-1","content":"one"}]},{"role":"assistant","content":[{"type":"tool_use","id":"bulk-2","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"bulk-2","content":"two"}]},{"role":"assistant","content":[{"type":"text","text":"third"},{"type":"tool_use","id":"bulk-3","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"bulk-3","content":"three"}]}]"#;

async fn assert_bulk_assistant_pairing(rig: &Rig, messages: &str, first_ordinal: u64) {
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    let response = rig.turn(messages).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    let order: Vec<_> = hooks
        .iter()
        .map(|hook| (hook["hook"].clone(), hook["subject_ordinal"].clone()))
        .collect();
    assert_eq!(
        order,
        (0..6)
            .map(|index| (
                json!(if index % 2 == 0 {
                    "post_assistant"
                } else {
                    "post_tool"
                }),
                json!(first_ordinal + index)
            ))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        hooks[2]["blocks"],
        json!([]),
        "tool-only assistant is offered"
    );
    for (index, hook) in hooks.iter().enumerate().filter(|(index, _)| index % 2 == 1) {
        assert_eq!(hook["tool_call_id"], format!("bulk-{}", index / 2 + 1));
    }
    let outcomes = rig.hook_outcomes().await;
    assert!(outcomes.len() >= 6);
    assert!(
        outcomes.iter().all(|outcome| matches!(
            outcome,
            thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
        )),
        "pairing must not refuse any tool result: {outcomes:?}"
    );
}

#[tokio::test]
async fn first_managed_turn_offers_every_assistant_before_tool_results() {
    let rig = rig().await;
    assert_bulk_assistant_pairing(&rig, BULK_TOOL_TURNS, 0).await;
}

#[tokio::test]
async fn retained_prefix_fork_offers_every_tail_assistant_before_tool_results() {
    let rig = rig().await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    assert!(rig
        .turn(r#"[{"role":"user","content":"retained"},{"role":"user","content":"old tail"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let parent_lineage = rig.mc.statuses.lock().unwrap()[0]["lineage_id"].clone();
    rig.mc.hooks.lock().unwrap().clear();
    let messages = format!(
        r#"[{{"role":"user","content":"retained"}},{}"#,
        BULK_TOOL_TURNS.trim_start_matches('[')
    );
    assert_bulk_assistant_pairing(&rig, &messages, 1).await;
    let statuses = rig.mc.statuses.lock().unwrap();
    let fork = statuses.last().unwrap();
    assert_ne!(fork["lineage_id"], parent_lineage);
    assert_eq!(
        fork["descends_from"],
        json!({"lineage_id": parent_lineage, "through_ordinal": 0})
    );
}

#[tokio::test]
async fn post_assistant_empty_subject_still_pairs_tool_results() {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    let messages = r#"[{"role":"assistant","content":[{"type":"thinking","thinking":"private","signature":"signed"},{"type":"tool_use","id":"call-1","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"source bytes"}]}]"#;
    let messages = prime_assistant(&rig, messages).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    assert_eq!(hooks.len(), 2);
    assert_eq!(hooks[0]["hook"], "post_assistant");
    assert_eq!(hooks[0]["blocks"], json!([]));
    assert_eq!(hooks[1]["hook"], "post_tool");
    let outcomes = rig.hook_outcomes().await;
    assert_eq!(outcomes.len(), 2);
    assert!(outcomes.iter().all(|outcome| matches!(
        outcome,
        thalamus_core::mid::cc_step_state::MessageOutcome::Applied(_)
    )));
    let original: Value = serde_json::from_str(&messages).unwrap();
    assert_eq!(rig.forwarded()[0]["messages"][1], original[1]);
    assert_eq!(
        rig.forwarded()[0]["messages"][2]["content"][0]["content"],
        "§2§ source bytes"
    );
}

#[tokio::test]
async fn post_assistant_frozen_outcomes_survive_restart() {
    let mut rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    let messages = prime_assistant(&rig, ASSISTANT_TOOL_TURN).await;
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let hooks = rig.mc.hooks.lock().unwrap().clone();
    assert_eq!(hooks.len(), 2);
    let bytes = rig.forwarded_raw()[0].clone();
    let outcomes = rig.hook_outcomes().await;
    // Response EOF does not join the completion writer, which retains the store
    // lease. Drain it before reopening the same store in this process.
    completion_tests::completed(&rig).await;
    let dir = rig.dir.clone();
    let mc = Arc::clone(&rig.mc);
    rig.proxy.abort();
    rig.provider.task.abort();
    let _ = (&mut rig.proxy).await;
    let _ = (&mut rig.provider.task).await;
    drop(rig);
    // Reopen SQLite and build a new lane and proxy, without retaining any client,
    // actor, or message cache from the old gateway.
    let restarted = rig_in_dir(dir, bundle(), mc).await;
    assert!(restarted.turn(&messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(restarted.mc.setups.load(Ordering::SeqCst), 2);
    assert_eq!(
        restarted.mc.hooks.lock().unwrap().as_slice(),
        hooks.as_slice()
    );
    assert_eq!(restarted.hook_outcomes().await, outcomes);
    assert_eq!(restarted.forwarded_raw()[0], bytes);
}

#[tokio::test]
async fn identity_serves_source_bytes_and_tracks_version_through_replay_and_fold() {
    let rig = rig().await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.push(StepScript::Identity);
    let first = r#"[{ "role" : "user", "content" : "raw\u0041", "provider_extra": 1e+2 },{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]"#;
    let response = rig.turn(first).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    #[derive(serde::Deserialize)]
    struct Messages {
        messages: Vec<Box<serde_json::value::RawValue>>,
    }
    let expected: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(first).unwrap();
    let forwarded: Messages = serde_json::from_str(&rig.forwarded_raw()[0]).unwrap();
    assert_eq!(forwarded.messages.len(), expected.len());
    for (actual, expected) in forwarded.messages.iter().zip(&expected) {
        assert_eq!(
            actual.get().as_bytes(),
            expected.get().as_bytes(),
            "identity changed source bytes"
        );
    }
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    assert_eq!(rig.forwarded_raw()[0], rig.forwarded_raw()[1]);
    let append = r#"[{ "role" : "user", "content" : "raw\u0041", "provider_extra": 1e+2 },{"role":"assistant","content":"reply"},{"role":"user","content":"next"},{"role":"assistant","content":"more"}]"#;
    assert!(rig.turn(append).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.mc.statuses.lock().unwrap().last().unwrap()["last_applied"]["version"],
        2
    );
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key
    );
    rig.mc.down.store(true, Ordering::SeqCst);
    let response = rig.turn(first).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        rig.forwarded_raw()[0],
        rig.forwarded_raw()[3],
        "identity must remain pinned for a source prefix during an outage"
    );
    rig.mc.down.store(false, Ordering::SeqCst);
    rig.mc.push(StepScript::Fold);
    let extended = r#"[{ "role" : "user", "content" : "raw\u0041", "provider_extra": 1e+2 },{"role":"assistant","content":"reply"},{"role":"user","content":"next"},{"role":"assistant","content":"more"},{"role":"user","content":"fold now"}]"#;
    let response = rig.turn(extended).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        texts(rig.forwarded().last().unwrap()),
        vec!["folded", "reply", "next", "more", "fold now"]
    );
}

#[tokio::test]
async fn a_head_covering_message_zero_keeps_source_lineage_on_append() {
    let rig = rig().await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    let source = r#"{ "role" : "user", "content" : [{"type":"text","text":"raw\u0041"},{"type":"text","text":"last part"}], "provider_extra": 1e+2 }"#;
    rig.mc.push(StepScript::HeadWithSource(source.into()));
    let first = format!(r#"[{source},{{"role":"assistant","content":"reply"}}]"#);
    let response = rig.turn(&first).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let first_mid = rig.mc.mid(0);
    assert_eq!(
        texts(&rig.forwarded()[0]),
        vec!["managed head", "rawA|last part", "reply"]
    );
    let append = format!(
        r#"[{source},{{"role":"assistant","content":"reply"}},{{"role":"user","content":"next"}},{{"role":"assistant","content":"more"}}]"#
    );
    let response = rig.turn(&append).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key,
        "a served head must not replace the source fingerprint used for append classification"
    );
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 2);
    assert_eq!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_eq!(statuses[1]["last_applied"]["version"], 3);
    assert_eq!(rig.mc.mid(0), first_mid);
    assert_eq!(rig.mc.setups.load(Ordering::SeqCst), 1);
    assert_eq!(
        texts(&rig.forwarded()[1]),
        vec!["managed head", "rawA|last part", "reply", "next", "more"]
    );
}

#[tokio::test]
async fn cache_marker_system_form_flip_keeps_source_lineage_and_current_wire_form() {
    cache_marker_form_flip("system").await;
}

#[tokio::test]
async fn cache_marker_user_form_flip_keeps_source_lineage_and_current_wire_form() {
    cache_marker_form_flip("user").await;
}

async fn cache_marker_form_flip(role: &str) {
    let rig = rig().await;
    rig.mc.enforce_lineage.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    let source = r#"{"role":"user","content":[{"type":"text","text":"first"},{"type":"text","text":"second"}]}"#;
    rig.mc.push(StepScript::HeadWithSource(source.into()));
    let first = format!(
        r#"[{source},{{"role":"{role}","content":[{{"type":"text","text":"marker moves","cache_control":{{"type":"ephemeral"}}}}]}}]"#
    );
    let response = rig.turn(&first).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{role}: {response}");
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let admitted = rig.sources().await;
    let mid = rig.mc.mid(1);
    let append = format!(
        r#"[{source},{{"role":"{role}","content":"marker moves"}},{{"role":"assistant","content":[{{"type":"thinking","thinking":"reason","signature":"sig"}},{{"type":"text","text":"reply"}}]}},{{"role":"user","content":[{{"type":"text","text":"next","cache_control":{{"type":"ephemeral"}}}}]}}]"#
    );
    let response = rig.turn(&append).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{role}: {response}");
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key,
        "{role}: moving a cache marker must not fork source lineage"
    );
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    let setups = rig.mc.setup_answers.lock().unwrap().clone();
    let setup_views: Vec<_> = setups
        .iter()
        .map(|answer| {
            (
                &answer["initial"]["compaction_id"],
                &answer["initial"]["version"],
            )
        })
        .collect();
    assert_eq!(
        statuses[0]["lineage_id"], statuses[1]["lineage_id"],
        "{role}: setup views {setup_views:?}; second step last_applied {}",
        statuses[1]["last_applied"]
    );
    assert_eq!(statuses[1]["last_applied"]["version"], 3);
    assert_eq!(
        &rig.sources().await[..2],
        admitted.as_slice(),
        "{role}: source bytes, provenance and MIDs must remain immutable"
    );
    assert_eq!(rig.mc.mid(1), mid, "{role}: source MID changed");
    assert_eq!(rig.mc.setups.load(Ordering::SeqCst), 1, "{role}");
    assert_eq!(
        rig.forwarded()[1]["messages"][2]["content"],
        "marker moves",
        "{role}: the current scalar form must be forwarded"
    );
    let next = format!(
        r#"[{source},{{"role":"{role}","content":"marker moves"}},{{"role":"assistant","content":[{{"type":"thinking","thinking":"reason","signature":"sig"}},{{"type":"text","text":"reply"}}]}},{{"role":"user","content":"next"}},{{"role":"assistant","content":"more"}},{{"role":"user","content":[{{"type":"text","text":"last","cache_control":{{"type":"ephemeral"}}}}]}}]"#
    );
    let response = rig.turn(&next).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{role}: {response}");
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key,
        "{role}: the next user form flip must not fork either"
    );
    assert_eq!(rig.forwarded()[2]["messages"][4]["content"], "next");
    assert_eq!(rig.mc.setups.load(Ordering::SeqCst), 1);
}

// These are the empty-edit (E) and nonempty-edit (N) answers from the pre-format
// store fixtures. Literal payloads avoid StepRecord's current serializer; the old
// "legacy " prepend must still run even though new edits use committed wire bytes.
const PRE_FORMAT_ANSWERS: [&str; 2] = [
    r#"{"wire":[123,125],"outcome":{"Applied":[{"part":"user","operations":[91,93],"tags":[]}]}}"#,
    r#"{"wire":[123,125],"outcome":{"Applied":[{"part":"user","operations":[91,123,34,111,112,34,58,34,112,114,101,112,101,110,100,34,44,34,98,108,111,99,107,34,58,48,44,34,116,101,120,116,34,58,34,108,101,103,97,99,121,32,34,125,93],"tags":[]}]}}"#,
];

async fn pre_format_rig(nonempty: bool) -> Rig {
    let mut rig = rig().await;
    let name = if nonempty { "N" } else { "E" };
    assert!(rig
        .turn(&format!(r#"[{{"role":"user","content":"legacy {name}"}}]"#))
        .await
        .starts_with("HTTP/1.1 200"));
    // Same-process reopen waits for the writer; real process exit releases the store lease and prior-boot unfinished rows reconcile.
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    let rows = rig
        .inner
        .ledger
        .hold(scope)
        .await
        .unwrap()
        .actor()
        .completions()
        .unwrap();
    for row in rows {
        super::turn::completion::wait_for_terminal(&row.request_id).await;
    }
    let record = rig.hook_records().await.remove(0);
    let fixture = json!({
        "fence": record.fence,
        "answer": serde_json::from_str::<Value>(PRE_FORMAT_ANSWERS[usize::from(nonempty)]).unwrap()
    });
    assert!(fixture.get("format").is_none());
    assert!(fixture.get("served").is_none());
    rig.mids
        .shared_store()
        .with_conn(|conn| {
            assert_eq!(
                conn.execute(
                    "UPDATE cc_step_record SET record_json = ?1 WHERE source_mid = ?2",
                    [fixture.to_string(), record.fence.source_mid.clone()],
                )?,
                1
            );
            Ok(())
        })
        .unwrap();
    let dir = rig.dir.clone();
    let mc = Arc::clone(&rig.mc);
    rig.proxy.abort();
    rig.provider.task.abort();
    let _ = (&mut rig.proxy).await;
    let _ = (&mut rig.provider.task).await;
    drop(rig);
    // Reopen the store so no in-process answer or message cache can stand in for
    // loading the old row, which deliberately omits both new record members.
    rig_in_dir(dir, bundle(), mc).await
}

fn wrapper_message(text: &str, blocks: bool) -> String {
    if blocks {
        format!(r#"{{"role":"user","content":[{{"type":"text","text":"{text}"}}]}}"#)
    } else {
        format!(r#"{{"role":"user","content":"{text}"}}"#)
    }
}

#[tokio::test]
async fn legacy_records_apply_ops_in_both_current_wrappers_without_rehooking() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for nonempty in [false, true] {
            let rig = pre_format_rig(nonempty).await;
            let records = rig.hook_records().await;
            assert_eq!(records[0].format, 1);
            assert!(records[0].served.is_none());
            let sources = rig.sources().await;
            let text = if nonempty { "legacy N" } else { "legacy E" };
            let expected = if nonempty {
                "legacy legacy N"
            } else {
                "legacy E"
            };
            for blocks in [false, true, false] {
                let response = rig
                    .turn(&format!("[{}]", wrapper_message(text, blocks)))
                    .await;
                assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                let forwarded = rig.forwarded_raw().pop().unwrap();
                let messages = crate::cc_step_codec::ingest_request(forwarded.as_bytes()).unwrap();
                assert_eq!(messages[0].raw().get(), wrapper_message(expected, blocks));
                assert_eq!(
                    rig.mc.hooks.lock().unwrap().len(),
                    1,
                    "legacy answers are never re-hooked"
                );
                assert_eq!(
                    rig.hook_records().await,
                    records,
                    "legacy answers are never newly tagged"
                );
                assert_eq!(rig.sources().await, sources);
            }
        }
    })
    .await
    .expect("legacy wrapper replay completed");
}

#[tokio::test]
async fn format2_resaved_empty_legacy_record_uses_current_wrapper() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = pre_format_rig(false).await;
        let mut record = rig.hook_records().await.remove(0);
        record.format = 2;
        replace_step_record(&rig, &record);
        let sources = rig.sources().await;
        for blocks in [true, false] {
            let message = wrapper_message("legacy E", blocks);
            let response = rig.turn(&format!("[{message}]")).await;
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");
            let forwarded = rig.forwarded_raw().pop().unwrap();
            let messages = crate::cc_step_codec::ingest_request(forwarded.as_bytes()).unwrap();
            assert_eq!(messages[0].raw().get(), message);
            assert_eq!(rig.hook_records().await, [record.clone()]);
            assert_eq!(rig.sources().await, sources);
        }
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
    })
    .await
    .expect("empty format-2 wrapper replay completed");
}

#[tokio::test]
async fn format2_resaved_nonempty_legacy_record_fences_without_served_bytes() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = pre_format_rig(true).await;
        let mut record = rig.hook_records().await.remove(0);
        record.format = 2;
        replace_step_record(&rig, &record);
        for blocks in [false, true] {
            let response = rig
                .turn(&format!("[{}]", wrapper_message("legacy N", blocks)))
                .await;
            assert!(response.starts_with("HTTP/1.1 503"), "{response}");
            assert!(response.contains("raw_only_fence"), "{response}");
            assert!(
                rig.forwarded_raw().is_empty(),
                "missing served bytes never fall back to apply_ops"
            );
            assert_eq!(rig.hook_records().await, [record.clone()]);
        }
        assert_eq!(
            rig.mc.hooks.lock().unwrap().len(),
            1,
            "a fence cannot repair by re-hooking"
        );
    })
    .await
    .expect("nonempty format-2 wrapper fence completed");
}

#[tokio::test]
async fn empty_and_unavailable_without_served_bytes_follow_current_wrapper() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for unavailable in [false, true] {
            for first_blocks in [false, true] {
                let rig = rig().await;
                rig.mc.empty_hooks.store(true, Ordering::SeqCst);
                if unavailable {
                    // The pass policy forwards the unedited message when a hook's
                    // answer violates the contract, without committing served bytes.
                    rig.mc.hook_ops.lock().unwrap().insert(
                        "pre_user".into(),
                        json!([{"op":"prepend","block":99,"text":"§1§ "}]),
                    );
                }
                for blocks in [first_blocks, !first_blocks, first_blocks] {
                    let message = wrapper_message("same", blocks);
                    let response = rig.turn(&format!("[{message}]")).await;
                    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                    let forwarded = rig.forwarded_raw().pop().unwrap();
                    let messages =
                        crate::cc_step_codec::ingest_request(forwarded.as_bytes()).unwrap();
                    assert_eq!(messages[0].raw().get(), message);
                    let records = rig.hook_records().await;
                    assert!(records[0].served.is_none());
                    assert_eq!(
                        matches!(
                            records[0].answer.as_ref().unwrap().outcome,
                            thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable { .. }
                        ),
                        unavailable
                    );
                    assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
                }
            }
        }
    })
    .await
    .expect("unserved wrapper replay completed");
}

#[tokio::test]
async fn served_scalar_and_block_wrappers_replay_committed_bytes_for_all_outcomes() {
    tokio::time::timeout(Duration::from_secs(30), async {
        for unavailable in [false, true] {
            for first_blocks in [false, true] {
                let rig = rig().await;
                if unavailable {
                    rig.mc.hook_ops.lock().unwrap().insert(
                        "pre_user".into(),
                        json!([{"op":"append","block":0,"text":"§1§ "}]),
                    );
                }
                let first = wrapper_message("same", first_blocks);
                assert!(rig
                    .turn(&format!("[{first}]"))
                    .await
                    .starts_with("HTTP/1.1 200"));
                let records = rig.hook_records().await;
                let served = &records[0].served.as_ref().unwrap().bytes;
                assert_eq!(
                    matches!(
                        records[0].answer.as_ref().unwrap().outcome,
                        thalamus_core::mid::cc_step_state::MessageOutcome::Unavailable { .. }
                    ),
                    unavailable
                );
                let sources = rig.sources().await;
                assert_eq!(
                    serde_json::from_str::<Value>(served).unwrap()["content"].is_array(),
                    first_blocks
                );
                for blocks in [!first_blocks, first_blocks] {
                    let response = rig
                        .turn(&format!("[{}]", wrapper_message("same", blocks)))
                        .await;
                    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
                }
                for forwarded in rig.forwarded_raw() {
                    let messages =
                        crate::cc_step_codec::ingest_request(forwarded.as_bytes()).unwrap();
                    assert_eq!(
                        messages[0].raw().get(),
                        served,
                        "committed bytes include their wrapper, even for Unavailable"
                    );
                }
                assert_eq!(rig.hook_records().await, records);
                assert_eq!(rig.sources().await, sources);
                assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
            }
        }
    })
    .await
    .expect("served wrapper replay completed");
}

#[tokio::test]
async fn served_marker_planning_uses_only_the_current_request_budget() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let rig = rig().await;
        let messages = format!("[{}]", wrapper_message("same", true));
        assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
        let records = rig.hook_records().await;
        let served = &records[0].served.as_ref().unwrap().bytes;
        assert!(!served.contains("cache_control"));
        let sources = rig.sources().await;
        let mut full_budget: Value = serde_json::from_slice(&body(&messages)).unwrap();
        full_budget["system"][0]["cache_control"] = json!({"type":"ephemeral"});
        full_budget["tools"] = json!((0..3).map(|i| json!({
            "name": format!("tool_{i}"), "description": "tool", "input_schema": {"type":"object","properties":{}},
            "cache_control": {"type":"ephemeral"}
        })).collect::<Vec<_>>());
        // Change only the envelope's budget: serializing the message itself would
        // reorder its keys and create a different source identity.
        let current = serde_json::value::RawValue::from_string(wrapper_message("same", true)).unwrap();
        let full_budget = thalamus_core::replace_messages_array(&serde_json::to_vec(&full_budget).unwrap(), &[current]).unwrap();
        let response = rig.post("/v1/messages", &full_budget).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
        for (index, forwarded) in rig.forwarded_raw().iter().enumerate() {
            let wire: Value = serde_json::from_str(forwarded).unwrap();
            assert_eq!(wire["messages"][0]["content"][0].get("cache_control").is_some(), index != 1);
            let messages = crate::cc_step_codec::ingest_request(forwarded.as_bytes()).unwrap();
            assert_eq!(messages[0].raw().get(), served);
        }
        assert_eq!(rig.hook_records().await, records, "marker plans must not rewrite the served record");
        assert_eq!(rig.sources().await, sources);
        assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
    }).await.expect("request-local marker planning completed");
}

#[tokio::test]
async fn a_form_flip_replays_committed_served_wrapper() {
    let rig = rig().await;
    let first = r#"[{"role":"user","content":[{"type":"text","text":"same","cache_control":{"type":"ephemeral"}}]}]"#;
    let scalar = r#"[{"role":"user","content":"same"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]"#;
    let blocks = r#"[{"role":"user","content":[{"type":"text","text":"same"}]},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let original = rig.sources().await[0].clone();
    assert!(rig.turn(scalar).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.forwarded()[1]["messages"][0]["content"][0]["text"],
        "§1§ same"
    );
    rig.mc.down.store(true, Ordering::SeqCst);
    assert!(rig.turn(blocks).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.forwarded()[2]["messages"][0]["content"][0]["text"],
        "§1§ same"
    );
    assert_eq!(
        rig.mc.hooks.lock().unwrap().len(),
        3,
        "equivalent forms replay, not re-hook"
    );
    assert_eq!(rig.sources().await[0], original);
}

#[tokio::test]
async fn retained_prefix_fork_sends_ancestry_to_the_applied_provider_lineage() {
    retained_prefix_fork(None).await;
}

#[tokio::test]
async fn retained_prefix_fork_hooks_declare_the_steps_descent() {
    let rig = rig().await;
    rig.mc.enforce_lineage.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    let first = r#"[{"role":"assistant","content":[{"type":"tool_use","id":"inherited-call","name":"Read","input":{"file_path":"source.rs"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"inherited-call","content":"old source bytes"}]}]"#;
    let edited = r#"[{"role":"assistant","content":[{"type":"tool_use","id":"inherited-call","name":"Read","input":{"file_path":"source.rs"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"inherited-call","content":"new source bytes"}]},{"role":"assistant","content":"continued"},{"role":"user","content":"next"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let response = rig.turn(edited).await;
    assert!(
        response.starts_with("HTTP/1.1 200"),
        "{response}; decisions: {:?}",
        rig.decision_rows(2).await
    );

    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 2);
    assert_ne!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    let expected = json!({"lineage_id": statuses[0]["lineage_id"], "through_ordinal": 0});
    assert_eq!(statuses[1]["descends_from"], expected);
    let hooks = rig.mc.hooks.lock().unwrap();
    let fork_hooks: Vec<_> = hooks
        .iter()
        .filter(|hook| hook["lineage_id"] == statuses[1]["lineage_id"])
        .collect();
    assert_eq!(fork_hooks.len(), 3);
    assert_eq!(fork_hooks[0]["hook"], "post_tool");
    assert_eq!(fork_hooks[0]["tool_call_id"], "inherited-call");
    assert_eq!(fork_hooks[1]["hook"], "post_assistant");
    assert_eq!(fork_hooks[2]["hook"], "pre_user");
    for hook in fork_hooks {
        assert_eq!(hook["descends_from"], expected, "{}", hook["hook"]);
        assert_eq!(hook["session"], statuses[1]["session"]);
    }
    assert!(rig
        .mc
        .setup_requests
        .lock()
        .unwrap()
        .iter()
        .all(|setup| setup.get("descends_from").is_none()));
}

#[tokio::test]
async fn no_retained_prefix_fork_hooks_omit_descent() {
    let rig = rig().await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    assert!(rig
        .turn(r#"[{"role":"user","content":"old"},{"role":"assistant","content":"reply"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let response = rig
        .turn(r#"[{"role":"user","content":"after clear"},{"role":"assistant","content":"fresh reply"},{"role":"user","content":"fresh next"}]"#)
        .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_ne!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_ne!(statuses[0]["session"], statuses[1]["session"]);
    assert!(statuses[1].get("descends_from").is_none());
    let hooks = rig.mc.hooks.lock().unwrap();
    let fresh_hooks: Vec<_> = hooks
        .iter()
        .filter(|hook| hook["lineage_id"] == statuses[1]["lineage_id"])
        .collect();
    assert_eq!(fresh_hooks.len(), 3);
    for hook in fresh_hooks {
        assert!(hook.get("descends_from").is_none());
        assert_eq!(hook["session"], statuses[1]["session"]);
    }
}

#[tokio::test]
async fn same_lineage_turn_hooks_omit_descent() {
    let rig = rig().await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    assert!(rig
        .turn(r#"[{"role":"user","content":"hello"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let response = rig
        .turn(r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]"#)
        .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_eq!(statuses[0]["session"], statuses[1]["session"]);
    let hooks = rig.mc.hooks.lock().unwrap();
    assert_eq!(hooks.len(), 3);
    for hook in hooks.iter() {
        assert_eq!(hook["lineage_id"], statuses[0]["lineage_id"]);
        assert!(hook.get("descends_from").is_none());
    }
}

#[tokio::test]
async fn setup_descent_matches_step_when_declared() {
    retained_prefix_fork(Some(true)).await;
}

#[tokio::test]
async fn setup_descent_is_omitted_when_declared_false() {
    retained_prefix_fork(Some(false)).await;
}

async fn retained_prefix_fork(setup_descends_from: Option<bool>) {
    let rig = rig().await;
    *rig.mc.setup_descends_from.lock().unwrap() = setup_descends_from;
    rig.mc.enforce_lineage.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.push(StepScript::Fold);
    let first = r#"[{"role":"user","content":"keep"},{"role":"assistant","content":"old reply"},{"role":"user","content":"old next"}]"#;
    let edited = r#"[{"role":"user","content":"keep"},{"role":"assistant","content":"edited reply"},{"role":"user","content":"new next"},{"role":"assistant","content":"continued"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let response = rig.turn(edited).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_ne!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key
    );
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_ne!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_eq!(statuses[0]["session"], statuses[1]["session"]);
    assert_eq!(
        statuses[1]["descends_from"],
        json!({"lineage_id": statuses[0]["lineage_id"], "through_ordinal": 0})
    );
    assert_eq!(statuses[0]["messages"][0], statuses[1]["messages"][0]);
    let setups = rig.mc.setup_requests.lock().unwrap().clone();
    assert!(setups[0].get("descends_from").is_none());
    if setup_descends_from == Some(true) {
        assert_eq!(setups[1]["descends_from"], statuses[1]["descends_from"]);
    } else {
        assert!(setups[1].get("descends_from").is_none());
    }
    assert_eq!(
        rig.mc.setup_answers.lock().unwrap()[1]["initial"]["compaction_id"],
        "fold"
    );
    assert_eq!(
        statuses[1]["last_applied"],
        json!({"compaction_id":"fold","version":4})
    );
    rig.inner.clients.lock().unwrap().clear();
    let response = rig.turn(edited).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let restarted = rig.mc.statuses.lock().unwrap().last().unwrap().clone();
    assert_eq!(restarted["session"], statuses[1]["session"]);
    assert_eq!(restarted["descends_from"], statuses[1]["descends_from"]);
    let setups = rig.mc.setup_requests.lock().unwrap();
    if setup_descends_from == Some(true) {
        assert_eq!(setups[2]["descends_from"], restarted["descends_from"]);
    } else {
        assert!(setups[2].get("descends_from").is_none());
    }
}

#[tokio::test]
async fn no_retained_prefix_gets_a_fresh_stable_provider_conversation() {
    let rig = rig().await;
    *rig.mc.setup_descends_from.lock().unwrap() = Some(true);
    rig.mc.enforce_lineage.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.push(StepScript::Fold);
    assert!(rig
        .turn(r#"[{"role":"user","content":"old"},{"role":"assistant","content":"reply"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let fresh = r#"[{"role":"user","content":"after clear"}]"#;
    let response = rig.turn(fresh).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_ne!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_ne!(statuses[0]["session"], statuses[1]["session"]);
    assert!(statuses[1].get("descends_from").is_none());
    assert_ne!(statuses[1]["last_applied"]["compaction_id"], "fold");
    assert_eq!(statuses[1]["last_applied"]["version"], 4);
    rig.inner.clients.lock().unwrap().clear();
    let response = rig.turn(fresh).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let restarted = rig.mc.statuses.lock().unwrap().last().unwrap().clone();
    assert_eq!(restarted["session"], statuses[1]["session"]);
    assert_eq!(
        restarted["last_applied"]["compaction_id"],
        statuses[1]["last_applied"]["compaction_id"]
    );
    let answers = rig.mc.setup_answers.lock().unwrap().clone();
    assert_eq!(
        answers[1]["initial"]["compaction_id"],
        answers[2]["initial"]["compaction_id"]
    );
    assert!(rig
        .mc
        .setup_requests
        .lock()
        .unwrap()
        .iter()
        .all(|setup| setup.get("descends_from").is_none()));
}

#[tokio::test]
async fn identity_repin_without_retained_source_gets_a_fresh_provider_session() {
    let rig = rig().await;
    rig.mc.enforce_lineage.store(true, Ordering::SeqCst);
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.push(StepScript::Fold);
    assert!(rig
        .turn(r#"[{"role":"user","content":"raw\u0041"},{"role":"assistant","content":"reply"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let response = rig.turn(r#"[{"role":"user","content":"rawA"},{"role":"assistant","content":"reply"},{"role":"user","content":"next"}]"#).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        rig.mids
            .current_conversation_key("step-session", None)
            .unwrap(),
        key
    );
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_ne!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_ne!(statuses[0]["session"], statuses[1]["session"]);
    assert!(statuses[1].get("descends_from").is_none());
    assert_ne!(statuses[1]["last_applied"]["compaction_id"], "fold");
}

#[tokio::test]
async fn unfrozen_insertion_never_reaches_the_provider() {
    let rig = rig().await;
    rig.mc.push(StepScript::UnfrozenInsertion);
    let response = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        texts(&rig.forwarded()[0]),
        vec!["§1§ hello"],
        "the managed setup identity is served, never the unfrozen insertion"
    );
}

#[tokio::test]
async fn identity_sends_no_receipts_when_bundle_does_not_support_them() {
    let mut selected = bundle();
    selected["bootstrap_complete"] = false.into();
    selected["notice_dispatch_ack"] = false.into();
    let rig = rig_with_bundle(selected).await;
    rig.mc.empty_hooks.store(true, Ordering::SeqCst);
    rig.mc.push(StepScript::Identity);
    let first = r#"[{"role":"user","content":"first"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let append = r#"[{"role":"user","content":"first"},{"role":"assistant","content":"second"}]"#;
    assert!(rig.turn(append).await.starts_with("HTTP/1.1 200"));
    assert_eq!(rig.forwarded().len(), 2);
    let statuses = rig.mc.statuses.lock().unwrap();
    assert_eq!(statuses.len(), 2);
    assert_eq!(statuses[1]["last_applied"]["version"], 2);
    for status in statuses.iter() {
        for field in [
            "bootstrap_complete",
            "channel2_receipt",
            "channel2_delivered_id",
        ] {
            assert!(
                status.get(field).is_none(),
                "unsupported {field} sent: {status}"
            );
        }
    }
}

/// A turn is ingested, hooked, stepped and rendered: an identity setup adds no head,
/// the provider receives the message carrying its hook operation, and the status
/// carries the raw message, the reserve-adjusted geometry and the continuation hint.
#[tokio::test]
async fn a_turn_is_ingested_hooked_and_transformed() {
    let rig = rig().await;
    let response = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let forwarded = rig.forwarded();
    assert_eq!(forwarded.len(), 1);
    assert_eq!(texts(&forwarded[0]), vec!["§1§ hello"]);
    assert_eq!(forwarded[0]["max_tokens"], MAX_TOKENS);

    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 1);
    let status = &statuses[0];
    assert_eq!(
        status["messages"][0]["raw_message"],
        r#"{"role":"user","content":"hello"}"#
    );
    let geometry = &status["geometry"];
    assert_eq!(
        geometry["usable_hard"].as_u64().unwrap() + MAX_TOKENS,
        geometry["absolute_wall"].as_u64().unwrap(),
        "usable_hard must be the absolute wall less this request's max_tokens"
    );
    assert_eq!(status["output_reserve"], MAX_TOKENS);
    assert_eq!(status["mid_turn"], false);
    assert!(
        status.get("fill").is_none(),
        "no response has been measured yet, so no fill may be reported"
    );
    assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn registered_credentials_attach_to_the_final_step_view() {
    use thalamus_core::upstream_credential::DUMMY_API_KEY;
    let rig = rig().await;
    let messages = r#"[{"role":"user","content":"hello"}]"#;
    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
    assert_eq!(texts(&rig.forwarded()[0]), vec!["§1§ hello"]);
    let expected = rig.provider.bodies.lock().unwrap()[0].clone();
    let gateway = crate::gateway_tests::step_credentials(expected).await;
    *rig.credentials.write().unwrap() = Some(gateway);

    let body = body(messages);
    let mut client = TcpStream::connect(("127.0.0.1", rig.port)).await.unwrap();
    let head = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: api.anthropic.com\r\n\
         X-Claude-Code-Session-Id: step-session\r\nX-Ck-Instance: launch-token\r\n\
         X-Api-Key: {DUMMY_API_KEY}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    client.write_all(head.as_bytes()).await.unwrap();
    client.write_all(&body).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), client.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(texts(&rig.forwarded()[1]), vec!["§1§ hello"]);
    let headers = rig.provider.headers.lock().unwrap();
    assert_eq!(headers.len(), 2);
    assert_eq!(
        headers[1].get("authorization").unwrap(),
        &format!("Bearer {}", crate::gateway_tests::SECRET)
    );
    assert!(!headers[1].contains_key("x-api-key"));
    assert!(!headers[1].contains_key("x-ck-instance"));
    assert_eq!(rig.mc.hooks.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn measured_usage_is_not_sent_as_fill() {
    let rig = rig().await;
    let first = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;
    assert!(first.starts_with("HTTP/1.1 200"), "{first}");

    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    rig.usage.record(
        &key,
        thalamus_core::transform::TransformUsage {
            current_total_input_tokens: 35_220,
            context_limit_tokens: 200_000,
        },
        1,
        1,
        true,
    );

    let second = rig
        .turn(
            r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"ok"},{"role":"user","content":"next"}]"#,
        )
        .await;
    assert!(second.starts_with("HTTP/1.1 200"), "{second}");

    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 2);
    assert!(
        statuses[1].get("fill").is_none(),
        "a measured prior response must not be sent as fill"
    );
    assert_eq!(statuses[1]["estimate"]["previous_input"], 35_220);
}

/// A frozen hook answer is replayed byte-for-byte on later requests: the earlier
/// message is not hooked again, and its rendered bytes do not change.
#[tokio::test]
async fn a_frozen_answer_is_replayed_byte_identically() {
    let rig = rig().await;
    let first = r#"[{"role":"user","content":"hello"}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    // The identical request again: nothing new to hook, identical provider bytes.
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let second = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]"#;
    assert!(rig.turn(second).await.starts_with("HTTP/1.1 200"));

    let raw = rig.forwarded_raw();
    assert_eq!(raw.len(), 3);
    assert_eq!(
        raw[0], raw[1],
        "a repeated request must replay identical bytes"
    );
    let first_hello = r#"{"role":"user","content":"§1§ hello"}"#;
    assert!(raw[0].contains(first_hello), "{}", raw[0]);
    assert!(
        raw[2].contains(first_hello),
        "the frozen message must be replayed byte-identically: {}",
        raw[2]
    );
    assert_eq!(
        texts(&rig.forwarded()[2]),
        vec!["§1§ hello", "§2§ hi", "§3§ next"]
    );
    assert_eq!(
        rig.mc.hooks.lock().unwrap().len(),
        3,
        "each message is hooked exactly once"
    );
}

/// A notice served on a request the provider answered 529 stays pending and is served
/// again; only after a 2xx does the next status acknowledge it, with its receipt.
#[tokio::test]
async fn channel2_is_acknowledged_only_after_a_2xx() {
    let rig = rig().await;
    rig.mc.push(StepScript::Notice);
    rig.provider.statuses.lock().unwrap().extend([529, 200]);
    let messages = r#"[{"role":"user","content":"hello"}]"#;
    let notice = "Keep this notice until dispatched.";

    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 529"));
    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(messages).await.starts_with("HTTP/1.1 200"));

    let raw = rig.forwarded_raw();
    assert!(raw[0].contains(notice), "the notice must be served");
    assert!(
        raw[1].contains(notice),
        "a notice whose request got a 529 must be served again"
    );
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert!(
        statuses[1].get("channel2_delivered_id").is_none(),
        "a 529 must not acknowledge the notice: {}",
        statuses[1]
    );
    assert_eq!(statuses[2]["channel2_delivered_id"], "notice-1");
    let receipt = &statuses[2]["channel2_receipt"];
    assert_eq!(
        receipt["applied_view"]["view_id"],
        crate::step_contract::identity_view_id("initial", 1)
    );
    assert_eq!(
        receipt["final_wire_sha256"],
        sha256(rig.provider.bodies.lock().unwrap()[1].as_slice()),
        "the receipt names the exact bytes the provider accepted"
    );
    assert!(
        !raw[2].contains(notice),
        "an acknowledged notice is not served again"
    );
}

/// The compaction hook installs Magic Context's exact replacement, and the next wire
/// turn serves the frozen view bytes plus the surviving tail, never the covered
/// history.
#[tokio::test]
async fn a_compaction_replacement_is_applied_through_the_hook() {
    let rig = rig().await;
    let history = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]"#;
    assert!(rig.turn(history).await.starts_with("HTTP/1.1 200"));

    rig.mc.push(StepScript::Cut { end: 1 });
    let cut = json!({
        "protocol_version": 2, "session_id": "step-session", "agent_id": null,
        "trigger": "manual",
        "messages": [
            {"role": "user", "text": "a", "tool_use_ids": [], "tool_result_ids": [], "handle": "h0"},
            {"role": "assistant", "text": "b", "tool_use_ids": [], "tool_result_ids": [], "handle": "h1"},
            {"role": "user", "text": "c", "tool_use_ids": [], "tool_result_ids": [], "handle": "h2"},
            // The reply to "c": in Claude Code's transcript, but no request carried it yet.
            {"role": "assistant", "text": "d", "tool_use_ids": [], "tool_result_ids": [], "handle": "h3"},
        ],
    });
    let before = rig.cut_record().await;
    for headers in [
        "".to_owned(),
        format!("x-thalamus-plugin-secret: {}\r\n", "0".repeat(64)),
    ] {
        let refused = rig
            .post_headers(
                "/thalamus/v1/compaction-cut",
                &serde_json::to_vec(&cut).unwrap(),
                &headers,
            )
            .await;
        assert!(refused.starts_with("HTTP/1.1 401"), "{refused}");
        assert!(refused.contains(r#"{"error":"unauthorized"}"#), "{refused}");
        assert_eq!(
            rig.cut_record().await,
            before,
            "a refused cut must not issue a replacement"
        );
        assert_eq!(rig.forwarded().len(), 1);
    }
    let response = rig
        .post(
            "/thalamus/v1/compaction-cut",
            &serde_json::to_vec(&cut).unwrap(),
        )
        .await;
    let payload = response.split("\r\n\r\n").nth(1).unwrap();
    // The body may arrive chunked; the JSON object starts at its first brace.
    let answer: Value = serde_json::Deserializer::from_str(&payload[payload.find('{').unwrap()..])
        .into_iter::<Value>()
        .next()
        .unwrap()
        .unwrap_or_else(|error| panic!("{error}: {response}"));
    let replacement = &answer["replacement"];
    assert_ne!(
        rig.cut_record().await,
        before,
        "the authorized cut must issue a replacement"
    );
    assert_eq!(replacement["index"], 2, "{answer}");
    assert_eq!(replacement["kept_handles"], json!(["h2", "h3"]));
    assert_eq!(
        replacement["messages"],
        json!([{"role": "user", "text": "summary"}])
    );
    assert_eq!(rig.forwarded().len(), 1, "the hook sends nothing upstream");

    // Claude Code installs the head and keeps the tail; the conversation continues.
    let after = r#"[{"role":"user","content":"summary"},{"role":"user","content":"c"},{"role":"assistant","content":"d"},{"role":"user","content":"e"}]"#;
    let response = rig.turn(after).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let forwarded = rig.forwarded();
    assert_eq!(
        texts(&forwarded[1]),
        vec!["summary", "§3§ c", "§4§ d", "§5§ e"],
        "the provider must see the frozen view, then the surviving tail"
    );
    let raw = &rig.forwarded_raw()[1];
    assert!(
        raw.contains(r#"[{"role":"user","content":"summary"},"#),
        "{raw}"
    );
    let last = rig.mc.statuses.lock().unwrap().last().cloned().unwrap();
    assert_eq!(last["last_applied"]["version"], 2);
}

/// A summary request for a conversation the lane manages is refused, and nothing
/// reaches the provider.
#[tokio::test]
async fn a_managed_summary_request_is_refused() {
    let rig = rig().await;
    let summary = r#"[{"role":"user","content":[{"type":"text","text":"earlier"},{"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools. Summarise the conversation. REMINDER: Do NOT call any tools."}]}]"#;
    let response = rig.turn(summary).await;
    assert!(
        response.starts_with("HTTP/1.1 503")
            && response.contains("managed_summary_requires_compaction_hook"),
        "{response}"
    );
    assert!(
        rig.forwarded().is_empty(),
        "a refused summary sent bytes upstream"
    );
    assert!(rig.mc.statuses.lock().unwrap().is_empty());
}

/// Magic Context's terminal protected-tool refusal reaches the user verbatim as a 400,
/// and nothing is forwarded.
#[tokio::test]
async fn protected_tool_results_over_limit_is_a_terminal_400() {
    let rig = rig().await;
    rig.mc.push(StepScript::RefuseProtected);
    let response = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    assert!(response.contains("Protected tool results exceed the context window."));
    assert!(rig.forwarded().is_empty());
    let rows = rig.decision_rows(1).await;
    assert_eq!(rows[0]["step_timing"]["mc_step_answer"], "refuse");
}

/// An error code Magic Context never documented refuses the turn (retryable 503) with
/// zero bytes sent upstream: an unknown failure is never a reason to forward raw.
#[tokio::test]
async fn an_unknown_mc_error_is_refused_with_zero_upstream_bytes() {
    let rig = rig().await;
    rig.mc.push(StepScript::ModuleError("novel_failure"));
    let response = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        rig.provider.bodies.lock().unwrap().is_empty(),
        "an unknown MC error must send zero bytes upstream"
    );
}

#[tokio::test]
async fn lineage_not_head_module_error_records_a_named_raw_only_refusal() {
    let rig = rig().await;
    rig.mc.push(StepScript::ModuleError("lineage_not_head"));
    let response = rig.turn(r#"[{"role":"user","content":"hello"}]"#).await;

    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(response.contains("raw_only_fence"), "{response}");
    assert!(
        rig.provider.bodies.lock().unwrap().is_empty(),
        "a named step refusal must send zero bytes upstream"
    );
    let rows = rig.decision_rows(1).await;
    assert_eq!(rows[0]["outcome"], "raw_only_fence");
    assert_eq!(
        rows[0]["reason"],
        "compaction.step: lineage_not_head: a failure this gateway has never seen"
    );
}

/// A request that is an exact prefix of admitted history (a re-sent, truncated array)
/// is served from the same lineage, cut at its own length. An edited last message that
/// the conversation then continues from cannot overwrite admitted bytes, so it moves the
/// conversation to a fresh lineage. (An edit of the last message alone, at the same
/// length, is a side request; see `a_side_request_is_served_without_forking_the_lineage`.)
#[tokio::test]
async fn a_truncated_request_keeps_its_lineage_and_a_continued_edit_forks() {
    let rig = rig().await;
    let full = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]"#;
    let truncated = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"}]"#;
    let edited = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"x"},{"role":"assistant","content":"y"}]"#;
    assert!(rig.turn(full).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(truncated).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(edited).await.starts_with("HTTP/1.1 200"));

    let forwarded = rig.forwarded();
    assert_eq!(texts(&forwarded[1]), vec!["§1§ a", "b"]);
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(
        statuses[0]["lineage_id"], statuses[1]["lineage_id"],
        "a truncated re-send must not start a new lineage"
    );
    assert_ne!(
        statuses[1]["lineage_id"], statuses[2]["lineage_id"],
        "an edited message must move to a fresh lineage, not overwrite admitted bytes"
    );
    assert!(
        texts(&forwarded[2]).iter().any(|text| text.ends_with(" x"))
            && texts(&forwarded[2]).iter().any(|text| text == "y"),
        "{:?}",
        texts(&forwarded[2])
    );
}

const HELLO: &str = r#"[{"role":"user","content":"hello"}]"#;
const HELLO_NEXT: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]"#;

#[tokio::test]
async fn decision_row_keeps_compaction_answer_rejected_by_view_verification() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    rig.mc.push(StepScript::Stale);
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let rows = rig.decision_rows(2).await;
    assert_eq!(
        rows[1]["step_timing"]["mc_step_answer"],
        "compaction_message"
    );
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    let held = rig.inner.ledger.hold(scope).await.unwrap();
    assert_eq!(
        held.actor().lane().unwrap().cursor,
        Some(0),
        "a rejected stale view must not advance past the previous step's cursor"
    );
}

fn endpoint_mismatch_history() -> Value {
    let mut messages: Vec<Value> = (0..11)
        .map(|ordinal| {
            json!({
                "role": if ordinal % 2 == 0 { "user" } else { "assistant" },
                "content": format!("m{ordinal}"),
            })
        })
        .collect();
    messages[8]["content"] = json!([
        {"type": "text", "text": "m8-first"},
        {"type": "text", "text": "m8-last"},
    ]);
    json!(messages)
}

#[tokio::test]
async fn endpoint_range_mismatch_records_structural_and_serves_prior_view() {
    let rig = rig().await;
    let history = endpoint_mismatch_history();
    rig.mc.push(StepScript::Fold);
    let prior = serde_json::to_string(&history.as_array().unwrap()[..2]).unwrap();
    assert!(rig.turn(&prior).await.starts_with("HTTP/1.1 200"));
    rig.mc.push(StepScript::EndpointRangeMismatch);
    let response = rig.turn(&history.to_string()).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let sent = texts(&rig.forwarded()[1]);
    assert_eq!(sent.len(), 11, "the prior head retains the entire raw tail");
    assert_eq!(
        sent[0], "folded",
        "never serve the refused or unmanaged head"
    );
    assert!(sent[8].contains("m8-first") && sent[8].contains("m8-last"));
    assert_eq!(sent[10], "§11§ m10");

    let rows = rig.decision_rows(2).await;
    assert_eq!(
        rows[1]["step_timing"]["mc_step_answer"],
        "compaction_message"
    );

    assert!(rig
        .turn(&history.to_string())
        .await
        .starts_with("HTTP/1.1 200"));
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses[2]["last_applied"], statuses[1]["last_applied"]);
    assert_eq!(
        statuses[2]["last_not_applied"],
        json!({"compaction_id": "bad-endpoint", "version": 3, "reason": "structural"})
    );
    assert_eq!(statuses[2]["after_ordinal"], 10);
    assert_eq!(statuses[2]["messages"], json!([]), "the step was answered");
}

#[tokio::test]
async fn structural_failure_refuses_when_history_under_prior_view_changed() {
    let rig = rig().await;
    let mut history = endpoint_mismatch_history();
    rig.mc.push(StepScript::Fold);
    assert!(rig
        .turn(&history.to_string())
        .await
        .starts_with("HTTP/1.1 200"));
    history[0]["content"] = "edited covered history".into();
    rig.mc.push(StepScript::EndpointRangeMismatch);
    let response = rig.turn(&history.to_string()).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(rig.forwarded().len(), 1, "never dispatch unmanaged history");
    // Refusing dispatch must not leave the provider thinking its answer is in flight.
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    let held = rig.inner.ledger.hold(scope).await.unwrap();
    let not_applied = held.actor().lane().unwrap().not_applied.unwrap();
    assert_eq!(not_applied.compaction_id, "bad-endpoint");
    assert_eq!(not_applied.version, 2);
    assert_eq!(not_applied.reason, "structural");
}

/// Magic Context did not answer a step usably (an outage, or a stale view the role
/// client's request fence rejects): an append past the last view's range is served as
/// that view plus the new tail, instead of a 503.
#[tokio::test]
async fn an_unanswered_step_serves_the_last_view_for_an_append() {
    for failure in [
        StepScript::ModuleError("store_unavailable"),
        StepScript::Stale,
    ] {
        let rig = rig().await;
        assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
        // Assistant tags require durable clean-producer evidence, not just HTTP
        // EOF. Finish that write before testing the unanswered-step fallback.
        assert_eq!(
            freshness_tests::terminal(&rig).await.state,
            thalamus_core::mid::cc_step_state::CompletionState::Clean
        );
        rig.mc.push(failure);
        let response = rig.turn(HELLO_NEXT).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert_eq!(
            texts(&rig.forwarded()[1]),
            vec!["§1§ hello", "§2§ hi", "§3§ next"],
            "the last view plus the new tail"
        );
        // The cursor did not move, so the next answered status still carries the tail.
        assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
        let statuses = rig.mc.statuses.lock().unwrap().clone();
        assert_eq!(statuses[2]["messages"].as_array().unwrap().len(), 2);
    }
}

/// A busy or transiently failing MC supplies no replacement view. An append may
/// use the last managed view plus its compatible new messages, but the gateway
/// must never retry by sending the original, unmanaged transcript to the provider.
#[tokio::test]
async fn transient_and_provider_busy_serve_the_last_view_for_an_append() {
    for code in ["transient", "provider_busy"] {
        let rig = rig().await;
        assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
        rig.mc.push(StepScript::ModuleError(code));
        let response = rig.turn(HELLO_NEXT).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{code}: {response}");
        let forwarded = rig.forwarded();
        assert_eq!(forwarded.len(), 2, "one dispatch per turn, no raw retry");
        assert_eq!(
            texts(&forwarded[1]),
            vec!["§1§ hello", "§2§ hi", "§3§ next"],
            "{code}: retain the managed identity view and append the compatible tail"
        );
        assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
        let statuses = rig.mc.statuses.lock().unwrap().clone();
        assert_eq!(statuses[2]["messages"].as_array().unwrap().len(), 2);
    }
}

/// With Magic Context down, a change inside the range the last view covered cannot be
/// served from any view: it is refused retryably and nothing reaches the provider.
#[tokio::test]
async fn a_change_inside_the_covered_range_refuses_while_mc_is_down() {
    let rig = rig().await;
    rig.mc.push(StepScript::Fold);
    let history = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"}]"#;
    assert!(rig.turn(history).await.starts_with("HTTP/1.1 200"));
    assert_eq!(texts(&rig.forwarded()[0]), vec!["folded", "b"]);
    rig.mc.down.store(true, Ordering::SeqCst);
    let edited = r#"[{"role":"user","content":"a, edited"},{"role":"assistant","content":"b"}]"#;
    let response = rig.turn(edited).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(
        rig.forwarded().len(),
        1,
        "a refused turn sends nothing upstream"
    );
}

/// Before any view exists (Magic Context down at the lineage's first turn), the request
/// is served unchanged only with measured proof that it fits the window.
#[tokio::test]
async fn before_any_view_an_unchanged_request_needs_proof_it_fits() {
    let unproven = rig().await;
    unproven.mc.down.store(true, Ordering::SeqCst);
    let response = unproven.turn(HELLO).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert!(
        unproven.forwarded().is_empty(),
        "no proof, no bytes upstream"
    );

    let proven = rig().await;
    proven.mc.down.store(true, Ordering::SeqCst);
    proven.usage.record_with_forwarded_bytes(
        "step-session",
        thalamus_core::TransformUsage {
            current_total_input_tokens: 2_000,
            context_limit_tokens: 200_000,
        },
        1,
        1,
        true,
        Some(8_000),
    );
    let response = proven.turn(HELLO).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(
        texts(&proven.forwarded()[0]),
        vec!["hello"],
        "served unchanged"
    );

    // Measured usage that does not leave room for the request is no proof either.
    let full = rig().await;
    full.mc.down.store(true, Ordering::SeqCst);
    full.usage.record_with_forwarded_bytes(
        "step-session",
        thalamus_core::TransformUsage {
            current_total_input_tokens: 199_500,
            context_limit_tokens: 200_000,
        },
        1,
        1,
        true,
        Some(body(HELLO).len() as u64),
    );
    assert!(full.turn(HELLO).await.starts_with("HTTP/1.1 503"));
    assert!(full.forwarded().is_empty());
}

/// Claude Code's side request re-sends the prior array with its last message replaced.
/// It is served against the existing lineage (no fork, no new setup, the swapped
/// message never admitted or hooked), and the main conversation's next turn continues
/// the same lineage.
#[tokio::test]
async fn a_side_request_is_served_without_forking_the_lineage() {
    let rig = rig().await;
    let main = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"}]"#;
    let side = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"side question"}]"#;
    let next = r#"[{"role":"user","content":"a"},{"role":"assistant","content":"b"},{"role":"user","content":"c"},{"role":"assistant","content":"d"}]"#;
    assert!(rig.turn(main).await.starts_with("HTTP/1.1 200"));
    freshness_tests::terminal(&rig).await;
    assert!(rig.turn(side).await.starts_with("HTTP/1.1 200"));
    freshness_tests::terminal(&rig).await;
    assert!(rig.turn(next).await.starts_with("HTTP/1.1 200"));

    let forwarded = rig.forwarded();
    assert_eq!(
        texts(&forwarded[1]),
        vec!["§1§ a", "b", "side question"],
        "the side request is served against the main lineage, its swap untouched"
    );
    assert_eq!(texts(&forwarded[2]), vec!["§1§ a", "b", "§3§ c", "§4§ d"]);
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 2, "a side request makes no compaction step");
    assert_eq!(statuses[0]["lineage_id"], statuses[1]["lineage_id"]);
    assert_eq!(rig.mc.setups.load(Ordering::SeqCst), 1, "no re-bootstrap");
    assert_eq!(
        rig.mc.hooks.lock().unwrap().len(),
        4,
        "the swap is never hooked"
    );
}

#[tokio::test]
async fn concurrent_decision_rows_keep_mc_waits_request_local_and_sum_pages() {
    let mut paged = bundle();
    paged["caps"]["ingress_envelope_bytes"] = json!(9000);
    paged["caps"]["single_message_bytes"] = json!(8000);
    let fast = rig_with_bundle(paged).await;
    let slow = rig().await;
    let (entered, at_setup) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    *slow.mc.setup_gate.lock().unwrap() = Some(CallGate {
        entered,
        release: gate,
    });
    let messages = serde_json::to_string(
        &(0..5)
            .map(|i| {
                json!({
                    "role": if i % 2 == 0 { "user" } else { "assistant" },
                    "content": format!("{i} {}", "page payload ".repeat(170)),
                })
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    // Finish the paged request while the other request's setup wait is still live.
    // Distinct call counts prove row isolation without assuming scheduler latency.
    let ((a, fast_rows), b) = tokio::join!(
        async {
            at_setup.await.unwrap();
            let response = fast.turn(&messages).await;
            let rows = fast.decision_rows(1).await;
            release.send(()).unwrap();
            (response, rows)
        },
        slow.turn(r#"[{"role":"user","content":"slow"}]"#)
    );
    assert!(
        a.starts_with("HTTP/1.1 200"),
        "{a}; rows={:?}",
        fast.decision_rows(1).await
    );
    assert!(b.starts_with("HTTP/1.1 200"), "{b}");
    let slow_rows = slow.decision_rows(1).await;
    for row in [&fast_rows[0], &slow_rows[0]] {
        let timing = &row["step_timing"];
        let number = |name: &str| timing[name].as_u64().expect(name);
        assert_eq!(number("setup_count"), 1);
        assert_eq!(timing["first_step_after_setup"], true);
        let parts = number("setup_wait_us")
            + number("compaction_step_wait_us")
            + number("transform_hook_wait_us")
            + number("other_mc_wait_us");
        assert_eq!(number("mc_wait_us"), parts);
        assert!(number("total_us") >= parts);
        assert_eq!(number("total_us"), parts + number("gateway_local_us"));
    }
    let timing = &fast_rows[0]["step_timing"];
    assert_eq!(timing["transform_hook_count"], 5);
    assert!(timing["compaction_step_count"].as_u64().unwrap() > 1);
    assert_eq!(slow_rows[0]["step_timing"]["transform_hook_count"], 1);
    assert_eq!(slow_rows[0]["step_timing"]["compaction_step_count"], 1);
    assert!(fast.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let second = fast.decision_rows(2).await;
    assert_eq!(second[1]["step_timing"]["setup_count"], 0);
    assert_eq!(second[1]["step_timing"]["transform_hook_count"], 0);
    assert_eq!(second[1]["step_timing"]["first_step_after_setup"], false);
}

#[tokio::test]
async fn per_hook_kind_waits_are_recorded_separately() {
    let rig = rig().await;
    rig.mc.post_tool_hooks.store(true, Ordering::SeqCst);
    rig.mc.enforce_pairing.store(true, Ordering::SeqCst);
    for (index, millis) in [5, 7, 9].into_iter().enumerate() {
        rig.mc.hook_delays_ms[index].store(millis, Ordering::SeqCst);
    }

    let user_turn = prime_assistant(&rig, r#"[{"role":"user","content":"new prompt"}]"#).await;
    let response = rig.turn(&user_turn).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let mut messages: Vec<Box<serde_json::value::RawValue>> =
        serde_json::from_str(&user_turn).unwrap();
    let assistant_and_tools: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(
        r#"[{"role":"assistant","content":[{"type":"text","text":"first"},{"type":"tool_use","id":"call-1","name":"Read","input":{}},{"type":"tool_use","id":"call-2","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"one"},{"type":"tool_result","tool_use_id":"call-2","content":"two"}]}]"#,
    )
    .unwrap();
    messages.extend(assistant_and_tools);
    let assistant_turn = serde_json::to_string(&messages).unwrap();
    let response = rig.turn(&assistant_turn).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let rows = rig.decision_rows(3).await;
    let number = |timing: &Value, name: &str| timing[name].as_u64().expect(name);
    let user_timing = &rows[1]["step_timing"];
    let assistant_timing = &rows[2]["step_timing"];
    for (timing, kind, expected_count, delay_ms) in [
        (user_timing, "pre_user", 1, 5),
        (assistant_timing, "post_assistant", 1, 7),
        (assistant_timing, "post_tool", 2, 9),
    ] {
        let prefix = format!("transform_hook_{kind}");
        let count = number(timing, &format!("{prefix}_count"));
        let wait = number(timing, &format!("{prefix}_wait_us"));
        assert_eq!(count, expected_count, "{kind} hook count");
        assert!(wait >= count * delay_ms * 1_000, "{kind} hook wait: {wait}");
    }
    for timing in [user_timing, assistant_timing] {
        let kind_waits = number(timing, "transform_hook_pre_user_wait_us")
            + number(timing, "transform_hook_post_assistant_wait_us")
            + number(timing, "transform_hook_post_tool_wait_us");
        assert_eq!(number(timing, "transform_hook_wait_us"), kind_waits);
        assert_eq!(
            number(timing, "transform_hook_count"),
            number(timing, "transform_hook_pre_user_count")
                + number(timing, "transform_hook_post_assistant_count")
                + number(timing, "transform_hook_post_tool_count")
        );
    }
}

#[tokio::test]
async fn publication_recipe_recovers_forwarded_bytes_and_corrupt_asset_refuses_503() {
    let rig = rig().await;
    let mut request: Value =
        serde_json::from_slice(&body(r#"[{"role":"user","content":"original"}]"#)).unwrap();
    request["tools"] = json!([{"name":"large_tool", "description":"a stable tool description ".repeat(2000),
        "input_schema":{"type":"object","properties":{"path":{"type":"string"}}}}]);
    let bytes = serde_json::to_vec(&request).unwrap();
    assert!(rig
        .post("/v1/messages", &bytes)
        .await
        .starts_with("HTTP/1.1 200"));
    let shared = rig.mids.shared_store();
    let (lineage, id): (String, String) = shared
        .with_conn(|conn| {
            conn.query_row(
                "SELECT lineage_id, request_id FROM cc_step_recipe",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
        })
        .unwrap();
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    let held = rig.inner.ledger.hold(scope).await.unwrap();
    assert_eq!(held.actor().lineage_id(), lineage);
    let publication = held.actor().publication(&id).unwrap().unwrap();
    assert_eq!(
        publication.intent.envelope,
        rig.provider.bodies.lock().unwrap()[0],
        "recovery must rebuild the exact provider bytes, including guidance and markers"
    );
    shared
        .with_conn(|conn| {
            assert_eq!(
                conn.query_row("SELECT count(*) FROM cc_step_envelope", [], |r| r
                    .get::<_, u64>(0))?,
                0
            );
            conn.execute(
                "UPDATE cc_step_asset SET bytes = CAST('corrupt asset' AS BLOB)",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(
        held.actor().publication(&id),
        Err(thalamus_core::mid::cc_step_state::Error::Refused(
            thalamus_core::mid::cc_step_state::Refusal::PublicationMismatch
        ))
    ));
    drop(held);
    let response = rig.post("/v1/messages", &bytes).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(
        rig.forwarded().len(),
        1,
        "a corrupt reconstruction must never dispatch"
    );
}

fn prefix_predecessor(
    marker: Option<Value>,
    clean: bool,
    completed_at: i64,
) -> thalamus_core::LineageCohort {
    let cohort = thalamus_core::LineageCohort::new();
    let mut request = cohort.track("prefix-key", 1, 0);
    let mut body = serde_json::json!({
        "model": "outgoing-model",
        "system": [{"type": "text", "text": "system"}],
        "messages": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
    });
    if let Some(marker) = marker {
        body["messages"][0]["content"][0]["cache_control"] = marker;
    }
    let observer =
        super::turn::prefix::observe(None, request.outgoing_recorder(), "prefix-lineage".into());
    observer
        .0
        .before_dispatch(&serde_json::to_vec(&body).unwrap())
        .unwrap();
    request.finish(clean, completed_at);
    cohort
}

fn prefix_reason(request: &thalamus_core::LineageRequest, model: &str, now: i64) -> Option<String> {
    super::turn::prefix::rebuilding(Some(request), "prefix-lineage", model, now)
        .map(|rebuild| rebuild.reason)
}

#[test]
fn prefix_rebuilding_expired_cache_after_clean_completion() {
    for (marker, ttl) in [
        (serde_json::json!({"type": "ephemeral"}), 5 * 60 * 1000),
        (
            serde_json::json!({"type": "ephemeral", "ttl": "5m"}),
            5 * 60 * 1000,
        ),
        (
            serde_json::json!({"type": "ephemeral", "ttl": "1h"}),
            60 * 60 * 1000,
        ),
    ] {
        let completed = 2_000_000;
        let cohort = prefix_predecessor(Some(marker), true, completed);
        let now = completed + ttl + 1;
        let request = cohort.track("prefix-key", 2, now);
        assert_eq!(
            prefix_reason(&request, "outgoing-model", now).as_deref(),
            Some("expired_cache")
        );
    }
}

#[test]
fn prefix_rebuilding_omits_warm_cache_and_measures_from_completion() {
    let completed = 2_000_000;
    for gap in [0, 1, 5 * 60 * 1000 - 1, 5 * 60 * 1000] {
        let cohort = prefix_predecessor(
            Some(serde_json::json!({"type": "ephemeral"})),
            true,
            completed,
        );
        let request = cohort.track("prefix-key", 2, completed + gap);
        assert_eq!(
            prefix_reason(&request, "outgoing-model", completed + gap),
            None
        );
    }
}

#[test]
fn prefix_rebuilding_uses_the_ttl_on_the_sent_marker() {
    let completed = 10_000;
    let cohort = prefix_predecessor(
        Some(serde_json::json!({"type": "ephemeral", "ttl": "1h"})),
        true,
        completed,
    );
    let now = completed + 6 * 60 * 1000;
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(
        prefix_reason(&request, "outgoing-model", now),
        None,
        "a one-hour marker is still warm at six minutes"
    );
}

#[test]
fn prefix_rebuilding_omits_error_turns_and_overlaps() {
    let marker = serde_json::json!({"type": "ephemeral", "ttl": "5m"});
    let now = 1_000_000;
    let cohort = prefix_predecessor(Some(marker.clone()), false, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker), true, 100);
    let mut active = cohort.track("prefix-key", 2, 200);
    let overlapping = cohort.track("prefix-key", 3, now);
    active.finish(true, now - 1);
    assert_eq!(
        prefix_reason(&overlapping, "outgoing-model", now),
        None,
        "begin-time overlap stays unknown after the other request finishes"
    );
}

#[test]
fn prefix_rebuilding_omits_first_turn_and_unknown_cache_facts() {
    let now = 4_000_000;
    let cohort = thalamus_core::LineageCohort::new();
    let first = cohort.track("prefix-key", 1, now);
    assert_eq!(prefix_reason(&first, "outgoing-model", now), None);
    assert!(
        super::turn::prefix::rebuilding(None, "prefix-lineage", "outgoing-model", now).is_none()
    );
    for marker in [
        None,
        Some(serde_json::json!({"type": "ephemeral", "ttl": "2h"})),
        Some(serde_json::json!({"type": "ephemeral", "ttl": null})),
    ] {
        let cohort = prefix_predecessor(marker, true, 100);
        let request = cohort.track("prefix-key", 2, now);
        assert_eq!(prefix_reason(&request, "outgoing-model", now), None);
    }
    let cohort = thalamus_core::LineageCohort::new();
    let mut unrecorded = cohort.track("prefix-key", 1, 0);
    unrecorded.finish(true, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);
}

#[test]
fn prefix_rebuilding_omits_evicted_reaped_and_other_lineage_cache() {
    let marker = serde_json::json!({"type": "ephemeral"});
    let cohort = prefix_predecessor(Some(marker.clone()), true, 100);
    let now = 100 + thalamus_core::lineage_cohort::LINEAGE_COHORT_IDLE_TTL_MS;
    assert_eq!(cohort.sweep(now), (0, 1));
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker.clone()), true, 100);
    let _abandoned = cohort.track("prefix-key", 2, 200);
    assert_eq!(cohort.sweep(now), (1, 0));
    let request = cohort.track("prefix-key", 3, now);
    assert_eq!(prefix_reason(&request, "outgoing-model", now), None);

    let cohort = prefix_predecessor(Some(marker), true, 100);
    let request = cohort.track("prefix-key", 2, now);
    assert!(
        super::turn::prefix::rebuilding(Some(&request), "new-lineage", "new-model", now).is_none()
    );
    assert_eq!(prefix_reason(&request, "outgoing-model", 99), None);
}

#[test]
fn prefix_rebuilding_model_switch_takes_precedence_over_expiry() {
    let cohort = prefix_predecessor(Some(serde_json::json!({"type": "ephemeral"})), true, 100);
    let now = 4_000_000;
    let request = cohort.track("prefix-key", 2, now);
    assert_eq!(
        prefix_reason(&request, "new-outgoing-model", now).as_deref(),
        Some("model_switch")
    );
}

#[tokio::test]
async fn prefix_rebuilding_model_switch_is_sent_without_model_command() {
    let rig = rig().await;
    assert!(rig
        .turn(r#"[{"role":"user","content":"hello"}]"#)
        .await
        .starts_with("HTTP/1.1 200"));
    let changed = String::from_utf8(body(r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"answer"},{"role":"user","content":"continue"}]"#)).unwrap()
        .replace("claude-sonnet-5", "claude-opus-5");
    assert!(rig
        .post("/v1/messages", changed.as_bytes())
        .await
        .starts_with("HTTP/1.1 200"));
    let steps = rig.mc.statuses.lock().unwrap();
    assert_eq!(steps.len(), 2);
    assert!(steps[0].get("prefix_rebuilding").is_none());
    assert_eq!(
        steps[1]["prefix_rebuilding"],
        serde_json::json!({"reason": "model_switch"})
    );
    assert_eq!(steps[0]["lineage_id"], steps[1]["lineage_id"]);
    assert_eq!(rig.forwarded()[1]["model"], "claude-opus-5");
}

#[tokio::test]
async fn decision_row_records_expired_cache_and_compaction_message() {
    let rig = rig().await;
    let first = r#"[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral","ttl":"5m"}}]}]"#;
    assert!(rig.turn(first).await.starts_with("HTTP/1.1 200"));
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let scope = rig.inner.ledger.current_scope("/w/p", &key).unwrap();
    let lineage = scope.lineage_id().to_owned();
    // Record a previous provider request as cleanly completed over five minutes
    // ago. The next request sees expiry without a wall-clock wait or a TTL change.
    let now = thalamus_core::capture::now_ms() as i64;
    let mut predecessor = rig
        .inner
        .commands
        .response_observations
        .begin_request(&key, 2, now)
        .unwrap();
    let observer = super::turn::prefix::observe(None, predecessor.outgoing_recorder(), lineage);
    observer
        .0
        .before_dispatch(&serde_json::to_vec(&rig.forwarded()[0]).unwrap())
        .unwrap();
    predecessor.finish(true, now - 5 * 60 * 1000 - 1);
    rig.mc.push(StepScript::Identity);
    let next = r#"[{"role":"user","content":[{"type":"text","text":"hello","cache_control":{"type":"ephemeral","ttl":"5m"}}]},{"role":"assistant","content":"answer"},{"role":"user","content":"continue"}]"#;
    assert!(rig.turn(next).await.starts_with("HTTP/1.1 200"));
    let statuses = rig.mc.statuses.lock().unwrap().clone();
    assert_eq!(
        statuses[1]["prefix_rebuilding"],
        json!({"reason": "expired_cache"})
    );
    let rows = rig.decision_rows(2).await;
    assert_eq!(rows[1]["step_timing"]["prefix_rebuilding"], "expired_cache");
    assert_eq!(
        rows[1]["step_timing"]["mc_step_answer"],
        "compaction_message"
    );
    assert!(rows[0]["step_timing"].get("prefix_rebuilding").is_none());
    assert_eq!(rows[0]["step_timing"]["mc_step_answer"], "noop");
}

#[tokio::test]
async fn decision_row_omits_step_metadata_when_no_step_ran() {
    let rig = rig().await;
    rig.mc.down.store(true, Ordering::SeqCst);
    assert!(rig
        .turn(r#"[{"role":"user","content":"hello"}]"#)
        .await
        .starts_with("HTTP/1.1 503"));
    let rows = rig.decision_rows(1).await;
    let timing = rows[0]["step_timing"].as_object().unwrap();
    assert!(!timing.contains_key("prefix_rebuilding"));
    assert!(!timing.contains_key("mc_step_answer"));
}

#[test]
fn prefix_rebuilding_waits_for_the_longest_envelope_or_message_marker() {
    for placement in ["tools", "system", "messages"] {
        let cohort = thalamus_core::LineageCohort::new();
        let mut request = cohort.track("prefix-key", 1, 0);
        let mut body = serde_json::json!({
            "model": "outgoing-model",
            "tools": [{"name": "tool", "cache_control": {"type": "ephemeral"}}],
            "system": [{"type": "text", "text": "system", "cache_control": {"type": "ephemeral"}}],
            "messages": [{"role": "user", "content": [{"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}}]}]
        });
        let block = if placement == "messages" {
            &mut body["messages"][0]["content"][0]
        } else {
            &mut body[placement][0]
        };
        block["cache_control"]["ttl"] = serde_json::json!("1h");
        let observer = super::turn::prefix::observe(
            None,
            request.outgoing_recorder(),
            "prefix-lineage".into(),
        );
        observer
            .0
            .before_dispatch(&serde_json::to_vec(&body).unwrap())
            .unwrap();
        request.finish(true, 100);
        let next = cohort.track("prefix-key", 2, 100 + 6 * 60 * 1000);
        assert_eq!(
            prefix_reason(&next, "outgoing-model", 100 + 6 * 60 * 1000),
            None,
            "the longest marker in {placement} remains warm"
        );
        assert_eq!(
            prefix_reason(&next, "outgoing-model", 100 + 61 * 60 * 1000).as_deref(),
            Some("expired_cache")
        );
    }
}
