//! Async gateway tests use the real HTTP proxy and immutable source ledger.
use super::*;
use crate::async_compaction::{
    bus::{Bus, Delivery},
    contract,
    provider::Transport,
};
use contract::{
    lineage::MessageRef,
    notice::{AdvanceNotice, ViewReady},
    view::{CompactionView, ViewRange},
};
include!("test_fixture.rs");
#[path = "completion_tests.rs"]
mod completion_tests;
#[path = "../../tests/support/fake_mc_catalog.rs"]
mod fake_mc_catalog;
const MAX_TOKENS: u64 = 1000;
const HELLO: &str = r#"[{"role":"user","content":"hello"}]"#;
const HELLO_NEXT: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]"#;

#[cfg(feature = "replay-harness")]
#[tokio::test]
async fn replay_advance_notice_hold_releases_durable_outbox() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let runtime = rig.runtime().await;
    let lane = StepLane {
        inner: rig.inner.clone(),
    };
    lane.replay_advance_notices(&runtime.reference, "hold")
        .await
        .unwrap();
    // The hold takes the publisher's gate, so this count cannot race an in-flight
    // publish. Admission must remain live while its notices stay in the outbox.
    let before = rig.bus.notices.lock().unwrap().len();
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let state = lane
                .replay_advance_notices(&runtime.reference, "status")
                .await
                .unwrap();
            if state["skipped"].as_u64().unwrap() > 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(rig.bus.notices.lock().unwrap().len(), before);
    lane.replay_advance_notices(&runtime.reference, "release")
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if rig.bus.notices.lock().unwrap().len() > before {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("released notice must reach the bus");
}

#[derive(Default)]
pub(crate) struct FakeMc {
    down: AtomicBool,
    bad_echo: AtomicBool,
    /// When set, Setup is refused with this `(code, provider_code)`.
    setup_refusal: Mutex<Option<(String, Option<String>)>>,
    calls: Mutex<Vec<Value>>,
    views: Mutex<BTreeMap<u64, CompactionView>>,
    ride: Mutex<Option<CompactionView>>,
    ceiling: Mutex<Option<Value>>,
    /// A Setup checkpoint the ready answer carries, `{tag_checkpoint, cut}`. A cut of
    /// `"$newest"` names the Setup request's newest message.
    checkpoint: Mutex<Option<Value>>,
    /// The tools the last composed catalog answer admitted, which ck-mc's authority
    /// gate checks a `ctx_*` tool call against.
    admitted: Mutex<Option<BTreeSet<String>>>,
    /// Answer the tool-provider `role.describe` without `compacting-preflight/v1`,
    /// as a Magic Context build that predates it does.
    no_compacting_preflight: AtomicBool,
}
fn refused(refusal: fake_mc_catalog::Refusal) -> CallError {
    CallError::Module(subc_protocol::ErrorBody {
        code: refusal.code.into(),
        message: refusal.message,
        detail: Some(json!({ "field": refusal.field })),
    })
}
#[async_trait]
impl Transport for FakeMc {
    async fn call(
        &self,
        _: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        assert_eq!(serde_json::to_value(&bind).unwrap()["harness"], "runner");
        assert_eq!(options.role_versions.unwrap()["compaction-provider"], "v1");
        let op: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(op.clone());
        if self.down.load(Ordering::SeqCst) {
            return Err(CallError::Module(subc_protocol::ErrorBody {
                code: "store_unavailable".into(),
                message: "offline".into(),
                detail: None,
            }));
        }
        // Each role keeps its own envelope: tool-provider ops are named requests,
        // `{name, arguments}`, and compaction-provider ops are `{method, params}`.
        // A provider routes on the member its role defines, so an op in the other
        // role's envelope is a request it does not recognize.
        let (named, name, p) = match (op.get("name"), op.get("method")) {
            (Some(name), None) => {
                let name = name.as_str().unwrap();
                assert!(
                    name == "tool.catalog" || name == "role.describe" || name.starts_with("ctx_"),
                    "only tool-provider ops and tool calls are named requests"
                );
                (true, name, &op["arguments"])
            }
            (None, Some(method)) => {
                let method = method.as_str().unwrap();
                assert_ne!(
                    method, "tool.catalog",
                    "tool.catalog must be a named request"
                );
                (false, method, &op["params"])
            }
            _ => panic!("unrecognized request shape: {op}"),
        };
        let value = match name {
            "role.describe" if named => {
                fake_mc_catalog::tool_describe(!self.no_compacting_preflight.load(Ordering::SeqCst))
            }
            "role.describe" => {
                json!({"majors":[{"version":"compaction-provider/v1","ops":["role.describe","compaction.setup","view.get","compaction.ride"]}],"implementation_version":"fake-async","capabilities":[],"serializer_profiles":["anthropic-messages"]})
            }
            "tool.catalog" => {
                let answer =
                    fake_mc_catalog::answer(fake_mc_catalog::MODULE, p).map_err(refused)?;
                if let Some(tools) = fake_mc_catalog::admitted(fake_mc_catalog::MODULE, p) {
                    *self.admitted.lock().unwrap() = Some(tools);
                }
                answer
            }
            tool if tool.starts_with("ctx_") => {
                fake_mc_catalog::gate(self.admitted.lock().unwrap().as_ref(), tool)
                    .map_err(refused)?;
                json!({"content":[{"type":"text","text":"queued"}],"isError":false})
            }
            "compaction.setup" => {
                assert_eq!(
                    bind.session,
                    p["session"].as_str().unwrap(),
                    "a single-session provider route must match Setup"
                );
                if let Some((code, provider_code)) = self.setup_refusal.lock().unwrap().clone() {
                    let mut refusal = json!({"answer":"refuse","request_id":p["request_id"],"code":code,"reason":"refused by the fake provider"});
                    if let Some(provider_code) = provider_code {
                        refusal["provider_code"] = json!(provider_code);
                    }
                    return Ok(serde_json::to_vec(&refusal).unwrap());
                }
                let mut value = json!({"answer":"ready","request_id":p["request_id"],"serializer_profile":if self.bad_echo.load(Ordering::SeqCst){"wrong"}else{"anthropic-messages"},"initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]}});
                if let Some(ceiling) = self.ceiling.lock().unwrap().clone() {
                    value["ceiling"] = ceiling;
                }
                if let Some(mut checkpoint) = self.checkpoint.lock().unwrap().clone() {
                    if checkpoint["cut"] == "$newest" {
                        checkpoint["cut"] = p["newest"]["mid"].clone();
                    }
                    value["checkpoint"] = checkpoint;
                }
                value
            }
            "view.get" => {
                json!({"answer":"view","view":self.views.lock().unwrap().get(&p["view_version"].as_u64().unwrap()).unwrap()})
            }
            "compaction.ride" => {
                // A real ride is a round trip to the provider and is never answered on
                // its first poll. Yield once so the caller sees it pending, as it would.
                tokio::task::yield_now().await;
                match self.ride.lock().unwrap().take() {
                    Some(view) => json!({"answer":"view","view":view}),
                    None => json!({"answer":"nothing"}),
                }
            }
            method => panic!("retired or unknown role operation {method}"),
        };
        Ok(serde_json::to_vec(&value).unwrap())
    }
}
struct IntakeGate {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[derive(Default)]
pub(crate) struct FakeBus {
    notices: Mutex<Vec<AdvanceNotice>>,
    incoming: Mutex<VecDeque<Delivery>>,
    acks: Mutex<Vec<String>>,
    receive_gate: Mutex<Option<IntakeGate>>,
    published: Mutex<Option<tokio::sync::mpsc::UnboundedSender<AdvanceNotice>>>,
}
#[async_trait]
impl Bus for FakeBus {
    async fn publish(&self, notice: &AdvanceNotice) -> Result<(), String> {
        self.notices.lock().unwrap().push(notice.clone());
        if let Some(published) = self.published.lock().unwrap().as_ref() {
            let _ = published.send(notice.clone());
        }
        Ok(())
    }
    async fn receive(&self) -> Result<Option<Delivery>, String> {
        let gate = self.receive_gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.release.await;
        }
        Ok(self.incoming.lock().unwrap().pop_front())
    }
    async fn ack(&self, receipt: &str) -> Result<(), String> {
        self.acks.lock().unwrap().push(receipt.into());
        Ok(())
    }
}
impl Rig {
    async fn runtime(&self) -> Arc<RuntimeSession> {
        let reference = reference_of("step-session");
        self.inner.stored_runtime(&reference).unwrap().unwrap()
    }
    async fn deliver(&self, view: CompactionView) {
        let ready = ViewReady::for_view(&view);
        self.mc
            .views
            .lock()
            .unwrap()
            .insert(view.view_version, view);
        self.bus.incoming.lock().unwrap().push_back(Delivery {
            receipt: format!("view-{}", ready.view_version),
            headers: ready.to_headers(),
        });
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if self
                    .bus
                    .acks
                    .lock()
                    .unwrap()
                    .contains(&format!("view-{}", ready.view_version))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("bus view persisted and acknowledged");
    }
    async fn fold(&self, version: u64) -> CompactionView {
        let runtime = self.runtime().await;
        let sources = self.sources().await;
        let last = sources.last().unwrap();
        let lineage = runtime.binding.lock().unwrap().scope.lineage_id();
        CompactionView::new(
            &runtime.reference,
            version,
            lineage,
            MessageRef {
                ordinal: last.ordinal,
                mid: last.mid.clone(),
            },
            vec![
                ViewRange::replace(0, 1, r#"[{"role":"user","content":"compact head"}]"#),
                ViewRange::keep(1, last.ordinal + 1),
            ],
        )
    }
}

#[tokio::test]
async fn setup_and_guidance_are_frozen_and_tags_replay_exactly() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let first = rig.forwarded_raw();
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    assert_eq!(rig.forwarded_raw()[1], first[0]);
    let calls = rig.mc.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .filter(|op| op["method"] == "compaction.setup")
            .count(),
        1
    );
    assert_eq!(
        calls
            .iter()
            .filter(|op| op["name"] == "tool.catalog")
            .count(),
        2
    );
    let setup = calls
        .iter()
        .find(|op| op["method"] == "compaction.setup")
        .unwrap();
    assert_eq!(setup["params"]["session"], "step-session");
    assert_eq!(
        setup["params"]["params"]["serializer_profile"],
        "anthropic-messages"
    );
    assert!(first[0].contains("§1§"));
    assert!(first[0].contains("Async context guidance."));
}
#[tokio::test]
async fn bus_view_is_fetched_and_applied_only_on_next_request() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let view = rig.fold(1).await;
    rig.deliver(view).await;
    assert!(rig.runtime().await.session.applied_view().is_none());
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    assert_eq!(
        rig.runtime()
            .await
            .session
            .applied_view()
            .unwrap()
            .view_version,
        1
    );
    assert!(rig.forwarded_raw()[1].contains("compact head"));
    assert!(!rig.forwarded_raw()[1].contains("§1§"));
    assert!(rig.forwarded_raw()[1].contains("§2§"));
}
#[tokio::test]
async fn setup_mismatch_or_outage_never_raw_forwards() {
    for mismatch in [false, true] {
        let rig = rig().await;
        rig.mc.bad_echo.store(mismatch, Ordering::SeqCst);
        rig.mc.down.store(!mismatch, Ordering::SeqCst);
        let response = rig.turn(HELLO).await;
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(rig.forwarded().is_empty());
    }
}
#[tokio::test(start_paused = true)]
async fn no_fitting_view_refuses_instead_of_raw_forwarding() {
    let rig = rig().await;
    *rig.mc.ceiling.lock().unwrap() = Some(json!({"at_share":0.9,"wait_ms":10}));
    let mut input = completion_tests::input();
    input.geometry.usable_hard = 1;
    let result = super::turn::apply(&rig.inner, &input).await;
    // The refusal stays retryable, so Claude Code's retries wait at the ceiling again,
    // and its message names the ceiling's cause, the request's size and the window.
    let thalamus_core::TransformOutcome::UnavailableWithMessage(message) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert!(message.starts_with("context_ceiling: "), "{message}");
    for field in ["cause: ", "size: ", "window: 1 tokens"] {
        assert!(message.contains(field), "{message}");
    }
    assert!(rig.forwarded().is_empty());
    assert!(rig
        .mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|op| op["method"] == "compaction.ride"));
}
#[tokio::test]
async fn side_request_keeps_main_context_view_tags_usage_and_overflow_unchanged() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    rig.deliver(rig.fold(1).await).await;
    let before = main_state(&rig);
    let estimate = rig
        .usage
        .estimate_request("step-session", &body(HELLO_NEXT));
    let notices = rig.bus.notices.lock().unwrap().len();
    assert!(rig.turn(r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"side"}]"#).await.starts_with("HTTP/1.1 200"));
    assert_eq!(main_state(&rig), before);
    assert_eq!(
        rig.usage
            .estimate_request("step-session", &body(HELLO_NEXT)),
        estimate
    );
    assert_eq!(rig.bus.notices.lock().unwrap().len(), notices);
    assert!(rig.runtime().await.session.applied_view().is_none());
}
fn main_state(rig: &Rig) -> Vec<String> {
    rig.mids
        .shared_store()
        .with_read(|conn| {
            let tables = [
                "cc_step_head",
                "cc_step_lineage",
                "cc_step_source",
                "cc_step_record",
                "cc_async_compaction_context",
                "cc_async_compaction_overflow",
                "cc_async_compaction_binding",
                "runner_compaction_state",
                "runner_tag_session",
                "runner_tag_message",
                "runner_tag_part",
            ];
            let mut result = Vec::new();
            for table in tables {
                let exists: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                    [table],
                    |r| r.get(0),
                )?;
                if !exists {
                    continue;
                }
                let mut statement = conn.prepare(&format!("SELECT * FROM {table} ORDER BY 1"))?;
                let count = statement.column_count();
                for row in statement.query_map([], |r| {
                    Ok((0..count)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })? {
                    result.push(format!("{table}:{}", row?));
                }
            }
            Ok(result)
        })
        .unwrap()
}

#[tokio::test]
async fn upstream_overflow_is_observed_without_retry_and_attached_only_to_next_ceiling_ride() {
    let rig = rig().await;
    *rig.mc.ceiling.lock().unwrap() = Some(json!({"at_share":0.9,"wait_ms":10,"on_overflow":true}));
    rig.provider.statuses.lock().unwrap().push_back(400);
    rig.provider.responses.lock().unwrap().push_back(br#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens > 200000 maximum"}}"#.to_vec());
    let response = rig.turn(HELLO).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    assert_eq!(
        rig.forwarded().len(),
        1,
        "no retry inside the provider request"
    );
    let overflow = rig
        .runtime()
        .await
        .session
        .pending_overflow()
        .unwrap()
        .unwrap();
    assert_eq!(overflow.overflow.reported_limit_tokens, Some(200000));
    assert!(rig
        .bus
        .notices
        .lock()
        .unwrap()
        .iter()
        .all(|n| !n.to_headers().contains_key("overflow")));
    // The ride brings no view, so the turn stops at the ceiling: the retryable 503,
    // whose message names the ceiling's cause, size and window.
    let stopped = rig.turn(HELLO).await;
    assert!(stopped.starts_with("HTTP/1.1 503"), "{stopped}");
    let body = error_body(&stopped);
    assert_eq!(body["error"]["type"], "overloaded_error");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.starts_with("context_ceiling: "), "{message}");
    for field in ["cause: ", "size: ", "window: "] {
        assert!(message.contains(field), "{message}");
    }
    let calls = rig.mc.calls.lock().unwrap();
    let ride = calls
        .iter()
        .find(|op| op["method"] == "compaction.ride")
        .unwrap();
    assert_eq!(ride["params"]["overflow"]["reported_limit_tokens"], 200000);
}
#[tokio::test]
async fn runner_state_loss_uses_new_lineage_without_descent_and_skips_old_tags() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    rig.deliver(rig.fold(1).await).await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let runtime = rig.runtime().await;
    let old = runtime.binding.lock().unwrap().scope.lineage_id();
    let lane = StepLane {
        inner: rig.inner.clone(),
    };
    lane.runner_state_lost(
        &runtime.reference,
        async_compaction::RecoveryFloors {
            tags: 1000,
            lineage_generation: 100,
            notice_seq: 100,
        },
    )
    .await
    .unwrap();
    assert!(runtime.session.applied_view().is_none());
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let new = runtime.binding.lock().unwrap().scope.lineage_id();
    assert_ne!(old, new);
    let last = rig.bus.notices.lock().unwrap().last().unwrap().to_headers();
    assert_eq!(last["lineage_id"], new);
    assert!(!last.contains_key("descends_from"));
    assert!(!last.contains_key("applied_view_version"));
    assert!(!last
        .get("events")
        .is_some_and(|events| events.contains("revert_below")));
    assert!(last["seq"].parse::<u64>().unwrap() > 100);
}
#[tokio::test]
async fn native_compact_installs_applied_cut_locally_without_provider_call() {
    use thalamus_core::hook_cut::{CutRequest, CutResponse, HookMessage, PROTOCOL_VERSION};
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let mut view = rig.fold(1).await;
    view.cut = Some(contract::view::ViewCut::new("native-cut", 0));
    view.digest = view.compute_digest();
    rig.deliver(view).await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let calls = rig.mc.calls.lock().unwrap().len();
    let request = CutRequest {
        protocol_version: PROTOCOL_VERSION,
        session_id: "step-session".into(),
        agent_id: None,
        trigger: "auto".into(),
        messages: vec![("user", "hello"), ("assistant", "hi"), ("user", "next")]
            .into_iter()
            .enumerate()
            .map(|(i, (role, text))| HookMessage {
                role: role.into(),
                text: text.into(),
                tool_use_ids: vec![],
                tool_result_ids: vec![],
                handle: format!("h{i}"),
            })
            .collect(),
    };
    let response = super::cut::cut(&rig.inner, request).await;
    assert!(
        matches!(response, CutResponse::Replacement { .. }),
        "{response:?}"
    );
    assert_eq!(rig.mc.calls.lock().unwrap().len(), calls);
    assert!(rig.cut_record().await.is_object());
    let rows = rig.decision_rows(2).await;
    assert!(rows
        .iter()
        .any(|r| r["step_timing"]["estimate_basis"] == "cold"));
}
#[tokio::test]
async fn registered_credentials_receive_the_exact_final_async_body() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let expected = rig.provider.bodies.lock().unwrap()[0].clone();
    let credentials = crate::gateway_tests::step_credentials(expected).await;
    *rig.credentials.write().unwrap() = Some(credentials);
    let response = rig
        .post_headers(
            "/v1/messages",
            &body(HELLO),
            "X-Ck-Instance: launch-token\r\nX-Api-Key: user-secret\r\n",
        )
        .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    let headers = rig.provider.headers.lock().unwrap();
    assert!(!headers[1].contains_key("x-ck-instance"));
    assert_ne!(
        headers[1].get("x-api-key").and_then(|v| v.to_str().ok()),
        Some("user-secret")
    );
}
#[tokio::test]
async fn clean_completion_persists_request_ratio_for_a_restarted_estimator() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let key = rig
        .mids
        .current_conversation_key("step-session", None)
        .unwrap();
    let sent = rig.provider.bodies.lock().unwrap()[0].clone();
    let counted = thalamus_core::counted_request_bytes(&sent);
    assert!(counted > 4);

    let restarted = thalamus_core::UsageStore::new();
    restarted
        .attach_persistence(rig.mids.shared_store())
        .unwrap();
    assert_eq!(restarted.estimate_tokens_for(&key, counted), Some(1));
}

#[path = "prefix_tests.rs"]
mod prefix_tests;

#[tokio::test]
async fn worker_guidance_uses_native_model_and_plain_catalog_names() {
    let rig = rig().await;
    let mut input = completion_tests::input();
    input.agent_id = Some("worker-a".into());
    let result = super::turn::apply(&rig.inner, &input).await;
    assert!(
        matches!(
            result.outcome,
            thalamus_core::TransformOutcome::Rewritten(_)
        ),
        "{:?}",
        result.outcome
    );
    let calls = rig.mc.calls.lock().unwrap();
    let request = calls
        .iter()
        .find(|op| op["name"] == "tool.catalog" && op["arguments"].get("composition").is_some())
        .unwrap();
    assert_eq!(request["arguments"]["system_text"]["preset"], "worker");
    assert_eq!(request["arguments"]["preset"], "worker");
    assert_eq!(
        request["arguments"]["system_text"]["params"],
        json!({"model":"claude-sonnet-5","compacting":true})
    );
    assert_eq!(
        request["arguments"]["composition"]["providers"][0]["tools"][0]["name"],
        "ctx_expand"
    );
    assert_eq!(
        request["arguments"]["composition"]["compaction"],
        json!({"provider": rig.inner.module_id})
    );
    let preflight = calls
        .iter()
        .find(|op| op["name"] == "tool.catalog" && op["arguments"].get("composition").is_none())
        .unwrap();
    assert_eq!(preflight["arguments"]["preset"], "worker");
    assert_eq!(
        preflight["arguments"]["params"],
        json!({"compacting": true})
    );
    let setup = calls
        .iter()
        .find(|op| op["method"] == "compaction.setup")
        .unwrap();
    assert_eq!(setup["params"]["session"], "step-session/worker-a");
}
/// Calls the fake provider the way subc-mcp delivers a model's tool call to it.
async fn tool_call(mc: &FakeMc, body: Value) -> Result<Value, CallError> {
    let options = CallOptions {
        role_versions: Some(
            [("compaction-provider".into(), "v1".into())]
                .into_iter()
                .collect(),
        ),
        ..CallOptions::default()
    };
    let bytes = Transport::call(
        mc,
        RouteTarget::ToolProvider {
            module_id: fake_mc_catalog::MODULE.into(),
        },
        BindIdentity::new(project(), "runner", "step-session"),
        serde_json::to_vec(&body).unwrap(),
        options,
    )
    .await?;
    Ok(serde_json::from_slice(&bytes).unwrap())
}
/// Magic Context serves ctx_reduce only to a session whose catalog it admitted as
/// compacting, and admits a composed request only if it lists exactly the tools
/// the request serves. So the preflight asks for the compacting tools with
/// `params.compacting` (it may not carry a composition), the composed request
/// lists the five tool names that preflight returned, and ctx_reduce then passes the
/// provider's authority gate.
#[tokio::test]
async fn compacting_preflight_lets_ctx_reduce_reach_the_authority_gate() {
    let rig = rig().await;
    let reduce = json!({"name": "ctx_reduce", "arguments": {"drop": "1"}});
    assert!(
        tool_call(&rig.mc, reduce.clone()).await.is_err(),
        "the gate refuses ctx_reduce before any compacting catalog is admitted"
    );
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    {
        let calls = rig.mc.calls.lock().unwrap();
        let catalogs: Vec<_> = calls
            .iter()
            .filter(|op| op["name"] == "tool.catalog")
            .collect();
        assert_eq!(catalogs.len(), 2);
        assert_eq!(
            catalogs[0]["arguments"],
            json!({
                "preset": "head",
                "params": {"compacting": true},
                "system_text": {"preset": "head", "params": {"compacting": true}}
            })
        );
        let composed = &catalogs[1]["arguments"];
        assert_eq!(composed["params"], json!({"compacting": true}));
        assert_eq!(
            composed["system_text"]["params"],
            json!({"compacting": true})
        );
        assert_eq!(
            composed["composition"]["compaction"],
            json!({"provider": "magic-context"})
        );
        let listed: Vec<_> = composed["composition"]["providers"][0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            listed,
            [
                "ctx_expand",
                "ctx_memory",
                "ctx_note",
                "ctx_reduce",
                "ctx_search"
            ]
        );
    }
    let answer = tool_call(&rig.mc, reduce)
        .await
        .expect("ctx_reduce passes the authority gate");
    assert_eq!(answer["isError"], false);
}
/// The guidance fetch depends on the compacting preflight, so attach requires the
/// provider to advertise it and refuses a provider without it as structural.
#[tokio::test]
async fn attach_requires_the_compacting_preflight_capability() {
    let mc = FakeMc::default();
    let root = std::env::temp_dir();
    assert_eq!(
        crate::fetch_and_classify_attach(&mc, fake_mc_catalog::MODULE, &root).await,
        crate::attach_check::AttachCheck::Ok
    );
    mc.no_compacting_preflight.store(true, Ordering::SeqCst);
    assert_eq!(
        crate::fetch_and_classify_attach(&mc, fake_mc_catalog::MODULE, &root).await,
        crate::attach_check::AttachCheck::Structural(
            "compaction_unavailable: missing tool-provider capability compacting-preflight/v1"
                .into()
        )
    );
}
#[tokio::test]
async fn ordinary_reopen_replays_stored_tag_bytes_without_lost_state_recovery() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let before = rig.forwarded_raw()[0].clone();
    let path: String = rig
        .mids
        .shared_store()
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    rig.inner.high_water.close().unwrap();
    let high_water =
        crate::high_water::open(rig.mids.shared_store(), std::path::Path::new(&path)).unwrap();
    assert!(!high_water.report().scrubbed);
    let reopened = StepLane::new(StepLaneConfig {
        high_water,
        transport: rig.mc.clone(),
        bus: Arc::new(FakeBus::default()),
        module_id: "magic-context".into(),
        mids: rig.mids.clone(),
        usage_store: UsageStore::new(),
        commands: CommandIntegration {
            commands: rig.inner.commands.commands.clone(),
            wake: Arc::new(Wake),
            response_observations: ResponseObservationStore::new(),
        },
        budgets: Budgets::default(),
    })
    .unwrap();
    reopened.recover_startup().await.unwrap();
    let mut input = completion_tests::input();
    input.body = body(HELLO_NEXT);
    input.wire_message_count = 3;
    let result = reopened.apply(&input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert_eq!(String::from_utf8_lossy(bytes), before);
}

#[tokio::test]
async fn native_compact_lifts_only_signed_loop_deferral_and_keeps_signed_bytes() {
    use thalamus_core::hook_cut::{CutRequest, CutResponse, HookMessage, PROTOCOL_VERSION};
    let rig = rig().await;
    let messages = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"thinking","thinking":"signed bytes","signature":"signature-unchanged"},{"type":"tool_use","id":"t","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"t","content":"tool output"}]}]"#;
    let mut envelope: Value = serde_json::from_slice(&body(messages)).unwrap();
    envelope["model"] = "claude-sonnet-5-5".into();
    envelope["thinking"] = json!({"type":"adaptive"});
    envelope["max_tokens"] = 4096.into();
    let bytes = serde_json::to_vec(&envelope).unwrap();
    assert!(rig
        .post_headers("/v1/messages", &bytes, "X-Ck-Instance: signed-instance\r\n")
        .await
        .starts_with("HTTP/1.1 200"));
    completion_tests::completed(&rig).await;
    let mut view = rig.fold(1).await;
    view.cut = Some(contract::view::ViewCut::new("signed-cut", 0));
    view.digest = view.compute_digest();
    rig.deliver(view).await;
    assert!(rig
        .post_headers("/v1/messages", &bytes, "X-Ck-Instance: signed-instance\r\n")
        .await
        .starts_with("HTTP/1.1 200"));
    completion_tests::completed(&rig).await;
    assert!(
        rig.runtime().await.session.applied_view().is_none(),
        "ordinary request defers the live signed loop"
    );
    let request = CutRequest {
        protocol_version: PROTOCOL_VERSION,
        session_id: "step-session".into(),
        agent_id: None,
        trigger: "manual".into(),
        messages: vec![
            HookMessage {
                role: "user".into(),
                text: "hello".into(),
                tool_use_ids: vec![],
                tool_result_ids: vec![],
                handle: "h0".into(),
            },
            HookMessage {
                role: "assistant".into(),
                text: "".into(),
                tool_use_ids: vec!["t".into()],
                tool_result_ids: vec![],
                handle: "h1".into(),
            },
            HookMessage {
                role: "user".into(),
                text: "".into(),
                tool_use_ids: vec![],
                tool_result_ids: vec!["t".into()],
                handle: "h2".into(),
            },
        ],
    };
    let response = super::cut::cut(&rig.inner, request).await;
    assert!(
        matches!(response, CutResponse::Replacement { .. }),
        "{response:?}"
    );
    assert_eq!(
        rig.runtime()
            .await
            .session
            .applied_view()
            .unwrap()
            .view_version,
        1
    );
    assert!(rig
        .post_headers("/v1/messages", &bytes, "X-Ck-Instance: signed-instance\r\n")
        .await
        .starts_with("HTTP/1.1 200"));
    let sent = rig.forwarded_raw();
    assert!(sent
        .last()
        .unwrap()
        .contains(r#""signature":"signature-unchanged""#));
    assert!(sent.last().unwrap().contains("drop_block"));
}

#[tokio::test]
async fn legacy_sync_tags_refuse_by_name_before_any_new_assignment() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let reference = reference_of("step-session");
    let exposed = rig.inner.tags.exposed(&reference).unwrap();
    // A record frozen by the synchronous step lane, carrying tags admission never
    // numbered.
    rig.mids.shared_store().with_conn_fenced(|conn|conn.execute_batch("UPDATE cc_step_record SET record_json=json_set(record_json,'$.fence.declaration_generation','synchronous-step')")).unwrap();
    let response = rig.turn(HELLO_NEXT).await;
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    assert!(response.contains("legacy_sync_tags"));
    assert_eq!(rig.inner.tags.exposed(&reference).unwrap(), exposed);
    assert_eq!(rig.forwarded().len(), 1);
}

/// A development store still holding per-part tag rows from an earlier build is
/// refused by name before anything is forwarded or numbered.
#[tokio::test]
async fn legacy_tag_rows_refuse_by_name_before_any_numbering() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let reference = reference_of("step-session");
    rig.mids
        .shared_store()
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO runner_tag_message VALUES (?1, 'old', 1, 'old-lineage')",
                [&reference],
            )?;
            conn.execute(
                "INSERT INTO runner_tag_part VALUES (?1, 'old', 0, 1, 'text', 'd', 'old')",
                [&reference],
            )?;
            Ok(())
        })
        .unwrap();
    let response = rig.turn(HELLO_NEXT).await;
    assert!(response.starts_with("HTTP/1.1 400"), "{response}");
    assert!(response.contains("legacy_tag_rows"));
    assert_eq!(rig.forwarded().len(), 1);
}

#[tokio::test]
async fn missed_view_ready_costs_only_a_ceiling_ride_not_unmanaged_forwarding() {
    let rig = rig().await;
    *rig.mc.ceiling.lock().unwrap() = Some(json!({"at_share":0.9,"wait_ms":100}));
    let messages=serde_json::to_string(&json!([{"role":"user","content":"history ".repeat(10000)},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}])).unwrap();
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let view = rig.fold(1).await;
    *rig.mc.ride.lock().unwrap() = Some(view);
    let counted = thalamus_core::counted_request_bytes(&rig.provider.bodies.lock().unwrap()[0]);
    rig.usage.record_with_counted_bytes(
        "step-session",
        thalamus_core::TransformUsage {
            current_total_input_tokens: 1000,
            context_limit_tokens: 200000,
        },
        2,
        999,
        true,
        Some(counted),
    );
    let mut input = completion_tests::input();
    input.body = body(&messages);
    input.wire_message_count = 3;
    input.geometry.usable_hard = 100;
    let result = super::turn::apply(&rig.inner, &input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert!(String::from_utf8_lossy(bytes).contains("compact head"));
    assert_eq!(
        rig.runtime()
            .await
            .session
            .applied_view()
            .unwrap()
            .view_version,
        1
    );
    assert!(rig.bus.incoming.lock().unwrap().is_empty());
    assert!(rig
        .mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|op| op["method"] == "compaction.ride"));
}

/// `Notify` stores one permit for a notification nobody was waiting on, so a
/// view_ready intake that happened between turns leaves a wake behind. A ride
/// must not take that stale wake as "a view arrived" and drop itself: here no
/// view arrives on the bus, so only the ride can supply one.
#[tokio::test]
async fn stale_ready_wake_does_not_cancel_a_ceiling_ride() {
    let rig = rig().await;
    *rig.mc.ceiling.lock().unwrap() = Some(json!({"at_share":0.9,"wait_ms":100}));
    let messages=serde_json::to_string(&json!([{"role":"user","content":"history ".repeat(10000)},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}])).unwrap();
    assert!(rig.turn(&messages).await.starts_with("HTTP/1.1 200"));
    let view = rig.fold(1).await;
    *rig.mc.ride.lock().unwrap() = Some(view);
    let counted = thalamus_core::counted_request_bytes(&rig.provider.bodies.lock().unwrap()[0]);
    rig.usage.record_with_counted_bytes(
        "step-session",
        thalamus_core::TransformUsage {
            current_total_input_tokens: 1000,
            context_limit_tokens: 200000,
        },
        2,
        999,
        true,
        Some(counted),
    );
    // An earlier intake's wake, with no turn waiting for it.
    rig.runtime().await.ready.notify_one();
    let mut input = completion_tests::input();
    input.body = body(&messages);
    input.wire_message_count = 3;
    input.geometry.usable_hard = 100;
    let result = super::turn::apply(&rig.inner, &input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert!(String::from_utf8_lossy(bytes).contains("compact head"));
    assert_eq!(
        rig.runtime()
            .await
            .session
            .applied_view()
            .unwrap()
            .view_version,
        1
    );
}

/// The same stale wake must not drop a model-change ride either.
#[tokio::test]
async fn stale_ready_wake_does_not_cancel_a_model_change_ride() {
    let rig = rig().await;
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let view = rig.fold(1).await;
    *rig.mc.ride.lock().unwrap() = Some(view);
    rig.runtime().await.ready.notify_one();
    let mut input = completion_tests::input();
    input.body = String::from_utf8(body(HELLO_NEXT))
        .unwrap()
        .replace("claude-sonnet-5", "claude-haiku-4-5")
        .into_bytes();
    input.wire_message_count = 3;
    let result = super::turn::apply(&rig.inner, &input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    assert!(rig
        .mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|op| op["method"] == "compaction.ride"));
    assert!(
        String::from_utf8_lossy(bytes).contains("compact head"),
        "the ride's view must be applied to the request that rode"
    );
}

/// Status names the last turn's Setup refusal by its typed codes, so a caller
/// waiting out a provider that is still starting can tell that refusal from any
/// other without parsing the provider's reason text. A turn whose Setup is not
/// refused clears it.
#[tokio::test]
async fn status_reports_the_last_setup_refusal_by_its_typed_codes() {
    let rig = rig().await;
    *rig.mc.setup_refusal.lock().unwrap() =
        Some(("provider_busy".into(), Some("bus_not_ready".into())));
    let refused = rig.turn(HELLO).await;
    assert!(refused.starts_with("HTTP/1.1 503"), "{refused}");
    let status = super::status::snapshot(&rig.mids, &rig.inner.step_stats).unwrap();
    assert_eq!(
        status["last_setup_refusal"],
        json!({"code": "provider_busy", "provider_code": "bus_not_ready"})
    );
    *rig.mc.setup_refusal.lock().unwrap() = None;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let status = super::status::snapshot(&rig.mids, &rig.inner.step_stats).unwrap();
    assert!(status["last_setup_refusal"].is_null(), "{status}");
}

#[tokio::test]
async fn setup_identity_mismatch_is_http_terminal_and_never_retries() {
    let rig = rig().await;
    *rig.mc.setup_refusal.lock().unwrap() = Some(("setup_identity_mismatch".into(), None));
    let refused = rig.turn(HELLO).await;
    assert!(
        refused.starts_with("HTTP/1.1 400"),
        "identity mismatch must be terminal at the HTTP boundary: {refused}"
    );
    let (headers, body) = refused.split_once("\r\n\r\n").unwrap();
    let mut payload = Vec::new();
    if headers
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut source = body.as_bytes();
        loop {
            let end = source
                .windows(2)
                .position(|bytes| bytes == b"\r\n")
                .unwrap();
            let length =
                usize::from_str_radix(std::str::from_utf8(&source[..end]).unwrap(), 16).unwrap();
            source = &source[end + 2..];
            if length == 0 {
                break;
            }
            payload.extend_from_slice(&source[..length]);
            assert_eq!(&source[length..length + 2], b"\r\n");
            source = &source[length + 2..];
        }
    } else {
        payload.extend_from_slice(body.as_bytes());
    }
    let body: Value = serde_json::from_slice(&payload).unwrap();
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "setup_identity_mismatch: The session's route does not match its Setup."
    );
    assert!(rig.forwarded_raw().is_empty());
    let completed = completion_tests::completed(&rig).await;
    assert_eq!(completed.len(), 1);
    assert_eq!(
        completed[0].state,
        thalamus_core::mid::cc_step_state::CompletionState::Unclean
    );
    for _ in 0..3 {
        let status = super::status::snapshot(&rig.mids, &rig.inner.step_stats).unwrap();
        let code = contract::errors::RefuseCode::from_code(
            status["last_setup_refusal"]["code"].as_str().unwrap(),
        );
        assert!(code.is_setup_identity_mismatch());
        assert!(!code.retryable());
        tokio::task::yield_now().await;
    }
    assert_eq!(
        rig.mc
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "compaction.setup")
            .count(),
        1
    );
}

#[tokio::test]
async fn setup_other_refusals_remain_http_unavailable() {
    for code in ["provider_busy", "future_setup_refusal"] {
        let rig = rig().await;
        *rig.mc.setup_refusal.lock().unwrap() =
            Some((code.into(), Some("setup_identity_mismatch".into())));
        let refused = rig.turn(HELLO).await;
        assert!(
            refused.starts_with("HTTP/1.1 503"),
            "only the explicit role code is terminal: {refused}"
        );
        assert!(rig.forwarded_raw().is_empty());
        assert_eq!(
            rig.mc
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == "compaction.setup")
                .count(),
            1
        );
    }
}

/// A provider reads the transcript only after an advance notice, and the model
/// may call ctx_reduce on a tag it was just shown, so a turn's notice must go out
/// at once, not after a view_ready fetch that is waiting for a message.
#[tokio::test]
async fn advance_notice_is_published_while_view_intake_waits() {
    let rig = rig().await;
    let (entered, intake_entered) = tokio::sync::oneshot::channel();
    let (release, intake_release) = tokio::sync::oneshot::channel();
    *rig.bus.receive_gate.lock().unwrap() = Some(IntakeGate {
        entered,
        release: intake_release,
    });
    let (published, mut notices) = tokio::sync::mpsc::unbounded_channel();
    *rig.bus.published.lock().unwrap() = Some(published);

    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    intake_entered.await.expect("view intake reached its fetch");
    let first = notices.recv().await.expect("the first notice is published");
    let reference = reference_of("step-session");
    assert_eq!(first.message_id(), format!("{reference}:advanced:1"));
    assert_eq!(first.through_ordinal, 0);

    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    // A turn can publish initial and final advances for the same transcript tip.
    // Wait past any remaining first-turn notices, not just the next publication.
    let second = loop {
        let notice = notices
            .recv()
            .await
            .expect("the next turn's notice is published");
        if notice.through_ordinal > first.through_ordinal {
            break notice;
        }
    };
    let seq = second.to_headers()["seq"].parse::<u64>().unwrap();
    assert!(seq > 1);
    assert_eq!(second.message_id(), format!("{reference}:advanced:{seq}"));
    assert_eq!(second.through_ordinal, 2);
    assert_ne!(second.through_digest, first.through_digest);
    let runtime = rig.runtime().await;
    assert_eq!(
        second.to_headers()["lineage_id"],
        runtime.binding.lock().unwrap().scope.lineage_id()
    );
    assert!(
        !release.is_closed(),
        "view intake is still waiting for release"
    );
    release.send(()).expect("release the pending view intake");
}

#[tokio::test]
async fn sidecar_restore_renumbers_above_the_bound_and_skips_notices_and_lineages() {
    let rig = rig().await;
    assert!(
        !rig.inner.high_water.report().scrubbed,
        "fresh installs are not restores"
    );
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let before = rig.forwarded_raw()[0].clone();
    let runtime = rig.runtime().await;
    let binding = runtime.binding.lock().unwrap().clone();
    let shared = rig.mids.shared_store();
    let path: String = shared
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let backup = std::path::Path::new(&path).with_extension("older.db");
    shared
        .with_read(|c| c.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    // After the backup the conversation exposed a higher number, which the restored
    // copy does not remember.
    let lost_tag = rig.inner.tags.exposed(&runtime.reference).unwrap() + 1;
    rig.inner.tags.expose(&runtime.reference, lost_tag).unwrap();
    let lost_notice = runtime
        .session
        .advanced(thalamus_runner_core::compaction::NoticeInput {
            lineage: &binding.scope.lineage_id(),
            descent: None,
            through_ordinal: 0,
            message: &json!({"mid":"lost"}),
            est_tokens: 1,
            model: "model",
            window: None,
            last_usage: None,
        })
        .unwrap()
        .seq;
    let lost_scope = rig
        .inner
        .ledger
        .fork(&binding.scope, &binding.scope.conversation_key, None)
        .unwrap();
    {
        let actor = rig.inner.ledger.actor(&lost_scope).await.unwrap();
        let raw = br#"{"role":"user","content":"lost fork"}"#.to_vec();
        actor
            .admit(thalamus_core::mid::cc_step_state::SourceMessage::native(
                0,
                raw.clone(),
                raw,
            ))
            .unwrap();
    }
    let reads =
        crate::runner_read::RunnerRead::from_mids(&rig.mids, rig.inner.high_water.clone()).unwrap();
    let lost_head = reads.test_head(project(), "step-session");
    let lost_version = lost_head.history_version.unwrap();
    assert_eq!(lost_version, lost_scope.epoch);
    rig.inner.high_water.close().unwrap();
    let source = rusqlite::Connection::open(&backup).unwrap();
    let mut destination = rusqlite::Connection::open(&path).unwrap();
    rusqlite::backup::Backup::new(&source, &mut destination)
        .unwrap()
        .run_to_completion(256, Duration::ZERO, None)
        .unwrap();
    drop(destination);
    let handle = crate::high_water::open(shared, std::path::Path::new(&path)).unwrap();
    assert!(handle.report().scrubbed);
    let restored_bus = Arc::new(FakeBus::default());
    let lane = StepLane::new(StepLaneConfig {
        high_water: handle.clone(),
        transport: rig.mc.clone(),
        bus: restored_bus.clone(),
        module_id: "magic-context".into(),
        mids: rig.mids.clone(),
        usage_store: UsageStore::new(),
        commands: CommandIntegration {
            commands: rig.inner.commands.commands.clone(),
            wake: Arc::new(Wake),
            response_observations: ResponseObservationStore::new(),
        },
        budgets: Budgets::default(),
    })
    .unwrap();
    lane.recover_startup().await.unwrap();
    let recovered = lane
        .inner
        .stored_runtime(&runtime.reference)
        .unwrap()
        .unwrap();
    recovered
        .session
        .publish_pending(restored_bus.as_ref())
        .await
        .unwrap();
    assert!(
        restored_bus
            .notices
            .lock()
            .unwrap()
            .iter()
            .all(|notice| notice.seq > lost_notice),
        "even the first recovery notice must not reuse an id"
    );
    let scope = recovered.binding.lock().unwrap().scope.clone();
    assert!(
        scope.epoch > lost_scope.epoch,
        "restored lineage generation was reused"
    );
    assert_ne!(scope.lineage_id(), binding.scope.lineage_id());
    let mut input = completion_tests::input();
    input.body = body(HELLO_NEXT);
    input.wire_message_count = 3;
    let result = lane.apply(&input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    // The surviving messages go out again on the new lineage with the same bytes
    // under new numbers, every one above any number the model may have seen.
    let replayed = String::from_utf8_lossy(bytes).into_owned();
    let (numbers, unnumbered) = split_tags(&replayed);
    assert!(!numbers.is_empty());
    assert!(
        numbers.iter().all(|n| *n > lost_tag),
        "restored numbers {numbers:?} reuse one at or below {lost_tag}"
    );
    assert_eq!(unnumbered, split_tags(&before).1);
    let reads = crate::runner_read::RunnerRead::from_mids(&rig.mids, handle.clone()).unwrap();
    let restored_head = reads.test_head(project(), "step-session");
    assert!(
        restored_head.history_version.unwrap() > lost_version,
        "restored head reused a history version it already served"
    );
    let next = recovered
        .session
        .advanced(thalamus_runner_core::compaction::NoticeInput {
            lineage: &scope.lineage_id(),
            descent: None,
            through_ordinal: 0,
            message: &json!({"mid":"after"}),
            est_tokens: 1,
            model: "model",
            window: None,
            last_usage: None,
        })
        .unwrap();
    assert!(next.seq > lost_notice, "restored notice id was reused");
    assert!(!next.to_headers().contains_key("descends_from"));
}

/// The `§N§ ` prefixes in `text`, and the text without them.
fn split_tags(text: &str) -> (Vec<u64>, String) {
    let mut numbers = Vec::new();
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('§') {
        out.push_str(&rest[..at]);
        let after = &rest[at + '§'.len_utf8()..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 && after[digits..].starts_with("§ ") {
            numbers.push(after[..digits].parse().unwrap());
            rest = &after[digits + "§ ".len()..];
        } else {
            out.push('§');
            rest = after;
        }
    }
    out.push_str(rest);
    (numbers, out)
}

/// The JSON error body of an HTTP response the proxy wrote, chunked or not.
fn error_body(response: &str) -> Value {
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    if !headers
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return serde_json::from_str(body).unwrap();
    }
    let mut payload = Vec::new();
    let mut source = body.as_bytes();
    loop {
        let end = source
            .windows(2)
            .position(|bytes| bytes == b"\r\n")
            .unwrap();
        let length =
            usize::from_str_radix(std::str::from_utf8(&source[..end]).unwrap(), 16).unwrap();
        source = &source[end + 2..];
        if length == 0 {
            break;
        }
        payload.extend_from_slice(&source[..length]);
        source = &source[length + 2..];
    }
    serde_json::from_slice(&payload).unwrap()
}

fn setup_calls(rig: &Rig) -> Vec<Value> {
    rig.mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "compaction.setup")
        .cloned()
        .collect()
}

/// The session reference the gateway keys a Claude Code session under: the contract's
/// function over the gateway's module id, given as the literal `thalamus` so a change to
/// `DEFAULT_MODULE_ID` fails the test, harness `claude-code` and the session; no project
/// folder.
fn reference_of(session: &str) -> String {
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: "thalamus",
        harness: HARNESS_CLAUDE_CODE,
        session,
    })
}

/// The served conversation's reply after `HELLO_NEXT`, as the fake provider answers.
const HELLO_MORE: &str = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"},{"role":"assistant","content":"ok"},{"role":"user","content":"more"}]"#;

/// A new Claude Code session whose first request carries a managed conversation's
/// replies byte for byte (a fork, or a resume into a new session id) is refused at
/// once with a worded terminal error, before anything of it is written. The
/// conversation it was copied from goes on being served.
#[tokio::test]
async fn gateway_fork_digest_refused_but_inflight_admitted() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let setups = setup_calls(&rig).len();
    let forwarded = rig.forwarded().len();
    let refused = rig.turn_in("forked-session", HELLO_NEXT).await;
    assert!(refused.starts_with("HTTP/1.1 400"), "{refused}");
    let body = error_body(&refused);
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(
        body["error"]["message"],
        "fork_unsupported: Forks aren't supported for Magic Context sessions; use undo instead."
    );
    assert_eq!(rig.forwarded().len(), forwarded, "nothing went upstream");
    assert_eq!(setup_calls(&rig).len(), setups, "no Setup for the fork");
    assert!(!crate::async_compaction::Session::is_bound(
        &rig.mids.shared_store(),
        &reference_of("forked-session")
    )
    .unwrap());
    let key = rig
        .mids
        .current_conversation_key("forked-session", None)
        .unwrap();
    assert!(
        rig.inner.ledger.head(&key).unwrap().is_none(),
        "no message of the fork was admitted"
    );
    // The served conversation's next turn carries the same replies and is admitted.
    assert!(rig.turn(HELLO_MORE).await.starts_with("HTTP/1.1 200"));
    assert_eq!(rig.forwarded().len(), forwarded + 1);
    // A conversation already being served is never checked, even when another
    // session's conversation holds every reply it carries.
    let other = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"elsewhere"},{"role":"user","content":"next"}]"#;
    assert!(rig
        .turn_in("served-session", other)
        .await
        .starts_with("HTTP/1.1 200"));
    let reply = crate::async_compaction::admission::witness_digest(
        br#"{"role":"assistant","content":"elsewhere"}"#,
    );
    rig.mids
        .shared_store()
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO cc_async_compaction_fork_witness VALUES (?1,?2,'step-session')",
                rusqlite::params![reply, reference_of("step-session")],
            )?;
            Ok(())
        })
        .unwrap();
    let continued = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"elsewhere"},{"role":"user","content":"next"},{"role":"assistant","content":"ok"},{"role":"user","content":"more"}]"#;
    let served = rig.turn_in("served-session", continued).await;
    assert!(served.starts_with("HTTP/1.1 200"), "{served}");
}

/// A fork carries every reply of the conversation it copies. A new session holding
/// one managed reply among replies no managed conversation holds is not a copy of
/// one, and is admitted.
#[tokio::test]
async fn a_new_session_holding_one_managed_reply_among_others_is_admitted() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let mixed = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"},{"role":"assistant","content":"a reply no conversation holds"},{"role":"user","content":"more"}]"#;
    let admitted = rig.turn_in("mixed-session", mixed).await;
    assert!(admitted.starts_with("HTTP/1.1 200"), "{admitted}");
}

/// A Setup checkpoint's cut message missing from a later lineage (a rewind went
/// past it) numbers that lineage from its first message with the same checkpoint.
/// That lineage claims no descent, so none of the earlier lineage's frozen bytes,
/// which showed the history before the cut without a number, carry over.
#[tokio::test]
async fn gateway_setup_checkpoint_cut_gone_numbers_from_the_lineage_start() {
    let rig = rig().await;
    *rig.mc.checkpoint.lock().unwrap() = Some(json!({"tag_checkpoint": 500, "cut": "$newest"}));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    assert_eq!(split_tags(&rig.forwarded_raw()[0]).0, [501]);
    assert!(rig.turn(HELLO_MORE).await.starts_with("HTTP/1.1 200"));
    assert_eq!(split_tags(&rig.forwarded_raw()[1]).0, [501, 502, 503]);
    let rewound = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"instead"}]"#;
    let response = rig.turn(rewound).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(split_tags(&rig.forwarded_raw()[2]).0, [501, 502, 503]);
}

/// A brand-new session never carries a reply, so a first prompt equal to a managed
/// conversation's is admitted; so is a session resumed from before the gateway
/// managed it, whose replies no managed conversation holds, numbered from its start.
#[tokio::test]
async fn gateway_new_session_with_an_identical_first_prompt_is_admitted() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    assert!(rig
        .turn_in("same-prompt-session", HELLO)
        .await
        .starts_with("HTTP/1.1 200"));
    let resumed = r#"[{"role":"user","content":"hello"},{"role":"assistant","content":"an earlier reply"},{"role":"user","content":"next"}]"#;
    assert!(rig
        .turn_in("resumed-session", resumed)
        .await
        .starts_with("HTTP/1.1 200"));
    let forwarded = rig.forwarded_raw();
    let (numbers, _) = split_tags(forwarded.last().unwrap());
    assert_eq!(numbers, [1, 2, 3], "numbered from its start");
}

/// A Setup checkpoint anchors the conversation's numbers: with its cut at a message
/// the conversation holds, that message shows the checkpoint plus one and the earlier
/// history no number; a cut the conversation does not hold numbers from its start.
#[tokio::test]
async fn gateway_setup_checkpoint_anchors_numbering_at_its_cut() {
    for (cut, expected) in [
        ("$newest", vec![501]),
        ("ccm-elsewhere", vec![501, 502, 503]),
    ] {
        let rig = rig().await;
        *rig.mc.checkpoint.lock().unwrap() = Some(json!({"tag_checkpoint": 500, "cut": cut}));
        assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
        let (numbers, _) = split_tags(&rig.forwarded_raw()[0]);
        assert_eq!(numbers, expected, "cut {cut}");
        // Replies keep counting from there.
        assert!(rig.turn(HELLO_MORE).await.starts_with("HTTP/1.1 200"));
        let (numbers, _) = split_tags(&rig.forwarded_raw()[1]);
        let last = *expected.last().unwrap();
        assert_eq!(
            &numbers[numbers.len() - 2..],
            [last + 1, last + 2],
            "cut {cut}"
        );
    }
}

/// Every Setup answer's checkpoint is honoured before a number is frozen: after a
/// refused Setup, on the ready answer that follows, and on a recorded answer that is
/// replayed without a call (as after a crash between recording and anchoring).
#[tokio::test]
async fn gateway_setup_checkpoint_is_honoured_on_every_setup() {
    let rig = rig().await;
    *rig.mc.checkpoint.lock().unwrap() = Some(json!({"tag_checkpoint": 70, "cut": "ccm-0"}));
    *rig.mc.setup_refusal.lock().unwrap() = Some(("provider_busy".into(), None));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 503"));
    *rig.mc.setup_refusal.lock().unwrap() = None;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert_eq!(split_tags(&rig.forwarded_raw()[0]).0, [71]);
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    assert_eq!(split_tags(&rig.forwarded_raw()[1]).0, [71, 72, 73]);
    assert_eq!(setup_calls(&rig).len(), 2);

    // A recorded answer the gateway replays without a call anchors the same way.
    let rig = rig_with_recorded_setup(json!({"tag_checkpoint": 40, "cut": "ccm-0"})).await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(
        setup_calls(&rig).is_empty(),
        "the recorded answer was replayed"
    );
    assert_eq!(split_tags(&rig.forwarded_raw()[0]).0, [41]);
}

/// A rig whose store already holds a ready Setup answer for the test conversation,
/// carrying `checkpoint`, with no anchor and no number frozen yet.
async fn rig_with_recorded_setup(checkpoint: Value) -> Rig {
    let rig = rig().await;
    let answer = json!({"answer":"ready","request_id":"recorded","serializer_profile":"anthropic-messages","initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"checkpoint":checkpoint});
    rig.mids
        .shared_store()
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO cc_async_compaction_setup VALUES (?1,?2)",
                rusqlite::params![
                    reference_of("step-session"),
                    serde_json::to_vec(&answer).unwrap()
                ],
            )?;
            Ok(())
        })
        .unwrap();
    rig
}

/// Claude Code has no standalone Magic Context to hand a session back to, and a
/// runner that cannot take a checkpoint cannot number a moved session: both Setup
/// refusals end the request with a worded terminal error, never the retryable 503.
#[tokio::test]
async fn standalone_and_checkpoint_setup_refusals_are_http_terminal() {
    for code in [
        "standalone_session_not_migrated",
        "tag_checkpoint_unsupported",
    ] {
        assert_setup_refusal_is_http_terminal(code).await;
    }
}

/// Magic Context cannot move a conversation whose state from its earlier full-array
/// route it cannot read: the Setup refusal this contract version does not name is
/// recognised by its exact code and ends the request with a worded terminal error.
#[tokio::test]
async fn full_array_state_unreadable_is_http_terminal() {
    assert_setup_refusal_is_http_terminal("full_array_state_unreadable").await;
}

/// Magic Context cannot move a conversation whose full-array state matches more than
/// one key: refused terminally by exact name, like the unreadable state.
#[tokio::test]
async fn full_array_key_ambiguous_is_http_terminal() {
    assert_setup_refusal_is_http_terminal("full_array_key_ambiguous").await;
}

async fn assert_setup_refusal_is_http_terminal(code: &str) {
    let rig = rig().await;
    *rig.mc.setup_refusal.lock().unwrap() = Some((code.into(), None));
    let refused = rig.turn(HELLO).await;
    assert!(refused.starts_with("HTTP/1.1 400"), "{code}: {refused}");
    assert_eq!(
        error_body(&refused)["error"]["message"],
        format!("{code}: refused by the fake provider")
    );
    assert!(rig.forwarded_raw().is_empty());
}

/// An image-only tool result shows its number as a text block placed first inside
/// the `tool_result`, before the image, in the request the provider receives, with
/// the cache-marker budget intact, and the same bytes on the next turn.
#[tokio::test]
async fn image_label_reaches_the_provider_inside_its_tool_result() {
    let rig = rig().await;
    let image = r#"{"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}"#;
    let screenshot = format!(
        r#"[{{"role":"user","content":"look"}},{{"role":"assistant","content":[{{"type":"tool_use","id":"toolu_1","name":"screenshot","input":{{}}}}]}},{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":[{image}]}}]}}]"#
    );
    let labelled = format!(
        r#"{{"type":"tool_result","tool_use_id":"toolu_1","content":[{{"type":"text","text":"§2§ [image]"}},{image}"#
    );
    assert!(rig.turn(&screenshot).await.starts_with("HTTP/1.1 200"));
    let next = format!(
        r#"{}{{"role":"assistant","content":"ok"}},{{"role":"user","content":"again"}}]"#,
        screenshot.strip_suffix(']').unwrap().to_owned() + ","
    );
    assert!(rig.turn(&next).await.starts_with("HTTP/1.1 200"));
    for body in rig.forwarded_raw() {
        assert!(body.contains(&labelled), "{body}");
        assert_eq!(body.matches("[image]").count(), 1, "{body}");
        assert!(body.matches("cache_control").count() <= 4, "{body}");
    }
}

/// A restore of an older copy of the gateway's store starts the conversation's new
/// lineage numbered right after the sidecar's tag high-water, whatever the Setup
/// checkpoint says. The new lineage exists before the new Setup, which runs once
/// for it: no lineage gets a second ready Setup answer, since later requests replay
/// the recorded one.
#[tokio::test]
async fn gateway_restore_starts_at_sidecar_high_water() {
    let rig = rig().await;
    *rig.mc.checkpoint.lock().unwrap() = Some(json!({"tag_checkpoint": 3, "cut": "$newest"}));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let runtime = rig.runtime().await;
    let old_lineage = runtime.binding.lock().unwrap().scope.lineage_id();
    let shared = rig.mids.shared_store();
    let path: String = shared
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let backup = std::path::Path::new(&path).with_extension("restore-start.db");
    shared
        .with_read(|c| c.backup(rusqlite::DatabaseName::Main, &backup, None))
        .unwrap();
    // After the backup the conversation showed higher numbers, which the restored
    // copy does not remember.
    let lost = rig.inner.tags.exposed(&runtime.reference).unwrap() + 20;
    rig.inner.tags.expose(&runtime.reference, lost).unwrap();
    rig.inner.high_water.close().unwrap();
    let source = rusqlite::Connection::open(&backup).unwrap();
    let mut destination = rusqlite::Connection::open(&path).unwrap();
    rusqlite::backup::Backup::new(&source, &mut destination)
        .unwrap()
        .run_to_completion(256, Duration::ZERO, None)
        .unwrap();
    drop(destination);
    let handle = crate::high_water::open(shared, std::path::Path::new(&path)).unwrap();
    assert!(handle.report().scrubbed);
    let high_water = handle.floor(thalamus_runner_core::high_water::TAGS.name);
    assert!(high_water >= lost, "the sidecar bounds every number shown");
    let lane = StepLane::new(StepLaneConfig {
        high_water: handle.clone(),
        transport: rig.mc.clone(),
        bus: Arc::new(FakeBus::default()),
        module_id: "magic-context".into(),
        mids: rig.mids.clone(),
        usage_store: UsageStore::new(),
        commands: CommandIntegration {
            commands: rig.inner.commands.commands.clone(),
            wake: Arc::new(Wake),
            response_observations: ResponseObservationStore::new(),
        },
        budgets: Budgets::default(),
    })
    .unwrap();
    lane.recover_startup().await.unwrap();
    let recovered = lane
        .inner
        .stored_runtime(&runtime.reference)
        .unwrap()
        .unwrap();
    let new_lineage = recovered.binding.lock().unwrap().scope.lineage_id();
    assert_ne!(new_lineage, old_lineage);
    let setups_before = setup_calls(&rig);
    assert!(
        setups_before
            .iter()
            .all(|setup| setup["params"]["lineage_id"] == old_lineage),
        "the new lineage exists before any Setup for it"
    );
    let mut input = completion_tests::input();
    input.body = body(HELLO_MORE);
    input.wire_message_count = 5;
    let result = lane.apply(&input).await;
    let thalamus_core::TransformOutcome::Rewritten(bytes) = &result.outcome else {
        panic!("{:?}", result.outcome)
    };
    let (numbers, _) = split_tags(&String::from_utf8_lossy(bytes));
    assert_eq!(
        numbers.first(),
        Some(&(high_water + 1)),
        "the new lineage starts right after the sidecar's high-water: {numbers:?}"
    );
    let setups = setup_calls(&rig);
    assert_eq!(setups.len(), setups_before.len() + 1);
    assert_eq!(setups.last().unwrap()["params"]["lineage_id"], new_lineage);
    let mut lineages: Vec<_> = setups
        .iter()
        .map(|setup| setup["params"]["lineage_id"].as_str().unwrap().to_owned())
        .collect();
    let all = lineages.len();
    lineages.sort();
    lineages.dedup();
    assert_eq!(lineages.len(), all, "no lineage ran Setup twice");
}

/// The rows of `reference` in the fork-evidence table.
fn witness_rows(rig: &Rig, reference: &str) -> i64 {
    rig.mids
        .shared_store()
        .with_read(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM cc_async_compaction_fork_witness WHERE session_ref=?1",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn unbind(rig: &Rig, reference: &str) {
    rig.mids
        .shared_store()
        .with_conn_fenced(|conn| {
            conn.execute(
                "DELETE FROM cc_async_compaction_binding WHERE session_ref=?1",
                [reference],
            )?;
            Ok(())
        })
        .unwrap();
}

/// Fork evidence lives and dies with its conversation: once a conversation's binding
/// is removed and its evidence forgotten, as an expiry must do, no witness row of it
/// is left, and a new session carrying its replies is admitted as new.
#[tokio::test]
async fn an_expired_conversation_leaves_no_fork_evidence() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let reference = reference_of("step-session");
    assert!(witness_rows(&rig, &reference) > 0);
    unbind(&rig, &reference);
    rig.runtime().await.session.forget_fork_witness().unwrap();
    assert_eq!(witness_rows(&rig, &reference), 0);
    let copied = rig.turn_in("copied-session", HELLO_NEXT).await;
    assert!(copied.starts_with("HTTP/1.1 200"), "{copied}");
}

/// A witness counts only while its conversation is still bound, so even evidence
/// left behind by a removal that did not forget it never marks a fork.
#[tokio::test]
async fn a_fork_witness_counts_only_while_its_conversation_is_bound() {
    let rig = rig().await;
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    let reference = reference_of("step-session");
    unbind(&rig, &reference);
    assert!(witness_rows(&rig, &reference) > 0);
    let copied = rig.turn_in("copied-session", HELLO_NEXT).await;
    assert!(copied.starts_with("HTTP/1.1 200"), "{copied}");
}
