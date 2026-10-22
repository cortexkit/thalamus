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
#[derive(Default)]
pub(crate) struct FakeBus {
    notices: Mutex<Vec<AdvanceNotice>>,
    incoming: Mutex<VecDeque<Delivery>>,
    acks: Mutex<Vec<String>>,
    receive_delay: Mutex<Option<Duration>>,
}
#[async_trait]
impl Bus for FakeBus {
    async fn publish(&self, notice: &AdvanceNotice) -> Result<(), String> {
        self.notices.lock().unwrap().push(notice.clone());
        Ok(())
    }
    async fn receive(&self) -> Result<Option<Delivery>, String> {
        // A real fetch waits for a message before returning empty.
        let delay = *self.receive_delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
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
        let reference = cortexkit_role_llm_runner::session_ref::session_ref(
            HARNESS_CLAUDE_CODE,
            project(),
            "step-session",
        );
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
    assert!(
        matches!(
            result.outcome,
            thalamus_core::TransformOutcome::Unavailable(_)
        ),
        "{:?}",
        result.outcome
    );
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
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 503"));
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
    let reference = cortexkit_role_llm_runner::session_ref::session_ref(
        HARNESS_CLAUDE_CODE,
        project(),
        "step-session",
    );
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
    let reference = cortexkit_role_llm_runner::session_ref::session_ref(
        HARNESS_CLAUDE_CODE,
        project(),
        "step-session",
    );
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
    *rig.bus.receive_delay.lock().unwrap() = Some(Duration::from_secs(3));
    assert!(rig.turn(HELLO).await.starts_with("HTTP/1.1 200"));
    let published = || rig.bus.notices.lock().unwrap().len();
    tokio::time::timeout(Duration::from_secs(5), async {
        while published() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first notice is published");
    let before = published();
    assert!(rig.turn(HELLO_NEXT).await.starts_with("HTTP/1.1 200"));
    tokio::time::timeout(Duration::from_millis(200), async {
        while published() == before {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn's notice is published without waiting for the intake fetch");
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
