//! Pinned request and reply vectors for the module's `llm-runner/v1` surface, and core's
//! fetch-plan v1 vectors (copied byte for byte from prefrontal-core's
//! `fetch_plan_v1_vectors.rs` fixtures into `tests/fixtures/fetch-plan-v1/`) decoded and
//! admitted through `session.send`.
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    BindIdentity, ModuleHelloAckBody, Principal,
};
use thalamus_harness_module as hm;

#[path = "support/runner_fakes.rs"]
mod fakes;
use fakes::*;
use hm::runner::{plan::PlanSpec, Binding, Runner};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/fetch-plan-v1");

fn fixture(name: &str) -> Value {
    serde_json::from_str(&std::fs::read_to_string(format!("{FIXTURES}/{name}.json")).unwrap())
        .unwrap()
}

struct Setup {
    _dir: tempfile::TempDir,
    runner: Arc<Runner>,
    host: Arc<FakeHost>,
    provider: Arc<FakeProvider>,
}

impl Setup {
    /// Supply the fake host's finished input prefix through the plugin protocol.
    /// Reads no longer pull the host's message list into the runner's store.
    async fn ingest(&self) {
        use hm::bridge::shim_v4::{Batch, Message, WindowIngest};
        let key = owner().session_ref().unwrap();
        let state = self.runner.open(&key).await.unwrap();
        let host = self.host.only();
        let rows = self.host.sessions.lock().unwrap()[&host].rows.clone();
        let messages = rows
            .iter()
            .map(|raw| serde_json::from_str::<Value>(raw).unwrap())
            .take_while(|message| {
                message["info"]["role"] != "assistant"
                    || message["info"]["time"]["completed"].is_number()
            })
            .map(|message| Message {
                mid: message["info"]["id"].as_str().unwrap().into(),
                live: false,
                point_read: false,
                tag_rendered: None,
                digest: String::new(),
                edit: None,
                tags: vec![],
                message,
            })
            .collect();
        self.runner
            .batch(
                &key,
                Batch {
                    lineage: state.fields["lineage"].as_str().unwrap().into(),
                    base: None,
                    messages,
                    steps: vec![],
                    refusal: None,
                    resync: None,
                },
            )
            .await
            .unwrap();
    }
}

fn setup() -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let ack = ModuleHelloAckBody {
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(
            serde_json::to_value(cortexkit_store_types::StorageDescriptor {
                module_id: hm::MODULE_ID.into(),
                storage_namespace: hm::MODULE_ID.into(),
                isolation: cortexkit_store_types::Isolation::Module,
                backend: cortexkit_store_types::StorageBackend::Sqlite {
                    path: dir.path().join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        ),
    };
    let (store, ledger, _) = hm::wire::open_ledger(&ack).unwrap();
    let provider = FakeProvider::with_modules(&["aft", "prefrontal-core", "magic-context"]);
    let host = FakeHost::new(ledger.clone(), Some(provider.clone()));
    let clock = Arc::new(AtomicU64::new(1_000_000));
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let runner = Runner::with_clock(
        store,
        high_water,
        ledger,
        host.clone(),
        Some(Arc::new(ProviderHandle(provider.clone()))),
        Arc::new(move || clock.load(Ordering::SeqCst)),
    )
    .unwrap();
    Setup {
        _dir: dir,
        runner,
        host,
        provider,
    }
}

fn owner() -> Binding {
    let core = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    // The session's folder comes from the scope, as core's head and worker scopes give it.
    let mut stamp = ScopeStamp::new(core.clone(), "agent-scope", 1, ScopeKind::Worker);
    stamp.workdir = Some("/Users/worker/projects/thalamus".into());
    Binding {
        identity: BindIdentity::new("opencode", "ses_core_1"),
        principal: Some(core),
        stamp: Some(stamp),
        role_versions: None,
    }
}

/// Send `request` (a whole `{method, params}` body) and return the reply body the wire
/// carries directly, or the ERROR body.
async fn call(runner: &Runner, binding: &Binding, request: &Value) -> Result<Value, Value> {
    runner
        .dispatch(binding, request.to_string().as_bytes())
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
        .map_err(|refusal| serde_json::to_value(refusal).unwrap())
}

// These are recorded plans, checked here without their providers so that only the
// composition's own shape is verified. Every item in them names its preset.
#[test]
fn fetch_plan_vectors_decode_and_their_composition_digests_recompute() {
    for name in ["broca-worker", "broca-head", "broca-reader"] {
        let plan = fixture(name);
        let spec = PlanSpec::decode(
            plan.as_object().unwrap(),
            false,
            thalamus_harness_module::runner::GROUPS,
        )
        .unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
        assert_eq!(
            spec.composition_digest, plan["composition_digest"],
            "{name}"
        );
        assert_eq!(
            cortexkit_role_tool_provider::catalog::composition_digest(&plan["composition"])
                .unwrap(),
            plan["composition_digest"].as_str().unwrap(),
            "{name}"
        );
    }
    for name in ["broca-worker-first-send", "broca-head-first-send"] {
        let send = fixture(name);
        let spec = PlanSpec::decode(
            send["plan"].as_object().unwrap(),
            false,
            thalamus_harness_module::runner::GROUPS,
        )
        .unwrap();
        assert_eq!(
            spec.composition_digest, send["plan"]["composition_digest"],
            "{name}"
        );
    }
    // The first sends carry the plan vectors themselves.
    assert_eq!(
        fixture("broca-worker-first-send")["plan"],
        fixture("broca-worker")
    );
    assert_eq!(
        fixture("broca-head-first-send")["plan"],
        fixture("broca-head")
    );
    // The compaction plan's digest still recomputes, but it is refused while this runner
    // declares no `compaction` group.
    let compaction = fixture("text-only-and-hook-only");
    assert_eq!(
        cortexkit_role_tool_provider::catalog::composition_digest(&compaction["composition"])
            .unwrap(),
        compaction["composition_digest"].as_str().unwrap()
    );
    let refusal = PlanSpec::decode(
        compaction.as_object().unwrap(),
        false,
        thalamus_harness_module::runner::GROUPS,
    )
    .unwrap_err();
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "plan.compaction_item"}))
    );
}

#[tokio::test]
async fn core_first_sends_admit_through_session_send() {
    for name in ["broca-worker-first-send", "broca-head-first-send"] {
        let s = setup();
        s.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), format!("{name} persona"));
        let params = fixture(name);
        let reply = call(
            &s.runner,
            &owner(),
            &json!({"method": "session.send", "params": params}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("{name} refused: {refusal}"));
        assert_eq!(reply["state"], "active", "{name}: {reply}");
        assert_eq!(
            reply["baseline"]["composition_digest"], params["plan"]["composition_digest"],
            "{name}"
        );
        let launch = s.host.launches.lock().unwrap()[0].clone();
        assert_eq!(
            launch.bootstrap.system.as_deref(),
            Some(format!("{name} persona").as_str())
        );
        assert_eq!(launch.model, Some(model()));
        // Core's first sends name `"variant": "max"`; every prompt of the session carries it.
        assert_eq!(launch.variant.as_deref(), Some("max"));
        // The host registers one native-tool entry per plan tool item, in plan order, each
        // naming its provider module.
        let providers: Vec<String> = params["plan"]["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["provider"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            launch
                .selections
                .iter()
                .map(|s| s.module_id.clone())
                .collect::<Vec<_>>(),
            providers
        );
        // Every fetch carried the plan's composition verbatim. A provider's required text
        // item rides that provider's tool fetch, beside the tool preset, so its tool list
        // describes the tools in the same reply; a text item fetched on its own carries
        // empty params and no tool preset.
        let mut rode_a_tool_fetch = false;
        for (_, request) in s.provider.requests.lock().unwrap().iter() {
            let arguments = &request["arguments"];
            assert_eq!(arguments["composition"], params["plan"]["composition"]);
            if arguments.get("system_text").is_some() {
                if arguments.get("preset").is_some() {
                    rode_a_tool_fetch = true;
                } else {
                    assert_eq!(arguments["params"], json!({}));
                }
            }
        }
        assert!(rode_a_tool_fetch, "{name}: no text item rode a tool fetch");
    }
}

#[tokio::test]
async fn compaction_plan_send_is_refused_by_field_and_writes_nothing() {
    let s = setup();
    let params = json!({"prompt": "go", "send_id": "snd_1", "model": {"provider": "anthropic", "model": "claude-opus-5"}, "plan": fixture("text-only-and-hook-only")});
    let refusal = call(
        &s.runner,
        &owner(),
        &json!({"method": "session.send", "params": params}),
    )
    .await
    .unwrap_err();
    assert_eq!(
        refusal,
        json!({"code": "invalid_params", "message": "invalid or unsupported parameter plan.compaction_item", "detail": {"field": "plan.compaction_item"}})
    );
    assert!(s.host.launches.lock().unwrap().is_empty());
}

#[test]
fn role_describe_reply_is_pinned() {
    assert_eq!(
        hm::runner::describe(),
        json!({
            "majors": [{"version": "llm-runner/v1", "ops": [
                "session.output_refs", "session.output_ref_read", "role.describe", "session.baseline", "session.send", "session.send_status", "send.status", "session.read", "session.history", "session.head", "run.result", "run.status", "run.cancel", "session.retract", "session.subscribe", "run.tool_calls", "session.user_command", "session.user_command_status", "session.upload_begin", "session.upload_append", "session.upload_status", "session.upload_commit", "session.media_read", "session.adopt", "session.refresh", "session.refresh_policy", "session.flush_prefix"
            ], "stability": "alpha"}],
            "implementation_version": env!("CARGO_PKG_VERSION"),
            "capabilities": ["output_refs", "app_readers", "sender_succession", "read_display_facts", "call_identity", "transcript_reads", "host_history", "history_display", "client_message_id", "run_ops", "run_status", "held_calls", "run_cancel", "run_cancel_by_interrupt", "queue", "steer", "interrupt", "retract", "streaming", "live_events", "step_events", "plans", "system_text_default", "retention", "delivery_order", "send_status", "run_tool_calls", "run_usage", "turn_directives", "interrupt_reason", "user_commands", "attachments", "adopt", "structured_output", "submit_streamed_siblings", "structured_output_per_session", "session_usage", "head_sender", "session_change", "refresh_relaunch", "rich_ui_stamp", "finish_reason", "message_senders", "message_marks"],
            "step_events": {"granularity": "per_completed_step", "history_key": "harness"},
            "delivery_order_modes": ["tool_result", "steer", "idle_start"],
            "session_capabilities_from": "admission",
            "max_bytes": {"default": 1048576, "maximum": 3145728},
            "steer_receipt": "confirm",
            "retention": {"max_seconds": 31536000, "delete_within_ms": 300000},
            "extensions": ["harness.host_start"],
            "step_hooks": ["pre_user"]
        })
    );
}

/// The documentation's `role.describe` table lists exactly what each running module
/// serves: every op and capability group its `role.describe` declares, in that order,
/// and nothing else. The table has one column per module, OpenCode 2's
/// (`thalamus-harness`) and then Pi's (`thalamus-pi`).
#[test]
fn role_describe_documentation_lists_actual_ops_and_groups() {
    let documentation = include_str!("../../../docs/harness-llm-runner.md");
    // The backticked names in `column` of the row whose first cell is `name`. Splitting a
    // row on `|` gives an empty string first, then the name, then one cell per module.
    let cell = |name: &str, column: usize| -> Vec<String> {
        let prefix = format!("| {name} |");
        documentation
            .lines()
            .find(|line| line.starts_with(&prefix))
            .expect("describe table row missing")
            .split('|')
            .nth(column)
            .unwrap()
            .split('`')
            .enumerate()
            .filter(|(index, _)| index % 2 == 1)
            .map(|(_, name)| name.to_owned())
            .collect()
    };
    let strings = |value: &Value| {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|name| name.as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    for (module, column, describe) in [
        ("thalamus-harness", 2, hm::runner::describe_opencode2()),
        ("thalamus-pi", 3, hm::runner::describe_pi()),
    ] {
        assert_eq!(
            cell("ops", column),
            strings(&describe["majors"][0]["ops"]),
            "documented {module} ops differ from its role.describe"
        );
        assert_eq!(
            cell("capabilities", column),
            strings(&describe["capabilities"]),
            "documented {module} capability groups differ from its role.describe"
        );
    }
}

/// `session.read {from_ordinal: 1}` after one send answered with text and one tool call.
/// Ordinals count from 1, so the prompt is 1 and the answer 2. The envelope is the
/// runner's; each `message` is the fake host's row byte for byte. `{INCARNATION}` stands
/// for the session record's incarnation, minted at random when the record is created.
const PINNED_PAGE: &str = r#"{"history_version":0,"incarnation":"{INCARNATION}","messages":[{"ordinal":1,"mid":"msg_0003","role":"user","time":{"created":3},"written_at":3,"tool_calls":[],"run":{"run_id":"run_dc4f61717328c0038fe8dbb4","episode":"1","final":false},"message":{"info":{"agent":"build","id":"msg_0003","model":{"modelID":"claude-opus-5","providerID":"anthropic"},"role":"user","sessionID":"ses_fake1","time":{"created":3}},"parts":[{"id":"prt_3","messageID":"msg_0003","sessionID":"ses_fake1","text":"Read /x.","type":"text"}]}},{"ordinal":2,"mid":"msg_0004","role":"assistant","time":{"completed":4,"created":4},"written_at":4,"tool_calls":[{"tool_call_id":"call_read_1","call_key":"prt_4b","indeterminate":false}],"run":{"run_id":"run_dc4f61717328c0038fe8dbb4","episode":"1","final":true},"message":{"info":{"finish":"stop","id":"msg_0004","parentID":"msg_0003","path":{"cwd":"/project","root":"/project"},"role":"assistant","sessionID":"ses_fake1","time":{"completed":4,"created":4}},"parts":[{"id":"prt_4a","text":"Read it.","type":"text"},{"callID":"call_read_1","id":"prt_4b","metadata":{"providerExecuted":true},"state":{"input":{"filePath":"/x"},"output":"ok","status":"completed"},"tool":"read","type":"tool"}]}}],"head":{"session":"644392145a2f3d7e","sub_index":0,"wal_seq":5}}"#;

#[tokio::test]
async fn request_and_reply_vectors_are_pinned() {
    let s = setup();
    let send = |prompt: &str, id: &str| json!({"method": "session.send", "params": {"prompt": prompt, "send_id": id, "model": {"provider": "anthropic", "model": "claude-opus-5"}}});
    let first = call(&s.runner, &owner(), &send("Read /x.", "snd_a"))
        .await
        .unwrap();
    let run_id = first["run_id"].as_str().unwrap().to_owned();
    assert_eq!(
        first,
        json!({"state": "active", "run_id": run_id, "delivered": {"as": "turn", "ref": run_id}, "baseline": {"items": [], "tool_names": [], "accepted_generation": 0, "applied_generation": 0, "rungs": {"tools": ["on_prefix_rebuild", "on_system_rebuild", "on_history_rebuild", "immediately"], "system_text": ["on_prefix_rebuild", "on_system_rebuild", "on_history_rebuild", "immediately"]}}})
    );
    s.host
        .answer(&s.host.only(), "Read it.", Some("call_read_1"));
    s.ingest().await;
    // One page entry with a tool call: the envelope is the runner's, the body is the
    // host row byte for byte.
    let page = s
        .runner
        .dispatch(
            &owner(),
            json!({"method": "session.read", "params": {"from_ordinal": 1}})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap();
    let incarnation = serde_json::from_str::<Value>(&page).unwrap()["incarnation"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(incarnation.starts_with("inc_"), "{incarnation}");
    assert_eq!(
        page,
        PINNED_PAGE.replace("{INCARNATION}", &incarnation),
        "the page bytes changed"
    );
    // A row the runner didn't write (a person's own turn), in the JSON form the
    // plugin submits. It comes back with no run attached. It has a part, because a user row with no parts may be one
    // OpenCode is still writing: the runner takes such a row only once it's been
    // answered, or once it has parts while the session is idle.
    let raw = r#"{"info":{"id":"msg_9999","role":"user","sessionID":"ses_fake1","time":{"created":1500}},"parts":[{"text":"mine","type":"text"}]}"#;
    s.host.push_raw(raw);
    s.ingest().await;
    let typed = s
        .runner
        .dispatch(
            &owner(),
            json!({"method": "session.read", "params": {"from_ordinal": 3}})
                .to_string()
                .as_bytes(),
        )
        .await
        .unwrap();
    assert!(
        typed.contains(&format!(r#""message":{raw}}}"#)),
        "a host row was re-encoded: {typed}"
    );
    assert!(
        !typed.contains(r#""run":"#),
        "a row the runner did not write was attributed: {typed}"
    );
    let mid = serde_json::from_str::<Value>(&page).unwrap()["messages"][1]["mid"]
        .as_str()
        .unwrap()
        .to_owned();
    let result = call(
        &s.runner,
        &owner(),
        &json!({"method": "run.result", "params": {"run_id": run_id}}),
    )
    .await
    .unwrap();
    // The fake host's answer row stores no token counts and names no model, as an
    // OpenCode row whose provider reported no usage would read: one unreported step,
    // and no total.
    let usage = json!({"steps": 1, "unreported_steps": 1, "by_model": [{"provider": "", "model": "", "steps": 1, "unreported_steps": 1}]});
    assert_eq!(
        result,
        json!({"run_id": run_id, "state": "completed", "final_message": {"ordinal": 2, "mid": mid, "text": "Read it."}, "usage": usage, "finish": "stop"})
    );
    let status = call(
        &s.runner,
        &owner(),
        &json!({"method": "run.status", "params": {"run_id": run_id}}),
    )
    .await
    .unwrap();
    assert_eq!(
        status,
        json!({"state": "completed", "undelivered_steers": [], "usage": usage, "finish": "stop", "final_step_finish_reason": "stop"})
    );
    let reuse = call(&s.runner, &owner(), &send("Something else.", "snd_a"))
        .await
        .unwrap_err();
    assert_eq!(
        reuse,
        json!({"code": "send_id_reuse", "message": "send_id was used for a different send", "detail": {"field": "prompt"}})
    );
    let mut stranger = owner();
    stranger.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    stranger.stamp = None;
    let foreign = call(&s.runner, &stranger, &send("Hi.", "snd_b"))
        .await
        .unwrap_err();
    assert_eq!(
        foreign,
        json!({"code": "scope_owner_mismatch", "message": "only the session's owner may do this", "detail": {"owner": {"kind": "reserved", "module_id": "prefrontal-core"}}})
    );
    let budget = call(
        &s.runner,
        &owner(),
        &json!({"method": "session.send", "params": {"prompt": "x", "send_id": "snd_c", "budget": {"nudges": []}}}),
    )
    .await
    .unwrap_err();
    assert_eq!(budget["detail"], json!({"field": "budget"}));
    assert_eq!(
        call(
            &s.runner,
            &owner(),
            &json!({"method": "session.retract", "params": {"submission_id": "snd_none"}})
        )
        .await
        .unwrap(),
        json!("not_pending")
    );
    assert_eq!(
        call(
            &s.runner,
            &owner(),
            &json!({"method": "run.cancel", "params": {"run_id": run_id}})
        )
        .await
        .unwrap(),
        json!("not_active")
    );
}
