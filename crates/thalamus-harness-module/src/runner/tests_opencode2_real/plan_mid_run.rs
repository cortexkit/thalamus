use super::*;
use crate::runner::{test_providers::Mc, Binding};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use std::path::Path;

pub(super) const LABEL: &str = "mid-run-plan-apply";
const SESSION: &str = "ses_mid_run_plan";
const OLD_SYSTEM: &str = "Use the original project greeting.";
const NEW_SYSTEM: &str = "Use the replacement project greeting.";
const SUMMARY: &str = "A synthetic summary of the project conversation.";
const TOOL_OUTPUT: &str = "The original tool call finished.";
const OPENCODE_2_4_6_REFUSAL: &str =
    "No tool named \"bash\" is currently available. Please use a tool from the available tool list.";
const GENERATION: u64 = 17;

fn observe_bridge(root: &Path, config: &mut crate::opencode2::Config) {
    let plugin = root.join("bridge-observer");
    std::fs::create_dir_all(&plugin).unwrap();
    std::fs::write(
        plugin.join("package.json"),
        r#"{"name":"mid-run-bridge-observer","type":"module","main":"./index.mjs"}"#,
    )
    .unwrap();
    let source = serde_json::to_string(&config.plugin.join("index.ts")).unwrap();
    let folder = serde_json::to_string(root).unwrap();
    let setup = include_str!("plan_mid_run_bridge.mjs")
        .replace("\"__THALAMUS_PLUGIN__\"", &source)
        .replace("\"__OBSERVATION_DIR__\"", &folder);
    std::fs::write(plugin.join("index.mjs"), setup).unwrap();
    config.plugin = plugin;
}

struct Setup {
    rig: Rig,
    owner: Binding,
    compaction: Binding,
    admission: Value,
    run: Value,
    view_anchor: InsertAt,
    gate: Arc<tokio::sync::Semaphore>,
}

impl Setup {
    async fn start(late: bool, record: bool) -> Self {
        let mc = Arc::new(Mc::default());
        let rig = Rig::start_configured_host(
            LABEL,
            Some(mc),
            Default::default(),
            false,
            None,
            (None, None),
            observe_bridge,
        )
        .await;
        let owner = rig.binding(SESSION);
        let mut compaction = owner.clone();
        compaction.role_versions = Some(std::collections::BTreeMap::from([(
            "compaction-runner".into(),
            "v1".into(),
        )]));
        compaction.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        let mut plan = plan(&["aft", "prefrontal-core"]);
        plan["reply_method"] = json!("say");
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        set_system(&rig, OLD_SYSTEM);
        let send = json!({"prompt": "Start the project conversation.", "send_id": "seed",
            "model": model(), "plan": plan});
        let admission = if record {
            recorded_call(&rig, &owner, "session.send", send.clone()).await
        } else {
            rig.call(&owner, "session.send", send.clone()).await
        };
        let seed = if admission["run_id"].is_null() {
            rig.start_run_within(&owner, send, 60).await
        } else {
            admission["run_id"].clone()
        };
        let seed_end = settle(&rig.runner, &owner, &seed, 60).await;
        assert_eq!(seed_end["state"], "completed", "{seed_end}");
        if record {
            recorded_call(&rig, &owner, "session.baseline", json!({})).await;
        }

        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": TOOL_OUTPUT}]}),
        );
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
        let run = rig
            .start_run_within(
                &owner,
                json!({"prompt": "MID_RUN_PLAN_PROBE", "send_id": "tool-loop"}),
                60,
            )
            .await;
        wait_until("the first tool call reached the provider", || {
            rig.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| module == "aft" && body["name"] == "bash")
        })
        .await;

        // Change the frozen surface while the run is waiting on its original call.
        set_system(&rig, NEW_SYSTEM);
        plan["reply_method"] = json!("text");
        let refreshed = rig
            .call(
                &owner,
                "session.refresh",
                json!({"generation": GENERATION,
            "policy": "notes_until_rebuild", "plan": without_tool(plan, "bash"),
            "system_note": "Use the replacement greeting from now on."}),
            )
            .await;
        assert_eq!(refreshed["accepted_generation"], GENERATION, "{refreshed}");
        let pending = rig.call(&owner, "session.baseline", json!({})).await;
        assert_eq!(pending["baseline"]["applied_generation"], 0, "{pending}");
        assert_eq!(
            pending["baseline"]["pending"]["generation"], GENERATION,
            "{pending}"
        );

        let view_anchor = if late {
            let entries = rig
                .call(
                    &compaction,
                    "session.entries",
                    json!({
                        "select": {"by": "after"}, "detail": "full"
                    }),
                )
                .await;
            let user = entries["entries"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["role"] == "user" && row.to_string().contains("MID_RUN_PLAN_PROBE"))
                .unwrap_or_else(|| panic!("the tool-loop prompt was not recorded: {entries}"));
            assert!(user["ordinal"].as_u64().unwrap() > 1, "{user}");
            InsertAt::Before(serde_json::from_value(user["mid"].clone()).unwrap())
        } else {
            InsertAt::Start
        };
        Self {
            rig,
            owner,
            compaction,
            admission,
            run,
            view_anchor,
            gate,
        }
    }

    async fn view(&self, sequence: u64, at: InsertAt) {
        let view = View::seal(
            sequence,
            vec![Edit::new(
                sequence,
                EditOp::Insert {
                    at,
                    message: InsertedMessage::new("summary", Role::User, vec![SUMMARY.into()]),
                },
            )],
        );
        let reply = self
            .rig
            .call(
                &self.compaction,
                "session.apply_view",
                json!({"view": view}),
            )
            .await;
        assert_eq!(reply["answer"], "accepted", "{reply}");
    }

    async fn release_tool(&self) {
        self.view(1, self.view_anchor.clone()).await;
        self.rig.model_hold(true);
        self.gate.add_permits(1);
    }

    async fn end(&self) {
        let ended = settle(&self.rig.runner, &self.owner, &self.run, 60).await;
        assert_eq!(ended["state"], "completed", "{ended}");
        let result = self
            .rig
            .call(&self.owner, "run.result", json!({"run_id": self.run}))
            .await;
        assert_eq!(result["run_id"], self.run, "{result}");
        assert_eq!(result["state"], "completed", "{result}");
    }
}

fn set_system(rig: &Rig, text: &str) {
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), text.into());
}

async fn request(rig: &Rig, index: usize) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let captures = rig.captures();
        if let Some(request) = captures.get(index) {
            assert_eq!(request["path"], "/v1/chat/completions", "{request}");
            return request.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "request {} did not reach the model; received {}",
            index + 1,
            captures.len()
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

fn assert_surface(request: &Value, applied: bool) {
    let systems: Vec<_> = request["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "system")
        .collect();
    let text = if applied { NEW_SYSTEM } else { OLD_SYSTEM };
    assert!(
        systems
            .iter()
            .any(|message| message.to_string().contains(text)),
        "expected system text {text:?}, got {systems:?}"
    );
    assert_eq!(
        offered(request).iter().any(|name| name == "bash"),
        !applied,
        "{request}"
    );
}

async fn recorded_call(rig: &Rig, binding: &Binding, method: &str, params: Value) -> Value {
    let body = json!({"method": method, "params": params}).to_string();
    let reply = Box::pin(rig.runner.dispatch(binding, body.as_bytes()))
        .await
        .unwrap();
    if let Some(directory) = std::env::var_os("THALAMUS_MID_RUN_READER_CAPTURE_DIR") {
        let out = std::path::Path::new(&directory).join(LABEL);
        std::fs::create_dir_all(&out).unwrap();
        std::fs::write(
            out.join(format!("{method}.reply.json")),
            crate::runner::runner_reply_body(&reply).unwrap(),
        )
        .unwrap();
    }
    serde_json::from_str(&reply).unwrap()
}

async fn assert_applied(setup: &Setup, next: &Value) -> Value {
    let baseline = setup
        .rig
        .call(&setup.owner, "session.baseline", json!({}))
        .await;
    assert_eq!(
        baseline["baseline"]["applied_generation"], GENERATION,
        "the second model request arrived before the plan applied: {baseline}; {next}"
    );
    assert!(baseline["baseline"]["pending"].is_null(), "{baseline}");
    assert_surface(next, true);
    let first_history = next["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] != "system")
        .unwrap();
    assert!(
        first_history.to_string().contains(SUMMARY),
        "{first_history}"
    );
    assert!(
        next["body"]["messages"].to_string().contains(TOOL_OUTPUT),
        "{next}"
    );
    let status = setup
        .rig
        .call(&setup.owner, "run.status", json!({"run_id": setup.run}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    baseline
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_mid_run_plan_applies_at_the_first_history_change() {
    let setup = Setup::start(false, true).await;
    assert_surface(&request(&setup.rig, 1).await, false);
    setup.release_tool().await;
    let next = request(&setup.rig, 2).await;
    let baseline = assert_applied(&setup, &next).await;
    assert_eq!(
        setup.admission["baseline"]["session_capabilities"]["mid_run_apply"],
        true
    );
    assert_eq!(
        baseline["baseline"]["session_capabilities"]["mid_run_apply"],
        true
    );
    setup.rig.model_hold(false);
    setup.end().await;
    // Both calls belong to one run. The new method must not rewrite the first one.
    let page = setup
        .rig
        .call(
            &setup.owner,
            "session.read",
            json!({"include_reply_method":true,"limit":100}),
        )
        .await;
    for (call, method) in [
        ("call_mid_run_before", "say"),
        ("call_mid_run_after", "text"),
    ] {
        let reply = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["role"] == "assistant" && row["message"].to_string().contains(call))
            .unwrap_or_else(|| panic!("missing call {call}: {page}"));
        assert_eq!(reply["reply_method"], method, "{reply}");
    }
    let after_refusal = request(&setup.rig, 3).await;
    let tool = after_refusal["body"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| {
            message["role"] == "tool" && message["tool_call_id"] == "call_mid_run_after"
        })
        .unwrap_or_else(|| panic!("the removed tool's refusal is missing: {after_refusal}"));
    // OpenCode 2.4.6 refuses a tool the request omitted before any plugin tool hook.
    // The model sees OpenCode's error, and the runner's offered-set gate never runs.
    let content = tool["content"].as_str().unwrap();
    let json_start = content.find('{').unwrap_or_else(|| panic!("{tool}"));
    let refusal: Value = serde_json::from_str(&content[json_start..]).unwrap();
    assert_eq!(refusal["error"]["type"], "tool.execution", "{refusal}");
    assert_eq!(
        refusal["error"]["message"], OPENCODE_2_4_6_REFUSAL,
        "{refusal}"
    );
    assert!(!setup.rig.root.join("removed-call-reached-bridge").exists());
    let bash_calls = setup
        .rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, body)| module == "aft" && body["name"] == "bash")
        .count();
    assert_eq!(
        bash_calls, 1,
        "only the original call may reach the provider"
    );
    assert!(!setup
        .rig
        .root
        .join(format!("project-{SESSION}/mid-run-removed.txt"))
        .exists());

    let another_run = setup
        .rig
        .start_run_within(
            &setup.owner,
            json!({"prompt": "Greet the project again.", "send_id": "next"}),
            60,
        )
        .await;
    assert_ne!(another_run, setup.run);
    let status = settle(&setup.rig.runner, &setup.owner, &another_run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_surface(&request(&setup.rig, 4).await, true);
    setup.rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_mid_run_plan_waits_when_the_first_change_is_in_the_lookback() {
    let setup = Setup::start(true, false).await;
    let original = request(&setup.rig, 1).await;
    setup.release_tool().await;
    let next = request(&setup.rig, 2).await;
    let messages = next["body"]["messages"].as_array().unwrap();
    let inserted = messages
        .iter()
        .position(|message| message.to_string().contains(SUMMARY))
        .unwrap_or_else(|| panic!("the compaction view did not render: {next}"));
    let history = messages
        .iter()
        .position(|message| message["role"] != "system")
        .unwrap();
    assert!(
        inserted > history && messages.len() - inserted - 1 < 20,
        "{next}"
    );
    assert_eq!(messages[history], original["body"]["messages"][history]);
    assert_surface(&next, false);
    let pending = setup
        .rig
        .call(&setup.owner, "session.baseline", json!({}))
        .await;
    assert_eq!(pending["baseline"]["applied_generation"], 0, "{pending}");
    assert_eq!(
        pending["baseline"]["pending"]["generation"], GENERATION,
        "{pending}"
    );
    setup.rig.model_hold(false);
    setup.end().await;

    // At the next run's start, a new view changes from the first history message.
    setup.view(2, InsertAt::Start).await;
    let status = setup
        .rig
        .turn(
            &setup.owner,
            json!({"prompt": "Greet the project again.", "send_id": "next"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_surface(&request(&setup.rig, 4).await, true);
    let baseline = setup
        .rig
        .call(&setup.owner, "session.baseline", json!({}))
        .await;
    assert_eq!(
        baseline["baseline"]["applied_generation"], GENERATION,
        "{baseline}"
    );
    setup.rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_mid_run_plan_applies_at_the_next_view_even_when_it_keeps_history() {
    let setup = Setup::start(true, false).await;
    let original = request(&setup.rig, 1).await;
    setup
        .rig
        .call(
            &setup.owner,
            "session.refresh_policy",
            json!({
                "send_id": "escalate", "generation": GENERATION, "policy": "on_next_view",
            }),
        )
        .await;
    let waiting = setup
        .rig
        .call(&setup.owner, "session.baseline", json!({}))
        .await;
    assert_eq!(
        waiting["baseline"]["pending"]["policy"], "on_next_view",
        "{waiting}"
    );
    setup.release_tool().await;
    let next = request(&setup.rig, 2).await;
    let history = |request: &Value| {
        request["body"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["role"] != "system")
            .unwrap()
            .clone()
    };
    assert_eq!(history(&next), history(&original));
    assert!(next["body"]["messages"].to_string().contains(SUMMARY));
    assert_surface(&next, true);
    let session = setup
        .rig
        .runner
        .session(&setup.owner.session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(session.baseline.applied_generation, GENERATION);
    assert_eq!(
        session.change.last_request.as_ref().unwrap().view_version,
        Some(1)
    );
    let ack_us = std::fs::read_to_string(setup.rig.root.join("rendered-view-ack-us")).unwrap();
    println!("OpenCode 2.5.1 real view-landing acknowledgement: {ack_us} µs");
    setup.rig.model_hold(false);
    setup.end().await;
    setup.rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.6 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_mid_run_plan_request_matches_after_the_durable_write_and_restart() {
    let uninterrupted = Setup::start(false, false).await;
    uninterrupted.release_tool().await;
    let expected = request(&uninterrupted.rig, 2).await;
    assert_applied(&uninterrupted, &expected).await;
    uninterrupted.rig.model_hold(false);
    uninterrupted.end().await;
    uninterrupted.rig.running.shutdown().await;
    drop(uninterrupted);

    // The test runner and both module instances share a process. Give the first module
    // its own runtime so that its detached route tasks end at the cut, as they do when
    // a module process exits. `reopened_after` still requires the old store lease to go.
    let mut cut = tokio::task::spawn_blocking(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let cut = runtime.block_on(cut_after_write());
        drop(runtime);
        cut
    })
    .await
    .unwrap();
    let directory = cut.rig.root.clone();
    let (reopened, reached) = cut
        .rig
        .reopened_after(None, std::time::Duration::ZERO, |port| {
            assert_eq!(
                captures_at(port).len(),
                2,
                "the cut request reached the model before restart"
            );
        })
        .await;
    reached.unwrap();
    cut.rig = reopened;
    std::fs::write(directory.join("cut-release"), "").unwrap();
    let actual = request(&cut.rig, 2).await;
    assert_applied(&cut, &actual).await;
    let expected = expected["raw_body"].as_str().unwrap();
    let actual = actual["raw_body"].as_str().unwrap();
    assert_eq!(
        actual.as_bytes(),
        expected.as_bytes(),
        "the restarted request changed bytes"
    );
    cut.rig.model_hold(false);
    cut.end().await;
    cut.rig.running.shutdown().await;
}

async fn cut_after_write() -> Setup {
    let cut = Setup::start(false, false).await;
    let reference = cut.owner.session_ref().unwrap();
    let directory = &cut.rig.root;
    std::fs::write(directory.join("cut-armed"), "").unwrap();
    cut.rig.runner.stop_at(&reference, "after_mid_run_write");
    cut.release_tool().await;
    wait_until("the cut did not reach the plugin bridge", || {
        directory.join("cut-reached").exists()
    })
    .await;
    let durable = cut
        .rig
        .call(&cut.owner, "session.baseline", json!({}))
        .await;
    assert_eq!(
        durable["baseline"]["applied_generation"], GENERATION,
        "{durable}"
    );
    cut.rig.running.stop_serving();
    cut.rig.running.release().await;
    cut
}
