//! Antigravity: a plan change goes on the running agent at the next run's start. The
//! agent keeps its process and conversation; its tools change through the plan-tool
//! server, which tells it on each MCP connection that its list changed and waits for it
//! to list them again, and its system text changes in the gateway, which renders the plan
//! in effect over the text the session started with.
use super::*;
use serde_json::value::RawValue;

/// The system text the changed plans' provider answers.
const CHANGED_TEXT: &str = "Changed Antigravity plan text, applied from the next run.";

/// [`plan`] offering the provider's tools `tools`, with its system-text item's params set
/// to `role`, so a refresh to it is a new plan whatever its text and tools.
fn plan_with(tools: &[&str], role: &str) -> Value {
    let mut plan = plan();
    plan["system_text_items"][0]["params"]["role"] = json!(role);
    plan["composition"]["providers"] = json!([{
        "provider": "prefrontal-core",
        "tools": tools.iter().map(|name| json!({"name": name, "capabilities": ["prefrontal-core:knowhow.read/v1"]})).collect::<Vec<_>>(),
    }]);
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

/// A planner request the stand-in received, as the gateway forwarded its bytes.
struct Forwarded {
    /// Each `contents` item's bytes.
    contents: Vec<String>,
    system: String,
    /// The `systemInstruction` member's bytes.
    system_raw: String,
    tools: String,
    /// The plan tools a request declares, in order.
    declared: Vec<String>,
    /// Each declared tool's description, by name.
    descriptions: std::collections::BTreeMap<String, String>,
}

/// `item` without what the agent writes anew for another model: the note in an earlier
/// prompt that names the model it was sent under, and the signatures of the replies
/// another model gave.
fn without_model(item: &str) -> String {
    let mut item: Value = serde_json::from_str(item).unwrap();
    for part in item["parts"].as_array_mut().unwrap() {
        part.as_object_mut().unwrap().remove("thoughtSignature");
        let Some((before, note)) = part["text"]
            .as_str()
            .and_then(|text| text.split_once("\n<USER_SETTINGS_CHANGE>"))
        else {
            continue;
        };
        let (_, after) = note.split_once("</USER_SETTINGS_CHANGE>").unwrap();
        part["text"] = json!(format!("{before}{after}"));
    }
    item.to_string()
}

/// The planner requests (those declaring tools) the stand-in received, from position
/// `from` of its log on.
fn forwarded_from(rig: &Rig, from: usize) -> Vec<Forwarded> {
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        request: Request<'a>,
    }
    #[derive(serde::Deserialize)]
    struct Request<'a> {
        #[serde(borrow)]
        contents: Vec<&'a RawValue>,
        #[serde(rename = "systemInstruction", borrow)]
        system: &'a RawValue,
        #[serde(borrow)]
        tools: Option<&'a RawValue>,
    }
    let log = std::fs::read_to_string(rig.out.join("requests.jsonl")).unwrap_or_default();
    log.lines()
        .skip(from)
        .filter_map(|line| {
            let envelope: Envelope = serde_json::from_str(line).ok()?;
            let tools = envelope.request.tools?;
            let parsed: Value = serde_json::from_str(tools.get()).unwrap();
            let declarations: Vec<Value> = parsed
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|group| {
                    group["functionDeclarations"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default()
                })
                .collect();
            let system: Value = serde_json::from_str(envelope.request.system.get()).unwrap();
            Some(Forwarded {
                contents: envelope
                    .request
                    .contents
                    .iter()
                    .map(|item| item.get().to_owned())
                    .collect(),
                system: system["parts"][0]["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                system_raw: envelope.request.system.get().to_owned(),
                tools: tools.get().to_owned(),
                declared: declarations
                    .iter()
                    .filter_map(|tool| tool["name"].as_str())
                    .filter(|name| name.starts_with("mcp_thalamus_"))
                    .map(str::to_owned)
                    .collect(),
                descriptions: declarations
                    .iter()
                    .filter_map(|tool| {
                        Some((
                            tool["name"].as_str()?.to_owned(),
                            tool["description"].as_str()?.to_owned(),
                        ))
                    })
                    .collect(),
            })
        })
        .collect()
}

/// How many lines the stand-in's request log holds.
fn logged(rig: &Rig) -> usize {
    std::fs::read_to_string(rig.out.join("requests.jsonl"))
        .unwrap_or_default()
        .lines()
        .count()
}

/// The session's running agent, as the host holds it.
async fn live_of(module: &Module, reference: &str) -> Arc<Live> {
    let session = module
        .host
        .open_session(reference)
        .expect("the session is open on the host");
    let live = session.live.lock().await;
    live.clone().expect("the session's agent runs")
}

/// Change the session's plan to `plan`, to apply at the next run's start.
async fn refresh(module: &Module, binding: &crate::runner::Binding, plan: Value, generation: u64) {
    let reply = module
        .call(
            binding,
            "session.refresh",
            json!({"plan": plan, "policy": "immediately", "generation": generation, "required": false}),
        )
        .await;
    assert_eq!(reply["accepted_generation"], generation, "{reply}");
}

/// Run `prompt` to its end as send `id`, answering the run's final status.
async fn run(module: &Module, binding: &crate::runner::Binding, id: &str, prompt: &str) -> Value {
    let run = module
        .start_run_with(binding, json!({"send_id": id, "prompt": prompt}))
        .await;
    let status = settle(&module.runner, binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    status
}

/// The plan's tools in effect, as the model is offered them, in the plan's order.
fn plan_order(module: &Module, reference: &str) -> Vec<String> {
    module.runner.surface_on_record(reference).unwrap()["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| format!("mcp_thalamus_{}", tool["name"].as_str().unwrap()))
        .collect()
}

fn applied_generation(module: &Module, reference: &str) -> u64 {
    module
        .runner
        .session(reference)
        .unwrap()
        .unwrap()
        .baseline
        .applied_generation
}

fn schema() -> Value {
    json!({"type":"object","properties":{"text":{"type":"string"}},"required":["text"]})
}

/// A rig whose provider also offers `extra` and `gone`, beside the plan's `echo`.
fn rig_with_tools() -> Rig {
    let rig = Rig::new();
    for name in ["extra", "gone"] {
        rig.provider
            .tool_schemas
            .lock()
            .unwrap()
            .insert(("prefrontal-core".into(), name.into()), schema());
    }
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "extra".into()),
        json!({"content":[{"type":"text","text":"EXTRA_ANSWERED"}]}),
    );
    rig
}

/// A plan change between two runs that adds `extra`, changes `echo`'s description and
/// removes `gone` reaches the second run's first request: the agent declares the plan's
/// tools under their own names, and the model's call of the added tool runs. The first
/// run's request kept the tools it had, the agent's process and conversation stayed the
/// same, and every earlier contents item went out again byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_added_changed_and_removed_tools_at_the_next_run() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_with(
            &binding,
            json!({"send_id": "first", "prompt": "ANTIGRAVITY_PLAN_FIRST",
                "model": {"provider": "google", "model": AGENT_MODEL},
                "plan": plan_with(&["echo", "gone"], "first")}),
        )
        .await;
    assert_eq!(
        settle(&module.runner, &binding, &first, 60).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    let before = forwarded_from(&rig, 0);
    let first_request = before.last().expect("the first run's request");
    let mut names = first_request.declared.clone();
    names.sort();
    assert_eq!(names, ["mcp_thalamus_echo", "mcp_thalamus_gone"]);
    eprintln!(
        "plan order {:?}, declared order {:?}",
        plan_order(&module, &reference),
        first_request.declared
    );
    let live = live_of(&module, &reference).await;

    const DESCRIPTION: &str = "Echo, as the changed plan describes it.";
    rig.provider.tool_descriptions.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        DESCRIPTION.into(),
    );
    refresh(
        &module,
        &binding,
        plan_with(&["echo", "extra"], "changed"),
        1,
    )
    .await;
    assert_eq!(applied_generation(&module, &reference), 0);
    let from = logged(&rig);
    run(&module, &binding, "second", "ANTIGRAVITY_CALL_EXTRA").await;
    assert_eq!(applied_generation(&module, &reference), 1);

    let after = forwarded_from(&rig, from);
    let second = after.first().expect("the second run's request");
    let mut names = second.declared.clone();
    names.sort();
    assert_eq!(names, ["mcp_thalamus_echo", "mcp_thalamus_extra"]);
    eprintln!(
        "plan order {:?}, declared order {:?}",
        plan_order(&module, &reference),
        second.declared
    );
    assert!(
        second.descriptions["mcp_thalamus_echo"].contains(DESCRIPTION),
        "{:?}",
        second.descriptions
    );
    assert!(
        !first_request.descriptions["mcp_thalamus_echo"].contains(DESCRIPTION),
        "{:?}",
        first_request.descriptions
    );
    assert_eq!(
        second.contents[..first_request.contents.len()],
        first_request.contents[..],
        "an earlier contents item changed"
    );
    // The first run's request is the one it sent: nothing rewrote it after the change.
    assert_eq!(
        forwarded_from(&rig, 0)[before.len() - 1].tools,
        first_request.tools
    );
    assert_eq!(
        rig.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "extra")
            .count(),
        1,
        "the model's call of the added tool didn't run once"
    );
    let still = live_of(&module, &reference).await;
    assert!(
        Arc::ptr_eq(&live, &still),
        "the agent's process was started again"
    );
    assert_eq!(
        module
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .native_id
            .0,
        live.gate.ready.get().unwrap().native
    );
    module.stop().await;
}

/// The model name of each planner request in the stand-in's log from line `from` on.
fn routes_from(rig: &Rig, from: usize) -> Vec<String> {
    let log = std::fs::read_to_string(rig.out.join("requests.jsonl")).unwrap_or_default();
    log.lines()
        .skip(from)
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|envelope| envelope["request"]["tools"].is_array())
        .map(|envelope| envelope["model"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// A plan's model and effort hold from the next run on, in the same conversation: every
/// earlier contents item goes out again byte for byte, the model's calls run, and a
/// module start in between keeps the choice. A model or effort the agent has no route for
/// is refused before anything changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_changes_the_model_and_effort_from_the_next_run() {
    let rig = rig_with_tools();
    let mut module = rig.start().await;
    let binding = rig.binding();
    let planned = |model: &str, effort: &str| {
        let mut plan = plan_with(&["echo", "extra"], "same");
        plan["model"] = json!({"provider": "google", "model": model, "variant": effort});
        plan
    };
    let first = module
        .start_run_with(
            &binding,
            json!({"send_id": "first", "prompt": "ANTIGRAVITY_TOOL_CASE",
                "plan": planned(AGENT_MODEL, "high")}),
        )
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(routes_from(&rig, 0)
        .iter()
        .all(|route| route == "gemini-4-neon-high"));
    let reference = binding.session_ref().unwrap();
    let native = |module: &Module| {
        let session = module.runner.session(&reference).unwrap().unwrap();
        session.host.unwrap().native_id.0
    };
    let conversation = native(&module);

    for (model, effort) in [(AGENT_MODEL, "max"), ("antigravity-gemini-4-argon", "high")] {
        let refresh = json!({"method": "session.refresh", "params": {
            "plan": planned(model, effort), "policy": "immediately", "generation": 1,
            "required": false}})
        .to_string();
        let refused = Box::pin(module.runner.dispatch(&binding, refresh.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "invalid_params", "{}", refused.message);
    }

    let changes = [
        (AGENT_MODEL, "medium", "gemini-4-neon-medium"),
        (
            "antigravity-gemini-4-hydrogen",
            "low",
            "gemini-4-hydrogen-low",
        ),
        (AGENT_MODEL, "xhigh", "gemini-4-neon-xhigh"),
    ];
    for (at, (model, effort, route)) in changes.into_iter().enumerate() {
        let before = forwarded_from(&rig, 0);
        let last = before.last().unwrap();
        refresh(&module, &binding, planned(model, effort), at as u64 + 1).await;
        if at == 1 {
            module.stop().await;
            module = rig.start().await;
        }
        let from = logged(&rig);
        run(
            &module,
            &binding,
            &format!("run-{at}"),
            "ANTIGRAVITY_CALL_EXTRA",
        )
        .await;
        let routes = routes_from(&rig, from);
        assert!(!routes.is_empty());
        assert!(routes.iter().all(|used| used == route), "{routes:?}");
        let after = forwarded_from(&rig, from);
        assert!(after[0].contents.len() > last.contents.len());
        for (now, then) in after[0].contents.iter().zip(&last.contents) {
            assert_eq!(
                without_model(now),
                without_model(then),
                "an earlier contents item changed on {route}"
            );
        }
        assert_eq!(after[0].tools, last.tools);
        assert_eq!(native(&module), conversation);
        let calls = rig.provider.requests.lock().unwrap().clone();
        let extra = calls.iter().filter(|(_, body)| body["name"] == "extra");
        assert_eq!(extra.count(), at + 1, "the model's call ran on {route}");
    }
    module.stop().await;
}

/// A plan change between two runs that changes only the system text reaches the second
/// run's requests: the gateway renders the applied text in place of the text the session
/// started with, and every other byte of the system text, the tools and the earlier
/// contents items go out as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_renders_a_changed_system_text_from_the_next_run() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_TOOL_CASE", plan())
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let start = module.runner.surface_on_record(&reference).unwrap()["system_text"]
        .as_str()
        .unwrap()
        .to_owned();
    let before = forwarded_from(&rig, 0);
    let last = before.last().expect("the first run's requests");
    assert_eq!(
        last.system.matches(&start).count(),
        1,
        "the agent's system text doesn't hold the plan text once: {}",
        last.system
    );
    let live = live_of(&module, &reference).await;

    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    refresh(&module, &binding, plan_with(&["echo"], "changed"), 1).await;
    let applied = {
        let from = logged(&rig);
        run(&module, &binding, "second", "ANTIGRAVITY_PLAN_SECOND").await;
        forwarded_from(&rig, from)
    };
    let applied_text = module.runner.surface_on_record(&reference).unwrap()["system_text"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(applied_text.contains(CHANGED_TEXT), "{applied_text}");
    let second = applied.first().expect("the second run's request");
    assert_eq!(
        second.system,
        last.system.replacen(&start, &applied_text, 1),
        "the system text changed beyond the plan text"
    );
    assert_eq!(second.tools, last.tools, "the tools changed");
    assert_eq!(
        second.contents[..last.contents.len()],
        last.contents[..],
        "an earlier contents item changed"
    );
    assert!(Arc::ptr_eq(&live, &live_of(&module, &reference).await));
    module.stop().await;
}

/// A plan change accepted while a run is going waits for that run to end: the run's
/// model request after the change keeps the system text and tools it started with, the
/// agent isn't told its tools changed, and the change applies at the next run's start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_applies_a_change_made_during_a_run_only_after_it_ends() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let paused = module
        .start_run_planned(&binding, "paused", "ANTIGRAVITY_PAUSED_TOOL", plan())
        .await;
    rig.held().await;
    let reference = binding.session_ref().unwrap();
    let live = live_of(&module, &reference).await;
    let listed = live.gate.listing();
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    refresh(
        &module,
        &binding,
        plan_with(&["echo", "extra"], "changed"),
        1,
    )
    .await;
    std::fs::write(rig.out.join("release"), b"").unwrap();
    let status = settle(&module.runner, &binding, &paused, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let during = forwarded_from(&rig, 0);
    assert!(
        during.len() >= 2,
        "the paused run made no model request after the change"
    );
    for request in &during {
        assert!(!request.system.contains(CHANGED_TEXT), "{}", request.system);
        assert_eq!(request.declared, ["mcp_thalamus_echo"]);
    }
    assert_eq!(live.gate.listing(), listed);
    assert_eq!(applied_generation(&module, &reference), 0);

    let from = logged(&rig);
    run(&module, &binding, "next", "ANTIGRAVITY_PLAN_NEXT").await;
    assert_eq!(applied_generation(&module, &reference), 1);
    let next = forwarded_from(&rig, from);
    let first = next.first().expect("the next run's request");
    assert!(first.system.contains(CHANGED_TEXT), "{}", first.system);
    assert_eq!(first.declared, ["mcp_thalamus_echo", "mcp_thalamus_extra"]);
    module.stop().await;
}

/// A plan change that keeps the system text and the tools (another identity only) leaves
/// the next run's request as it was: the same system text and tool bytes, and the earlier
/// contents items unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_internal_only_plan_change_keeps_the_request_bytes() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_PLAN_FIRST", plan())
        .await;
    assert_eq!(
        settle(&module.runner, &binding, &first, 60).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    let before = forwarded_from(&rig, 0);
    let last = before.last().expect("the first run's request");
    refresh(&module, &binding, plan_with(&["echo"], "internal"), 1).await;
    let from = logged(&rig);
    run(&module, &binding, "second", "ANTIGRAVITY_PLAN_SECOND").await;
    assert_eq!(applied_generation(&module, &reference), 1);
    let after = forwarded_from(&rig, from);
    let second = after.first().expect("the second run's request");
    assert_eq!(second.system_raw, last.system_raw);
    assert_eq!(second.tools, last.tools);
    assert_eq!(second.contents[..last.contents.len()], last.contents[..]);
    module.stop().await;
}

/// An agent that doesn't list a plan change's tools again never gets the run's prompt:
/// after [`TOOLS_RELISTED_WAIT`] the run ends `host_relaunch_failed`, naming why, with no
/// model request sent, and the change stays pending. Once the agent lists its tools again,
/// the next run takes the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_keeps_the_prompt_from_an_agent_that_never_lists_the_change() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_PLAN_FIRST", plan())
        .await;
    assert_eq!(
        settle(&module.runner, &binding, &first, 60).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    refresh(
        &module,
        &binding,
        plan_with(&["echo", "extra"], "changed"),
        1,
    )
    .await;
    let server = module
        .host
        .services
        .lock()
        .unwrap()
        .clone()
        .expect("the Antigravity services run")
        .tools
        .server
        .clone();
    server.hold_tool_lists(true);
    let from = logged(&rig);
    let held = module
        .start_run_with(
            &binding,
            json!({"send_id": "held", "prompt": "ANTIGRAVITY_PLAN_HELD"}),
        )
        .await;
    let status = settle(&module.runner, &binding, &held, 90).await;
    server.hold_tool_lists(false);
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "host_relaunch_failed",
        "{status}"
    );
    assert_eq!(status["error"]["reason"], "plan_tools_unlisted", "{status}");
    assert!(
        forwarded_from(&rig, from).is_empty(),
        "a model request went out before the agent listed the change's tools"
    );
    assert_eq!(applied_generation(&module, &reference), 0);

    let from = logged(&rig);
    run(&module, &binding, "listed", "ANTIGRAVITY_PLAN_LISTED").await;
    assert_eq!(applied_generation(&module, &reference), 1);
    let next = forwarded_from(&rig, from);
    assert_eq!(
        next.first().expect("the next run's request").declared,
        ["mcp_thalamus_echo", "mcp_thalamus_extra"]
    );
    module.stop().await;
}

/// Write `value` as sample `name` when `THALAMUS_RECORD_ANTIGRAVITY_PLAN_CHANGES` names a
/// folder.
fn sample(name: &str, value: &Value) {
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PLAN_CHANGES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(name),
            format!("{}\n", serde_json::to_string_pretty(value).unwrap()),
        )
        .unwrap();
    }
}

/// `method`'s answer, or its refusal as the wire's error body.
async fn answer(
    module: &Module,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Result<Value, Value> {
    let request = json!({"method": method, "params": params}).to_string();
    Box::pin(module.runner.dispatch(binding, request.as_bytes()))
        .await
        .map(|answer| serde_json::from_str(&answer).unwrap())
        .map_err(|refusal| {
            json!({"code": refusal.code, "message": refusal.message, "detail": refusal.detail})
        })
}

/// The tool names a plan view lists, as the agent declares them.
fn viewed(view: &Value) -> Vec<String> {
    view["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("a plan view without tools: {view}"))
        .iter()
        .map(|tool| format!("mcp_thalamus_{}", tool["name"].as_str().unwrap()))
        .collect()
}

/// `session.plan_view` names the plan's tools in the order the agent declares them.
/// Reverse the stored order before resuming so it differs from name order; compare
/// the view with the new request rather than assuming how the agent orders its tools.
/// With each forwarded request reported, the view names the newest step. The session's
/// baseline lists only the `immediately` rung, a deferred rung is refused, and a change under
/// `immediately` is viewed pending until the next run applies it. Recorded for the
/// readers with `THALAMUS_RECORD_ANTIGRAVITY_PLAN_CHANGES`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_plan_view_follows_the_agents_tool_order() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_with(
            &binding,
            json!({"send_id": "first", "prompt": "ANTIGRAVITY_PLAN_FIRST",
                "model": {"provider": "google", "model": AGENT_MODEL},
                "plan": plan_with(&["echo", "gone"], "first")}),
        )
        .await;
    assert_eq!(
        settle(&module.runner, &binding, &first, 60).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    let mut session = module.runner.session(&reference).unwrap().unwrap();
    let mut tools = session
        .frozen
        .get(crate::runner::HOST_TOOLS)
        .unwrap()
        .clone();
    tools.as_array_mut().unwrap().reverse();
    session
        .frozen
        .make_mut()
        .insert(crate::runner::HOST_TOOLS.into(), tools);
    module
        .runner
        .store
        .write(&reference, |tx| tx.put_session(&session, crate::now().0))
        .unwrap();
    module.stop().await;

    // A new module resumes the session in a new process, listing the record's tools. Its
    // runner keeps each session's newest request in its compaction state, as a module
    // serving compaction providers does.
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    module.runner.background_recovery().await;
    let from = logged(&rig);
    run(&module, &binding, "second", "ANTIGRAVITY_PLAN_SECOND").await;
    let declared = forwarded_from(&rig, from)
        .first()
        .expect("the second run's request")
        .declared
        .clone();
    let view = answer(&module, &binding, "session.plan_view", json!({}))
        .await
        .unwrap();
    sample("session-plan-view.json", &view);
    let mut names = declared.clone();
    names.sort_unstable();
    assert_eq!(names, ["mcp_thalamus_echo", "mcp_thalamus_gone"]);
    assert_eq!(viewed(&view), declared, "{view}");
    assert_eq!(view["as_planned"], true, "{view}");
    assert!(view["newest_step"].is_object(), "{view}");

    let describe = answer(&module, &binding, "role.describe", json!({}))
        .await
        .unwrap();
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    for group in ["plans", "plan_view", "reply_method", "session_change"] {
        assert!(checked.declares(group), "{group}: {describe}");
    }
    sample("role-describe.json", &describe);
    let baseline = answer(&module, &binding, "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(
        baseline["baseline"]["rungs"]["tools"],
        json!(["immediately"])
    );
    assert_eq!(
        baseline["baseline"]["rungs"]["system_text"],
        json!(["immediately"])
    );
    sample("session-baseline.json", &baseline);

    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    let changed = plan_with(&["echo", "gone"], "viewed");
    let refused = answer(
        &module,
        &binding,
        "session.refresh",
        json!({"plan": changed, "policy": "on_prefix_rebuild", "generation": 1}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused["code"], "rung_unsupported", "{refused}");
    sample("session-refresh-deferred-refused.json", &refused);
    refresh(&module, &binding, changed, 1).await;
    let refused = answer(
        &module,
        &binding,
        "session.refresh_policy",
        json!({"send_id": "deferred-policy", "generation": 1, "policy": "on_prefix_rebuild"}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused["code"], "rung_unsupported", "{refused}");
    sample("session-refresh-policy-deferred-refused.json", &refused);
    let pending = answer(&module, &binding, "session.plan_view", json!({}))
        .await
        .unwrap();
    assert_eq!(pending["generation"], 0, "{pending}");
    assert!(pending["pending"].is_object(), "{pending}");
    sample("session-plan-view-pending.json", &pending);
    run(&module, &binding, "third", "ANTIGRAVITY_PLAN_THIRD").await;
    let applied = answer(&module, &binding, "session.plan_view", json!({}))
        .await
        .unwrap();
    assert_eq!(applied["generation"], 1, "{applied}");
    assert!(applied["newest_step"].is_object(), "{applied}");
    assert!(applied.to_string().contains(CHANGED_TEXT), "{applied}");
    sample("session-plan-view-applied.json", &applied);
    module.stop().await;
}

/// A session whose agent file no longer holds the text the conversation started with (as
/// an earlier build left it, rewriting the file on a plan change) can't have a changed
/// system text rendered: the gateway finds no start text in the request and refuses the
/// step unsent, and the run ends `step_refused` with `plan_render_failed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_refuses_a_step_whose_system_text_lacks_the_start_text() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_PLAN_FIRST", plan())
        .await;
    assert_eq!(
        settle(&module.runner, &binding, &first, 60).await["state"],
        "completed"
    );
    let reference = binding.session_ref().unwrap();
    let folder = module.host.open_session(&reference).unwrap().folder.clone();
    module.stop().await;
    // The conversation keeps its start text; the file now says something else.
    let agents = process::home(&folder).join(".gemini/config/agents");
    let file = std::fs::read_dir(&agents)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "md"))
        .expect("the session's agent file");
    let written = std::fs::read_to_string(&file).unwrap();
    let (header, _) = written.split_once("---\n\n").unwrap();
    std::fs::write(
        &file,
        format!("{header}---\n\nA text the conversation never held."),
    )
    .unwrap();

    let module = rig.start().await;
    module.runner.background_recovery().await;
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), CHANGED_TEXT.into());
    refresh(&module, &binding, plan_with(&["echo"], "changed"), 1).await;
    let from = logged(&rig);
    let run = module
        .start_run_with(
            &binding,
            json!({"send_id": "refused", "prompt": "ANTIGRAVITY_PLAN_REFUSED"}),
        )
        .await;
    let status = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "step_refused", "{status}");
    assert_eq!(status["error"]["reason"], "plan_render_failed", "{status}");
    assert!(
        forwarded_from(&rig, from).is_empty(),
        "a request went out with a system text the plan doesn't hold"
    );
    module.stop().await;
}

/// The agent loads about 20,000 tokens of tool descriptions and drops the largest tools
/// past that, without a word. A plan of twice that size still reaches the model whole,
/// each tool with its description and its parameter's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_offers_every_tool_of_a_long_list() {
    let rig = Rig::new();
    let names: Vec<String> = (10..50).map(|n| format!("tool_{n}")).collect();
    let about = |name: &str| format!("About {name}. {}", "What it does, at length. ".repeat(160));
    let parameter = |name: &str| format!("The text {name} takes.");
    for name in &names {
        let key = ("prefrontal-core".to_owned(), name.clone());
        let schema = json!({"type":"object","properties":{"text":{"type":"string","description":parameter(name)}},"required":["text"]});
        rig.provider
            .tool_schemas
            .lock()
            .unwrap()
            .insert(key.clone(), schema);
        rig.provider
            .tool_descriptions
            .lock()
            .unwrap()
            .insert(key, about(name));
    }
    let module = rig.start().await;
    let binding = rig.binding();
    let plan = plan_with(
        &names.iter().map(String::as_str).collect::<Vec<_>>(),
        "first",
    );
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_PLAN_FIRST", plan)
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let sent = forwarded_from(&rig, 0);
    let request = sent.last().expect("the run's request");
    let mut declared = request.declared.clone();
    declared.sort();
    assert_eq!(
        declared,
        names
            .iter()
            .map(|name| format!("mcp_thalamus_{name}"))
            .collect::<Vec<_>>()
    );
    for name in &names {
        let description = &request.descriptions[&format!("mcp_thalamus_{name}")];
        assert!(description.ends_with(&about(name)), "{name}: {description}");
        assert!(request.tools.contains(&parameter(name)), "{name}");
    }
    module.stop().await;
}
