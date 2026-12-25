//! A plan change that waits for a run whose first request rebuilds the prompt anyway, and
//! compatible new tool versions, which come at the same points. Until its point nothing of a
//! change reaches the model: every request keeps the bytes of its tools and system text.
use super::*;
use crate::runner::test_tool_versions_real::{Scenario, Sent, Tools};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use cortexkit_role_tool_provider::catalog::ToolVersion;

/// The owner's word for a changed system text, which no Antigravity chat ever gets.
const NOTE: &str = "PLAN_NOTE_THAT_NO_CHAT_GETS";
const OTHER_MODEL: &str = "antigravity-gemini-4-hydrogen";

/// Accept a change of tools and system text under the deferred `policy`.
async fn wait_with(
    module: &Module,
    binding: &crate::runner::Binding,
    plan: Value,
    policy: &str,
    generation: u64,
) {
    let mut change = json!({"plan": plan, "policy": policy, "generation": generation});
    if policy == "notes_until_rebuild" {
        change["system_note"] = json!(NOTE);
    }
    let reply = module.call(binding, "session.refresh", change).await;
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
}

fn say(rig: &Rig, text: &str) {
    rig.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), text.into());
}

fn describe_echo(rig: &Rig, text: &str) {
    rig.provider
        .tool_descriptions
        .lock()
        .unwrap()
        .insert(("prefrontal-core".into(), "echo".into()), text.into());
}

async fn flush(module: &Module, binding: &crate::runner::Binding, id: &str) {
    module
        .call(binding, "session.flush_prefix", json!({"send_id": id}))
        .await;
}

/// What a request offers the model beside the chat, byte for byte.
fn surface(request: &Forwarded) -> (&str, &str) {
    (&request.tools, &request.system_raw)
}

fn assert_same(requests: &[Forwarded], expected: &Forwarded, what: &str) {
    assert!(!requests.is_empty(), "{what}: no request");
    for request in requests {
        assert_eq!(surface(request), surface(expected), "{what}");
    }
}

/// Why the session's plan changes applied, in order.
fn applied_for(module: &Module, reference: &str) -> Vec<String> {
    module
        .runner
        .store
        .events_after(reference, None, 1000)
        .unwrap()
        .into_iter()
        .filter(|(_, event)| event["event"] == "plan_applied")
        .map(|(_, event)| event["reason"].as_str().unwrap().to_owned())
        .collect()
}

/// A change that adds a tool, removes one, describes one anew and replaces the system text
/// waits through several runs and a restart of the module: every request until its point
/// has the same tools and system text, byte for byte, and no text about the change stands in
/// the chat. The removed tool, which is still offered, is refused with the contract's words.
/// At the point both change once, and stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_keeps_its_bytes_until_a_waiting_change_reaches_its_point() {
    const DESCRIPTION: &str = "Echo, as the waiting plan describes it.";
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let first = module
        .start_run_planned(
            &binding,
            "first",
            "ANTIGRAVITY_PLAN_FIRST",
            plan_with(&["echo", "gone"], "first"),
        )
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let start = forwarded_from(&rig, 0).pop().expect("the first request");

    describe_echo(&rig, DESCRIPTION);
    say(&rig, CHANGED_TEXT);
    wait_with(
        &module,
        &binding,
        plan_with(&["echo", "extra"], "changed"),
        "notes_until_rebuild",
        1,
    )
    .await;
    run(&module, &binding, "removed", "ANTIGRAVITY_CALL_TOOL:gone").await;
    let answered = rig.requests().pop().unwrap()["contents"].to_string();
    let removal = cortexkit_role_llm_runner::plan_notes::tool_removal("mcp_thalamus_gone");
    assert!(
        answered.contains(&removal.replace('"', "\\\"")),
        "{removal}: {answered}"
    );
    let called = |name: &str| {
        let requests = rig.provider.requests.lock().unwrap();
        requests.iter().filter(|(_, r)| r["name"] == name).count()
    };
    assert_eq!(called("gone"), 0, "the removed tool ran");
    run(&module, &binding, "kept", "ANTIGRAVITY_CALL_TOOL:echo").await;
    assert_eq!(called("echo"), 1);

    module.stop().await;
    let module = rig.start().await;
    module.runner.background_recovery().await;
    run(&module, &binding, "restarted", "ANTIGRAVITY_CALL_TOOL:echo").await;
    assert_eq!(applied_generation(&module, &reference), 0);
    let waiting = forwarded_from(&rig, 0);
    assert_same(&waiting, &start, "while the change waits");

    flush(&module, &binding, "now").await;
    let from = logged(&rig);
    run(&module, &binding, "applied", "ANTIGRAVITY_CALL_EXTRA").await;
    assert_eq!(applied_generation(&module, &reference), 1);
    assert_eq!(applied_for(&module, &reference), ["flush"]);
    assert_eq!(called("extra"), 1);
    run(&module, &binding, "after", "ANTIGRAVITY_CALL_TOOL:echo").await;
    let changed = forwarded_from(&rig, from);
    assert_eq!(
        changed[0].declared,
        ["mcp_thalamus_echo", "mcp_thalamus_extra"]
    );
    assert!(changed[0].descriptions["mcp_thalamus_echo"].contains(DESCRIPTION));
    assert!(changed[0].system.contains(CHANGED_TEXT));
    assert_same(&changed, &changed[0], "once the change applied");
    for request in forwarded_from(&rig, 0) {
        assert!(!request.contents.concat().contains(NOTE));
        assert!(!request.system.contains(NOTE));
    }
    module.stop().await;
}

/// A change under `on_prefix_rebuild` waits for the run that goes to another model, and is
/// in that run's first request, on the agent started again for the new model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_applies_a_waiting_change_with_another_model() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let binding = rig.binding();
    let planned = plan_with(&["echo", "gone"], "first");
    let first = module
        .start_run_planned(&binding, "first", "ANTIGRAVITY_PLAN_FIRST", planned)
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = binding.session_ref().unwrap();
    let start = forwarded_from(&rig, 0).pop().expect("the first request");
    say(&rig, CHANGED_TEXT);
    wait_with(
        &module,
        &binding,
        plan_with(&["echo", "extra"], "changed"),
        "on_prefix_rebuild",
        1,
    )
    .await;
    run(&module, &binding, "same", "ANTIGRAVITY_CALL_TOOL:gone").await;
    assert_same(&forwarded_from(&rig, 0), &start, "on the same model");

    let from = logged(&rig);
    let other = module
        .start_run_with(
            &binding,
            json!({"send_id": "other", "prompt": "ANTIGRAVITY_CALL_EXTRA",
                "model": {"provider": "google", "model": OTHER_MODEL, "variant": "low"}}),
        )
        .await;
    let status = settle(&module.runner, &binding, &other, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(applied_for(&module, &reference), ["route_changed"]);
    let changed = forwarded_from(&rig, from);
    assert_eq!(
        changed[0].declared,
        ["mcp_thalamus_echo", "mcp_thalamus_extra"]
    );
    assert!(changed[0].system.contains(CHANGED_TEXT));
    assert_same(&changed, &changed[0], "on the other model");
    module.stop().await;
}

/// The view that leaves out everything up to `through` and puts `summary` in its place.
fn summary(version: u64, through: &str, summary: &str) -> View {
    let message = InsertedMessage::new("head-1", Role::User, vec![summary.into()]);
    View::seal(
        version,
        vec![
            Edit::new(
                version,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message,
                },
            ),
            Edit::new(
                version,
                EditOp::Cut {
                    through: through.into(),
                },
            ),
        ],
    )
}

/// A compaction view decides when a waiting change applies. One that comes while a run is
/// going is rendered in that run, but the change waits: a run never changes its tools. One
/// that waits when a run starts takes the change with it, in the same first request, if it
/// changes the head of the chat, and under `on_next_view` whatever it changes. Under that
/// rung a view that came inside a run counts too, for the run after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_applies_a_waiting_change_with_a_new_view() {
    let rig = rig_with_tools();
    let module = rig.start().await;
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let binding = rig.binding();
    let managed = |tools: &[&str], role: &str| {
        let mut plan = plan_with(tools, role);
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        plan
    };
    let provider = provider(&binding);
    let hand_over = async |view: View| {
        let answer = module
            .call(&provider, "session.apply_view", json!({"view": view}))
            .await;
        assert_eq!(answer["answer"], "accepted", "{answer}");
    };
    let first = module
        .start_run_planned(
            &binding,
            "first",
            "ANTIGRAVITY_PLAN_FIRST",
            managed(&["echo", "gone"], "first"),
        )
        .await;
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    run(&module, &binding, "second", "ANTIGRAVITY_PLAN_SECOND").await;
    let reference = binding.session_ref().unwrap();
    let start = forwarded_from(&rig, 0).pop().unwrap();
    let mids = |role: &str| -> Vec<String> {
        let index = module.runner.stored_entry_index(&reference).unwrap();
        let of_role = index.iter().filter(|entry| entry.role == role);
        of_role.map(|entry| entry.mid.clone()).collect()
    };

    wait_with(
        &module,
        &binding,
        managed(&["echo", "extra"], "changed"),
        "on_prefix_rebuild",
        1,
    )
    .await;
    let from = logged(&rig);
    let paused = module
        .start_run_with(
            &binding,
            json!({"send_id": "paused", "prompt": "ANTIGRAVITY_PAUSED_TOOL"}),
        )
        .await;
    rig.held().await;
    hand_over(summary(1, &mids("user")[0], "SUMMARY_ONE")).await;
    std::fs::write(rig.out.join("release"), b"").unwrap();
    let status = settle(&module.runner, &binding, &paused, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let during = forwarded_from(&rig, from);
    assert!(!during[0].contents[0].contains("SUMMARY_ONE"));
    assert!(
        during.last().unwrap().contents[0].contains("SUMMARY_ONE"),
        "the run's later request didn't render the view"
    );
    run(&module, &binding, "unchanged", "ANTIGRAVITY_PLAN_THIRD").await;
    assert_same(&forwarded_from(&rig, 0), &start, "before a new head");
    assert_eq!(applied_generation(&module, &reference), 0);

    hand_over(summary(2, &mids("user")[1], "SUMMARY_TWO")).await;
    let from = logged(&rig);
    run(&module, &binding, "head", "ANTIGRAVITY_CALL_EXTRA").await;
    assert_eq!(applied_for(&module, &reference), ["history_rewritten"]);
    let changed = forwarded_from(&rig, from);
    assert!(changed[0].contents[0].contains("SUMMARY_TWO"));
    assert_eq!(
        changed[0].declared,
        ["mcp_thalamus_echo", "mcp_thalamus_extra"]
    );
    assert_same(&changed, &changed[0], "after the new head");

    say(&rig, CHANGED_TEXT);
    wait_with(
        &module,
        &binding,
        managed(&["echo", "extra"], "again"),
        "on_next_view",
        2,
    )
    .await;
    run(&module, &binding, "no-view", "ANTIGRAVITY_PLAN_FOURTH").await;
    assert_same(&forwarded_from(&rig, from), &changed[0], "without a view");
    // Not the newest reply, which a view may not leave out.
    let drops = EditOp::Drop {
        mid: mids("assistant").iter().rev().nth(1).unwrap().clone(),
        part: None,
    };
    let mut edits = summary(2, &mids("user")[1], "SUMMARY_TWO").edits;
    edits.push(Edit::new(3, drops));
    hand_over(View::seal(3, edits.clone())).await;
    let from = logged(&rig);
    run(&module, &binding, "next-view", "ANTIGRAVITY_PLAN_FIFTH").await;
    assert_eq!(
        applied_for(&module, &reference),
        ["history_rewritten", "next_view"]
    );
    let viewed = forwarded_from(&rig, from);
    assert!(viewed[0].system.contains(CHANGED_TEXT));
    assert!(viewed[0].contents[0].contains("SUMMARY_TWO"));
    assert_eq!(viewed[0].tools, changed[0].tools);

    say(&rig, "Third Antigravity plan text.");
    wait_with(
        &module,
        &binding,
        managed(&["echo", "extra"], "third"),
        "on_next_view",
        3,
    )
    .await;
    for marker in ["held", "release"] {
        std::fs::remove_file(rig.out.join(marker)).unwrap();
    }
    let from = logged(&rig);
    let paused = module
        .start_run_with(
            &binding,
            json!({"send_id": "paused-again", "prompt": "ANTIGRAVITY_PAUSED_TOOL"}),
        )
        .await;
    rig.held().await;
    hand_over(View::seal(4, edits)).await;
    std::fs::write(rig.out.join("release"), b"").unwrap();
    let status = settle(&module.runner, &binding, &paused, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_same(&forwarded_from(&rig, from), &viewed[0], "inside the run");
    let from = logged(&rig);
    run(&module, &binding, "after-view", "ANTIGRAVITY_PLAN_SIXTH").await;
    assert!(forwarded_from(&rig, from)[0]
        .system
        .contains("Third Antigravity plan text."));
    module.stop().await;
}

/// The tool version rules that every host is held to, on the real agent: a compatible new
/// version arrives at a run start that rebuilds the prompt, a call names the version it was
/// offered under, a new major version refuses the call and raises `tool_changed`, and
/// `refetch` brings the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_tool_versions() {
    let rig = Rig::new();
    let tools = Tools {
        provider: "prefrontal-core",
        versioned: "echo",
        legacy: "extra",
    };
    tools.seed(&rig.provider);
    let module = rig.start().await;
    let binding = rig.binding();
    let plan = plan_with(&[tools.versioned, tools.legacy], "versions");
    Scenario {
        runner: &module.runner,
        store: &rig.store,
        binding: &binding,
        provider: &rig.provider,
        harness: HARNESS,
        tools: &tools,
        plan: plan.clone(),
        installs_at_reconcile: true,
    }
    .exercise(async |label, call| {
        let from = rig.requests().len();
        let mut send = json!({"send_id": label,
            "prompt": format!("ANTIGRAVITY_CALL_TOOL:{call} {label}")});
        if label == "version-legacy" {
            send["model"] = json!({"provider": "google", "model": AGENT_MODEL});
            send["plan"] = plan.clone();
        }
        let run_id = module.start_run_with(&binding, send).await;
        let status = settle(&module.runner, &binding, &run_id, 60).await;
        assert_eq!(status["state"], "completed", "{label}: {status}");
        let request = planners_from(&rig, from).remove(0);
        let schema = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|group| group["functionDeclarations"].as_array())
            .flatten()
            .find(|tool| tool["name"] == "mcp_thalamus_echo")
            .unwrap_or_else(|| panic!("{label} was not offered echo: {request}"))["parameters"]
            .clone();
        Sent { run_id, schema }
    })
    .await;
    module.stop().await;
}

/// The agent drops a tool whose description is longer than it loads, so it gets a short one
/// and the gateway puts the full one into each request. A new version reaches both: its
/// schema through the agent, its long description through the gateway. A call that is out
/// while the version becomes due keeps the version it was sent with.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_takes_a_new_version_of_a_tool_with_a_long_description() {
    let rig = Rig::new();
    let about = |version: &str| format!("Echo {version}. {}", "What it does. ".repeat(8000));
    let publish = |minor: u64, option: &str| {
        let key = ("prefrontal-core".to_owned(), "echo".to_owned());
        rig.provider
            .tool_versions
            .lock()
            .unwrap()
            .insert(key.clone(), ToolVersion::new(2, minor, 0));
        rig.provider.tool_schemas.lock().unwrap().insert(
            key,
            json!({"type": "object", "properties": {"text": {"type": "string"},
                option: {"type": "string", "description": format!("About {option}.")}},
                "required": ["text"]}),
        );
        describe_echo(&rig, &about(option));
        rig.provider
            .catalog_salt
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), option.into());
    };
    publish(1, "older");
    let module = rig.start().await;
    let binding = rig.binding();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let first = module
        .start_run_planned(
            &binding,
            "first",
            "ANTIGRAVITY_CALL_TOOL:echo",
            plan_with(&["echo"], "first"),
        )
        .await;
    let pins = || -> Vec<String> {
        let requests = rig.provider.requests.lock().unwrap();
        let calls = requests.iter().filter(|(_, body)| body["name"] == "echo");
        calls
            .map(|(_, body)| body["schema_pin"].as_str().unwrap().to_owned())
            .collect()
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        while pins().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the agent never called echo");
    publish(2, "newer");
    let reference = binding.session_ref().unwrap();
    module
        .runner
        .warm_tool_catalogs_after_probe_interval_for_test(&reference)
        .await;
    flush(&module, &binding, "flush").await;
    gate.add_permits(100);
    let status = settle(&module.runner, &binding, &first, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let before = forwarded_from(&rig, 0);
    assert_same(&before, &before[0], "in the running run");
    let echo = |request: &Forwarded| request.descriptions["mcp_thalamus_echo"].clone();
    assert!(echo(&before[0]).ends_with(&about("older")));
    assert!(before[0].tools.contains("About older."));

    let from = logged(&rig);
    run(&module, &binding, "second", "ANTIGRAVITY_CALL_TOOL:echo").await;
    let after = forwarded_from(&rig, from);
    assert!(echo(&after[0]).ends_with(&about("newer")));
    assert!(after[0].tools.contains("About newer."));
    assert!(!after[0].tools.contains("older"));
    assert_same(&after, &after[0], "on the new version");
    let pins = pins();
    assert_eq!(pins.len(), 2, "{pins:?}");
    assert!(pins.iter().all(|pin| pin.ends_with(":2")), "{pins:?}");
    assert_ne!(pins[0], pins[1], "the new version's schema has another pin");
    module.stop().await;
}
