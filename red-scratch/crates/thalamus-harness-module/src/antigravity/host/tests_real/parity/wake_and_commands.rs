//! What the owner of a chat asks of it beside its messages: a wake tag at the end of a reply,
//! and a person's own "/" commands.
use super::*;

fn managed(module: &Module, rig: &Rig) -> Value {
    let provider = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &provider);
    let mut plan = plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// The owner asks for wake tags. The one a run's last reply ends with is told by its result
/// and its status alike, and the reply keeps its words: the model's own, without the number
/// it repeats from its history and without the message that came with a tool's result. A run
/// that didn't ask, and one that was stopped, tell of none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_tells_the_wake_tag_a_reply_ends_with() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let plan = managed(&module, &rig);
    let open = module.start_run_planned(&owner, "open", PROMPT, plan).await;
    settle(&module.runner, &owner, &open, 45).await;
    for (at, (reply, text, asked, expected)) in [
        (
            "Later. <wake in=\"90s\"/>",
            "Later. <wake in=\"90s\"/>",
            true,
            json!([{"name": "wake", "in_ms": 90_000}]),
        ),
        (
            "§2§ Later. <wake in=\"3m\">look at the build</wake>",
            "Later. <wake in=\"3m\">look at the build</wake>",
            true,
            json!([{"name": "wake", "in_ms": 180_000, "note": "look at the build"}]),
        ),
        (
            "<wake off/>",
            "<wake off/>",
            true,
            json!([{"name": "wake", "off": true}]),
        ),
        (
            "A <wake off/> tag in the middle.",
            "A <wake off/> tag in the middle.",
            true,
            Value::Null,
        ),
        (
            "<wake in=\"90s\"/>",
            "<wake in=\"90s\"/>",
            false,
            Value::Null,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut send = json!({"send_id": format!("wake-{at}"),
            "prompt": format!("ANTIGRAVITY_SAYS:{reply}")});
        if asked {
            send["directives"] = json!(["wake"]);
        }
        let run = module.start_run_with(&owner, send).await;
        let status = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(status["state"], "completed", "{reply}: {status}");
        let result = module
            .call(&owner, "run.result", json!({"run_id": run}))
            .await;
        for answer in [&status, &result] {
            let told = answer.get("directives").cloned().unwrap_or_default();
            assert_eq!(told, expected, "{reply}: {answer}");
        }
        assert_eq!(result["final_message"]["text"], text, "{result}");
    }

    // A message that rides the tool's result is no part of the reply after it.
    let tools = hold_tools(&rig);
    let calls = echo_calls(&rig);
    let run = module
        .start_run_with(
            &owner,
            json!({"send_id": "ridden", "prompt": PROMPT, "directives": ["wake"]}),
        )
        .await;
    called(&rig, calls + 1).await;
    module
        .call(
            &owner,
            "session.send",
            json!({"send_id": "ride", "prompt": "Mind this. <wake in=\"90s\"/>",
                "delivery": ["tool_result"]}),
        )
        .await;
    tools.add_permits(1);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(planners_from(&rig, 0).last().unwrap()["contents"]
        .to_string()
        .contains("Mind this."));
    assert!(status.get("directives").is_none(), "{status}");
    let result = module
        .call(&owner, "run.result", json!({"run_id": run}))
        .await;
    assert_eq!(result["final_message"]["text"], "The echo is complete.");

    let held = module
        .start_run_with(
            &owner,
            json!({"send_id": "stopped", "prompt": "ANTIGRAVITY_HOLD please", "directives": ["wake"]}),
        )
        .await;
    rig.held().await;
    module
        .call(&owner, "run.cancel", json!({"run_id": held}))
        .await;
    let status = settle(&module.runner, &owner, &held, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert!(status.get("directives").is_none(), "{status}");
    for directives in [json!(["unknown"]), json!("wake"), json!(["wake", "wake"])] {
        let send = json!({"send_id": "bad", "prompt": "Go.", "directives": directives});
        let refusal = refused(&module, &owner, "session.send", send).await;
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(refusal.detail.unwrap()["field"], "directives");
    }
    module.stop().await;
}

/// The commands' names and everything their provider says about them.
const PRIVATE: [&str; 6] = [
    "ctx-status",
    "ctx-wrapup",
    "command-private-reply",
    "command-progress",
    "command-private-result",
    "user_command.invoke",
];

/// A person's own commands go from the owner to the module that declares them, once each, with
/// their words as typed, and what it answers comes back to the owner alone. The agent hears of
/// neither: not its journal, not a request, not a read. A chat that no person drives lists no
/// command and refuses one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_persons_commands_leave_no_trace_in_the_chat() {
    let rig = Rig::new();
    let core = || "prefrontal-core".to_owned();
    rig.provider.commands.lock().unwrap().insert(
        core(),
        json!([{"name": "ctx-status", "description": "Show the context's status"},
            {"name": "ctx-wrapup", "description": "Wrap the context up"}]),
    );
    rig.provider.late_results.lock().unwrap().insert(core());
    let reply = |state: &str| json!({"state": state, "text": "command-private-reply"});
    rig.provider.command_replies.lock().unwrap().extend([
        ("ctx-status".to_owned(), reply("done")),
        ("ctx-wrapup".to_owned(), reply("accepted")),
    ]);
    let module = rig.start().await;
    let owner = rig.binding();
    let mut driven = plan();
    driven["interactive"] = json!(true);
    let run = module
        .start_run_planned(&owner, "open", "Hello.", driven)
        .await;
    settle(&module.runner, &owner, &run, 45).await;
    let baseline = module.call(&owner, "session.baseline", json!({})).await;
    let listed: Vec<_> = baseline["baseline"]["user_commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|command| (command["name"].clone(), command["provider"].clone()))
        .collect();
    assert_eq!(
        listed,
        [
            (json!("ctx-status"), json!(core())),
            (json!("ctx-wrapup"), json!(core()))
        ]
    );

    let input = "  as typed\n20  ";
    let status = json!({"command": "ctx-status", "input": input, "invocation_id": "one"});
    let first = module
        .call(&owner, "session.user_command", status.clone())
        .await;
    assert_eq!(first["reply"]["text"], "command-private-reply", "{first}");
    let again = module
        .call(&owner, "session.user_command", status.clone())
        .await;
    assert_eq!(again, first, "a repeat is answered as the first time");
    let invoked: Vec<Value> = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, request)| request["name"] == "user_command.invoke")
        .map(|(_, request)| request.clone())
        .collect();
    assert_eq!(invoked.len(), 1, "{invoked:?}");
    assert_eq!(invoked[0]["arguments"]["input"], input, "{invoked:?}");
    let phone = as_module(&owner, PHONE);
    let refusal = refused(&module, &phone, "session.user_command", status).await;
    assert_eq!(refusal.code, "scope_owner_mismatch", "{refusal:?}");

    // One that is answered later, and a turn of the chat meanwhile.
    let wrapup = json!({"command": "ctx-wrapup", "input": "", "invocation_id": "two"});
    let accepted = module.call(&owner, "session.user_command", wrapup).await;
    assert_eq!(accepted["reply"]["state"], "accepted", "{accepted}");
    let key = accepted["call_key"].as_str().unwrap();
    let custodian = format!("reserved:{}", crate::MODULE_ID);
    rig.provider.late.lock().unwrap().extend([
        json!({"kind": "progress", "call_key": key, "custodian": custodian,
            "event_id": format!("{key}-progress"), "text": "command-progress"}),
        json!({"kind": "result", "call_key": key, "custodian": custodian,
            "event_id": format!("{key}-result"),
            "result": {"state": "done", "text": "command-private-result"}}),
    ]);
    let next = go_on(&module, &owner, "next", PROMPT).await;
    let ended = settle(&module.runner, &owner, &next, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let result = until("the command's result", async || {
        let status = module
            .call(
                &owner,
                "session.user_command_status",
                json!({"call_key": key}),
            )
            .await;
        (status["state"] != "accepted").then_some(status)
    })
    .await;
    assert_eq!(result["state"], "done", "{result}");
    assert_eq!(result["text"], "command-private-result", "{result}");
    assert_eq!(result["progress"], json!(["command-progress"]), "{result}");
    let after = go_on(&module, &owner, "after", "And now?").await;
    settle(&module.runner, &owner, &after, 45).await;

    let journal = module.host.journal(&owner.session_ref().unwrap()).unwrap();
    let all = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    for (place, text) in [
        ("the journal", json!(journal.newest(32).unwrap())),
        ("the requests", json!(rig.requests())),
        (
            "session.read",
            module.call(&owner, "session.read", all).await,
        ),
        (
            "session.history",
            module
                .call(&owner, "session.history", json!({"form": "display"}))
                .await,
        ),
    ] {
        let text = text.to_string();
        assert!(text.contains("And now?"), "{place} is too old: {text}");
        for private in PRIVATE {
            assert!(!text.contains(private), "{place} has {private}: {text}");
        }
    }

    let mut alone = rig.binding();
    alone.identity = BindIdentity::new(HARNESS, "antigravity-no-person");
    let mut unattended = plan();
    unattended["interactive"] = json!(false);
    let run = module
        .start_run_planned(&alone, "open", "Hello.", unattended)
        .await;
    settle(&module.runner, &alone, &run, 45).await;
    let baseline = module.call(&alone, "session.baseline", json!({})).await;
    assert!(
        baseline["baseline"].get("user_commands").is_none(),
        "{baseline}"
    );
    let refusal = refused(
        &module,
        &alone,
        "session.user_command",
        json!({"command": "ctx-status", "input": "", "invocation_id": "three"}),
    )
    .await;
    assert_eq!(refusal.code, "no_person", "{refusal:?}");
    module.stop().await;
}
