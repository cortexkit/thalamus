//! The published samples of the ops this host serves since it shares the runner's groups.
use super::super::plain_feed::{request, write_samples, Route};
use super::numbers::{call_key, number};
use super::*;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use subc_protocol::FrameType;

const README: &str =
    include_str!("../../../../../test-vectors/thalamus-antigravity-parity-a-v1/README.md");

/// One chat from its first call to its release, asked over the module's wire loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_records_the_parity_samples() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    rig.provider
        .stop_session
        .lock()
        .unwrap()
        .insert("prefrontal-core".into());
    let owner = rig.binding();
    let mut route = Route::bind(module.runner.clone(), &owner).await;
    let mut corr = 1;
    let mut samples: Vec<(&str, Value, Value)> = Vec::new();
    let mut ask = async |name: &'static str, method: &str, params: Value| {
        let asked = request(method, params);
        let reply = loop {
            corr += 1;
            let reply = route.answer(corr, &asked, FrameType::Response).await;
            if reply["error"]["code"] != "transient" {
                break reply;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        assert!(reply.get("error").is_none(), "{name}: {reply}");
        samples.push((name, asked, reply.clone()));
        reply["result"].clone()
    };

    let described = ask("role-describe", "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&described).unwrap();
    for group in ["tag_read", "send_promote", "stop_all", "session_retention"] {
        assert!(checked.declares(group), "{group}");
    }

    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let run = module
        .start_run_planned(&owner, "first", PROMPT, managed)
        .await;
    settle(&module.runner, &owner, &run, 45).await;
    let calls = ask("run-tool-calls", "run.tool_calls", json!({"run_id": run})).await;
    assert_eq!(calls["calls"].as_array().unwrap().len(), 1, "{calls}");
    let first = number(&planners_from(&rig, 0)[0], PROMPT);
    let key = call_key(&module, &owner, &run).await;
    let cited = ask(
        "session-read-tag",
        "session.read",
        json!({"tag": first, "call_key": key}),
    )
    .await;
    assert_eq!(cited["part"], 0, "{cited}");

    // The view cuts the first turn, so only the history window finds its number.
    let head = module
        .call(
            &owner,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let through = head["messages"].as_array().unwrap().last().unwrap()["mid"].clone();
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: through.as_str().unwrap().into(),
            },
        )],
    );
    let accepted = module
        .call(
            &provider(&owner),
            "session.apply_view",
            json!({ "view": view }),
        )
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let tools = hold_tools(&rig);
    let run = go_on(&module, &owner, "second", &format!("{PROMPT} Once more.")).await;
    called(&rig, 2).await;
    for (id, words) in [
        ("withdrawn", "Never mind this one."),
        ("promoted", "Please also count the words."),
    ] {
        module
            .call(
                &owner,
                "session.send",
                json!({"send_id": id, "prompt": words, "delivery": ["idle_start"]}),
            )
            .await;
    }
    let submission = json!(["prefrontal-core", "withdrawn"]).to_string();
    let answer = ask(
        "session-retract",
        "session.retract",
        json!({ "submission_id": submission }),
    )
    .await;
    assert_eq!(answer, "retracted");
    let answer = ask(
        "session-promote",
        "session.promote",
        json!({"send_id": "promoted", "request_id": "promote-1"}),
    )
    .await;
    assert_eq!(answer["outcome"], "promoted");
    tools.add_permits(1);
    settle(&module.runner, &owner, &run, 45).await;
    let key = call_key(&module, &owner, &run).await;
    let cited = ask(
        "session-read-tag-history",
        "session.read",
        json!({"tag": first, "call_key": key, "window": "history"}),
    )
    .await;
    assert_eq!(cited["entry"]["message"]["parts"][0]["text"], PROMPT);

    let run = go_on(&module, &owner, "third", &format!("{PROMPT} And again.")).await;
    called(&rig, 3).await;
    let stopped = ask(
        "session-stop-all",
        "session.stop_all",
        json!({"request_id": "stop-1", "run_id": run}),
    )
    .await;
    assert_eq!(stopped["providers"][0]["outcome"], "answered", "{stopped}");
    let released = ask("session-release", "session.release", json!({})).await;
    assert_eq!(released["state"], "deleted", "{released}");
    route.close().await;
    module.stop().await;

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_PARITY") {
        let samples: Vec<_> = samples
            .iter()
            .map(|(name, request, reply)| (*name, request, reply.clone()))
            .collect();
        write_samples(Path::new(&dir), README, &samples);
    }
}
