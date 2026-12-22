use super::*;
use crate::runner::test_fakes::{
    answer_plan_result_probe, model_tool_result_bytes, model_tool_results, plan_tool_size_cases,
    record_tool_result_sample, PROBE_RESULT_TEXT,
};
use crate::runner::{Binding, Runner};

const MODEL: &str = "probe";
const PROVIDER: &str = "prefrontal-core";

// Name the fixture extension independently of Git so the hosted rig can stage it from
// a dirty worktree as well as a clean build.
async fn test_rig() -> Rig {
    rig_with_commit("012345678".into()).await
}

/// A provider's program-only data must not change, or appear in, any request to the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_program_only_data_never_reaches_the_model() {
    let mut seen = crate::program_only_data::Seen::default();
    for case in crate::program_only_data::cases() {
        let rig = test_rig().await;
        let provider = open_tests::provider(&rig.f);
        let mut plan = open_tests::head_plan(false, false, false);
        provider.no_argument_probes(&mut plan, "aft");
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "probe_no_properties".into()),
            case.reply.clone(),
        );
        let (hosted, owner) = super::on_demand::start_sessions(&rig);
        let runner = open_tests::runner(&rig.f);
        completed(
            &runner,
            &owner,
            json!({"prompt":"NO_PROPERTIES_PROBE program data","send_id":"program-data",
                "plan":plan,"model":{"provider":MODEL,"model":MODEL}}),
        )
        .await;
        let requests = open_tests::captures(rig.mock.1);
        let results = model_tool_results(requests.last().expect("a model request"), false);
        let [result] = results.as_slice() else {
            panic!("{}: expected one tool result: {results:?}", case.name);
        };
        seen.check(&case, &requests, result);
        hosted.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_plan_tool_output_obeys_the_lane_limit() {
    let rig = test_rig().await;
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.no_argument_probes(&mut plan, "aft");
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    for (i, case) in plan_tool_size_cases().into_iter().enumerate() {
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "probe_no_properties".into()),
            json!({"content":[{"type":"text","text":case.text}]}),
        );
        let prompt = format!("NO_PROPERTIES_PROBE case-{i}");
        let mut send = json!({"prompt":prompt,"send_id":format!("limit-{i}"),"model":{"provider":MODEL,"model":MODEL}});
        if i == 0 {
            send["plan"] = plan.clone();
        }
        completed(&runner, &owner, send).await;
        let requests = open_tests::captures(rig.mock.1);
        let results = model_tool_results(requests.last().expect("model request"), false);
        assert_eq!(results.len(), i + 1);
        let output = results[i]["content"].as_str().expect("tool result text");
        let expected = case.shown("\n");
        assert!(
            output == expected,
            "case {i}: expected {} bytes, got {}, tail {:?}",
            expected.len(),
            output.len(),
            output.get(output.len().saturating_sub(100)..)
        );
    }
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_delivered_tool_result_errors() {
    for (wire, anthropic) in [("chat", false), ("messages", true)] {
        let rig = test_rig().await;
        let mut models = probe_models(rig.mock.1);
        if anthropic {
            models["providers"][MODEL]["api"] = json!("anthropic-messages");
        }
        let provider = open_tests::provider(&rig.f);
        let mut plan = open_tests::head_plan(false, false, false);
        provider.no_argument_probes(&mut plan, "aft");
        if anthropic {
            provider.result_formats.lock().unwrap().insert(
                ("aft".into(), "probe_no_properties".into()),
                "tool-result/v1".into(),
            );
        }
        let (hosted, owner) = super::on_demand::start_sessions_with_models(&rig, models);
        let runner = open_tests::runner(&rig.f);
        let mut before = None;
        for failed in [false, true] {
            answer_plan_result_probe(&provider, failed, failed && !anthropic);
            let prompt = format!("RESULT_STATUS_PROBE {wire}-{failed}");
            let mut send = json!({"prompt":prompt,"send_id":format!("result-{failed}"),"model":{"provider":MODEL,"model":MODEL}});
            if !failed {
                send["plan"] = plan.clone();
            }
            let (_, ended) = completed(&runner, &owner, send).await;
            let run = &ended["run_id"];
            let requests = open_tests::captures(rig.mock.1);
            let results = requests
                .iter()
                .rev()
                .filter(|request| request["body"]["messages"].to_string().contains(&prompt))
                .map(|request| model_tool_results(request, anthropic))
                .find(|results| results.len() == if failed { 2 } else { 1 })
                .expect("the model saw the complete sequence of tool results");
            let result = results.last().unwrap();
            if let Some(old) = &before {
                assert_eq!(
                    &model_tool_result_bytes(&results[0]),
                    old,
                    "the prior result changed in the stitched request"
                );
            } else {
                before = Some(model_tool_result_bytes(result));
            }
            if anthropic {
                assert_eq!(result["is_error"] == true, failed, "{result}");
            }
            assert_eq!(result["content"], PROBE_RESULT_TEXT, "{result}");
            let calls = call(&runner, &owner, "run.tool_calls", json!({"run_id":run})).await;
            assert_eq!(
                calls["calls"][0]["outcome"],
                if failed { "failed" } else { "succeeded" },
                "{calls}"
            );
            let mut subscription = runner
                .subscribe(&owner, &json!({"from":"start"}))
                .await
                .unwrap();
            let frame = runner
                .poll(&mut subscription)
                .unwrap()
                .into_iter()
                .find(|frame| {
                    frame["event"]["type"] == "tool_finished"
                        && frame["event"]["call_key"] == calls["calls"][0]["call_key"]
                })
                .expect("tool_finished frame");
            assert_eq!(
                frame["event"]["outcome"],
                if failed { "error" } else { "ok" },
                "{frame}"
            );
            let read = call(
                &runner,
                &owner,
                "session.read",
                json!({"from_ordinal":1,"include_display_facts":true}),
            )
            .await;
            let display = call(
                &runner,
                &owner,
                "session.history",
                json!({"form":"display"}),
            )
            .await;
            record_tool_result_sample(
                &format!("pi-{wire}-{failed}.json"),
                &json!({
                    "model_tool_result":result,"session_read":read,"display_rows":display,"run_tool_calls":calls,"tool_finished":frame,
                }),
            );
        }
        hosted.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_offers_and_runs_a_tool_without_properties() {
    let rig = test_rig().await;
    let mut plan = open_tests::head_plan(false, false, false);
    open_tests::provider(&rig.f).no_argument_probes(&mut plan, "aft");
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let (_, result) = completed(
        &runner,
        &owner,
        json!({
            "send_id":"no-properties", "prompt":"NO_PROPERTIES_PROBE",
        "plan":plan,
            "model":{"provider":MODEL,"model":MODEL},
        }),
    )
    .await;
    rig.requested("NO_ARGUMENT_TOOL_RAN").await;
    let requests = open_tests::captures(rig.mock.1);
    let request = requests
        .iter()
        .find(|request| {
            request["body"]["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|message| {
                    message["role"] == "user"
                        && message["content"]
                            .to_string()
                            .contains("NO_PROPERTIES_PROBE")
                })
        })
        .expect("the hosted probe prompt reached the model");
    crate::runner::test_fakes::assert_no_argument_chat_tools(&request["body"]);
    let calls = call(
        &runner,
        &owner,
        "run.tool_calls",
        json!({"run_id":result["run_id"]}),
    )
    .await;
    assert_eq!(calls["calls"][0]["name"], "probe_no_properties", "{calls}");
    assert_eq!(calls["calls"][0]["args"], json!({}), "{calls}");
    assert_eq!(calls["calls"][0]["outcome"], "succeeded", "{calls}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_tool_routes_reach_the_model() {
    let rig = test_rig().await;
    let provider = open_tests::provider(&rig.f);
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    provider.routed_tool(&mut plan, "aft", "bash", &["shell.exec/v1"]);
    let (_, result) = completed(
        &runner,
        &owner,
        json!({
            "send_id":"routed", "prompt":"ROUTED_TOOL_TURN", "plan":plan,
            "model":{"provider":MODEL,"model":MODEL}
        }),
    )
    .await;
    provider.assert_routed_tool_call("bash", json!({"command":"printf PROBE_TOOL"}));
    rig.requested("Ran on workstation.").await;
    let requests = open_tests::captures(rig.mock.1);
    assert!(
        requests.iter().any(|request| request["body"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|tool| {
                tool["function"]["name"] == "bash"
                    && tool["function"]["parameters"]["properties"]["machine"]
                        == json!({"type":"string","description":"Computer to run on"})
            })),
        "{requests:?}"
    );
    let calls = call(
        &runner,
        &owner,
        "run.tool_calls",
        json!({"run_id":result["run_id"]}),
    )
    .await;
    assert_eq!(
        calls["calls"][0]["tool_route"]["value"], "workstation",
        "{calls}"
    );
    let describe = call(&runner, &owner, "role.describe", json!({})).await;
    crate::runner::test_fakes::record_tool_routes_sample("role-describe-pi.json", &describe);
    hosted.shutdown().await;
}

async fn call(runner: &Runner, caller: &Binding, method: &str, params: Value) -> Value {
    open_tests::call_as(runner, caller, method, params)
        .await
        .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"))
}

async fn completed(runner: &Runner, owner: &Binding, send: Value) -> (Value, Value) {
    let sent = open_tests::went_out(runner, owner, &send).await;
    let run_id = &sent["run_id"];
    assert!(run_id.is_string(), "send did not start a run: {sent}");
    let status = open_tests::run_end(runner, owner, run_id).await;
    assert_eq!(status["state"], "completed", "{status}");
    let result = call(runner, owner, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(&result["run_id"], run_id, "{result}");
    (status, result)
}

fn record(name: &str, body: &Value) {
    let Some(directory) = std::env::var_os("THALAMUS_PI_SHARED_GROUPS_SAMPLES") else {
        return;
    };
    let directory = PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let mut bytes = serde_json::to_vec_pretty(body).unwrap();
    bytes.push(b'\n');
    std::fs::write(directory.join(name), bytes).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_head_sender_reports_each_callers_own_grant() {
    let rig = test_rig().await;
    let mut plan = open_tests::head_plan(false, false, true);
    plan["readers"] = json!(["stopper", "notifier", "history-reader"]);
    open_tests::set_attach_plan(&rig.f, plan.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let owner = rig.core();
    rig.adopt_plan(&runner, plan).await;

    let describe = call(&runner, &owner, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    for group in [
        "head_sender",
        "turn_directives",
        "rich_ui_stamp",
        "system_text_default",
        "run_usage",
        "session_usage",
    ] {
        assert!(checked.declares(group), "Pi did not declare {group}");
    }
    // Pi advertises just one of the two turn-note modes, depending on its runtime setting.
    let modes = describe["delivery_order_modes"].as_array().unwrap();
    let note = ["turn_system_cleared", "turn_system"]
        .into_iter()
        .find(|mode| modes.contains(&json!(mode)))
        .expect("Pi advertises a turn-note mode");
    let owner_modes = json!(["tool_result", note, "steer", "idle_start"]);
    assert_eq!(modes, owner_modes.as_array().unwrap());
    for (caller, expected) in [
        (
            PROVIDER,
            json!({"modes": owner_modes, "interrupt": true, "owner": true}),
        ),
        (
            "stopper",
            json!({"modes": ["tool_result", note, "steer"], "interrupt": true}),
        ),
        (
            "notifier",
            json!({"modes": owner_modes, "interrupt": false}),
        ),
        ("history-reader", Value::Null),
    ] {
        let binding = open_tests::head_binding(&rig.session, caller);
        let head = call(&runner, &binding, "session.head", json!({})).await;
        assert_eq!(
            head.get("sender"),
            (!expected.is_null()).then_some(&expected),
            "{caller}: {head}"
        );
        record(&format!("head-sender-{caller}.json"), &head);
    }
    record("role-describe.json", &describe);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_turn_directives_reads_wake_from_completed_text() {
    let rig = test_rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let owner = rig.core();
    rig.adopt(&runner, false).await;

    let bad = open_tests::call_as(
        &runner,
        &owner,
        "session.send",
        json!({"send_id": "wake", "prompt": "WAKE_TURN", "directives": ["unknown"]}),
    )
    .await
    .unwrap_err();
    assert_eq!(bad.code, "invalid_params");
    assert_eq!(bad.detail, Some(json!({"field": "directives"})));
    record("directives-refusal.json", &json!(bad));

    let (status, result) = completed(
        &runner,
        &owner,
        json!({"send_id": "wake", "prompt": "WAKE_TURN", "directives": ["wake"]}),
    )
    .await;
    let wake = json!([{"name": "wake", "in_ms": 90000, "note": "check progress"}]);
    assert_eq!(status["directives"], wake, "{status}");
    assert_eq!(result["directives"], wake, "{result}");
    assert_eq!(
        result["final_message"]["text"],
        "Check again.\n<wake in=\"90s\">check progress</wake>"
    );
    record("directives-run-status.json", &status);
    record("directives-run-result.json", &result);

    let (status, result) = completed(
        &runner,
        &owner,
        json!({"send_id": "no-wake", "prompt": "WAKE_TURN without opt-in"}),
    )
    .await;
    assert!(status.get("directives").is_none(), "{status}");
    assert!(result.get("directives").is_none(), "{result}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_rich_ui_stamps_only_the_writing_runs_assistant_rows() {
    let rig = test_rig().await;
    let stamp = json!({"dialect": "1.0", "catalog_digest": "a".repeat(64)});
    open_tests::provider(&rig.f)
        .rich_ui
        .lock()
        .unwrap()
        .insert(PROVIDER.into(), stamp.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let owner = rig.core();
    rig.adopt(&runner, false).await;
    let mut live = runner.subscribe(&owner, &json!({})).await.unwrap();
    let (_, result) = completed(
        &runner,
        &owner,
        json!({"send_id": "stamped", "prompt": "TOOL_TURN under rich UI teaching"}),
    )
    .await;
    let run_id = &result["run_id"];
    let final_mid = &result["final_message"]["mid"];
    let started = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            for frame in runner.poll(&mut live).unwrap() {
                let event = &frame["event"];
                if event["type"] == "run_started" && &event["run_id"] == run_id {
                    return event.clone();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the live subscriber did not receive run_started");
    assert_eq!(started["rich_ui"], stamp, "{started}");

    let head = call(&runner, &owner, "session.head", json!({})).await;
    assert_eq!(&head["last_run_state"]["run_id"], run_id, "{head}");
    assert_eq!(head["last_run_rich_ui"], stamp, "{head}");
    let plain = call(
        &runner,
        &owner,
        "session.read",
        json!({"from_ordinal": 1, "limit": 20}),
    )
    .await;
    let opted = call(
        &runner,
        &owner,
        "session.read",
        json!({"from_ordinal": 1, "limit": 20, "include_rich_ui": true}),
    )
    .await;
    let display = call(
        &runner,
        &owner,
        "session.history",
        json!({"from_ordinal": 1, "limit": 20, "form": "display"}),
    )
    .await;
    // The head has a reply from before adoption. Only the new tool-calling reply and
    // the final answer belong to the stamped run; neither its user nor tool result does.
    let entries = opted["messages"].as_array().unwrap();
    let assistant: Vec<_> = entries
        .iter()
        .filter(|e| e["role"] == "assistant")
        .collect();
    assert_eq!(assistant.len(), 3, "{opted}");
    assert_eq!(&assistant[2]["mid"], final_mid, "{opted}");
    let mut without_opt_in = opted.clone();
    for entry in without_opt_in["messages"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("rich_ui");
    }
    assert_eq!(without_opt_in, plain);
    for entry in entries {
        let expected = assistant[1..]
            .iter()
            .any(|reply| reply["mid"] == entry["mid"])
            .then_some(&stamp);
        assert_eq!(entry.get("rich_ui"), expected, "{entry}");
        assert!(entry["message"].get("rich_ui").is_none(), "{entry}");
        let shown = display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|shown| shown["mid"] == entry["mid"])
            .unwrap_or_else(|| panic!("entry missing from display: {entry}; {display}"));
        assert_eq!(shown["row"].get("rich_ui"), expected, "{shown}");
    }
    record("rich-ui-run-started.json", &started);
    record("rich-ui-head.json", &head);
    record("rich-ui-read-default.json", &plain);
    record("rich-ui-read-opted-in.json", &opted);
    record("rich-ui-history-display.json", &display);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_system_text_default_requires_the_provider_declaration() {
    let rig = test_rig().await;
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let provider = open_tests::provider(&rig.f);
    let mut plan = open_tests::head_plan(false, false, false);
    plan["system_text_items"][0]
        .as_object_mut()
        .unwrap()
        .remove("preset");
    plan["system_text_items"][0]["params"]["role"] = json!("worker");
    let marker = "Default system text probe";
    let send = json!({"send_id": "default-text", "prompt": marker, "plan": plan,
        "model": {"provider": MODEL, "model": MODEL}});
    let bad = open_tests::call_as(&runner, &owner, "session.send", send.clone())
        .await
        .unwrap_err();
    assert_eq!(bad.code, "system_text_preset_required");
    assert_eq!(bad.detail, Some(json!({"provider": PROVIDER})));
    assert!(provider.requests.lock().unwrap().is_empty());
    assert!(runner
        .session(&owner.session_ref().unwrap())
        .unwrap()
        .is_none());
    assert!(!open_tests::captures(rig.mock.1)
        .iter()
        .any(|capture| capture["body"]["messages"].to_string().contains(marker)));
    record("system-text-default-refusal.json", &json!(bad));

    provider
        .system_text_default
        .lock()
        .unwrap()
        .insert(PROVIDER.into());
    let accepted = open_tests::went_out(&runner, &owner, &send).await;
    let status = open_tests::run_end(&runner, &owner, &accepted["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    let request = provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .find(|(provider, request)| {
            provider == PROVIDER && request["arguments"].get("system_text").is_some()
        })
        .map(|(_, request)| request.clone())
        .expect("the declared provider did not receive the system-text request");
    assert_eq!(
        request["arguments"]["system_text"],
        json!({"params": {"role": "worker"}})
    );
    assert!(
        open_tests::captures(rig.mock.1).iter().any(|capture| {
            let messages = &capture["body"]["messages"];
            messages.to_string().contains(marker)
                && messages.as_array().unwrap().iter().any(|message| {
                    matches!(message["role"].as_str(), Some("system" | "developer"))
                        && message["content"].to_string().contains("Frozen Pi system")
                })
        }),
        "the admitted default text did not reach Pi's model request"
    );
    record("system-text-default-send.json", &accepted);
    record("system-text-default-run-status.json", &status);
    record("system-text-default-provider-request.json", &request);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_run_usage_counts_a_tool_turn_once() {
    let rig = test_rig().await;
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let (status, result) = completed(
        &runner,
        &owner,
        json!({"send_id": "usage", "prompt": "TOOL_TURN count both steps",
            "plan": open_tests::head_plan(false, false, false),
            "model": {"provider": MODEL, "model": MODEL}}),
    )
    .await;
    let raw = &result["usage"];
    assert_eq!(&status["usage"], raw, "{status}");
    let usage: cortexkit_role_llm_runner::usage::RunUsage =
        serde_json::from_value(raw.clone()).unwrap();
    assert!(usage.consistent(), "{raw}");
    // The loopback model reports 11 input and 2 output tokens for each of the two steps.
    assert_eq!(raw["steps"], 2, "{raw}");
    assert_eq!(raw["unreported_steps"], 0, "{raw}");
    assert_eq!(raw["input_tokens"], 22, "{raw}");
    assert_eq!(raw["output_tokens"], 4, "{raw}");
    let models = raw["by_model"].as_array().unwrap();
    assert_eq!(models.len(), 1, "{raw}");
    assert_eq!(models[0]["provider"], MODEL, "{raw}");
    assert_eq!(models[0]["model"], MODEL, "{raw}");
    assert!(models[0].get("variant").is_none(), "{raw}");
    record("usage-run-status.json", &status);
    record("usage-run-result.json", &result);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, real Pi (PI_BIN), Node and python3"]
async fn real_pi_shared_groups_session_usage_does_not_decrease_on_undo() {
    let rig = test_rig().await;
    let auth = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js");
    // Exercise Pi's own tree navigation on the live session, not a rewritten test journal.
    // Pi's extension API (docs/extensions.md, ctx.navigateTree and pi.appendEntry) moves
    // the active branch and persists the fork without asking the model to summarize it.
    std::fs::write(
        auth,
        r#"export default function (pi) {
  pi.registerCommand("usage-undo", {
    handler: async (mid, ctx) => {
      await ctx.waitForIdle();
      await ctx.navigateTree(mid.trim(), { summarize: false });
      pi.appendEntry("usage-undo", {});
    },
  });
}"#,
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let owner = rig.core();
    rig.adopt(&runner, false).await;
    let (_, first) = completed(
        &runner,
        &owner,
        json!({"send_id": "keep", "prompt": "Keep this turn at the fork"}),
    )
    .await;
    let (_, second) = completed(
        &runner,
        &owner,
        json!({"send_id": "undo", "prompt": "Undo this turn without forgetting its spend"}),
    )
    .await;
    let before = call(&runner, &owner, "session.head", json!({})).await;
    let usage = &before["usage"];
    let parsed: cortexkit_role_llm_runner::usage::SessionUsage =
        serde_json::from_value(usage.clone()).unwrap();
    assert!(parsed.consistent(), "{usage}");
    assert_eq!(usage["since"], first["run_id"], "{usage}");
    assert_eq!(usage["steps"], 2, "{usage}");
    assert_eq!(usage["unreported_steps"], 0, "{usage}");
    assert_eq!(usage["input_tokens"], 22, "{usage}");
    assert_eq!(usage["output_tokens"], 4, "{usage}");
    let fork = first["final_message"]["mid"].as_str().unwrap();
    let removed = &second["final_message"]["mid"];
    assert!(removed.is_string());
    let reply = rig
        .pipe(&runner)
        .call(
            json!({"type": "prompt", "message": format!("/usage-undo {fork}")}),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
    assert_eq!(reply["disposition"], "handled", "{reply}");
    // A branch command is not a model turn. Notify the endpoint the same way a journal
    // write at a turn boundary would, without generating another billable step.
    open_tests::journal_updated(&rig.f, &rig.session).await;
    let after = call(&runner, &owner, "session.head", json!({})).await;
    assert!(
        after["history_version"].as_u64().unwrap() > before["history_version"].as_u64().unwrap()
    );
    assert!(after["last_ordinal"].as_u64().unwrap() < before["last_ordinal"].as_u64().unwrap());
    let page = call(
        &runner,
        &owner,
        "session.read",
        json!({"from_ordinal": 1, "limit": 20}),
    )
    .await;
    let messages = page["messages"].as_array().unwrap();
    assert!(messages.iter().any(|entry| entry["mid"] == fork), "{page}");
    assert!(
        messages.iter().all(|entry| &entry["mid"] != removed),
        "{page}"
    );
    assert_eq!(
        &after["usage"], usage,
        "undo changed durable spend: {after}"
    );
    record("session-usage-head-before-undo.json", &before);
    record("session-usage-head-after-undo.json", &after);
    hosted.shutdown().await;
}
