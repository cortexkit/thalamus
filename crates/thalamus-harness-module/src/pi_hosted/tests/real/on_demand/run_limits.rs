use super::*;
use crate::bridge::shim_v4::{PI_STEP, PI_SURFACE};
use crate::opencode2::endpoint::{MAX_STEPS_REACHED, OUTPUT_LIMIT_REACHED};
use crate::opencode2::retry_observation;

async fn limits_rig() -> (Rig, Hosted, crate::runner::Binding) {
    let rig = rig_with_commit("012345678".into()).await;
    let plugin =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-limits-auth-pi.mjs");
    std::fs::copy(
        plugin,
        rig.home
            .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js"),
    )
    .unwrap();
    let mut models = probe_models(rig.mock.1);
    models["providers"]["claude"] = json!({
        "baseUrl": format!("http://127.0.0.1:{}", rig.mock.1), "api": "anthropic-messages",
        "apiKey": "probe-key", "models": [{"id": "claude-opus-5-5", "name": "Opus 5.5",
            "contextWindow": 32768, "maxTokens": 1024, "input": ["text"], "reasoning": false}],
    });
    let (hosted, owner) = start_sessions_with_models(&rig, models);
    (rig, hosted, owner)
}

fn send(prompt: &str, limits: Value) -> Value {
    let mut request = json!({"send_id": "capped", "prompt": prompt,
        "model": {"provider": "claude", "model": "claude-opus-5-5"},
        "plan": open_tests::head_plan(false, false, false)});
    request
        .as_object_mut()
        .unwrap()
        .extend(limits.as_object().unwrap().clone());
    request
}

fn answer_tool(rig: &Rig) {
    open_tests::provider(&rig.f)
        .tool_replies
        .lock()
        .unwrap()
        .insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type":"text", "text":"ran the plan tool"}]}),
        );
}

fn sample(name: &str, body: &Value) {
    if std::env::var_os("THALAMUS_PRINT_PI_RUN_LIMIT_SAMPLES").is_some() {
        println!("PI_RUN_LIMIT_SAMPLE {name} {body}");
    }
}

fn assert_no_tool_dispatch(rig: &Rig) {
    let provider = open_tests::provider(&rig.f);
    let requests = provider.requests.lock().unwrap();
    assert!(
        requests
            .iter()
            .all(|(_, request)| request["name"] != "bash"),
        "{requests:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, Pi 1.10.0 in PI_BIN, Node and python3"]
async fn real_pi_tool_repetition_guidance_reaches_the_model() {
    let (rig, hosted, owner) = limits_rig().await;
    open_tests::provider(&rig.f)
        .tool_replies
        .lock()
        .unwrap()
        .insert(
            ("aft".into(), "bash".into()),
            json!({"output":"Pi repeated result"}),
        );
    let runner = open_tests::runner(&rig.f);
    let request = send("REPETITION_GUIDANCE_PROBE", json!({}));
    let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
    let status = ended(&runner, &owner, &run, 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = open_tests::captures(rig.mock.1);
    let results = requests
        .iter()
        .rev()
        .map(|request| {
            request["body"]["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .flat_map(|m| m["content"].as_array().into_iter().flatten())
                .filter(|b| b["type"] == "tool_result")
                .collect::<Vec<_>>()
        })
        .find(|results| {
            results
                .iter()
                .any(|b| b["tool_use_id"] == "toolu_repetition_3")
        })
        .unwrap_or_else(|| panic!("no request carried the third result: {requests:?}"));
    for i in 1..=3 {
        let id = format!("toolu_repetition_{i}");
        let result = results.iter().find(|b| b["tool_use_id"] == id).unwrap();
        let content = result["content"].to_string();
        assert!(content.contains("Pi repeated result"), "{result}");
        assert_eq!(
            content.contains("Tool repetition guidance: You called `bash`"),
            i == 3,
            "{result}"
        );
        if i == 3 {
            println!("PI_REPETITION_REQUEST {result}");
        }
    }
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_run_limits_stop_before_dispatch() {
    let recording = retry_observation::start().await;
    let (rig, hosted, owner) = limits_rig().await;
    let baseline = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    answer_tool(&rig);
    let request = send("LIMIT_TOOL_TURN", json!({"stop_when": {"max_steps": 1}}));
    let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
    let status = ended(&runner, &owner, &run, 30).await;
    let result = open_tests::call_as(&runner, &owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    for reply in [&status, &result] {
        assert_eq!(reply["state"], "max_steps", "{reply}");
        assert_eq!(reply["finish"], "tool_calls", "{reply}");
        assert!(reply["error"].is_null(), "{reply}");
    }
    let calls = open_tests::call_as(
        &runner,
        &owner,
        "run.tool_calls",
        json!({"run_id":run,"limit":10}),
    )
    .await
    .unwrap();
    let listed = calls["calls"].as_array().unwrap();
    assert_eq!(listed.len(), 2, "{calls}");
    for call in listed {
        assert_eq!(call["outcome"], "not_executed", "{call}");
        assert!(call["result_ordinal"].is_u64(), "no stored refusal: {call}");
        assert!(call["dispatched_to"].is_null(), "{call}");
    }
    let session = runner.session(&reference).unwrap().unwrap();
    let native = &session.host.as_ref().unwrap().native_id.0;
    let rows = recording.rows(native);
    for path in [PI_SURFACE, PI_STEP] {
        let first = rows.iter().find(|row| row["path"] == path).unwrap();
        assert_eq!(
            first["reply"]["limits"],
            json!({"max_output_tokens":null,"final_step":true})
        );
    }
    assert!(
        rows.iter()
            .any(|row| row["path"] == PI_STEP && row["reply"]["refused"] == MAX_STEPS_REACHED),
        "{rows:?}"
    );
    assert_eq!(open_tests::captures(rig.mock.1).len() - baseline, 1);
    assert_no_tool_dispatch(&rig);
    assert!(journal_rows(&session)
        .iter()
        .any(|row| row["message"]["stopReason"] == "aborted"));
    sample("run-result-max-steps", &result);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_run_limits_cap_every_anthropic_request() {
    let recording = retry_observation::start().await;
    let (rig, hosted, owner) = limits_rig().await;
    let baseline = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    answer_tool(&rig);
    let request = send(
        "LIMIT_TOOL_TURN",
        json!({"generation": {"max_output_tokens": 19}}),
    );
    let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
    assert_eq!(ended(&runner, &owner, &run, 30).await["state"], "completed");
    let requests = open_tests::captures(rig.mock.1).split_off(baseline);
    assert_eq!(requests.len(), 2, "{requests:?}");
    for request in requests {
        assert_eq!(
            request["path"].as_str().unwrap().split('?').next(),
            Some("/v1/messages")
        );
        assert_eq!(request["body"]["max_tokens"], 19, "{request}");
    }
    let session = runner.session(&reference).unwrap().unwrap();
    let native = &session.host.as_ref().unwrap().native_id.0;
    let rows = recording.rows(native);
    let passed = |path: &str| {
        rows.iter()
            .filter(move |row| row["path"] == path)
            .map(|row| &row["reply"])
            .collect::<Vec<_>>()
    };
    let surfaces = passed(PI_SURFACE);
    let steps = passed(PI_STEP);
    assert_eq!(surfaces.len(), 1, "{rows:?}");
    assert_eq!(
        steps.len(),
        2,
        "must ask on the second request too: {rows:?}"
    );
    for answer in surfaces.iter().chain(&steps) {
        assert_eq!(
            answer["limits"],
            json!({"max_output_tokens":19, "final_step":false})
        );
    }
    assert!(steps
        .iter()
        .all(|answer| answer["asks"]["every_step"] == true));
    sample("pi-surface", surfaces[0]);
    sample("pi-step", steps[1]);
    let describe = open_tests::call_as(&runner, &owner, "role.describe", json!({}))
        .await
        .unwrap();
    let groups = describe["capabilities"].as_array().unwrap();
    for name in ["max_steps", "max_output_tokens"] {
        assert!(
            groups.contains(&json!(name)),
            "this test needs --features test-support: {describe}"
        );
    }
    sample("role-describe", &describe);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_run_limits_allow_a_final_submit_and_skip_both_siblings() {
    let rig = structured_rig().await;
    let (hosted, owner) = start_sessions(&rig);
    let baseline = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    answer_tool(&rig);
    let request = json!({"send_id":"capped-submit", "prompt":"limited siblings",
        "model":{"provider":"probe","model":"probe"},
        "plan":open_tests::head_plan(false, false, false),
        "structured_output":structured("submit_tool"), "stop_when":{"max_steps":1}});
    let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
    let status = ended(&runner, &owner, &run, 30).await;
    let result = open_tests::call_as(&runner, &owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(result["state"], "completed", "{result}");
    let output = &result["structured_output"];
    assert_eq!(output["value"], json!({"answer":"accepted"}));
    let skipped = output["skipped_siblings"].as_array().unwrap();
    assert_eq!(skipped.len(), 2, "{output}");
    for (call, expected) in skipped.iter().zip(["first", "third"]) {
        assert_eq!(call["tool_call_id"], expected, "{call}");
    }
    let session = runner.session(&reference).unwrap().unwrap();
    let journal = journal_rows(&session);
    for id in ["first", "third"] {
        assert!(
            journal.iter().any(|row| {
                let message = &row["message"];
                message["toolCallId"] == id
                    && message["isError"] == true
                    && message["content"] == json!([{"type":"text","text":"skipped_after_submit"}])
            }),
            "Pi did not record a skipped result for {id}: {journal:?}"
        );
    }
    assert_eq!(open_tests::captures(rig.mock.1).len() - baseline, 1);
    assert_no_tool_dispatch(&rig);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_run_limits_end_a_cut_answer_without_continuing() {
    let (rig, hosted, owner) = limits_rig().await;
    let baseline = open_tests::captures(rig.mock.1).len();
    let runner = open_tests::runner(&rig.f);
    let reference = owner.session_ref().unwrap();
    let request = send(
        "LIMIT_CUT_TURN",
        json!({"generation": {"max_output_tokens": 3}}),
    );
    let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
    let status = ended(&runner, &owner, &run, 30).await;
    let result = open_tests::call_as(&runner, &owner, "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    // Like OpenCode 2's output-limit guard, keep the cut reply without continuing it.
    for reply in [&status, &result] {
        assert_eq!(reply["state"], "completed", "{reply}");
        assert_eq!(reply["finish"], "length", "{reply}");
        assert!(reply["error"].is_null(), "{reply}");
    }
    assert_eq!(open_tests::captures(rig.mock.1).len() - baseline, 1);
    let session = runner.session(&reference).unwrap().unwrap();
    let native = &session.host.as_ref().unwrap().native_id.0;
    let continuation =
        open_tests::on_demand_request(&rig.f, &reference, native, PI_STEP, json!({}))
            .await
            .unwrap();
    assert_eq!(
        continuation["refused"], OUTPUT_LIMIT_REACHED,
        "{continuation}"
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_cut_call_continues_and_three_cut_steps_end_run() {
    for cuts in [1, 3] {
        let (rig, hosted, owner) = limits_rig().await;
        answer_tool(&rig);
        let baseline = open_tests::captures(rig.mock.1).len();
        let runner = open_tests::runner(&rig.f);
        let request = send(
            &format!("OUTPUT_LIMIT_CALLS:{cuts}"),
            if cuts == 1 {
                json!({"generation":{"max_output_tokens":19}})
            } else {
                json!({})
            },
        );
        let run = open_tests::went_out(&runner, &owner, &request).await["run_id"].clone();
        let status = ended(&runner, &owner, &run, 30).await;
        if cuts == 1 {
            assert_eq!(status["state"], "completed", "{status}");
            assert_eq!(status["finish"], "stop", "{status}");
        } else {
            assert_eq!(status["state"], "error", "{status}");
            assert_eq!(status["error"]["provider_code"], "output_limit", "{status}");
            assert_eq!(status["error"]["class"], "permanent", "{status}");
        }
        let captures = open_tests::captures(rig.mock.1);
        assert_eq!(
            captures.len() - baseline,
            if cuts == 1 { 2 } else { 3 },
            "{captures:?}"
        );
        assert_no_tool_dispatch(&rig);
        let page = open_tests::call_as(&runner, &owner, "run.tool_calls", json!({"run_id":run}))
            .await
            .unwrap();
        let calls = page["calls"].as_array().unwrap();
        assert_eq!(calls.len(), cuts, "{page}");
        for (i, call) in calls.iter().enumerate() {
            assert_eq!(call["outcome"], "not_executed", "{call}");
            assert!(call.get("dispatched_to").is_none(), "{call}");
            assert_eq!(
                call["reason"].as_str(),
                (cuts == 1 || i < 2).then_some("arguments_incomplete"),
                "{call}"
            );
        }
        let reference = owner.session_ref().unwrap();
        let store = open_tests::sqlite(&rig.f);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let finishes = loop {
            let events = store.with_read(|db| {
                db.prepare("SELECT event FROM harness_runner_subscribe_event WHERE session_ref=?1 ORDER BY wal_seq,sub_index")?
                    .query_map([&reference], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
            }).unwrap();
            let finishes: Vec<_> = events
                .into_iter()
                .filter_map(|event| {
                    let event = serde_json::from_str::<Value>(&event).unwrap();
                    (event["event"]["type"] == "tool_finished").then(|| event["event"].clone())
                })
                .collect();
            if finishes.len() >= cuts || tokio::time::Instant::now() >= deadline {
                break finishes;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert_eq!(finishes.len(), cuts, "{finishes:?}");
        for (index, event) in finishes.iter().enumerate() {
            assert_eq!(event["outcome"], "denied", "{finishes:?}");
            assert_eq!(
                event["reason"].as_str(),
                (cuts == 1 || index < 2).then_some("arguments_incomplete"),
                "{finishes:?}"
            );
        }
        hosted.shutdown().await;
    }
}
