use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "private paired provider capture"]
async fn program_only_probe_oc() {
    let rig = Rig::start("private-tool-probe").await;
    let mut outputs = Vec::new();
    for (i, (case, payload)) in crate::program_probe::samples().into_iter().enumerate() {
        let binding = rig.binding(&format!("ses_legacy_test_{i}"));
        let mut plan = plan(&["aft", "prefrontal-core"]);
        rig.provider.no_argument_probes(&mut plan, "aft");
        rig.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(("aft".into(), "probe_no_properties".into()), payload);
        let start = rig.captures().len();
        let status=rig.turn(&binding,json!({"prompt":"NO_PROPERTIES_PROBE paired","send_id":"example","plan":plan,"model":model()})).await;
        assert_eq!(status["state"], "completed", "{case}");
        let rows: Vec<_> = rig
            .captures()
            .iter()
            .skip(start)
            .flat_map(|r| model_tool_results(r, false))
            .collect();
        assert_eq!(rows.len(), 1, "{case}");
        outputs.push((case, crate::program_probe::projection(rows[0].clone())));
    }
    rig.running.shutdown().await;
    crate::program_probe::check("OpenCode", outputs);
}
use crate::runner::test_fakes::{
    answer_plan_result_probe, assert_no_argument_chat_tools, model_tool_result_bytes,
    model_tool_results, plan_tool_size_cases, record_tool_result_sample, record_tool_routes_sample,
    PROBE_RESULT_TEXT, ROUTED_TEST_PROVIDER,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.0 or 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_delivered_tool_result_errors() {
    let rig = Rig::start_claude("real-opencode2-result-errors").await;
    for (wire, selection, anthropic) in [
        ("chat", model(), false),
        (
            "messages",
            json!({"provider":"claude","model":"claude-sonnet-4-5"}),
            true,
        ),
    ] {
        let binding = rig.binding(&format!("ses_result_errors_{wire}"));
        let mut plan = plan(&["aft", "prefrontal-core"]);
        rig.provider.no_argument_probes(&mut plan, "aft");
        if anthropic {
            rig.provider.result_formats.lock().unwrap().insert(
                ("aft".into(), "probe_no_properties".into()),
                "tool-result/v1".into(),
            );
        }
        let mut before = None;
        for failed in [false, true] {
            answer_plan_result_probe(&rig.provider, failed, failed && !anthropic);
            let prompt = format!("RESULT_STATUS_PROBE {wire}-{failed}");
            let mut send =
                json!({"prompt":prompt,"send_id":format!("result-{failed}"),"model":selection});
            if !failed {
                send["plan"] = plan.clone();
            }
            let run = rig.start_run_within(&binding, send, 30).await;
            let status = settle(&rig.runner, &binding, &run, 120).await;
            assert_eq!(status["state"], "completed", "{status}");
            let requests = rig.captures();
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
            if failed {
                let expected = format!(
                    r#"{{"error":{{"type":"unknown","message":{}}},"content":[]}}"#,
                    serde_json::to_string(PROBE_RESULT_TEXT).unwrap(),
                );
                assert_eq!(result["content"], expected, "{result}");
            } else {
                assert_eq!(result["content"], PROBE_RESULT_TEXT, "{result}");
            }
            let calls = rig
                .call(&binding, "run.tool_calls", json!({"run_id":run}))
                .await;
            assert_eq!(
                calls["calls"][0]["outcome"],
                if failed { "failed" } else { "succeeded" },
                "{calls}"
            );
            let mut subscription = rig
                .runner
                .subscribe(&binding, &json!({"from":"start"}))
                .await
                .unwrap();
            let frame = rig
                .runner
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
            let read = rig
                .call(
                    &binding,
                    "session.read",
                    json!({"from_ordinal":1,"include_display_facts":true}),
                )
                .await;
            let display = rig
                .call(&binding, "session.history", json!({"form":"display"}))
                .await;
            record_tool_result_sample(
                &format!("opencode2-{wire}-{failed}.json"),
                &json!({
                    "model_tool_result":result,"session_read":read,"display_rows":display,"run_tool_calls":calls,"tool_finished":frame,
                }),
            );
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.0 or 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_tool_output_obeys_the_lane_limit() {
    let rig = Rig::start("real-opencode2-result-limit").await;
    let first = "x".repeat(32_768);
    let second = "y".repeat(32_768);
    let multipart = format!("{first}\n{second}");
    let legacy = plan_tool_size_cases();
    let multipart_index = legacy.len();
    for (i, text) in legacy.into_iter().chain([multipart]).enumerate() {
        let binding = rig.binding(&format!("ses_result_limit_{i}"));
        let mut plan = plan(&["aft", "prefrontal-core"]);
        rig.provider.no_argument_probes(&mut plan, "aft");
        let key = ("aft".into(), "probe_no_properties".into());
        let reply = if i == multipart_index {
            // Thalamus counts both text blocks, but not the newline OpenCode inserts.
            rig.provider
                .result_formats
                .lock()
                .unwrap()
                .insert(key.clone(), "tool-result/v1".into());
            json!({"content":[{"type":"text","text":first},{"type":"text","text":second}]})
        } else {
            json!({"content":[{"type":"text","text":text}]})
        };
        rig.provider.tool_replies.lock().unwrap().insert(key, reply);
        let prompt = format!("NO_PROPERTIES_PROBE case-{i}");
        let status = rig
            .turn(
                &binding,
                json!({"prompt":prompt,"send_id":"limit","plan":plan,"model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = rig.captures();
        let output = requests
            .iter()
            .find_map(|request| {
                let messages = request["body"]["messages"].as_array()?;
                if !messages.iter().any(|message| {
                    message["role"] == "user" && message["content"].to_string().contains(&prompt)
                }) {
                    return None;
                }
                messages.iter().find(|message| message["role"] == "tool")?["content"].as_str()
            })
            .expect("a model request containing the tool response");
        assert!(
            !output.contains("full output saved"),
            "case {i} was truncated"
        );
        if i == 4 {
            assert!(output.contains("tool_result_too_large"), "{output}");
        } else {
            assert!(
                output == text,
                "case {i} changed: expected {} bytes, got {}",
                text.len(),
                output.len()
            );
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_tool_output_alias_obeys_the_lane_limit() {
    let rig = Rig::start("real-opencode2-output-alias-limit").await;
    let mut plan = plan(&["aft", "prefrontal-core"]);
    rig.provider.no_argument_probes(&mut plan, "aft");
    let key = ("aft".into(), "probe_no_properties".into());
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(key.clone(), "tool-result/v1".into());

    let fits = "é".repeat(32_768);
    for (case, text) in [("fits", fits.clone()), ("oversized", format!("{fits}!"))] {
        let binding = rig.binding(&format!("ses_output_alias_{case}"));
        rig.provider.tool_replies.lock().unwrap().insert(
            key.clone(),
            json!({"content":[{"type":"text","text":"not shown"}],"output":text}),
        );
        let prompt = format!("NO_PROPERTIES_PROBE output-alias-{case}");
        let status = rig
            .turn(
                &binding,
                json!({"prompt":prompt,"send_id":"output-alias","plan":plan,"model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = rig.captures();
        let results = requests
            .iter()
            .rev()
            .filter(|request| request["body"]["messages"].to_string().contains(&prompt))
            .map(|request| model_tool_results(request, false))
            .find(|results| results.len() == 1)
            .expect("a model request containing the tool response");
        let received = results[0]["content"].as_str().expect("tool result text");
        if case == "oversized" {
            assert!(received.contains("tool_result_too_large"));
            assert!(!received.contains("ééé"), "oversized output leaked");
        } else {
            assert!(
                received == text,
                "the output changed ({} bytes)",
                received.len()
            );
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_offers_and_runs_a_tool_without_properties() {
    let rig = Rig::start("real-opencode2-no-properties").await;
    let binding = rig.binding("ses_noproperties01");
    let mut plan = plan(&["aft", "prefrontal-core"]);
    rig.provider.no_argument_probes(&mut plan, "aft");
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({
                    "prompt":"NO_PROPERTIES_PROBE", "send_id":"no-properties", "model":model(),
            "plan":plan,
                }),
        )
        .await;
    let run_id = &started["run_id"];
    assert!(run_id.is_string(), "{started}");
    let status = settle(&rig.runner, &binding, run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    assert_no_argument_chat_tools(&requests[0]["body"]);
    assert!(
        requests.iter().any(|request| {
            request["body"]["messages"]
                .to_string()
                .contains("NO_ARGUMENT_TOOL_RAN")
        }),
        "{requests:?}"
    );
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "probe_no_properties", "{calls}");
    assert_eq!(calls["calls"][0]["args"], json!({}), "{calls}");
    assert_eq!(calls["calls"][0]["outcome"], "succeeded", "{calls}");
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_routes_reach_the_model_and_readers() {
    let rig = Rig::start("real-opencode2-tool-routes").await;
    let binding = rig.binding("ses_routedtool01");
    let mut plan = plan(&["aft", "prefrontal-core"]);
    rig.provider
        .routed_tool(&mut plan, "aft", "bash", &["shell.exec/v1"]);
    let started = rig
        .call(
            &binding,
            "session.send",
            json!({
                "prompt":"ROUTED_TOOL_TURN", "send_id":"routed", "model":model(), "plan":plan
            }),
        )
        .await;
    let run_id = started["run_id"].clone();
    assert!(run_id.is_string(), "{started}");
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let arguments = json!({"command":"printf PROBE_TOOL","description":"Print a probe marker"});
    rig.provider
        .assert_routed_tool_call("bash", arguments.clone());
    let requests = rig.captures();
    assert!(
        requests.iter().any(
            |request| request["body"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| {
                    tool["function"]["name"] == "bash"
                        && tool["function"]["parameters"]["properties"]["machine"]
                            == json!({"type":"string","description":"Computer to run on"})
                })
        ),
        "{requests:?}"
    );
    assert!(requests.iter().any(|request| request["body"]["messages"]
        .to_string()
        .contains("Ran on workstation.")));
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    let call = &calls["calls"][0];
    assert_eq!(call["args"], arguments, "{calls}");
    let route = json!({"argument":"machine","value":"workstation"});
    assert_eq!(call["tool_route"], route, "{calls}");
    assert_eq!(call["dispatched_to"], ROUTED_TEST_PROVIDER, "{calls}");
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal":call["ordinal"],"limit":1,"include_display_facts":true}),
        )
        .await;
    assert_eq!(
        read["messages"][0]["tool_calls"][0]["tool_route"], route,
        "{read}"
    );
    let describe = rig.call(&binding, "role.describe", json!({})).await;
    record_tool_routes_sample("role-describe-opencode2.json", &describe);
    record_tool_routes_sample("run-tool-calls.json", &calls);
    assert_unrouted_read_bytes(&rig, &arguments).await;
    rig.running.shutdown().await;
}

async fn assert_unrouted_read_bytes(rig: &Rig, arguments: &Value) {
    let binding = rig.binding("ses_unroutedtool01");
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"LOCAL_REPLY"}]}),
    );
    let sent = rig.call(&binding, "session.send", json!({
        "prompt":"TOOL_TURN", "send_id":"unrouted", "model":model(), "plan":plan(&["aft","prefrontal-core"])
    })).await;
    let run_id = &sent["run_id"];
    let status = settle(&rig.runner, &binding, run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    let call = &calls["calls"][0];
    assert!(call["call_key"]
        .as_str()
        .is_some_and(|key| key.ends_with("/call_probe")));
    assert!(call["result_bytes"].as_u64().is_some_and(|n| n > 0));
    let expected = json!({"run_id":run_id,"calls":[{
        "args":arguments,"call_key":call["call_key"],"dispatched_to":"aft","name":"bash",
        "ordinal":call["ordinal"],"outcome":"succeeded","position":0,"result_bytes":call["result_bytes"],
        "result_ordinal":call["ordinal"],"tool_call_id":"call_probe"
    }]});
    assert_eq!(calls.to_string(), expected.to_string());
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({
                "from_ordinal":call["ordinal"],"limit":1,"include_display_facts":true
            }),
        )
        .await;
    let expected = json!([{"call_key":call["call_key"],"dispatched_to":"aft","indeterminate":false,"tool_call_id":"call_probe"}]);
    assert_eq!(
        read["messages"][0]["tool_calls"].to_string(),
        expected.to_string()
    );
}

/// The early finish tells apps the size of the text OpenCode will store. Hold a second
/// call so the first call's finish is observed before its assistant message can be stored,
/// then compare that size with the successful content or error message in `session.read`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 or 2.6.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_finished_output_bytes_match_session_read() {
    use std::time::Duration;

    let rig = Rig::start("real-opencode2-tool-output-bytes").await;
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    let long = "x".repeat(61_201);
    let cases = [
        (
            "success",
            json!({"content":[{"type":"text","text":"OK 🪄"}]}),
            "ok",
            "OK 🪄".len(),
        ),
        (
            "failure",
            json!({"content":[{"type":"text","text":"FAILED 🪄"}],"isError":true,"errorCode":"probe_failed"}),
            "error",
            "FAILED 🪄".len(),
        ),
        (
            "long-failure",
            json!({"content":[{"type":"text","text":long.clone()}],"isError":true,"errorCode":"probe_failed"}),
            "error",
            if crate::native_tools::EXPECT_RESULT_CUT {
                51_273
            } else {
                long.len()
            },
        ),
    ];
    for (name, reply, outcome, expected_bytes) in cases {
        let binding = rig.binding(&format!("ses_output_bytes_{}", name.replace('-', "_")));
        rig.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), reply);
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        rig.provider
            .tool_gates_by_call
            .lock()
            .unwrap()
            .insert("call_two_1".into(), gate.clone());
        let mut live = rig
            .runner
            .subscribe(&binding, &json!({"from":"live"}))
            .await
            .unwrap();
        let run = started(
            &rig,
            &binding,
            json!({"prompt":"TWO_TOOLS, then answer.","send_id":format!("bytes-{name}"),
                "model":model(),"plan":plan(&["aft","prefrontal-core"])}),
        )
        .await;
        wait_until("the held call did not reach its provider", || {
            rig.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| body["tool_call_id"] == "call_two_1")
        })
        .await;

        let mut events = Vec::new();
        let early = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                typed_events(&rig.runner, &mut live, &mut events);
                if let Some(event) = events.iter().find(|event| {
                    event["type"] == "tool_finished" && event["tool_call_id"] == "call_two_0"
                }) {
                    break event.clone();
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name}: no early tool finish: {events:?}"));
        assert_eq!(early["outcome"], outcome, "{name}: {early}");
        assert_eq!(early["output_bytes"], expected_bytes, "{name}: {early}");
        let mid = early["mid"].as_str().unwrap();
        assert!(
            !rig.runner
                .message_stored(&binding.session_ref().unwrap(), mid)
                .unwrap(),
            "{name}: the finish was not early"
        );

        gate.add_permits(1);
        let status = settle(&rig.runner, &binding, &run, 30).await;
        assert_eq!(status["state"], "completed", "{name}: {status}");
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal":1,"limit":50}),
            )
            .await;
        let entry = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap_or_else(|| panic!("{name}: no stored assistant message: {read}"));
        let stored = entry["message"]["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == "tool" && part["id"] == "call_two_0")
            .unwrap_or_else(|| panic!("{name}: no stored fast call: {entry}"));
        let state = &stored["state"];
        let stored_bytes = if outcome == "error" {
            let error = &state["error"];
            let text = error["message"]
                .as_str()
                .or_else(|| error.as_str())
                .unwrap();
            if name == "long-failure" {
                let expected = if crate::native_tools::EXPECT_RESULT_CUT {
                    format!(
                        "{}\n\n[The runner cut this result: 0 more lines (10001 bytes) were left out.]",
                        "x".repeat(51_200)
                    )
                } else {
                    long.clone()
                };
                assert_eq!(text, expected, "{name}: the saved error changed");
            } else {
                assert_eq!(text, "FAILED 🪄", "{name}: the saved error changed");
            }
            text.len()
        } else {
            assert_eq!(
                state["content"],
                json!([{"type":"text","text":"OK 🪄"}]),
                "{name}: the saved result changed"
            );
            state["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .map(str::len)
                .sum()
        };
        assert_eq!(stored_bytes, expected_bytes, "{name}: {stored}");
        assert_eq!(early["output_bytes"], stored_bytes, "{name}: {early}");
    }
    rig.provider.tool_gates_by_call.lock().unwrap().clear();
    rig.running.shutdown().await;
}

/// Records OpenCode 2's cases of the reader sample sets `thalamus-read-cut-v2` and
/// `thalamus-display-cut-v2` (`record_cut_pages`), with the runner's cut off and on: the
/// session calls `probe_no_properties`, whose reply is one of the cut cases
/// (`cut_case_reply`), then the module restarts and the session takes one more turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model; records the cut sample sets"]
async fn real_opencode2_records_the_cut_sample_sets() {
    use crate::runner::test_fakes::{cut_case_reply, record_cut_pages};
    for cut in [false, true] {
        for case in ["bytes", "error", "lines"] {
            let state = if cut { "on" } else { "off" };
            let mut rig = Rig::start(&format!("real-opencode2-cut-{state}-{case}")).await;
            let binding = rig.binding(&format!("ses_cut_{state}_{case}"));
            let mut plan = plan(&["aft", "prefrontal-core"]);
            rig.provider.no_argument_probes(&mut plan, "aft");
            let key = ("aft".to_owned(), "probe_no_properties".to_owned());
            rig.provider
                .result_formats
                .lock()
                .unwrap()
                .insert(key.clone(), "tool-result/v1".into());
            rig.provider
                .tool_replies
                .lock()
                .unwrap()
                .insert(key, cut_case_reply(case));
            for stage in ["first", "restart"] {
                if stage == "restart" {
                    rig.restart().await;
                }
                if cut {
                    rig.runner.enable_tool_result_cut_for_test();
                }
                let send = if stage == "first" {
                    json!({"prompt": format!("NO_PROPERTIES_PROBE {case}"), "send_id": stage,
                        "plan": plan, "model": model()})
                } else {
                    json!({"prompt": "Reply with done.", "send_id": stage, "model": model()})
                };
                let status = rig.turn(&binding, send).await;
                assert_eq!(status["state"], "completed", "{case} {stage}: {status}");
                record_cut_pages(
                    &rig.runner,
                    &binding,
                    &format!("opencode2-{case}-{stage}"),
                    cut,
                )
                .await;
            }
            rig.running.shutdown().await;
        }
    }
}
