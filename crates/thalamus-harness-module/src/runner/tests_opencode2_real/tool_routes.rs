use super::*;
use crate::runner::test_fakes::{
    answer_plan_result_probe, assert_no_argument_chat_tools, long_answers, model_tool_result_bytes,
    model_tool_results, plan_tool_size_cases, record_tool_result_sample, record_tool_routes_sample,
    PROBE_RESULT_TEXT, ROUTED_TEST_PROVIDER,
};

/// A provider's program-only data must not change, or appear in, any request to the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_program_only_data_never_reaches_the_model() {
    let rig = Rig::start("real-opencode2-program-only-data").await;
    let mut seen = crate::program_only_data::Seen::default();
    for (i, case) in crate::program_only_data::cases().into_iter().enumerate() {
        let binding = rig.binding(&format!("ses_program_only_{i}"));
        let mut plan = plan(&["aft", "prefrontal-core"]);
        rig.provider.no_argument_probes(&mut plan, "aft");
        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "probe_no_properties".into()),
            case.reply.clone(),
        );
        let start = rig.captures().len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt":"NO_PROPERTIES_PROBE program data","send_id":"program-data",
                    "plan":plan,"model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{}: {status}", case.name);
        let requests = rig.captures().split_off(start);
        let results: Vec<_> = requests
            .iter()
            .flat_map(|request| model_tool_results(request, false))
            .collect();
        let [result] = results.as_slice() else {
            panic!("{}: expected one tool result: {results:?}", case.name);
        };
        seen.check(&case, &requests, result);
    }
    rig.running.shutdown().await;
}

/// OpenCode keeps a tool under a name of letters, digits, `_` and `-` only. A plan's tool with
/// another character in its name still reaches the model under its own name and runs, beside
/// one whose name differs only there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.6.7 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_runs_a_tool_with_a_dot_in_its_name() {
    let rig = Rig::start("real-opencode2-dotted-tool").await;
    let binding = rig.binding("ses_dotted_tool");
    let mut plan = plan(&["aft", "prefrontal-core"]);
    rig.provider.probe_tools(
        &mut plan,
        "aft",
        &["probe.search_code", "probe_search_code"],
    );
    rig.provider.tool_replies.lock().unwrap().extend([
        (
            ("aft".to_owned(), "probe.search_code".to_owned()),
            json!({"content":[{"type":"text","text":"THE_DOTTED_TOOL_RAN"}]}),
        ),
        (
            ("aft".to_owned(), "probe_search_code".to_owned()),
            json!({"content":[{"type":"text","text":"THE_OTHER_TOOL_RAN"}]}),
        ),
    ]);
    let run_id = rig
        .start_run_within(
            &binding,
            json!({"prompt":"DOTTED_TOOL_PROBE","send_id":"dotted","plan":plan,"model":model()}),
            120,
        )
        .await;
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    let offered: Vec<_> = requests[0]["body"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .filter(|name| name.starts_with("probe"))
        .collect();
    assert_eq!(offered, ["probe.search_code", "probe_search_code"]);
    let results = model_tool_results(requests.last().unwrap(), false);
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["content"], "THE_DOTTED_TOOL_RAN");
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    assert_eq!(calls["calls"][0]["name"], "probe.search_code", "{calls}");
    rig.running.shutdown().await;
}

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
    check_output_limit(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_negotiated_tool_output_obeys_the_lane_limit() {
    check_output_limit(true).await;
}

/// The model reads the same text whether the tool answers in `tool-result/v1` or not.
async fn check_output_limit(negotiated: bool) {
    let rig = Rig::start(&format!("real-opencode2-result-limit-{negotiated}")).await;
    let key = ("aft".to_owned(), "probe_no_properties".to_owned());
    if negotiated {
        rig.provider
            .result_formats
            .lock()
            .unwrap()
            .insert(key.clone(), "tool-result/v1".into());
    }
    let mut cases: Vec<(Value, String)> = plan_tool_size_cases()
        .into_iter()
        .map(|case| {
            let shown = case.shown("\n");
            (json!({"content":[{"type":"text","text":case.text}]}), shown)
        })
        .collect();
    // Both text blocks count, but not the newline OpenCode puts between them.
    let (first, second) = ("x".repeat(32_768), "y".repeat(32_768));
    cases.push((
        json!({"content":[{"type":"text","text":first},{"type":"text","text":second}]}),
        format!(
            "{first}\n{}\n\n[The runner cut this result: 0 more lines (14336 bytes) were left out.]",
            &second[..18_432]
        ),
    ));
    for (i, (reply, expected)) in cases.into_iter().enumerate() {
        let binding = rig.binding(&format!("ses_result_limit_{i}"));
        let mut plan = plan(&["aft", "prefrontal-core"]);
        rig.provider.no_argument_probes(&mut plan, "aft");
        rig.provider
            .tool_replies
            .lock()
            .unwrap()
            .insert(key.clone(), reply);
        let start = rig.captures().len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt":format!("NO_PROPERTIES_PROBE case-{i}"),"send_id":"limit",
                    "plan":plan,"model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = rig.captures().split_off(start);
        let results: Vec<_> = requests
            .iter()
            .flat_map(|request| model_tool_results(request, false))
            .collect();
        let [result] = results.as_slice() else {
            panic!("case {i}: expected one tool result, got {}", results.len());
        };
        let output = result["content"].as_str().expect("tool result text");
        assert!(
            output == expected,
            "case {i}: expected {} bytes, got {}, tail {:?}",
            expected.len(),
            output.len(),
            output.get(output.len().saturating_sub(100)..)
        );
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_plan_tool_output_alias_obeys_the_lane_limit() {
    let rig = Rig::start("real-opencode2-output-alias-limit").await;
    let mut plan = plan(&["aft", "prefrontal-core"]);
    rig.provider.no_argument_probes(&mut plan, "aft");
    let key = ("aft".to_owned(), "probe_no_properties".to_owned());
    let fits = "é".repeat(25_600);
    let over = format!("{fits}!");
    let note = "[The runner cut this result: 0 more lines (1 byte) were left out.]";
    // An older provider's `output` string comes before `content`. In `tool-result/v1` it
    // is an unknown member, so only `content` counts.
    for (case, negotiated, output, expected) in [
        ("fits", false, &fits, fits.clone()),
        ("oversized", false, &over, format!("{fits}\n\n{note}")),
        ("negotiated", true, &over, "the content".to_owned()),
    ] {
        if negotiated {
            rig.provider
                .result_formats
                .lock()
                .unwrap()
                .insert(key.clone(), "tool-result/v1".into());
        }
        let binding = rig.binding(&format!("ses_output_alias_{case}"));
        rig.provider.tool_replies.lock().unwrap().insert(
            key.clone(),
            json!({"content":[{"type":"text","text":"the content"}],"output":output}),
        );
        let start = rig.captures().len();
        let status = rig
            .turn(
                &binding,
                json!({"prompt":format!("NO_PROPERTIES_PROBE output-alias-{case}"),
                    "send_id":"output-alias","plan":plan,"model":model()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        let requests = rig.captures().split_off(start);
        let results: Vec<_> = requests
            .iter()
            .flat_map(|request| model_tool_results(request, false))
            .collect();
        let [result] = results.as_slice() else {
            panic!("{case}: expected one tool result, got {}", results.len());
        };
        let received = result["content"].as_str().expect("tool result text");
        assert!(
            received == expected,
            "{case}: the output changed ({} bytes)",
            received.len()
        );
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
            51_273,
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
                let expected = format!(
                    "{}\n\n[The runner cut this result: 0 more lines (10001 bytes) were left out.]",
                    "x".repeat(51_200)
                );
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

/// A long result is cut once: the text the host saved and the text in each later model
/// request are the same, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_saves_the_cut_result_it_sends_and_keeps_it_after_a_restart() {
    let mut rig = Rig::start("real-opencode2-saved-cut").await;
    let mut before = Vec::new();
    for stage in ["first", "restart"] {
        if stage == "restart" {
            rig.restart().await;
        }
        for (i, answer) in long_answers().into_iter().enumerate() {
            let name = answer.name;
            let binding = rig.binding(&format!("ses_saved_cut_{name}"));
            let mut send = json!({"prompt":"Reply with done.","send_id":stage,"model":model()});
            if stage == "first" {
                let mut plan = plan(&["aft", "prefrontal-core"]);
                rig.provider.no_argument_probes(&mut plan, "aft");
                answer.script(&rig.provider, ("aft".into(), "probe_no_properties".into()));
                send["prompt"] = json!(format!("NO_PROPERTIES_PROBE {name}"));
                send["plan"] = plan;
            }
            let status = rig.turn(&binding, send).await;
            assert_eq!(status["state"], "completed", "{name} {stage}: {status}");
            let request = rig
                .captures()
                .into_iter()
                .rfind(|request| !model_tool_results(request, false).is_empty())
                .expect("a model request with the result");
            let results = model_tool_results(&request, false);
            let [result] = results.as_slice() else {
                panic!("{name} {stage}: expected one tool result");
            };
            let saved = rig
                .call(&binding, "session.history", json!({"form":"display"}))
                .await;
            answer.check(&saved, result);
            if stage == "first" {
                before.push(result.clone());
            } else {
                assert_eq!(*result, before[i], "{name}: the restart changed the result");
            }
        }
    }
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
                rig.runner.set_tool_result_cut_for_test(cut);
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
