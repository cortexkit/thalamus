use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_repetition_guidance_reaches_the_model() {
    let rig = Rig::start("oc2-repetition-guidance").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"OpenCode repeated result"}]}),
    );
    let binding = rig.binding("ses_repetition_guidance");
    let status = rig
        .turn(
            &binding,
            json!({"prompt":"REPETITION_GUIDANCE_PROBE", "send_id":"repeat",
            "model":model(), "plan":plan(&["aft"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    let messages = requests
        .iter()
        .rev()
        .find_map(|request| {
            let messages = request["body"]["messages"].as_array()?;
            messages
                .iter()
                .any(|m| m["role"] == "tool" && m["tool_call_id"] == "call_repetition_3")
                .then_some(messages)
        })
        .unwrap_or_else(|| panic!("no request carried the third result: {requests:?}"));
    for i in 1..=3 {
        let id = format!("call_repetition_{i}");
        let result = messages
            .iter()
            .find(|m| m["role"] == "tool" && m["tool_call_id"] == id)
            .unwrap();
        let content = result["content"].to_string();
        assert!(content.contains("OpenCode repeated result"), "{result}");
        assert_eq!(
            content.contains("Tool repetition guidance: You called `bash`"),
            i == 3,
            "{result}"
        );
        if i == 3 {
            println!("OPENCODE2_REPETITION_REQUEST {result}");
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_tool_cycle_guidance_reaches_the_model_on_result_seven() {
    let rig = Rig::start("oc2-cycle-guidance").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"OpenCode cycle result"}]}),
    );
    let status = rig
        .turn(
            &rig.binding("ses_cycle_guidance"),
            json!({"prompt":"CYCLE_GUIDANCE_PROBE", "send_id":"cycle",
                "model":model(), "plan":plan(&["aft"])}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = rig.captures();
    let results: Vec<_> = requests
        .iter()
        .rev()
        .find_map(|request| {
            let results: Vec<_> = request["body"]["messages"]
                .as_array()?
                .iter()
                .filter(|m| m["role"] == "tool")
                .collect();
            results
                .iter()
                .any(|m| m["tool_call_id"] == "call_repetition_7")
                .then_some(results)
        })
        .unwrap_or_else(|| panic!("no request carried the seventh result: {requests:?}"));
    assert_eq!(results.len(), 7);
    let note = "Tool repetition guidance: You made the same 2 tool calls with the same arguments in the same order 3 times in a row, and got the same results. Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have.";
    for (index, result) in results.into_iter().enumerate() {
        let n = index + 1;
        assert_eq!(result["tool_call_id"], format!("call_repetition_{n}"));
        let content = result["content"].to_string();
        assert!(content.contains("OpenCode cycle result"), "{result}");
        if n < 6 {
            assert!(!content.contains("Tool repetition guidance:"), "{result}");
        } else {
            assert!(content.contains(note), "{result}");
        }
        if n == 7 {
            println!("OPENCODE2_CYCLE_RESULT_SEVEN {result}");
        }
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_provider_step_pair() {
    let rig = Rig::start("oc2-provider-step-pair").await;
    let binding = rig.binding("ses_provider_step_pair");
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"ok"}]}),
    );
    let started = rig.call(&binding, "session.send", json!({
        "prompt":"PROVIDER_STEP_PAIR", "send_id":"steps", "model":model(), "plan":plan(&["aft"])
    })).await;
    let mut calls = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let calls: Vec<_> = rig
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(provider, body)| provider == "aft" && body["name"] == "bash")
                .map(|(_, body)| body.clone())
                .collect();
            if calls.len() == 2 {
                break calls;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both calls must reach their provider while the first is held");
    gate.add_permits(2);
    let status = settle(&rig.runner, &binding, &started["run_id"], 30).await;
    assert_eq!(status["state"], "completed", "{status}");
    calls.sort_by_key(|body| body["tool_call_id"].to_string());
    let (mid, _) = calls[0]["call_key"]
        .as_str()
        .unwrap()
        .split_once('/')
        .unwrap();
    let read = rig
        .call(&binding, "session.read", json!({"from_ordinal":1}))
        .await;
    assert!(
        read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["mid"] == mid),
        "{read}"
    );
    assert_eq!(
        calls[0]["step"],
        json!({"message_id":mid,"index":0,"earlier":[],"done":[]})
    );
    assert_eq!(
        calls[1]["step"],
        json!({"message_id":mid,"index":1,"earlier":[0],"done":[]})
    );
    eprintln!("OPENCODE2_PROVIDER_STEP_BODY {}", calls[1]);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_structured_output_freezes_tools_and_records_the_submit_lane() {
    let rig = Rig::start("real-opencode2-structured-output").await;
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"BEFORE_SUBMIT"}]}),
    );
    let binding = rig.binding("ses_structured_output");
    let started = rig.call(&binding, "session.send", json!({"prompt":"TWO_STEP_SUBMIT", "send_id":"submit", "model":model(),
        "plan":plan(&["aft", "prefrontal-core"]), "structured_output":{"mode":"submit_tool","schema":{
            "type":"object","properties":{"verdict":{"const":"pass"}},"required":["verdict"],"additionalProperties":false
        }}})).await;
    let run_id = started["run_id"].clone();
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(
        status["structured_output"]["value"],
        json!({"verdict":"pass"}),
        "{status}"
    );
    assert_eq!(status["structured_output"]["validation"], "passed");
    // The plugin refuses the session's next model request once the module says the run is
    // over, so OpenCode ends its turn with no third request. Give a third request time to
    // appear, then check that none went out and that the run's ending stands.
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let after = rig
        .call(&binding, "run.status", json!({"run_id":run_id}))
        .await;
    assert_eq!(
        after["state"], "completed",
        "the refused request changed the run's ending: {after}"
    );
    let requests: Vec<_> = rig
        .captures()
        .into_iter()
        .filter(|capture| {
            capture["body"]["tools"].is_array()
                && capture["body"]["messages"]
                    .to_string()
                    .contains("TWO_STEP_SUBMIT")
        })
        .collect();
    assert_eq!(
        requests.len(),
        2,
        "no model request after submit_result: {requests:?}"
    );
    let definition = |request: &Value| {
        request["body"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["function"]["name"] == "submit_result")
            .cloned()
            .expect("submit_result in each request")
    };
    assert_eq!(
        definition(&requests[0]).to_string(),
        definition(&requests[1]).to_string()
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id":run_id}))
        .await;
    assert_eq!(result["structured_output"], status["structured_output"]);
    let calls = rig
        .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
        .await;
    assert!(
        calls["calls"]
            .as_array()
            .unwrap()
            .iter()
            .any(|call| call["name"] == "submit_result" && call["outcome"] == "succeeded"),
        "{calls}"
    );
    rig.running.shutdown().await;
}
