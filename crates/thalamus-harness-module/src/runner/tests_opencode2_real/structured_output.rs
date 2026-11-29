// These cases need a working Windows token reader: the bridge currently treats
// its inherited Win32 handle as a Unix file descriptor.
#![cfg(not(windows))]

use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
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
