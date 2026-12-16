use super::*;
use crate::runner::test_fakes::{
    assert_no_argument_chat_tools, record_tool_routes_sample, ROUTED_TEST_PROVIDER,
};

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
