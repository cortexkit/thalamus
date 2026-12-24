//! A send's temperature on the real OpenCode 2 and the real Pi: each model request of its run
//! carries it, and no request of the next run does.
use crate::runner::tests::settle;
use serde_json::{json, Value};

/// The first run asked for 0.2 and used a tool; the second asked for nothing.
fn check(captures: &[Value], second_prompt: &str) {
    let (second, first): (Vec<&Value>, Vec<&Value>) = captures
        .iter()
        .map(|request| &request["body"])
        .partition(|body| body.to_string().contains(second_prompt));
    assert!(first.len() >= 2, "a request for each step: {captures:#?}");
    for body in first {
        assert_eq!(body["temperature"], 0.2, "{body}");
    }
    assert!(!second.is_empty(), "{captures:#?}");
    for body in second {
        assert!(body.get("temperature").is_none(), "{body}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_sends_temperature_reaches_its_own_run_only() {
    use crate::runner::tests_opencode2_real::{model, plan, Rig};
    let rig = Rig::start("real-opencode2-temperature").await;
    let binding = rig.binding("ses_temperature");
    let mut first = json!({"prompt": "TOOL_TURN, then go on.", "send_id": "first",
        "generation": {"temperature": 0.2}});
    first["model"] = model();
    first["plan"] = plan(&["aft", "prefrontal-core"]);
    let second = json!({"prompt": "SECOND_RUN without one.", "send_id": "second"});
    for send in [first, second] {
        let sent = rig.call(&binding, "session.send", send).await;
        let status = settle(&rig.runner, &binding, &sent["run_id"], 120).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    check(&rig.captures(), "SECOND_RUN");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_a_sends_temperature_reaches_its_own_run_only() {
    use crate::pi_head::open::tests as pi;
    let (f, real, core) = crate::runner::tests_call_yield::pi_head_with_plan(|plan| plan).await;
    *pi::provider(&f).tool_gate.lock().unwrap() = None;
    let runner = pi::runner(&f);
    for send in [
        json!({"prompt": "TOOL_TURN, then go on.", "send_id": "first",
            "generation": {"temperature": 0.2}}),
        json!({"prompt": "SECOND_RUN without one.", "send_id": "second"}),
    ] {
        let sent = pi::went_out(&runner, &core, &send).await;
        let status = settle(&runner, &core, &sent["run_id"], 120).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    check(&pi::captures(real.port), "SECOND_RUN");
    drop(real);
}
