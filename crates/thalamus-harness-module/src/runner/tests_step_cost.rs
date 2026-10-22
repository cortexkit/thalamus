//! The scaling benchmark's per-step counters (`crate::step_cost`) on the real model-step
//! path, without OpenCode: a shim step request through the bridge's HTTP route, the
//! runner's own step hook as the module installs it, and the runner's real step over the
//! in-memory fake host. A recorder that is not connected to that path records steps with
//! no runner work, which is how a live run once reported zeros for every counter.
use super::*;
use crate::bridge::{shim, Bridge};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};

const NATIVE: &str = "ses_step_cost";

async fn post(url: &str, token: &str, path: &str, body: &str) -> (u16, Value) {
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    let request = hyper::Request::builder()
        .method("POST")
        .uri(format!("{url}{path}"))
        .header("Authorization", format!("Bearer {token}"))
        .header("Content-Type", "application/json")
        .body(Full::new(Bytes::from(body.to_owned())))
        .unwrap();
    let response = client.request(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn envelope(protocol: u64) -> Value {
    json!({"protocol_version": protocol, "request_id": uuid::Uuid::new_v4().to_string(),
           "session_id": NATIVE})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_step_through_the_bridge_records_the_runner_work_it_caused() {
    let _recording = crate::step_cost::EXCLUSIVE.lock().await;
    let f = fixture();
    // A first turn the fake host answers gives the session a host and a history that the
    // runner has not yet taken in, so the step below has real work to do.
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "general kenobi", None);
    let session_ref = owner().session_ref().unwrap();

    let bridge = Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    bridge.set_step_hook(super::super::scaling_tests::production_steps(
        &f.runner, &f.store,
    ));
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    launch.set_runner_session(Some(&session_ref));
    let mut admit = envelope(2);
    admit["plugin_version"] = json!("0.1.0");
    admit["opencode_version"] = json!("1.18.35");
    admit["capabilities"] = json!({"model_send_gate":true,"tool_gate":true,
        "observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false});
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        &admit.to_string(),
    )
    .await;
    assert_eq!(
        (status, &reply["decision"]),
        (200, &json!("allow")),
        "{reply}"
    );

    let mut step = envelope(3);
    step["base"] = json!({"last_mid": null, "last_digest": null});
    step["reset"] = json!(true);
    step["final"] = json!(true);
    step["view_version"] = Value::Null;
    step["pending"] = json!([]);
    step["messages"] = json!([{"id": "msg_cost", "digest": format!("{:064x}", 7),
        "message": {"info": {"id": "msg_cost", "sessionID": NATIVE, "role": "user"},
                    "parts": [{"type": "text", "text": "hello"}]}}]);
    let body = step.to_string();

    crate::step_cost::start();
    let (status, reply) = post(&bridge.url, &launch.token, shim::STEP, &body).await;
    let steps = crate::step_cost::finish();
    assert_eq!(status, 200, "the step was refused: {reply}");
    // Other tests in this process may serve shim steps while this one records; this
    // request is the one carrying exactly this body.
    let record = steps
        .iter()
        .find(|s| s.request_bytes == body.len() as u64)
        .unwrap_or_else(|| {
            panic!(
                "the bridge recorded no step of {} bytes: {steps:?}",
                body.len()
            )
        });
    assert!(record.last);
    assert_eq!(record.status, 200);
    assert!(record.response_bytes > 0, "{record:?}");
    // Today's runner reads the host's whole history on every step, and this step's
    // observation stores the answer the runner had not yet seen.
    assert!(
        record.counters.host_history_reads >= 1 && record.counters.host_rows_read >= 2,
        "the step's history read was not counted: {record:?}"
    );
    assert!(
        record.counters.store_rows_written >= 1 && record.counters.store_write_transactions >= 1,
        "the step's store writes were not counted: {record:?}"
    );
    assert!(crate::step_cost::unwired(std::slice::from_ref(record)).is_empty());
}
