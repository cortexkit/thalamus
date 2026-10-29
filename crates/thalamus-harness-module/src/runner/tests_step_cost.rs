//! The scaling benchmark's per-step counters (`crate::step_cost`) on the real model-step
//! path, without OpenCode: a shim step request through the bridge's HTTP route, the
//! asynchronous window ingest as the module installs it, over an in-memory fake
//! host. Counting writes proves that a zero history-read count is not an unwired recorder.
use super::*;
use crate::bridge::Bridge;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};

const NATIVE: &str = "ses_step_cost";

pub(super) async fn post(url: &str, token: &str, path: &str, body: &str) -> (u16, Value) {
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    post_with_client(&client, url, token, path, body).await
}

async fn post_with_client(
    client: &hyper_util::client::legacy::Client<
        hyper_util::client::legacy::connect::HttpConnector,
        Full<Bytes>,
    >,
    url: &str,
    token: &str,
    path: &str,
    body: &str,
) -> (u16, Value) {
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

pub(super) fn envelope(protocol: u64) -> Value {
    json!({"protocol_version": protocol, "request_id": uuid::Uuid::new_v4().to_string(),
           "session_id": NATIVE})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_step_through_the_bridge_records_the_runner_work_it_caused() {
    const ISOLATED: &str = "THALAMUS_BATCH_COST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "runner::tests::step_cost_wiring::a_model_step_through_the_bridge_records_the_runner_work_it_caused", "--nocapture"])
            .env(ISOLATED, "1").output().unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let _recording = crate::step_cost::EXCLUSIVE.lock().await;
    let counters = window_cost_case(2).await;
    assert_eq!(counters.host_history_reads, 0);
    assert_eq!(counters.shim_sync_calls, 0);
    assert_eq!(counters.store_rows_written, 2);
    assert!(counters.store_write_transactions >= 1, "{counters:?}");
}

fn opencode_message(native: &str, id: &str, role: &str, text: &str, parent: Option<&str>) -> Value {
    let mut info = json!({
        "id": id,
        "sessionID": native,
        "role": role,
        "time": {"created": 1},
    });
    if role == "assistant" {
        info["time"]["completed"] = json!(2);
    }
    if let Some(parent) = parent {
        info["parentID"] = json!(parent);
    }
    json!({"info": info, "parts": [{"id": format!("part_{id}"), "type": "text", "text": text}]})
}

pub(super) async fn runner_bridge(
    f: &Fixture,
    session_ref: &str,
) -> (Bridge, crate::bridge::Launch) {
    let bridge = Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    bridge.set_step_hook(super::super::test_steps::production_steps(
        &f.runner, &f.store,
    ));
    bridge.set_window_ingest(f.runner.clone());
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    launch.set_runner_session(Some(session_ref));
    let mut admit = envelope(2);
    admit["plugin_version"] = json!("0.1.0");
    admit["bridge_protocols"] = crate::bridge::bridge_protocols();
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
    (bridge, launch)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_cost_counts_stay_constant_with_session_length() {
    // The recorder is process-wide. Other runner tests intentionally drive host
    // reads concurrently, so measure this fixture in its own test process.
    const ISOLATED: &str = "THALAMUS_STEP_COST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runner::tests::step_cost_wiring::step_cost_counts_stay_constant_with_session_length",
                "--nocapture",
            ])
            .env(ISOLATED, "1")
            .output()
            .unwrap();
        println!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let _recording = crate::step_cost::EXCLUSIVE.lock().await;
    let small = window_cost_case(1_000).await;
    let large = window_cost_case(20_000).await;
    assert_eq!(small.store_rows_read, large.store_rows_read);
    assert_eq!(small.host_history_reads, 0);
    assert_eq!(large.host_history_reads, 0);
    assert_eq!(small.shim_sync_calls, 0);
    assert_eq!(large.shim_sync_calls, 0);
    assert!(large.store_rows_read <= 4, "{large:?}");
    assert_eq!(large.store_rows_written, 2);
}

async fn window_cost_case(n: usize) -> crate::step_cost::Totals {
    let f = fixture();
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build_http::<Full<Bytes>>();
    f.call(&owner(), "session.send", send("seed", "window-cost"))
        .await
        .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let (bridge, launch) = runner_bridge(&f, &session_ref).await;
    let lineage = f.runner.session(&session_ref).unwrap().unwrap().lineage;
    let entry = |mid: String| {
        let message = opencode_message(NATIVE, &mid, "user", "fixed body", None);
        json!({"mid":mid,"digest":format!("{:064x}",0),"tags":[],"tag_rendered":false,"message":message})
    };
    for start in (0..n).step_by(500) {
        let mut batch = envelope(4);
        batch["lineage"] = json!(lineage);
        batch["base"] = Value::Null;
        batch["steps"] = json!([]);
        batch["messages"] = json!((start..(start + 500).min(n))
            .map(|i| entry(format!("msg_seed_{i:08}")))
            .collect::<Vec<_>>());
        let (_, reply) = post_with_client(
            &client,
            &bridge.url,
            &launch.token,
            crate::bridge::shim_v4::BATCH,
            &batch.to_string(),
        )
        .await;
        assert_eq!(reply["accepted"], true, "{reply}");
    }
    let mut batch = envelope(4);
    batch["lineage"] = json!(lineage);
    batch["base"] = Value::Null;
    batch["steps"] = json!([{"included_through_mid":"a_delta"}]);
    // Submission order, not lexical id order, defines the model's transcript.
    batch["messages"] = json!([entry("z_delta".into()), entry("a_delta".into())]);
    crate::step_cost::start();
    let (_, reply) = post_with_client(
        &client,
        &bridge.url,
        &launch.token,
        crate::bridge::shim_v4::BATCH,
        &batch.to_string(),
    )
    .await;
    assert_eq!(reply["accepted"], true, "{reply}");
    assert_eq!(reply["assigned"][0]["mid"], "z_delta");
    assert_eq!(
        reply["assigned"][1]["ordinal"].as_u64(),
        reply["assigned"][0]["ordinal"].as_u64().map(|n| n + 1)
    );
    let records = crate::step_cost::finish();
    assert_eq!(records.len(), 1, "{records:?}");
    let counters = records[0].counters;
    println!("step_cost window N={n} Δ=2: {counters:?}");
    let first = reply["assigned"][0]["ordinal"].as_u64().unwrap();
    let session = f.runner.session(&session_ref).unwrap().unwrap();
    f.runner
        .store
        .write(&session_ref, |tx| {
            tx.ingest_window(
                &session,
                &[],
                Some(&store::window::WindowCut {
                    marker_written_at: None,
                    fold_seed: None,
                    head: None,
                    first_ordinal: first,
                    mid: "native-marker".into(),
                    summary_mid: "native-summary".into(),
                    first_mid: "z_delta".into(),
                    digest: "a".repeat(64),
                }),
            )
        })
        .unwrap();
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["first_ordinal"], first);
    assert_eq!(head["history_version"], session.history_version);
    assert_eq!(head["cut"]["mid"], "native-marker");
    counters
}

#[tokio::test]
async fn committed_lineage_wakes_window_watch_without_polling() {
    use crate::bridge::shim_v4::WindowIngest;
    let f = fixture();
    f.call(&owner(), "session.send", send("seed", "lineage-watch"))
        .await
        .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let opened = f.runner.open(&session_ref).await.unwrap();
    let before = f.runner.watch(&session_ref, 0).await.unwrap();
    let (pushed, ()) = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(f.runner.watch(&session_ref, before.seq), async {
            let mut session = f.runner.session(&session_ref).unwrap().unwrap();
            f.runner
                .renumber_lineage(&session_ref, &mut session)
                .unwrap();
        })
    })
    .await
    .expect("lineage commit must wake the long poll");
    let pushed = pushed.unwrap();
    assert!(pushed.seq > before.seq);
    assert_ne!(pushed.fields["lineage"], opened.fields["lineage"]);
    assert_eq!(
        pushed.fields["first_ordinal"],
        opened.fields["first_ordinal"]
    );
}
