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
    bridge.set_window_ingest(f.runner.clone());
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

fn shim_entry(message: Value, hash: u64) -> Value {
    json!({
        "id": message["info"]["id"],
        "digest": format!("{hash:064x}"),
        "message": message,
    })
}

fn shim_step(reset: bool, base: Value, messages: Vec<Value>, version: Value) -> Value {
    let mut value = envelope(3);
    value["base"] = base;
    value["reset"] = json!(reset);
    value["final"] = json!(true);
    value["view_version"] = version;
    value["pending"] = json!([]);
    value["messages"] = json!(messages);
    value
}

async fn runner_bridge(f: &Fixture, session_ref: &str) -> (Bridge, crate::bridge::Launch) {
    let bridge = Bridge::with_shim_store_for_tests(
        Arc::new(crate::health::Health::default()),
        f.store.clone(),
    )
    .unwrap();
    bridge.set_step_hook(super::super::scaling_tests::production_steps(
        &f.runner, &f.store,
    ));
    bridge.set_window_ingest(f.runner.clone());
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    launch.set_runner_session(Some(session_ref));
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
    (bridge, launch)
}

async fn measured_step(
    bridge: &Bridge,
    launch: &crate::bridge::Launch,
    value: Value,
) -> (String, u16, Value) {
    let body = value.to_string();
    let (status, reply) = post(&bridge.url, &launch.token, shim::STEP, &body).await;
    (body, status, reply)
}

async fn cost_baseline_case(n: usize) -> Vec<crate::step_cost::StepRecord> {
    let f = fixture();
    f.call(&owner(), "session.send", send("seed", "cost-seed"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "seed answer", None);
    let native = f.host.only();
    for index in 0..n - 2 {
        let row = opencode_message(
            &native,
            &format!("seed_{n}_{index}"),
            "assistant",
            "fixed seed",
            None,
        );
        f.host.push_raw(&row.to_string());
    }

    let session_ref = owner().session_ref().unwrap();
    let (bridge, launch) = runner_bridge(&f, &session_ref).await;
    let warm = opencode_message(NATIVE, "msg_cost_warm", "user", "warm", None);
    let warm_body = shim_step(
        true,
        json!({"last_mid": null, "last_digest": null}),
        vec![shim_entry(warm, 1)],
        Value::Null,
    );

    crate::step_cost::start();
    let (warm_body, status, reply) = measured_step(&bridge, &launch, warm_body).await;
    assert_eq!(status, 200, "warm-up step refused: {reply}");

    let user_id = format!("msg_delta_user_{n}");
    let assistant_id = format!("msg_delta_assistant_{n}");
    let user = opencode_message(&native, &user_id, "user", "new input", None);
    let assistant = opencode_message(
        &native,
        &assistant_id,
        "assistant",
        "new answer",
        Some(&user_id),
    );
    f.host.push_raw(&user.to_string());
    f.host.push_raw(&assistant.to_string());
    let last_version = reply["cursor"]["view_version"].clone();
    let next = shim_step(
        false,
        json!({"last_mid": "msg_cost_warm", "last_digest": format!("{:064x}", 1)}),
        vec![shim_entry(user, 2), shim_entry(assistant, 3)],
        last_version,
    );
    let (next_body, status, reply) = measured_step(&bridge, &launch, next).await;
    assert_eq!(status, 200, "measured step refused: {reply}");

    let steps = crate::step_cost::finish();
    let warm_record = steps
        .iter()
        .find(|step| step.request_bytes == warm_body.len() as u64)
        .unwrap_or_else(|| panic!("warm-up request was not recorded: {steps:?}"));
    let measured = steps
        .iter()
        .find(|step| step.request_bytes == next_body.len() as u64)
        .unwrap_or_else(|| panic!("measured request was not recorded: {steps:?}"));
    assert_eq!(measured.counters.shim_sync_calls, 1, "{measured:?}");
    assert!(
        measured.counters.host_history_reads >= 1 && measured.counters.host_rows_read >= n as u64,
        "the step's history read was not counted: {measured:?}"
    );
    for (name, record) in [("warmup", warm_record), ("delta", measured)] {
        println!(
            "step_cost baseline N={n} Δ=2 step={name}: store_rows_read={} store_rows_written={} store_bytes_written={} host_history_reads={} host_rows_read={} host_bytes_read={} shim_sync_calls={}",
            record.counters.store_rows_read,
            record.counters.store_rows_written,
            record.counters.store_bytes_written,
            record.counters.host_history_reads,
            record.counters.host_rows_read,
            record.counters.host_bytes_read,
            record.counters.shim_sync_calls,
        );
    }
    assert!(warm_record.last && measured.last);
    vec![warm_record.clone(), measured.clone()]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn step_cost_counts_today_scale_with_session_length() {
    // The recorder is process-wide. Other runner tests intentionally drive host
    // reads concurrently, so measure this fixture in its own test process.
    const ISOLATED: &str = "THALAMUS_STEP_COST_ISOLATED";
    if std::env::var_os(ISOLATED).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "runner::tests::step_cost_wiring::step_cost_counts_today_scale_with_session_length",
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
    let small = cost_baseline_case(1_000).await;
    let large = cost_baseline_case(20_000).await;
    let small = &small[1];
    let large = &large[1];
    assert!(
        small.counters.host_rows_read < large.counters.host_rows_read,
        "host history rows did not scale with N: small={small:?}, large={large:?}"
    );
    assert!(
        small.counters.store_rows_read < large.counters.store_rows_read,
        "store entry rows did not scale with N: small={small:?}, large={large:?}"
    );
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
        let (_, reply) = post(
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
    let (_, reply) = post(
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
