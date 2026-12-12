use super::Runner;
use crate::runner::stand_in::Fixture;
use crate::runner::subscribe::Subscription;
use crate::runner::Binding;
use serde_json::{json, Value};
use std::time::Duration;

mod replay;

pub(in crate::runner) fn wait_frames(f: &Fixture, live: &mut Subscription) -> Vec<Value> {
    f.runner
        .poll(live)
        .unwrap()
        .into_iter()
        .map(|frame| frame["event"].clone())
        .filter(|event| event["type"] == "run_status")
        .collect()
}

/// Capture protocol records and client replies only when the loopback tests are
/// explicitly run in recording mode.
pub(crate) fn record(name: &str, body: &Value) {
    let Some(dir) = std::env::var_os("THALAMUS_RECORD_RETRY_WAITS_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(format!("{name}.json")),
        serde_json::to_string_pretty(body).unwrap() + "\n",
    )
    .unwrap();
}

pub(crate) async fn check_real_wait(
    runner: &Runner,
    binding: &Binding,
    run: &Value,
    host: &str,
    reason: &str,
    attempt: u32,
) {
    let call = async |method, params| -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        let reply = Box::pin(runner.dispatch(binding, body.as_bytes()))
            .await
            .unwrap_or_else(|error| panic!("{method}: {error:?}"));
        serde_json::from_str(&reply).unwrap()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let (status, head) = loop {
        let status = call("run.status", json!({"run_id": run})).await;
        assert_eq!(status["state"], "active", "{host}: {status}");
        if status["awaits"].is_object() {
            let head = call("session.head", json!({})).await;
            break (status, head);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{host}: no retry wait"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let wait = &status["awaits"];
    assert_eq!(wait["party"], "runner", "{host}: {status}");
    assert_eq!(wait["reason"], reason, "{host}: {status}");
    assert_eq!(wait["attempt"], attempt, "{host}: {status}");
    assert!(
        wait["next_ms"].as_u64().unwrap() >= wait["since_ms"].as_u64().unwrap() + 1_000,
        "{host}: {status}"
    );
    assert_eq!(head["last_run_state"]["state"], "active", "{host}: {head}");
    assert_eq!(&head["last_run_state"]["run_id"], run, "{host}: {head}");
    assert_eq!(&head["last_run_state"]["awaits"], wait, "{host}: {head}");
    record(&format!("{host}-run-status"), &status);
    record(&format!("{host}-session-head"), &head);
}
