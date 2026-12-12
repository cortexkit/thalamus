//! Retry observations, with assertions for the completed EOF recovery case.
use super::*;
use crate::opencode2::retry_observation;
use crate::runner::store::entry_codec::opencode2::host_code;

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

async fn snapshot(rig: &Rig, binding: &super::super::Binding) -> Value {
    let reference = binding.session_ref().unwrap();
    let runs: Vec<Value> = rig
        .store
        .with_read(|conn| {
            conn.prepare(
                "SELECT summary FROM harness_runner_run WHERE session_ref=?1 ORDER BY seq",
            )?
            .query_map([&reference], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?).unwrap()))
            .collect::<rusqlite::Result<_>>()
        })
        .unwrap();
    let events: Vec<Value> = rig.store.with_read(|conn| {
        conn.prepare("SELECT wal_seq,sub_index,event FROM harness_runner_event WHERE session_ref=?1 ORDER BY wal_seq,sub_index")?
            .query_map([&reference], |row| Ok((row.get::<_, i64>(0)?,row.get::<_, i64>(1)?,row.get::<_, String>(2)?)))?
            .map(|row| {let (wal, index, event) = row?; Ok(json!({"wal_seq": wal, "sub_index": index, "event": serde_json::from_str::<Value>(&event).unwrap()}))})
            .collect::<rusqlite::Result<_>>()
    }).unwrap();
    let read = rig
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await;
    let head = rig.call(binding, "session.head", json!({})).await;
    json!({"at_ms": now(), "runs": runs, "durable_runner_events": events, "read": read, "head": head})
}

fn save(rig: &Rig, name: &str, value: &Value) {
    let Some(folder) = std::env::var_os("THALAMUS_RETRY_OBSERVATIONS_DIR") else {
        return;
    };
    let repo = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../thalamus-harness-module"
    ))
    .parent()
    .unwrap()
    .parent()
    .unwrap();
    let mut text = serde_json::to_string_pretty(value).unwrap() + "\n";
    text = text
        .replace(rig.root.to_str().unwrap(), "/scratch")
        .replace(repo.to_str().unwrap(), "/repo");
    for key in ["USER", "LOGNAME", "USERNAME", "HOSTNAME"] {
        if let Ok(value) = std::env::var(key) {
            if !value.is_empty() {
                text = text
                    .replace(&format!("/{value}/"), "/sample/")
                    .replace(&format!("{value}@"), "sample@");
                if key == "HOSTNAME" {
                    text = text.replace(&value, "sample-host");
                }
            }
        }
    }
    assert!(
        !text.contains("/Users/") && !text.contains("/var/folders"),
        "private path in observation"
    );
    let dir = repo.join(folder);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(name), text).unwrap();
}

async fn status_at_bound(
    rig: &Rig,
    binding: &super::super::Binding,
    run: &Value,
    bound: u64,
) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(bound);
    loop {
        let status = rig
            .call(binding, "run.status", json!({"run_id": run}))
            .await;
        if !matches!(status["state"].as_str(), Some("pending" | "active"))
            || tokio::time::Instant::now() >= deadline
        {
            return status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
}

async fn cut(
    managed: bool,
    case: &str,
    cut: &str,
    send_during_retry: bool,
    bound: u64,
    wait_for_idle: bool,
) {
    let recording = retry_observation::start().await;
    let mc = Arc::new(super::super::test_providers::Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES.into());
    let rig = Rig::start_with(
        &format!("real-opencode2-retry-observation-{managed}-{case}"),
        managed.then_some(mc),
    )
    .await;
    let binding = rig.binding(&format!("ses_retryobserve_{managed}_{case}"));
    let mut plan = plan(&["aft", "prefrontal-core"]);
    if managed {
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    }
    let run = started(
        &rig,
        &binding,
        json!({"prompt": cut, "send_id": "cut", "model": model(), "plan": plan}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let status = if send_during_retry {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        while !recording
            .rows(&native)
            .iter()
            .any(|row| row["event"]["type"] == "session.step.failed")
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the fixture did not cut a model step"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        rig.call(&binding, "run.status", json!({"run_id": run}))
            .await
    } else {
        status_at_bound(&rig, &binding, &run, bound).await
    };
    let ended = snapshot(&rig, &binding).await;
    let before_send = now();
    let send = if send_during_retry {
        let request = json!({"method": "session.send", "params": {"prompt": "A new prompt during the host's retry wait.", "send_id": "during-retry"}}).to_string();
        match rig.runner.dispatch(&binding, request.as_bytes()).await {
            Ok(answer) => serde_json::from_str::<Value>(&answer).unwrap(),
            Err(refusal) => json!({"refusal": format!("{refusal:?}")}),
        }
    } else {
        Value::Null
    };
    let after_send = if send_during_retry {
        snapshot(&rig, &binding).await
    } else {
        Value::Null
    };
    let second_status = if let Some(run) = send.get("run_id") {
        status_at_bound(&rig, &binding, run, 60).await
    } else {
        Value::Null
    };
    let rows = if wait_for_idle {
        super::host_rows::settled_rows(&rig, &native).await
    } else {
        server_api(
            &rig,
            "GET",
            &format!("/api/session/{native}/message?order=asc&limit=100"),
            None,
        )["data"]
            .as_array()
            .unwrap()
            .clone()
    };
    // A host row, whenever this setup stores one, must satisfy the marking rule.
    let after = snapshot(&rig, &binding).await;
    if case == "eof" {
        // OpenCode 2.3.0 retries the same request instead of writing a continuation
        // row. One failed reply stays in the run before its successful answer.
        let replies: Vec<_> = rows
            .iter()
            .filter(|row| row["type"] == "assistant")
            .collect();
        assert_eq!(status["state"], "completed", "{status}");
        assert_eq!(replies.len(), 2, "{rows:?}");
        assert_eq!(replies[0]["error"]["type"], "provider.invalid-output");
        assert_eq!(replies[0]["finish"], "error");
        assert_eq!(replies[1]["content"][0]["text"], "PROBE_DONE");
        assert_eq!(rig.captures().len(), 2);
        assert!(!rows.iter().any(|row| host_code(row).is_some()));
        let read = after["read"]["messages"].as_array().unwrap();
        let failed = read
            .iter()
            .find(|entry| entry["mid"] == replies[0]["id"])
            .unwrap();
        assert_eq!(failed["message"]["error"], replies[0]["error"]);
        assert_eq!(failed["run"]["final"], false);
        assert!(failed.get("host_parts").is_none());
    }
    for row in &rows {
        let Some(code) = host_code(row) else {
            continue;
        };
        let entry = after["read"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == row["id"])
            .unwrap_or_else(|| panic!("the stored host row was not indexed: {row}; {after}"));
        // A read names the part by the projection's key; the compaction page below names
        // the same part by its stored key.
        assert_eq!(
            entry["host_parts"],
            json!([{"part": "0", "host_code": code}])
        );
        if managed {
            let mut provider = binding.clone();
            provider.role_versions = Some(std::collections::BTreeMap::from([(
                "compaction-runner".into(),
                "v1".into(),
            )]));
            provider.principal = Some(subc_protocol::Principal::Reserved {
                module_id: "magic-context".into(),
            });
            let page = rig
                .call(
                    &provider,
                    "session.entries",
                    json!({"select": {"by": "mids", "mids": [row["id"]]}, "detail": "full"}),
                )
                .await;
            assert_eq!(
                page["entries"][0]["host_parts"],
                json!([{"part": "text", "host_code": code}])
            );
        }
    }
    let timeline = recording.rows(&native);
    let report = json!({"managed": managed, "case": case, "cut": cut, "status_observation_bound_secs": bound, "native_idle_observed": rows.last().is_some_and(|row| row["type"] == "idle"), "initial_run": run,
            "initial_status": status, "after_initial_status": ended, "second_send_at_ms": before_send,
            "second_send": send, "after_second_send": after_send, "second_status": second_status,
            "stored_rows_at_idle": rows, "after_host_idle": after,
            "upstream_requests": rig.captures(), "timeline": timeline});
    eprintln!("managed={managed} case={case}: initial={status}; stored rows={}; upstream requests={}; runs at idle={}; second send={send}", rows.len(), rig.captures().len(), after["runs"].as_array().unwrap().len());
    save(
        &rig,
        &format!(
            "retry-{}-{case}.json",
            if managed { "managed" } else { "unmanaged" }
        ),
        &report,
    );
    rig.running.shutdown().await;
}

async fn cuts(managed: bool) {
    cut(managed, "eof", "INCOMPLETE_STREAM", false, 60, true).await;
    cut(
        managed,
        "send-during-retry",
        "INCOMPLETE_STREAM",
        true,
        60,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_observes_retry_after_run_error_managed() {
    cuts(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_observes_retry_after_run_error_unmanaged() {
    cuts(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_observes_truncated_stream_managed_at_a_pending_bound() {
    cut(
        true,
        "truncated-pending-at-bound",
        "TRUNCATED_STREAM",
        false,
        60,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_observes_truncated_stream_unmanaged_at_a_pending_bound() {
    cut(
        false,
        "truncated-pending-at-bound",
        "TRUNCATED_STREAM",
        false,
        60,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_observes_server_restart_after_output_began() {
    let recording = retry_observation::start().await;
    let rig = Rig::start("real-opencode2-restart-observation").await;
    let binding = rig.binding("ses_restartobserve");
    let run = started(
        &rig,
        &binding,
        json!({"prompt": "SLOW_STREAM before a server restart.",
        "send_id": "restart", "model": model(), "plan": plan(&["aft", "prefrontal-core"])}),
    )
    .await;
    let native = native_of(&rig, &binding);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let events = recording.rows(&native);
        if events
            .iter()
            .any(|row| row["kind"] == "host_event" && row["event"]["type"] == "session.text.delta")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the stand-in output never began"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let killed_at = now();
    let pid = rig.running.server_pid().await.unwrap();
    assert!(std::process::Command::new("kill")
        .args(["-KILL", &pid.to_string()])
        .status()
        .unwrap()
        .success());
    new_server(&rig, pid).await;
    let status = settle(&rig.runner, &binding, &run, 60).await;
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let after = snapshot(&rig, &binding).await;
    let report = json!({"killed_at_ms": killed_at, "initial_run": run, "status": status, "stored_rows": rows["data"],
        "after_restart": after, "upstream_requests": rig.captures(), "timeline": recording.rows(&native)});
    eprintln!(
        "server restart status={status}; upstream requests={}; stored rows={}",
        rig.captures().len(),
        rows["data"]
    );
    save(&rig, "server-restart.json", &report);
    rig.running.shutdown().await;
}
