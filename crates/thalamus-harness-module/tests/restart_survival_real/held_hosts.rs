//! Host/run fixtures shared by daemon shutdown and module placement cases.
use super::staging_cases::no_tools_plan;
use super::*;

pub(super) async fn active(
    rig: &Rig,
    mock: &Mock,
    harness: &str,
    session: &str,
    send_id: &str,
) -> String {
    let mut params = json!({
        "prompt": format!("HOLD_TURN {send_id}"), "send_id": send_id,
        "model": {"provider":"probe","model":"probe"},
    });
    if harness == "opencode2" {
        params["plan"] = no_tools_plan();
    }
    let mut sent = rig
        .session_call_for(harness, session, "session.send", params)
        .await;
    let deadline = Instant::now() + MODULE_START;
    // Ordered delivery may accept the send before it creates the run. Follow that
    // send's receipt without submitting it again or extending the readiness bound.
    let run = loop {
        if let Some(run) = sent["run_id"].as_str() {
            break run.to_owned();
        }
        assert!(
            sent["state"] == "pending" && Instant::now() < deadline,
            "{harness} send {send_id} did not start a run: {sent}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
        sent = timeout(
            deadline.saturating_duration_since(Instant::now()),
            rig.session_call_for(
                harness,
                session,
                "session.send_status",
                json!({"send_id":send_id}),
            ),
        )
        .await
        .expect("send status exceeded its readiness bound");
    };
    loop {
        let capture = Command::new("/usr/bin/curl")
            .args(["-fsS", &format!("http://127.0.0.1:{}/", mock.1)])
            .output()
            .unwrap();
        if String::from_utf8_lossy(&capture.stdout).contains(send_id) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the model never received {send_id}: {}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    let status = rig
        .session_call_for(harness, session, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "active", "{status}");
    run
}

pub(super) fn live_opencode_servers(data: &Path) -> usize {
    fn visit(dir: &Path, pids: &mut std::collections::BTreeSet<u32>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, pids);
            } else if entry
                .file_name()
                .to_string_lossy()
                .starts_with("opencode-host-")
                && path.extension().is_some_and(|ext| ext == "json")
            {
                let Some(record) = std::fs::read(&path)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                else {
                    continue;
                };
                let Ok(identity) =
                    serde_json::from_value::<ProcessIdentity>(record["process"].clone())
                else {
                    continue;
                };
                if read_identity(identity.pid).ok().flatten().as_ref() == Some(&identity) {
                    pids.insert(identity.pid);
                }
            }
        }
    }
    let mut pids = Default::default();
    visit(data, &mut pids);
    pids.len()
}

pub(super) fn release_model(mock: &Mock) {
    let released = Command::new("/usr/bin/curl")
        .args([
            "-fsS",
            "-X",
            "POST",
            &format!("http://127.0.0.1:{}/release", mock.1),
        ])
        .status()
        .unwrap();
    assert!(released.success());
}

/// The run's status once it has ended.
#[cfg(any(target_os = "macos", feature = "real-engram"))]
pub(super) async fn settled(rig: &Rig, harness: &str, session: &str, run: &str) -> Value {
    let deadline = Instant::now() + MODULE_START;
    loop {
        let result = rig
            .session_call_for(harness, session, "run.status", json!({"run_id":run}))
            .await;
        if !matches!(result["state"].as_str(), Some("active" | "pending")) {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "run stayed open: {result}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
}

pub(super) async fn hosted_pi(rig: &Rig, mock: &Mock, name: &str) -> (Head, HolderRecord, String) {
    let data = rig.module_data().await;
    let head = rig.add_head(&data, mock, name);
    let before = head.running().await;
    let header: Value = serde_json::from_str(
        std::fs::read_to_string(&before.pi.as_ref().unwrap().session_file)
            .unwrap()
            .lines()
            .next()
            .unwrap(),
    )
    .unwrap();
    let session = header["id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + MODULE_START;
    loop {
        let stored = rig
            .session_call_for("pi", &session, "session.head", json!({}))
            .await;
        if stored.get("first_ordinal").is_some_and(Value::is_number) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Pi head was not stored: {stored}\n{}",
            logs(&rig.root)
        );
        sleep(Duration::from_millis(100)).await;
    }
    rig.session_call_for(
        "pi",
        &session,
        "session.adopt",
        json!({"send_id":"adopt", "plan":no_tools_plan()}),
    )
    .await;
    (head, before, session)
}
