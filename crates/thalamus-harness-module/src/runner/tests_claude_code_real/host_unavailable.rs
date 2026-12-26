use super::*;
use crate::runner::host::{AdmissionPause, Host, ADMISSION_PAUSES};
use crate::runner::Binding;
use std::os::unix::fs::PermissionsExt;

async fn failed_start(label: &str) -> (Rig, Binding, String, crate::runner::SendRecord) {
    let root = crate::tests::scratch::scratch(label);
    std::fs::create_dir_all(&root).unwrap();
    let wrapper = root.join("claude-wrapper");
    let real = std::env::var("THALAMUS_CLAUDE_CODE_BIN").unwrap();
    std::fs::write(&wrapper, format!("#!/bin/sh\nexec {real:?} \"$@\"\n")).unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
    let rig = Rig::start_running(root, None, &json!({}), wrapper.clone()).await;
    rig.watcher.abort();
    let binding = rig.binding("host-unavailable");
    let reference = binding.session_ref().unwrap();
    let started = rig
        .call(
            &binding,
            super::super::HOST_START_EXTENSION,
            json!({"send_id":"head", "plan":plan(), "model":model()}),
        )
        .await;
    assert_eq!(started["started"], true);
    // Version validation has succeeded against the real executable. Only this launch's
    // permission is refused; restoring it can make the same launch succeed later.
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o600)).unwrap();
    let pending = rig
        .call(
            &binding,
            "session.send",
            json!({"send_id":"unavailable", "prompt":"NEVER_WRITE_AFTER_TIMEOUT"}),
        )
        .await;
    assert_eq!(pending["state"], "pending", "{pending}");
    let id = json!(["prefrontal-core", "unavailable"]).to_string();
    // The send is answered before its hand-over, which runs, and fails to start the host,
    // in the background.
    let mut send: crate::runner::SendRecord;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        send = rig
            .runner
            .store
            .read(&reference, |tx| tx.send(&id))
            .unwrap()
            .unwrap();
        if send.host_wait.is_some() || std::time::Instant::now() > deadline {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        send.host_wait.is_some(),
        "the failed start records a durable wait"
    );
    assert_eq!(rig.host.process_starts(&reference), 0);
    (rig, binding, id, send)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_host_unavailable_retires_before_a_delayed_start_and_never_writes() {
    let (rig, binding, id, send) = failed_start("real-claude-host-unavailable").await;
    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let receipt = rig
        .ledger
        .lock()
        .unwrap()
        .record(&thalamus_harness::contract::DeliveryId(
            send.delivery_id.clone(),
        ))
        .unwrap()
        .unwrap();
    assert_eq!(
        receipt.state,
        thalamus_harness::ledger::ReceiptState::Accepted
    );
    let pause = Arc::new(AdmissionPause::default());
    ADMISSION_PAUSES
        .lock()
        .unwrap()
        .insert(send.delivery_id.clone(), pause.clone());
    let delayed = tokio::spawn({
        let host = rig.host.clone();
        let key = session.key.clone();
        async move { host.deliver(&key, receipt.request).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.reached.notified())
        .await
        .unwrap();
    rig.runner.age_host_wait_for_test(&reference, &id, 300_000);
    // The first sweep past the deadline offers the prompt once more, the next one finds that
    // this start failed too.
    rig.runner.sweep().await;
    rig.runner.sweep().await;
    let ended = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"unavailable"}),
        )
        .await;
    assert_eq!(ended["state"], "not_delivered", "{ended}");
    assert_eq!(ended["reason"], "host_unavailable");
    std::fs::set_permissions(
        &rig.config.executable,
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    pause.go.notify_one();
    let terminal = delayed.await.unwrap().unwrap();
    assert!(matches!(
        terminal.state,
        thalamus_harness::ledger::ReceiptState::NotSent { .. }
    ));
    assert_eq!(
        rig.host.process_starts(&reference),
        1,
        "the delayed real start succeeded"
    );
    rig.runner.observe(&reference).await;
    rig.runner.sweep().await;
    assert!(
        rig.requests().is_empty(),
        "the retired prompt called the model"
    );
    assert_eq!(
        rig.call(
            &binding,
            "session.send_status",
            json!({"send_id":"unavailable"})
        )
        .await,
        ended
    );
    let result = rig
        .call(&binding, "run.result", json!({"run_id":send.run_id}))
        .await;
    assert_eq!(result["error"]["class"], "host_unavailable");
    assert_eq!(result["error"]["cause"], "host_start_failed");
    let events = rig
        .runner
        .store
        .events_after(&reference, None, 1000)
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|(_, event)| event["event"] == "run_ended" && event["run_id"] == send.run_id)
            .count(),
        1
    );
    rig.host.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_host_unavailable_start_succeeding_at_minute_four_delivers() {
    let (rig, binding, id, send) = failed_start("real-claude-start-recovers").await;
    let reference = binding.session_ref().unwrap();
    rig.runner.age_host_wait_for_test(&reference, &id, 240_000);
    std::fs::set_permissions(
        &rig.config.executable,
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    rig.runner.observe(&reference).await;
    let status = settle(&rig.runner, &binding, &json!(send.run_id), 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    let session = rig.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        rig.host
            .unavailable_cause(&session.key, &session.host.unwrap().id),
        None
    );
    rig.runner.age_host_wait_for_test(&reference, &id, 900_000);
    rig.runner.sweep().await;
    let status = rig
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":"unavailable"}),
        )
        .await;
    assert_ne!(status["state"], "not_delivered", "{status}");
    assert!(rig
        .requests()
        .iter()
        .any(|request| request.to_string().contains("NEVER_WRITE_AFTER_TIMEOUT")));
    rig.host.shutdown().await;
}
