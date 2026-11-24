use super::*;
use crate::runner::host::{AdmissionPause, Host, ADMISSION_PAUSES};
use std::time::Duration;

struct Resume(thalamus_harness::process_identity::ProcessIdentity);
impl Drop for Resume {
    fn drop(&mut self) {
        let _ = thalamus_harness::process_identity::signal_process(&self.0, libc::SIGCONT);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.3.0 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_host_unavailable_retires_before_a_delayed_admission_and_never_posts() {
    let rig = Rig::start("real-opencode2-host-unavailable").await;
    let binding = rig.binding("ses_host_unavailable");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"Before the outage", "send_id":"first", "model":model()}),
        )
        .await;
    assert_eq!(first["state"], "completed");
    rig._watcher.abort();
    let reference = binding.session_ref().unwrap();
    let native = native_of(&rig, &binding);
    let before = server_message_ids(&rig, &native);
    rig.runner.hold_host_handover_for_test(&reference);
    let pending = rig
        .call(
            &binding,
            "session.send",
            json!({"send_id":"unavailable", "prompt":"NEVER_POST_AFTER_TIMEOUT"}),
        )
        .await;
    assert_eq!(pending["state"], "pending");
    let id = json!(["prefrontal-core", "unavailable"]).to_string();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let send: crate::runner::SendRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.send(&id))
        .unwrap()
        .unwrap();
    let request = rig
        .runner
        .delivery_request(&session, &send, send.prompt.as_deref().unwrap())
        .unwrap();
    let pause = Arc::new(AdmissionPause::default());
    ADMISSION_PAUSES
        .lock()
        .unwrap()
        .insert(send.delivery_id.clone(), pause.clone());
    let delayed = tokio::spawn({
        let host = rig.running.host().clone();
        let key = session.key.clone();
        async move { host.deliver(&key, request).await }
    });
    tokio::time::timeout(Duration::from_secs(10), pause.reached.notified())
        .await
        .unwrap();
    let crate::runner::store::harness_content::ContentLocator::Opencode2 { server, .. } =
        session.content.unwrap()
    else {
        panic!("OpenCode locator")
    };
    let endpoint = crate::opencode2::server_endpoint(&server).unwrap();
    let pid = rig.running.server_pid().await.unwrap();
    let process = thalamus_harness::process_identity::read_identity(pid)
        .unwrap()
        .unwrap();
    thalamus_harness::process_identity::signal_process(&process, libc::SIGSTOP).unwrap();
    let resume = Resume(process.clone());
    crate::opencode2::publish_endpoint(&server, None);
    rig.runner.end_intake(&reference).await;
    rig.runner.age_host_wait_for_test(&reference, &id, 300_000);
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
    thalamus_harness::process_identity::signal_process(&process, libc::SIGCONT).unwrap();
    drop(resume);
    crate::opencode2::publish_endpoint(&server, Some(endpoint));
    pause.go.notify_one();
    let receipt = delayed.await.unwrap().unwrap();
    assert!(matches!(
        receipt.state,
        thalamus_harness::ledger::ReceiptState::NotSent { .. }
    ));
    rig.runner.observe(&reference).await;
    rig.runner.sweep().await;
    assert_eq!(server_message_ids(&rig, &native), before);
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
    rig.running.shutdown().await;
}
