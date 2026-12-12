//! Checked pre-write failures and uncertain writes must never be confused: only a
//! receipt proving no prompt bytes were written permits another hand-over.
use super::*;
use serde_json::json;
use thalamus_harness::contract::DeliveryId;
use thalamus_harness::ledger::{Receipt, ReceiptState};

fn stored(rig: &Rig, id: &str) -> SendRecord {
    rig.runner
        .store
        .read(&rig.reference(), |tx| {
            tx.send(&json!(["prefrontal-core", id]).to_string())
        })
        .unwrap()
        .unwrap()
}

fn receipt(rig: &Rig, id: &str) -> Receipt {
    rig._f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(stored(rig, id).delivery_id))
        .unwrap()
        .unwrap()
}

fn received(record: &std::path::Path, text: &str) -> usize {
    std::fs::read_to_string(record)
        .unwrap_or_default()
        .lines()
        .filter(|line| {
            let line: Value = serde_json::from_str(line).expect("a stdin prompt line");
            let content = &line["message"]["content"];
            content.as_str().is_some_and(|given| given.contains(text))
                || content
                    .as_array()
                    .is_some_and(|blocks| blocks.iter().any(|block| block["text"] == text))
        })
        .count()
}

async fn status(rig: &Rig, id: &str) -> Value {
    rig.call("session.send_status", json!({"send_id":id})).await
}

async fn landed_once(rig: &Rig, record: &std::path::Path, id: &str, text: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while received(record, text) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the counter received the prompt");
    let delivery = receipt(rig, id).request.delivery_id;
    let uuid = crate::claude_code::host::delivery_uuid(&delivery);
    rig.took(&uuid, &says("user", text), "r-counted");
    rig.catch_up().await;
    rig.runner.observe(&rig.reference()).await;
    let answer = status(rig, id).await;
    assert_eq!(answer["delivered"]["as"], "turn", "{answer}");
    assert_eq!(received(record, text), 1);
}

async fn holds_after_restarts(
    rig: &mut Rig,
    record: &std::path::Path,
    id: &str,
    text: &str,
    n: usize,
) {
    let answer = status(rig, id).await;
    rig.runner.observe(&rig.reference()).await;
    rig.runner.observe(&rig.reference()).await;
    assert_eq!(received(record, text), n, "later passes");
    rig.restart().await;
    rig.host.counting_process(&rig.key, record).await;
    rig.runner.observe(&rig.reference()).await;
    assert_eq!(received(record, text), n, "module restart");
    rig.host.counting_process(&rig.key, record).await;
    rig.runner.observe(&rig.reference()).await;
    rig.runner.observe(&rig.reference()).await;
    assert_eq!(received(record, text), n, "host restart");
    assert_eq!(status(rig, id).await["delivered"], answer["delivered"]);
    assert_eq!(status(rig, id).await["reason"], answer["reason"]);
    rig.host.shutdown().await;
}

#[tokio::test]
async fn claude_c01_a_transient_start_failure_keeps_its_send_queued_until_it_lands_once() {
    let mut rig = Rig::named("", Some("claude-c01-transient")).await;
    let record = rig._dir.path().join("received.jsonl");
    let answer = rig
        .call(
            "session.send",
            json!({"send_id":"queued", "prompt":"after launch"}),
        )
        .await;
    assert_eq!(answer["state"], "pending", "{answer}");
    rig.handover_finished().await;
    assert_eq!(receipt(&rig, "queued").state, ReceiptState::Accepted);
    assert!(!stored(&rig, "queued").redelivered);
    rig.runner.observe(&rig.reference()).await;
    rig.runner.observe(&rig.reference()).await;
    rig.restart().await;
    rig.runner.observe(&rig.reference()).await;
    assert_eq!(status(&rig, "queued").await["state"], "pending");
    assert_eq!(received(&record, "after launch"), 0);
    rig.host.counting_process(&rig.key, &record).await;
    rig.runner.observe(&rig.reference()).await;
    landed_once(&rig, &record, "queued", "after launch").await;
    holds_after_restarts(&mut rig, &record, "queued", "after launch", 1).await;
}

#[tokio::test]
async fn claude_c05_no_stdin_twice_is_not_delivered_and_never_lands_later() {
    let mut rig = Rig::named("", Some("claude-c05-twice")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.counting_process(&rig.key, &record).await;
    rig.host.close_stdin(&rig.key).await;
    let answer = rig
        .call(
            "session.send",
            json!({"send_id":"absent", "prompt":"no pipe"}),
        )
        .await;
    assert_eq!(answer["state"], "pending", "{answer}");
    rig.handover_finished().await;
    assert!(
        stored(&rig, "absent").redelivered,
        "no_stdin must retire the first hand-over"
    );
    rig.runner.observe(&rig.reference()).await;
    let answer = status(&rig, "absent").await;
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "handover_failed", "{answer}");
    let result = rig
        .call(
            "run.result",
            json!({"run_id":stored(&rig, "absent").run_id}),
        )
        .await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "handover_failed", "{result}");
    assert_eq!(result["error"]["cause"], "no_stdin", "{result}");
    assert!(stored(&rig, "absent").prompt.is_none());
    holds_after_restarts(&mut rig, &record, "absent", "no pipe", 0).await;
    assert_eq!(status(&rig, "absent").await, answer);
}

#[tokio::test]
async fn claude_c05_no_stdin_once_is_handed_over_once_more_and_lands_once() {
    use crate::runner::host::AdmissionPause;
    use crate::runner::send::ACCEPTED_OBSERVATION_PAUSES;
    let mut rig = Rig::named("", Some("claude-c05-once")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.counting_process(&rig.key, &record).await;
    rig.host.close_stdin(&rig.key).await;
    let pause = Arc::new(AdmissionPause::default());
    ACCEPTED_OBSERVATION_PAUSES
        .lock()
        .unwrap()
        .insert(rig.reference(), pause.clone());
    let accepted = rig
        .call(
            "session.send",
            json!({"send_id":"once", "prompt":"new pipe"}),
        )
        .await;
    assert_eq!(accepted["state"], "pending", "{accepted}");
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.reached.notified())
        .await
        .unwrap();
    assert_eq!(
        receipt(&rig, "once").not_forwarded.unwrap().cause,
        "no_stdin"
    );
    assert_eq!(received(&record, "new pipe"), 0);
    // The follower also observes a failed write. Replace stdin while the first
    // hand-over task still holds the lock, before that task's observation or the
    // follower's observation can schedule the retry.
    rig.host.counting_process(&rig.key, &record).await;
    pause.go.notify_one();
    rig.handover_finished().await;
    assert!(
        stored(&rig, "once").redelivered,
        "no_stdin must retire the first hand-over"
    );
    rig.runner.observe(&rig.reference()).await;
    landed_once(&rig, &record, "once", "new pipe").await;
    holds_after_restarts(&mut rig, &record, "once", "new pipe", 1).await;
}

#[tokio::test]
async fn claude_c05_a_process_gone_at_the_checked_write_is_handed_over_once_more() {
    use crate::claude_code::host::{DeliverPause, DELIVER_PAUSES};
    let mut rig = Rig::named("", Some("claude-c05-no-process")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.counting_process(&rig.key, &record).await;
    let pause = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    DELIVER_PAUSES
        .lock()
        .unwrap()
        .insert(rig.reference(), pause.clone());
    let sending = tokio::spawn({
        let runner = rig.runner.clone();
        let binding = rig.binding.clone();
        async move {
            runner
                .dispatch(
                    &binding,
                    &serde_json::to_vec(&json!({"method":"session.send",
                "params":{"send_id":"gone", "prompt":"replacement process"}}))
                    .unwrap(),
                )
                .await
                .unwrap()
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pause.reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    rig.host.stop_input_process(&rig.key).await;
    pause.go.add_permits(1);
    sending.await.unwrap();
    rig.handover_finished().await;
    assert!(
        stored(&rig, "gone").redelivered,
        "the checked missing process proves no write"
    );
    assert_eq!(received(&record, "replacement process"), 0);
    rig.host.counting_process(&rig.key, &record).await;
    rig.runner.observe(&rig.reference()).await;
    landed_once(&rig, &record, "gone", "replacement process").await;
    holds_after_restarts(&mut rig, &record, "gone", "replacement process", 1).await;
}

#[tokio::test]
async fn claude_c01_a_permanent_start_failure_keeps_its_receipt_and_ends_host_refused() {
    let mut rig = Rig::named("", Some("claude-c01-permanent")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.wire_start_checks(&rig.runner);
    let answer = rig
        .call(
            "session.send",
            json!({"send_id":"bad-version", "prompt":"wrong host"}),
        )
        .await;
    rig.handover_finished().await;
    let send = stored(&rig, "bad-version");
    assert!(
        matches!(
            receipt(&rig, "bad-version").state,
            ReceiptState::NotSent { .. }
        ),
        "a failed launch must not be handed"
    );
    assert_eq!(answer["state"], "pending", "{answer}");
    let refused = status(&rig, "bad-version").await;
    assert_eq!(refused["state"], "not_delivered", "{refused}");
    assert_eq!(refused["reason"], "host_refused", "{refused}");
    let result = rig.call("run.result", json!({"run_id":send.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(
        result["error"]["cause"], "host_version_unsupported",
        "{result}"
    );
    assert!(!send.redelivered);
    holds_after_restarts(&mut rig, &record, "bad-version", "wrong host", 0).await;
}

#[tokio::test]
async fn claude_c03_a_launch_policy_refusal_is_not_sent_and_ends_with_its_own_error() {
    let mut rig = Rig::named("", Some("claude-c03-policy")).await;
    let record = rig._dir.path().join("received.jsonl");
    let policy = rig._dir.path().join("managed-settings.json");
    std::fs::write(&policy, r#"{"disableAllHooks":true}"#).unwrap();
    rig.host.set_managed_settings_path(policy.clone());
    let answer = rig
        .call(
            "session.send",
            json!({"send_id":"policy", "prompt":"forbidden launch"}),
        )
        .await;
    rig.handover_finished().await;
    let send = stored(&rig, "policy");
    assert!(
        matches!(receipt(&rig, "policy").state, ReceiptState::NotSent { .. }),
        "policy never handed a prompt to a process"
    );
    assert_eq!(answer["state"], "pending", "{answer}");
    let refused = status(&rig, "policy").await;
    assert_eq!(refused["state"], "not_delivered", "{refused}");
    assert_eq!(refused["reason"], "host_refused", "{refused}");
    let result = rig.call("run.result", json!({"run_id":send.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(
        result["error"]["provider_code"], "host_policy_refused",
        "{result}"
    );
    assert!(!send.redelivered);
    std::fs::write(&policy, "{}").unwrap();
    holds_after_restarts(&mut rig, &record, "policy", "forbidden launch", 0).await;
}

#[tokio::test]
async fn claude_c04_an_unreadable_attachment_is_not_sent_and_ends_with_its_own_error() {
    use base64::Engine as _;
    let mut rig = Rig::named("", Some("claude-c04-attachment")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.counting_process(&rig.key, &record).await;
    let bytes = b"photo bytes";
    let upload = rig
        .call(
            "session.upload_begin",
            json!({"mime":"image/png", "bytes":bytes.len(),
        "sha256":cortexkit_role_llm_runner::content_digest::sha256_hex(bytes)}),
        )
        .await["upload_id"]
        .clone();
    rig.call(
        "session.upload_append",
        json!({"upload_id":upload, "offset":0,
        "data":base64::engine::general_purpose::STANDARD.encode(bytes)}),
    )
    .await;
    rig.call("session.upload_commit", json!({"upload_id":upload}))
        .await;
    assert!(rig.runner.begin_intake(&rig.reference()));
    rig.call(
        "session.send",
        json!({"send_id":"attachment", "prompt":"read the photo",
        "content":[{"type":"upload", "upload_id":upload}]}),
    )
    .await;
    // The send was accepted with readable bytes. Losing its upload before the first
    // hand-over must not turn a permanent attachment failure into a resend request.
    rig._f
        .store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_upload SET gone=1 WHERE upload_id=?1",
                [upload.as_str().unwrap()],
            )
        })
        .unwrap();
    rig.runner.end_intake(&rig.reference()).await;
    rig.runner.observe(&rig.reference()).await;
    let answer = status(&rig, "attachment").await;
    let send = stored(&rig, "attachment");
    assert!(
        matches!(
            receipt(&rig, "attachment").state,
            ReceiptState::NotSent { .. }
        ),
        "unreadable bytes were never handed over"
    );
    assert_eq!(answer["state"], "not_delivered", "{answer}");
    assert_eq!(answer["reason"], "host_refused", "{answer}");
    let result = rig.call("run.result", json!({"run_id":send.run_id})).await;
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(
        result["error"]["provider_code"], "provider_error",
        "{result}"
    );
    assert_eq!(
        result["error"]["cause"], "attachment_unreadable",
        "{result}"
    );
    assert!(!send.redelivered);
    holds_after_restarts(&mut rig, &record, "attachment", "read the photo", 0).await;
}

#[tokio::test]
async fn claude_c06_a_pipe_error_and_c08_a_module_restart_are_not_no_write_proofs() {
    let mut rig = Rig::named("", Some("claude-c06-c08-unknown")).await;
    let record = rig._dir.path().join("received.jsonl");
    rig.host.broken_pipe_process(&rig.key).await;
    rig.call(
        "session.send",
        json!({"send_id":"uncertain", "prompt":"possibly written"}),
    )
    .await;
    rig.handover_finished().await;
    let first = receipt(&rig, "uncertain");
    assert_eq!(first.state, ReceiptState::HandedToHost);
    assert!(serde_json::to_value(&first)
        .unwrap()
        .get("not_forwarded")
        .is_none());
    rig.restart().await;
    crate::wire::sweep_in_flight(&rig._f.ledger, &Default::default()).unwrap();
    rig._f.clock.fetch_add(
        DELIVERY_RECONCILE_WAIT_MS + 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    rig.runner.observe(&rig.reference()).await;
    rig._f.clock.fetch_add(
        DELIVERY_RECONCILE_WAIT_MS + 1,
        std::sync::atomic::Ordering::SeqCst,
    );
    rig.runner.observe(&rig.reference()).await;
    let answer = status(&rig, "uncertain").await;
    assert_eq!(answer["delivered"]["as"], "unknown", "{answer}");
    assert!(!stored(&rig, "uncertain").redelivered);
    assert_eq!(
        stored(&rig, "uncertain").delivery_id,
        first.request.delivery_id.0
    );
    holds_after_restarts(&mut rig, &record, "uncertain", "possibly written", 0).await;
}
