use super::*;
use crate::runner::host::{AdmissionPause, ADMISSION_PAUSES};
use thalamus_harness::contract::DeliveryId;
use tokio::time::{sleep, timeout, Duration};

async fn request_reached(rig: &Rig, text: &str) {
    timeout(Duration::from_secs(30), async {
        while !rig
            .captures()
            .iter()
            .any(|request| request["body"]["messages"].to_string().contains(text))
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the model never received {text}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs pinned OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_answer_check_steer_follows_the_reply_that_did_not_see_it() {
    let rig = Rig::start("oc2-answer-order").await;
    let native = "ses_answer_order";
    let binding = rig.binding(native);
    let named = plan(&["aft", "prefrontal-core"]);
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"synthetic answer"}]}),
    );
    rig.model_hold(true);
    let run = started(
        &rig,
        &binding,
        json!({"send_id":"earlier", "prompt":"earlier answer LOAD_TURN", "plan": named, "model": model()}),
    )
    .await;
    request_reached(&rig, "earlier answer").await;
    let steer = rig
        .call(
            &binding,
            "session.send",
            json!({"send_id":"later", "prompt":"the later question", "delivery":"steer"}),
        )
        .await;
    assert_eq!(steer["run_id"], run, "{steer}");
    assert!(!rig.captures().iter().any(|r| r["body"]["messages"]
        .to_string()
        .contains("the later question")));
    rig.model_hold(false);
    request_reached(&rig, "the later question").await;
    assert_eq!(
        settle(&rig.runner, &binding, &run, 45).await["state"],
        "completed"
    );

    let reference = binding.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let native = native_of(&rig, &binding);
    let ids = server_message_ids(&rig, &native);
    let send: crate::runner::SendRecord = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.send(&json!(["prefrontal-core", "later"]).to_string())
        })
        .unwrap()
        .unwrap();
    let mid = rig
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(send.delivery_id))
        .unwrap()
        .unwrap()
        .host_metadata
        .unwrap()
        .message_id
        .0;
    let before = ids
        .iter()
        .position(|id| id == &mid)
        .expect("the steer was not stored");
    let first = rig
        .runner
        .store
        .snapshot(&reference, |tx| {
            for id in &ids[..before] {
                if let Some(entry) = tx
                    .entry_index_by_mid(&session.lineage, id)?
                    .filter(|e| e.role == "assistant")
                {
                    return Ok(Some(entry));
                }
            }
            Ok(None)
        })
        .unwrap()
        .expect("the model's earlier reply must precede the steer");
    assert_eq!(first.run_id.as_deref(), run.as_str());
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.5.1 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_late_steer_and_its_reply_belong_to_the_successor() {
    let rig = Arc::new(Rig::start("oc2-late-steer").await);
    let native = "ses_late_steer";
    let binding = rig.binding(native);
    let named = plan(&["aft", "prefrontal-core"]);
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content":[{"type":"text","text":"synthetic response"}]}),
    );
    let opened = rig
        .call(
            &binding,
            "harness.host_start",
            json!({"send_id":"open", "plan": named, "model": model()}),
        )
        .await;
    assert_eq!(opened["started"], true, "{opened}");
    rig.call(
        &binding,
        "session.adopt",
        json!({"send_id":"adopt", "plan": named}),
    )
    .await;

    rig.model_hold(true);
    let earlier = started(
        &rig,
        &binding,
        json!({"send_id":"earlier", "prompt":"earlier held turn LOAD_TURN"}),
    )
    .await;
    request_reached(&rig, "earlier held turn").await;
    assert_eq!(stored_run(&rig, &binding, &earlier).state, "active");

    let reference = binding.session_ref().unwrap();
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage_no;
    let send_id = json!(["prefrontal-core", "late"]).to_string();
    let delivery_id = format!(
        "{}{reference}:{lineage}:{}:join",
        crate::runner::DELIVERY_PREFIX,
        crate::runner::send::short(&send_id)
    );
    let pause = Arc::new(AdmissionPause::default());
    // Let the runner bind the steer to the held turn, but stop the host adapter
    // before it can post the steer to OpenCode.
    ADMISSION_PAUSES
        .lock()
        .unwrap()
        .insert(delivery_id.clone(), pause.clone());
    let delayed = tokio::spawn({
        let rig = rig.clone();
        let binding = binding.clone();
        async move {
            rig.call(
                &binding,
                "session.send",
                json!({"send_id":"late", "prompt":"late steer words", "delivery":"steer"}),
            )
            .await
        }
    });
    timeout(Duration::from_secs(30), pause.reached.notified())
        .await
        .expect("the steer was not held before OpenCode admission");
    let initial: crate::runner::SendRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.send(&send_id))
        .unwrap()
        .unwrap();
    assert_eq!(Some(initial.run_id.as_str()), earlier.as_str());

    rig.model_hold(false);
    let ended = settle(&rig.runner, &binding, &earlier, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");

    // Start the next turn directly in OpenCode. It does not wait for the runner's
    // sender whose handoff is paused.
    rig.model_hold(true);
    let successor_mid = crate::opencode2::message_id();
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/prompt"),
        Some(&json!({"id":successor_mid, "text":"successor held turn", "delivery":"queue"})),
    );
    request_reached(&rig, "successor held turn").await;
    assert!(server_message_ids(&rig, native).contains(&successor_mid));
    pause.go.notify_one();
    let sent = timeout(Duration::from_secs(30), delayed)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        sent["run_id"], earlier,
        "the original steer target changed: {sent}"
    );
    rig.model_hold(false);
    request_reached(&rig, "late steer words").await;

    let mid = rig
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(delivery_id))
        .unwrap()
        .unwrap()
        .host_metadata
        .unwrap()
        .message_id
        .0;
    let successor = rig.runner.person_run_of(&reference, &successor_mid);
    let entries = timeout(Duration::from_secs(30), async {
        loop {
            let entries = rig.runner.entry_runs(&reference);
            if entries.iter().any(|(id, _)| id == &mid) {
                break entries;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the runner did not store the late steer");
    let ids = server_message_ids(&rig, native);
    let position = |mid| ids.iter().position(|id| id == mid).unwrap();
    assert!(position(&successor_mid) < position(&mid), "{ids:?}");
    // The original starter must be outside the eight-row intake page.
    assert!(position(&mid) >= 8);
    assert_eq!(
        entries
            .iter()
            .find(|(id, _)| id == &mid)
            .unwrap()
            .1
            .as_deref(),
        Some(successor.as_str()),
        "late steer must be stored under the successor run"
    );
    let after = settle(&rig.runner, &binding, &json!(successor), 30).await;
    assert_eq!(after["state"], "completed", "{after}");
    let ids = server_message_ids(&rig, native);
    let position = |mid| ids.iter().position(|id| id == mid).unwrap();
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    let replies = |between: &[String]| {
        rig.runner
            .store
            .snapshot(&reference, |tx| {
                let mut owners = Vec::new();
                for id in between {
                    if let Some(reply) = tx
                        .entry_index_by_mid(&lineage, id)?
                        .filter(|entry| entry.role == "assistant")
                    {
                        owners.push(reply.run_id);
                    }
                }
                Ok(owners)
            })
            .unwrap()
    };
    let expected = vec![Some(successor)];
    assert_eq!(
        replies(&ids[position(&successor_mid) + 1..position(&mid)]),
        expected,
        "OpenCode must have stored the successor's reply before the steer"
    );
    assert_eq!(
        replies(&ids[position(&mid) + 1..]),
        expected,
        "the reply after the steer must belong to the successor run"
    );
    let ended = rig
        .call(&binding, "run.status", json!({"run_id": earlier}))
        .await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let final_send: crate::runner::SendRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.send(&send_id))
        .unwrap()
        .unwrap();
    assert_eq!(final_send.accepted_at, initial.accepted_at);
    assert_eq!(final_send.delivery_id, initial.delivery_id);
    assert_eq!(final_send.run_id, initial.run_id);
    assert!(stored_run(&rig, &binding, &earlier)
        .steers
        .contains(&send_id));
    rig.running.shutdown().await;
}
