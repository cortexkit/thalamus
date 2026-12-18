//! A run started behind a steer that waited for it, on the real host. A provider's notice waits
//! on the idle session for the next run; the owner's queued prompt starts that run, and
//! the notice joins it. The run must read `active` while its turn runs, so its model
//! requests are answered rather than refused as waiting for the run to start.
use super::*;

mod late_steer;

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn aft(binding: &super::super::Binding) -> super::super::Binding {
    let mut sender = binding.clone();
    sender.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "aft".into(),
    });
    sender
}

/// What the server and the runner hold now, for a failure's message.
fn snapshot(rig: &Rig, binding: &super::super::Binding) -> String {
    let native = native_of(rig, binding);
    let inbox = server_api(rig, "GET", &format!("/api/session/{native}/inbox"), None);
    let reference = binding.session_ref().unwrap();
    let sends: Vec<super::super::SendRecord> =
        rig.runner.store.read(&reference, |tx| tx.sends()).unwrap();
    let handed: Vec<String> = sends
        .iter()
        .map(|send| {
            let receipt = rig
                .ledger
                .lock()
                .unwrap()
                .record(&thalamus_harness::contract::DeliveryId(
                    send.delivery_id.clone(),
                ))
                .unwrap();
            format!(
                "{} {} run={} delivered={:?} receipt={:?} mid={:?}",
                send.send_id,
                send.delivery_id,
                send.run_id,
                send.delivered.as_ref().map(|d| d.r#as.clone()),
                receipt.as_ref().map(|r| r.state.clone()),
                receipt
                    .and_then(|r| r.host_metadata)
                    .map(|ids| ids.message_id.0)
            )
        })
        .collect();
    format!(
        "server ids {:?}\ninbox {inbox}\nsends {handed:#?}",
        server_message_ids(rig, &native)
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_run_started_behind_a_waiting_steer_is_active_while_its_turn_runs() {
    let rig = Rig::start("real-oc-steer-before-start").await;
    let binding = rig.binding("ses_steerbeforestart1");
    let mut named = plan(&["aft", "prefrontal-core"]);
    named["senders"] = json!([{"module": "aft"}]);
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "INITIAL_TURN", "send_id": "initial", "model": model(),
                "plan": named}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");

    // A notice that a tool is still running can't start a run, so it waits.
    let notice = json!({"prompt": "WAITING_NOTICE", "send_id": "aft:bash-reminder:task:1",
        "notice": true, "delivery": ["tool_result", "steer"],
        "dedupe_key": "aft:bash-task:task", "expires_at_ms": now_ms() + 600_000});
    let waiting = rig
        .call(&aft(&binding), "session.send", notice.clone())
        .await;
    assert_eq!(waiting["state"], "pending", "{waiting}");

    // The owner's legacy queued prompt starts the next run, which the notice joins.
    let native = native_of(&rig, &binding);
    let earlier = server_message_ids(&rig, &native);
    let before = rig.captures().len();
    let sent_at = std::time::Instant::now();
    rig.call(
        &binding,
        "session.send",
        json!({"prompt": "OWNER_TURN", "send_id": "owner", "delivery": "queue",
            "model": model()}),
    )
    .await;
    let reference = binding.session_ref().unwrap();
    let owner: super::super::SendRecord = rig
        .runner
        .store
        .read(&reference, |tx| {
            tx.send(&json!(["prefrontal-core", "owner"]).to_string())
        })
        .unwrap()
        .unwrap();
    let run_id = json!(owner.run_id);

    // The turn runs on the owner's prompt: the run reads `active` well within the
    // plugin's 30 s busy wait.
    loop {
        let status = rig
            .call(&binding, "run.status", json!({"run_id": run_id}))
            .await;
        if status["state"] != "pending" {
            break;
        }
        assert!(
            sent_at.elapsed() < std::time::Duration::from_secs(10),
            "the run stayed pending while its turn ran: {status}\n{}",
            snapshot(&rig, &binding)
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let status = settle(&rig.runner, &binding, &run_id, 60).await;
    assert_eq!(
        status["state"],
        "completed",
        "{status}\n{}",
        snapshot(&rig, &binding)
    );

    // The owner's message is the turn's first new row, and its run started on it.
    let start_mid = rig
        .ledger
        .lock()
        .unwrap()
        .record(&thalamus_harness::contract::DeliveryId(
            owner.delivery_id.clone(),
        ))
        .unwrap()
        .and_then(|receipt| receipt.host_metadata)
        .map(|ids| ids.message_id.0)
        .expect("the owner's prompt was handed over");
    let added: Vec<String> = server_message_ids(&rig, &native)
        .into_iter()
        .filter(|id| !earlier.contains(id))
        .collect();
    assert_eq!(
        added.first(),
        Some(&start_mid),
        "the notice started a turn of its own\n{}",
        snapshot(&rig, &binding)
    );
    let run: super::super::RunRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.run(&owner.run_id))
        .unwrap()
        .unwrap();
    assert_eq!(run.start_message.as_deref(), Some(start_mid.as_str()));

    // The turn's first model request carries the owner's words; the notice reaches the
    // model in the same run.
    let requests: Vec<String> = rig
        .captures()
        .into_iter()
        .skip(before)
        .map(|request| request["body"]["messages"].to_string())
        .collect();
    assert!(
        requests.first().is_some_and(|r| r.contains("OWNER_TURN")),
        "{requests:?}"
    );
    assert!(
        requests.iter().any(|r| r.contains("WAITING_NOTICE")),
        "{requests:?}"
    );
    let joined = rig.call(&aft(&binding), "session.send", notice).await;
    assert_eq!(joined["run_id"], run_id, "{joined}");
    assert_eq!(joined["delivered"]["as"], "step", "{joined}");
    rig.running.shutdown().await;
}
