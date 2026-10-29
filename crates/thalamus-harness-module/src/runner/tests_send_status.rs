//! Send polling reads the same durable receipt as a retry, without advancing work.
use super::*;

#[tokio::test]
async fn native_landing_during_a_reconciliation_read_is_not_a_transcript_failure() {
    use thalamus_harness::{
        contract::{DeliveryId, LandedVia},
        ledger::{LandedEvidence, ReceiptState, Timestamp},
    };

    let f = fixture();
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    let started = f
        .call(&owner(), "session.send", send("hello", "handoff"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
    let id = DeliveryId(sends[0].delivery_id.clone());
    let receipt = f.ledger.lock().unwrap().record(&id).unwrap().unwrap();
    assert_eq!(receipt.state, ReceiptState::OutcomeUnknown);
    let landed = ReceiptState::Landed {
        via: LandedVia::Native,
        evidence: LandedEvidence::HostHistory {
            message_id: receipt.host_metadata.unwrap().message_id,
        },
    };
    let host_id = f.host.only();
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let session = sessions.get_mut(&host_id).unwrap();
        session.rows.append(&mut session.pending_user_rows);
    }
    let (entered, reading) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.host.pause_next_message.lock().unwrap() = Some((entered, resumed));
    let status = json!({"method":"run.status", "params":{"run_id":started["run_id"]}}).to_string();
    let binding = owner();
    let (observed, ()) = tokio::join!(f.runner.dispatch(&binding, status.as_bytes()), async {
        reading.await.unwrap();
        f.ledger
            .lock()
            .unwrap()
            .transition(&id, landed.clone(), Timestamp(1_000_001))
            .unwrap();
        resume.send(()).unwrap();
    });
    let observed: Value = serde_json::from_str(&observed.unwrap()).unwrap();
    assert_eq!(observed["state"], "active", "{observed}");
    assert_eq!(
        f.ledger.lock().unwrap().record(&id).unwrap().unwrap().state,
        landed
    );
    assert!(f.batch_for(&key, vec![]).await);
    let delivered = f
        .call(&owner(), "send.status", json!({"send_id":"handoff"}))
        .await
        .unwrap();
    assert_eq!(delivered["delivered"]["as"], "turn", "{delivered}");
}

async fn status(f: &Fixture, send_id: &str) -> Value {
    f.call(&owner(), "send.status", json!({"send_id": send_id}))
        .await
        .unwrap()
}

async fn queue_steer(f: &Fixture) -> Value {
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.runner.observe(&owner().session_ref().unwrap()).await;
    let params = json!({"send_id":"queued", "prompt":"follow up", "delivery":["steer"]});
    let reply = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    assert!(reply["submission_id"].is_string());
    assert_eq!(status(f, "queued").await, reply);
    params
}

#[tokio::test]
async fn send_status_and_resend_keep_the_joined_run_after_restart() {
    let mut f = fixture();
    let params = queue_steer(&f).await;
    let starting = f
        .call(&owner(), "session.send", send("next run", "next"))
        .await
        .unwrap();
    assert_eq!(starting["state"], "pending");
    let session_ref = owner().session_ref().unwrap();
    f.runner.observe(&session_ref).await;
    f.confirm_step().await;
    let reply = status(&f, "queued").await;
    let joined = status(&f, "next").await;
    assert_eq!(reply["delivered"]["as"], "step", "{reply}");
    assert!(reply["delivered"]["ref"].is_string());
    assert_eq!(reply["run_id"], joined["run_id"]);
    assert_eq!(
        f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap(),
        reply
    );
    f.restart();
    assert_eq!(status(&f, "queued").await, reply);
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap(),
        reply
    );
}

#[tokio::test]
async fn send_status_unknown_send_is_terminal_and_requests_are_strict() {
    let f = fixture();
    for admitted in [false, true] {
        if admitted {
            f.call(&owner(), "session.send", send("hello", "known"))
                .await
                .unwrap();
        }
        let error = f
            .call(&owner(), "send.status", json!({"send_id":"missing"}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "unknown_send");
        assert!(!errors::is_retryable(&error.code));
    }
    for (params, field) in [
        (json!({"send_id":"known", "prompt":"unexpected"}), "prompt"),
        (json!({"send_id": 3}), "send_id"),
        (json!({}), "send_id"),
        (json!({"send_id":""}), "send_id"),
    ] {
        let error = f.call(&owner(), "send.status", params).await.unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.unwrap()["field"], field);
    }
    let retry = f
        .call(&owner(), "session.send", send("hello", "known"))
        .await
        .unwrap();
    assert_eq!(status(&f, "known").await, retry);
}

#[tokio::test]
async fn send_status_writes_and_dispatches_nothing_even_when_work_is_ready() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let params = json!({"send_id":"queued", "prompt":"later", "delivery":["idle_start"]});
    let queued = f.call(&owner(), "session.send", params).await.unwrap();
    assert_eq!(queued["state"], "pending");
    f.host.answer(&f.host.only(), "done", None);
    f.clock.fetch_add(1000, Ordering::SeqCst);
    let writes = f.runner.store.write_transactions();
    let rows = f.host.session(|s| s.rows.clone());
    let sql_changes = f.store.with_conn(|c| Ok(c.total_changes())).unwrap();
    assert_eq!(status(&f, "queued").await, queued);
    f.call(&owner(), "send.status", json!({"send_id":"missing"}))
        .await
        .unwrap_err();
    f.call(
        &owner(),
        "send.status",
        json!({"send_id":"queued", "typo":true}),
    )
    .await
    .unwrap_err();
    assert_eq!(f.runner.store.write_transactions(), writes);
    assert_eq!(f.host.session(|s| s.rows.clone()), rows);
    assert_eq!(
        f.store.with_conn(|c| Ok(c.total_changes())).unwrap(),
        sql_changes
    );
}

#[tokio::test]
async fn send_status_unconfirmed_steer_keeps_unknown_and_the_joined_run() {
    let mut f = fixture();
    let params = queue_steer(&f).await;
    let request = json!({"method":"session.send","params":send("next", "next")});
    let starting: Value = serde_json::from_str(
        &f.runner
            .dispatch(&owner(), request.to_string().as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(starting["state"], "pending");
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    let session_ref = owner().session_ref().unwrap();
    f.runner.observe(&session_ref).await;
    let (_, offered) = f.runner.window_state(&session_ref, None).unwrap();
    f.batch(vec![crate::bridge::shim_v4::Step {
        staged: offered.fields["pending_steers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value["id"].as_str().unwrap().to_owned())
            .collect(),
        ..Default::default()
    }])
    .await;
    f.clock
        .fetch_add(DELIVERY_RECONCILE_WAIT_MS, Ordering::SeqCst);
    f.runner.observe(&session_ref).await;
    // The first owner reply was pending while the old steer staged. Once that
    // handoff is settled unknown, replay advances the owner's durable send.
    assert_eq!(
        status(&f, "queued").await["delivered"],
        json!({"as":"unknown"})
    );
    let joined = f
        .call(&owner(), "session.send", send("next", "next"))
        .await
        .unwrap();
    let reply = status(&f, "queued").await;
    assert_eq!(reply["delivered"], json!({"as":"unknown"}));
    assert_eq!(reply["run_id"], joined["run_id"]);
    f.restart();
    assert_eq!(status(&f, "queued").await, reply);
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap(),
        reply
    );
}

#[tokio::test]
async fn send_status_queued_turn_names_its_run_and_retraction_matches_retry() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let params = send("next", "queued");
    let queued = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending");
    assert_eq!(status(&f, "queued").await, queued);
    f.host.answer(&f.host.only(), "done", None);
    f.runner.observe(&owner().session_ref().unwrap()).await;
    let reply = status(&f, "queued").await;
    assert_eq!(reply["delivered"]["as"], "turn");
    assert_eq!(reply["run_id"], reply["delivered"]["ref"]);
    f.restart();
    assert_eq!(status(&f, "queued").await, reply);
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap(),
        reply
    );

    let retract = send("never deliver", "retract");
    let accepted = f
        .call(&owner(), "session.send", retract.clone())
        .await
        .unwrap();
    f.call(
        &owner(),
        "session.retract",
        json!({"submission_id":accepted["submission_id"]}),
    )
    .await
    .unwrap();
    let error = f
        .call(&owner(), "send.status", json!({"send_id":"retract"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "send_retracted");
    assert_eq!(
        f.call(&owner(), "session.send", retract).await.unwrap_err(),
        error
    );
}

#[tokio::test]
async fn send_status_uses_the_sender_namespace_and_owner_only_legacy_fallback() {
    let f = fixture();
    let mut first = send("owner", "shared");
    first["plan"] = worker_plan();
    first["plan"]["senders"] = json!([{"module":"magic-context"}]);
    let owner_reply = f
        .call(&owner(), "session.send", first.clone())
        .await
        .unwrap();
    let sender = binding_as("magic-context");
    let params = json!({"send_id":"shared", "prompt":"sender", "delivery":["tool_result"]});
    let sender_reply = f
        .call(&sender, "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(status(&f, "shared").await, owner_reply);
    assert_eq!(
        f.call(&sender, "send.status", json!({"send_id":"shared"}))
            .await
            .unwrap(),
        sender_reply
    );
    assert_eq!(
        f.call(&sender, "session.send", params).await.unwrap(),
        sender_reply
    );
    assert_eq!(
        f.call(
            &binding_as("aft"),
            "send.status",
            json!({"send_id":"shared"})
        )
        .await
        .unwrap_err()
        .code,
        "scope_owner_mismatch"
    );

    // Simulate a record written before sends were namespaced by sender.
    let session_ref = owner().session_ref().unwrap();
    let id = json!(["prefrontal-core", "shared"]).to_string();
    f.store.with_conn(|c| {
        c.execute("UPDATE harness_runner_send SET send_id='legacy', record=json_set(record, '$.send_id', 'legacy', '$.sender', NULL) WHERE session_ref=?1 AND send_id=?2", rusqlite::params![session_ref, id])?;
        Ok(())
    }).unwrap();
    assert_eq!(status(&f, "legacy").await, owner_reply);
    assert_eq!(
        f.call(&sender, "send.status", json!({"send_id":"legacy"}))
            .await
            .unwrap_err()
            .code,
        "unknown_send"
    );
}

#[tokio::test]
async fn send_status_final_receipt_names_its_run_even_without_a_live_run_row() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let run_id = first["run_id"].as_str().unwrap();
    let session_ref = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&session_ref, |tx| {
            let mut run: RunRecord = tx.run(run_id)?.unwrap();
            run.state = "pending".into();
            tx.put_run(run_id, &run)
        })
        .unwrap();
    let pending = status(&f, "first").await;
    assert_eq!(pending["delivered"]["as"], "turn");
    assert_eq!(pending["run_id"], run_id);
    f.store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM harness_runner_run WHERE session_ref=?1",
                [&session_ref],
            )?;
            Ok(())
        })
        .unwrap();
    let finished = status(&f, "first").await;
    assert_eq!(finished["delivered"], first["delivered"]);
    assert_eq!(finished["run_id"], run_id);
}

#[tokio::test]
async fn ordered_steer_waiting_on_a_tool_is_pending_until_the_next_step_and_survives_restart() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let mut tool_step = json!({
        "info":{"id":"held-step", "role":"assistant", "parentID":parent, "time":{"created":5}},
        "parts":[{"id":"held-part", "type":"tool", "callID":"held-call", "tool":"read", "state":{"status":"running", "input":{}}}]
    });
    f.host.push_raw(&tool_step.to_string());
    // OpenCode can accept the steer while the tool runs without writing its user
    // message until the next step. A successful handoff is not a delivery receipt.
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    let params = json!({"send_id":"held-steer", "prompt":"after the tool", "delivery":["steer"]});
    let queued = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    assert!(queued["submission_id"].is_string(), "{queued}");
    assert!(queued.get("delivered").is_none(), "{queued}");
    assert_eq!(status(&f, "held-steer").await, queued);
    assert_eq!(
        f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap(),
        queued
    );
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
    assert_eq!(f.host.session(|s| s.pending_user_rows.len()), 1);

    tool_step["info"]["finish"] = json!("tool-calls");
    tool_step["info"]["time"]["completed"] = json!(6);
    tool_step["parts"][0]["state"]["status"] = json!("completed");
    tool_step["parts"][0]["state"]["output"] = json!("tool finished");
    let host_id = f.host.only();
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let host = hosts.get_mut(&host_id).unwrap();
        host.rows[1] = tool_step.to_string();
        host.rows.append(&mut host.pending_user_rows);
        host.model_requests += 1;
    }
    f.runner.observe(&owner().session_ref().unwrap()).await;
    f.confirm_step().await;
    let delivered = status(&f, "held-steer").await;
    assert_eq!(delivered["delivered"]["as"], "step", "{delivered}");
    assert!(delivered["delivered"]["ref"].is_string());
    assert_eq!(delivered["run_id"], first["run_id"]);
    assert_eq!(
        f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap(),
        delivered
    );
    f.restart();
    assert_eq!(status(&f, "held-steer").await, delivered);
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap(),
        delivered
    );
    assert_eq!(f.host.session(|s| s.rows.len()), 3);
    assert_eq!(f.host.session(|s| s.pending_user_rows.len()), 0);
}

#[tokio::test]
async fn ordered_steer_host_row_while_a_tool_is_held_is_not_a_model_step_receipt() {
    let mut h = super::compaction_tests::hosted();
    h.f.call(&owner(), "session.send", send("opening", "opening"))
        .await
        .unwrap();
    h.f.host.answer(&h.f.host.only(), "opening answer", None);
    h.f.runner.observe(&owner().session_ref().unwrap()).await;
    let joined =
        h.f.call(&owner(), "session.send", send("held turn", "held-turn"))
            .await
            .unwrap();
    let parent = h.f.host.session(|s| {
        serde_json::from_str::<Value>(s.rows.last().unwrap()).unwrap()["info"]["id"].clone()
    });
    let mut tool = json!({"info":{"id":"held-native-call", "role":"assistant", "parentID":parent, "time":{"created":5}}, "parts":[{"type":"tool", "callID":"held", "tool":"read", "state":{"status":"running", "input":{}}}]});
    h.f.host.push_raw(&tool.to_string());
    let params =
        json!({"send_id":"native-steer", "prompt":"queued while held", "delivery":["steer"]});
    let reply =
        h.f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let record =
        h.f.runner
            .store
            .read(&session_ref, |tx| tx.sends::<SendRecord>())
            .unwrap()
            .into_iter()
            .find(|s| s.delivery == "steer")
            .unwrap();
    let receipt =
        h.f.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(record.delivery_id))
            .unwrap()
            .unwrap();
    assert!(matches!(
        receipt.state,
        thalamus_harness::ledger::ReceiptState::Landed {
            via: thalamus_harness::contract::LandedVia::Native,
            evidence: thalamus_harness::ledger::LandedEvidence::HostHistory { .. }
        }
    ));
    let message_id = receipt.host_metadata.unwrap().message_id.0;
    assert!(h.f.host.session(|s| s
        .rows
        .iter()
        .any(|row| serde_json::from_str::<Value>(row).unwrap()["info"]["id"] == message_id)));
    // A native HostHistory receipt confirms the user-row write even while the
    // tool is still held; it supplies no model-step evidence.
    assert_eq!(reply["state"], "pending", "{reply}");
    assert!(reply["submission_id"].is_string());
    assert!(reply.get("delivered").is_none());
    assert_eq!(status(&h.f, "native-steer").await, reply);
    assert_eq!(
        h.f.call(&owner(), "session.send", params.clone())
            .await
            .unwrap(),
        reply
    );

    tool["info"]["finish"] = json!("tool-calls");
    tool["info"]["time"]["completed"] = json!(6);
    tool["parts"][0]["state"]["status"] = json!("completed");
    tool["parts"][0]["state"]["output"] = json!("released");
    let host_id = h.f.host.only();
    h.f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host_id)
        .unwrap()
        .rows[3] = tool.to_string();
    h.f.host.push_raw(&json!({"info":{"id":"after-held", "role":"assistant", "parentID":message_id, "time":{"created":7}}, "parts":[]}).to_string());
    let without_steer: Vec<String> =
        h.f.step_message_ids()
            .into_iter()
            .filter(|mid| mid != &message_id)
            .collect();
    h.f.confirm_input(&without_steer).await;
    assert_eq!(status(&h.f, "native-steer").await["state"], "pending");
    h.f.confirm_input(&h.f.step_message_ids()).await;
    let delivered = status(&h.f, "native-steer").await;
    assert_eq!(
        delivered["delivered"],
        json!({"as":"step", "ref":message_id})
    );
    assert_eq!(delivered["run_id"], joined["run_id"]);
    h.restart();
    assert_eq!(status(&h.f, "native-steer").await, delivered);
    assert_eq!(
        h.f.call(&owner(), "session.send", params).await.unwrap(),
        delivered
    );
}

#[tokio::test]
async fn ordered_steer_written_but_never_carried_by_a_model_step_stays_unknown_after_run_end() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let params = json!({"send_id":"not-in-a-step", "prompt":"late steer", "delivery":["steer"]});
    let pending = f
        .call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(pending["state"], "pending");
    f.host
        .answer(&f.host.only(), "ended without the steer", None);
    let session_ref = owner().session_ref().unwrap();
    f.observe(&session_ref).await;
    f.observe(&session_ref).await;
    let unknown = status(&f, "not-in-a-step").await;
    assert_eq!(unknown["delivered"], json!({"as":"unknown"}));
    assert_eq!(unknown["run_id"], first["run_id"]);
    f.restart();
    f.confirm_step().await;
    assert_eq!(status(&f, "not-in-a-step").await, unknown);
    assert_eq!(
        f.call(&owner(), "session.send", params).await.unwrap(),
        unknown
    );
}

/// A first run whose model step is held on a running tool call, as OpenCode shows it.
fn held_tool_step(f: &Fixture) -> Value {
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let step = json!({
        "info":{"id":"held-step", "role":"assistant", "parentID":parent, "time":{"created":5}},
        "parts":[{"id":"held-part", "type":"tool", "callID":"held-call", "tool":"read", "state":{"status":"running", "input":{}}}]
    });
    f.host.push_raw(&step.to_string());
    step
}

/// The tool call of [`held_tool_step`] finishes, and the host takes its next model step.
fn release_held_tool(f: &Fixture, mut step: Value) {
    step["info"]["finish"] = json!("tool-calls");
    step["info"]["time"]["completed"] = json!(6);
    step["parts"][0]["state"]["status"] = json!("completed");
    step["parts"][0]["state"]["output"] = json!("tool finished");
    let host_id = f.host.only();
    let mut hosts = f.host.sessions.lock().unwrap();
    let host = hosts.get_mut(&host_id).unwrap();
    host.rows[1] = step.to_string();
    host.model_requests += 1;
}

fn host_rows_with(f: &Fixture, text: &str) -> usize {
    f.host
        .session(|s| s.rows.iter().filter(|row| row.contains(text)).count())
}

/// `session.send` straight to the runner, without the fixture's plugin emulation.
async fn send_alone(f: &Fixture, params: Value) -> Value {
    let body = json!({"method": "session.send", "params": params}).to_string();
    serde_json::from_str(&f.runner.dispatch(&owner(), body.as_bytes()).await.unwrap()).unwrap()
}

async fn send_without_staging_its_row(f: &Fixture, params: Value) -> Value {
    let entered = super::super::send::observe_steer_row_wait();
    let reply = send_alone(f, params);
    tokio::pin!(reply);
    tokio::select! {
        biased;
        entered = entered => entered.unwrap(),
        result = &mut reply => panic!("send answered before its row wait: {result}"),
    }
    let started = tokio::time::Instant::now();
    let reply = reply.await;
    assert!(started.elapsed() >= std::time::Duration::from_secs(2));
    reply
}

fn steer_record(f: &Fixture, wire_send_id: &str) -> SendRecord {
    f.runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| {
            tx.sends::<SendRecord>()
        })
        .unwrap()
        .into_iter()
        .find(|send| send.send_id.contains(wire_send_id))
        .unwrap()
}

#[tokio::test]
async fn an_ordered_steer_sent_during_a_held_call_is_written_before_its_reply_and_rides_the_next_step(
) {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let step = held_tool_step(&f);
    let session_ref = owner().session_ref().unwrap();
    // The plugin stages the steer's watch offer while the send waits; the reply is
    // checked against the host's rows the moment the send answers.
    let mut changes = f.runner.store.changes(&session_ref);
    let done = tokio::sync::Notify::new();
    let send = async {
        let reply = send_alone(
            &f,
            json!({"send_id":"held-steer", "prompt":"steer while held", "delivery":["steer"]}),
        )
        .await;
        let written = host_rows_with(&f, "steer while held");
        done.notify_one();
        (reply, written)
    };
    let stage = async {
        let mut staged = std::collections::BTreeSet::new();
        loop {
            tokio::select! {
                changed = changes.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    f.stage_new_offers(&session_ref, &mut staged).await;
                }
                _ = done.notified() => return,
            }
        }
    };
    let ((reply, written), ()) = tokio::join!(send, stage);
    assert_eq!(reply["state"], "pending", "{reply}");
    assert_eq!(
        written, 1,
        "the send answered before the steer's row was written to the host"
    );
    // The held call is released right after the reply: the next model step carries
    // the steer, once, into the run it joined.
    release_held_tool(&f, step);
    f.runner.observe(&session_ref).await;
    f.confirm_step().await;
    let delivered = status(&f, "held-steer").await;
    assert_eq!(delivered["delivered"]["as"], "step", "{delivered}");
    assert_eq!(delivered["run_id"], first["run_id"]);
    assert_eq!(host_rows_with(&f, "steer while held"), 1);
}

#[tokio::test(start_paused = true)]
async fn an_ordered_steer_whose_row_misses_the_wait_is_requeued_never_posted_after_the_loop_stops()
{
    let f = fixture();
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let step = held_tool_step(&f);
    let session_ref = owner().session_ref().unwrap();
    // No plugin stages the offer within the wait: the send answers pending.
    let reply = send_without_staging_its_row(
        &f,
        json!({"send_id":"late-steer", "prompt":"steer staged late", "delivery":["steer"]}),
    )
    .await;
    assert_eq!(reply["state"], "pending", "{reply}");
    assert_eq!(host_rows_with(&f, "steer staged late"), 0);
    let chosen = steer_record(&f, "late-steer");
    assert_eq!(chosen.delivery, "steer");
    // The held call finishes and the loop stops with a final answer; only then does
    // the plugin stage the offer.
    release_held_tool(&f, step);
    f.host.answer(&f.host.only(), "final answer", None);
    f.stage_new_offers(&session_ref, &mut Default::default())
        .await;
    f.runner.observe(&session_ref).await;
    assert_eq!(
        host_rows_with(&f, "steer staged late"),
        0,
        "a steer row was posted after the host's loop stopped"
    );
    let requeued = steer_record(&f, "late-steer");
    assert_eq!(
        requeued.delivery, "",
        "the steer did not return to the queue"
    );
    assert_ne!(requeued.delivery_id, chosen.delivery_id);
    assert_eq!(
        f.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(chosen.delivery_id))
            .unwrap()
            .unwrap()
            .state,
        thalamus_harness::ledger::ReceiptState::NotSent {
            reason: thalamus_harness::ledger::NotSentReason::NoLongerCurrent
        }
    );
    assert_eq!(status(&f, "late-steer").await["state"], "pending");
    // The owner's next turn is the next boundary: the steer goes out ahead of it and
    // rides that run's first step.
    f.call(&owner(), "session.send", send("next turn", "next"))
        .await
        .unwrap();
    f.confirm_step().await;
    let next = status(&f, "next").await;
    assert!(next["run_id"].is_string(), "{next}");
    let delivered = status(&f, "late-steer").await;
    assert_eq!(delivered["delivered"]["as"], "step", "{delivered}");
    assert_eq!(delivered["run_id"], next["run_id"]);
    assert_eq!(host_rows_with(&f, "steer staged late"), 1);
}

#[tokio::test(start_paused = true)]
async fn an_ordered_steer_with_an_expiry_expires_when_its_loop_stops_before_its_row() {
    let f = fixture();
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    let step = held_tool_step(&f);
    let session_ref = owner().session_ref().unwrap();
    let reply = send_without_staging_its_row(
        &f,
        json!({"send_id":"expiring-steer", "prompt":"steer with expiry", "delivery":["steer"], "expires_at_ms": 9_000_000_000_u64}),
    )
    .await;
    assert_eq!(reply["state"], "pending", "{reply}");
    release_held_tool(&f, step);
    f.host.answer(&f.host.only(), "final answer", None);
    f.stage_new_offers(&session_ref, &mut Default::default())
        .await;
    f.runner.observe(&session_ref).await;
    assert_eq!(status(&f, "expiring-steer").await["state"], "expired");
    assert_eq!(host_rows_with(&f, "steer with expiry"), 0);
}

#[tokio::test(start_paused = true)]
async fn an_ordered_steer_retracted_while_its_send_waits_is_never_posted() {
    let f = fixture();
    f.call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    held_tool_step(&f);
    let entered = super::super::send::observe_steer_row_wait();
    let binding = owner();
    let body = json!({"method":"session.send","params":{"send_id":"withdraw-while-waiting","prompt":"withdraw me","delivery":["steer"]}}).to_string();
    let waiting = f.runner.dispatch(&binding, body.as_bytes());
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        entered = entered => entered.unwrap(),
        result = &mut waiting => panic!("send answered before its row wait: {result:?}"),
    }
    let pending = status(&f, "withdraw-while-waiting").await;
    assert_eq!(pending["state"], "pending", "{pending}");
    let retracted = f
        .call(
            &owner(),
            "session.retract",
            json!({"submission_id":pending["submission_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(retracted, "retracted");
    assert_eq!(waiting.await.unwrap_err().code, "send_retracted");
    assert_eq!(host_rows_with(&f, "withdraw me"), 0);
}

#[tokio::test(start_paused = true)]
async fn a_steer_waiting_for_its_row_holds_neither_the_session_lock_nor_the_send_gate() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("first", "first"))
        .await
        .unwrap();
    held_tool_step(&f);
    let session_ref = owner().session_ref().unwrap();
    let body = json!({"method":"session.send", "params": {"send_id":"waiting-steer", "prompt":"steer that waits", "delivery":["steer"]}}).to_string();
    let steer_owner = owner();
    let entered = super::super::send::observe_steer_row_wait();
    let waiting = f.runner.dispatch(&steer_owner, body.as_bytes());
    tokio::pin!(waiting);
    // The steer send reaches its wait for the row, which nothing stages.
    tokio::select! {
        biased;
        entered = entered => entered.unwrap(),
        result = &mut waiting => panic!("the steer send answered without waiting for its row: {result:?}"),
    }
    assert!(
        f.runner.try_lock(&session_ref).is_some(),
        "the session lock is held while a steer waits for its row"
    );
    let bound = std::time::Duration::from_secs(30);
    let head_body = json!({"method":"session.head","params":{}}).to_string();
    let head = tokio::time::timeout(bound, f.runner.dispatch(&steer_owner, head_body.as_bytes()))
        .await
        .expect("session.head waited behind a steer's wait")
        .unwrap();
    let head: Value = serde_json::from_str(&head).unwrap();
    assert_eq!(head["last_run_state"]["run_id"], first["run_id"]);
    // Another send is not serialized behind the wait either.
    let other = json!({"method":"session.send","params":{"send_id":"queued-behind","prompt":"queued","delivery":"queue"}}).to_string();
    tokio::time::timeout(bound, f.runner.dispatch(&steer_owner, other.as_bytes()))
        .await
        .expect("a concurrent send waited behind a steer's wait")
        .unwrap();
    let reply: Value = serde_json::from_str(&waiting.await.unwrap()).unwrap();
    assert_eq!(reply["state"], "pending", "{reply}");
}
