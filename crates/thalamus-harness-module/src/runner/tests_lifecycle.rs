use super::*;
use crate::bridge::shim_v4::{Batch, Message, WindowIngest};

fn key() -> String {
    owner().session_ref().unwrap()
}

fn advance(f: &Fixture, ms: u64) {
    f.clock.fetch_add(ms, Ordering::SeqCst);
}

async fn finished() -> compaction_tests::Hosted {
    let h = compaction_tests::hosted();
    let mut opening = send("idle-opening", "opening");
    opening["plan"] = compaction_tests::rendering_plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    h.f.host.answer(&h.f.host.only(), "answer", None);
    h.f.observe(&key()).await;
    h
}

#[tokio::test]
async fn missing_quiescent_host_is_parked_without_an_observation_relaunch() {
    let h = finished().await;
    let before = h.read().await;
    let original = h.f.runner.session(&key()).unwrap().unwrap();
    let attempts = h.f.host.relaunch_order.lock().unwrap().len();
    forget_hosts(&h.f.host);
    h.f.runner.observe(&key()).await;
    let parked = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(parked.parked);
    assert!(parked.parked_recovery);
    assert_eq!(h.f.host.relaunch_order.lock().unwrap().len(), attempts);
    assert_eq!(h.read().await["messages"], before["messages"]);
    h.f.call(&owner(), "session.send", send("next", "observation-next"))
        .await
        .unwrap();
    let resumed = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(!resumed.parked_recovery);
    assert_eq!(
        resumed.host.unwrap().native_id,
        original.host.unwrap().native_id
    );
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn orderly_shutdown_parks_quiescent_history_without_deleting_it() {
    let mut h = finished().await;
    let before = h.read().await;
    let original = h.f.runner.session(&key()).unwrap().unwrap();
    h.f.runner.shutdown().await.unwrap();
    let parked = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(parked.parked);
    assert!(parked.parked_recovery);
    let host = original.host.unwrap();
    assert!(h.f.host.sessions.lock().unwrap()[&host.id.0].ended);
    assert!(!h.f.host.sessions.lock().unwrap()[&host.id.0].deleted);
    h.restart();
    h.f.runner.recover().await.unwrap();
    assert_eq!(h.read().await["messages"], before["messages"]);
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 1);
    h.f.call(&owner(), "session.send", send("next", "shutdown-next"))
        .await
        .unwrap();
    assert_eq!(
        h.f.runner
            .session(&key())
            .unwrap()
            .unwrap()
            .host
            .unwrap()
            .native_id,
        host.native_id
    );
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn quiescence_requires_complete_and_settled_window_evidence() {
    for obstruction in [
        "run",
        "held_call",
        "reconciliation",
        "retired_lineage_reconciliation",
        "native_pending",
        "settled_native",
        "prepared_cut",
        "preparing_cut",
        "live_control",
        "pending_command",
        "missing_window",
        "unreadable_window",
    ] {
        let h = finished().await;
        let reference = key();
        assert!(
            h.f.runner.quiescent(&reference),
            "{obstruction}: fixture was not idle"
        );
        match obstruction {
            "preparing_cut" => {
                h.f.runner
                    .preparing_cuts
                    .lock()
                    .unwrap()
                    .insert(reference.clone());
            }
            "pending_command" | "missing_window" | "unreadable_window" => {
                h.f.store.with_conn_fenced(|conn| {
                    match obstruction {
                        "pending_command" => conn.execute("INSERT INTO harness_runner_user_command VALUES (?1,'held','held','{\"next_pull_ms\":999999999}',NULL)", [&reference])?,
                        "missing_window" => conn.execute("DELETE FROM harness_runner_window_transport WHERE session_ref=?1", [&reference])?,
                        _ => conn.execute("UPDATE harness_runner_window_transport SET record='unreadable' WHERE session_ref=?1", [&reference])?,
                    };
                    Ok(())
                }).unwrap();
            }
            _ => h
                .f
                .runner
                .store
                .write(&reference, |tx| {
                    match obstruction {
                        "run" | "held_call" => {
                            let mut run: RunRecord = tx.runs()?.remove(0);
                            if obstruction == "run" {
                                run.state = "pending".into();
                            } else {
                                run.held_calls
                                    .push(cortexkit_role_llm_runner::run::HeldCall::new(
                                        "call", "read", "tools", "approval", 1,
                                    ));
                            }
                            tx.put_run(&run.run_id, &run)?;
                        }
                        "reconciliation" | "retired_lineage_reconciliation" => {
                            let mut send: SendRecord = tx.sends()?.remove(0);
                            if obstruction == "retired_lineage_reconciliation" {
                                send.lineage = "retired-lineage".into();
                            }
                            send.delivered =
                                Some(cortexkit_role_llm_runner::send::Delivered::new("unknown"));
                            send.reconcile_deadline_ms = Some(999999999);
                            tx.put_send(&send.send_id, &send)?;
                        }
                        "native_pending" | "settled_native" => {
                            tx.defer_native_input(
                                "deferred",
                                &json!({"info":{"id":"deferred","role":"assistant"},"parts":[]}),
                                obstruction == "settled_native",
                            )?;
                        }
                        "prepared_cut" => tx.put_prepared_cut(&json!({"ready":false}))?,
                        "live_control" => {
                            let (_, mut transport) = tx.transport()?;
                            transport["live_controls"] = json!({"control":{}});
                            tx.put_transport(&transport)?;
                        }
                        _ => unreachable!(),
                    }
                    Ok(())
                })
                .unwrap(),
        }
        assert!(
            !h.f.runner.quiescent(&reference),
            "{obstruction} authorized parking"
        );
    }
}

/// A user message OpenCode stored but no batch took in yet is complete: its live entry
/// only records that its start was announced. A step refused before any batch leaves
/// that entry in place, and it must not keep the session off a run boundary, or no plan
/// change would ever apply. An assistant message, or an entry whose role isn't
/// recorded, still does.
#[tokio::test]
async fn a_user_message_not_yet_taken_in_does_not_hold_off_a_run_boundary() {
    for (role, blocks) in [
        (Some("user"), false),
        (Some("assistant"), true),
        (None, true),
    ] {
        let h = finished().await;
        let reference = key();
        h.f.runner
            .store
            .write(&reference, |tx| {
                let mut info = json!({"id":"msg_not_taken_in"});
                if let Some(role) = role {
                    info["role"] = json!(role);
                }
                crate::runner::subscribe::record_message(
                    tx,
                    &json!({"info":info,"parts":[]}),
                    false,
                )
            })
            .unwrap();
        assert_eq!(!h.f.runner.quiescent(&reference), blocks, "{role:?}");
    }
}

#[tokio::test]
async fn a_native_held_call_blocks_parking_even_after_the_run_ended() {
    let h = finished().await;
    let reference = key();
    assert!(h.f.runner.quiescent(&reference));
    h.f.host
        .held
        .lock()
        .unwrap()
        .push(cortexkit_role_llm_runner::run::HeldCall::new(
            "call", "read", "tools", "approval", 1,
        ));
    let mut guard = Some(h.f.runner.lock(&reference).await);
    let mut session = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(!h
        .f
        .runner
        .park_quiescent(&reference, &mut session, &mut guard, false)
        .await
        .unwrap());
    assert!(!h.f.host.session(|host| host.ended));
    assert!(!h.f.runner.session(&reference).unwrap().unwrap().parked);
}

#[tokio::test]
async fn a_cut_announced_during_stop_retains_eager_recovery() {
    let h = finished().await;
    let reference = key();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_stop.lock().unwrap() = Some((entered_tx, released));
    let runner = h.f.runner.clone();
    let key = reference.clone();
    let parking = tokio::spawn(async move {
        let mut guard = Some(runner.lock(&key).await);
        let mut session = runner.session(&key).unwrap().unwrap();
        runner
            .park_quiescent(&key, &mut session, &mut guard, false)
            .await
    });
    entered.await.unwrap();
    h.f.runner
        .preparing_cuts
        .lock()
        .unwrap()
        .insert(reference.clone());
    release.send(()).unwrap();
    assert!(parking.await.unwrap().is_err());
    let current = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(!current.parked);
    assert!(current.parked_recovery);
    assert!(!h.f.runner.recovery_status()["pending"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn native_work_queued_behind_parking_wakes_the_host() {
    let h = finished().await;
    let reference = key();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_stop.lock().unwrap() = Some((entered_tx, released));
    let runner = h.f.runner.clone();
    let key = reference.clone();
    let parking = tokio::spawn(async move {
        let mut guard = Some(runner.lock(&key).await);
        let mut session = runner.session(&key).unwrap().unwrap();
        runner
            .park_quiescent(&key, &mut session, &mut guard, false)
            .await
    });
    entered.await.unwrap();
    let queued = async {
        let _guard = h.f.runner.lock(&reference).await;
        h.f.runner
            .store
            .write(&reference, |tx| {
                tx.defer_native_input(
                    "after-stop",
                    &json!({"info":{"id":"after-stop","role":"assistant"},"parts":[]}),
                    false,
                )
            })
            .unwrap();
    };
    tokio::pin!(queued);
    assert!(futures_util::poll!(queued.as_mut()).is_pending());
    release.send(()).unwrap();
    parking.await.unwrap().unwrap();
    queued.await;
    assert!(!h.f.runner.quiescent(&reference));
    h.f.runner.sweep().await;
    assert!(!h.f.runner.session(&reference).unwrap().unwrap().parked);
    assert!(!h.f.host.session(|host| host.ended));
}

#[tokio::test]
async fn window_batches_leave_deferred_crash_tail_reads_to_first_need() {
    let h = finished().await;
    let reference = key();
    let lineage = h.f.runner.session(&reference).unwrap().unwrap().lineage;
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.parked_recovery = true;
            tx.put_session(&session, h.f.runner.now())
        })
        .unwrap();
    let reads = h.f.host.history_reads.load(Ordering::SeqCst);
    h.f.runner
        .batch(
            &reference,
            Batch {
                lineage,
                base: None,
                messages: vec![],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(h.f.host.history_reads.load(Ordering::SeqCst), reads);
    assert!(
        h.f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .parked_recovery
    );
    h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(
        !h.f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .parked_recovery
    );
    assert!(h.f.host.history_reads.load(Ordering::SeqCst) > reads);
}

#[tokio::test]
async fn parked_send_continues_the_same_history_and_tags() {
    let mut h = finished().await;
    let before = h.read().await;
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    let original_host = session.host.clone().unwrap();
    let status =
        h.f.call(&owner(), "send.status", json!({"send_id":"opening"}))
            .await
            .unwrap();
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    let parked = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(parked.parked, "idle private server was not parked");
    assert_eq!(parked.ended_reason, None);
    assert!(h.f.host.sessions.lock().unwrap()[&original_host.id.0].ended);
    assert!(!h.f.host.sessions.lock().unwrap()[&original_host.id.0].deleted);
    assert_eq!(
        h.read().await,
        before,
        "cached read must preserve tags and envelopes"
    );
    assert_eq!(
        h.f.call(&owner(), "send.status", json!({"send_id":"opening"}))
            .await
            .unwrap(),
        status
    );
    assert_eq!(
        h.f.host.launches.lock().unwrap().len(),
        1,
        "cached reads woke the host"
    );
    h.restart();
    h.f.runner.recover().await.unwrap();
    assert_eq!(
        h.f.host.launches.lock().unwrap().len(),
        1,
        "module restart woke a parked host"
    );
    h.f.call(&owner(), "session.send", send("idle-next", "next"))
        .await
        .unwrap();
    let resumed = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(!resumed.parked);
    assert_eq!(resumed.lineage, session.lineage);
    assert_eq!(resumed.host.unwrap().native_id, original_host.native_id);
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 2);
    h.f.host.answer(&h.f.host.only(), "second answer", None);
    h.f.observe(&key()).await;
    let after = h.read().await;
    let old = before["messages"].as_array().unwrap();
    assert_eq!(&after["messages"].as_array().unwrap()[..old.len()], old);
    assert_eq!(after["messages"].as_array().unwrap().len(), old.len() + 2);
    assert_eq!(h.f.host.history_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn parked_batch_is_unacknowledged_until_relaunch_and_replayed_once() {
    let h = finished().await;
    let reference = key();
    let parent = h.f.host.session(|host| {
        serde_json::from_str::<Value>(&host.rows[0]).unwrap()["info"]["id"].clone()
    });
    let message = json!({"info":{"id":"delayed-finish","role":"assistant","parentID":parent,
        "finish":"stop","time":{"created":7,"completed":8}},
        "parts":[{"id":"delayed-text","type":"text","text":"already in native history"}]});
    h.f.host.push_raw(&message.to_string());
    let lineage = h.f.runner.session(&reference).unwrap().unwrap().lineage;
    let retry = || Batch {
        lineage: lineage.clone(),
        base: None,
        messages: vec![Message {
            mid: "delayed-finish".into(),
            live: false,
            point_read: false,
            digest: store::transcript::digest(&message),
            model_digest: None,
            edit: None,
            tags: vec![],
            tag_rendered: Some(false),
            message: message.clone(),
        }],
        steps: vec![],
        refusal: None,
        resync: None,
    };
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&reference).unwrap().unwrap().parked);
    assert_eq!(
        h.f.runner.batch(&reference, retry()).await.unwrap_err(),
        "host_parked"
    );
    assert!(h
        .f
        .runner
        .store
        .snapshot(&reference, |tx| tx.message_assignment("delayed-finish"))
        .unwrap()
        .is_none());
    h.f.runner.awaken(&reference).await.unwrap();
    h.f.runner.open(&reference).await.unwrap();
    let first = h.f.runner.batch(&reference, retry()).await.unwrap();
    let count =
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .entry_count;
    let again = h.f.runner.batch(&reference, retry()).await.unwrap();
    assert_eq!(
        serde_json::to_value(first.assigned).unwrap(),
        serde_json::to_value(again.assigned).unwrap()
    );
    assert_eq!(
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.entry_catalog(&lineage))
            .unwrap()
            .entry_count,
        count
    );
    let page = h.read().await;
    assert_eq!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["mid"] == "delayed-finish")
            .count(),
        1
    );
}

#[tokio::test]
async fn an_active_run_and_its_held_call_are_never_parked() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-held", "held"))
        .await
        .unwrap();
    *f.host.held.lock().unwrap() = vec![cortexkit_role_llm_runner::run::HeldCall::new(
        "held-call",
        "read",
        "aft",
        "consent",
        123,
    )];
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.observe(&key()).await;
    let before = f
        .call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert!(!f.runner.session(&key()).unwrap().unwrap().parked);
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap(),
        before
    );
    assert!(before["held_calls"].as_array().unwrap().len() == 1);
    assert!(!f.host.session(|session| session.ended));
}

#[tokio::test]
async fn held_tool_records_survive_parking_and_relaunch() {
    let h = compaction_tests::hosted();
    let mut opening = send("held work", "first");
    opening["plan"] = compaction_tests::plan();
    let reply = h.f.call(&owner(), "session.send", opening).await.unwrap();
    *h.f.host.held.lock().unwrap() = vec![cortexkit_role_llm_runner::run::HeldCall::new(
        "read", "read", "aft", "consent", 123,
    )];
    h.f.observe(&key()).await;
    let held =
        h.f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap();
    assert_eq!(held["held_calls"][0]["call_key"], "read");
    h.f.host.answer(&h.f.host.only(), "tool", Some("read"));
    h.f.host.held.lock().unwrap().clear();
    h.f.observe(&key()).await;
    // A completed run may retain tool-call records for later explicit readers.
    // A still-running held call is covered by the active-run exclusion test.
    let runs: Vec<RunRecord> = h.f.runner.store.snapshot(&key(), |tx| tx.runs()).unwrap();
    let run_id = &runs[0].run_id;
    let calls =
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap();
    let page = h.read().await;
    let call_bytes = calls.to_string();
    assert!(!calls["calls"].as_array().unwrap().is_empty());
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&key()).unwrap().unwrap().parked);
    assert_eq!(h.read().await.to_string(), page.to_string());
    assert_eq!(
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap(),
        calls
    );
    h.f.call(&owner(), "session.send", send("after-held", "next"))
        .await
        .unwrap();
    let after = h.read().await;
    let old = page["messages"].as_array().unwrap();
    assert_eq!(&after["messages"].as_array().unwrap()[..old.len()], old);
    let after_calls =
        h.f.call(&owner(), "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap();
    assert_eq!(after_calls.to_string(), call_bytes);
}

#[tokio::test]
async fn idle_backstop_ends_an_abandoned_run_and_lands_nothing_afterwards() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-stuck", "stuck"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.sweep().await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active");
    advance(&f, 2);
    f.runner.sweep().await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert_eq!(result["reason"], "host_exited");
    let ended: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(
        ended.end_detail,
        Some(json!({"cause":"idle_backstop","stall_ms":300_001}))
    );
    assert!(result.get("detail").is_none());
    assert!(f.runner.session(&key()).unwrap().unwrap().parked);
    let rows = f.host.sessions.lock().unwrap()[&host].rows.clone();
    let requests = f.host.sessions.lock().unwrap()[&host].model_requests;
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(f.host.sessions.lock().unwrap()[&host].rows, rows);
    assert_eq!(
        f.host.sessions.lock().unwrap()[&host].model_requests,
        requests
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap(),
        result
    );
}

/// A head's run that the idle backstop ends leaves the head's host running and the
/// session unparked: a person may be attached to that host, and a parked head that
/// failed to relaunch would refuse every read and send.
#[tokio::test]
async fn idle_backstop_never_parks_a_head_or_stops_its_host() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("head-stuck", "stuck"))
        .await
        .unwrap();
    let mut session = f.runner.session(&key()).unwrap().unwrap();
    session.head = true;
    f.runner
        .store
        .write(&key(), |tx| {
            tx.put_session(&session, f.clock.load(Ordering::SeqCst))
        })
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 300_001);
    f.runner.sweep().await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id":reply["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert!(
        !f.runner.session(&key()).unwrap().unwrap().parked,
        "the idle backstop parked a head"
    );
    assert!(
        !f.host.sessions.lock().unwrap()[&host].ended,
        "the idle backstop stopped a head's host"
    );
}

async fn executing_tool_stays_active(tool: &str) {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("waiting", "waiting"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(&json!({"info":{"id":"waiting-assistant","role":"assistant","parentID":parent,"time":{"created":5}},
        "parts":[{"id":"waiting-tool","type":"tool","tool":tool,"callID":"waiting-call","state":{"status":"running","input":{}}}]}).to_string());
    f.observe(&key()).await;
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    assert!(!f.runner.session(&key()).unwrap().unwrap().parked);
    assert!(!f.host.sessions.lock().unwrap()[&host].ended);
}

#[tokio::test]
async fn an_executing_tool_is_not_an_idle_stall() {
    executing_tool_stays_active("read").await;
}

#[tokio::test]
async fn a_permission_prompt_inside_a_tool_is_not_an_idle_stall() {
    // OpenCode awaits permission inside the running tool and normally stays Busy.
    // A recorded running call also protects it if the host briefly reports Idle.
    executing_tool_stays_active("bash").await;
}

#[tokio::test]
async fn a_question_waiting_on_a_person_is_not_an_idle_stall() {
    executing_tool_stays_active("question").await;
}

#[tokio::test]
async fn new_events_reset_the_idle_backstop_and_busy_hosts_have_no_deadline() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("idle-events", "stuck"))
        .await
        .unwrap();
    advance(&f, 1_000_000);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.ingest_events(&key(), crate::bridge::shim_v4::EventBatch {
        batch: vec![json!({"type":"message.part.delta","properties":{"messageID":"live","partID":"text","field":"text","delta":"progress"}})],
        gap: false,
    }).await.unwrap();
    f.runner.sweep().await;
    advance(&f, 299_999);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "active"
    );
    advance(&f, 2);
    f.runner.sweep().await;
    assert_eq!(
        f.call(&owner(), "run.status", json!({"run_id":reply["run_id"]}))
            .await
            .unwrap()["state"],
        "interrupted"
    );
}

#[tokio::test]
async fn a_new_finished_batch_resets_the_backstop_without_display_events() {
    let f = fixture();
    let reply = f
        .call(&owner(), "session.send", send("stuck", "batch-progress"))
        .await
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().busy = false;
    f.runner.sweep().await;
    advance(&f, 299_999);
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let message = json!({"info":{"id":"fresh-progress","role":"assistant","parentID":parent,
        "finish":"unknown","time":{"created":5,"completed":6}},
        "parts":[{"id":"fresh-text","type":"text","text":"new committed progress"}]});
    f.host.push_raw(&message.to_string());
    let lineage = f.runner.session(&key()).unwrap().unwrap().lineage;
    f.runner
        .batch(
            &key(),
            Batch {
                lineage,
                base: None,
                messages: vec![Message {
                    mid: "fresh-progress".into(),
                    live: false,
                    point_read: false,
                    digest: store::transcript::digest(&message),
                    model_digest: None,
                    edit: None,
                    tags: vec![],
                    tag_rendered: Some(false),
                    message,
                }],
                steps: vec![],
                refusal: None,
                resync: None,
            },
        )
        .await
        .unwrap();
    advance(&f, 2);
    f.runner.sweep().await;
    let run: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(
        run.state, "active",
        "a new batch did not reset the idle deadline"
    );
    advance(&f, 299_999);
    f.runner.sweep().await;
    let run: RunRecord = f
        .runner
        .store
        .snapshot(&key(), |tx| tx.run_state(reply["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "interrupted");
}

/// A relaunched host may hold messages written while it was stopped. Until its plugin's
/// first step batch reports OpenCode's array, the plugin holds event-learned messages and
/// the module reads nothing from the host on its own; that batch captures the host.
#[tokio::test]
async fn a_relaunched_host_is_uncaptured_until_its_first_batch() {
    let h = finished().await;
    let reference = key();
    assert_eq!(
        h.f.runner.open(&reference).await.unwrap().fields["capture_first"],
        false,
        "a worker's first host began its history with this module"
    );
    advance(&h.f, 60_001);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&reference).unwrap().unwrap().parked);
    h.f.runner.awaken(&reference).await.unwrap();
    assert_eq!(
        h.f.runner.open(&reference).await.unwrap().fields["capture_first"],
        true
    );
    let session = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(!h.f.runner.host_captured(&reference, &session));

    let parent = h.f.host.session(|host| {
        serde_json::from_str::<Value>(&host.rows[0]).unwrap()["info"]["id"].clone()
    });
    let message = json!({"info":{"id":"written-while-stopped","role":"assistant","parentID":parent,
        "finish":"stop","time":{"created":7,"completed":8}},
        "parts":[{"id":"stopped-text","type":"text","text":"written while the host was stopped"}]});
    h.f.host.push_raw(&message.to_string());
    let batch = Batch {
        lineage: session.lineage.clone(),
        base: None,
        messages: vec![Message {
            mid: "written-while-stopped".into(),
            live: false,
            point_read: false,
            digest: store::transcript::digest(&message),
            model_digest: None,
            edit: None,
            tags: vec![],
            tag_rendered: Some(false),
            message: message.clone(),
        }],
        steps: vec![],
        refusal: None,
        resync: None,
    };
    h.f.runner.batch(&reference, batch).await.unwrap();
    assert!(h.f.runner.host_captured(&reference, &session));
    assert_eq!(
        h.f.runner.open(&reference).await.unwrap().fields["capture_first"],
        false
    );
}
