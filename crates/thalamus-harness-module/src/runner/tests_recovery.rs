use super::*;

#[tokio::test]
async fn startup_reconciles_uncertain_handoffs_against_native_history() {
    for landed in [false, true] {
        let mut f = fixture();
        *f.host.defer_next_landing.lock().unwrap() = true;
        *f.host.defer_next_user_write.lock().unwrap() = !landed;
        f.call(&owner(), "session.send", send("uncertain", "handoff"))
            .await
            .unwrap();
        forget_hosts(&f.host);
        f.restart();
        f.runner.recover().await.unwrap();
        let key = owner().session_ref().unwrap();
        let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
        let receipt = f
            .ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(
                sends[0].delivery_id.clone(),
            ))
            .unwrap()
            .unwrap();
        if landed {
            assert!(matches!(
                receipt.state,
                thalamus_harness::ledger::ReceiptState::Landed { .. }
            ));
        } else {
            assert!(matches!(
                receipt.state,
                thalamus_harness::ledger::ReceiptState::NotSent { .. }
            ));
            let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
            assert_eq!(runs[0].state, "interrupted");
            assert_eq!(runs[0].reason.as_deref(), Some("runner_crash"));
        }
    }
}

/// A prompt handed over before a restart and never stored may still be held by the host
/// to run later, as OpenCode 2 parks prompts in a session's inbox. Recovery asks the host
/// to withdraw it before counting the send as not sent, so it never runs after all; while
/// the host can't be asked, the send stays unresolved.
#[tokio::test]
async fn recovery_withdraws_an_unstored_prompt_the_host_still_holds() {
    let mut f = fixture();
    *f.host.defer_next_landing.lock().unwrap() = true;
    *f.host.defer_next_user_write.lock().unwrap() = true;
    f.call(&owner(), "session.send", send("parked", "handoff"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let receipt = |f: &Fixture| {
        let sends: Vec<SendRecord> = f.runner.store.read(&key, |tx| tx.sends()).unwrap();
        f.ledger
            .lock()
            .unwrap()
            .record(&thalamus_harness::contract::DeliveryId(
                sends[0].delivery_id.clone(),
            ))
            .unwrap()
            .unwrap()
    };
    let message = receipt(&f).host_metadata.unwrap().message_id.0;
    f.host.parked.lock().unwrap().insert(message.clone());
    *f.host.fail_withdraw.lock().unwrap() = true;
    forget_hosts(&f.host);
    f.restart();
    let _ = f.runner.recover().await;
    assert_eq!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::OutcomeUnknown,
        "a prompt the host may still run is not counted as not sent"
    );
    assert!(f.host.parked.lock().unwrap().contains(&message));

    *f.host.fail_withdraw.lock().unwrap() = false;
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    assert!(
        f.host.parked.lock().unwrap().is_empty(),
        "the held prompt was withdrawn"
    );
    assert!(matches!(
        receipt(&f).state,
        thalamus_harness::ledger::ReceiptState::NotSent { .. }
    ));
    let runs: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
    assert_eq!(runs[0].state, "interrupted");
}

#[tokio::test]
async fn admitted_and_send_recorded_sends_are_recovered() {
    for point in ["Admitted", "SendRecorded", "PlanStale"] {
        let mut f = fixture();
        f.call(&owner(), "session.send", send("hello", point))
            .await
            .unwrap();
        let key = owner().session_ref().unwrap();
        // Model a crash before transcript ingestion, keeping the admitted send/run.
        f.store.with_conn_fenced(|conn| {
            conn.execute("DELETE FROM harness_runner_entry_part WHERE session_ref=?1", [&key])?;
            conn.execute("DELETE FROM harness_runner_entry WHERE session_ref=?1", [&key])?;
            conn.execute("DELETE FROM harness_runner_message_index WHERE session_ref=?1", [&key])?;
            conn.execute("UPDATE harness_runner_window SET row_count=0,first_ordinal=0,cut=NULL,seed_required=0 WHERE session_ref=?1", [&key])?;
            conn.execute("UPDATE harness_runner_lineage SET entry_count=0,host_count=0,last_mid=NULL,last_assistant_ordinal=NULL,latest_attributed_run=NULL,source_epoch=NULL,source_revision=NULL,source_cursor=NULL,tagged_through=NULL,projection_through=NULL WHERE session_ref=?1", [&key])?;
            Ok(())
        }).unwrap();
        f.runner
            .store
            .write(&key, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                if point == "PlanStale" {
                    session.registrations.push(Registration {
                        module_id: "missing".into(),
                        preset: None,
                        names: vec!["missing".into()],
                        dropped: vec![],
                    });
                }
                tx.put_session(&session, f.runner.now())?;
                let mut send: SendRecord = tx.sends::<SendRecord>()?.remove(0);
                send.delivered = None;
                send.prompt = Some("hello".into());
                tx.put_send(&send.send_id, &send)?;
                let mut run: RunRecord = tx.run(&send.run_id)?.unwrap();
                run.state = "pending".into();
                run.start_message = None;
                tx.put_run(&run.run_id, &run)
            })
            .unwrap();
        let cut = tempfile::tempdir().unwrap();
        let (_, fresh_ledger) = crate::tests::open(&cut.path().join("cut-ledger.db"));
        f.ledger = fresh_ledger;
        f.host = FakeHost::new(f.ledger.clone(), Some(f.provider.clone()));
        f.restart();
        f.runner.recover().await.unwrap();
        let recovered: Vec<RunRecord> = f.runner.store.read(&key, |tx| tx.runs()).unwrap();
        if point == "PlanStale" {
            assert_eq!(recovered[0].state, "interrupted");
            assert_eq!(recovered[0].reason.as_deref(), Some("runner_crash"));
            // A runner never ends a session for a failed relaunch (llm-runner): the
            // session stays, parked, with the reason recorded.
            let session = f.runner.session(&key).unwrap().unwrap();
            assert_eq!(session.ended_reason, None);
            assert_eq!(session.relaunch_failure.as_deref(), Some("plan_stale"));
            assert!(session.parked);
            assert_eq!(
                f.host.session(|s| s.rows.len()),
                0,
                "a refused re-admission sent the prompt"
            );
            // The next send tries the relaunch again; it still fails, so that send's
            // run ends `error` with `host_relaunch_failed`, and nothing reaches the host.
            let reply = f
                .call(&owner(), "session.send", send("again", "again"))
                .await
                .unwrap();
            let run_id = reply["run_id"].as_str().unwrap().to_owned();
            let run: RunRecord = f
                .runner
                .store
                .read(&key, |tx| tx.run(&run_id))
                .unwrap()
                .unwrap();
            assert_eq!(run.state, "error");
            assert_eq!(
                run.error.as_ref().unwrap()["class"],
                cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED
            );
            assert_eq!(f.host.session(|s| s.rows.len()), 0);
            let session = f.runner.session(&key).unwrap().unwrap();
            assert_eq!(session.ended_reason, None, "the session stays");
            continue;
        }
        assert_eq!(recovered[0].state, "active", "{point}");
        f.host.answer(&f.host.only(), "recovered", None);
        let result = f
            .call(
                &owner(),
                "run.result",
                json!({"run_id":recovered[0].run_id}),
            )
            .await
            .unwrap();
        assert_eq!(result["state"], "completed", "{point}: {result}");
        assert_eq!(f.host.session(|s| s.rows.len()), 2);
    }
}

#[tokio::test]
async fn startup_parks_quiescent_sessions_until_a_send_needs_the_host() {
    // A restart must not launch one server per retained idle session. Native
    // state is reconciled on first need, while cached history stays readable.
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "idle"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", None);
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        f.call(&owner(), "session.head", json!({})).await.unwrap()["last_run_state"]["state"],
        "completed"
    );
    let reference = owner().session_ref().unwrap();
    let original = f.runner.session(&reference).unwrap().unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(session.launches, 1);
    assert!(session.parked);
    assert_eq!(f.history().len(), 2);
    assert_eq!(
        f.call(&owner(), "session.read", json!({})).await.unwrap()["messages"],
        before["messages"]
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    assert_eq!(
        f.runner
            .poll(&mut stream)
            .unwrap()
            .iter()
            .filter(|e| e["runner_event"] == "resume")
            .count(),
        1
    );
    f.call(&owner(), "session.send", send("next", "after-restart"))
        .await
        .unwrap();
    let resumed = f.runner.session(&reference).unwrap().unwrap();
    assert!(!resumed.parked);
    assert_eq!(resumed.lineage, original.lineage);
    assert_eq!(
        resumed.host.unwrap().native_id,
        original.host.unwrap().native_id
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 2);
    f.host.answer(&f.host.only(), "second answer", None);
    let after = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let old = before["messages"].as_array().unwrap();
    assert_eq!(&after["messages"].as_array().unwrap()[..old.len()], old);
    assert_eq!(after["messages"].as_array().unwrap().len(), old.len() + 2);
}

#[tokio::test]
async fn startup_still_eagerly_recovers_a_nonterminal_run() {
    let mut f = fixture();
    let sent = f
        .call(&owner(), "session.send", send("unfinished", "active-crash"))
        .await
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    assert_eq!(f.host.launches.lock().unwrap().len(), 2);
    let result = f
        .call(&owner(), "run.result", json!({"run_id":sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert_eq!(result["reason"], "runner_crash");
}

#[tokio::test]
async fn tool_result_recorded_and_terminal_recover_without_a_second_terminal() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "terminal"))
        .await
        .unwrap();
    f.host
        .answer(&f.host.only(), "done", Some("completed_call"));
    let before = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    let after = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(before, after);
    let calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(calls["calls"][0]["outcome"], "succeeded");
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from":"start"}))
        .await
        .unwrap();
    assert_eq!(
        f.runner
            .poll(&mut stream)
            .unwrap()
            .iter()
            .filter(|e| e["runner_event"] == "run_ended")
            .count(),
        1
    );
}

#[tokio::test]
async fn undispatched_call_is_dropped_from_reads_and_every_later_model_view() {
    let mut f = compaction_tests::hosted().f;
    let compaction = f.runner.compaction().unwrap();
    let first = f
        .call(&owner(), "session.send", send("hello", "cut"))
        .await
        .unwrap();
    let session_ref = owner().session_ref().unwrap();
    let old = f.runner.session(&session_ref).unwrap().unwrap();
    let raw = json!({"info":{"id":"msg_cut", "role":"assistant", "sessionID":old.host.as_ref().unwrap().native_id.0,
        "parentID":f.host.session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone()),
        "finish":"tool-calls", "time":{"created":12,"completed":13}},
        "parts":[{"id":"prt_cut", "type":"tool", "callID":"never_dispatched", "tool":"read",
            "state":{"status":"pending", "input":{"filePath":"/never-executed"}}}]}).to_string();
    f.host.push_raw(&raw);
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert!(before.to_string().contains("never_dispatched"));
    let before_head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.set_compaction(compaction.clone());
    f.runner.recover().await.unwrap();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_ne!(page["history_version"], before["history_version"]);
    let after_head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(
        after_head["history_version"].as_u64().unwrap()
            > before_head["history_version"].as_u64().unwrap()
    );
    assert!(!page.to_string().contains("never_dispatched"));
    let result = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    let calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap();
    assert!(calls["calls"].as_array().unwrap().is_empty());
    use crate::bridge::shim_v4::WindowIngest;
    let view = f.runner.hold(&session_ref, 0).await.unwrap();
    let view = crate::runner::tool_result::Rendered {
        version: view["view"]["view_version"].as_u64().unwrap(),
        edits: serde_json::from_value(view["view"]["edits"].clone()).unwrap(),
    };
    assert!(
        matches!(&view.edits[..], [crate::bridge::shim::Edit::RemoveMessage { mid }] if mid == "msg_cut")
    );
    let replay = serde_json::to_string(&view.edits).unwrap();
    f.restart();
    f.runner.set_compaction(compaction);
    let next = f.runner.hold(&session_ref, 0).await.unwrap();
    let next = crate::runner::tool_result::Rendered {
        version: next["view"]["view_version"].as_u64().unwrap(),
        edits: serde_json::from_value(next["view"]["edits"].clone()).unwrap(),
    };
    assert_eq!(serde_json::to_string(&next.edits).unwrap(), replay);
    assert_eq!(next.version, view.version);
    assert!(
        f.host.session(|s| s.rows.contains(&raw)),
        "native bytes were changed"
    );
}

#[tokio::test]
async fn tool_result_recorded_before_a_crash_is_not_dispatched_again() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "tool-result"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(
        &json!({"info":{"id":"msg_result", "role":"assistant", "parentID":parent,
        "finish":"tool-calls", "time":{"created":12,"completed":13}},
        "parts":[{"id":"prt_result", "type":"tool", "callID":"already_executed", "tool":"read",
            "state":{"status":"completed", "input":{}, "output":"durable result"}}]})
        .to_string(),
    );
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    let calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(calls["calls"].as_array().unwrap().len(), 1);
    assert_eq!(calls["calls"][0]["outcome"], "succeeded");
    let result = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "interrupted");
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
}

#[tokio::test]
async fn dropping_one_pending_call_preserves_executed_siblings_and_native_part_indexes() {
    use crate::bridge::shim::{Edit, Field};
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "siblings"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(
        &json!({"info":{"id":"msg_siblings", "role":"assistant", "parentID":parent,
        "finish":"tool-calls", "time":{"created":12,"completed":13}},
        "parts":[{"id":"prt_pending", "type":"tool", "callID":"never_executed", "tool":"read",
            "state":{"status":"pending", "input":{}}},
            {"id":"prt_done", "type":"tool", "callID":"executed_sibling", "tool":"read",
            "state":{"status":"completed", "input":{}, "output":"durable result"}}]})
        .to_string(),
    );
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert!(!page.to_string().contains("never_executed"));
    assert!(page.to_string().contains("executed_sibling"));
    let mut view = crate::runner::tool_result::Rendered {
        version: 0,
        edits: vec![Edit::Append {
            mid: "msg_siblings".into(),
            part: 0,
            field: Field::Output,
            text: "tag".into(),
        }],
    };
    let edits = f.runner.store.read(&key, |tx| tx.crash_edits()).unwrap();
    super::super::recovery::hide_dropped(&edits, &mut view.edits);
    assert!(matches!(view.edits[0], Edit::Append { part: 1, .. }));
    assert!(matches!(view.edits[1], Edit::RemovePart { part: 0, .. }));
    f.runner.recover().await.unwrap();
    let after = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(after["messages"], page["messages"]);
    assert_eq!(after["history_version"], page["history_version"]);
    assert_eq!(after["incarnation"], page["incarnation"]);
}

async fn many_retained_sessions(f: &Fixture) -> Vec<Binding> {
    let mut bindings = Vec::new();
    for index in 0..9 {
        let mut binding = owner();
        binding.identity.session = format!("recovery-{index}");
        f.call(&binding, "session.send", send("hello", "first"))
            .await
            .unwrap();
        bindings.push(binding);
    }
    bindings
}

fn request_frame(channel: u16, corr: u64, body: Value) -> subc_protocol::Frame {
    subc_protocol::Frame::build(
        subc_protocol::FrameType::Request,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        channel,
        if channel == 0 { 0 } else { 7 },
        corr,
        serde_json::to_vec(&body).unwrap(),
    )
    .unwrap()
}

async fn wait_for_recovery_pass(runner: &Runner) {
    loop {
        let finished = runner.wake.notified();
        tokio::pin!(finished);
        finished.as_mut().enable();
        let active = runner.recovery_pass_active();
        if !active {
            return;
        }
        finished.await;
    }
}

#[tokio::test(start_paused = true)]
async fn wire_health_answers_during_slow_recovery_with_at_most_four_hosts() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let mut f = fixture();
    let bindings = many_retained_sessions(&f).await;
    forget_hosts(&f.host);
    f.restart();
    *f.host.relaunch_delay.lock().unwrap() = std::time::Duration::from_secs(10);
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while f.host.relaunching.load(Ordering::SeqCst) < 4 {
            f.host.relaunch_started.notified().await;
        }
    })
    .await
    .expect("recovery did not start four hosts concurrently");
    let started = tokio::time::Instant::now();
    write_frame(
        &mut daemon,
        &request_frame(0, 11, json!({"op":"health.check"})),
    )
    .await
    .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
        .await
        .expect("health was blocked behind a ten-second relaunch")
        .unwrap();
    assert_eq!(response.header.ty, FrameType::Response);
    assert_eq!(response.header.corr, 11);
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    let mut new_session = owner();
    new_session.identity.session = "not-retained".into();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        f.call(&new_session, "session.head", json!({})),
    )
    .await
    .expect("a new session waited for unrelated recovery")
    .unwrap();
    let fresh = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        f.call(&new_session, "session.send", send("new host", "new-send")),
    )
    .await
    .expect("a fresh host launch queued behind the four recovery slots")
    .unwrap();
    assert!(matches!(
        fresh["state"].as_str(),
        Some("pending" | "active")
    ));
    assert_eq!(f.host.relaunching.load(Ordering::SeqCst), 4);
    assert_eq!(f.host.launches.lock().unwrap().len(), 10);
    assert!(f
        .host
        .launches
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .native_id
        .is_none());
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
    assert!(f
        .call(&bindings[0], "role.describe", json!({}))
        .await
        .is_ok());
    tokio::time::timeout(
        std::time::Duration::from_secs(31),
        wait_for_recovery_pass(&f.runner),
    )
    .await
    .unwrap();
    assert_eq!(f.host.peak_relaunching.load(Ordering::SeqCst), 4);
    assert_eq!(f.host.launches.lock().unwrap().len(), 19);
    for binding in bindings {
        f.call(&binding, "session.head", json!({})).await.unwrap();
    }
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_session_recovery_store_error_does_not_abort_other_sessions_or_control() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let mut f = fixture();
    let bindings = many_retained_sessions(&f).await;
    let bad = bindings
        .iter()
        .map(|binding| binding.session_ref().unwrap())
        .min()
        .unwrap();
    let original: String = f
        .store
        .with_conn(|conn| {
            let original = conn.query_row(
                "SELECT record FROM harness_runner_session WHERE session_ref=?1",
                [&bad],
                |row| row.get(0),
            )?;
            conn.execute(
                "UPDATE harness_runner_session SET record='{' WHERE session_ref=?1",
                [&bad],
            )?;
            Ok(original)
        })
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    write_frame(
        &mut daemon,
        &request_frame(0, 21, json!({"op":"health.check"})),
    )
    .await
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        wait_for_recovery_pass(&f.runner),
    )
    .await
    .unwrap();
    let health = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(health.header.ty, FrameType::Response);
    assert_eq!(health.header.corr, 21);
    assert!(
        !control.is_finished(),
        "one bad recovery stopped the module"
    );
    for binding in &bindings {
        if binding.session_ref().unwrap() == bad {
            assert_eq!(
                f.call(binding, "session.head", json!({}))
                    .await
                    .unwrap_err()
                    .code,
                "transient"
            );
        } else {
            f.call(binding, "session.head", json!({})).await.unwrap();
            let session = f
                .runner
                .session(&binding.session_ref().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(session.launches, 2, "a bad record aborted later recoveries");
        }
    }
    f.store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE harness_runner_session SET record=?1 WHERE session_ref=?2",
                [&original, &bad],
            )
        })
        .unwrap();
    // The unreadable record makes session.head fail before waiting for recovery.
    // After restoring it, advance past the failed startup recovery's retry deadline.
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    f.runner.sweep().await;
    assert_eq!(f.runner.session(&bad).unwrap().unwrap().launches, 2);
    assert!(f.runner.recovery_ready(&bad).is_ok());
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

fn recovery_wire(
    runner: Arc<Runner>,
) -> (
    tokio::io::DuplexStream,
    tokio::sync::mpsc::Receiver<subc_protocol::Frame>,
    tokio::task::JoinHandle<Result<(), crate::Error>>,
) {
    let (mut module, daemon) = tokio::io::duplex(16_384);
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let task = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    (daemon, rx, task)
}

async fn four_relaunches(f: &Fixture) {
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while f.host.relaunching.load(Ordering::SeqCst) < 4 {
            f.host.relaunch_started.notified().await;
        }
    })
    .await
    .expect("recovery did not launch four hosts");
}

async fn recovery_health(
    daemon: &mut tokio::io::DuplexStream,
    rx: &mut tokio::sync::mpsc::Receiver<subc_protocol::Frame>,
    corr: u64,
) {
    let started = tokio::time::Instant::now();
    subc_transport::write_frame(
        daemon,
        &request_frame(0, corr, json!({"op":"health.check"})),
    )
    .await
    .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
        .await
        .expect("health waited for session recovery")
        .unwrap();
    assert_eq!(response.header.ty, subc_protocol::FrameType::Response);
    assert_eq!(response.header.corr, corr);
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn requested_session_is_promoted_and_its_send_retry_waits_for_recovery() {
    let mut f = fixture();
    let bindings = many_retained_sessions(&f).await;
    let target = bindings
        .into_iter()
        .max_by_key(|binding| binding.session_ref().unwrap())
        .unwrap();
    let key = target.session_ref().unwrap();
    forget_hosts(&f.host);
    f.restart();
    *f.host.relaunch_delay.lock().unwrap() = std::time::Duration::from_secs(10);
    let (mut daemon, mut rx, control) = recovery_wire(f.runner.clone());
    four_relaunches(&f).await;
    assert!(!f.host.relaunch_order.lock().unwrap().contains(&key));
    let runner = f.runner.clone();
    let binding = target.clone();
    let started = tokio::time::Instant::now();
    let request = tokio::spawn(async move {
        runner
            .dispatch_with_deadline(
                &binding,
                json!({"method":"session.send", "params":send("hello", "first")})
                    .to_string()
                    .as_bytes(),
                tokio::time::Instant::now() + std::time::Duration::from_secs(21),
            )
            .await
    });
    recovery_health(&mut daemon, &mut rx, 31).await;
    assert!(
        !request.is_finished(),
        "a still-recovering send was refused instead of waiting"
    );
    let reply: Value = serde_json::from_str(
        &request
            .await
            .unwrap()
            .expect("promoted session missed the caller's deadline"),
    )
    .unwrap();
    assert_eq!(reply["state"], "finished");
    assert_eq!(started.elapsed(), std::time::Duration::from_secs(20));
    assert_eq!(f.host.relaunch_order.lock().unwrap()[4], key);
    assert_eq!(f.host.peak_relaunching.load(Ordering::SeqCst), 4);
    assert!(
        f.runner.recovery_pass_active(),
        "the caller waited for the whole backlog rather than its own session"
    );
    let session = f.runner.session(&key).unwrap().unwrap();
    let host = session.host.unwrap();
    assert_eq!(
        f.host.sessions.lock().unwrap()[&host.id.0].rows.len(),
        1,
        "retried send was written twice"
    );
    let mut stream = f
        .runner
        .subscribe(&target, &json!({"from":"start"}))
        .await
        .unwrap();
    assert!(!f.runner.poll(&mut stream).unwrap().is_empty());
    recovery_health(&mut daemon, &mut rx, 32).await;
    drop(daemon);
    assert!(control.await.unwrap().is_ok());
}

#[tokio::test(start_paused = true)]
async fn recovery_wait_timeout_returns_transient_without_blocking_health() {
    for caller_limit in [Some(std::time::Duration::from_secs(1)), None] {
        let mut f = fixture();
        let bindings = many_retained_sessions(&f).await;
        let target = bindings[0].clone();
        forget_hosts(&f.host);
        f.restart();
        *f.host.relaunch_delay.lock().unwrap() = std::time::Duration::from_secs(40);
        let (mut daemon, mut rx, control) = recovery_wire(f.runner.clone());
        four_relaunches(&f).await;
        let runner = f.runner.clone();
        let started = tokio::time::Instant::now();
        let request = tokio::spawn(async move {
            let body = json!({"method":"session.head", "params":{}}).to_string();
            match caller_limit {
                Some(limit) => {
                    runner
                        .dispatch_with_deadline(
                            &target,
                            body.as_bytes(),
                            tokio::time::Instant::now() + limit,
                        )
                        .await
                }
                None => runner.dispatch(&target, body.as_bytes()).await,
            }
        });
        recovery_health(&mut daemon, &mut rx, 41).await;
        assert!(!request.is_finished());
        let refusal = request
            .await
            .unwrap()
            .expect_err("the recovery wait exceeded its deadline");
        assert_eq!(refusal.code, "transient");
        assert!(cortexkit_role_llm_runner::errors::is_retryable(
            &refusal.code
        ));
        assert_eq!(
            started.elapsed(),
            caller_limit.unwrap_or(std::time::Duration::from_secs(30))
        );
        recovery_health(&mut daemon, &mut rx, 42).await;
        drop(daemon);
        assert!(control.await.unwrap().is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn a_transient_resume_timeout_retries_without_retiring_the_session() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "timeout-once"))
        .await
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    *f.host.refuse.lock().unwrap() = Some(json!({"error":"startup_timeout"}));
    f.runner.recover().await.unwrap();
    let key = owner().session_ref().unwrap();
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
    let health = crate::health::Health::default();
    health.runner(&f.runner);
    let pending = health.report().2["recovery"]["pending"].clone();
    assert_eq!(pending[0]["last_error"], "startup_timeout");
    assert_eq!(pending[0]["retry_in_ms"], 5000);
    f.runner.sweep().await;
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "retry ignored backoff"
    );
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    f.runner.sweep().await;
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
    assert_eq!(f.host.launches.lock().unwrap().len(), 2);
    assert!(health.report().2["recovery"]["pending"]
        .as_array()
        .unwrap()
        .is_empty());
    f.call(&owner(), "session.head", json!({})).await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_failed_recovery_history_read_retries_without_retiring_the_session() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "read-once"))
        .await
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    *f.host.fail_next_rows.lock().unwrap() =
        Some(thalamus_harness::read_surface::ReadError::TransportUnavailable);
    f.runner.recover().await.unwrap();
    let key = owner().session_ref().unwrap();
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
    assert_eq!(
        f.runner.recovery_status()["pending"][0]["last_error"],
        "recovery_history_unavailable"
    );
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    f.runner.sweep().await;
    assert!(f.runner.recovery_ready(&key).is_ok());
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
}

#[tokio::test]
async fn completed_tool_calls_and_page_cursors_survive_a_crash_seal() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "completed-calls"))
        .await
        .unwrap();
    let imported = json!({"info":{"id":"msg_imported_pending", "role":"assistant", "parentID":"unowned-import", "finish":"tool-calls", "time":{"created":1,"completed":2}},
        "parts":[{"id":"part_pending", "type":"tool", "callID":"never_dispatched_import", "tool":"read", "state":{"status":"pending","input":{}}}]}).to_string();
    let host = f.host.only();
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&host)
        .unwrap()
        .rows
        .insert(0, imported);
    f.host.answer(&host, "done", Some("completed-a"));
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[1]).unwrap()["info"]["id"].clone());
    f.host.push_raw(&json!({"info":{"id":"msg_completed_b", "role":"assistant", "parentID":parent,"finish":"stop","time":{"created":9,"completed":10}},
        "parts":[{"id":"part_b", "type":"tool", "callID":"completed-b", "metadata":{"providerExecuted":true}, "tool":"read", "state":{"status":"completed","input":{},"output":"retained result"}}]}).to_string());
    let page = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"],"limit":1}),
        )
        .await
        .unwrap();
    let cursor = page["next"].clone();
    assert!(cursor.is_string());
    let before = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let key = owner().session_ref().unwrap();
    let mut record = f.runner.session(&key).unwrap().unwrap();
    let original_calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(original_calls["calls"][0]["ordinal"], 3);
    assert_eq!(original_calls["calls"][1]["ordinal"], 4);
    f.store.with_conn(|conn| {
        conn.execute("UPDATE harness_runner_entry SET written_at=424242 WHERE session_ref=?1 AND lineage=?2 AND ordinal=3", rusqlite::params![key,record.lineage])?;
        Ok(())
    }).unwrap();
    let mut guard = Some(f.runner.lock(&key).await);
    f.runner
        .seal_cut(&key, &mut record, &mut guard)
        .await
        .unwrap();
    drop(guard);
    let durable: RunRecord = f
        .runner
        .store
        .read(&key, |tx| tx.run(first["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(
        durable.calls.len(),
        2,
        "the seal's durable commit erased completed calls"
    );
    assert!(durable.call_cursors.contains_key(cursor.as_str().unwrap()));
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    let calls = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(calls["calls"].as_array().unwrap().len(), 2);
    assert_eq!(calls["calls"][0]["tool_call_id"], "completed-a");
    assert_eq!(
        calls["calls"][0]["ordinal"],
        original_calls["calls"][0]["ordinal"]
    );
    assert_eq!(
        calls["calls"][1]["ordinal"],
        original_calls["calls"][1]["ordinal"]
    );
    let after = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"],"after":cursor}),
        )
        .await
        .unwrap();
    assert_eq!(after["calls"].as_array().unwrap().len(), 1);
    assert_eq!(after["calls"][0]["tool_call_id"], "completed-b");
    let transcript = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_ne!(transcript["history_version"], before["history_version"]);
    assert_eq!(transcript["messages"][1]["written_at"], 424242);
    assert!(transcript["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|entry| entry["ordinal"] != 2));
    let page = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(page["next_from_ordinal"], 2);
    let resumed = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":page["next_from_ordinal"],"limit":1}),
        )
        .await
        .unwrap();
    assert_eq!(resumed["messages"][0]["ordinal"], 3);
    let (count,distinct): (u64,u64) = f.store.with_conn(|conn|conn.query_row("SELECT COUNT(*),COUNT(DISTINCT native_mid || ':' || position) FROM harness_runner_call WHERE session_ref=?1 AND run_id=?2",rusqlite::params![key,first["run_id"].as_str().unwrap()],|row|Ok((row.get(0)?,row.get(1)?)))).unwrap();
    assert_eq!((count, distinct), (2, 2));
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
            .await
            .unwrap()["state"],
        "completed"
    );
}

#[tokio::test]
async fn unmappable_tool_call_positions_refuse_lineage_changed_instead_of_an_empty_page() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "unmappable"))
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "done", Some("retained-call"));
    f.call(
        &owner(),
        "run.tool_calls",
        json!({"run_id":first["run_id"]}),
    )
    .await
    .unwrap();
    let key = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            let mut run: RunRecord = tx.run(first["run_id"].as_str().unwrap())?.unwrap();
            run.calls[0].ordinal = 999;
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();
    let host = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&host).unwrap().rows.push(
        json!({"info":{"id":"drop-unmapped", "role":"assistant", "finish":"tool-calls", "time":{"created":1,"completed":2}},
            "parts":[{"type":"tool","tool":"read","callID":"pending-unmapped","state":{"status":"pending","input":{}}}]}).to_string());
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    assert!(f.runner.session(&key).unwrap().unwrap().parked_recovery);
    // The pending call was never observed before the crash. Reconcile the
    // native tail on first need before checking its retained call positions.
    f.call(&owner(), "session.head", json!({})).await.unwrap();
    let refusal = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "history_changed");
    let run: RunRecord = f
        .runner
        .store
        .read(&key, |tx| tx.run(first["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(run.calls.len(), 1, "an unmappable call was silently erased");
}

#[tokio::test(start_paused = true)]
async fn recovery_backoff_doubles_caps_and_never_prevents_idle_expiry() {
    let mut f = fixture();
    let mut params = send("hello", "retry-expiry");
    params["retention"] = json!(60);
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "session.read", json!({})).await.unwrap();
    // Keep recovery work pending without an active run, so the idle lineage
    // can still expire while host admission follows its retry backoff.
    f.runner
        .store
        .write(&owner().session_ref().unwrap(), |tx| {
            tx.defer_native_input(
                "unfinished-recovery",
                &json!({"info":{"id":"unfinished-recovery","role":"assistant"},"parts":[]}),
                false,
            )
        })
        .unwrap();
    forget_hosts(&f.host);
    f.restart();
    let mut previous = 0;
    for delay in [5, 10, 20, 40, 80, 160, 300, 300] {
        tokio::time::advance(std::time::Duration::from_secs(previous)).await;
        *f.host.refuse.lock().unwrap() = Some(json!({"error":"transport_unavailable"}));
        if previous == 0 {
            f.runner.recover().await.unwrap();
        } else {
            f.runner.sweep().await;
        }
        assert_eq!(
            f.runner.recovery_status()["pending"][0]["retry_in_ms"],
            delay * 1000
        );
        previous = delay;
    }
    f.clock.fetch_add(61_000, Ordering::SeqCst);
    f.runner.sweep().await;
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(session.expired_at.is_some());
    assert!(f.runner.recovery_status()["pending"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[tokio::test(start_paused = true)]
async fn normal_observation_relaunches_share_the_four_host_bound() {
    use futures_util::{stream, StreamExt};
    let f = fixture();
    let bindings = many_retained_sessions(&f).await;
    forget_hosts(&f.host);
    *f.host.relaunch_delay.lock().unwrap() = std::time::Duration::from_secs(10);
    let refs: Vec<_> = bindings
        .iter()
        .map(|binding| binding.session_ref().unwrap())
        .collect();
    stream::iter(refs)
        .for_each_concurrent(None, |key| {
            let runner = f.runner.clone();
            async move {
                runner.observe(&key).await;
            }
        })
        .await;
    assert_eq!(f.host.peak_relaunching.load(Ordering::SeqCst), 4);
    assert_eq!(f.host.launches.lock().unwrap().len(), 18);
}

#[tokio::test(start_paused = true)]
async fn a_transient_observation_relaunch_does_not_retire_the_session() {
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "observe-retry"))
        .await
        .unwrap();
    forget_hosts(&f.host);
    *f.host.refuse.lock().unwrap() = Some(json!({"error":"transport_unavailable"}));
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
    assert_eq!(
        f.runner.recovery_status()["pending"][0]["last_error"],
        "transport_unavailable"
    );
    tokio::time::advance(std::time::Duration::from_secs(5)).await;
    f.runner.sweep().await;
    assert!(f.runner.recovery_ready(&key).is_ok());
    assert!(f
        .runner
        .session(&key)
        .unwrap()
        .unwrap()
        .ended_reason
        .is_none());
}

#[tokio::test]
async fn a_fresh_startup_timeout_is_a_retryable_role_refusal() {
    let refusal = fresh_launch_refusal("startup_timeout", "fresh-timeout").await;
    assert_host_refusal(&refusal, "startup_timeout", "transient", true);
}

#[tokio::test]
async fn a_fresh_host_unavailable_is_a_retryable_role_refusal() {
    let refusal = fresh_launch_refusal("host_unavailable", "fresh-host-unavailable").await;
    assert_host_refusal(&refusal, "host_unavailable", "transient", true);
}

#[tokio::test]
async fn a_fresh_transport_unavailable_is_a_retryable_role_refusal() {
    let refusal =
        fresh_launch_refusal("transport_unavailable", "fresh-transport-unavailable").await;
    assert_host_refusal(&refusal, "transport_unavailable", "transient", true);
}

#[tokio::test]
async fn a_fresh_host_lost_is_a_terminal_role_refusal() {
    let refusal = fresh_launch_refusal("host_lost", "fresh-host-lost").await;
    assert_host_refusal(&refusal, "host_lost", "host_lost", false);
}

#[tokio::test]
async fn a_fresh_session_gone_is_a_terminal_role_refusal() {
    let refusal = fresh_launch_refusal("session_gone", "fresh-session-gone").await;
    assert_host_refusal(&refusal, "session_gone", "session_gone", false);
}

async fn fresh_launch_refusal(host_error: &str, send_id: &str) -> Refusal {
    let f = fixture();
    *f.host.refuse.lock().unwrap() = Some(json!({"error":host_error}));
    let refusal = f
        .call(&owner(), "session.send", send("hello", send_id))
        .await
        .unwrap_err();
    assert_eq!(f.sessions_written(), 0);
    refusal
}

#[tokio::test]
async fn fresh_supervisor_version_skew_is_retryable_and_named() {
    let refusal =
        fresh_launch_refusal("host_supervisor_version_skew", "supervisor-version-skew").await;
    assert_host_refusal(&refusal, "host_supervisor_version_skew", "transient", true);
}

#[tokio::test]
async fn fresh_supervisor_startup_failure_is_retryable_with_exit_detail() {
    let f = fixture();
    let diagnostic = "before handshake: EOF; supervisor exit status: 23";
    *f.host.refuse.lock().unwrap() =
        Some(json!({"error":"host_supervisor_startup_failed","detail":diagnostic}));
    let refusal = f
        .call(
            &owner(),
            "session.send",
            send("hello", "supervisor-startup-failed"),
        )
        .await
        .unwrap_err();
    assert_eq!(f.sessions_written(), 0);
    assert_eq!(refusal.code, "transient");
    assert!(cortexkit_role_llm_runner::errors::is_retryable(
        &refusal.code
    ));
    assert_eq!(
        refusal.detail,
        Some(json!({"host_error":"host_supervisor_startup_failed","supervisor_detail":diagnostic}))
    );
}

fn assert_host_refusal(refusal: &Refusal, host_error: &str, code: &str, retryable: bool) {
    assert_eq!(refusal.code, code);
    assert_eq!(refusal.detail, Some(json!({"host_error":host_error})));
    assert_eq!(
        cortexkit_role_llm_runner::errors::is_retryable(&refusal.code),
        retryable
    );
    if !retryable {
        assert!(refusal.message.contains("cannot continue"));
        assert!(refusal.message.contains("new session"));
    }
}

/// A provider that adds a tool to its preset after a session froze its tools doesn't end
/// the session at a relaunch: the host registers the frozen names, and offering the new
/// tool waits for the owner's plan change.
#[tokio::test]
async fn a_relaunch_keeps_the_frozen_tools_when_a_provider_adds_one() {
    let mut f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer", None);
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    let frozen = f.runner.session(&key).unwrap().unwrap().registrations;
    assert!(!frozen.is_empty(), "the plan registered no tools");
    let module = frozen[0].module_id.clone();
    f.provider
        .extra
        .lock()
        .unwrap()
        .insert(module, vec![("added_later".into(), vec![])]);
    f.restart();
    f.runner.recover().await.unwrap();
    // A quiet worker parks at startup; its next send relaunches the host.
    f.call(&owner(), "session.send", send("again", "second"))
        .await
        .expect("the relaunch ended the session");
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(session.ended_reason, None, "the relaunch ended the session");
    assert_eq!(session.registrations, frozen);
}

/// A session whose recovery failed retries on its own schedule. A read whose deadline
/// falls before that retry is refused at once, naming the wait, instead of holding its
/// caller to the deadline; and it doesn't move the failing recovery forward.
#[tokio::test(start_paused = true)]
async fn a_read_is_refused_at_once_while_a_failed_recovery_waits_to_retry() {
    let f = fixture();
    let key = owner().session_ref().unwrap();
    let error: crate::Error = "setup refused".into();
    f.runner.defer_recovery(&key, &error);
    let started = tokio::time::Instant::now();
    let refused = f
        .runner
        .wait_for_recovery(&key, started + std::time::Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(
        started.elapsed(),
        std::time::Duration::ZERO,
        "the read waited"
    );
    assert_eq!(refused.code, errors::TRANSIENT, "{refused:?}");
    let detail = refused.detail.unwrap();
    assert_eq!(detail["reason"], "recovery_pending");
    assert_eq!(detail["retry_after_ms"], 5_000);
    assert!(
        !f.runner.recovery_prioritized(&key),
        "the read moved the failing recovery forward"
    );
}

/// On a Pi heads module, a compaction provider's `session.entries` over the wire reaches
/// the compaction route's own admission, as on OpenCode 2. The wire used to check the op
/// against Pi's llm-runner op list first and refused it `invalid_params {field: method}`,
/// so the provider could never read a Pi head.
#[tokio::test]
async fn a_pi_heads_module_serves_the_compaction_provider_route_over_the_wire() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let dir = tempfile::tempdir().unwrap();
    let (store, ledger) = crate::tests::open(&dir.path().join("pi.db"));
    let host = Arc::new(crate::pi_head::PiHeadHost::new(ledger.clone()).unwrap());
    let runner = Runner::with_mode_and_clock(
        store.clone(),
        crate::high_water::test_handle(&store),
        ledger,
        BTreeMap::from([("pi".into(), host as Arc<dyn host::Host>)]),
        None,
        Arc::new(|| 1_000_000),
        crate::config::ModuleMode::PiHeads,
    )
    .unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(16_384);
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    write_frame(
        &mut daemon,
        &request_frame(
            0,
            1,
            json!({"op":"route.bind","route_channel":7,"epoch":7,
                "target":{"kind":"management_surface","module_id":"thalamus-pi"},
                "identity":{"harness":"pi","session":"pi-head"},
                "principal":{"kind":"reserved","module_id":"magic-context"},
                "role_versions":{"compaction-runner":"v1"}}),
        ),
    )
    .await
    .unwrap();
    let bound = rx.recv().await.unwrap();
    assert_eq!(
        bound.header.ty,
        FrameType::Response,
        "route.bind was refused"
    );
    write_frame(
        &mut daemon,
        &request_frame(7, 2, json!({"method":"session.entries","params":{}})),
    )
    .await
    .unwrap();
    let answer = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
        .await
        .expect("no answer to session.entries")
        .unwrap();
    let body: Value = serde_json::from_slice(&answer.body).unwrap();
    assert_ne!(
        (body["code"].as_str(), body["detail"]["field"].as_str()),
        (Some("invalid_params"), Some("method")),
        "the Pi heads wire refused the compaction op itself: {body}"
    );
    drop(daemon);
    let _ = control.await;
}

/// A route that closes ends the `session.subscribe` streams opened on it. A stream on a
/// quiet session sends nothing, so without that it held its place until the module
/// restarted, and every app or core restart left more behind until the module refused
/// every new request `bounded runner queue full`.
#[tokio::test]
async fn a_closed_route_ends_its_subscriptions() {
    use subc_protocol::FrameType;
    use subc_transport::write_frame;
    let f = fixture();
    let core = owner();
    f.call(&core, "session.send", send("hello", "first"))
        .await
        .unwrap();
    let session_ref = core.session_ref().unwrap();
    let (mut module, mut daemon) = tokio::io::duplex(1 << 20);
    let (tx, mut rx) = tokio::sync::mpsc::channel(256);
    let runner = f.runner.clone();
    let control = tokio::spawn(async move {
        crate::wire::serve_with_runner(
            &mut module,
            &tx,
            Arc::new(crate::health::Health::default()),
            None,
            Some(runner),
        )
        .await
    });
    let bind = |channel: u16| {
        json!({"op":"route.bind","route_channel":channel,"epoch":7,
            "target":{"kind":"management_surface","module_id":"thalamus-harness"},
            "identity":core.identity, "principal":core.principal, "scope":core.stamp})
    };
    write_frame(&mut daemon, &request_frame(0, 1, bind(7)))
        .await
        .unwrap();
    assert_eq!(rx.recv().await.unwrap().header.ty, FrameType::Response);
    const STREAMS: u64 = 40;
    for corr in 0..STREAMS {
        write_frame(
            &mut daemon,
            &request_frame(
                7,
                100 + corr,
                json!({"method":"session.subscribe","params":{"from":"live"}}),
            ),
        )
        .await
        .unwrap();
    }
    let listening = || {
        f.runner
            .live_events
            .lock()
            .unwrap()
            .get(&session_ref)
            .map_or(0, |state| state.subscribers())
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() < STREAMS as usize {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the subscriptions did not open");
    let closed = subc_protocol::Frame::build(
        FrameType::Push,
        subc_protocol::Flags::new(false, subc_protocol::Priority::Interactive, false),
        0,
        0,
        2,
        serde_json::to_vec(&json!({"op":"route.closed","channels":[7]})).unwrap(),
    )
    .unwrap();
    write_frame(&mut daemon, &closed).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while listening() > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} subscriptions outlived their route", listening()));
    // A request on a new route is served, not refused for a full queue.
    write_frame(&mut daemon, &request_frame(0, 3, bind(8)))
        .await
        .unwrap();
    let head = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let frame = rx.recv().await.unwrap();
            if frame.header.channel == 8 {
                return frame;
            }
            if frame.header.channel == 0 && frame.header.corr == 3 {
                write_frame(
                    &mut daemon,
                    &request_frame(8, 4, json!({"method":"session.head","params":{}})),
                )
                .await
                .unwrap();
            }
        }
    })
    .await
    .expect("no answer to session.head");
    assert_eq!(
        head.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&head.body)
    );
    drop(daemon);
    let _ = control.await;
}
