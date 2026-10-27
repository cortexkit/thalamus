use super::*;

fn key() -> String {
    owner().session_ref().unwrap()
}

async fn finished() -> compaction_tests::Hosted {
    let h = compaction_tests::hosted();
    let mut opening = send("idle safety", "opening");
    opening["plan"] = compaction_tests::plan();
    h.f.call(&owner(), "session.send", opening).await.unwrap();
    h.f.host.answer(&h.f.host.only(), "answer", None);
    h.f.observe(&key()).await;
    h
}

async fn transport_obstruction(field: &str, value: Value) {
    let h = finished().await;
    assert!(h.f.runner.quiescent(&key()));
    h.f.runner
        .store
        .write(&key(), |tx| {
            let (_, mut transport) = tx.transport()?;
            transport[field] = value;
            tx.put_transport(&transport).map(|_| ())
        })
        .unwrap();
    assert!(!h.f.runner.quiescent(&key()), "{field} authorized parking");
}

#[tokio::test]
async fn an_ingest_error_never_proves_quiescence() {
    transport_obstruction("ingest_error", json!("invalid_message")).await;
}

#[tokio::test]
async fn a_transport_refusal_never_proves_quiescence() {
    transport_obstruction("refusal", json!({"reason":"unreadable_window"})).await;
}

#[tokio::test]
async fn scalar_transport_is_not_known_window_state() {
    for value in [Value::Null, json!([]), json!(7), json!("state")] {
        let h = finished().await;
        h.f.runner
            .store
            .write(&key(), |tx| tx.put_transport(&value).map(|_| ()))
            .unwrap();
        assert!(!h.f.runner.quiescent(&key()), "{value} authorized parking");
    }
}

#[tokio::test]
async fn an_unknown_run_state_does_not_prove_a_terminal_run() {
    let h = finished().await;
    h.f.runner
        .store
        .write(&key(), |tx| {
            let mut run: RunRecord = tx.runs()?.remove(0);
            run.state = "paused".into();
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();
    assert!(!h.f.runner.quiescent(&key()));
}

#[tokio::test]
async fn an_unknown_delivery_label_does_not_prove_a_settled_send() {
    let h = finished().await;
    h.f.store.with_conn_fenced(|conn| {
        conn.execute("UPDATE harness_runner_send SET record=json_set(record,'$.delivered.as',17) WHERE session_ref=?1", [key()])?;
        Ok(())
    }).unwrap();
    assert!(!h.f.runner.quiescent(&key()));
}

#[tokio::test]
async fn clearing_deferred_recovery_preserves_committed_compaction_floors() {
    let h = finished().await;
    let reference = key();
    let mut guard = Some(h.f.runner.lock(&reference).await);
    let mut older = h.f.runner.session(&reference).unwrap().unwrap();
    older.parked_recovery = true;
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut current: SessionRecord = tx.session()?.unwrap();
            let compaction = current.compaction.as_mut().unwrap();
            compaction.tag_floor = 999;
            compaction.notice_floor = 888;
            current.parked_recovery = true;
            tx.put_session(&current, h.f.runner.now())
        })
        .unwrap();
    // Sealing may commit compaction progress through a separately loaded record.
    // Clearing its caller's flag must not write that caller's older floors back.
    h.f.runner
        .finish_parked_recovery(&reference, &mut older, &mut guard)
        .await
        .unwrap();
    let current = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(!current.parked_recovery);
    let compaction = current.compaction.unwrap();
    assert_eq!(compaction.tag_floor, 999);
    assert_eq!(compaction.notice_floor, 888);
}

#[tokio::test]
async fn orderly_shutdown_retains_unobserved_native_tail_reconciliation() {
    let mut h = finished().await;
    let parent = h.f.host.session(|host| {
        serde_json::from_str::<Value>(&host.rows[0]).unwrap()["info"]["id"].clone()
    });
    h.f.host.push_raw(&json!({"info":{"id":"unobserved-shutdown","role":"assistant","parentID":parent,"finish":"tool-calls","time":{"created":9,"completed":10}},"parts":[{"id":"pending-part","type":"tool","tool":"read","callID":"never-dispatched","state":{"status":"pending","input":{}}}]}).to_string());
    h.f.runner.shutdown().await.unwrap();
    assert!(h.f.runner.session(&key()).unwrap().unwrap().parked_recovery);
    h.restart();
    h.f.runner.recover().await.unwrap();
    h.f.call(&owner(), "session.head", json!({})).await.unwrap();
    let session = h.f.runner.session(&key()).unwrap().unwrap();
    assert!(!session.parked_recovery);
    let crash_edits =
        h.f.runner
            .store
            .snapshot(&key(), |tx| tx.crash_edits())
            .unwrap();
    assert!(crash_edits
        .iter()
        .any(|edit| edit.mid == "unobserved-shutdown"));
}

#[tokio::test]
async fn a_competing_read_wake_cannot_bypass_deferred_sealing() {
    let h = finished().await;
    let reference = key();
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.parked = true;
            session.parked_recovery = true;
            tx.put_session(&session, h.f.runner.now())
        })
        .unwrap();
    let (launch_entered_tx, launch_entered) = tokio::sync::oneshot::channel();
    let (launch_release, launch_released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_relaunch.lock().unwrap() = Some((launch_entered_tx, launch_released));
    *h.f.host.refuse.lock().unwrap() = Some(json!({"error":"transport_unavailable"}));
    let runner = h.f.runner.clone();
    let mut reader = tokio::spawn(async move { runner.head(&owner(), &json!({})).await });
    launch_entered.await.unwrap();
    // A competing wake has admitted the native host and publishes its record
    // while this reader's redundant relaunch is still in flight.
    h.f.runner
        .store
        .write(&reference, |tx| {
            let mut current: SessionRecord = tx.session()?.unwrap();
            current.parked = false;
            tx.put_session(&current, h.f.runner.now())
        })
        .unwrap();
    let (tail_entered_tx, mut tail_entered) = tokio::sync::oneshot::channel();
    let (tail_release, tail_released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_newest.lock().unwrap() = Some((tail_entered_tx, tail_released));
    launch_release.send(()).unwrap();
    let sealing = tokio::select! {
        seen = &mut tail_entered => { seen.unwrap(); true },
        result = &mut reader => { result.unwrap().unwrap(); false },
    };
    assert!(
        sealing,
        "the read returned before its deferred tail was reconciled"
    );
    assert!(!reader.is_finished());
    tail_release.send(()).unwrap();
    reader.await.unwrap().unwrap();
    assert!(
        !h.f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .parked_recovery
    );
}

#[tokio::test]
async fn a_wake_racing_parking_finishes_with_a_live_native_session() {
    let h = finished().await;
    let reference = key();
    let original = h.f.runner.session(&reference).unwrap().unwrap();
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
    let binding = owner();
    let body = serde_json::to_vec(
        &json!({"method":"session.send","params":send("new work", "wake-during-stop")}),
    )
    .unwrap();
    let wake = h.f.runner.dispatch(&binding, &body);
    tokio::pin!(wake);
    // Poll the wake while stop is suspended: no wall-clock scheduling guess.
    let first = futures_util::poll!(wake.as_mut());
    release.send(()).unwrap();
    let _ = parking.await.unwrap();
    match first {
        std::task::Poll::Ready(result) => {
            result.unwrap();
        }
        std::task::Poll::Pending => {
            wake.await.unwrap();
        }
    }
    let current = h.f.runner.session(&reference).unwrap().unwrap();
    let host = current.host.unwrap();
    assert!(!current.parked);
    assert_eq!(host.native_id, original.host.unwrap().native_id);
    assert!(
        !h.f.host.sessions.lock().unwrap()[&host.id.0].ended,
        "parking killed the newly admitted execution"
    );
    assert!(h.f.host.sessions.lock().unwrap()[&host.id.0]
        .rows
        .iter()
        .any(|row| row.contains("new work")));
}

async fn parked_cut_is_recovered(restart: bool) {
    let mut h = finished().await;
    let reference = key();
    h.f.clock.fetch_add(60_001, Ordering::SeqCst);
    h.f.runner.sweep().await;
    assert!(h.f.runner.session(&reference).unwrap().unwrap().parked);
    let view = h.summary_view(1, 0, true).await;
    h.deliver(&view).await;
    assert!(
        !h.f.runner.quiescent(&reference),
        "cut fixture supplied no new obligation"
    );
    if restart {
        h.restart();
        h.f.runner.recover().await.unwrap();
    } else {
        h.f.runner.sweep().await;
    }
    assert!(!h.f.runner.session(&reference).unwrap().unwrap().parked);
    assert_eq!(h.f.host.launches.lock().unwrap().len(), 2);
    let prepared =
        h.f.runner
            .store
            .snapshot(&reference, |tx| tx.prepared_cut::<Value>())
            .unwrap();
    assert_eq!(prepared.unwrap()["ready"], true);
}

#[tokio::test]
async fn startup_recovers_cut_work_that_arrived_after_parking() {
    parked_cut_is_recovered(true).await;
}

#[tokio::test]
async fn sweep_recovers_cut_work_that_arrived_after_parking() {
    parked_cut_is_recovered(false).await;
}

#[tokio::test]
async fn cancelling_a_parking_waiter_keeps_the_stop_and_wake_fenced() {
    let h = finished().await;
    let reference = key();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    *h.f.host.pause_next_stop.lock().unwrap() = Some((entered_tx, released));
    let runner = h.f.runner.clone();
    let key = reference.clone();
    let waiter = tokio::spawn(async move {
        let mut guard = Some(runner.lock(&key).await);
        let mut session = runner.session(&key).unwrap().unwrap();
        runner
            .park_quiescent(&key, &mut session, &mut guard, false)
            .await
    });
    entered.await.unwrap();
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    let binding = owner();
    let body = serde_json::to_vec(&json!({"method":"session.send","params":send("after cancellation", "cancelled-parking-wake")})).unwrap();
    let wake = h.f.runner.dispatch(&binding, &body);
    tokio::pin!(wake);
    assert!(
        futures_util::poll!(wake.as_mut()).is_pending(),
        "cancellation released the stop fence"
    );
    release
        .send(())
        .expect("cancellation aborted the owned stop");
    wake.await.unwrap();
    let current = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(!current.parked);
    assert!(!h.f.host.sessions.lock().unwrap()[&current.host.unwrap().id.0].ended);
}

#[tokio::test]
async fn send_rechecks_a_park_completed_after_its_preliminary_wake() {
    let h = finished().await;
    let reference = key();
    let gate = h.f.runner.send_gate(&reference).await;
    let binding = owner();
    let body = serde_json::to_vec(
        &json!({"method":"session.send","params":send("after gate", "gate-race")}),
    )
    .unwrap();
    let wake = h.f.runner.dispatch(&binding, &body);
    tokio::pin!(wake);
    assert!(futures_util::poll!(wake.as_mut()).is_pending());
    let mut guard = Some(h.f.runner.lock(&reference).await);
    let mut session = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(h
        .f
        .runner
        .park_quiescent(&reference, &mut session, &mut guard, false)
        .await
        .unwrap());
    drop(guard.take());
    drop(gate);
    wake.await.unwrap();
    let current = h.f.runner.session(&reference).unwrap().unwrap();
    assert!(
        !current.parked,
        "send accepted work against a parked starting snapshot"
    );
    assert!(!h.f.host.sessions.lock().unwrap()[&current.host.unwrap().id.0].ended);
}

#[tokio::test]
async fn a_string_containing_delivery_json_is_not_a_delivery_object() {
    let h = finished().await;
    h.f.store.with_conn_fenced(|conn| {
        conn.execute("UPDATE harness_runner_send SET record=json_set(record,'$.delivered',?2) WHERE session_ref=?1", rusqlite::params![key(),r#"{"as":"unknown"}"#])?;
        Ok(())
    }).unwrap();
    assert!(
        !h.f.runner.quiescent(&key()),
        "double-encoded delivery metadata authorized parking"
    );
}
