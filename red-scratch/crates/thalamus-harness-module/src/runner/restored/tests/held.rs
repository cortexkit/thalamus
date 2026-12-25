//! Sessions of a restored store on a host its holder kept across the restart: the open
//! leaves each listed and waiting. Recovery checks it against the host's history before
//! anything else acts on it. In sync, ahead or behind, it keeps its history line; only
//! a divergence moves it to a new one.

use crate::high_water::runner_state::{settle_lost_sessions, OWNER};
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::runner::Binding;
use serde_json::json;

/// The owner's binding on OpenCode 2 session `id`.
fn binding(id: &str) -> Binding {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::OPENCODE2, id);
    binding
}

/// The stand-in fixture, its host one a holder keeps.
fn held_fixture() -> Fixture {
    let f = fixture();
    f.host.held.store(true, std::sync::atomic::Ordering::SeqCst);
    f
}

/// A session on the fixture's host with one answered turn stored: its runner key and its
/// native id.
async fn answered(f: &Fixture, binding: &Binding) -> (String, String) {
    f.call(binding, "session.send", send("first turn", "first"))
        .await
        .unwrap();
    let key = binding.session_ref().unwrap();
    f.handover_finished(&key).await;
    let native = f.runner.session(&key).unwrap().unwrap().host.unwrap().id.0;
    f.host.answer(&native, "done");
    f.observe(&key).await;
    assert!(
        f.runner.newest_stored_mid(&key).unwrap().is_some(),
        "the turn wasn't stored"
    );
    (key, native)
}

/// List `keys` as sessions a restored store left to repair, as the open that finds the
/// restore records them (`high_water_affected`).
fn list_restored(f: &Fixture, keys: &[&str]) {
    for key in keys {
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO high_water_affected (owner, subject, generation) VALUES (?1, ?2, 1)",
                    rusqlite::params![OWNER, key],
                )
                .map(drop)
            })
            .unwrap();
    }
}

/// A new instance on the same store, host and ledger, through its open's restore step
/// (`wire::restore_runner_sessions`), before its recovery runs.
fn reopen(f: &mut Fixture) {
    f.restart();
    settle_lost_sessions(
        &f.store,
        &crate::high_water::test_handle(&f.store),
        &mut crate::high_water::Transition(&f.runner),
    )
    .unwrap();
}

/// The sessions the store still lists as waiting for their repair.
fn listed(f: &Fixture) -> Vec<String> {
    crate::high_water::test_handle(&f.store)
        .affected(OWNER)
        .unwrap()
        .into_iter()
        .map(|affected| affected.subject)
        .collect()
}

/// The session's history line and whether it is flagged as recovering from a restore.
fn line(f: &Fixture, key: &str) -> (String, bool) {
    let session = f.runner.session(key).unwrap().unwrap();
    (session.lineage, session.restore_recovery)
}

/// A session whose held host holds exactly what the store holds keeps its history line:
/// the open leaves it alone, and its recovery reads only the first page of the host's
/// history and settles it. Nothing flags it as recovering.
#[tokio::test]
async fn a_held_session_in_sync_with_its_host_keeps_its_history_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    // A second turn, so the host's history is longer than the one page the check reads.
    f.call(&owner(), "session.send", send("second turn", "second"))
        .await
        .unwrap();
    f.host.answer(&native, "done again");
    f.observe(&key).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    reopen(&mut f);
    assert_eq!(
        line(&f, &key),
        before,
        "the open moved a held session before its host was read"
    );
    assert!(f.runner.restore_waits(&key));
    assert_eq!(
        listed(&f),
        vec![key.clone()],
        "the open settled it unchecked"
    );

    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "an in-sync session got a new history line"
    );
    assert!(!f.runner.restore_waits(&key));
    assert!(
        listed(&f).is_empty(),
        "the repaired session is still listed"
    );
    assert_eq!(
        f.host
            .history_ids_listed
            .load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the check read the host's history past its first page"
    );
}

/// A host that stored more after the store's copy was taken is ahead: the session keeps
/// its line, and the check reads the host only back to the store's newest message.
#[tokio::test]
async fn a_held_session_whose_host_is_ahead_keeps_its_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host.answer(&native, "stored after the copy");
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "a session that is ahead got a new line"
    );
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
}

/// A host whose newest message is an older one the store holds (an undo after the copy) is
/// behind: the session keeps its line.
#[tokio::test]
async fn a_held_session_whose_host_is_behind_keeps_its_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows
        .pop();
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "a session that is behind got a new line"
    );
    assert!(listed(&f).is_empty());
}

/// A host on another line than the store moves the session to a new history line. The
/// finished session is then parked with its restore flag, and its next use clears it, so it
/// can park again.
#[tokio::test]
async fn a_diverged_held_session_gets_a_new_line_and_its_next_use_clears_the_restore_flag() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows
        .last_mut()
        .unwrap()["id"] = json!("m-diverged");
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    let (lineage, restoring) = line(&f, &key);
    assert_ne!(lineage, before.0, "a diverged session kept its line");
    assert!(restoring && f.runner.session(&key).unwrap().unwrap().parked);
    f.runner.awaken(&key).await.unwrap();
    assert_eq!(
        line(&f, &key),
        (lineage, false),
        "the held session's first use left its restore flag set"
    );
    assert!(listed(&f).is_empty());
}

/// A held host whose history can't be read leaves its session waiting, named on health,
/// and still listed, so a start that ends meanwhile finds it again. The next start that
/// can read the history repairs it.
#[tokio::test]
async fn an_unreadable_history_keeps_the_session_waiting_across_a_restart() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    f.host
        .history_unreadable
        .lock()
        .unwrap()
        .insert(native.clone());
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(f.runner.restore_waits(&key));
    let reason = f.runner.restore_unreadable_reason().unwrap_or_default();
    assert!(reason.contains(&key), "health doesn't name it: {reason:?}");
    let status = f.runner.recovery_status().to_string();
    assert!(
        status.contains(&key) && status.contains("restore_history_unreadable"),
        "its recovery isn't pending: {status}"
    );
    assert_eq!(
        listed(&f),
        vec![key.clone()],
        "an unrepaired session was settled"
    );
    assert_eq!(line(&f, &key), before);

    // The instance ends before it could read the history; the next one can.
    f.host.history_unreadable.lock().unwrap().clear();
    reopen(&mut f);
    assert!(
        f.runner.restore_waits(&key),
        "the next start lost the session"
    );
    f.runner.recover().await.unwrap();
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
    assert_eq!(line(&f, &key), before);
}

/// Restore history reads release the session lock. A durable change made while the host
/// waits invalidates that read, leaving the restore pending until a fresh pass checks it.
#[tokio::test]
async fn a_restore_history_read_releases_the_lock_and_discards_a_changed_snapshot() {
    let mut f = held_fixture();
    let (key, _) = answered(&f, &owner()).await;
    list_restored(&f, &[&key]);
    reopen(&mut f);
    let (started, read_started) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    let (retried, read_again) = tokio::sync::oneshot::channel();
    let (finish, finished) = tokio::sync::oneshot::channel();
    *f.host.pause_next_history.lock().unwrap() = Some((started, resumed));
    let runner = f.runner.clone();
    let recovery = tokio::spawn(async move { runner.recover().await });
    read_started.await.unwrap();
    let acquired =
        tokio::time::timeout(std::time::Duration::from_secs(1), f.runner.lock(&key)).await;
    let unlocked = acquired.is_ok();
    if let Ok(guard) = acquired {
        f.runner
            .store
            .write(&key, |tx| {
                tx.event(json!({"event": "changed_during_restore_read"}));
                Ok(())
            })
            .unwrap();
        drop(guard);
    }
    *f.host.pause_next_history.lock().unwrap() = Some((retried, finished));
    resume.send(()).unwrap();
    let retried = tokio::time::timeout(std::time::Duration::from_secs(1), read_again)
        .await
        .is_ok();
    let _ = finish.send(());
    recovery.await.unwrap().unwrap();
    assert!(unlocked, "restore history I/O held the session lock");
    assert!(
        retried,
        "a changed snapshot settled the restore without a fresh history read"
    );
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
}

/// Sessions are repaired one by one: one whose host can't be read waits while another is
/// repaired and served.
#[tokio::test]
async fn one_session_waits_while_another_is_repaired() {
    let mut f = held_fixture();
    let (waiting, native) = answered(&f, &binding("s1")).await;
    let (served, _) = answered(&f, &binding("s2")).await;
    list_restored(&f, &[&waiting, &served]);
    f.host.history_unreadable.lock().unwrap().insert(native);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(f.runner.restore_waits(&waiting));
    assert!(
        !f.runner.restore_waits(&served),
        "one unreadable host gated the other session"
    );
    assert_eq!(listed(&f), [waiting]);
}

/// A session on a host no holder keeps moves to a new history line at the open, as every
/// session of a restored store did before.
#[tokio::test]
async fn a_session_on_a_host_no_holder_keeps_moves_at_the_open() {
    let mut f = fixture();
    let (key, _) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    reopen(&mut f);
    let (lineage, restoring) = line(&f, &key);
    assert_ne!(lineage, before.0);
    assert!(restoring);
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
}

/// The id of the newest message the fixture's only host session holds.
fn newest_host_message(f: &Fixture) -> String {
    f.host
        .session(|s| s.rows.last().unwrap()["id"].as_str().unwrap().to_owned())
}

/// Runs the fixture host's `bash` tool under call key `key` through a module instance's
/// tool calls (`HeadTools`), as a host plugin's `execute` asks for it, and answers what the
/// module answered.
async fn execute(f: &Fixture, reference: &str, native: &str, key: &str) -> serde_json::Value {
    let host: std::sync::Arc<dyn crate::runner::host::Host> = f.host.clone();
    let transport = std::sync::Arc::new(crate::bridge::shim_v4::Transport::default());
    transport.set_ingest(f.runner.clone());
    let tools = crate::head_tools::HeadTools::new(
        f.runner.clone(),
        transport,
        f.ledger.clone(),
        Some(host.clone()),
    );
    let record = f.runner.session(reference).unwrap().unwrap();
    let call = json!({"call_id": "call_1", "call_key": key, "tool": "bash",
        "args": {"command": "echo x >> notes"}});
    tools
        .call(
            crate::native_tools::NoticeTarget::Host(host, record.key),
            reference,
            native,
            crate::head_tools::ToolOp::Execute,
            &call,
        )
        .await
        .unwrap_or_else(|reason| json!({"accepted": false, "reason": reason}))
}

/// How many times the fixture's provider was asked to run `bash`.
fn bash_runs(f: &Fixture) -> usize {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "bash")
        .count()
}

/// A tool call in a host message the restored store lacked may have been sent to its
/// provider before the restore, and the record that would say so went with the restore. Its
/// `execute` is answered that it may have run, and it is never sent, also when the module
/// started again between the repair and the `execute`.
#[tokio::test]
async fn a_call_in_a_message_the_restored_store_lacked_is_never_sent_after_another_restart() {
    let mut f = held_fixture();
    // A plan that offers `bash` from the `aft` tool provider, so nothing but the guard
    // stops the call.
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first turn", "send_id": "first",
            "plan": crate::pi_head::open::tests::head_plan(false, false, false)}),
    )
    .await
    .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    let native = f.runner.session(&key).unwrap().unwrap().host.unwrap().id.0;
    f.host.answer(&native, "done");
    f.observe(&key).await;
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    f.host.answer(&native, "stored after the copy");
    let lacked = newest_host_message(&f);
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(listed(&f).is_empty());

    // The module starts again before the call's `execute` comes; the store isn't restored
    // again, so nothing lists the session.
    f.restart();
    let answer = execute(&f, &key, &native, &format!("{lacked}/call_1")).await;
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(answer["result"]["code"], "store_restored", "{answer}");
    assert_eq!(
        answer["result"]["message"],
        "this call may have run; check its effects before repeating it"
    );
    assert_eq!(bash_runs(&f), 0, "a call from before the restore was sent");
    let again = execute(&f, &key, &native, &format!("{lacked}/call_1")).await;
    assert_eq!(again, answer);
    assert_eq!(bash_runs(&f), 0, "a call from before the restore was sent");
}

/// The guard ends once the session stores a reply of the model's after every message the
/// repair found missing: that reply came after the model had every earlier call's result.
/// Until then it holds, also on a diverged session, whose new history line stores its
/// host's older messages again first.
#[tokio::test]
async fn the_guard_ends_once_a_later_reply_is_stored() {
    for diverged in [false, true] {
        let mut f = held_fixture();
        let (key, native) = answered(&f, &owner()).await;
        if diverged {
            // Two answered turns, so the new history line stores an older reply of the
            // model's again before it reaches the message the store lacked.
            f.call(&owner(), "session.send", send("second turn", "second"))
                .await
                .unwrap();
            f.handover_finished(&key).await;
            f.host.answer(&native, "done again");
            f.observe(&key).await;
            f.host
                .sessions
                .lock()
                .unwrap()
                .get_mut(&native)
                .unwrap()
                .rows
                .last_mut()
                .unwrap()["id"] = json!("m-diverged");
        } else {
            f.host.answer(&native, "stored after the copy");
        }
        let lacked = newest_host_message(&f);
        list_restored(&f, &[&key]);
        reopen(&mut f);
        f.runner.recover().await.unwrap();
        f.observe(&key).await;
        assert!(
            f.runner
                .call_before_restore(&key, &format!("{lacked}/call_1"))
                .unwrap(),
            "the repair kept no guard for {lacked} (diverged: {diverged})"
        );

        f.call(&owner(), "session.send", send("after the restore", "after"))
            .await
            .unwrap();
        // The send reaches the host once the session's recovery lets it go out.
        for _ in 0..500 {
            if f.host.session(|s| s.busy) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            f.host.session(|s| s.busy),
            "the send never reached the host"
        );
        // The host session the send reached, which the restart may have relaunched.
        f.host.answer(&f.host.only(), "answered after the restore");
        f.observe(&key).await;
        assert!(
            !f.runner
                .call_before_restore(&key, &format!("{lacked}/call_1"))
                .unwrap(),
            "a later reply left the guard in place (diverged: {diverged})"
        );
    }
}

/// A session sent with a plan that offers `bash` from the `aft` tool provider, so nothing
/// but the restore's fence stops a call, whose host answered with a reply of the model's
/// asking for tool calls `calls`, still running, stored before the store's copy is taken:
/// its runner key, its native id and the reply's id.
async fn calling(f: &Fixture, calls: &[&str]) -> (String, String, String) {
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "first turn", "send_id": "first",
            "plan": crate::pi_head::open::tests::head_plan(false, false, false)}),
    )
    .await
    .unwrap();
    let key = owner().session_ref().unwrap();
    f.handover_finished(&key).await;
    let native = f.runner.session(&key).unwrap().unwrap().host.unwrap().id.0;
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "RAN"}]}),
    );
    f.host.reply(&native, running_calls(calls));
    f.observe(&key).await;
    let reply = newest_host_message(f);
    assert_eq!(
        f.runner.newest_stored_mid(&key).unwrap().as_deref(),
        Some(reply.as_str()),
        "the reply asking for the calls wasn't stored"
    );
    (key, native, reply)
}

/// The content of a reply of the model's asking for `bash` calls `calls`, none answered yet.
fn running_calls(calls: &[&str]) -> serde_json::Value {
    calls
        .iter()
        .map(|call| {
            json!({"type": "tool", "id": call, "name": "bash", "state": {"status": "running",
                "input": {"command": "echo x >> notes"}}})
        })
        .collect()
}

/// A backup taken after the model's reply was stored but before its call was recorded
/// leaves the restored store and the held host agreeing on their newest message, so no
/// message is missing from the store. The call may still have been sent before the restore,
/// and the host retries its `execute` after the restart: it is answered that it may have
/// run, and never sent.
#[tokio::test]
async fn a_call_in_the_newest_stored_reply_with_no_record_is_never_sent_after_a_restore() {
    let mut f = held_fixture();
    let (key, native, reply) = calling(&f, &["call_1"]).await;
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(listed(&f).is_empty());
    assert_eq!(
        newest_host_message(&f),
        reply,
        "the host isn't in step with the store"
    );

    let answer = execute(&f, &key, &native, &format!("{reply}/call_1")).await;
    assert_eq!(answer["result"]["outcome"], "outcome_unknown", "{answer}");
    assert_eq!(answer["result"]["code"], "store_restored", "{answer}");
    assert_eq!(bash_runs(&f), 0, "a call from before the restore was sent");
}

/// The fence on the newest stored reply stops only calls the restored store has no record
/// of: a call of that reply with a record is answered from it, and a call in a later reply
/// of the model's, written after the restore, is sent.
#[tokio::test]
async fn the_newest_stored_reply_fence_leaves_recorded_calls_and_later_replies_alone() {
    let mut f = held_fixture();
    let (key, native, reply) = calling(&f, &["call_1", "call_2"]).await;
    let recorded = execute(&f, &key, &native, &format!("{reply}/call_2")).await;
    assert_eq!(bash_runs(&f), 1, "{recorded}");
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(listed(&f).is_empty());

    let again = execute(&f, &key, &native, &format!("{reply}/call_2")).await;
    assert_ne!(again["result"]["code"], "store_restored", "{again}");
    assert_eq!(
        again, recorded,
        "a recorded call wasn't answered from its record"
    );
    assert_eq!(bash_runs(&f), 1, "a recorded call was sent again");

    let unrecorded = execute(&f, &key, &native, &format!("{reply}/call_1")).await;
    assert_eq!(
        unrecorded["result"]["code"], "store_restored",
        "{unrecorded}"
    );
    assert_eq!(bash_runs(&f), 1, "a call from before the restore was sent");

    // The host session the session runs on now, which the restart may have relaunched.
    f.host.reply(&f.host.only(), running_calls(&["call_3"]));
    let later = newest_host_message(&f);
    let sent = execute(&f, &key, &native, &format!("{later}/call_3")).await;
    assert_eq!(
        bash_runs(&f),
        2,
        "a call in a later reply wasn't sent: {sent}"
    );
}
