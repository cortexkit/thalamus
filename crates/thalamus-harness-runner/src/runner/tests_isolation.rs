use super::*;
use crate::logging::tests::Lines;
use std::collections::HashMap;
use std::time::Duration;

struct MemoryReader(Vec<Value>);

impl store::harness_content::HarnessContent for MemoryReader {
    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        Ok(self
            .0
            .iter()
            .filter(|row| mids.contains(&row["id"].as_str().unwrap()))
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone()))
            .collect())
    }
    fn transcript(&self) -> Result<Vec<Value>, String> {
        Ok(self.0.clone())
    }
}

#[test]
fn long_writer_calls_report_the_call_site_but_fast_writes_do_not() {
    let rig = stand_in::fixture();
    let (lines, _guard) = Lines::of(&["long writer call"]);
    rig.runner
        .store
        .write("slow", |_| {
            std::thread::sleep(Duration::from_millis(300));
            Ok(())
        })
        .unwrap();
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].target, "store");
    assert_eq!(logged[0].fields["session"], "slow");
    assert!(logged[0].fields["caller"].starts_with(&format!("{}:", file!())));
    assert!(logged[0].fields["held_ms"].parse::<u64>().unwrap() >= 300);
    rig.runner
        .store
        .write("fast", |_| {
            std::thread::sleep(Duration::from_millis(1));
            Ok(())
        })
        .unwrap();
    assert!(lines.taken().is_empty());
}

struct BlockingReader {
    memory: MemoryReader,
    entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    release: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    holds: Mutex<Vec<store::HeldReads>>,
    batches: Mutex<Vec<Vec<String>>>,
}

impl store::harness_content::HarnessContent for BlockingReader {
    fn profile(&self) -> &'static str {
        self.memory.profile()
    }
    fn messages(&self, mids: &[&str]) -> Result<HashMap<String, Value>, String> {
        let before = store::held_body_reads();
        store::count_held_body_read();
        self.holds
            .lock()
            .unwrap()
            .push(store::held_body_reads() - before);
        self.batches
            .lock()
            .unwrap()
            .push(mids.iter().map(|mid| (*mid).to_owned()).collect());
        if let Some(entered) = self.entered.lock().unwrap().take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.release.lock().unwrap().take() {
            release
                .recv_timeout(Duration::from_secs(10))
                .map_err(|error| error.to_string())?;
        }
        self.memory.messages(mids)
    }
}

#[derive(Clone, Copy)]
enum Maintenance {
    Bodies,
    Arguments,
    Replies,
}

async fn maintenance_isolated(pass: Maintenance, race: bool) {
    use store::entries::{EntryInput, SourceCheckpoint};
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let codec = store::entry_codec::for_session(&session).unwrap();
    let row = json!({"id":"maintenance", "type":"assistant", "time":{"created":1,"completed":2},
        "content":[{"type":"text","text":"\u{a7}35\u{a7} ok"},
            {"type":"tool","id":"call-1","name":"read","state":{"status":"completed","input":{"path":"a"}}},
            {"type":"tool","id":"call-2","name":"read","state":{"status":"completed","input":{"path":"b"}}}]});
    let raw = row.to_string();
    let digest = store::harness_content::entry_digest(&row);
    rig.runner
        .store
        .write(&reference, |tx| {
            tx.append_entries_as(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                &session.lineage,
                &[EntryInput {
                    mid: "maintenance",
                    raw: &raw,
                    written_at: 2,
                    role: "assistant",
                    parent_mid: None,
                    origin: "host",
                    host_semantic_digest: &digest,
                    entry_digest: &digest,
                    run_id: None,
                    delivered_as: None,
                    anchor_mid: None,
                    tag_rendered: false,
                }],
                SourceCheckpoint::default(),
            )?;
            Ok(())
        })
        .unwrap();
    rig.store.with_conn(|c| {
        if !matches!(pass, Maintenance::Bodies) {
            c.execute("UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1", [&reference])?;
        }
        if matches!(pass, Maintenance::Arguments) {
            c.execute("INSERT INTO harness_runner_run VALUES (?1,'run',1,'{}','{}')", [&reference])?;
            for (slot, path) in [(0, "a"), (1, "b")] {
                let record = json!({"args":{"path":path}}).to_string();
                c.execute("INSERT INTO harness_runner_call(session_ref,run_id,slot,native_mid,position,tool_call_id,outcome,record)
                    VALUES (?1,'run',?2,'maintenance',?2,?3,'succeeded',?4)",
                    rusqlite::params![reference, slot, format!("call-{slot}"), record])?;
            }
        }
        Ok(())
    }).unwrap();
    if matches!(pass, Maintenance::Replies) {
        // The pass runs in a chat that cleans its replies.
        let cleaned = crate::neutral::reply_text::Replies::cleaned(None);
        rig.runner
            .store
            .content
            .remember_replies(&reference, cleaned);
    }
    let mut rows = rig.host.session(|session| session.rows.clone());
    rows.push(row.clone());
    let (entered, reading) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let reader = Arc::new(BlockingReader {
        memory: MemoryReader(rows),
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(Some(released)),
        holds: Mutex::default(),
        batches: Mutex::default(),
    });
    rig.runner
        .store
        .install_test_reader(&reference, reader.clone());
    let store = rig.runner.store.clone();
    let key = reference.clone();
    let work = tokio::spawn(async move {
        match pass {
            Maintenance::Bodies => store.release_held_later(&key, codec, None, 256).await,
            Maintenance::Arguments => store.release_call_args_later(&key, codec, None, 256).await,
            Maintenance::Replies => store.reseal_replies_later(&key, codec, None, 64, 1).await,
        }
    });
    tokio::time::timeout(Duration::from_secs(2), reading)
        .await
        .unwrap()
        .unwrap();
    let store = rig.runner.store.clone();
    let mut write = tokio::task::spawn_blocking(move || store.write("another-session", |_| Ok(())));
    let prompt = tokio::time::timeout(Duration::from_millis(500), &mut write).await;
    if race && prompt.is_ok() {
        rig.store.with_conn(|c| c.execute(
            "UPDATE harness_runner_entry SET entry_digest='changed' WHERE session_ref=?1 AND mid='maintenance'",
            [&reference])).unwrap();
    }
    release.send(()).unwrap();
    if prompt.is_err() {
        write.await.unwrap().unwrap();
    }
    let batch = work.await.unwrap().unwrap();
    assert!(
        prompt.is_ok(),
        "another session's write waited for the host body read"
    );
    assert_eq!(batch.changed, race);
    if !race {
        assert!(batch.released > 0, "{batch:?}");
    }
    let holds = reader.holds.lock().unwrap();
    assert_eq!(holds.len(), 1);
    assert_eq!(
        holds[0],
        store::HeldReads {
            writer: 0,
            pool: 0,
            free: 1
        }
    );
    assert_eq!(reader.batches.lock().unwrap().len(), 1);
    if race {
        let digest: String = rig.store.with_read(|c| c.query_row(
            "SELECT entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid='maintenance'",
            [&reference], |row| row.get(0))).unwrap();
        assert_eq!(digest, "changed");
        return;
    }
    if matches!(pass, Maintenance::Arguments) {
        assert_eq!(batch.released, 2);
        assert_eq!(reader.batches.lock().unwrap()[0], ["maintenance"]);
    }
    if matches!(pass, Maintenance::Replies) {
        let expected = store::harness_content::entry_digest(
            &store::harness_content::served_message(
                crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                crate::neutral::reply_text::Cleaning::EverySign,
                &row,
            )
            .unwrap(),
        );
        let actual: String = rig.store.with_read(|c| c.query_row(
            "SELECT entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid='maintenance'",
            [&reference], |row| row.get(0))).unwrap();
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn maintenance_held_bodies_leave_the_writer_free() {
    maintenance_isolated(Maintenance::Bodies, false).await;
}

#[tokio::test]
async fn maintenance_call_arguments_leave_the_writer_free() {
    maintenance_isolated(Maintenance::Arguments, false).await;
}

#[tokio::test]
async fn maintenance_reply_resealing_leaves_the_writer_free() {
    maintenance_isolated(Maintenance::Replies, false).await;
}

#[tokio::test]
async fn maintenance_held_body_changed_during_host_read_is_flagged_and_kept() {
    maintenance_isolated(Maintenance::Bodies, true).await;
}
#[tokio::test]
async fn maintenance_call_message_changed_during_host_read_is_flagged_and_kept() {
    maintenance_isolated(Maintenance::Arguments, true).await;
}
#[tokio::test]
async fn maintenance_reply_changed_during_host_read_is_flagged_and_kept() {
    maintenance_isolated(Maintenance::Replies, true).await;
}

#[tokio::test(start_paused = true)]
async fn periodic_sweep_skips_a_busy_session_and_expires_the_next_one() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    rig.handover_finished(&owner.session_ref().unwrap()).await;
    rig.runner.recover().await.unwrap();
    let a = owner.session_ref().unwrap();
    let b = format!("{a}-later");
    let mut session = rig.runner.session(&a).unwrap().unwrap();
    session.lineage = "later-line".into();
    session.retention = Some(0);
    rig.runner
        .store
        .write(&b, |tx| tx.put_session(&session, 1))
        .unwrap();
    let guard = rig.runner.lock(&a).await;
    let (lines, _logs) =
        Lines::of(&["periodic sweeps have skipped this busy session for over 30 seconds"]);
    tokio::time::timeout(Duration::from_millis(500), rig.runner.sweep())
        .await
        .expect("one busy session must not hold up the periodic pass");
    assert!(rig
        .runner
        .session(&b)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
    assert_eq!(rig.runner.sweep_skips.lock().unwrap()[&a].passes, 1);
    assert!(lines.taken().is_empty());
    tokio::time::advance(Duration::from_secs(31)).await;
    rig.runner.sweep().await;
    let logged = lines.taken();
    assert_eq!(logged.len(), 1, "{logged:?}");
    assert_eq!(logged[0].fields["session"], a);
    assert_eq!(logged[0].fields["skipped"], "2");
    rig.runner.sweep().await;
    assert!(
        lines.taken().is_empty(),
        "warn once per continuous busy spell"
    );
    drop(guard);
    rig.runner.sweep().await;
    assert!(!rig.runner.sweep_skips.lock().unwrap().contains_key(&a));
}

#[tokio::test(start_paused = true)]
async fn shutdown_sealing_still_waits_for_busy_session_locks() {
    let mut rig = stand_in::fixture();
    let owner = stand_in::owner();
    let sent = rig
        .call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let key = owner.session_ref().unwrap();
    rig.handover_finished(&key).await;
    rig.observe(&key).await;
    let before: RunRecord = rig
        .runner
        .store
        .read(&key, |tx| tx.run(sent["run_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(before.state, "active");
    let guard = rig.runner.lock(&key).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(100), rig.runner.shutdown())
            .await
            .is_err()
    );
    drop(guard);
    rig.runner.shutdown().await.unwrap();
    let params = json!({"run_id": sent["run_id"]});
    let paused = rig
        .call(&owner, "run.status", params.clone())
        .await
        .unwrap();
    assert_eq!(paused["state"], "paused", "{paused}");
    assert_eq!(paused["awaits"]["party"], "runner", "{paused}");
    assert_eq!(paused["awaits"]["reason"], "restart", "{paused}");

    let native = rig.host.only();
    rig.host.stop_turn(&native);
    rig.restart();
    let mut guard = Some(rig.runner.lock(&key).await);
    assert!(!rig.runner.try_restart_turn(&key, &mut guard).await.unwrap());
    drop(guard);
    let active = rig
        .call(&owner, "run.status", params.clone())
        .await
        .unwrap();
    assert_eq!(active["state"], "active", "{active}");
    rig.host.answer(&native, "finished after restart");
    rig.observe(&key).await;
    let result = rig.call(&owner, "run.result", params).await.unwrap();
    assert_eq!(result["state"], "completed", "{result}");
    assert_eq!(result["final_message"]["text"], "finished after restart");
}

#[test]
fn window_landings_uses_both_send_index_terms() {
    let rig = stand_in::fixture();
    let plan: Vec<String> = rig
        .store
        .with_read(|conn| {
            conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                store::records::WINDOW_LANDINGS
            ))?
            .query_map(["session", "lineage"], |row| row.get(3))?
            .collect()
        })
        .unwrap();
    assert!(
        plan.iter().any(|detail| detail
            .contains("USING INDEX harness_runner_landing_mid (session_ref=? AND <expr>=?)")),
        "{plan:#?}"
    );
}

/// A run that starts, and has its model step refused, while an observation pass waits on
/// the host with the session's lock released still ends with the refusal's code.
///
/// The pass read the session's runs before it asked the host, so it doesn't know the new
/// run. It must not take the refusal for one whose run has ended and drop it: the run
/// would then end as the host reports the refused step, in the host's words, and its
/// caller could not tell a refusal from a host failure.
#[tokio::test]
async fn a_step_refused_while_a_pass_waits_on_the_host_ends_its_run_by_the_refusals_code() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    // A first turn runs and ends, so the host is idle and a pass asks it about refused
    // prompts.
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;
    rig.host.answer(&rig.host.only(), "done");
    rig.observe(&reference).await;

    // A pass reads the session's runs, then waits on the host.
    let (asked, was_asked) = tokio::sync::oneshot::channel();
    let (go_on, may_go_on) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_refused_prompt.lock().unwrap() = Some((asked, may_go_on));
    let pass = tokio::spawn({
        let runner = rig.runner.clone();
        let reference = reference.clone();
        async move { runner.observe(&reference).await }
    });
    tokio::time::timeout(Duration::from_secs(10), was_asked)
        .await
        .expect("the pass asks the host about refused prompts")
        .unwrap();

    // Meanwhile its owner sends again, the host starts the turn, and the runner refuses
    // the turn's model step; the host stops the turn without an answer.
    let sent = tokio::time::timeout(
        Duration::from_secs(10),
        rig.call(&owner, "session.send", tests::send("again", "second")),
    )
    .await
    .expect("a send is taken while a pass waits on the host")
    .unwrap();
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    rig.handover_finished(&reference).await;
    rig.runner.refuse_step(&reference, "a_test_refusal");
    assert_eq!(
        rig.runner.step_refusal(&reference).map(|r| r.run_id),
        Some(run_id.clone())
    );
    rig.host.stop_turn(&rig.host.only());

    go_on.send(()).unwrap();
    pass.await.unwrap();
    rig.observe(&reference).await;
    let status = rig
        .call(&owner, "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "step_refused", "{status}");
}

/// A failed step can be followed by another attempt within the same OpenCode turn.
/// Force the host's idle observation before its terminal evidence, without a clock race.
#[tokio::test]
async fn an_opencode2_failed_reply_waits_for_recovery_or_a_failed_idle_ending() {
    for recovers in [true, false] {
        let rig = stand_in::fixture();
        rig.host
            .retries_failed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let owner = stand_in::owner();
        let reference = owner.session_ref().unwrap();
        let sent = rig
            .call(&owner, "session.send", tests::send("hello", "first"))
            .await
            .unwrap();
        let run = sent["run_id"].as_str().unwrap();
        rig.handover_finished(&reference).await;
        rig.observe(&reference).await;
        let error = json!({"type": "provider.invalid-output", "message": "stream ended without finish_reason", "status": 200});
        rig.host
            .push(json!({"id": "failed-step", "type": "assistant",
            "time": {"created": 10, "completed": 11}, "finish": "error",
            "error": error, "content": [{"type": "text", "text": "partial"}]}));
        rig.host.stop_turn(&rig.host.only());
        rig.observe(&reference).await;
        let status = rig
            .call(&owner, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(
            status["state"], "active",
            "an idle poll is not a failed turn: {status}"
        );
        assert!(status.get("error").is_none(), "{status}");

        if recovers {
            rig.host.answer(&rig.host.only(), "recovered");
        } else {
            // After retries exhaust, the real host writes an `idle` row with
            // `outcome: failed` carrying the provider error.
            *rig.host.failed_turn.lock().unwrap() = Some(error);
        }
        rig.observe(&reference).await;
        let status = rig
            .call(&owner, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        if recovers {
            assert_eq!(status["state"], "completed", "{status}");
            assert!(status.get("error").is_none(), "{status}");
        } else {
            assert_eq!(status["state"], "error", "{status}");
            assert_eq!(status["error"]["class"], "permanent");
            assert_eq!(status["error"]["provider_code"], "provider.invalid-output");
            assert_eq!(status["error"]["status"], 200);
        }
    }
}

/// Park an ordered steer in the host's inbox until the old turn stops. The idle-start
/// fallback gives it a new run instead of landing it in the stopped turn.
async fn steer_waiting_in_the_inbox(rig: &stand_in::Fixture, owner: &Binding) -> String {
    use std::sync::atomic::Ordering;

    rig.host.delivered_steers.store(true, Ordering::SeqCst);
    rig.host.step_proven_landings.store(true, Ordering::SeqCst);
    rig.host.retries_failed.store(true, Ordering::SeqCst);
    let reference = owner.session_ref().unwrap();
    let sent = rig
        .call(owner, "session.send", tests::send("First turn", "first"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    rig.observe(&reference).await;

    *rig.host.inbox_next_steer.lock().unwrap() = true;
    let mut steer = tests::send("Waiting steer", "steer");
    steer["delivery"] = json!(["steer", "idle_start"]);
    rig.call(owner, "session.send", steer).await.unwrap();
    rig.handover_finished(&reference).await;
    assert_eq!(rig.host.session(|s| s.inbox.len()), 1);
    sent["run_id"].as_str().unwrap().to_owned()
}

async fn start_the_waiting_steer(rig: &stand_in::Fixture, reference: &str) -> String {
    // Withdraw the untaken steer, choose idle_start, then store the new turn's prompt.
    for _ in 0..3 {
        rig.observe(reference).await;
    }
    let send: SendRecord = rig
        .runner
        .store
        .read(reference, |tx| {
            tx.send(&json!(["prefrontal-core", "steer"]).to_string())
        })
        .unwrap()
        .unwrap();
    assert_eq!(send.delivery, "queue");
    assert_eq!(send.ordered.unwrap().requeued, 1);
    assert!(rig.host.session(|s| s.busy && s.inbox.is_empty()));
    send.run_id
}

#[tokio::test]
async fn a_failed_opencode2_run_ends_when_its_waiting_steer_starts_another_turn() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let earlier = steer_waiting_in_the_inbox(&rig, &owner).await;
    let native = rig.host.only();
    rig.host.push(json!({"id":"failed-step", "type":"assistant",
        "time":{"created":10,"completed":11}, "finish":"error", "content":[],
        "error":{"type":"provider.rate-limit","message":"The usage limit has been reached","status":429}}));
    rig.host.stop_turn(&native);

    // Intake stores the failed reply, reads the old run, then gives up the session
    // lock to ask about refused prompts. Let the steer cross the idle boundary while
    // this observation still holds the old snapshot. There is no matching failed
    // idle report, as can happen when only the reply made it into the runner's store.
    let (asked, was_asked) = tokio::sync::oneshot::channel();
    let (resume, may_resume) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_refused_prompt.lock().unwrap() = Some((asked, may_resume));
    let intake = tokio::spawn({
        let runner = rig.runner.clone();
        let reference = reference.clone();
        async move { runner.catch_up(&reference).await }
    });
    tokio::time::timeout(Duration::from_secs(10), was_asked)
        .await
        .expect("intake observes the idle host after reading the runs")
        .unwrap();
    let successor = start_the_waiting_steer(&rig, &reference).await;
    assert_ne!(earlier, successor);
    resume.send(()).unwrap();
    intake.await.unwrap();

    rig.host.answer(&native, "The steer has its own answer");
    rig.observe(&reference).await;
    let ended = rig
        .call(&owner, "run.status", json!({"run_id":successor}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "completed", "{ended}");
    let ended = rig
        .call(&owner, "run.status", json!({"run_id":earlier}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(ended["error"]["provider_code"], "provider.rate-limit");
    assert_eq!(ended["error"]["status"], 429);
}

#[tokio::test]
async fn a_successor_prompt_does_not_preempt_the_earlier_turns_late_failure() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let earlier = steer_waiting_in_the_inbox(&rig, &owner).await;
    let run: RunRecord = rig
        .runner
        .store
        .read(&reference, |tx| tx.run_state(&earlier))
        .unwrap()
        .unwrap();
    *rig.host.failed_turn_prompt.lock().unwrap() = Some(run.start_message.unwrap());

    rig.host.stop_turn(&rig.host.only());
    let successor = start_the_waiting_steer(&rig, &reference).await;
    let status = rig
        .call(&owner, "run.status", json!({"run_id":successor}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    let status = rig
        .call(&owner, "run.status", json!({"run_id":earlier}))
        .await
        .unwrap();
    assert_eq!(
        status["state"], "active",
        "only a newer prompt is stored: {status}"
    );

    // The host can report the earlier turn's failure after the next prompt lands.
    *rig.host.failed_turn.lock().unwrap() = Some(json!({
        "type": "provider.rate-limit", "message": "The usage limit has been reached", "status": 429
    }));
    rig.observe(&reference).await;
    let status = rig
        .call(&owner, "run.status", json!({"run_id":earlier}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(status["error"]["provider_code"], "provider.rate-limit");
    assert_eq!(status["error"]["status"], 429);
    assert!(status.get("reason").is_none(), "{status}");
}

#[tokio::test]
async fn a_new_opencode2_run_seals_an_unexplained_earlier_run_before_its_start() {
    use std::sync::atomic::Ordering;

    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let earlier = steer_waiting_in_the_inbox(&rig, &owner).await;
    let native = rig.host.only();
    rig.host.stop_turn(&native);
    // Let the host start the new turn, but fold its receipt and its first answer in
    // the same pass so the earlier end can still precede the new start in the log.
    rig.runner.hold_run_starts.store(true, Ordering::SeqCst);
    let successor = start_the_waiting_steer(&rig, &reference).await;
    assert_ne!(earlier, successor);
    rig.host.answer(&native, "Output from the newer turn");
    rig.runner.hold_run_starts.store(false, Ordering::SeqCst);
    rig.observe(&reference).await;

    let ended = rig
        .call(&owner, "run.status", json!({"run_id":earlier}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "interrupted", "{ended}");
    assert_eq!(ended["reason"], "superseded_by_new_run", "{ended}");
    let mut subscription = rig
        .runner
        .subscribe(&owner, &json!({"from":"start"}))
        .await
        .unwrap();
    let frames = rig.runner.poll_later(&mut subscription).await.unwrap();
    let end = frames
        .iter()
        .position(|frame| {
            frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == earlier
        })
        .expect("the earlier run finished");
    let start = frames
        .iter()
        .position(|frame| {
            frame["event"]["type"] == "run_started" && frame["event"]["run_id"] == successor
        })
        .expect("the successor started");
    assert!(end < start, "{frames:?}");
    assert_eq!(frames[end]["event"]["reason"], "superseded_by_new_run");
    let _: cortexkit_role_llm_runner::run::RunStatus =
        serde_json::from_value(ended.clone()).unwrap();
    let _: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
        serde_json::from_value(frames[end].clone()).unwrap();
    if let Some(directory) = std::env::var_os("THALAMUS_SUPERSEDED_RUN_SAMPLES") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        for (name, body) in [
            ("run-status.json", &ended),
            ("run-finished.json", &frames[end]),
        ] {
            let text = serde_json::to_string_pretty(body).unwrap();
            std::fs::write(directory.join(name), format!("{text}\n")).unwrap();
        }
    }
}

/// A run that another pass ended while this pass waited on the host keeps that ending.
///
/// A pass reads the session's runs, then asks the host with the session's lock released.
/// Another pass can run whole in that time and end a run the first one read as going,
/// here by a refused model step. The first pass still holds its own copy of that run,
/// and the refusal that ended it is used up: going on, it would end the run a second
/// time as the host reports the refused step, and write the host's words over the
/// refusal's code.
#[tokio::test]
async fn a_run_ended_while_a_pass_waited_on_the_host_keeps_its_ending() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let sent = rig
        .call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().unwrap().to_owned();
    rig.observe(&reference).await;
    // The runner refuses the turn's model step. The host fails the turn for it, stores no
    // reply, and reports the failure in its own words, as OpenCode 2 does.
    rig.runner.refuse_step(&reference, "a_test_refusal");
    assert_eq!(
        rig.runner.step_refusal(&reference).map(|r| r.run_id),
        Some(run_id.clone())
    );
    *rig.host.failed_turn.lock().unwrap() =
        Some(json!({"type": "unknown", "message": "a_test_refusal"}));
    rig.host.stop_turn(&rig.host.only());

    // One pass reads the run as going, then waits on the host.
    let (asked, was_asked) = tokio::sync::oneshot::channel();
    let (go_on, may_go_on) = tokio::sync::oneshot::channel();
    *rig.host.pause_next_refused_prompt.lock().unwrap() = Some((asked, may_go_on));
    let pass = tokio::spawn({
        let runner = rig.runner.clone();
        let reference = reference.clone();
        async move { runner.observe(&reference).await }
    });
    tokio::time::timeout(Duration::from_secs(10), was_asked)
        .await
        .expect("the pass asks the host about refused prompts")
        .unwrap();

    // Another pass runs whole meanwhile and ends the run by its refusal.
    rig.observe(&reference).await;
    let ended = rig
        .call(&owner, "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "error", "{ended}");
    assert_eq!(ended["error"]["provider_code"], "step_refused", "{ended}");

    // The first pass goes on. The run stays as it ended.
    go_on.send(()).unwrap();
    pass.await.unwrap();
    rig.observe(&reference).await;
    let status = rig
        .call(&owner, "run.status", json!({"run_id": run_id}))
        .await
        .unwrap();
    assert_eq!(status, ended, "the run's ending changed after it ended");
}

/// The host is done with a whole turn: it answered, took in a steer and answered that, too. The
/// runner has read only the first answer so far. The run must not end with that one: whoever waits
/// for its result would get the wrong answer, and the steer would count as undelivered.
#[tokio::test]
async fn a_run_does_not_end_with_the_answer_before_a_steer_that_its_host_already_took_in() {
    let rig = stand_in::fixture();
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    rig.handover_finished(&reference).await;
    *rig.host.inbox_next_steer.lock().unwrap() = true;
    let mut steer = tests::send("also this", "steer");
    steer["delivery"] = json!("steer");
    let sent = rig.call(&owner, "session.send", steer).await.unwrap();
    rig.handover_finished(&reference).await;
    let status = || {
        let run = json!({"run_id": sent["run_id"]});
        rig.call(&owner, "run.status", run)
    };

    let native = rig.host.only();
    let (delivery, message, text) = {
        let mut sessions = rig.host.sessions.lock().unwrap();
        sessions
            .get_mut(&native)
            .unwrap()
            .inbox
            .pop_front()
            .unwrap()
    };
    rig.host.answer(&native, "to the first");
    // A host with a waiting steer stays at work between the two answers.
    rig.host.start_turn(&native);
    rig.runner.catch_up(&reference).await;
    let between = status().await.unwrap();
    assert_eq!(between["state"], "active", "{between}");
    rig.host
        .push(json!({"id": message, "type": "user", "time": {"created": 1}, "text": text}));
    rig.host.answer(&native, "to both");
    rig.runner.observe(&reference).await;
    // From the store: the operation would read the host's messages first.
    let run = sent["run_id"].as_str().unwrap();
    let early = (rig.runner.store)
        .read(&reference, |tx| tx.run_state::<super::RunRecord>(run))
        .unwrap()
        .unwrap();
    assert_eq!(early.state, "active");

    // A host's intake settles the receipt before it stores the message.
    let landed = thalamus_harness::ledger::ReceiptState::Landed {
        via: thalamus_harness::contract::LandedVia::Native,
        evidence: thalamus_harness::ledger::LandedEvidence::HostHistory {
            message_id: thalamus_harness::contract::MessageId(message),
        },
    };
    let now = thalamus_harness::ledger::Timestamp(rig.runner.now());
    (rig.ledger.lock().unwrap())
        .transition(&delivery, landed, now)
        .unwrap();
    rig.observe(&reference).await;
    let done = status().await.unwrap();
    assert_eq!(done["state"], "completed", "{done}");
    assert_eq!(done["undelivered_steers"], json!([]), "{done}");
    let result = json!({"run_id": sent["run_id"]});
    let result = rig.call(&owner, "run.result", result).await.unwrap();
    assert!(result.to_string().contains("to both"), "{result}");
}

/// A session on the stand-in host that serves its replies cleaned, after one turn the
/// host answered with `text`, with the reply's body read back from the host on every
/// read. Answers the session, the reply's id and the host's row for it.
async fn cleaned_session_answered(rig: &stand_in::Fixture, text: &str) -> (String, String, Value) {
    let owner = stand_in::owner();
    rig.call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    let reference = owner.session_ref().unwrap();
    let mut session = rig.runner.session(&reference).unwrap().unwrap();
    session.render_tags = true;
    rig.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    rig.observe(&reference).await;
    rig.host.answer(&rig.host.only(), text);
    rig.observe(&reference).await;
    let row = rig
        .host
        .session(|session| session.rows.last().unwrap().clone());
    let mid = row["id"].as_str().unwrap().to_owned();
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1 AND mid=?2",
                [&reference, &mid],
            )
        })
        .unwrap();
    rig.runner.store.install_test_reader(
        &reference,
        Arc::new(MemoryReader(
            rig.host.session(|session| session.rows.clone()),
        )),
    );
    (reference, mid, row)
}

async fn history_version_of(rig: &stand_in::Fixture) -> u64 {
    rig.call(&stand_in::owner(), "session.head", json!({}))
        .await
        .unwrap()["history_version"]
        .as_u64()
        .unwrap()
}

fn stored_digest(rig: &stand_in::Fixture, reference: &str, mid: &str) -> String {
    rig.store
        .with_read(|c| {
            c.query_row(
                "SELECT entry_digest FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                [reference, mid],
                |row| row.get(0),
            )
        })
        .unwrap()
}

/// A reply an earlier build took in holds a tag in the middle of a sentence, so its
/// digest names the text the earlier cleaning rule served, with the space the tag left.
/// A read still accepts it as the same message, and serves it in that earlier text: a
/// reader holds a message by the session's history version, so the text may not change
/// under a version it already has. The session's next sweep moves the reply to the
/// digest of the text the rule in force gives and raises the history version in the
/// same write; from then on reads serve the new text. After that, reads and sweeps
/// change nothing.
#[tokio::test]
async fn a_reply_sealed_under_the_earlier_cleaning_is_served_then_moved_and_raises_history_once() {
    use store::harness_content as content;
    let rig = stand_in::fixture();
    let sign = '\u{a7}';
    let written = format!("{sign}7{sign} the file {sign}4{sign} holds it");
    let (reference, mid, row) = cleaned_session_answered(&rig, &written).await;
    let profile = crate::compaction::OPENCODE2_SERIALIZER_PROFILE;
    let earlier = content::served_cleaned_before(profile, &row).unwrap();
    let current = content::served_message(
        profile,
        crate::neutral::reply_text::Cleaning::EverySign,
        &row,
    )
    .unwrap();
    assert_eq!(earlier["content"][0]["text"], "the file  holds it");
    assert_eq!(current["content"][0]["text"], "the file holds it");
    // As an earlier build left it: on the digest of the text that build served.
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET entry_digest=?3 WHERE session_ref=?1 AND mid=?2",
                [&reference, &mid, &content::entry_digest(&earlier)],
            )
        })
        .unwrap();
    let before = history_version_of(&rig).await;

    let read = || async {
        rig.call(
            &stand_in::owner(),
            "session.read",
            json!({"from_ordinal": 1, "limit": 10}),
        )
        .await
        .expect("a reply sealed under the earlier cleaning is still served")
        .to_string()
    };
    let page = read().await;
    assert!(
        page.contains("the file  holds it"),
        "the text changed under the history version readers hold: {page}"
    );
    assert!(!page.contains("the file holds it"), "{page}");
    assert_eq!(
        history_version_of(&rig).await,
        before,
        "a read raises nothing"
    );

    let session = rig.runner.session(&reference).unwrap().unwrap();
    rig.runner.reseal_found(&reference, &session).await;
    assert_eq!(
        stored_digest(&rig, &reference, &mid),
        content::entry_digest(&current)
    );
    assert_eq!(history_version_of(&rig).await, before + 1);

    let page = read().await;
    assert!(page.contains("the file holds it"), "{page}");
    assert!(!page.contains("the file  holds it"), "{page}");
    let session = rig.runner.session(&reference).unwrap().unwrap();
    rig.runner.reseal_found(&reference, &session).await;
    assert_eq!(
        history_version_of(&rig).await,
        before + 1,
        "a moved reply raises nothing again"
    );
}

/// A reply both cleaning rules clean alike (its only tag leads it) is on the digest of
/// the text served now whichever rule sealed it: a read notes nothing, and a sweep
/// writes nothing and raises nothing.
#[tokio::test]
async fn a_reply_both_cleaning_rules_clean_alike_raises_nothing() {
    let rig = stand_in::fixture();
    let sign = '\u{a7}';
    let (reference, mid, _row) =
        cleaned_session_answered(&rig, &format!("{sign}7{sign} the file holds it")).await;
    let digest = stored_digest(&rig, &reference, &mid);
    let before = history_version_of(&rig).await;
    rig.call(
        &stand_in::owner(),
        "session.read",
        json!({"from_ordinal": 1, "limit": 10}),
    )
    .await
    .unwrap();
    assert!(!rig.runner.store.content.earlier.any(&reference));
    let session = rig.runner.session(&reference).unwrap().unwrap();
    rig.runner.reseal_found(&reference, &session).await;
    assert_eq!(stored_digest(&rig, &reference, &mid), digest);
    assert_eq!(history_version_of(&rig).await, before);
}

/// A page read from a host's local journal. The journal can be slow to read, so the read
/// runs on a blocking thread, and the async thread that asked goes on with the work of other
/// sessions. The page's messages are read together, not one job for each.
#[tokio::test]
async fn a_slow_journal_read_of_a_page_leaves_the_async_thread_free() {
    let rig = stand_in::fixture();
    let (reference, ..) = cleaned_session_answered(&rig, "done").await;
    rig.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry SET raw=NULL WHERE session_ref=?1 AND origin='host'",
                [&reference],
            )
        })
        .unwrap();
    let (entered, reading) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel();
    let reader = Arc::new(BlockingReader {
        memory: MemoryReader(rig.host.session(|session| session.rows.clone())),
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(Some(released)),
        holds: Mutex::default(),
        batches: Mutex::default(),
    });
    rig.runner.forget_cached_bodies(&reference);
    rig.runner
        .store
        .install_test_reader(&reference, reader.clone());
    let lineage = rig.runner.session(&reference).unwrap().unwrap().lineage;
    let store = rig.runner.store.clone();
    let read = tokio::spawn(async move {
        store
            .entry_page_later(&reference, &lineage, 1, 10, 1 << 20)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), reading)
        .await
        .expect("the page asks the journal for its messages")
        .unwrap();
    // This test has one async thread. Were the journal read on it, the read would be over,
    // unreleased, before the test could go on.
    release
        .send(())
        .expect("the journal was read on the async thread");
    let page = read.await.unwrap().unwrap();
    assert!(page.entries.len() > 1, "{page:?}");
    assert!(page.entries.iter().all(|entry| !entry.raw.is_empty()));
    let mids: Vec<String> = page.entries.iter().map(|entry| entry.mid.clone()).collect();
    assert_eq!(*reader.batches.lock().unwrap(), [mids]);
}
