//! Chats after a power loss. The open repairs their numbers and marks each one, and that
//! mark alone starts no host: a finished chat stays parked until something needs its host.
//! Whatever that is (a message, a history read, a side question, a move to another harness
//! or computer), and however many days later, first takes in what the host holds beyond the
//! store and clears the mark, and only then numbers or sends anything.
use super::agent_data::tests as moves;
use super::stand_in::{self, owner, Fixture};
use super::test_providers::{attach_to_runner, Mc};
use super::*;
use std::sync::atomic::Ordering;
use std::time::Duration;
use thalamus_high_water::HighWater;

const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
/// A reply the host stored whose commit in the runner's store the power loss undid.
const LOST_REPLY: &str = "lost-reply";

fn key() -> String {
    owner().session_ref().unwrap()
}

fn record(f: &Fixture) -> SessionRecord {
    f.runner.session(&key()).unwrap().unwrap()
}

fn starts(f: &Fixture) -> usize {
    f.host.launches.lock().unwrap().len()
}

/// Finish the running turn, and let the runner see it.
async fn answered(f: &Fixture, text: &str) {
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    f.host.answer(&f.host.only(), text);
    f.observe(&key()).await;
}

async fn first_turn(f: &Fixture, plan: Option<Value>) {
    let mut params = tests::send("hello", "first");
    if let Some(plan) = plan {
        params["plan"] = plan;
    }
    f.call(&owner(), "session.send", params).await.unwrap();
    answered(f, "done").await;
}

/// Sweep until the idle chat's host is stopped.
async fn park(f: &Fixture) {
    f.clock.fetch_add(61_000, Ordering::SeqCst);
    for _ in 0..5 {
        f.runner.sweep().await;
        if record(f).parked {
            return;
        }
    }
    panic!("the finished chat was not parked");
}

/// The computer lost its power and the module starts again: every host is gone, the store's
/// numbers are repaired, and the chats are marked, as the module's open does it. The
/// startup recovery hasn't run yet.
fn lose_power(f: &mut Fixture, compaction: Option<&Arc<Mc>>) -> Arc<HighWater> {
    f.host.forget();
    let numbers = crate::high_water::test_power_loss(&f.store);
    f.restart();
    f.runner.set_resume_after_restart(true);
    if let Some(mc) = compaction {
        attach_to_runner(&f.runner, &f.store, mc);
    }
    crate::high_water::runner_state::settle_lost_sessions(
        &f.store,
        &numbers,
        &mut crate::high_water::Transition(&f.runner),
    )
    .unwrap();
    numbers
}

/// The start's own recovery, and then two minutes of the watcher, which visits every chat
/// at least once a minute.
async fn start_and_sweep(f: &Fixture) {
    f.runner.recover().await.unwrap();
    for _ in 0..120 {
        tokio::time::advance(Duration::from_secs(1)).await;
        f.clock.fetch_add(1_000, Ordering::SeqCst);
        f.runner.sweep().await;
    }
}

/// The host's own history has one more reply than the store.
fn host_is_ahead(f: &Fixture) {
    f.host.push(
        json!({"id": LOST_REPLY, "type": "assistant", "finish": "stop",
        "time": {"created": 900, "completed": 901},
        "content": [{"type": "text", "text": "the reply the store lost"}]}),
    );
}

/// The stored messages in order, by id, with their ordinals.
fn stored(f: &Fixture) -> Vec<(u64, String)> {
    let lineage = record(f).lineage;
    f.runner
        .store
        .snapshot(&key(), |tx| tx.full_entry_index(&lineage))
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| (entry.ordinal, entry.mid))
        .collect()
}

/// A finished chat, parked, after a power loss and a whole start; its host holds
/// [`LOST_REPLY`] besides.
async fn marked_and_ahead() -> Fixture {
    let mut f = stand_in::fixture();
    first_turn(&f, None).await;
    park(&f).await;
    host_is_ahead(&f);
    lose_power(&mut f, None);
    start_and_sweep(&f).await;
    assert!(record(&f).parked && record(&f).restore_recovery);
    f
}

fn assert_recovered(f: &Fixture) {
    let session = record(f);
    assert!(!session.restore_recovery, "the mark is still set");
    assert!(
        stored(f).iter().any(|(_, mid)| mid == LOST_REPLY),
        "the host's newer reply was not taken in: {:?}",
        stored(f)
    );
}

#[tokio::test(start_paused = true)]
async fn turn_event_numbers_skip_every_batch_the_lost_store_may_have_published() {
    let mut f = stand_in::fixture();
    first_turn(&f, None).await;
    let latest = |f: &Fixture| {
        f.store
            .with_read(|db| {
                db.query_row(
                    "SELECT MAX(wal_seq) FROM harness_runner_event WHERE session_ref=?1",
                    [key()],
                    |row| crate::sqlite_integer::read_u64(row, 0),
                )
            })
            .unwrap()
    };
    let before = latest(&f);
    let high = lose_power(&mut f, None);
    let family = crate::high_water::EVENT_LOG.name;
    let lost = high
        .report()
        .families
        .iter()
        .find(|f| f.family == family)
        .unwrap()
        .raise;
    let last_possible = lost.apply(before);
    assert!(last_possible > before + 1);
    assert!(
        high.floor(family) >= last_possible,
        "a chat absent from the copy must also skip lost batches"
    );
    let next = f
        .runner
        .store
        .write(&key(), |tx| {
            tx.first_event(json!({"event":"after_recovery"}))
        })
        .unwrap();
    assert!(next > last_possible);
    assert_eq!(next, latest(&f));
    let absent = f
        .runner
        .store
        .write("absent", |tx| tx.first_event(json!({"event":"new"})))
        .unwrap();
    assert!(absent > last_possible);
    f.store
        .with_conn_fenced(|tx| {
            let mut detached = store::Tx::detached(tx, "incoming");
            let next = detached.first_event(json!({"event":"settlement"}))?;
            assert_eq!(next, high.floor(family) + 1);
            detached.finish_detached()?;
            let stored = tx.query_row(
                "SELECT wal_seq FROM harness_runner_event WHERE session_ref='incoming'",
                [],
                |row| crate::sqlite_integer::read_u64(row, 0),
            )?;
            assert_eq!(stored, next);
            Ok(())
        })
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn last_turn_number_fits_and_neither_counter_can_wrap() {
    use thalamus_high_water::{EVENTS_PER_WRITE, MAX_EVENT_BATCH};

    let f = stand_in::fixture();
    first_turn(&f, None).await;
    let publisher =
        crate::session_events::Publisher::open(f.store.clone(), &crate::session_events::Unreported)
            .unwrap();
    f.runner.set_step_publisher(publisher.clone());
    f.runner
        .store
        .write(&key(), |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_event VALUES (?1,?2,0,'{}')",
                rusqlite::params![key(), crate::sqlite_integer::sql_i64(MAX_EVENT_BATCH - 1)?],
            )?;
            Ok(())
        })
        .unwrap();
    let start_at = |index: u64| {
        f.runner.store.write(&key(), |tx| {
            for _ in 0..index {
                tx.event(json!({"event":"other"}));
            }
            tx.event(json!({"event":"run_started", "run_id":"last-turn"}));
            Ok(())
        })
    };
    assert!(start_at(EVENTS_PER_WRITE).is_err());
    start_at(EVENTS_PER_WRITE - 1).unwrap();
    assert!(start_at(0).is_err());
    let queued = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(1))
        .await
        .unwrap();
    assert_eq!(queued.len(), 1);
    let notice: Value = serde_json::from_str(&queued[0].body).unwrap();
    assert_eq!(notice["seq"].as_u64(), Some(u64::MAX));
}

#[tokio::test(start_paused = true)]
async fn a_power_loss_starts_no_finished_chat() {
    let mut f = stand_in::fixture();
    first_turn(&f, None).await;
    park(&f).await;
    let before = record(&f);
    let launched = starts(&f);

    lose_power(&mut f, None);
    let marked = record(&f);
    assert_ne!(marked.lineage, before.lineage, "no new history line");
    assert!(marked.history_version > before.history_version);
    assert!(marked.lineage_generation > before.lineage_generation);
    assert!(marked.restore_recovery);
    let told: bool = f
        .store
        .with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_event WHERE session_ref=?1
                 AND instr(CAST(event AS TEXT),'store_restored')>0)",
                [key()],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(told, "a reader is not told to load the history again");

    start_and_sweep(&f).await;
    let after = record(&f);
    assert_eq!(starts(&f), launched, "the mark alone started a host");
    assert!(after.parked && after.restore_recovery);
    assert_eq!(after.lineage, marked.lineage);
    assert!(f.runner.recovery_ready(&key()).is_ok());
}

/// A chat whose host was still up, idle, when the power went is parked as after any other
/// stop, and not started first.
#[tokio::test(start_paused = true)]
async fn a_power_loss_starts_no_idle_chat_whose_host_was_up() {
    let mut f = stand_in::fixture();
    first_turn(&f, None).await;
    assert!(!record(&f).parked);
    let launched = starts(&f);
    lose_power(&mut f, None);
    start_and_sweep(&f).await;
    assert_eq!(starts(&f), launched, "the mark alone started a host");
    assert!(record(&f).parked && record(&f).restore_recovery);
}

#[tokio::test(start_paused = true)]
async fn a_chat_whose_run_was_cut_goes_on_at_the_start_after_a_power_loss() {
    let mut f = stand_in::fixture_for(host::OPENCODE2);
    let mut owner = owner();
    owner.identity.harness = host::OPENCODE2.into();
    let key = owner.session_ref().unwrap();
    let run = f
        .call(&owner, "session.send", tests::send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.host.stop_turn(&f.host.only());
    f.runner.set_resume_after_restart(true);
    f.runner
        .seal_session_restart(&key, "host_exited")
        .await
        .unwrap();
    let launched = starts(&f);
    lose_power(&mut f, None);
    f.runner.recover().await.unwrap();
    assert!(starts(&f) > launched, "the cut run's host was not started");
    let session = f.runner.session(&key).unwrap().unwrap();
    assert!(!session.parked && !session.restore_recovery);
    f.runner.sweep().await;
    let run = f
        .call(
            &owner,
            "run.status",
            json!({"run_id": run["run_id"].as_str().unwrap()}),
        )
        .await
        .unwrap();
    assert_eq!(f.host.restart_offers.load(Ordering::SeqCst), 1, "{run}");
    assert_eq!(run["state"], "active", "{run}");
}

#[tokio::test(start_paused = true)]
async fn a_message_days_after_a_power_loss_first_recovers_the_chat() {
    let f = marked_and_ahead().await;
    let line = record(&f).lineage;
    let before = stored(&f);
    let launched = starts(&f);
    for _ in 0..5 {
        f.clock.fetch_add(DAY_MS, Ordering::SeqCst);
        f.runner.sweep().await;
    }
    assert_eq!(starts(&f), launched);

    f.call(&owner(), "session.send", tests::send("days later", "later"))
        .await
        .unwrap();
    assert_recovered(&f);
    answered(&f, "answer days later").await;
    assert_eq!(starts(&f), launched + 1);
    assert_eq!(
        record(&f).lineage,
        line,
        "the chat keeps the line it was given"
    );
    let after = stored(&f);
    assert_eq!(after[..before.len()], before[..], "stored messages moved");
    let ordinals: Vec<u64> = after.iter().map(|(ordinal, _)| *ordinal).collect();
    assert_eq!(
        ordinals,
        (1..=after.len() as u64).collect::<Vec<_>>(),
        "{after:?}"
    );
    assert_eq!(
        after[before.len()].1,
        LOST_REPLY,
        "the new message was numbered before the host's older reply: {after:?}"
    );
    assert_eq!(after.len(), before.len() + 3, "{after:?}");
    // Recovered, the chat parks like any other.
    park(&f).await;
}

#[tokio::test(start_paused = true)]
async fn a_history_read_days_after_a_power_loss_first_recovers_the_chat() {
    let f = marked_and_ahead().await;
    let launched = starts(&f);
    f.clock.fetch_add(5 * DAY_MS, Ordering::SeqCst);
    let page = f
        .call(&owner(), "session.history", json!({"limit": 50}))
        .await
        .unwrap();
    assert_recovered(&f);
    assert!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["mid"] == LOST_REPLY),
        "the read left out the host's newer reply: {page}"
    );
    f.call(&owner(), "session.send", tests::send("after it", "later"))
        .await
        .unwrap();
    answered(&f, "answer").await;
    assert_eq!(starts(&f), launched + 1, "the chat was recovered twice");
    let ordinals: Vec<u64> = stored(&f).iter().map(|(ordinal, _)| *ordinal).collect();
    assert_eq!(ordinals, (1..=ordinals.len() as u64).collect::<Vec<_>>());
}

/// A read has started the host and is still taking its history in when a message arrives.
/// The message finishes the recovery itself instead of going ahead of it, and the read,
/// which ends later on what it saw before, leaves the new run alone.
#[tokio::test]
async fn a_message_during_a_reads_recovery_neither_overtakes_it_nor_loses_its_run() {
    let mut f = stand_in::fixture();
    first_turn(&f, None).await;
    park(&f).await;
    host_is_ahead(&f);
    lose_power(&mut f, None);
    f.runner.recover().await.unwrap();
    assert!(record(&f).parked && record(&f).restore_recovery);

    let (asked, state_asked) = tokio::sync::oneshot::channel();
    let (resume, resumed) = tokio::sync::oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((asked, resumed));
    let owner = owner();
    let read = f.call(&owner, "session.history", json!({"limit": 50}));
    let meanwhile = async {
        state_asked.await.unwrap();
        assert!(record(&f).restore_recovery, "the read had finished already");
        let run = f
            .call(&owner, "session.send", tests::send("meanwhile", "later"))
            .await
            .unwrap();
        assert_recovered(&f);
        f.handover_finished(&key()).await;
        f.observe(&key()).await;
        resume.send(()).unwrap();
        run
    };
    let (_, run) = tokio::join!(read, meanwhile);
    let status = f
        .call(&owner, "run.status", json!({"run_id": run["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "active", "{status}");
    f.host.answer(&f.host.only(), "answer");
    f.observe(&key()).await;
    let status = f
        .call(&owner, "run.status", json!({"run_id": run["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "completed", "{status}");
    let after = stored(&f);
    assert_eq!(after[after.len() - 3].1, LOST_REPLY, "{after:?}");
}

/// The compaction provider of a marked chat hears nothing until the chat's next model
/// request, which sets it up again on the new history line, with a statement number above
/// every one it was sent before the power loss.
#[tokio::test]
async fn a_marked_chat_sets_its_compaction_provider_up_again_at_its_next_request() {
    async fn step(f: &Fixture) {
        f.runner
            .compaction_step(
                &key(),
                "surface",
                Some(("system", &json!([]))),
                Some(f.clock.load(Ordering::SeqCst)),
                None,
            )
            .await
            .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
            .expect("the session is compacted");
    }
    let mut f = stand_in::fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES.to_owned());
    attach_to_runner(&f.runner, &f.store, &mc);
    let mut plan = tests::worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    first_turn(&f, Some(plan)).await;
    step(&f).await;
    let newest = |calls: Vec<Value>| {
        calls
            .iter()
            .filter_map(|call| call["params"]["statement_seq"].as_u64())
            .max()
    };
    let last = newest(mc.calls.lock().unwrap().clone()).expect("no statement was numbered");
    park(&f).await;

    let before = record(&f).lineage;
    lose_power(&mut f, Some(&mc));
    let line = record(&f).lineage;
    assert_ne!(line, before);
    mc.calls.lock().unwrap().clear();
    f.runner.recover().await.unwrap();
    for _ in 0..3 {
        f.runner.sweep().await;
    }
    f.clock.fetch_add(5 * DAY_MS, Ordering::SeqCst);
    f.call(&owner(), "session.send", tests::send("days later", "later"))
        .await
        .unwrap();
    f.handover_finished(&key()).await;
    f.observe(&key()).await;
    assert!(!record(&f).restore_recovery);
    let early: Vec<Value> = mc
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|call| !call["params"]["statement_seq"].is_null())
        .cloned()
        .collect();
    assert!(early.is_empty(), "a statement before the Setup: {early:?}");
    step(&f).await;
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    let setup = &setups[0]["params"];
    assert!(
        setup["statement_seq"].as_u64().unwrap() > last,
        "{setup} after {last}"
    );
    // The view starts from what the chat holds now: three messages, on the line the repair
    // gave it.
    assert_eq!(setup["newest"]["ordinal"], 3, "{setup}");
    assert_eq!(record(&f).lineage, line);
}

/// A side question is asked from the newest message the chat holds, so a marked chat takes
/// in its host's messages before the question's base is named.
#[tokio::test]
async fn a_side_question_on_a_marked_chat_first_recovers_it() {
    let mut f = stand_in::fixture();
    assert!(f
        .host
        .forks
        .set(Arc::new(fork::stand_in::StandInForks::default()))
        .is_ok());
    let mut plan = tests::worker_plan();
    plan["fork_callers"] = json!(["prefrontal-core"]);
    first_turn(&f, Some(plan)).await;
    park(&f).await;
    host_is_ahead(&f);
    lose_power(&mut f, None);
    f.runner.recover().await.unwrap();
    assert!(record(&f).restore_recovery);

    let prepared = f
        .call(&owner(), "session.fork_prepare", json!({}))
        .await
        .unwrap();
    assert_recovered(&f);
    let fork: fork::ForkRecord = f
        .runner
        .store
        .read(&key(), |tx| tx.fork(prepared["fork_id"].as_str().unwrap()))
        .unwrap()
        .unwrap();
    assert_eq!(fork.at, LOST_REPLY);
}

/// A finished head after a power loss and the start's recovery, whose host is ahead.
async fn marked_head() -> (Fixture, Binding) {
    let (mut f, binding, _) = Box::pin(moves::idle_export()).await;
    host_is_ahead(&f);
    lose_power(&mut f, None);
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    f.runner.set_closed_files(closed::files::ClosedFiles::new(
        f._dir.path(),
        Arc::new(super::retention::release_expect_tests::NoKeys),
    ));
    f.runner.recover().await.unwrap();
    assert!(record(&f).restore_recovery);
    (f, binding)
}

/// Freeze the chat for a switch to another harness.
async fn freeze(f: &Fixture, binding: Binding) {
    let params = json!({"move_id": "switch", "request_key": "switch/freeze",
        "sealed": {"to": {"harness": crate::payer::CLAUDE_CODE,
            "model": {"provider": "anthropic", "model": "claude-haiku-5-5"}}}});
    let body = json!({"method": harness_move::FREEZE, "params": params}).to_string();
    let answer = Box::pin(harness_move::serve_route(
        &f.runner,
        harness_move::app::Route::Session(Box::new(binding)),
        body.as_bytes(),
    ))
    .await
    .unwrap();
    assert_eq!(answer["idle"], true, "{answer}");
}

/// Freezing a chat for a switch to another harness closes it to the writes its recovery
/// makes, so the recovery comes first.
#[tokio::test]
async fn a_harness_switch_of_a_marked_chat_first_recovers_it() {
    let (f, binding) = marked_head().await;
    freeze(&f, binding).await;
    assert_recovered(&f);
}

/// A harness that isn't installed any more can't be asked for its messages. The chat can
/// still be taken to another harness, with what the store holds.
#[tokio::test]
async fn a_marked_chat_can_leave_a_harness_that_is_not_installed() {
    let (f, binding) = marked_head().await;
    f.host.not_installed.store(true, Ordering::SeqCst);
    let launched = starts(&f);
    freeze(&f, binding).await;
    assert_eq!(starts(&f), launched);
    assert!(record(&f).restore_recovery);
}

/// A move to another computer carries the runner's records, which it refuses to do for a
/// chat that is still marked. The marked chat is recovered before it is frozen, so it can
/// be moved without anybody opening it first.
#[tokio::test]
async fn a_marked_chat_can_be_moved_to_another_computer() {
    let (mut f, _, reference) = Box::pin(moves::idle_export()).await;
    lose_power(&mut f, None);
    f.runner.recover().await.unwrap();
    assert!(record(&f).restore_recovery);
    let door = Arc::new(crate::agent_streams::stand_in::StandInDoor::uploading());
    let _producer = moves::stream(&f, &door, &reference).await;

    let prepared = Box::pin(moves::cut(&f.runner, "prepare", &reference))
        .await
        .unwrap_or_else(|refusal| panic!("the marked chat can't be moved: {refusal:?}"));
    assert!(!record(&f).restore_recovery);
    let end = prepared["items"][0]["endOffset"].as_u64().unwrap();
    assert!(end > 0, "{prepared}");
}
