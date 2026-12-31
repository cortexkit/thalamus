use super::*;
use crate::runner::lost_login::LostLogin;
use crate::RunnerAssembly;
use cortexkit_role_llm_runner::run::RunError;

const STDOUT: &str = include_str!("../fixtures/stdout-2.1.318.jsonl");

#[test]
fn a_delivery_has_one_uuid_whoever_derives_it() {
    let first = delivery_uuid(&DeliveryId("llmr:send-1".into()));
    assert_eq!(first, delivery_uuid(&DeliveryId("llmr:send-1".into())));
    assert_ne!(first, delivery_uuid(&DeliveryId("llmr:send-2".into())));
    let parsed: uuid::Uuid = first.parse().unwrap();
    assert_eq!(parsed.get_version_num(), 4);
}

fn prompt(progress: Progress) -> Prompt {
    Prompt {
        progress,
        ..Prompt::queued(1)
    }
}

/// The capture's first process, replayed into a session's state: each stdin line it was
/// sent registers its prompt as a delivery does, and each stdout event applies.
#[test]
fn the_captured_events_end_each_prompts_turn_as_it_ended() {
    let mut state = State {
        generation: 1,
        alive: true,
        ..State::default()
    };
    let mut uuids = Vec::new();
    for line in STDOUT.lines() {
        let value: Value = serde_json::from_str(line).unwrap();
        if let Some(sent) = value.get("_sent") {
            if let Some(uuid) = sent["uuid"].as_str() {
                state
                    .prompts
                    .insert(uuid.to_owned(), prompt(Progress::Queued));
                uuids.push(uuid.to_owned());
            }
            continue;
        }
        if let Some(event) = stream::event(line) {
            apply(&mut state, 1, event);
        }
    }
    assert!(!state.busy);
    assert_eq!(state.turns, 3);
    let ending = |at: usize| state.prompts[&uuids[at]].ending.clone();
    // A turn with a tool call, then the steered turn (the prompt and its steer end with
    // the same turn), then the interrupted one.
    assert_eq!(ending(0), Some((1, TurnEnding::Completed)));
    assert_eq!(ending(1), Some((2, TurnEnding::Completed)));
    assert_eq!(ending(2), Some((2, TurnEnding::Completed)));
    assert_eq!(ending(3), Some((3, TurnEnding::Interrupted)));
    assert_eq!(state.prompts[&uuids[3]].progress, Progress::Cancelled);
    // An event of a process that was replaced changes nothing.
    let before = state.turns;
    apply(&mut state, 0, Event::TurnEnded(TurnEnding::Completed));
    assert_eq!(state.turns, before);
}

/// Claude Code ends the turn with the gateway's sentence and the status 400, which reads like a
/// refusal by the provider.
#[test]
fn a_turn_whose_login_is_gone_ends_for_that_and_not_with_the_providers_refusal() {
    let refused = |status| {
        let mut error = RunError::new("permanent", "API Error: 400", "provider_error");
        error.status = Some(status);
        Event::TurnEnded(TurnEnding::Failed(error.into()))
    };
    let code = |state: &mut State, status| {
        state
            .prompts
            .insert("turn".into(), prompt(Progress::Started));
        apply(state, 1, Event::TurnStarted);
        apply(state, 1, refused(status));
        let Some((_, TurnEnding::Failed(error))) = state.prompts["turn"].ending.clone() else {
            panic!("the turn failed");
        };
        (error.provider_code.clone(), error.status)
    };
    let mut state = State {
        generation: 1,
        alive: true,
        ..State::default()
    };
    for (lost, expected) in [
        (LostLogin::Removed, "account_selection_refused"),
        (LostLogin::Ended, "auth_required"),
    ] {
        state.lost_login = Some(lost);
        assert_eq!(code(&mut state, 400), (expected.into(), None));
        // The next turn's refusal is the provider's own again.
        assert_eq!(code(&mut state, 400), ("provider_error".into(), Some(400)));
    }
    // A request that got a login later and that the provider then refused.
    state.lost_login = Some(LostLogin::Removed);
    assert_eq!(code(&mut state, 529), ("provider_error".into(), Some(529)));
}

#[test]
fn a_prompt_still_queued_is_not_ended_by_the_turn_before_it() {
    let mut state = State {
        generation: 1,
        ..State::default()
    };
    state
        .prompts
        .insert("running".into(), prompt(Progress::Started));
    state
        .prompts
        .insert("waiting".into(), prompt(Progress::Queued));
    apply(&mut state, 1, Event::TurnStarted);
    assert!(state.busy);
    apply(&mut state, 1, Event::TurnEnded(TurnEnding::Completed));
    assert_eq!(
        state.prompts["running"].ending,
        Some((1, TurnEnding::Completed))
    );
    assert_eq!(state.prompts["waiting"].ending, None);
}

pub(super) fn host() -> (tempfile::TempDir, Arc<ClaudeCodeHost>) {
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable: "/nonexistent/claude".into(),
            version: process::PINNED_VERSION.into(),
            plugin: None,
            fork_tools: false,
        },
        dir.path(),
    );
    (dir, host)
}

fn session(host: &ClaudeCodeHost, dir: &std::path::Path) -> Arc<Session> {
    session_named(host, dir, "key", "ref")
}

fn session_named(
    host: &ClaudeCodeHost,
    dir: &std::path::Path,
    key: &str,
    reference: &str,
) -> Arc<Session> {
    let id = uuid::Uuid::new_v4();
    let session = Arc::new(Session {
        reference: reference.into(),
        id,
        project: dir.to_path_buf(),
        model: "claude-haiku-5-5".into(),
        folder: dir.join("s"),
        file: dir.join("s.jsonl"),
        launch_secret: Mutex::new(None),
        state: Mutex::new(State {
            generation: 1,
            ..State::default()
        }),
        process: Mutex::new(None),
        starting: tokio::sync::Mutex::new(()),
        journal: Arc::new(tokio::sync::Mutex::new(Journal::new(dir.join("s.jsonl")))),
        handed: Mutex::new(None),
        syncing: tokio::sync::Mutex::new(()),
        wake: tokio::sync::Notify::new(),
        closed: AtomicBool::new(false),
        barrier_since: Mutex::new(None),
        tool_uses: Mutex::default(),
        reasoning: Mutex::default(),
        observed_steps: Mutex::default(),
        live: Mutex::default(),
        launched: Mutex::default(),
        installing: Mutex::default(),
        selection: Mutex::default(),
        shape: Mutex::default(),
        efforts: Mutex::default(),
        steps: Mutex::default(),
        unplaced_replies: Mutex::default(),
        image_notes: None,
        continuations_out: false,
        resume_continuations: AtomicU8::new(0),
        resume_merges: Default::default(),
    });
    host.sessions
        .lock()
        .unwrap()
        .insert(key.into(), session.clone());
    session
}

thread_local! {
    static LOOKUP_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn lookup_visit() {
    LOOKUP_VISITS.set(LOOKUP_VISITS.get() + 1);
}

#[tokio::test]
async fn hosted_session_lookups_probe_one_session_and_follow_replacement_and_detach() {
    let (dir, host) = host();
    for n in 0..40 {
        session_named(&host, dir.path(), &format!("key-{n}"), &format!("ref-{n}"));
    }
    let old = session(&host, dir.path());
    let live = session_named(&host, dir.path(), "key", "replacement");
    LOOKUP_VISITS.set(0);
    assert!(host.by_reference(&old.reference).is_none());
    assert!(host.hosted(&old.id.to_string()).is_none());
    assert!(Arc::ptr_eq(
        &host.by_reference(&live.reference).unwrap(),
        &live
    ));
    assert_eq!(
        host.hosted(&live.id.to_string()).as_deref(),
        Some("replacement")
    );
    assert_eq!(
        LOOKUP_VISITS.get(),
        2,
        "a lookup inspected unrelated hosted sessions"
    );
    assert!(host.detach("key", &old.handle()).is_none());
    host.detach("key", &live.handle()).unwrap();
    assert!(host.by_reference(&live.reference).is_none());
    assert!(host.hosted(&live.id.to_string()).is_none());
    host.shutdown().await;
    assert!(host.by_reference("ref-0").is_none());
}

fn attach_test_runner(host: &Arc<ClaudeCodeHost>) -> Arc<Runner> {
    let f = crate::runner::stand_in::fixture();
    let runner = Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            crate::claude_code::HARNESS.to_owned(),
            host.clone() as Arc<dyn Host>,
        )]),
        None,
    )
    .unwrap();
    host.attach_runner(&runner);
    runner
}

#[tokio::test]
async fn withdrawing_a_model_after_its_turn_ends_needs_no_live_process() {
    let (_dir, host) = host();
    let model = serde_json::from_value(serde_json::json!({
        "provider": "anthropic", "model": "claude-haiku-5-5"
    }))
    .unwrap();
    // Nothing to do is different from not knowing whether the turn is still active.
    assert!(host
        .take_back_run_model("ref", "ended", 1, &model)
        .await
        .is_err());
    let _runner = attach_test_runner(&host);
    host.take_back_run_model("ref", "ended", 1, &model)
        .await
        .unwrap();
    assert!(host.offers.any("ref", "ended").await);
}

pub(super) static FAILED_INDEX_READS: Mutex<std::collections::BTreeSet<uuid::Uuid>> =
    Mutex::new(std::collections::BTreeSet::new());

#[tokio::test]
async fn a_transient_index_read_failure_retries_the_idle_turn_pass() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let _runner = attach_test_runner(&host);
    {
        let mut state = session.state.lock().unwrap();
        state.turns = 1;
        state.dirty = true;
    }
    FAILED_INDEX_READS.lock().unwrap().insert(session.id);
    host.sync(&session).await;
    assert_eq!(session.state.lock().unwrap().stored_through, 0);
    assert!(
        tokio::time::timeout(Duration::ZERO, session.wake.notified())
            .await
            .is_err()
    );

    // No stdout, new rows or other wake event arrives; the next timed pass must finish.
    host.sync(&session).await;
    assert_eq!(session.state.lock().unwrap().stored_through, 1);
}

#[tokio::test]
async fn an_unreadable_journal_retries_without_waking_its_own_follower() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let _runner = attach_test_runner(&host);
    std::fs::create_dir(&session.file).unwrap();
    host.sync(&session).await;
    {
        let state = session.state.lock().unwrap();
        assert!(state.stuck);
        assert!(state.dirty, "a timed retry is needed to recover");
    }
    assert!(
        tokio::time::timeout(Duration::ZERO, session.wake.notified())
            .await
            .is_err(),
        "the failed pass immediately woke the follower"
    );
}

#[tokio::test]
async fn an_unreadable_journal_reports_a_terminal_failure_after_the_turn_ends() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let _runner = attach_test_runner(&host);
    let delivery = DeliveryId("unreadable-turn".into());
    let uuid = delivery_uuid(&delivery);
    {
        let mut state = session.state.lock().unwrap();
        state.alive = true;
        state.busy = true;
        state.register(uuid.clone(), 1);
        apply(
            &mut state,
            1,
            Event::Prompt {
                uuid: uuid.clone(),
                progress: Progress::Started,
            },
        );
    }
    std::fs::create_dir(&session.file).unwrap();
    host.sync(&session).await;
    assert!(host
        .turn_ending(
            "key",
            &session.handle(),
            std::slice::from_ref(&delivery),
            None
        )
        .await
        .is_none());

    {
        let mut state = session.state.lock().unwrap();
        apply(&mut state, 1, Event::TurnEnded(TurnEnding::Completed));
        state.prompts.get_mut(&uuid).unwrap().ended_at = Some(Instant::now() - SETTLE);
    }
    host.sync(&session).await;
    let ending = host
        .turn_ending(
            "key",
            &session.handle(),
            std::slice::from_ref(&delivery),
            None,
        )
        .await;
    assert!(matches!(ending, Some(TurnEnding::Failed(error))
        if error.reason.as_deref() == Some(UNREADABLE)));
    let pending = host
        .ended_unsent("key", &session.handle(), &delivery, "prompt")
        .await;
    assert!(matches!(pending, Some(TurnEnding::Failed(error))
        if error.reason.as_deref() == Some(UNREADABLE)));
}

#[tokio::test]
async fn journalled_tool_use_holders_are_released_from_the_gateway_cache() {
    use crate::claude_code::gateway::GatewaySessions;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let _runner = attach_test_runner(&host);
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    for (message, id) in [
        ("msg_file", "toolu_file"),
        ("msg_live", "toolu_live"),
        ("msg_file", "toolu_split"),
        ("msg_live", "toolu_split"),
    ] {
        host.tool_use("ref", message, id);
    }
    append_rows(
        &session.file,
        &[calls_row("msg_file", &["toolu_file", "toolu_split"])],
    );
    host.sync(&session).await;
    let cached = session.tool_uses.lock().unwrap().clone();
    assert!(
        !cached.contains_key("toolu_file"),
        "a journalled holder was retained"
    );
    assert_eq!(cached["toolu_split"], ["msg_live".to_owned()].into());
    assert_eq!(
        crate::claude_code::mcp::CallKeys::key(&keys, "toolu_file").await,
        Ok("msg_file/toolu_file".to_owned())
    );
    assert_eq!(
        crate::claude_code::mcp::CallKeys::key(&keys, "toolu_split").await,
        Err(crate::claude_code::mcp::Unkeyed::Ambiguous)
    );
}

#[tokio::test]
async fn a_journalled_call_keeps_its_replay_key_when_refresh_fails() {
    use super::super::mcp::CallKeys;
    use crate::claude_code::gateway::GatewaySessions;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let _runner = attach_test_runner(&host);
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    host.tool_use("ref", "msg_file", "toolu_file");
    append_rows(&session.file, &[calls_row("msg_file", &["toolu_file"])]);
    host.sync(&session).await;
    assert!(session.tool_uses.lock().unwrap().is_empty());

    // A temporarily shortened file can't stand in for the last successfully read rows.
    std::fs::write(&session.file, "").unwrap();
    assert_eq!(
        keys.key("toolu_file").await,
        Ok("msg_file/toolu_file".to_owned())
    );
    // A new dispatch still needs a readable file to know whether the tool ran already.
    assert_eq!(keys.result_stored("msg_file/toolu_file").await, Err(()));
}

#[cfg(unix)]
#[tokio::test]
async fn a_cancel_before_turn_open_is_sent_as_soon_as_the_turn_opens() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let executable = script(
        dir.path(),
        "claude",
        r#"IFS= read -r prompt
while [ ! -f open-turn ]; do sleep .02; done
echo '{"type":"system","subtype":"init"}'
IFS= read -r interrupt
printf '%s\n' "$interrupt" > interrupt.json"#,
    );
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    let generation = install(
        &session,
        started,
        server,
        registration,
        Arc::downgrade(&host),
    );
    let prompt_id = delivery_uuid(&DeliveryId("llmr:before-open".into()));
    host.write(&session, &stream::prompt_line(&prompt_id, "start", &[]))
        .await
        .unwrap();
    session
        .state
        .lock()
        .unwrap()
        .register(prompt_id, generation);
    assert!(!session.state.lock().unwrap().busy);
    host.interrupt_session(&session).await.unwrap();
    std::fs::write(dir.path().join("open-turn"), "").unwrap();
    let interrupt = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Ok(bytes) = std::fs::read(dir.path().join("interrupt.json")) {
                if let Ok(value) = serde_json::from_slice::<Value>(&bytes) {
                    break value;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    host.shutdown().await;
    assert_eq!(
        interrupt.expect("no interrupt when the pending turn opened")["request"]["subtype"],
        "interrupt"
    );
}

/// While a turn runs, the follower reads the file at its busy pace, not in a tight loop.
/// A timed pass used to mark the session, which also woke the follower, so the next pass
/// started at once: one busy session spun as fast as passes completed.
#[tokio::test]
async fn a_busy_sessions_follower_keeps_its_pace() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    session.state.lock().unwrap().busy = true;
    let follower = tokio::spawn(follow(Arc::downgrade(&host), session.clone()));
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    session.closed.store(true, Ordering::SeqCst);
    session.wake.notify_one();
    follower.await.unwrap();
    let passes = FOLLOW_PASSES.lock().unwrap()[&session.id];
    // One pass to start, then one per BUSY_POLL (200 ms): about six in a second.
    assert!(
        passes <= 10,
        "{passes} passes in one second at a 200 ms pace"
    );
}

/// A pass that began before its session was shut down or replaced, and got the pass lock
/// only afterwards, reads nothing from the file and so hands the runner nothing: the
/// session that took over reads the file itself, and a second pass storing the same rows
/// beside it would count one rewrite of the history twice.
#[tokio::test]
async fn a_pass_of_a_closed_session_reads_nothing() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    std::fs::write(
        &session.file,
        "{\"type\":\"user\",\"message\":{\"role\":\"user\",\"content\":\"hello\"}}\n",
    )
    .unwrap();
    // A runner is attached, so the pass doesn't end before it asks for the lock.
    let f = crate::runner::stand_in::fixture();
    let runner = crate::runner::Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            crate::claude_code::HARNESS.to_owned(),
            host.clone() as Arc<dyn Host>,
        )]),
        None,
    )
    .unwrap();
    host.attach_runner(&runner);
    // The pass starts while another holds the lock, and the session closes meanwhile.
    let held = session.syncing.lock().await;
    let pass = tokio::spawn({
        let (host, session) = (host.clone(), session.clone());
        async move { host.sync(&session).await }
    });
    tokio::task::yield_now().await;
    host.shutdown().await;
    assert!(session.closed.load(Ordering::SeqCst));
    drop(held);
    pass.await.unwrap();
    assert_eq!(
        session.journal.lock().await.read_through(),
        0,
        "the closed session's pass read its file"
    );
}

#[tokio::test]
async fn a_run_ends_once_every_delivery_it_handed_over_has_ended() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let prompt_id = DeliveryId("llmr:prompt".into());
    let steer_id = DeliveryId("llmr:steer".into());
    let unknown = DeliveryId("llmr:never-handed".into());
    {
        let mut state = session.state.lock().unwrap();
        state
            .prompts
            .insert(delivery_uuid(&prompt_id), prompt(Progress::Started));
        state
            .prompts
            .insert(delivery_uuid(&steer_id), prompt(Progress::Queued));
    }
    let ending = |ids: Vec<DeliveryId>| {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.turn_ending("key", &handle, &ids, None).await }
    };
    assert_eq!(ending(vec![prompt_id.clone()]).await, None);
    // Each ending below is told once the runner holds the turn's rows.
    let rows_stored = |state: &mut State| {
        let turns = state.turns;
        assert!(state.stored(turns, stop_noted(), Instant::now()));
    };
    {
        let mut state = session.state.lock().unwrap();
        apply(&mut state, 1, Event::TurnEnded(TurnEnding::Completed));
        rows_stored(&mut state);
    }
    // The steer was still queued when the first turn ended: it runs as the next turn,
    // and the run waits for it.
    assert_eq!(
        ending(vec![prompt_id.clone()]).await,
        Some(TurnEnding::Completed)
    );
    assert_eq!(
        ending(vec![prompt_id.clone(), steer_id.clone()]).await,
        None
    );
    {
        let mut state = session.state.lock().unwrap();
        let uuid = delivery_uuid(&steer_id);
        apply(
            &mut state,
            1,
            Event::Prompt {
                uuid,
                progress: Progress::Started,
            },
        );
        apply(&mut state, 1, Event::TurnEnded(TurnEnding::Interrupted));
        rows_stored(&mut state);
    }
    // The run ends as its last turn ended; a delivery the host never had says nothing.
    assert_eq!(
        ending(vec![prompt_id.clone(), steer_id.clone(), unknown.clone()]).await,
        Some(TurnEnding::Interrupted)
    );
    assert_eq!(ending(vec![unknown]).await, None);
    // Another session's handle is not this one's.
    assert_eq!(
        host.turn_ending("key", &SessionId("other".into()), &[prompt_id], None)
            .await,
        None
    );
}

/// A turn's ending is told only once the runner holds the turn's rows, so a run never
/// ends ahead of its last messages. A turn that completed waits for a pass that took in
/// its answer, which Claude Code can write after its `result`, or, when none comes, for
/// the settle window to pass; a turn its process's exit ended waits for that exit's
/// settle window; any other ending needs only one pass, unless the next turn already
/// runs, when the pass must also hold every answer. A `result` told twice ends
/// nothing twice: the prompt keeps the ending of the turn that took it.
#[tokio::test]
async fn a_turns_ending_is_told_once_its_rows_are_stored() {
    let ended = |make: fn(&mut State)| async move {
        let (dir, host) = host();
        let session = session(&host, dir.path());
        let id = DeliveryId("llmr:rows".into());
        {
            let mut state = session.state.lock().unwrap();
            state.alive = true;
            state
                .prompts
                .insert(delivery_uuid(&id), prompt(Progress::Started));
            make(&mut state);
        }
        (dir, host, session, id)
    };
    let told = |host: Arc<ClaudeCodeHost>, session: Arc<Session>, id: DeliveryId| async move {
        host.turn_ending("key", &session.handle(), &[id], None)
            .await
    };
    // `result` came before the answer's row: a pass that finds no answer stores nothing.
    let (_dir, host, session, id) = ended(|state| {
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
    })
    .await;
    assert!(!session
        .state
        .lock()
        .unwrap()
        .stored(1, idle(false), Instant::now()));
    assert_eq!(told(host.clone(), session.clone(), id.clone()).await, None);
    {
        // The same `result` again, then a pass that took in the answer.
        let mut state = session.state.lock().unwrap();
        apply(&mut state, 1, Event::TurnEnded(TurnEnding::Completed));
        assert_eq!(state.turns, 2);
        assert!(!state.stored(2, idle(false), Instant::now()));
        assert!(state.stored(2, idle(true), Instant::now()));
        assert!(!state.stored(2, idle(true), Instant::now()), "stored once");
    }
    assert_eq!(told(host, session, id).await, Some(TurnEnding::Completed));
    // An answer that never comes holds the ending no longer than the settle window.
    let (_dir, host, session, id) = ended(|state| {
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
    })
    .await;
    assert!(session
        .state
        .lock()
        .unwrap()
        .stored(1, idle(false), Instant::now() + SETTLE));
    assert_eq!(told(host, session, id).await, Some(TurnEnding::Completed));
    // An exit's rows are taken once its settle window has passed.
    let (_dir, host, session, id) = ended(|state| {
        state.exited(1);
    })
    .await;
    assert!(!session
        .state
        .lock()
        .unwrap()
        .stored(1, idle(true), Instant::now()));
    assert_eq!(told(host.clone(), session.clone(), id.clone()).await, None);
    assert!(session
        .state
        .lock()
        .unwrap()
        .stored(1, idle(true), Instant::now() + SETTLE));
    assert_eq!(told(host, session, id).await, Some(TurnEnding::HostExited));
    // A turn stopped by an interrupt needs no answer, but the row that notes the stop:
    // until it is there, words of the unfinished answer could still come after the ending.
    let (_dir, host, session, id) = ended(|state| {
        apply(state, 1, Event::TurnEnded(TurnEnding::Interrupted));
    })
    .await;
    assert!(!session
        .state
        .lock()
        .unwrap()
        .stored(1, idle(true), Instant::now()));
    assert_eq!(told(host.clone(), session.clone(), id.clone()).await, None);
    assert!(session
        .state
        .lock()
        .unwrap()
        .stored(1, stop_noted(), Instant::now()));
    assert_eq!(told(host, session, id).await, Some(TurnEnding::Interrupted));
    // A turn that ran at once after it, from a prompt Claude Code queued, leaves its
    // answer out of a pass until that turn's own request, which carries it, is the newest.
    for ending in [TurnEnding::Completed, TurnEnding::Interrupted] {
        let (_dir, host, session, id) = ended(|state| state.alive = true).await;
        {
            let mut state = session.state.lock().unwrap();
            apply(&mut state, 1, Event::TurnEnded(ending.clone()));
            apply(&mut state, 1, Event::TurnStarted);
            assert!(!state.stored(1, running(false), Instant::now()));
        }
        assert_eq!(told(host.clone(), session.clone(), id.clone()).await, None);
        assert!(session
            .state
            .lock()
            .unwrap()
            .stored(1, running(true), Instant::now()));
        assert_eq!(told(host, session, id).await, Some(ending));
    }
}

/// A pass begun with the session idle that took in the newest answer when `taken`.
fn idle(taken: bool) -> Pass {
    Pass {
        busy: false,
        stop_written: false,
        taken,
    }
}

/// A pass that also took in the row in which Claude Code notes a stop.
fn stop_noted() -> Pass {
    Pass {
        stop_written: true,
        ..idle(true)
    }
}

/// A pass begun while a turn ran that took in every answer, and the row of a stop, when
/// `taken`.
fn running(taken: bool) -> Pass {
    Pass {
        busy: true,
        stop_written: taken,
        taken,
    }
}

/// A prompt whose turn ended with no model request carrying it is answered for with that
/// turn's ending: 2.1.318 ends a turn so when it runs the line as one of its own commands.
/// Nothing is answered while the prompt's turn runs or the session is busy, for a prompt
/// a request carried (the follower lands that one), or for a prompt with no text.
#[tokio::test]
async fn a_prompt_whose_turn_ended_unsent_is_answered_with_its_ending() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let sent = DeliveryId("llmr:sent".into());
    let unsent = DeliveryId("llmr:unsent".into());
    // The capture's first prompt, written under the sent delivery's uuid, and the model
    // request that carried it.
    let capture = include_str!("../fixtures/session-2.1.318.jsonl").replace(
        "4e715c07-a686-4be5-9a7e-570ed31c75ff",
        &delivery_uuid(&sent),
    );
    std::fs::write(dir.path().join("s.jsonl"), capture).unwrap();
    let sent_text = "[[script:tt-echo]] call echo please";
    let ended_unsent = |delivery: DeliveryId, text: &'static str| {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.ended_unsent("key", &handle, &delivery, text).await }
    };
    {
        let mut state = session.state.lock().unwrap();
        state.alive = true;
        state.register(delivery_uuid(&sent), 1);
        state.register(delivery_uuid(&unsent), 1);
    }
    for id in [&sent, &unsent] {
        apply(
            &mut session.state.lock().unwrap(),
            1,
            Event::Prompt {
                uuid: delivery_uuid(id),
                progress: Progress::Started,
            },
        );
    }
    session.state.lock().unwrap().busy = true;
    assert_eq!(
        ended_unsent(unsent.clone(), "/clear").await,
        None,
        "running"
    );
    apply(
        &mut session.state.lock().unwrap(),
        1,
        Event::TurnEnded(TurnEnding::Completed),
    );
    assert_eq!(
        ended_unsent(unsent.clone(), "/clear").await,
        Some(TurnEnding::Completed)
    );
    assert_eq!(ended_unsent(sent.clone(), sent_text).await, None, "carried");
    assert_eq!(ended_unsent(unsent.clone(), "").await, None, "no text");
    session.state.lock().unwrap().busy = true;
    assert_eq!(ended_unsent(unsent.clone(), "/clear").await, None, "busy");
    assert_eq!(
        host.ended_unsent("key", &SessionId("other".into()), &unsent, "/clear")
            .await,
        None
    );
}

#[tokio::test]
async fn an_unregistered_session_asks_for_a_relaunch_and_a_process_needs_its_wiring() {
    let (dir, host) = host();
    assert!(matches!(
        host.state("key", &SessionId("x".into())).await,
        Err(ReadError::NotAdmitted)
    ));
    let session = session(&host, dir.path());
    assert_eq!(
        host.state("key", &session.handle()).await.unwrap().0,
        HostState::Idle
    );
    // Without the gateway no process starts, so nothing is accepted or handed over.
    let Err(StartError::Failed(error)) = host.ensure_running(&session).await else {
        panic!("a process started without the gateway");
    };
    assert!(error.contains("gateway"), "{error}");
    host.set_gateway("http://127.0.0.1:9");
    let Err(StartError::Failed(error)) = host.ensure_running(&session).await else {
        panic!("a process started without the MCP server");
    };
    assert!(error.contains("MCP"), "{error}");
}

/// The gateway takes a session's requests only while a launch of it runs, and only with
/// that launch's secret.
#[tokio::test]
async fn the_gateway_knows_a_session_by_its_running_launch() {
    use crate::claude_code::gateway::GatewaySessions;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let id = session.id.to_string();
    assert!(GatewaySessions::session(host.as_ref(), &id).is_none());
    let secret = crate::claude_code::gateway::LaunchSecret::generate();
    *session.launch_secret.lock().unwrap() = Some(secret.clone());
    let hosted = GatewaySessions::session(host.as_ref(), &id).unwrap();
    assert_eq!(hosted.session_ref, "ref");
    assert_eq!(hosted.launch_secret.expose(), secret.expose());
    assert!(GatewaySessions::session(host.as_ref(), "another-session").is_none());
    // No runner, no routing: the gateway is answered that no account was chosen.
    assert_eq!(
        host.route_account("ref", json!({"op": "account_for"}))
            .await,
        Value::Null
    );
}

#[tokio::test]
async fn the_gateway_reads_either_resume_flag_without_waiting_on_the_journal() {
    use crate::claude_code::gateway::GatewaySessions;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let id = session.id.to_string();
    *session.launch_secret.lock().unwrap() =
        Some(crate::claude_code::gateway::LaunchSecret::generate());
    let _journal = session.journal.lock().await;
    let enabled = || {
        GatewaySessions::session(host.as_ref(), &id)
            .unwrap()
            .resume_continuations_out
    };
    assert!(!enabled());
    session
        .resume_continuations
        .fetch_or(RESUME_CONTINUATION_PROCESS, Ordering::Release);
    assert!(enabled());
    session
        .resume_continuations
        .fetch_or(RESUME_CONTINUATION_HISTORY, Ordering::Release);
    session
        .resume_continuations
        .fetch_and(!RESUME_CONTINUATION_PROCESS, Ordering::Release);
    assert!(enabled());
}

fn repo_plugin() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../claude-code-plugin/thalamus")
}

fn host_with(dir: &std::path::Path, plugin: Option<std::path::PathBuf>) -> Arc<ClaudeCodeHost> {
    let (_store, ledger) = crate::tests::open(&dir.join("store.db"));
    ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable: "/nonexistent/claude".into(),
            version: process::PINNED_VERSION.into(),
            plugin,
            fork_tools: false,
        },
        dir,
    )
}

/// A launch of a session in `dir`'s project folder, naming `native` as its id when given.
fn launch(dir: &std::path::Path, native: Option<&str>) -> Launch {
    let project = dir.join("project");
    std::fs::create_dir_all(&project).unwrap();
    Launch {
        session_ref: "ref".into(),
        project_root: project.to_string_lossy().into_owned(),
        model: Some(crate::management::OpenModel {
            id: "claude-haiku-5-5".into(),
            provider: "anthropic".into(),
        }),
        variant: None,
        bootstrap: Default::default(),
        selections: Default::default(),
        scope: None,
        native_id: native.map(|native| NativeSessionId(native.into())),
        open_id: uuid::Uuid::new_v4(),
        no_tools: false,
        submit: None,
        agent: None,
        host_text_rules: None,
        private_host_paths: None,
        open_surface: None,
        server: None,
        owner_session: None,
        owner_principal: None,
    }
}

/// Without the module's mod, Claude Code's own context would reach the model: while no
/// plugin is set, or the one set holds no `hooks/hooks.json`, every session is refused,
/// naming the problem. The plugin staged with this repository is taken.
#[tokio::test]
async fn without_a_plugin_claude_code_can_load_no_session_is_taken() {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    // A session the host ran before: launching it asks nothing of the executable.
    std::fs::create_dir_all(dir.path().join("claude-code/sessions").join(&id)).unwrap();
    let unset = host_with(dir.path(), None)
        .launch("key", &launch(dir.path(), Some(&id)), None)
        .await
        .expect_err("no plugin is set");
    assert_eq!(unset["error"], "host_configuration_invalid", "{unset}");
    assert!(
        unset["message"]
            .as_str()
            .unwrap()
            .contains("claude_code.plugin isn't set"),
        "{unset}"
    );
    let empty = dir.path().join("empty-plugin");
    std::fs::create_dir_all(&empty).unwrap();
    let hookless = host_with(dir.path(), Some(empty))
        .launch("key", &launch(dir.path(), Some(&id)), None)
        .await
        .expect_err("the plugin holds no hooks");
    assert_eq!(
        hookless["error"], "host_configuration_invalid",
        "{hookless}"
    );
    assert!(
        hookless["message"]
            .as_str()
            .unwrap()
            .contains("hooks/hooks.json"),
        "{hookless}"
    );
    host_with(dir.path(), Some(repo_plugin()))
        .launch("key", &launch(dir.path(), Some(&id)), None)
        .await
        .expect("the staged plugin loads");
}

/// A head started with `harness.host_start` names its own session id. Claude Code names
/// sessions by UUID: one that is a UUID is kept, any other names the UUID derived from
/// it, the same on every start. Registering the session starts no process, so the head
/// is idle until its first send.
#[tokio::test]
async fn a_started_head_keeps_its_id_and_starts_no_process() {
    let dir = tempfile::tempdir().unwrap();
    let host = host_with(dir.path(), Some(repo_plugin()));
    let derived = session_uuid("cctest-head-1");
    assert_eq!(derived, session_uuid("cctest-head-1"));
    assert_ne!(derived, session_uuid("cctest-head-2"));
    let chosen = uuid::Uuid::new_v4();
    assert_eq!(session_uuid(&chosen.to_string()), chosen);
    for id in [derived, chosen] {
        std::fs::create_dir_all(dir.path().join("claude-code/sessions").join(id.to_string()))
            .unwrap();
    }
    let launched = host
        .launch("key", &launch(dir.path(), Some("cctest-head-1")), None)
        .await
        .unwrap();
    assert_eq!(launched.session.native_id.0, derived.to_string());
    let session = host.session("key").unwrap();
    assert!(session.running().is_none(), "no process runs");
    assert_eq!(
        host.state("key", &launched.session.id).await.unwrap().0,
        HostState::Idle
    );
    // A relaunch names the id the first launch answered.
    let relaunched = host
        .launch("key", &launch(dir.path(), Some(&derived.to_string())), None)
        .await
        .unwrap();
    assert_eq!(relaunched.session.id, launched.session.id);
    let other = host
        .launch(
            "other",
            &launch(dir.path(), Some(&chosen.to_string())),
            None,
        )
        .await
        .unwrap();
    assert_eq!(other.session.native_id.0, chosen.to_string());
}

#[tokio::test]
async fn retrying_recovery_preserves_the_first_handoffs_launch_registration() {
    use crate::claude_code::gateway::GatewaySessions;
    let dir = tempfile::tempdir().unwrap();
    let host = host_with(dir.path(), Some(repo_plugin()));
    let id = uuid::Uuid::new_v4().to_string();
    std::fs::create_dir_all(dir.path().join("claude-code/sessions").join(&id)).unwrap();
    let recovered = host
        .launch("key", &launch(dir.path(), Some(&id)), None)
        .await
        .unwrap();
    let original = host.session("key").unwrap();
    // The first delivery registers a secret before writing to stdin. A recovery retry
    // can find the delivery in flight, before the gateway has seen the first request.
    let secret = crate::claude_code::gateway::LaunchSecret::generate();
    *original.launch_secret.lock().unwrap() = Some(secret.clone());

    let relaunched = host
        .launch("key", &launch(dir.path(), Some(&id)), None)
        .await
        .unwrap();
    assert_eq!(relaunched.session.id, recovered.session.id);
    let registered = GatewaySessions::session(host.as_ref(), &id)
        .expect("the first handoff's launch must still be registered");
    assert_eq!(registered.launch_secret.expose(), secret.expose());
    assert!(Arc::ptr_eq(&original, &host.session("key").unwrap()));
}

/// A write blocked on a process that stopped reading its input never holds up the stop
/// of that process: the stop signals it at once, and the write then fails.
#[tokio::test]
#[cfg(unix)]
async fn a_write_blocked_on_a_process_that_stopped_reading_never_holds_up_its_stop() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let executable = script(dir.path(), "claude", "exec sleep 600");
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    install(&session, started, server, registration, Weak::new());
    // More than a pipe holds: the write waits for a reader that never comes.
    let line = "x".repeat(4 << 20);
    let writer = {
        let host = host.clone();
        let session = session.clone();
        tokio::spawn(async move { host.write(&session, &line).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!writer.is_finished(), "the write is blocked");
    let stopped = tokio::time::timeout(
        Duration::from_secs(10),
        ClaudeCodeHost::stop_process(&session),
    )
    .await;
    assert!(stopped.is_ok(), "the stop waited behind the blocked write");
    let written = tokio::time::timeout(Duration::from_secs(10), writer)
        .await
        .expect("the write ends with the process")
        .unwrap();
    assert!(written.is_err(), "{written:?}");
}

/// A plan with no tools, for a launch whose tools a test never calls.
#[cfg(unix)]
struct NoTools;

#[cfg(unix)]
#[tokio::test]
async fn shutdown_closes_all_claude_inputs_before_waiting_for_exit() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let server = crate::claude_code::mcp::Server::new();
    let mut children = Vec::new();
    for key in ["first", "second", "third"] {
        let root = dir.path().join(key);
        std::fs::create_dir_all(&root).unwrap();
        let session = session(&host, &root);
        std::fs::create_dir_all(&session.folder).unwrap();
        host.sessions
            .lock()
            .unwrap()
            .insert(key.into(), session.clone());
        let executable = script(&session.folder, "waiting", "exec sleep 600");
        let started = start_script(&script_spec(&session.folder, executable)).await;
        let registration = registered(&session, &server);
        install(&session, started, server.clone(), registration, Weak::new());
        children.push((session.clone(), session.running().unwrap()));
    }
    let stop = host.shutdown();
    tokio::pin!(stop);
    assert!(futures_util::poll!(stop.as_mut()).is_pending());
    let states = children
        .iter()
        .map(|(session, live)| {
            (
                session.closed.load(Ordering::SeqCst),
                live.stdin.try_lock().unwrap().is_none(),
            )
        })
        .collect::<Vec<_>>();
    // Wait for every child to stop even on a regression so no fake child outlives the test.
    stop.await;
    assert_eq!(
        states,
        [(true, true); 3],
        "every child must see EOF before shutdown waits for any one child"
    );
}

#[async_trait::async_trait]
#[cfg(unix)]
impl crate::claude_code::mcp::PlanTools for NoTools {
    async fn list(&self) -> Result<Vec<Value>, &'static str> {
        Ok(Vec::new())
    }
    async fn step(
        &self,
        _step: crate::claude_code::mcp::CallStep,
        _call: &Value,
    ) -> Result<Value, &'static str> {
        Err("the plan has no tools")
    }
}

/// What a launch of `session` registers on `server` before its process starts, as
/// [`ClaudeCodeHost::ensure_running`] registers it.
#[cfg(unix)]
fn registered(session: &Session, server: &crate::claude_code::mcp::Server) -> Registration {
    register_launch(session, server, Arc::new(NoTools))
}

#[cfg(unix)]
impl ClaudeCodeHost {
    /// Supply the launch services without starting a process, for prerequisite tests.
    pub(crate) fn wire_start_checks(&self, runner: &Arc<Runner>) {
        self.set_gateway("http://127.0.0.1:9");
        self.set_tools(Tools {
            server: crate::claude_code::mcp::Server::new(),
            url: "http://127.0.0.1:9".into(),
            lane: crate::claude_code::mcp::ModuleLane::new(runner.clone(), self.ledger.clone()),
        });
    }

    /// Install a stand-in child that records each stdin line it receives. The record
    /// survives child and module replacement, so tests can count actual hand-overs.
    pub(crate) async fn counting_process(&self, key: &str, record: &std::path::Path) {
        use crate::claude_code::process::tests::{script, script_spec, start_script};
        let session = self.session(key).expect("the session is hosted");
        Self::stop_process(&session).await;
        let executable = script(
            &session.folder,
            "counter",
            &format!(
                "while IFS= read -r line; do printf '%s\\n' \"$line\" >> {}; done\nexec sleep 600",
                record.display()
            ),
        );
        let started = start_script(&script_spec(&session.folder, executable)).await;
        let server = crate::claude_code::mcp::Server::new();
        let registration = registered(&session, &server);
        install(&session, started, server, registration, Weak::new());
    }

    /// Remove the parent end of stdin without writing any prompt bytes.
    pub(crate) async fn close_stdin(&self, key: &str) {
        let session = self.session(key).expect("the session is hosted");
        let live = session.running().expect("a process runs");
        live.stdin.lock().await.take();
    }

    pub(crate) async fn stop_input_process(&self, key: &str) {
        let session = self.session(key).expect("the session is hosted");
        Self::stop_process(&session).await;
    }

    /// Install a child that stays up until stopped, exercising the real exit handler.
    pub(crate) async fn stdin_waiting_process(&self, key: &str) {
        self.stdin_script(key, "while IFS= read -r line; do :; done")
            .await;
    }

    pub(crate) async fn buffered_result_process(
        &self,
        key: &str,
    ) -> (
        tokio::sync::watch::Receiver<bool>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let session = self.session(key).expect("the session is hosted");
        let (resume, paused) = tokio::sync::oneshot::channel();
        super::lifecycle::PAUSED_STDOUT
            .lock()
            .unwrap()
            .insert(session.id, paused);
        self.stdin_script(
            key,
            r#"while IFS= read -r line; do :; done
printf '%s\n' '{"type":"result","subtype":"success","is_error":false}'"#,
        )
        .await;
        (session.running().unwrap().exited.clone(), resume)
    }

    /// Record the gateway observation for a request the test wrote into the journal.
    pub(crate) fn played_gateway_request(&self, key: &str) {
        self.session(key)
            .expect("the session is hosted")
            .mark(|state| state.gateway_seen = true);
    }

    async fn stdin_script(&self, key: &str, body: &str) {
        use crate::claude_code::process::tests::{script, script_spec, start_script};
        let session = self.session(key).expect("the session is hosted");
        let executable = script(&session.folder, "wait-for-stdin-close", body);
        let started = start_script(&script_spec(&session.folder, executable)).await;
        let server = crate::claude_code::mcp::Server::new();
        let registration = registered(&session, &server);
        install(&session, started, server, registration, self.me.clone());
    }

    pub(crate) async fn broken_pipe_process(&self, key: &str) {
        use crate::claude_code::process::tests::{script, script_spec, start_script};
        let session = self.session(key).expect("the session is hosted");
        let closed = session.folder.join("reader-closed");
        let executable = script(
            &session.folder,
            "closed-reader",
            &format!(
                "exec 0<&-\nprintf closed > {}\nexec sleep 600",
                closed.display()
            ),
        );
        let started = start_script(&script_spec(&session.folder, executable)).await;
        let server = crate::claude_code::mcp::Server::new();
        let registration = registered(&session, &server);
        install(&session, started, server, registration, Weak::new());
        tokio::time::timeout(Duration::from_secs(5), async {
            while !closed.exists() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the stand-in closed its read end");
    }
}

/// A session's process started again (a relaunch on new tools, or after its process
/// exited) registers its launch secret and MCP token before it starts, while the start
/// count still names the process before it. That process's exit, however late it is torn
/// down, withdraws only what its own launch registered: the gateway keeps taking the new
/// process's requests, and the MCP server its token. Here the old process's teardown is
/// held after its exit was published (what a relaunch waits for) and let go between the
/// new launch's registration and its start.
#[tokio::test]
#[cfg(unix)]
async fn an_exited_process_withdraws_only_its_own_launchs_registration() {
    use crate::claude_code::gateway::GatewaySessions;
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let id = session.id.to_string();
    let server = crate::claude_code::mcp::Server::new();
    let hold = Arc::new(tokio::sync::Semaphore::new(0));
    HELD_TEARDOWNS
        .lock()
        .unwrap()
        .insert(session.id, hold.clone());
    let executable = script(dir.path(), "claude", "cat >/dev/null");
    let old = registered(&session, &server);
    let old_token = old.token.clone();
    let started = start_script(&script_spec(dir.path(), executable.clone())).await;
    let old_generation = install(&session, started, server.clone(), old, Weak::new());

    // The relaunch stops the old process: the stop returns once the exit is published,
    // with the old process's teardown still to come.
    tokio::time::timeout(
        Duration::from_secs(10),
        ClaudeCodeHost::stop_process(&session),
    )
    .await
    .expect("the old process stopped");
    let new = registered(&session, &server);
    let new_secret = new.secret.clone();
    let new_token = new.token.clone();
    assert_eq!(
        session.state.lock().unwrap().generation,
        old_generation,
        "the start count still names the old process"
    );

    // The old process's teardown runs now, before the new process starts.
    hold.add_permits(1);
    let deadline = Instant::now() + Duration::from_secs(10);
    while session.state.lock().unwrap().alive {
        assert!(
            Instant::now() < deadline,
            "the old process's exit was never torn down"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let new_generation = install(&session, started, server.clone(), new, Weak::new());
    assert_eq!(new_generation, old_generation + 1);
    HELD_TEARDOWNS.lock().unwrap().remove(&session.id);

    let hosted = GatewaySessions::session(host.as_ref(), &id)
        .expect("the gateway takes the new process's requests: the session is hosted");
    assert!(
        hosted.launch_secret.is(&new_secret),
        "the gateway takes the new launch's secret"
    );
    assert!(
        server.admits(&new_token),
        "the new process's MCP token is served"
    );
    assert!(
        !server.admits(&old_token),
        "the old process's MCP token is refused"
    );
    ClaudeCodeHost::stop_process(&session).await;
}

/// A prompt the process never took (one queued behind the running turn, or one written
/// as it exited) ends when the process exits, as the turn it ran does: its run ends then,
/// not at the runner's idle backstop minutes later.
#[tokio::test]
#[cfg(unix)]
async fn a_prompt_the_process_never_took_ends_when_it_exits() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let executable = script(dir.path(), "claude", "read line\nexit 1");
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    let generation = install(&session, started, server, registration, Weak::new());
    let running = DeliveryId("llmr:running".into());
    let waiting = DeliveryId("llmr:waiting".into());
    session.mark(|state| {
        state.register(delivery_uuid(&running), generation);
        state.register(delivery_uuid(&waiting), generation);
        apply(
            state,
            generation,
            Event::Prompt {
                uuid: delivery_uuid(&running),
                progress: Progress::Started,
            },
        );
    });
    // The process reads one line, then exits.
    host.write(&session, "{}").await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while session.state.lock().unwrap().alive {
        assert!(Instant::now() < deadline, "the process never exited");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let ending = |ids: Vec<DeliveryId>| {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.turn_ending("key", &handle, &ids, None).await }
    };
    // The exit's ending is told once the host has stored the rows the process wrote,
    // after the exit's settle window.
    assert_eq!(ending(vec![running.clone()]).await, None);
    {
        let mut state = session.state.lock().unwrap();
        let turns = state.turns;
        assert!(state.stored(turns, idle(true), Instant::now() + SETTLE));
    }
    assert_eq!(
        ending(vec![running.clone(), waiting.clone()]).await,
        Some(TurnEnding::HostExited)
    );
    assert_eq!(ending(vec![waiting]).await, Some(TurnEnding::HostExited));
    // A prompt handed to the process after it exited ends at once.
    let late = DeliveryId("llmr:late".into());
    session.mark(|state| state.register(delivery_uuid(&late), generation));
    assert_eq!(ending(vec![late]).await, Some(TurnEnding::HostExited));
}

/// The ledger records a delivery as handed over before anything of its prompt is written
/// to Claude Code's input: held just before the write, the receipt already reads
/// `handed_to_host` while the process has read nothing; and a delivery refused before it
/// is recorded (for a session the host doesn't hold) leaves no receipt. The runner relies
/// on this order: a hand-over refused with no receipt provably left nothing outside the
/// module, so it may hand the prompt over again.
#[tokio::test]
#[cfg(unix)]
async fn the_ledger_records_a_delivery_before_its_prompt_is_written_to_claude_code() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let refused = host
        .deliver(
            "another-key",
            starting_delivery(&session.handle(), "llmr:refused"),
        )
        .await;
    assert!(refused.is_err(), "{refused:?}");
    let record = |id: &str| {
        host.ledger
            .lock()
            .unwrap()
            .record(&DeliveryId(id.into()))
            .unwrap()
    };
    assert!(record("llmr:refused").is_none());
    // A process that copies what it reads to a file.
    let read = dir.path().join("read");
    let executable = script(
        dir.path(),
        "claude",
        &format!("exec cat >{}", read.display()),
    );
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    install(&session, started, server, registration, Weak::new());
    let pause = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    DELIVER_PAUSES
        .lock()
        .unwrap()
        .insert(session.reference.clone(), pause.clone());
    let delivering = {
        let host = host.clone();
        let handle = session.handle();
        tokio::spawn(async move {
            host.deliver("key", starting_delivery(&handle, "llmr:written"))
                .await
        })
    };
    let _ = tokio::time::timeout(Duration::from_secs(10), pause.reached.acquire())
        .await
        .expect("the delivery reached its write");
    assert_eq!(
        record("llmr:written")
            .expect("recorded before the write")
            .state,
        ReceiptState::HandedToHost
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(std::fs::read_to_string(&read).unwrap_or_default(), "");
    pause.go.add_permits(1);
    let handed = tokio::time::timeout(Duration::from_secs(10), delivering)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    let deadline = Instant::now() + Duration::from_secs(10);
    while std::fs::read_to_string(&read)
        .unwrap_or_default()
        .is_empty()
    {
        assert!(Instant::now() < deadline, "the prompt was never written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    ClaudeCodeHost::stop_process(&session).await;
}

/// A prompt is remembered while the runner may still ask how it ended, and forgotten
/// once it ended longer ago than that; one still running is kept however old.
#[test]
fn prompts_that_ended_long_ago_are_forgotten() {
    let mut state = State {
        generation: 1,
        alive: true,
        ..State::default()
    };
    for uuid in ["ended", "running"] {
        state.register(uuid.into(), 1);
    }
    state
        .prompts
        .get_mut("ended")
        .unwrap()
        .end(1, TurnEnding::Completed);
    let soon = Instant::now() + ENDED_PROMPT_KEPT / 2;
    state.forget_ended(soon);
    assert_eq!(state.prompts.len(), 2);
    let later = Instant::now() + ENDED_PROMPT_KEPT + Duration::from_secs(1);
    state.forget_ended(later);
    let kept: Vec<&String> = state.prompts.keys().collect();
    assert_eq!(kept, ["running"]);
}

/// An answer's step facts are its response's, in the runner contract's fields: Anthropic's
/// uncached input, cache reads and writes, and output with its thinking, from Anthropic.
/// A response that reported no count at all (Claude Code records the text of an API error
/// it met as a response of its own, every count zero) leaves its counts unknown. Its
/// reasoning count is the one the gateway saw the response report. For a response the
/// gateway no longer remembers, it is the one Claude Code recorded, unless that is the 0
/// it also writes when none was reported.
#[test]
fn an_answers_step_facts_are_its_responses_counts() {
    let response = super::super::journal::Response {
        facts: Default::default(),
        model: "claude-haiku-5-5".into(),
        usage: json!({"input_tokens": 12, "cache_read_input_tokens": 300,
            "cache_creation_input_tokens": 0, "output_tokens": 9,
            "output_tokens_details": {"thinking_tokens": 4}}),
    };
    let seen = |reported: &[(&str, Option<u64>)]| {
        Mutex::new(
            reported
                .iter()
                .map(|(mid, count)| ((*mid).to_owned(), *count))
                .collect(),
        )
    };
    assert_eq!(
        step_facts(
            "m",
            &response,
            &seen(&[("other", Some(1)), ("m", Some(4))]),
            &Mutex::default()
        ),
        crate::bridge::shim_v4::StepFacts {
            mid: "m".into(),
            provider: "anthropic".into(),
            model: "claude-haiku-5-5".into(),
            input_tokens: Some(12),
            cached_input_tokens: Some(300),
            cache_write_tokens: Some(0),
            output_tokens: Some(9),
            reasoning_tokens: Some(4),
            ..Default::default()
        }
    );
    let mut unreported = response.clone();
    unreported.usage["output_tokens_details"]["thinking_tokens"] = json!(0);
    for (response, gateway, expected) in [
        (&response, seen(&[("m", None)]), None),
        (&response, seen(&[("other", Some(1))]), Some(4)),
        (&unreported, seen(&[("other", Some(1))]), None),
        (&unreported, seen(&[("m", Some(0))]), Some(0)),
    ] {
        assert_eq!(
            step_facts("m", response, &gateway, &Mutex::default()).reasoning_tokens,
            expected
        );
    }
    let made_up = super::super::journal::Response {
        facts: Default::default(),
        model: "<synthetic>".into(),
        usage: json!({"input_tokens": 0, "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0, "output_tokens": 0}),
    };
    let facts = step_facts("m", &made_up, &seen(&[("m", Some(3))]), &Mutex::default());
    assert_eq!(
        (
            facts.input_tokens,
            facts.cached_input_tokens,
            facts.cache_write_tokens,
            facts.output_tokens,
            facts.reasoning_tokens
        ),
        (None, None, None, None, None)
    );
}

#[test]
fn gateway_timing_joins_answers_by_id_and_api_errors_without_inventing_usage() {
    use crate::bridge::shim_v4::{RowKind, StepEnding, StepTiming};
    let timing = StepTiming {
        started_at_ms: 10,
        finished_at_ms: 20,
        ending: StepEnding::Failed,
    };
    let observed = Mutex::new(std::collections::VecDeque::from([ObservedStep {
        message: None,
        model: "claude-haiku-5-5".into(),
        timing: timing.clone(),
        stopped_usage: None,
    }]));
    let error = super::super::journal::Response {
        model: "<synthetic>".into(),
        usage: json!({"input_tokens": 0, "output_tokens": 0}),
        facts: crate::bridge::shim_v4::StepFacts {
            row_kind: Some(RowKind::ApiError),
            ..Default::default()
        },
    };
    let facts = step_facts("error-row", &error, &Mutex::default(), &observed);
    assert_eq!(facts.model, "claude-haiku-5-5");
    assert_eq!(facts.step_timing, Some(timing.clone()));
    assert_eq!((facts.input_tokens, facts.output_tokens), (None, None));
    assert_eq!(facts.row_kind, Some(RowKind::ApiError));
    // Re-reading the same row finds its timing, but a different API-error row cannot
    // borrow that request after it has been assigned.
    assert_eq!(
        step_facts("error-row", &error, &Mutex::default(), &observed),
        facts
    );
    assert_eq!(
        step_facts("other-error", &error, &Mutex::default(), &observed).step_timing,
        None
    );
    let answer = super::super::journal::Response {
        model: "claude-haiku-5-5".into(),
        usage: json!({"input_tokens": 0, "output_tokens": 7}),
        facts: Default::default(),
    };
    let observed = Mutex::new(std::collections::VecDeque::from([ObservedStep {
        message: Some("answer".into()),
        model: "claude-haiku-5-5".into(),
        timing: StepTiming {
            ending: StepEnding::Completed,
            ..timing
        },
        stopped_usage: None,
    }]));
    let facts = step_facts("answer", &answer, &Mutex::default(), &observed);
    assert_eq!(facts.input_tokens, Some(0));
    assert_eq!(
        facts.step_timing.as_ref().unwrap().ending,
        StepEnding::Completed
    );
    assert_eq!(
        step_facts("unseen", &answer, &Mutex::default(), &observed).step_timing,
        None
    );
    let mut journalled = answer.clone();
    journalled.facts.step_timing = Some(StepTiming {
        started_at_ms: 1,
        finished_at_ms: 9,
        ending: StepEnding::Completed,
    });
    assert_eq!(
        step_facts("answer", &journalled, &Mutex::default(), &observed).step_timing,
        journalled.facts.step_timing,
        "the journal survives a restart; gateway timing is only a fallback"
    );
}

/// A session hosted under `root` (a module root) as Claude Code session `id`, its private
/// folder prepared as a launch prepares it.
fn hosted_session(host: &ClaudeCodeHost, root: &std::path::Path, id: uuid::Uuid) -> Arc<Session> {
    let folder = root.join("claude-code/sessions").join(id.to_string());
    process::prepare_folder(&folder).unwrap();
    let file = folder.join("session.jsonl");
    let session = Arc::new(Session {
        reference: "runner/worker".into(),
        id,
        project: root.to_path_buf(),
        model: "claude-haiku-5-5".into(),
        folder,
        file: file.clone(),
        launch_secret: Mutex::new(None),
        state: Mutex::new(State::default()),
        process: Mutex::new(None),
        starting: tokio::sync::Mutex::new(()),
        journal: Arc::new(tokio::sync::Mutex::new(Journal::new(&file))),
        handed: Mutex::new(None),
        syncing: tokio::sync::Mutex::new(()),
        wake: tokio::sync::Notify::new(),
        closed: AtomicBool::new(false),
        barrier_since: Mutex::new(None),
        tool_uses: Mutex::default(),
        reasoning: Mutex::default(),
        observed_steps: Mutex::default(),
        live: Mutex::default(),
        launched: Mutex::default(),
        installing: Mutex::default(),
        selection: Mutex::default(),
        shape: Mutex::default(),
        efforts: Mutex::default(),
        steps: Mutex::default(),
        unplaced_replies: Mutex::default(),
        image_notes: None,
        continuations_out: false,
        resume_continuations: AtomicU8::new(0),
        resume_merges: Default::default(),
    });
    host.sessions
        .lock()
        .unwrap()
        .insert("key".into(), session.clone());
    session
}

/// A module root inside a scratch data home, so Astrocyte's acknowledgement file (beside
/// the module root) stays inside the scratch folder too.
fn data_home() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("thalamus-harness");
    std::fs::create_dir_all(&root).unwrap();
    (dir, root)
}

/// What the roots file says of Claude Code session `id`, as Astrocyte reads it.
fn declared(root: &std::path::Path, id: uuid::Uuid) -> Option<Value> {
    let file: Value =
        serde_json::from_slice(&std::fs::read(root.join("claude-code/roots.json")).ok()?).ok()?;
    file["roots"]
        .as_array()?
        .iter()
        .find(|entry| entry["session"] == id.to_string())
        .cloned()
}

/// A session's roots entry is on disk before its process starts: the stand-in start reads
/// the roots file at the moment it is asked to start the process, and what it reads lists
/// the session, with its exact config folder, active and owned as declared. A session
/// that can't be declared never starts.
#[test]
fn the_entry_is_on_disk_before_the_process_starts() {
    let (_dir, root) = data_home();
    let host = host_with(&root, Some(repo_plugin()));
    host.billing.set_owner_session(false);
    let id = uuid::Uuid::new_v4();
    let session = hosted_session(&host, &root, id);
    let roots_file = root.join("claude-code/roots.json");
    let at_start = host
        .declare_then_start(&session, "prefrontal-core", "runner-session", || {
            Ok(std::fs::read(&roots_file).ok())
        })
        .unwrap()
        .expect("the roots file existed when the process started");
    let file: Value = serde_json::from_slice(&at_start).unwrap();
    let config = root
        .canonicalize()
        .unwrap()
        .join("claude-code/sessions")
        .join(id.to_string())
        .join("config");
    assert_eq!(
        file,
        json!({"version": 1, "roots": [{
            "session": id.to_string(),
            "session_ref": "runner/worker",
            "path": config,
            "owner_principal": "prefrontal-core",
            "state": "active",
            "done_at_ms": null,
        }]})
    );
    // Without its config folder the session can't be declared, so nothing starts.
    let undeclarable = hosted_session(&host, &root, uuid::Uuid::new_v4());
    std::fs::remove_dir_all(undeclarable.folder.join("config")).unwrap();
    let mut started = false;
    let refused =
        host.declare_then_start(&undeclarable, "prefrontal-core", "runner-session", || {
            started = true;
            Ok(())
        });
    assert!(refused.is_err(), "{refused:?}");
    assert!(
        !started,
        "a process started for a session Astrocyte doesn't know"
    );
}

/// A head `harness.host_start` starts idle has no process until its first send, so it is
/// declared when the runner records it: launching declares nothing yet, the record does,
/// and no process starts. An owner that isn't attested is refused.
#[tokio::test]
async fn an_idle_head_is_declared_when_the_runner_records_it() {
    let (_dir, root) = data_home();
    let host = host_with(&root, Some(repo_plugin()));
    host.billing.set_owner_session(false);
    let id = session_uuid("cctest-head-billing");
    // A session the host ran before: launching it asks nothing of the executable.
    std::fs::create_dir_all(root.join("claude-code/sessions").join(id.to_string())).unwrap();
    let launched = host
        .launch("key", &launch(&root, Some("cctest-head-billing")), None)
        .await
        .unwrap();
    assert_eq!(declared(&root, id), None);
    let owner = subc_protocol::Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    host.session_recorded(
        "key",
        "ref",
        "runner-session",
        &launched.session.id,
        &owner,
        true,
    )
    .unwrap();
    let config = root
        .canonicalize()
        .unwrap()
        .join("claude-code/sessions")
        .join(id.to_string())
        .join("config");
    assert_eq!(
        declared(&root, id),
        Some(
            json!({"session": id.to_string(), "session_ref": "ref", "path": config,
            "owner_principal": "prefrontal-core", "state": "active", "done_at_ms": null})
        )
    );
    assert!(
        host.session("key").unwrap().running().is_none(),
        "no process runs"
    );
    assert!(host
        .session_recorded(
            "key",
            "ref",
            "runner-session",
            &launched.session.id,
            &subc_protocol::Principal::Unverified,
            true
        )
        .is_err());
}

/// Retention deletes a session through [`Host::delete`] after stopping it. The session
/// becomes done at once; its folder is kept until Astrocyte acknowledged it and an hour
/// passed since: not before the hour, never without the acknowledgement (the module's
/// health names it a day on), and then the folder and the entry go. A folder never
/// declared, whose owner nothing records, is kept.
#[tokio::test]
async fn deleting_a_session_waits_for_astrocytes_acknowledgement_and_an_hour() {
    use crate::claude_code::billing::{DELETE_AFTER_MS, OVERDUE_MS};
    let (dir, root) = data_home();
    let host = host_with(&root, Some(repo_plugin()));
    let health = Arc::new(crate::health::Health::default());
    health.storage(None);
    health.connected(true);
    host.set_health(health.clone());
    let launch = launch(&root, None);
    let id = launch.open_id;
    std::fs::create_dir_all(root.join("claude-code/sessions").join(id.to_string())).unwrap();
    let launched = host.launch("key", &launch, None).await.unwrap();
    let owner = subc_protocol::Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    host.session_recorded(
        "key",
        "ref",
        "runner-session",
        &launched.session.id,
        &owner,
        false,
    )
    .unwrap();
    let folder = root.join("claude-code/sessions").join(id.to_string());
    let at = |now: u64| *host.clock.lock().unwrap() = Some(now);
    let acknowledge = |listed: bool| {
        let acks = dir.path().join("astrocyte/acks");
        std::fs::create_dir_all(&acks).unwrap();
        let read = if listed {
            json!([{"session": id.to_string(), "at_ms": 1}])
        } else {
            json!([])
        };
        std::fs::write(
            acks.join("claude-code.json"),
            json!({"version": 1, "read_through": read}).to_string(),
        )
        .unwrap();
    };
    const T: u64 = 1_790_000_000_000;
    at(T);
    // Retention stops the session before deleting it, so it is no longer hosted here.
    host.stop("key", &launched.session.id).await.unwrap();
    assert!(!host.delete("key", &launched.session.id).await);
    let entry = declared(&root, id).unwrap();
    assert_eq!(
        (entry["state"].clone(), entry["done_at_ms"].clone()),
        (json!("done"), json!(T))
    );
    assert!(folder.exists());
    // Acknowledged, but within the hour.
    acknowledge(true);
    at(T + DELETE_AFTER_MS - 1);
    assert!(!host.delete("key", &launched.session.id).await);
    assert!(folder.exists());
    // Never without the acknowledgement: a day on, the folder is still kept and the
    // module's health names the session.
    acknowledge(false);
    at(T + OVERDUE_MS + 1);
    assert!(!host.delete("key", &launched.session.id).await);
    assert!(folder.exists());
    let (status, reason, _) = health.report();
    assert_eq!(status, subc_protocol::session::HealthStatus::Degraded);
    assert!(reason.unwrap().contains(&id.to_string()));
    // Acknowledged and past the hour: the folder and the entry go, and health recovers.
    acknowledge(true);
    assert!(host.delete("key", &launched.session.id).await);
    assert!(!folder.exists());
    assert_eq!(declared(&root, id), None);
    assert_eq!(
        health.report().0,
        subc_protocol::session::HealthStatus::Ok,
        "{:?}",
        health.report()
    );
    // A folder never declared, with no record of its owner, is kept.
    let unknown = uuid::Uuid::new_v4();
    let unknown_folder = root.join("claude-code/sessions").join(unknown.to_string());
    std::fs::create_dir_all(unknown_folder.join("config")).unwrap();
    assert!(
        !host
            .delete("runner:ref:2", &SessionId(unknown.to_string()))
            .await
    );
    assert!(unknown_folder.exists());
}

/// A delivery for `session` that starts a run.
#[test]
fn landing_reads_only_the_in_flight_receipts() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let at = crate::now();
    let before = {
        let mut ledger = host.ledger.lock().unwrap();
        for i in 0..100 {
            let request = starting_delivery(&session.handle(), &format!("old-{i}"));
            let id = request.delivery_id.clone();
            ledger.accept(request, at).unwrap();
            ledger
                .transition(&id, ReceiptState::HandedToHost, at)
                .unwrap();
            ledger
                .transition(&id, ReceiptState::OutcomeUnknown, at)
                .unwrap();
        }
        let request = starting_delivery(&session.handle(), "current");
        let id = request.delivery_id.clone();
        ledger.accept(request, at).unwrap();
        ledger
            .transition(&id, ReceiptState::HandedToHost, at)
            .unwrap();
        ledger.session_receipts_read()
    };
    host.land(&Journal::new(&session.file), &session).unwrap();
    let read = host.ledger.lock().unwrap().session_receipts_read() - before;
    assert_eq!(read, 1, "the landing pass must decode only handed receipts");
}

#[tokio::test]
async fn before_response_reads_only_the_in_flight_receipts() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let at = crate::now();
    let before = {
        let mut ledger = host.ledger.lock().unwrap();
        let text = "x".repeat(2048);
        for i in 0..2_000 {
            let mut request = starting_delivery(&session.handle(), &format!("old-{i}"));
            request.text.clone_from(&text);
            let id = request.delivery_id.clone();
            ledger.accept(request, at).unwrap();
            ledger
                .transition(&id, ReceiptState::HandedToHost, at)
                .unwrap();
            ledger
                .transition(&id, ReceiptState::OutcomeUnknown, at)
                .unwrap();
        }
        let request = starting_delivery(&session.handle(), "current");
        let id = request.delivery_id.clone();
        ledger.accept(request, at).unwrap();
        ledger
            .transition(&id, ReceiptState::HandedToHost, at)
            .unwrap();
        ledger.session_receipts_read()
    };
    let started = Instant::now();
    host.before_response(&session, None).await;
    let read = host.ledger.lock().unwrap().session_receipts_read() - before;
    eprintln!(
        "One before_response receipt lookup: {:?}, {read} receipts decoded",
        started.elapsed()
    );
    assert_eq!(
        read, 1,
        "the response poll must decode only handed receipts"
    );
}

fn starting_delivery(session: &SessionId, id: &str) -> DeliveryRequest {
    use thalamus_harness::{
        contract::{DeliveryClass, DeliveryOrigin},
        ledger::DeliveryCaller,
    };
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: session.clone(),
        class: DeliveryClass::Queue,
        origin: DeliveryOrigin::Person,
        text: "hello".into(),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}

/// Whether the module's health names `text` anywhere in its report.
fn health_names(health: &crate::health::Health, text: &str) -> bool {
    format!("{:?}", health.report()).contains(text)
}

/// The resume barrier's bound covers every step of the module's own stop of Claude Code
/// and the margin for the killed process to be reaped: 3 × 5 s + 2 s.
#[test]
fn the_resume_barrier_is_three_stop_graces_and_the_reap_margin() {
    assert_eq!(
        CLAUDE_CODE_BARRIER,
        process::STOP_GRACE * 3 + thalamus_harness::process_identity::REAP_MARGIN
    );
    assert_eq!(CLAUDE_CODE_BARRIER, Duration::from_secs(17));
}

/// A session's next launch waits until the Claude Code launched before it is proven gone.
/// While it isn't, a delivery is held: accepted and handed nothing, nothing started, so the
/// runner offers it again later. Past the barrier's bound health is Degraded naming the
/// wait. Once the earlier process is gone the barrier lifts and health with it. A launch
/// that skipped the barrier would go on to start a process here, which fails for want of
/// the gateway, and the delivery would be refused rather than held.
#[tokio::test]
async fn a_delivery_is_held_until_the_earlier_claude_code_is_proven_gone() {
    let (dir, host) = host();
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    host.set_barrier_bound(Duration::from_millis(200));
    let session = session(&host, dir.path());
    process::prepare_folder(&session.folder).unwrap();
    // The earlier launch, still running: a process this test started, recorded as the
    // session's last Claude Code.
    #[cfg(unix)]
    let mut earlier = thalamus_harness::process_identity::OwnedChild::spawn(
        std::process::Command::new("/bin/sleep").arg("30"),
    )
    .unwrap();
    #[cfg(unix)]
    let recorded = earlier.process().identity().clone();
    #[cfg(windows)]
    let mut earlier = {
        let spec = crate::tests::sleeper_spec(30);
        std::process::Command::new(spec.program)
            .args(spec.args)
            .spawn()
            .unwrap()
    };
    #[cfg(windows)]
    let recorded = thalamus_harness::process_identity::read_identity(earlier.id())
        .unwrap()
        .unwrap();
    process::record_launch(&session.folder, &recorded).unwrap();

    let receipt = host
        .deliver("key", starting_delivery(&session.handle(), "llmr:held"))
        .await
        .expect("a held delivery is accepted, not refused");
    assert_eq!(receipt.state, ReceiptState::Accepted);
    assert!(session.running().is_none(), "nothing started");
    let waiting = format!("earlier process {}", recorded.pid);
    assert!(health_names(&health, &waiting), "{:?}", health.report());
    // Offered again while the earlier process still runs, it stays held.
    assert!(matches!(
        host.ensure_running(&session).await,
        Err(StartError::Held)
    ));

    earlier.kill().unwrap();
    earlier.wait().unwrap();
    // Proven gone: the barrier lifts, so the launch goes on to the wiring it lacks here.
    assert!(matches!(
        host.ensure_running(&session).await,
        Err(StartError::Failed(error)) if error.contains("gateway")
    ));
    assert!(!health_names(&health, &waiting), "{:?}", health.report());
}

/// A record whose pid now names another process (its start time differs) is proven gone;
/// a record that can't be read is not, and holds the launch.
#[tokio::test]
async fn a_reused_pid_lifts_the_barrier_and_an_unreadable_record_holds_it() {
    let (dir, host) = host();
    host.set_barrier_bound(Duration::from_millis(0));
    let session = session(&host, dir.path());
    process::prepare_folder(&session.folder).unwrap();
    let mut reused = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    reused.start.push('0');
    process::record_launch(&session.folder, &reused).unwrap();
    assert!(host.earlier_launch_gone(&session).await);
    std::fs::write(process::launch_record_file(&session.folder), b"{").unwrap();
    assert!(!host.earlier_launch_gone(&session).await);
}

/// The module's stop of Claude Code signals Claude Code's own pid and nothing else: neither
/// the module's process group, which Claude Code shares, nor what Claude Code started,
/// which the stop report lists. A stand-in module, leading its own group, runs the stop,
/// so a stop that signalled the group would end the stand-in, not this test.
#[cfg(target_os = "linux")]
#[test]
fn a_stop_signals_only_claude_code_and_reports_what_it_started() {
    use crate::claude_code::process::tests::{script, script_spec};
    const TEST: &str =
        "claude_code::host::tests::a_stop_signals_only_claude_code_and_reports_what_it_started";
    const STANDIN: &str = "THALAMUS_TEST_CLAUDE_STOP_STANDIN";
    if let Some(base) = std::env::var_os(STANDIN) {
        let base = std::path::PathBuf::from(base);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let (_dir, host) = host();
            let session = session(&host, &base);
            // Claude Code's stand-in ignores its input closing and ends at SIGTERM, after
            // the stop's first grace; its child outlives that and finishes on its own after
            // 8 s unless something signals it.
            let body = format!(
                "(sleep 8; echo done > '{}') &\nexec sleep 30",
                base.join("child-done").display()
            );
            let executable = script(&base, "claude", &body);
            let spec = process::Spec {
                folder: session.folder.clone(),
                ..script_spec(&base, executable)
            };
            let started = process::start(&spec).unwrap();
            let pid = started.process.identity().clone();
            let deadline = Instant::now() + Duration::from_secs(5);
            while thalamus_harness::process_identity::direct_children(&pid)
                .unwrap()
                .is_empty()
            {
                assert!(Instant::now() < deadline, "no child started");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let server = crate::claude_code::mcp::Server::new();
            let registration = registered(&session, &server);
            install(&session, started, server, registration, Weak::new());
            ClaudeCodeHost::stop_process(&session).await;
            assert!(thalamus_harness::process_identity::proven_gone(&pid));
            std::fs::write(
                base.join("stopped"),
                std::fs::read(process::stop_report_file(&session.folder)).unwrap(),
            )
            .unwrap();
        });
        return;
    }
    let base = crate::tests::scratch::scratch("claude-stop-pid-only");
    let log = std::fs::File::create(base.join("standin.log")).unwrap();
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", TEST, "--nocapture"])
        .env(STANDIN, &base)
        .stdout(log.try_clone().unwrap())
        .stderr(log);
    let mut standin =
        thalamus_harness::process_identity::OwnedChild::spawn_in_new_session(&mut command).unwrap();
    let status = standin.wait().unwrap();
    let log = std::fs::read_to_string(base.join("standin.log")).unwrap_or_default();
    assert!(
        status.success(),
        "the module stand-in didn't finish its stop ({status}): {log}"
    );
    let report: Value =
        serde_json::from_slice(&std::fs::read(base.join("stopped")).unwrap()).unwrap();
    let phases = report["phases"].as_array().unwrap();
    assert_eq!(phases[0]["phase"], "before_sigterm", "{report}");
    let children = phases[0]["children"].as_array().unwrap();
    assert_eq!(children.len(), 1, "{report}");
    assert_eq!(children[0]["leads_group"], false, "{report}");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !base.join("child-done").exists() {
        assert!(
            Instant::now() < deadline,
            "the child Claude Code started never finished: the stop signalled it"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_normal_zero_usage_step_is_reported_not_synthetic() {
    let response = super::super::journal::Response {
        model: "model".into(),
        usage: json!({"input_tokens":0,"output_tokens":0}),
        facts: Default::default(),
    };
    let facts = super::step_facts("msg_zero", &response, &Mutex::default(), &Mutex::default());
    assert_eq!(facts.input_tokens, Some(0));
    assert_eq!(facts.output_tokens, Some(0));
}

/// Add `rows` to the session file at `file`, as Claude Code appends to it.
fn append_rows(file: &std::path::Path, rows: &[Value]) {
    use std::io::Write;
    let mut out = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(file)
        .unwrap();
    for row in rows {
        writeln!(out, "{row}").unwrap();
    }
}

/// An answer row of response `mid` making the tool calls `ids`.
fn calls_row(mid: &str, ids: &[&str]) -> Value {
    let calls: Vec<Value> = ids
        .iter()
        .map(|id| json!({"type": "tool_use", "id": id, "name": "echo", "input": {}}))
        .collect();
    json!({"type": "assistant", "message": {"id": mid, "role": "assistant",
        "model": "claude-haiku-5-5", "content": calls}})
}

/// A call's key is the response the gateway saw make its `tool_use` id, or, with that
/// record gone (a module restart), the answer the session file holds it in. An id two
/// responses made, as the gateway saw them or the file holds them, has no key. Whether
/// the call's result is stored is read from the file.
#[tokio::test]
async fn a_calls_key_is_the_response_that_made_its_tool_use_id() {
    use super::super::mcp::{CallKeys, Unkeyed};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    let gateway = host.as_ref() as &dyn super::super::gateway::GatewaySessions;
    gateway.tool_use("ref", "msg_live", "toolu_live");
    gateway.tool_use("ref", "msg_live", "toolu_split");
    // Another session's response says nothing of this one's calls.
    gateway.tool_use("other-ref", "msg_elsewhere", "toolu_live");
    assert_eq!(
        keys.key("toolu_live").await,
        Ok("msg_live/toolu_live".to_owned())
    );
    append_rows(
        &session.file,
        &[
            json!({"type": "api-request", "id": "r1"}),
            calls_row("msg_file", &["toolu_file", "toolu_twice", "toolu_split"]),
            json!({"type": "user", "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_file", "content": "out"}]}}),
            json!({"type": "api-request", "id": "r2"}),
            calls_row("msg_again", &["toolu_twice"]),
        ],
    );
    assert_eq!(
        keys.key("toolu_file").await,
        Ok("msg_file/toolu_file".to_owned())
    );
    assert_eq!(keys.key("toolu_twice").await, Err(Unkeyed::Ambiguous));
    assert_eq!(
        keys.key("toolu_split").await,
        Err(Unkeyed::Ambiguous),
        "the gateway and the file name different responses"
    );
    assert_eq!(keys.result_stored("msg_file/toolu_file").await, Ok(true));
    assert_eq!(keys.result_stored("msg_again/toolu_twice").await, Ok(false));
    assert_eq!(keys.result_stored("msg_live/toolu_live").await, Ok(false));
}

/// A model may use a `tool_use` id again in a later step, after the earlier call was
/// answered. Claude Code 2.1.318 sends the later answer to the model as "[Tool use
/// interrupted]" in its next request, so the model would never see that call's result: a
/// call of a reused id has no key, whether the gateway saw both responses or only the file
/// holds them, so the gate refuses it unrun.
#[tokio::test]
async fn a_tool_use_id_a_later_step_uses_again_has_no_key() {
    use super::super::mcp::{CallKeys, Unkeyed};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    append_rows(
        &session.file,
        &[
            json!({"type": "api-request", "id": "r1"}),
            calls_row("msg_one", &["toolu_again", "toolu_file"]),
            json!({"type": "user", "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_again", "content": "out"}]}}),
            json!({"type": "user", "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "toolu_file", "content": "out"}]}}),
            json!({"type": "api-request", "id": "r2"}),
            calls_row("msg_two", &["toolu_file"]),
        ],
    );
    assert_eq!(keys.key("toolu_file").await, Err(Unkeyed::Ambiguous));
    let gateway = host.as_ref() as &dyn super::super::gateway::GatewaySessions;
    gateway.tool_use("ref", "msg_three", "toolu_again");
    assert_eq!(keys.key("toolu_again").await, Err(Unkeyed::Ambiguous));
}

/// A `tool_use` id no response is known to hold is looked for in the session file for as
/// long as a model request may go without its journal entry: a row Claude Code writes
/// meanwhile keys the call, and an id still unheld then has no key.
#[tokio::test]
async fn an_unheld_tool_use_id_is_looked_for_until_the_journal_wait_ends() {
    use super::super::mcp::{CallKeys, Unkeyed};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    let file = session.file.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        append_rows(
            &file,
            &[
                json!({"type": "api-request", "id": "r1"}),
                calls_row("msg_late", &["toolu_late"]),
            ],
        );
    });
    let started = Instant::now();
    assert_eq!(
        keys.key("toolu_late").await,
        Ok("msg_late/toolu_late".to_owned())
    );
    assert!(started.elapsed() < JOURNAL_WAIT, "{:?}", started.elapsed());
    writer.await.unwrap();
    let started = Instant::now();
    assert_eq!(keys.key("toolu_never").await, Err(Unkeyed::NotFound));
    assert!(started.elapsed() >= JOURNAL_WAIT, "{:?}", started.elapsed());
}

/// A delivery of `id` in `class`, starting a run on `model` when it names one.
fn delivered(
    id: &str,
    class: DeliveryClass,
    model: Option<(&str, Option<&str>)>,
) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: SessionId("s".into()),
        class,
        origin: thalamus_harness::contract::DeliveryOrigin::Person,
        text: "a prompt".into(),
        text_sha256: None,
        template: None,
        caller: thalamus_harness::ledger::DeliveryCaller::Core,
        hold_limit: None,
        model: model.map(|(model, variant)| thalamus_harness::ledger::RunModel {
            provider: "anthropic".into(),
            model: model.into(),
            variant: variant.map(str::to_owned),
        }),
    }
}

/// The session's run selection file, as the mod reads it.
fn selection_file(session: &Session) -> Value {
    serde_json::from_str(
        &std::fs::read_to_string(process::run_selection_file(&session.folder)).unwrap(),
    )
    .unwrap()
}

/// Each prompt that starts a run writes the run's model (its own, else the launch's) and
/// the effort it named, for the prompt's uuid alone; a steer joins its run's prompts, with
/// the run's model and effort.
#[test]
fn a_runs_model_and_effort_are_written_for_its_prompts() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    std::fs::create_dir_all(&session.folder).unwrap();
    // A steer with no run selected writes nothing.
    ClaudeCodeHost::select(&session, &delivered("s0", DeliveryClass::Steer, None), "u0");
    assert!(!process::run_selection_file(&session.folder).exists());
    ClaudeCodeHost::select(
        &session,
        &delivered(
            "s1",
            DeliveryClass::Queue,
            Some(("claude-opus-4-5", Some("high"))),
        ),
        "u1",
    );
    assert_eq!(
        selection_file(&session),
        json!({"prompts": ["u1"], "model": "claude-opus-4-5", "effort": "high"})
    );
    ClaudeCodeHost::select(&session, &delivered("s2", DeliveryClass::Steer, None), "u2");
    assert_eq!(
        selection_file(&session),
        json!({"prompts": ["u1", "u2"], "model": "claude-opus-4-5", "effort": "high"})
    );
    // A run naming no model runs on the launch's, at the effort Claude Code renders.
    ClaudeCodeHost::select(&session, &delivered("s3", DeliveryClass::Queue, None), "u3");
    assert_eq!(
        selection_file(&session),
        json!({"prompts": ["u3"], "model": "claude-haiku-5-5"})
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(process::run_selection_file(&session.folder))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    assert_eq!(
        session.selection.lock().unwrap().clone(),
        Some(RunSelection {
            prompts: vec!["u3".into()],
            model: "claude-haiku-5-5".into(),
            effort: None,
            resumes: false,
        })
    );
}

/// A call's step is the place of the response that made it among the run's responses
/// that came whole, as the gateway saw them: a response still streaming when its first
/// call is seen is the step after those, and keeps that number once it comes whole. A
/// response that never came whole is no step. A steer's turn counts on in its run; a
/// prompt that starts a run counts from one again, and may log once more that the output
/// cap lowered a thinking budget.
#[test]
fn a_calls_step_is_its_responses_place_among_the_runs_whole_responses() {
    use super::super::mcp::CallKeys;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    std::fs::create_dir_all(&session.folder).unwrap();
    let keys = SessionKeys {
        session: Arc::downgrade(&session),
        host: Arc::downgrade(&host),
    };
    let gateway = host.as_ref() as &dyn super::super::gateway::GatewaySessions;
    ClaudeCodeHost::select(&session, &delivered("p1", DeliveryClass::Queue, None), "u1");
    // The first response makes a call while it streams, then comes whole.
    gateway.tool_use("ref", "msg_one", "toolu_one");
    gateway.response_complete("ref", "msg_one", 1);
    // A response cut short is no step; the one Claude Code retries it with is.
    gateway.tool_use("ref", "msg_cut", "toolu_cut");
    gateway.tool_use("ref", "msg_two", "toolu_two");
    gateway.response_complete("ref", "msg_two", 1);
    // A response seen whole twice is one step.
    gateway.response_complete("ref", "msg_two", 1);
    assert_eq!(keys.step_of("msg_one/toolu_one"), Some(1));
    assert_eq!(keys.step_of("msg_cut/toolu_cut"), Some(2));
    assert_eq!(keys.step_of("msg_two/toolu_two"), Some(2));
    // A response the gateway never numbered has no step.
    assert_eq!(keys.step_of("msg_unseen/toolu_unseen"), None);
    assert_eq!(
        session.steps.lock().unwrap().completed,
        ["msg_one", "msg_two"]
    );
    // A steer's turn is the same run: its response is the run's third step.
    ClaudeCodeHost::select(&session, &delivered("s1", DeliveryClass::Steer, None), "u2");
    gateway.tool_use("ref", "msg_three", "toolu_three");
    assert_eq!(keys.step_of("msg_three/toolu_three"), Some(3));
    // Another session's responses don't count.
    gateway.response_complete("other-ref", "msg_elsewhere", 1);
    assert_eq!(session.steps.lock().unwrap().completed.len(), 2);
    // The log tells once per run that the output cap lowered a thinking budget.
    gateway.thinking_budget_lowered("ref", 31999, 1024);
    assert!(session.steps.lock().unwrap().budget_lowered_logged);
    // The next run counts from its own first step.
    ClaudeCodeHost::select(&session, &delivered("p2", DeliveryClass::Queue, None), "u3");
    assert!(session.steps.lock().unwrap().completed.is_empty());
    assert!(!session.steps.lock().unwrap().budget_lowered_logged);
    assert_eq!(keys.step_of("msg_one/toolu_one"), None);
    gateway.tool_use("ref", "msg_next", "toolu_next");
    assert_eq!(keys.step_of("msg_next/toolu_next"), Some(1));
}

/// A request goes out only on its run's full model id, and at its effort when the run
/// names one; a run naming none takes whatever effort Claude Code renders.
#[test]
fn a_request_must_carry_its_runs_model_and_named_effort() {
    let selection = |effort: Option<&str>| RunSelection {
        prompts: vec!["u1".into()],
        model: "claude-opus-4-5".into(),
        effort: effort.map(str::to_owned),
        resumes: false,
    };
    let sent =
        |effort: Value| json!({"model": "claude-opus-4-5", "output_config": {"effort": effort}});
    assert_eq!(
        selection_mismatch(
            &selection(Some("high")),
            "claude-opus-4-5",
            &sent(json!("high"))
        ),
        None
    );
    assert_eq!(
        selection_mismatch(&selection(None), "claude-opus-4-5", &sent(json!("medium"))),
        None
    );
    assert_eq!(
        selection_mismatch(&selection(None), "claude-opus-4-5", &json!({})),
        None
    );
    for (model, sent, reason) in [
        (
            "claude-haiku-5-5",
            sent(json!("high")),
            super::super::gateway::MODEL_MISMATCH,
        ),
        (
            "opus",
            sent(json!("high")),
            super::super::gateway::MODEL_MISMATCH,
        ),
        (
            "claude-opus-4-5",
            sent(json!("medium")),
            super::super::gateway::EFFORT_MISMATCH,
        ),
        (
            "claude-opus-4-5",
            json!({"output_config": null}),
            super::super::gateway::EFFORT_MISMATCH,
        ),
    ] {
        let (code, why) = selection_mismatch(&selection(Some("high")), model, &sent).unwrap();
        assert_eq!(code, reason, "{model} {sent}");
        assert!(!why.is_empty());
    }
}

/// A company gateway serves Anthropic's models under a provider name of its own.
#[tokio::test]
async fn a_company_gateways_models_run_like_anthropics() {
    let (_dir, host) = host();
    let f = crate::runner::stand_in::fixture();
    let runner = crate::runner::Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            crate::claude_code::HARNESS.to_owned(),
            host.clone() as Arc<dyn Host>,
        )]),
        None,
    )
    .unwrap();
    host.attach_runner(&runner);
    let model = |provider: &str| crate::management::OpenModel {
        provider: provider.into(),
        id: "claude-opus-5-5".into(),
    };
    let (acme, session) = (model("acme-gateway"), SessionId("s".into()));

    // The vault hasn't answered yet: ask again, rather than call the model unsupported.
    assert_eq!(
        host.model_route(&acme, "/work").await,
        Err(crate::runner::host::ModelsUnknown::Unavailable)
    );
    assert!(host.serves_provider("acme-gateway"));
    assert!(host
        .model_route(&model("anthropic"), "/work")
        .await
        .unwrap()
        .is_some());

    runner.serves.1.replace(std::collections::BTreeMap::from([(
        "acme-gateway".into(),
        "anthropic".into(),
    )]));
    for (provider, taken) in [
        ("acme-gateway", true),
        ("anthropic", true),
        ("openai", false),
    ] {
        let model = model(provider);
        assert_eq!(host.serves_provider(provider), taken, "{provider}");
        let route = host.model_route(&model, "/work").await.unwrap();
        assert_eq!(route.is_some(), taken, "{provider}");
        let limits = host.model_limits("key", &session, &model).await.unwrap();
        assert_eq!(limits.is_some(), taken, "{provider}");
        let input = host.model_input("key", &session, &model).await.unwrap();
        assert_eq!(input.attachments == "yes", taken, "{provider}");
    }
}

/// A model is selectable by its full Anthropic id alone, never by one of Claude Code's
/// aliases, and an effort only at a level Claude Code names.
#[tokio::test]
async fn a_selection_names_a_full_model_id_and_a_named_effort() {
    let (_dir, host) = host();
    let anthropic = |id: &str| crate::management::OpenModel {
        provider: "anthropic".into(),
        id: id.into(),
    };
    for id in [
        "claude-haiku-5-5",
        "claude-opus-4-5",
        "claude-opus-4-5-20251101",
        "claude-3.7-sonnet",
    ] {
        assert_eq!(
            host.model_route(&anthropic(id), "/work").await.unwrap(),
            Some("anthropic.messages".into()),
            "{id}"
        );
    }
    for id in [
        "sonnet",
        "opus",
        "best",
        "opusplan",
        "sonnet[1m]",
        "claude-",
        "Claude-Opus-4-5",
        "",
    ] {
        assert_eq!(
            host.model_route(&anthropic(id), "/work").await.unwrap(),
            None,
            "{id}"
        );
    }
    let openai = crate::management::OpenModel {
        provider: "openai".into(),
        id: "claude-opus-4-5".into(),
    };
    assert_eq!(host.model_route(&openai, "/work").await.unwrap(), None);
    for effort in EFFORTS {
        assert!(
            host.selects_variant(&anthropic("claude-opus-4-5"), effort),
            "{effort}"
        );
    }
    for effort in ["4000", "", "HIGH", "turbo", "default"] {
        assert!(
            !host.selects_variant(&anthropic("claude-opus-4-5"), effort),
            "{effort}"
        );
    }
}

/// A launch the runner refused to record leaves nothing of itself once abandoned: the
/// session is no longer hosted, and a folder the launch made is removed while Astrocyte
/// was never told of it. A folder the launch found (a session that ran before), or one
/// already declared for billing, stays for the next start of the same session.
#[tokio::test]
#[cfg(unix)]
async fn abandoning_a_refused_launch_removes_only_the_folder_it_made() {
    use crate::claude_code::process::tests::script;
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let executable = script(
        dir.path(),
        "claude",
        &format!("echo '{} (Claude Code)'", process::PINNED_VERSION),
    );
    let host = ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable,
            version: process::PINNED_VERSION.into(),
            plugin: Some(repo_plugin()),
            fork_tools: false,
        },
        dir.path(),
    );
    let folder = |id: &str| dir.path().join("claude-code/sessions").join(id);
    let launched = |key: &'static str, native: &'static str| {
        let host = host.clone();
        let launch = launch(dir.path(), Some(native));
        async move { host.launch(key, &launch, None).await.unwrap() }
    };

    let made = launched("made", "cctest-abandon-made").await;
    assert!(made.created);
    assert!(folder(&made.session.id.0).exists());
    host.abandon("made", &made).await;
    assert!(
        host.session("made").is_none(),
        "the session is still hosted"
    );
    assert!(
        !folder(&made.session.id.0).exists(),
        "the folder the launch made was left behind"
    );

    let ran_before = session_uuid("cctest-abandon-found").to_string();
    std::fs::create_dir_all(folder(&ran_before)).unwrap();
    let found = launched("found", "cctest-abandon-found").await;
    assert!(!found.created);
    host.abandon("found", &found).await;
    assert!(host.session("found").is_none());
    assert!(
        folder(&ran_before).exists(),
        "a folder the launch found was removed"
    );

    let declared = launched("declared", "cctest-abandon-declared").await;
    assert!(declared.created);
    host.session_recorded(
        "declared",
        "ref",
        "runner-session",
        &declared.session.id,
        &subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        true,
    )
    .unwrap();
    host.abandon("declared", &declared).await;
    assert!(host.session("declared").is_none());
    assert!(
        folder(&declared.session.id.0).exists(),
        "a folder declared for billing was removed"
    );
}

/// A host whose session `ref` (key `key`) reads `file` as its session file.
fn compacted_session(
    host: &ClaudeCodeHost,
    dir: &std::path::Path,
    file: &crate::claude_code::journal::compaction_tests::SessionFile,
) -> Arc<Session> {
    std::fs::write(dir.join("s.jsonl"), file.text()).unwrap();
    session(host, dir)
}

/// The compaction reads the session's history from its file: the marker's row where it
/// stands, which names the marker the runner asked for, and only what follows a message
/// when asked so. The gateway learns each request message's entry from its hash.
#[tokio::test]
async fn the_history_and_its_markers_are_read_from_the_session_file() {
    use crate::claude_code::journal::compaction_tests::{compacted, expected_mids, hash};
    let (dir, host) = host();
    let (file, history) = compacted();
    let session = compacted_session(&host, dir.path(), &file);
    let rows = host.transcript("key", &session.handle()).await.unwrap();
    let rows: Vec<crate::runner::store::harness_content::Row> =
        rows.into_iter().map(Arc::new).collect();
    assert_eq!(host.written_markers(&rows), ["m1"]);
    let mids = expected_mids(&history);
    let after = host
        .transcript_after("key", &session.handle(), Some(&mids[6]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after[0]["type"], "compaction");
    assert_eq!(after[1]["id"], mids[7]);
    assert_eq!(after.len(), 4);
    let gone = host
        .transcript_after("key", &session.handle(), Some("nowhere"))
        .await
        .unwrap();
    assert!(gone.is_none());
    assert!(matches!(
        host.transcript("other", &session.handle()).await,
        Err(ReadError::SessionGone)
    ));
    let hashes: Vec<String> = history[7..].iter().map(hash).collect();
    let known = host.known_messages("ref", &hashes).await.unwrap();
    assert_eq!(
        known,
        [
            Some(KnownMessage {
                mid: mids[7].clone(),
                ordinal: 8,
                parts: vec![Some("0".into())],
            }),
            Some(KnownMessage {
                mid: mids[8].clone(),
                ordinal: 9,
                parts: vec![],
            }),
            Some(KnownMessage {
                mid: mids[9].clone(),
                ordinal: 10,
                parts: vec![Some("0".into())],
            }),
        ]
    );
    assert!(host.known_messages("nobody", &hashes).await.is_err());
}

/// A model's limits are Claude Code 2.1.318's own from the host's table; a model the
/// table doesn't list, or another provider's, has none, so its compaction is refused
/// rather than sized by a guess.
#[tokio::test]
async fn model_limits_come_from_the_pinned_claude_codes_table_alone() {
    let (_dir, host) = host();
    let model = |provider: &str, id: &str| crate::management::OpenModel {
        provider: provider.into(),
        id: id.into(),
    };
    let session = SessionId("s".into());
    let limits = |model| {
        let host = host.clone();
        let session = session.clone();
        async move { host.model_limits("key", &session, &model).await.unwrap() }
    };
    assert_eq!(
        limits(model("anthropic", "claude-haiku-5-5")).await,
        Some((1_000_000, Some(128_000)))
    );
    assert_eq!(
        limits(model("anthropic", "claude-opus-5")).await,
        Some((1_000_000, Some(64_000)))
    );
    assert_eq!(limits(model("anthropic", "claude-opus-4-5")).await, None);
    assert_eq!(limits(model("openai", "claude-haiku-5-5")).await, None);
    host.version_checked.set("2.1.353").unwrap();
    for id in crate::claude_code::EFFORT_56_MODELS {
        let m = model("anthropic", id);
        assert_eq!(limits(m.clone()).await, None);
        assert_eq!(host.model_route(&m, "/work").await.unwrap(), None);
    }
    for version in ["2.1.354", "2.1.355", "2.1.356", "2.1.357", "2.1.358"] {
        let (_dir, new) = self::host();
        new.version_checked.set(version).unwrap();
        for id in crate::claude_code::EFFORT_56_MODELS {
            let m = model("anthropic", id);
            assert_eq!(
                new.model_route(&m, "/work").await.unwrap().as_deref(),
                Some(ROUTE),
                "{version}: {id}"
            );
            assert_eq!(
                new.model_limits("key", &session, &m).await.unwrap(),
                Some((1_000_000, Some(128_000))),
                "{version}: {id}"
            );
        }
    }
    for (id, window, output) in MODEL_LIMITS {
        assert!(full_model_id(id), "{id}");
        assert!(*output <= *window / 2, "{id}");
    }
}

/// The host renders compaction views: on a runner that holds compaction state, a plan
/// naming a compaction provider is admitted for a Claude Code session, and refused as
/// `plan.compaction_item` only where the runner holds none. A session the runner doesn't
/// know doesn't compact.
#[tokio::test]
async fn a_plan_naming_a_compaction_provider_is_admitted_on_claude_code() {
    let (dir, host) = host();
    assert!(host.renders_compaction());
    // Without a runner the session's compaction can't be asked for anything.
    let (file, _) = crate::claude_code::journal::compaction_tests::compacted();
    let session = compacted_session(&host, dir.path(), &file);
    assert!(!host.compacts("ref"));
    assert!(host
        .compaction_step("ref", 1, crate::runner::ThinkingMode::Adaptive, None)
        .await
        .is_err());
    let marker = WrittenMarker {
        id: "m1".into(),
        checkpoint: 7,
    };
    assert!(host.marker_messages("ref", &marker).await.is_err());
    host.compaction_refused("ref", "compaction_unavailable", "no view");
    assert!(host
        .place_marker("key", &session.handle(), "m1")
        .await
        .is_err());

    // Admission: the plan's compaction item is decoded as the runner's send decodes it.
    let f = crate::runner::stand_in::fixture();
    let runner = crate::runner::Runner::with_hosts(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([(
            crate::claude_code::HARNESS.to_owned(),
            host.clone() as Arc<dyn Host>,
        )]),
        None,
    )
    .unwrap();
    host.attach_runner(&runner);
    let mut plan: Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/fetch-plan-v1/broca-worker.json"
        ))
        .unwrap(),
    )
    .unwrap();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let decode = |runner: &crate::runner::Runner| {
        crate::runner::plan::PlanSpec::decode_with(
            plan.as_object().unwrap(),
            runner.implements_compaction_for(crate::claude_code::HARNESS),
            crate::runner::groups_for_harness(crate::claude_code::HARNESS),
            Default::default(),
        )
    };
    let refused = decode(&runner).unwrap_err();
    assert_eq!(
        refused.detail,
        Some(json!({"field": "plan.compaction_item"})),
        "{refused:?}"
    );
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&runner, &f.store, &mc);
    let admitted = decode(&runner).unwrap_or_else(|refusal| panic!("{refusal:?}"));
    assert_eq!(
        admitted.compaction.map(|item| item.provider),
        Some("magic-context".to_owned())
    );
    // The session the host serves isn't in this runner's store: it doesn't compact.
    assert!(!host.compacts("ref"));
}

/// The `/compact` line the host writes for a marker: Claude Code's command, unescaped, so
/// Claude Code runs it, under a uuid the marker's id gives.
#[test]
fn a_markers_line_is_the_unescaped_compact_command() {
    let text = crate::claude_code::journal::marker::text("m1", 7);
    let line: Value = serde_json::from_str(&stream::command_line(
        &marker_uuid("m1"),
        &crate::claude_code::journal::marker::command(&text),
    ))
    .unwrap();
    assert_eq!(
        line["message"]["content"],
        "/compact <thalamus-marker id=\"m1\" checkpoint=\"7\"/>"
    );
    assert_eq!(line["type"], "user");
    assert_eq!(line["uuid"], marker_uuid("m1"));
    assert_ne!(marker_uuid("m1"), marker_uuid("m2"));
    // A person's text of the same form goes escaped.
    let person: Value =
        serde_json::from_str(&stream::prompt_line("u", &format!("/compact {text}"), &[])).unwrap();
    assert_ne!(person["message"]["content"], line["message"]["content"]);
}

#[test]
fn managed_settings_health_names_the_setting_and_clears_on_a_later_launch_check() {
    let (dir, host) = host();
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    let path = dir.path().join("managed-settings.json");
    std::fs::write(&path, r#"{"disableAllHooks":true}"#).unwrap();
    let refused = host.check_managed_settings_at(&path).unwrap_err();
    assert!(refused.contains("host_policy_refused"));
    assert!(refused.contains("disableAllHooks"));
    assert_eq!(
        health.report().2["components"]["host_readiness"]["ready"],
        false
    );
    assert!(health.report().2["components"]["host_readiness"]["reason"]
        .as_str()
        .unwrap()
        .contains("disableAllHooks"));
    std::fs::write(&path, "{}").unwrap();
    host.check_managed_settings_at(&path).unwrap();
    assert_eq!(
        health.report().2["components"]["host_readiness"]["ready"],
        true
    );
}

#[test]
fn managed_settings_folder_health_names_setting_and_document_and_clears() {
    let (dir, host) = host();
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    let path = dir.path().join("managed-settings.json");
    let folder = dir.path().join("managed-settings.d");
    std::fs::create_dir(&folder).unwrap();
    let document = folder.join("hooks.json");
    std::fs::write(&document, r#"{"allowManagedHooksOnly":true}"#).unwrap();
    let refused = host.check_managed_settings_at(&path).unwrap_err();
    assert!(refused.contains("host_policy_refused"));
    assert!(refused.contains("allowManagedHooksOnly"));
    let report = health.report().2;
    assert_eq!(report["components"]["host_readiness"]["ready"], false);
    let reason = report["components"]["host_readiness"]["reason"]
        .as_str()
        .unwrap();
    assert!(reason.contains("allowManagedHooksOnly"), "{reason}");
    assert!(reason.contains(&document.display().to_string()), "{reason}");
    std::fs::write(&document, r#"{"allowManagedHooksOnly":false}"#).unwrap();
    host.check_managed_settings_at(&path).unwrap();
    assert_eq!(
        health.report().2["components"]["host_readiness"]["ready"],
        true
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_resume_continuation_is_stripped_only_where_proven() {
    use crate::claude_code::gateway::GatewaySessions;
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let reference = session.reference.clone();
    // Nothing expected and nothing in the session file: a person's own words.
    assert!(!host.resume_merge(&reference, "aa", true).await);
    session.resume_merges.lock().unwrap().expected = true;
    // The merge a resumed process makes is only ever its request's last message.
    assert!(!host.resume_merge(&reference, "bb", false).await);
    assert!(host.resume_merge(&reference, "cc", true).await);
    // Taken once. Each message keeps its answer in every later request.
    assert!(host.resume_merge(&reference, "cc", false).await);
    assert!(!host.resume_merge(&reference, "dd", true).await);
    assert!(!host.resume_merge(&reference, "aa", true).await);
    assert!(!host.resume_merge(&reference, "bb", true).await);
}

#[cfg(unix)]
#[tokio::test]
async fn a_requested_interrupt_result_is_not_a_gateway_bypass() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let executable = script(
        dir.path(),
        "claude",
        r#"IFS= read -r replacement
IFS= read -r interrupt
echo '{"type":"result","is_error":true,"terminal_reason":"aborted_streaming"}'
IFS= read -r line"#,
    );
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    let generation = install(
        &session,
        started,
        server,
        registration,
        Arc::downgrade(&host),
    );
    session.mark(|state| {
        state.register("running".into(), generation);
        state.prompts.get_mut("running").unwrap().progress = Progress::Started;
        state.busy = true;
        state.gateway_seen = true;
    });
    // The replacement is queued before the interrupt; its gateway request has not run.
    let replacement = starting_delivery(&session.handle(), "replacement");
    ClaudeCodeHost::select(&session, &replacement, "replacement");
    assert!(!session.state.lock().unwrap().gateway_seen);
    host.write(&session, &stream::prompt_line("replacement", "next", &[]))
        .await
        .unwrap();
    host.interrupt_session(&session).await.unwrap();
    let (ending, refusal) = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(ending) = {
                let state = session.state.lock().unwrap();
                state.prompts["running"]
                    .ending
                    .clone()
                    .map(|(_, ending)| (ending, state.policy_refusal.clone()))
            } {
                break ending;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the interrupted result was observed");
    host.shutdown().await;
    assert_eq!(refusal, None);
    assert_eq!(ending, TurnEnding::Interrupted);
}

#[cfg(unix)]
#[tokio::test]
async fn managed_policy_output_without_a_gateway_request_stops_the_process() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    let executable = script(
        dir.path(),
        "claude",
        "read line\necho '{\"type\":\"result\",\"subtype\":\"success\"}'\nexec sleep 600",
    );
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    install(
        &session,
        started,
        server,
        registration,
        Arc::downgrade(&host),
    );
    host.write(&session, "{}").await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while session.state.lock().unwrap().alive {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let metrics = health.report().2;
    assert!(metrics["components"]["host_readiness"]["reason"]
        .as_str()
        .unwrap()
        .contains("host_policy_refused"));
}

#[cfg(unix)]
#[tokio::test]
async fn managed_policy_exit_before_request_reports_a_code_not_child_stderr() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    let executable = script(
        dir.path(),
        "claude",
        "read line\necho 'launch credential: fake-secret' >&2\nexit 1",
    );
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let server = crate::claude_code::mcp::Server::new();
    let registration = registered(&session, &server);
    install(
        &session,
        started,
        server,
        registration,
        Arc::downgrade(&host),
    );
    host.write(&session, "{}").await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while session.state.lock().unwrap().alive {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let metrics = health.report().2;
    assert_eq!(
        metrics["components"]["host_readiness"]["reason"],
        "host_policy_refused: process_exited_before_gateway: no gateway request"
    );
}

#[cfg(feature = "test-support")]
#[test]
fn a_real_gateway_clears_the_direct_model_standin_observation_bypass() {
    let (_dir, host) = host();
    assert!(host.observes_gateway());
    host.use_direct_model_standin();
    assert!(!host.observes_gateway());
    host.set_gateway("http://127.0.0.1:1");
    assert!(host.observes_gateway());
}

/// A steer written while the turn's last model request was on its way is still `queued`
/// when that turn's `result` comes: Claude Code runs one more turn for it, and that turn
/// belongs to the run the steer joined. The session reads busy from the `result` until
/// the steer's own turn ends, the moment between the steer's `started` and the next
/// turn's `init` included, so the runner never ends the run in between. A prompt that is
/// not a steer holds nothing open, and a process that exits ends the steer with it.
#[tokio::test]
async fn a_steer_claude_code_has_not_taken_keeps_the_session_busy_until_its_turn_ends() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let prompt_id = DeliveryId("llmr:prompt".into());
    let steer_id = DeliveryId("llmr:steer".into());
    let busy = || {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.state("key", &handle).await.unwrap().0 == HostState::Busy }
    };
    let ending = |ids: Vec<DeliveryId>| {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.turn_ending("key", &handle, &ids, None).await }
    };
    let rows_stored = |state: &mut State| {
        let turns = state.turns;
        assert!(state.stored(turns, idle(true), Instant::now()));
    };
    session.mark(|state| {
        state.generation = 1;
        state.alive = true;
        state.register(delivery_uuid(&prompt_id), 1);
        apply(
            state,
            1,
            Event::Prompt {
                uuid: delivery_uuid(&prompt_id),
                progress: Progress::Started,
            },
        );
        apply(state, 1, Event::TurnStarted);
        state.register_steer(delivery_uuid(&steer_id), 1);
        apply(
            state,
            1,
            Event::Prompt {
                uuid: delivery_uuid(&steer_id),
                progress: Progress::Queued,
            },
        );
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
        rows_stored(state);
    });
    assert!(busy().await, "the steer is still owed a turn");
    // Even asked about the prompt alone, the run's turn hasn't ended.
    assert_eq!(ending(vec![prompt_id.clone()]).await, None);
    assert_eq!(
        ending(vec![prompt_id.clone(), steer_id.clone()]).await,
        None
    );
    session.mark(|state| {
        apply(
            state,
            1,
            Event::Prompt {
                uuid: delivery_uuid(&steer_id),
                progress: Progress::Started,
            },
        )
    });
    assert!(busy().await, "taken, but its turn hasn't opened yet");
    session.mark(|state| {
        apply(state, 1, Event::TurnStarted);
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
        rows_stored(state);
    });
    assert!(!busy().await);
    assert_eq!(
        ending(vec![prompt_id.clone(), steer_id.clone()]).await,
        Some(TurnEnding::Completed)
    );
    // A queued prompt that is no steer holds nothing open; a steer the process never took
    // ends with the process.
    let queued = DeliveryId("llmr:queued".into());
    let unsent = DeliveryId("llmr:unsent-steer".into());
    session.mark(|state| {
        state.register(delivery_uuid(&queued), 1);
        state.register_steer(delivery_uuid(&unsent), 1);
    });
    assert!(busy().await);
    session.mark(|state| {
        state.exited(1);
    });
    assert!(!busy().await);
    assert_eq!(
        session.state.lock().unwrap().prompts[&delivery_uuid(&unsent)]
            .ending
            .as_ref()
            .map(|(_, ending)| ending.clone()),
        Some(TurnEnding::HostExited)
    );
    let mut state = session.state.lock().unwrap();
    state.alive = true;
    state
        .prompts
        .retain(|uuid, _| *uuid == delivery_uuid(&queued));
    state
        .prompts
        .get_mut(&delivery_uuid(&queued))
        .unwrap()
        .ending = None;
    assert!(!state.steer_open());
}

/// A stop (Claude Code's interrupt) ends the stopped turn's prompts and every steer
/// Claude Code had taken in before it (`command_lifecycle` `started`). A steer it still
/// held `queued` was never part of that turn: Claude Code runs a turn of its own for it
/// after the stop, so it is released from the stopped run, which ends at once, and that
/// turn's end is told for it alone, as for an ordinary prompt.
#[tokio::test]
async fn a_stop_releases_only_the_steers_claude_code_had_not_taken() {
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let prompt_id = DeliveryId("llmr:prompt".into());
    let taken = DeliveryId("llmr:taken-steer".into());
    let untaken = DeliveryId("llmr:untaken-steer".into());
    let ending = |ids: Vec<DeliveryId>| {
        let host = host.clone();
        let handle = handle.clone();
        async move { host.turn_ending("key", &handle, &ids, None).await }
    };
    let progress = |state: &mut State, id: &DeliveryId, progress: Progress| {
        apply(
            state,
            1,
            Event::Prompt {
                uuid: delivery_uuid(id),
                progress,
            },
        )
    };
    session.mark(|state| {
        state.generation = 1;
        state.alive = true;
        state.register(delivery_uuid(&prompt_id), 1);
        progress(state, &prompt_id, Progress::Started);
        apply(state, 1, Event::TurnStarted);
        state.register_steer(delivery_uuid(&taken), 1);
        state.register_steer(delivery_uuid(&untaken), 1);
        // Claude Code took the first steer in at the turn's next request.
        progress(state, &taken, Progress::Started);
        apply(state, 1, Event::TurnEnded(TurnEnding::Interrupted));
        let turns = state.turns;
        assert!(state.stored(turns, stop_noted(), Instant::now()));
    });
    let all = vec![prompt_id.clone(), taken.clone(), untaken.clone()];
    assert_eq!(
        host.untaken_steers("key", &handle, &all),
        vec![UntakenSteers {
            steers: vec![untaken.clone()],
            joins: None
        }]
    );
    // The stopped run ends now, with or without the released steer still named.
    assert_eq!(ending(all.clone()).await, Some(TurnEnding::Interrupted));
    assert_eq!(
        ending(vec![prompt_id.clone(), taken.clone()]).await,
        Some(TurnEnding::Interrupted)
    );
    assert!(!session.state.lock().unwrap().steer_open());
    // The released steer's own turn, which Claude Code starts after the stop.
    assert_eq!(ending(vec![untaken.clone()]).await, None);
    session.mark(|state| {
        progress(state, &untaken, Progress::Started);
        apply(state, 1, Event::TurnStarted);
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
        let turns = state.turns;
        assert!(state.stored(turns, idle(true), Instant::now()));
    });
    assert_eq!(
        ending(vec![untaken.clone()]).await,
        Some(TurnEnding::Completed)
    );
    // A turn that ends without a stop releases nothing.
    let waiting = DeliveryId("llmr:waiting-steer".into());
    session.mark(|state| {
        state.register_steer(delivery_uuid(&waiting), 1);
        apply(state, 1, Event::TurnStarted);
        apply(state, 1, Event::TurnEnded(TurnEnding::Completed));
    });
    assert!(host
        .untaken_steers("key", &handle, std::slice::from_ref(&waiting))
        .is_empty());
    assert!(session.state.lock().unwrap().steer_open());
}

#[cfg(windows)]
#[tokio::test]
async fn windows_claude_code_launch_checks_the_executable() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable: dir.path().join("claude.exe"),
            version: process::PINNED_VERSION.into(),
            plugin: Some(repo_plugin()),
            fork_tools: false,
        },
        dir.path(),
    );
    let health = Arc::new(crate::health::Health::default());
    host.set_health(health.clone());
    host.set_managed_settings_path(dir.path().join("managed-settings.json"));
    let refusal = host
        .launch("key", &launch(dir.path(), None), None)
        .await
        .unwrap_err();
    assert_eq!(refusal["error"], "host_version_unsupported", "{refusal}");
    assert_eq!(health.host_error(crate::claude_code::HARNESS), None);
    assert!(!dir.path().join("claude-code/sessions").exists());
}
