use super::*;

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
        text: "hi".into(),
        progress,
        generation: 1,
        ending: None,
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

fn host() -> (tempfile::TempDir, Arc<ClaudeCodeHost>) {
    let dir = tempfile::tempdir().unwrap();
    let (_store, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = ClaudeCodeHost::new(
        ledger,
        crate::claude_code::Config {
            executable: "/nonexistent/claude".into(),
            version: process::PINNED_VERSION.into(),
            plugin: None,
        },
        dir.path(),
    );
    (dir, host)
}

fn session(host: &ClaudeCodeHost, dir: &std::path::Path) -> Arc<Session> {
    let id = uuid::Uuid::new_v4();
    let session = Arc::new(Session {
        reference: "ref".into(),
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
        process: tokio::sync::Mutex::new(None),
        journal: tokio::sync::Mutex::new(Journal::new(dir.join("s.jsonl"))),
        syncing: tokio::sync::Mutex::new(()),
        wake: tokio::sync::Notify::new(),
        closed: AtomicBool::new(false),
    });
    host.sessions
        .lock()
        .unwrap()
        .insert("key".into(), session.clone());
    session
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
    apply(
        &mut session.state.lock().unwrap(),
        1,
        Event::TurnEnded(TurnEnding::Completed),
    );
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
    let error = host.ensure_running(&session).await.unwrap_err();
    assert!(error.contains("gateway"), "{error}");
    host.set_gateway("http://127.0.0.1:9");
    let error = host.ensure_running(&session).await.unwrap_err();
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
