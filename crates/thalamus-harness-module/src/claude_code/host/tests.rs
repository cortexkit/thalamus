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
        process: Mutex::new(None),
        starting: tokio::sync::Mutex::new(()),
        journal: tokio::sync::Mutex::new(Journal::new(dir.join("s.jsonl"))),
        handed: Mutex::new(None),
        syncing: tokio::sync::Mutex::new(()),
        wake: tokio::sync::Notify::new(),
        closed: AtomicBool::new(false),
        barrier_since: Mutex::new(None),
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

/// A write blocked on a process that stopped reading its input never holds up the stop
/// of that process: the stop signals it at once, and the write then fails.
#[tokio::test]
async fn a_write_blocked_on_a_process_that_stopped_reading_never_holds_up_its_stop() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let executable = script(dir.path(), "claude", "exec sleep 600");
    let started = start_script(&script_spec(dir.path(), executable)).await;
    install(&session, started, crate::claude_code::mcp::Server::new());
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

/// A prompt the process never took (one queued behind the running turn, or one written
/// as it exited) ends when the process exits, as the turn it ran does: its run ends then,
/// not at the runner's idle backstop minutes later.
#[tokio::test]
async fn a_prompt_the_process_never_took_ends_when_it_exits() {
    use crate::claude_code::process::tests::{script, script_spec, start_script};
    let (dir, host) = host();
    let session = session(&host, dir.path());
    let handle = session.handle();
    let executable = script(dir.path(), "claude", "read line\nexit 1");
    let started = start_script(&script_spec(dir.path(), executable)).await;
    let generation = install(&session, started, crate::claude_code::mcp::Server::new());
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
    assert_eq!(
        ending(vec![running.clone(), waiting.clone()]).await,
        Some(TurnEnding::Interrupted)
    );
    assert_eq!(ending(vec![waiting]).await, Some(TurnEnding::Interrupted));
    // A prompt handed to the process after it exited ends at once.
    let late = DeliveryId("llmr:late".into());
    session.mark(|state| state.register(delivery_uuid(&late), generation));
    assert_eq!(ending(vec![late]).await, Some(TurnEnding::Interrupted));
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
/// it met as a response of its own, every count zero) leaves its counts unknown.
#[test]
fn an_answers_step_facts_are_its_responses_counts() {
    let response = super::super::journal::Response {
        model: "claude-haiku-5-5".into(),
        usage: json!({"input_tokens": 12, "cache_read_input_tokens": 300,
            "cache_creation_input_tokens": 0, "output_tokens": 9,
            "output_tokens_details": {"thinking_tokens": 4}}),
    };
    assert_eq!(
        step_facts("m", &response),
        crate::bridge::shim_v4::StepFacts {
            mid: "m".into(),
            provider: "anthropic".into(),
            model: "claude-haiku-5-5".into(),
            input_tokens: Some(12),
            cached_input_tokens: Some(300),
            cache_write_tokens: Some(0),
            output_tokens: Some(9),
            reasoning_tokens: Some(4),
        }
    );
    let made_up = super::super::journal::Response {
        model: "<synthetic>".into(),
        usage: json!({"input_tokens": 0, "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0, "output_tokens": 0}),
    };
    let facts = step_facts("m", &made_up);
    assert_eq!(
        (
            facts.input_tokens,
            facts.cached_input_tokens,
            facts.cache_write_tokens,
            facts.output_tokens
        ),
        (None, None, None, None)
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
        journal: tokio::sync::Mutex::new(Journal::new(&file)),
        handed: Mutex::new(None),
        syncing: tokio::sync::Mutex::new(()),
        wake: tokio::sync::Notify::new(),
        closed: AtomicBool::new(false),
        barrier_since: Mutex::new(None),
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
    let id = uuid::Uuid::new_v4();
    let session = hosted_session(&host, &root, id);
    let roots_file = root.join("claude-code/roots.json");
    let at_start = host
        .declare_then_start(&session, "prefrontal-core", || {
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
    let refused = host.declare_then_start(&undeclarable, "prefrontal-core", || {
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
    host.session_recorded("key", "ref", &launched.session.id, &owner, true)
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
    host.session_recorded("key", "ref", &launched.session.id, &owner, false)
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
    let mut earlier = thalamus_harness::process_identity::OwnedChild::spawn(
        std::process::Command::new("/bin/sleep").arg("30"),
    )
    .unwrap();
    let recorded = earlier.process().identity().clone();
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
            install(&session, started, crate::claude_code::mcp::Server::new());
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
