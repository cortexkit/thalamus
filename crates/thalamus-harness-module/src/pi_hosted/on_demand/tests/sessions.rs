use super::*;
use crate::bridge::shim_v4::{PI_OUTBOX, PI_RESTART, PI_STEP, PI_TOOLS_EXECUTE, WATCH};
use crate::pi_head::open::tests as open_tests;
use crate::runner::{Binding, Refusal, SEND_RECORDED_BARRIER};
use crate::StoreAssembly;

#[path = "sessions/release.rs"]
mod release;
#[path = "sessions/restart.rs"]
mod restart;
#[path = "sessions/turn_receipt.rs"]
mod turn_receipt;

const RESPONDING_PI: &str = r#"#!/bin/sh
printf '%s\n' "$THALAMUS_HEAD_LAUNCH" > "$PWD/starting-$$"
mv "$PWD/starting-$$" "$PWD/pi-$$"
while IFS= read -r line; do
    printf '%s\n' "$line" >> "$PWD/rpc-$$"
    id=${line#*\"id\":\"}; id=${id%%\"*}
    command=${line#*\"type\":\"}; command=${command%%\"*}
    case "$line" in
      *'"modelId":"missing"'*)
        printf '{"type":"response","id":"%s","command":"%s","success":false,"error":"model unavailable"}\n' "$id" "$command" ;;
      *)
        printf '{"type":"response","id":"%s","command":"%s","success":true,"data":{"isStreaming":false,"pendingMessageCount":0,"thinkingLevel":"off","models":[]}}\n' "$id" "$command" ;;
    esac
done
"#;
const SESSION_LIMIT: u32 = 1;

fn pi_that_closes_stdin_mid_line(rig: &SessionRig) {
    let script = RESPONDING_PI.replace(
        "      *)\n",
        r#"      *'"type":"close_stdin_mid_line"'*)
        printf '{"type":"response","id":"%s","command":"%s","success":true}\n' "$id" "$command"
        /bin/dd bs=1 count=1 >/dev/null 2>&1
        exec 0<&-
        exec /bin/sleep 60 ;;
      *)
"#,
    );
    thalamus_harness::test_support::write_executable(
        &rig.supervisor.settings.hosted.pi,
        script.as_bytes(),
    )
    .unwrap();
}

async fn ready_to_break_stdin(generation: &Generation) -> Arc<PiRpc> {
    let rpc = generation.rpc().unwrap();
    rpc.call(json!({"type":"close_stdin_mid_line"}), WAIT)
        .await
        .unwrap();
    rpc
}

fn long_stdin_line() -> Value {
    json!({"type":"get_state", "ignored":"x".repeat(1 << 20)})
}

fn write_journal_prompt(generation: &Generation, finished: bool) {
    use std::io::Write;

    let file = &generation.request.paths.session_file;
    let at = crate::now().0;
    let timestamp = crate::runner::store::entry_codec::pi::timestamp(at);
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(file)
    {
        Ok(mut journal) => {
            let header = json!({"type":"session", "version":3, "id":"native-id", "cwd":generation.working_dir});
            let user = json!({"type":"message", "id":"user", "parentId":null, "timestamp":timestamp,
                "message":{"role":"user", "content":[{"type":"text", "text":"first prompt"}], "timestamp":at}});
            writeln!(journal, "{header}\n{user}").unwrap();
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => panic!("could not create stand-in Pi journal: {error}"),
    }
    if finished {
        // Pi appends the reply. Rewriting the prompt would change the bytes the runner already indexed.
        append_journal_reply(generation, "user", at);
    }
}

fn append_journal_entry(generation: &Generation, entry: &Value) {
    use std::io::Write;

    let mut journal = std::fs::OpenOptions::new()
        .append(true)
        .open(&generation.request.paths.session_file)
        .unwrap();
    writeln!(journal, "{entry}").unwrap();
}

fn append_journal_reply(generation: &Generation, parent: &str, at: u64) {
    let timestamp = crate::runner::store::entry_codec::pi::timestamp(at);
    append_journal_entry(
        generation,
        &json!({"type":"message", "id":"reply", "parentId":parent, "timestamp":timestamp,
        "message":{"role":"assistant", "content":[{"type":"text", "text":"done"}], "timestamp":at,
            "stopReason":"stop", "provider":"mock", "model":"stand-in"}}),
    );
}

/// Acknowledging the RPC command does not mean Pi has started the replacement step.
/// The extension authorizes the command, writes the hidden marker, and names its
/// trigger when it asks for the step. Only then can Pi store the assistant reply.
async fn finish_resumed_prompt(
    generation: &Generation,
    endpoint: &Endpoint,
    runner: &Runner,
    reference: &str,
    credential: &Value,
    trigger: &str,
) {
    const MARKER: &str = "87654321";

    let request = |path: &'static str, mut body: Value| {
        body["session_id"] = json!("native-id");
        body["session_token"] = credential.clone();
        body["protocol_version"] = json!(PROTOCOL_VERSION);
        body["request_id"] = json!(uuid::Uuid::new_v4());
        Box::pin(endpoint.exchange_held(generation.id(), path, body))
    };
    if runner.awaits_outbox(reference) {
        let (status, answer) = request(PI_OUTBOX, json!({"entries":[]})).await;
        assert_eq!(status.as_u16(), 200, "{answer}");
    }
    let (status, answer) = request(PI_RESTART, json!({"trigger":trigger})).await;
    assert_eq!(status.as_u16(), 200, "{answer}");
    assert_eq!(answer["accepted"], true, "{answer}");
    let at = crate::now().0;
    append_journal_entry(
        generation,
        &json!({
            "type":"custom_message", "id":MARKER, "parentId":"user",
            "timestamp":crate::runner::store::entry_codec::pi::timestamp(at),
            "customType":"thalamus_resume", "content":"", "display":false,
            "details":{"trigger":trigger},
        }),
    );
    assert!(runner.waits_for_restart(reference).unwrap());

    let (status, answer) = request(
        PI_STEP,
        json!({"at_ms":at, "model":"stand-in", "restart_trigger":trigger}),
    )
    .await;
    assert_eq!(status.as_u16(), 200, "{answer}");
    assert_ne!(answer["accepted"], false, "{answer}");
    assert!(answer["refused"].is_null(), "{answer}");
    assert!(!runner.waits_for_restart(reference).unwrap());
    append_journal_reply(generation, MARKER, crate::now().0);
    Box::pin(endpoint.take_in(reference, false)).await.unwrap();
    Box::pin(runner.host_reported(reference)).await;
}

struct SessionRig {
    layout: Layout,
    _home: tempfile::TempDir,
    fixture: open_tests::Fixture,
    runner: Arc<Runner>,
    host: Arc<PiHeadHost>,
    supervisor: Arc<Supervisor>,
    halt: watch::Sender<Halt>,
    binding: Binding,
    reference: String,
}

#[tokio::test]
async fn pi_session_billing_is_declared_before_spawn() {
    let rig = SessionRig::new();
    let roots = rig.layout.data.join("pi/roots.json");
    let observed = rig.layout.root.join("work/roots-at-spawn.json");
    // Capture what the child can read as its first action, not what the module sees
    // after /pi/open or after the test gets scheduled again.
    let script = format!(
        "#!/bin/sh\n/bin/cat '{}' > '{}'\n{}",
        roots.display(),
        observed.display(),
        RESPONDING_PI.strip_prefix("#!/bin/sh\n").unwrap(),
    );
    thalamus_harness::test_support::write_executable(
        &rig.supervisor.settings.hosted.pi,
        script.as_bytes(),
    )
    .unwrap();
    let mut send = rig.send(json!({"prompt":"hello", "send_id":"first"}), None);
    let (generation, _, _) = rig.await_spawn(None, &mut send).await;
    let seen = std::fs::read(&observed).unwrap();
    send.abort();
    rig.halt.send_replace(Halt::Stop);
    rig.supervisor.settled().await;
    let path = generation.request.paths.session_file.parent().unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&seen).expect("the child must see a roots file"),
        json!({"version":1,"roots":[{
            "path":path, "session":null, "session_ref":rig.reference,
            "owner_session":"worker-not-the-pi-id", "owner_principal":"prefrontal-core",
            "state":"active", "done_at_ms":null,
        }]}),
    );
    let after: Value = serde_json::from_slice(&std::fs::read(roots).unwrap()).unwrap();
    assert_eq!(after["roots"], json!([]));
    assert!(
        !path.exists(),
        "abandon kept a journal directory that took nothing"
    );
}

#[tokio::test]
async fn pi_session_billing_refuses_taken_paths_without_spawning() {
    let rig = SessionRig::new();
    let key = format!("runner:{}:1", rig.reference);
    let paths = choose_paths(&rig.layout.data, &key).unwrap();
    let parent = paths.session_file.parent().unwrap();
    let check = async |code: &'static str| {
        let reply = rig
            .send(json!({"prompt":"hello", "send_id":"first"}), None)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(reply.code, "host_unavailable", "{reply:?}");
        assert_eq!(reply.detail.unwrap()["host_error"], code);
        assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
        assert!(!thalamus_holder::record::record_path(
            &thalamus_holder::holders_dir(&rig.layout.data),
            &paths.host_id
        )
        .exists());
    };
    std::fs::write(&paths.session_file, "do not import").unwrap();
    check("pi_session_path_taken").await;
    assert_eq!(
        std::fs::read_to_string(&paths.session_file).unwrap(),
        "do not import"
    );
    std::fs::remove_file(&paths.session_file).unwrap();
    std::fs::remove_dir(parent).unwrap();
    let outside = rig.layout.data.join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, parent).unwrap();
    check("pi_session_path_taken").await;
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    assert!(!rig.layout.data.join("pi/roots.json").exists());
    rig.close().await;
}

#[tokio::test]
async fn pi_session_billing_accepts_only_the_staged_import_path() {
    use crate::runner::host::{Launch, PrivateHostPaths};

    let layout = Layout::new("demo");
    let fixture = open_tests::fixture();
    let mut binding = owner();
    binding.identity.harness = "pi".into();
    binding.identity.session = "ses_052216c3ef7e41bc8be3000000000001".into();
    let reference = binding.session_ref().unwrap();
    let native = "052216c3-ef7e-41bc-8be3-000000000001";
    let folder = layout.root.join("work");
    let sqlite = open_tests::sqlite(&fixture);
    sqlite.with_conn_fenced(|tx| {
        crate::runner_snapshot::stage_import(tx, &reference, "pi", &binding.identity.session, 1000).unwrap();
        tx.execute("INSERT INTO thalamus_import_installed
            (session_ref_new,harness,session,native_session,folder,list_id,list_path,entries_path,bytes,sha256,tag_floor,installed_at_ms,view_receipt)
            VALUES (?1,'pi',?2,?2,?3,'imp_billing','list.json','entries.json',1,'digest',40,1000,'{}')",
            rusqlite::params![reference,native,folder.to_str().unwrap()])?;
        Ok(())
    }).unwrap();
    let endpoint = open_tests::restarted(&fixture);
    let (runner, _) = open_tests::parts(&endpoint);
    runner.set_harness_move_root(layout.data.clone());
    let (_, stopped) = watch::channel(Halt::Run);
    let supervisor = Supervisor::new(
        Arc::new(settings(&layout, &layout.root, None)),
        Arc::downgrade(&runner),
        stopped,
    );
    let prepare = |key: &str| {
        let paths = choose_paths(&layout.data, key).unwrap();
        std::fs::write(&paths.session_file, format!("{}\n", json!({
            "id":native,"type":"session","version":3,"cwd":folder,"timestamp":"2026-01-01T00:00:00Z"
        }))).unwrap();
        PrivateHostPaths {
            holder_id: paths.host_id,
            session_dir: paths.session_file.parent().unwrap().to_owned(),
        }
    };
    let paths = prepare(&reference);
    let wrong = prepare("ordinary");
    let launch: Launch = serde_json::from_value(json!({
        "session_ref":reference,"project_root":folder,"native_id":native,"open_id":uuid::Uuid::new_v4(),
        "owner_session":binding.identity.session,"owner_principal":"prefrontal-core",
    })).unwrap();
    let mut ordinary = launch.clone();
    ordinary.session_ref = "ordinary".into();
    ordinary.native_id = None;
    assert_eq!(
        supervisor
            .declare_session_root(&wrong, &ordinary)
            .unwrap_err()
            .reply()["error"],
        "pi_session_path_taken"
    );
    assert_eq!(
        supervisor
            .declare_session_root(&wrong, &launch)
            .unwrap_err()
            .reply()["error"],
        "pi_session_path_taken"
    );
    assert!(
        supervisor.declare_session_root(&paths, &launch).is_ok(),
        "a staged import must own its existing journal"
    );
}

impl SessionRig {
    fn new() -> Self {
        Self::with(|_| {})
    }

    fn with(configure: impl FnOnce(&mut Settings)) -> Self {
        crate::holder_launch::image().expect("holder image");
        let layout = Layout::new("demo");
        let (home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
        settings.sessions_max = SESSION_LIMIT;
        std::fs::create_dir_all(layout.root.join("bin")).unwrap();
        std::fs::create_dir_all(layout.root.join("node")).unwrap();
        thalamus_harness::test_support::write_executable(
            &settings.hosted.pi,
            RESPONDING_PI.as_bytes(),
        )
        .unwrap();
        let extension = layout.data.join("pi-extension-012345678");
        std::fs::create_dir_all(&extension).unwrap();
        std::fs::write(extension.join("index.ts"), "export default () => {};\n").unwrap();
        let fixture = open_tests::fixture();
        let runner = open_tests::runner(&fixture);
        let host = open_tests::host(&fixture);
        settings.host = host.clone();
        settings.endpoint = Some(Arc::downgrade(&fixture.endpoint));
        configure(&mut settings);
        let (halt, halted) = watch::channel(Halt::Run);
        let mut supervisor = Supervisor::new(Arc::new(settings), Arc::downgrade(&runner), halted);
        supervisor.attach_within = ATTACH_UNHURRIED;
        let supervisor = Arc::new(supervisor);
        supervisor.startup_complete();
        host.set_session_supervisor(&supervisor);
        let mut binding = owner();
        binding.identity.harness = "pi".into();
        binding.identity.session = "worker-not-the-pi-id".into();
        binding.set_folder(layout.root.join("work"));
        let reference = binding.session_ref().unwrap();
        Self {
            layout,
            _home: home_dir,
            fixture,
            runner,
            host,
            supervisor,
            halt,
            binding,
            reference,
        }
    }

    fn send(
        &self,
        params: Value,
        post_commit: Option<oneshot::Sender<()>>,
    ) -> tokio::task::JoinHandle<Result<String, Refusal>> {
        let runner = self.runner.clone();
        let binding = self.binding.clone();
        tokio::spawn(SEND_RECORDED_BARRIER.scope(
            std::cell::RefCell::new(post_commit),
            async move {
                runner
                    .dispatch(
                        &binding,
                        &serde_json::to_vec(&json!({"method":"session.send", "params":params}))
                            .unwrap(),
                    )
                    .await
            },
        ))
    }

    async fn await_spawn(
        &self,
        previous: Option<&str>,
        send: &mut tokio::task::JoinHandle<Result<String, Refusal>>,
    ) -> (Arc<Generation>, u32, String) {
        tokio::select! {
            result = send => panic!("the send returned before Pi was ready: {result:?}"),
            spawned = self.spawned(previous) => spawned,
        }
    }

    async fn spawned(&self, previous: Option<&str>) -> (Arc<Generation>, u32, String) {
        let generation = until(|| {
            self.supervisor
                .room
                .lock()
                .unwrap()
                .slots
                .values()
                .find_map(|slot| {
                    (Some(slot.generation.id()) != previous && slot.generation.rpc().is_some())
                        .then(|| slot.generation.clone())
                })
        })
        .await;
        let (pid, token) = until(|| {
            let path = record::record_path(
                &thalamus_holder::holders_dir(&self.layout.data),
                &generation.request.paths.host_id,
            );
            let holder = record::read_record(&path).unwrap()?;
            let pid = holder.host.as_ref()?.identity.pid;
            let token =
                std::fs::read_to_string(generation.working_dir.join(format!("pi-{pid}"))).ok()?;
            Some((pid, token.trim().to_owned()))
        })
        .await;
        (generation, pid, token)
    }

    async fn exchange(
        &self,
        generation: &Generation,
        id: &str,
        path: &str,
        mut body: Value,
    ) -> (u16, Value) {
        body["session_id"] = json!(id);
        body["protocol_version"] = json!(PROTOCOL_VERSION);
        body["request_id"] = json!(uuid::Uuid::new_v4());
        let (status, reply) = self
            .fixture
            .endpoint
            .exchange_held(generation.id(), path, body)
            .await;
        (status.as_u16(), reply)
    }

    async fn open(&self, generation: &Generation, token: &str, id: &str) -> (u16, Value) {
        self.exchange(generation, id, PI_OPEN, json!({
            "launch":token, "session_file":generation.request.paths.session_file, "cwd":generation.working_dir,
            "pi_version":crate::harness_versions::OLDEST_PI, "outbox":1,
            "model":{"provider":"mock", "id":"stand-in", "context_window":10000,"max_output_tokens":1000},
        })).await
    }

    async fn order(
        &self,
        generation: &Generation,
        id: &str,
        opened: &Value,
        credential: &Value,
    ) -> (u16, Value) {
        let names: Vec<_> = opened["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| &tool["name"])
            .collect();
        self.exchange(
            generation,
            id,
            WATCH,
            json!({"after_seq":0, "session_token":credential,
                "tool_order":{"generation":opened["surface_generation"],"names":names}}),
        )
        .await
    }

    fn rpc(&self, generation: &Generation, pid: u32) -> String {
        std::fs::read_to_string(generation.working_dir.join(format!("rpc-{pid}")))
            .unwrap_or_default()
    }

    async fn resume_trigger(&self, generation: &Generation, pid: u32) -> String {
        until(|| {
            self.rpc(generation, pid).lines().find_map(|line| {
                let command: Value = serde_json::from_str(line).ok()?;
                command["message"]
                    .as_str()?
                    .strip_prefix("/thalamus-resume ")
                    .filter(|trigger| !trigger.is_empty())
                    .map(str::to_owned)
            })
        })
        .await
    }

    async fn close(&self) {
        self.halt.send_replace(Halt::Stop);
        tokio::time::timeout(WAIT, self.supervisor.settled())
            .await
            .unwrap();
    }

    async fn attach_send(
        &self,
        mut send: tokio::task::JoinHandle<Result<String, Refusal>>,
        old: Option<&str>,
    ) -> (Arc<Generation>, u32, String) {
        let (generation, pid, token) = self.await_spawn(old, &mut send).await;
        let (status, opened) = self.open(&generation, &token, "native-id").await;
        assert_eq!(status, 200, "{opened}");
        assert_eq!(
            self.exchange(&generation, "native-id", PI_OUTBOX, json!({"entries":[]}))
                .await
                .0,
            200
        );
        assert_eq!(
            self.order(&generation, "native-id", &opened, &opened["session_token"])
                .await
                .0,
            503
        );
        tokio::time::timeout(WAIT, send)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        until(|| generation.is_active().then_some(())).await;
        (generation, pid, token)
    }

    async fn first_prompt(&self) -> (Arc<Generation>, u32, String) {
        let launched = self
            .attach_send(
                self.send(
                    json!({"send_id":"first", "prompt":"first prompt", "tools":[]}),
                    None,
                ),
                None,
            )
            .await;
        let (generation, pid, _) = &launched;
        tokio::time::timeout(WAIT, async {
            while !self.rpc(generation, *pid).contains("\"type\":\"prompt\"") {
                self.runner.host_reported(&self.reference).await;
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        launched
    }

    async fn journal_prompt(&self, generation: &Generation, finished: bool) {
        write_journal_prompt(generation, finished);
        self.fixture
            .endpoint
            .take_in(&self.reference, false)
            .await
            .unwrap();
        self.runner.host_reported(&self.reference).await;
    }

    async fn status(&self, id: &str) -> Value {
        open_tests::call_as(
            &self.runner,
            &self.binding,
            "session.send_status",
            json!({"send_id":id}),
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn pi_session_idle_stop_keeps_busy_holders_and_wakes_on_its_same_file() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    // A held prompt and an active run are both reasons not to stop this process.
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(alive(pid));
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    assert_eq!(
        rig.runner
            .run_origin(&rig.reference, run.as_str().unwrap())
            .unwrap()
            .1,
        "active"
    );
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(alive(pid));

    rig.journal_prompt(&first, true).await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    rig.supervisor.park_idle(Duration::from_secs(60)).await;
    assert!(alive(pid), "Pi stopped before the idle delay");
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().unwrap().parked);
    let (second, pid, _) = rig
        .attach_send(
            rig.send(json!({"send_id":"next", "prompt":"wake"}), None),
            Some(first.id()),
        )
        .await;
    assert_eq!(
        second.request.paths.session_file,
        first.request.paths.session_file
    );
    assert!(alive(pid));
    rig.close().await;
}

#[tokio::test]
async fn a_removal_ends_an_idle_pi_also_an_agents_own_and_no_working_one() {
    let rig = SessionRig::new();
    let folder = tempfile::tempdir().unwrap();
    let programs = crate::harness_programs::Programs::stand_in(folder.path());
    let pi = &programs.pi;
    pi.set_sessions(&rig.supervisor);
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let refused = pi.remove().await.unwrap_err();
    assert_eq!(
        (refused.code(), &*refused.reason),
        ("busy", crate::pi_program::Kept::Working.reason())
    );
    assert!(alive(pid));

    rig.journal_prompt(&first, true).await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    let mut session = rig.runner.session(&rig.reference).unwrap().unwrap();
    session.head = true;
    let store = open_tests::store(&rig.fixture);
    let store = crate::runner::store::Store::open(store.clone())
        .unwrap()
        .with_high_water(crate::high_water::test_handle(&store));
    store
        .write(&rig.reference, |tx| {
            tx.put_session(&session, rig.runner.now())
        })
        .unwrap();
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(alive(pid), "an agent's Pi isn't stopped for being idle");
    pi.remove().await.unwrap();
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().unwrap().parked);

    // The chat goes on with its next message.
    let (second, pid, _) = rig
        .attach_send(
            rig.send(json!({"send_id":"next", "prompt":"wake"}), None),
            Some(first.id()),
        )
        .await;
    assert_eq!(
        second.request.paths.session_file,
        first.request.paths.session_file
    );
    assert!(alive(pid));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_program_update_parks_at_next_idle_and_uses_new_program() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    let program = &rig.supervisor.settings.hosted.pi;
    let replacement = program.with_file_name("new-pi");
    let source = RESPONDING_PI.replace(
        "while IFS",
        "printf updated > \"$PWD/updated-$$\"\nwhile IFS",
    );
    thalamus_harness::test_support::write_executable(&replacement, source.as_bytes()).unwrap();
    std::fs::rename(replacement, program).unwrap();
    rig.supervisor.park_idle(Duration::from_secs(3600)).await;
    assert!(alive(pid), "a program update interrupted a held delivery");
    rig.journal_prompt(&first, true).await;
    rig.supervisor.park_idle(Duration::from_secs(3600)).await;
    assert!(!alive(pid), "the idle holder outlived a program update");
    let (second, pid, _) = rig
        .attach_send(
            rig.send(json!({"send_id":"next", "prompt":"wake"}), None),
            Some(first.id()),
        )
        .await;
    assert!(second.working_dir.join(format!("updated-{pid}")).is_file());
    rig.close().await;
}

#[tokio::test]
async fn pi_session_unexpected_exit_parks_but_an_old_notice_cannot_park_its_replacement() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(pid as i32).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    until(|| {
        rig.runner
            .session(&rig.reference)
            .unwrap()
            .filter(|record| record.parked && record.host.is_none())
    })
    .await;
    expect_pi_restart_wait(&open_tests::run_end(&rig.runner, &rig.binding, &run).await);
    let watcher = rig.runner.spawn_watcher();
    let (next, pid, token) = rig.spawned(Some(first.id())).await;
    let (status, opened) = rig.open(&next, &token, "native-id").await;
    assert_eq!(status, 200, "{opened}");
    assert_eq!(
        rig.exchange(&next, "native-id", PI_OUTBOX, json!({"entries":[]}))
            .await
            .0,
        200
    );
    assert_eq!(
        rig.order(&next, "native-id", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    let trigger = rig.resume_trigger(&next, pid).await;
    rig.runner
        .park_exited_generation(
            &rig.reference,
            &first.request.key,
            first.id(),
            "host_exited",
            &BTreeSet::new(),
        )
        .await
        .unwrap();
    let record = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert!(!record.parked);
    assert_eq!(record.host.unwrap().host.id.0, next.id());
    assert!(alive(pid));
    Box::pin(finish_resumed_prompt(
        &next,
        &rig.fixture.endpoint,
        &rig.runner,
        &rig.reference,
        &opened["session_token"],
        &trigger,
    ))
    .await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
    rig.close().await;
}

fn expect_pi_restart_wait(status: &Value) {
    assert_eq!(status["state"], "paused", "{status}");
    assert_eq!(status["awaits"]["party"], "runner", "{status}");
    assert_eq!(status["awaits"]["reason"], "restart", "{status}");
}

#[tokio::test]
async fn pi_session_unlanded_prompt_wakes_after_its_holder_exits() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    assert!(!first.request.paths.session_file.exists());
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(pid as i32).unwrap(),
        rustix::process::Signal::KILL,
    )
    .unwrap();
    until(|| {
        rig.runner
            .session(&rig.reference)
            .unwrap()
            .filter(|record| record.parked)
    })
    .await;

    let max = SESSION_LIMIT;
    let mut reservations = Vec::new();
    for index in 0..max {
        let key = format!("runner:room-reservation:{index}");
        let mut launch = first.request.launch.clone();
        launch.private_host_paths = None;
        launch.native_id = None;
        launch.owner_session = Some(key.clone());
        let request = SessionLaunch {
            paths: choose_paths(&rig.layout.data, &key).unwrap(),
            key,
            launch,
            surface: first.request.surface.clone(),
        };
        let Started::Pending(pending) = rig.supervisor.start(request, || max).await.unwrap() else {
            panic!("unexpected existing Pi for reservation");
        };
        reservations.push(pending);
    }
    let refused = rig
        .send(json!({"send_id":"no-room", "prompt":"no room"}), None)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refused.code, "transient");
    assert_eq!(refused.detail.unwrap()["host_error"], "pi_sessions_full");
    assert!(open_tests::call_as(
        &rig.runner,
        &rig.binding,
        "session.send_status",
        json!({"send_id":"no-room"})
    )
    .await
    .is_err());
    assert!(rig.runner.session(&rig.reference).unwrap().unwrap().parked);
    let stopping: Vec<_> = reservations
        .iter()
        .map(|pending| pending.generation().clone())
        .collect();
    drop(reservations);
    for generation in stopping {
        assert!(generation.wait_stopped().await);
        generation
            .cleaned
            .subscribe()
            .wait_for(|done| *done)
            .await
            .unwrap();
    }

    // The watcher, not another send, wakes the private host for the queued delivery.
    let watcher = rig.runner.spawn_watcher();
    let (next, pid, token) = rig.spawned(Some(first.id())).await;
    let (status, opened) = rig.open(&next, &token, "native-id").await;
    assert_eq!(status, 200, "{opened}");
    rig.exchange(&next, "native-id", PI_OUTBOX, json!({"entries":[]}))
        .await;
    assert_eq!(
        rig.order(&next, "native-id", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    until(|| rig.rpc(&next, pid).contains("first prompt").then_some(())).await;
    assert_eq!(
        next.request.paths.session_file,
        first.request.paths.session_file
    );
    rig.journal_prompt(&next, true).await;
    let status = rig.status("first").await;
    assert_eq!(status["delivered"]["as"], "turn", "{status}");
    assert_eq!(rig.rpc(&next, pid).matches("first prompt").count(), 1);
    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
    rig.close().await;
}

#[tokio::test]
async fn pi_session_with_broken_stdin_stops_and_pauses_its_run() {
    let rig = SessionRig::new();
    pi_that_closes_stdin_mid_line(&rig);
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let run = rig.status("first").await["run_id"].clone();
    let rpc = ready_to_break_stdin(&first).await;
    let send = tokio::spawn(async move { rpc.call(long_stdin_line(), WAIT).await });
    let stopped = tokio::time::timeout(Duration::from_secs(8), first.wait_stopped()).await;
    let was_live = alive(pid);
    assert!(
        matches!(stopped, Ok(true)),
        "the broken holder did not stop"
    );
    let paused = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    rig.close().await;
    assert!(send.await.unwrap().is_err());
    assert!(!was_live, "Pi survived a partially written stdin line");
    expect_pi_restart_wait(&paused);
}

#[tokio::test]
async fn pi_session_expiry_stops_the_holder_without_a_wake() {
    let rig = SessionRig::new();
    let (generation, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&generation, true).await;
    let store = crate::runner::store::Store::open(open_tests::sqlite(&rig.fixture)).unwrap();
    let mut session = rig.runner.session(&rig.reference).unwrap().unwrap();
    session.retention = Some(1);
    session.last_activity = rig.runner.now().saturating_sub(2_000);
    store
        .write(&rig.reference, |tx| {
            tx.put_session(&session, rig.runner.now())
        })
        .unwrap();
    rig.runner.sweep().await;
    assert!(!alive(pid));
    assert!(rig
        .runner
        .session(&rig.reference)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
    assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
    let roots: Value =
        serde_json::from_slice(&std::fs::read(rig.layout.data.join("pi/roots.json")).unwrap())
            .unwrap();
    assert_eq!(roots["roots"][0]["state"], "done");
    assert!(roots["roots"][0]["done_at_ms"].is_u64());
    assert!(
        generation.request.paths.session_file.exists(),
        "unacknowledged journal was removed"
    );
    rig.close().await;
}

/// A chat that is over came with the backup of another computer, whose folder its record names.
/// Its clean-up ends, and leaves alone what lies there on this computer.
#[tokio::test]
async fn pi_session_of_another_computer_is_erased_without_touching_its_folder() {
    let rig = SessionRig::new();
    let (generation, _, _) = rig.first_prompt().await;
    rig.journal_prompt(&generation, true).await;
    let elsewhere = rig
        .layout
        .root
        .join("another-computers-data/pi-sessions/chat");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::write(elsewhere.join("session.jsonl"), "not ours").unwrap();
    let mut old = rig.runner.session(&rig.reference).unwrap().unwrap();
    old.session = "over".into();
    old.key = "over".into();
    old.lineage = "lineage-over".into();
    old.host = None;
    old.parked = false;
    old.retention = Some(1);
    old.last_activity = rig.runner.now().saturating_sub(2_000);
    let reference = crate::runner::route_session_ref("pi", "over");
    old.launch.session_ref.clone_from(&reference);
    let paths = old.launch.private_host_paths.as_mut().unwrap();
    paths.session_dir.clone_from(&elsewhere);
    old.content = Some(crate::runner::store::harness_content::ContentLocator::Pi {
        file: elsewhere.join("session.jsonl"),
        session: "native-over".into(),
    });
    crate::runner::store::Store::open(open_tests::sqlite(&rig.fixture))
        .unwrap()
        .write(&reference, |tx| tx.put_session(&old, rig.runner.now()))
        .unwrap();
    for _ in 0..3 {
        rig.runner.sweep().await;
    }
    let over = rig.runner.session(&reference).unwrap().unwrap();
    assert!(over.expired_at.is_some());
    assert!(rig
        .runner
        .cleanup_complete(&reference, "lineage-over")
        .unwrap());
    let left = std::fs::read_to_string(elsewhere.join("session.jsonl")).unwrap();
    assert_eq!(left, "not ours");
    rig.close().await;
}

#[tokio::test]
async fn pi_session_lost_journal_fails_the_run_without_starting_a_holder() {
    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, true).await;
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(!alive(pid));
    std::fs::remove_file(&first.request.paths.session_file).unwrap();
    open_tests::call_as(
        &rig.runner,
        &rig.binding,
        "session.send",
        json!({"send_id":"lost", "prompt":"must not run"}),
    )
    .await
    .unwrap();
    let status = rig.status("lost").await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &status["run_id"]).await;
    assert_eq!(end["state"], "error", "{end}");
    assert_eq!(end["error"]["class"], "host_relaunch_failed", "{end}");
    assert_eq!(
        rig.runner
            .session(&rig.reference)
            .unwrap()
            .unwrap()
            .relaunch_failure
            .as_deref(),
        Some("pi_session_file_lost")
    );
    assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
    rig.close().await;
}

#[tokio::test]
async fn pi_session_reopen_uses_applied_tool_free_plan_on_the_same_pi() {
    use crate::bridge::shim_v4::{PI_SURFACE, PI_SURFACE_CONFIRM};
    let rig = SessionRig::new();
    let plan = open_tests::head_plan(false, false, false);
    let (generation, pid, token) = rig
        .attach_send(
            rig.send(
                json!({"send_id":"first", "prompt":"first prompt", "plan":plan}),
                None,
            ),
            None,
        )
        .await;
    rig.runner.handover_finished_for_test(&rig.reference).await;
    rig.journal_prompt(&generation, true).await;
    let (status, opened) = rig.open(&generation, &token, "native-id").await;
    assert_eq!(status, 200, "{opened}");
    assert_ne!(opened["accepted"], false, "{opened}");
    assert!(
        opened["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty()),
        "{opened}"
    );
    let mut changed = plan;
    for provider in changed["composition"]["providers"].as_array_mut().unwrap() {
        if provider.get("tools").is_some() {
            provider["tools"] = json!([]);
        }
    }
    changed["composition_digest"] = json!(
        cortexkit_role_tool_provider::catalog::composition_digest(&changed["composition"]).unwrap()
    );
    let refresh = open_tests::call_as(
        &rig.runner,
        &rig.binding,
        "session.refresh",
        json!({"plan":changed,"policy":"immediately","generation":1}),
    )
    .await
    .unwrap();
    assert_eq!(refresh["accepted_generation"], 1, "{refresh}");
    let credential = &opened["session_token"];
    let (status, surface) = rig
        .exchange(
            &generation,
            "native-id",
            PI_SURFACE,
            json!({"session_token":credential,"provider":"mock","model":"stand-in"}),
        )
        .await;
    assert_eq!(status, 200, "{surface}");
    assert_eq!(surface["tools"], json!([]), "{surface}");
    let (status, applied) = rig
        .exchange(
            &generation,
            "native-id",
            PI_SURFACE_CONFIRM,
            json!({"session_token":credential,"generation":1,"verified":true,"tool_order":[]}),
        )
        .await;
    assert_eq!(status, 200, "{applied}");
    let before =
        serde_json::to_value(rig.runner.session(&rig.reference).unwrap().unwrap()).unwrap();
    let (status, reopened) = rig.open(&generation, &token, "native-id").await;
    assert_eq!(status, 200, "{reopened}");
    assert_eq!(reopened["surface_generation"], 1, "{reopened}");
    assert_eq!(reopened["tools"], json!([]), "{reopened}");
    assert_eq!(
        serde_json::to_value(rig.runner.session(&rig.reference).unwrap().unwrap()).unwrap(),
        before
    );
    assert_eq!(open_tests::listed_plan_calls(&rig.fixture), 0);
    assert!(alive(pid));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_send_open_and_order_gate_the_commit() {
    let rig = SessionRig::new();
    let payer = crate::payer::Payer::open_declaring(&rig.layout.data, None, ["pi"].into()).unwrap();
    rig.runner.enable_payer(payer.clone()).unwrap();
    let mut send = rig.send(
        json!({"prompt":"test prompt", "send_id":"first", "tools":[], "delivery":"queue"}),
        None,
    );
    let (generation, pid, token) = rig.await_spawn(None, &mut send).await;
    let (status, opened) = rig.open(&generation, &token, "provided-by-pi").await;
    assert_eq!(status, 200);
    assert_eq!(opened["tools"], json!([]), "{opened}");
    assert_eq!(opened["run_control"], "rpc");
    assert!(opened["store_epoch"].is_string());
    let (_, reopened) = rig.open(&generation, &token, "provided-by-pi").await;
    for field in [
        "session_token",
        "surface_generation",
        "tools",
        "lineage",
        "system_text",
    ] {
        assert_eq!(opened[field], reopened[field], "{field}");
    }
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    assert_eq!(open_tests::listed_plan_calls(&rig.fixture), 0);
    let (status, drained) = rig
        .exchange(
            &generation,
            "provided-by-pi",
            PI_OUTBOX,
            json!({"entries":[]}),
        )
        .await;
    assert_eq!(status, 200);
    assert_eq!(drained["acks"], json!([]));
    for (path, payload) in [
        (PI_OUTBOX, json!({"entries":[{}]})),
        (PI_TOOLS_EXECUTE, json!({"tool":"not-allowed"})),
    ] {
        assert_eq!(
            rig.exchange(&generation, "provided-by-pi", path, payload)
                .await,
            (503, json!({"error":"recovering"}))
        );
    }
    assert_eq!(
        rig.order(&generation, "provided-by-pi", &opened, &json!("other-open"))
            .await
            .0,
        503
    );
    assert!(
        generation.state.borrow().order.is_none(),
        "another open's credential armed the launch"
    );
    let commands = rig.rpc(&generation, pid);
    assert!(!commands.contains("\"type\":\"set_model\""), "{commands}");
    assert!(!commands.contains("\"type\":\"prompt\""), "{commands}");
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    assert_eq!(
        rig.order(
            &generation,
            "provided-by-pi",
            &opened,
            &opened["session_token"]
        )
        .await,
        (503, json!({"error":"recovering"}))
    );
    let reply = tokio::time::timeout(WAIT, send)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let reply: Value = serde_json::from_str(&reply).unwrap();
    // An ordered send can answer before it is chosen for a run. The successful
    // first send must still answer the baseline committed with its session.
    assert!(reply["baseline"].is_object(), "{reply}");
    assert!(
        matches!(reply["state"].as_str(), Some("pending" | "active")),
        "{reply}"
    );
    until(|| generation.is_active().then_some(())).await;
    let record = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(record.launch.native_id.unwrap().0, "provided-by-pi");
    assert_eq!(
        record.launch.private_host_paths.unwrap().session_dir,
        generation.request.paths.session_file.parent().unwrap()
    );
    assert!(rig.host.holder_managed(record.content.as_ref()));
    assert!(rig.host.may_be_held(record.content.as_ref()));
    assert!(rig.host.held_identity(record.content.as_ref()).is_some());
    let principal = payer.store().with_read(|conn| conn.query_row(
        "SELECT owner_principal FROM payer_session WHERE harness='pi' AND session='provided-by-pi'", [],
        |row| row.get::<_, Option<String>>(0),
    )).unwrap();
    assert_eq!(
        principal,
        crate::payer::owner_principal(&serde_json::to_value(&record.owner).unwrap())
    );
    let (_, watched) = rig
        .exchange(
            &generation,
            "provided-by-pi",
            WATCH,
            json!({"after_seq":999}),
        )
        .await;
    assert_eq!(watched["lineage"], record.lineage, "{watched}");
    let (status, later) = rig.open(&generation, &token, "provided-by-pi").await;
    assert_eq!(status, 200);
    assert_eq!(later["lineage"], record.lineage);
    assert_eq!(later["tools"], json!([]));
    assert_eq!(open_tests::listed_plan_calls(&rig.fixture), 0);
    rig.runner.handover_finished_for_test(&rig.reference).await;
    assert!(rig.rpc(&generation, pid).contains("set_model"));
    assert!(rig.rpc(&generation, pid).contains("set_thinking_level"));
    let (_, refused) = rig.open(&generation, &token, "not-its-id").await;
    assert_eq!(refused["reason"], "pi_session_mismatch", "{refused}");
    assert!(generation.wait_stopped().await);
    assert!(!alive(pid));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_cancellation_after_commit_keeps_the_generation() {
    let rig = SessionRig::new();
    let (entered, committed) = oneshot::channel();
    let mut send = rig.send(
        json!({"prompt":"once", "send_id":"first", "tools":[]}),
        Some(entered),
    );
    let (generation, pid, token) = rig.await_spawn(None, &mut send).await;
    let (_, opened) = rig.open(&generation, &token, "first-id").await;
    assert_eq!(
        rig.order(&generation, "first-id", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !generation.is_active(),
        "activation has to wait outside the writer's guard"
    );
    send.abort();
    assert!(send.await.unwrap_err().is_cancelled());
    until(|| generation.is_active().then_some(())).await;
    assert!(alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().is_some());
    rig.runner.observe_for_test(&rig.reference).await;
    rig.runner.handover_finished_for_test(&rig.reference).await;
    until(|| {
        rig.rpc(&generation, pid)
            .contains("\"type\":\"prompt\"")
            .then_some(())
    })
    .await;
    rig.runner.observe_for_test(&rig.reference).await;
    assert_eq!(
        rig.rpc(&generation, pid)
            .matches("\"type\":\"prompt\"")
            .count(),
        1
    );
    rig.close().await;
}

#[tokio::test]
async fn pi_session_cancellation_before_commit_retires_the_holder() {
    let rig = SessionRig::new();
    let mut send = rig.send(
        json!({"prompt":"not sent", "send_id":"first", "tools":[]}),
        None,
    );
    let (generation, pid, token) = rig.await_spawn(None, &mut send).await;
    assert_eq!(rig.open(&generation, &token, "not-taken").await.0, 200);
    send.abort();
    assert!(send.await.unwrap_err().is_cancelled());
    assert_eq!(
        generation.state.borrow().failure.as_deref(),
        Some("launch_abandoned")
    );
    assert!(generation.wait_stopped().await);
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    let commands = rig.rpc(&generation, pid);
    assert!(!commands.contains("\"type\":\"set_model\""), "{commands}");
    assert!(!commands.contains("\"type\":\"prompt\""), "{commands}");
    rig.close().await;
}

#[tokio::test]
async fn pi_session_failed_record_write_retires_the_holder() {
    let rig = SessionRig::new();
    open_tests::sqlite(&rig.fixture).with_conn(|conn| {
        conn.execute_batch("CREATE TRIGGER refuse_pi_session BEFORE INSERT ON harness_runner_session BEGIN SELECT RAISE(ABORT, 'refuse pi session'); END;")?;
        Ok(())
    }).unwrap();
    let mut send = rig.send(
        json!({"prompt":"not sent", "send_id":"first", "tools":[]}),
        None,
    );
    let (generation, pid, token) = rig.await_spawn(None, &mut send).await;
    let (_, opened) = rig.open(&generation, &token, "not-taken").await;
    assert_eq!(
        rig.order(&generation, "not-taken", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    assert!(send.await.unwrap().is_err());
    assert!(generation.wait_stopped().await);
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    assert!(!rig.rpc(&generation, pid).contains("\"type\":\"prompt\""));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_relaunch_rebinds_an_empty_journal_at_the_persisted_path() {
    let rig = SessionRig::new();
    let (entered, committed) = oneshot::channel();
    let mut send = rig.send(
        json!({"prompt":"not yet taken", "send_id":"first", "tools":[]}),
        Some(entered),
    );
    let (old, old_pid, token) = rig.await_spawn(None, &mut send).await;
    let (_, opened) = rig.open(&old, &token, "first-id").await;
    assert_eq!(
        rig.order(&old, "first-id", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    tokio::time::timeout(WAIT, committed)
        .await
        .unwrap()
        .unwrap();
    send.abort();
    assert!(send.await.unwrap_err().is_cancelled());
    until(|| old.is_active().then_some(())).await;
    assert!(old.stop().await.unwrap());
    assert!(!alive(old_pid));
    let store = crate::runner::store::Store::open(open_tests::sqlite(&rig.fixture)).unwrap();
    let mut record = rig.runner.session(&rig.reference).unwrap().unwrap();
    let mut paths = record.launch.private_host_paths.clone().unwrap();
    paths.session_dir = paths
        .session_dir
        .with_file_name("stored-not-derived-from-key");
    // Move the whole fixture binding, including the declaration. A live binding may
    // not move to another path; this one simulates a path selected by an earlier build.
    rig.supervisor.billing.move_fixture_binding(
        &record
            .launch
            .private_host_paths
            .as_ref()
            .unwrap()
            .session_dir,
        &paths.session_dir,
    );
    let chosen = paths.session_dir.join("session.jsonl");
    record.launch.private_host_paths = Some(paths.clone());
    record.content = Some(crate::runner::store::harness_content::ContentLocator::Pi {
        file: chosen.clone(),
        session: "first-id".into(),
    });
    record.host = None;
    record.parked = true;
    store
        .write(&rig.reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    rig.host.recovering_pi("held-not-opened", chosen.clone());
    let awaiting = rig
        .host
        .launch(&record.key, &record.launch, None)
        .await
        .unwrap_err();
    assert_eq!(awaiting["error"], "resume_unsupported");
    assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
    rig.host.release_pi_hashed("held-not-opened");
    let mut send = rig.send(json!({"prompt":"wake", "send_id":"wake"}), None);
    let (new, pid, token) = rig.await_spawn(Some(old.id()), &mut send).await;
    assert_eq!(new.request.paths.session_file, chosen);
    let (status, opened) = rig.open(&new, &token, "rebound-id").await;
    assert_eq!(status, 200, "{opened}");
    assert_eq!(
        rig.order(&new, "rebound-id", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    tokio::time::timeout(WAIT, send)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    until(|| new.is_active().then_some(())).await;
    let record = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(record.launch.native_id.as_ref().unwrap().0, "rebound-id");
    assert_eq!(record.host.as_ref().unwrap().native_id.0, "rebound-id");
    assert_eq!(record.launch.private_host_paths.unwrap(), paths);
    assert_eq!(
        rig.runner.live_native_session("pi", "rebound-id").unwrap(),
        Some(rig.reference.clone())
    );
    assert!(alive(pid));
    assert!(rig
        .fixture
        .endpoint
        .take_in(&rig.reference, false)
        .await
        .is_ok());
    assert!(new.stop().await.unwrap());
    let record = rig.runner.session(&rig.reference).unwrap().unwrap();
    std::fs::write(&chosen, "an incomplete header\n").unwrap();
    let unreadable = rig
        .host
        .launch(&record.key, &record.launch, None)
        .await
        .unwrap_err();
    assert_eq!(unreadable["error"], "recovering");
    let unrelated =
        json!({"type":"session", "version":3, "id":"someone-else", "cwd": new.working_dir});
    std::fs::write(&chosen, format!("{unrelated}\n")).unwrap();
    let refusal = rig
        .host
        .launch(&record.key, &record.launch, None)
        .await
        .unwrap_err();
    assert_eq!(refusal["error"], "pi_session_file_lost");
    assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
    rig.close().await;
}

/// The data folder was restored for another user name: the store and the declarations name
/// folders that aren't there, and the journal is in today's folder under the same name.
#[tokio::test]
async fn pi_session_from_a_moved_data_folder_runs_on_its_journal() {
    use crate::runner::store::harness_content::ContentLocator;

    let rig = SessionRig::new();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, true).await;
    rig.supervisor.park_idle(Duration::ZERO).await;
    assert!(!alive(pid));
    let today = first.request.paths.session_file.parent().unwrap();
    let old =
        Path::new("/home/before/thalamus-harness/pi-sessions").join(today.file_name().unwrap());
    let store = crate::runner::store::Store::open(open_tests::sqlite(&rig.fixture)).unwrap();
    let mut record = rig.runner.session(&rig.reference).unwrap().unwrap();
    record
        .launch
        .private_host_paths
        .as_mut()
        .unwrap()
        .session_dir = old.clone();
    let Some(ContentLocator::Pi { file, .. }) = &mut record.content else {
        panic!("a Pi session's content is its journal");
    };
    *file = old.join("session.jsonl");
    store
        .write(&rig.reference, |tx| tx.put_session(&record, 1))
        .unwrap();
    let roots = rig.layout.data.join("pi/roots.json");
    let text = std::fs::read_to_string(&roots).unwrap();
    let moved = text.replace(today.to_str().unwrap(), old.to_str().unwrap());
    assert_ne!(moved, text);
    std::fs::write(&roots, moved).unwrap();
    rig.supervisor.billing.forget_loaded();

    let (second, pid, _) = rig
        .attach_send(
            rig.send(json!({"send_id":"next", "prompt":"wake"}), None),
            Some(first.id()),
        )
        .await;
    assert!(alive(pid));
    assert_eq!(
        second.request.paths.session_file,
        first.request.paths.session_file
    );
    let record = rig.runner.session(&rig.reference).unwrap().unwrap();
    assert_eq!(record.launch.private_host_paths.unwrap().session_dir, today);
    assert!(
        matches!(record.content, Some(ContentLocator::Pi { file, .. })
        if file == first.request.paths.session_file)
    );
    let roots: Value = serde_json::from_slice(&std::fs::read(roots).unwrap()).unwrap();
    assert_eq!(roots["roots"][0]["path"], json!(today));
    rig.close().await;
}

#[tokio::test]
async fn pi_session_failed_model_rpc_never_commits_or_sends_a_prompt() {
    refuse_start(json!({"provider":"mock", "model":"missing"}), None).await;
}

#[tokio::test]
async fn pi_session_send_reports_the_start_rpc_refusal() {
    let refusal = refuse_start(json!({"provider":"mock", "model":"missing"}), None).await;
    assert_eq!(refusal.code, "transient");
    assert_eq!(
        refusal.message,
        "the host couldn't start the session: Pi refused set_model: model unavailable"
    );

    let prefix = "Thinking level unavailable: ";
    let reason = format!("{prefix}{}", "🧠".repeat(600));
    let response = format!(
        r#"{{"type":"response","id":"%s","command":"%s","success":false,"error":{},"data":"not part of the refusal"}}"#,
        json!(reason)
    );
    let refusal = refuse_start(
        json!({"provider":"mock", "model":"stand-in", "variant":"high"}),
        Some(&response),
    )
    .await;
    assert_eq!(refusal.code, "transient");
    assert_eq!(
        refusal.message,
        format!(
            "the host couldn't start the session: Pi refused set_thinking_level: {prefix}{}",
            "🧠".repeat(500 - prefix.chars().count())
        )
    );

    let refusal = refuse_start(
        json!({"provider":"mock", "model":"stand-in", "variant":"high"}),
        Some(
            r#"{"type":"response","id":"%s","command":"%s","success":false,"data":"not a reason"}"#,
        ),
    )
    .await;
    assert_eq!(refusal.code, "transient");
    assert!(!refusal.message.trim_end().ends_with(':'), "{refusal:?}");
    assert!(!refusal.message.contains("not a reason"), "{refusal:?}");
}

/// Trying again doesn't bring the folder back, so the refusal says which one is missing. A folder
/// that can't be looked at may be there.
#[tokio::test]
async fn pi_session_first_message_is_refused_with_the_project_folder_that_is_not_there() {
    let mut rig = SessionRig::new();
    let project = rig.layout.root.canonicalize().unwrap().join("project");
    rig.binding.set_folder(&project);
    for file_in_its_place in [false, true] {
        if file_in_its_place {
            std::fs::write(&project, "not a folder").unwrap();
        }
        let refusal = rig
            .send(json!({"prompt":"hello", "send_id":"first"}), None)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field":"scope", "problem":"workdir_missing", "path":project}))
        );
        assert!(rig.runner.session(&rig.reference).unwrap().is_none());
        assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());
    }
    rig.close().await;

    let rig = Rig::new(true, WAIT);
    let project = rig.layout.root.join("project");
    std::os::unix::fs::symlink(&project, &project).unwrap();
    let mut request = rig.request("behind-a-loop");
    request.launch.project_root = project.to_str().unwrap().to_owned();
    refused(rig.supervisor.start(request, || 1).await, "pi_start_failed");
    rig.close().await;
}

/// A Pi that lists its models without the one it refuses will refuse it every time, so the
/// person is told to choose another one. A Pi that lists none may just not know them yet.
#[tokio::test]
async fn pi_session_first_message_on_a_model_that_pi_lacks_is_refused_for_good() {
    let missing = json!({"provider":"mock", "model":"missing"});
    let refusal = refuse_start_of(
        &RESPONDING_PI.replace(
            r#""models":[]"#,
            r#""models":[{"provider":"mock","id":"stand-in","api":"test"}]"#,
        ),
        missing.clone(),
    )
    .await;
    assert_eq!(refusal.code, "model_unknown", "{refusal:?}");
    let refusal = refuse_start_of(RESPONDING_PI, missing).await;
    assert_eq!(refusal.code, "transient", "{refusal:?}");
}

/// The same message meets the same answer later: Pi has no such effort level, or not for this
/// model.
#[tokio::test]
async fn pi_session_first_message_at_an_effort_that_pi_lacks_is_refused_for_good() {
    // This Pi runs every model with thinking off.
    let refusal = refuse_start(
        json!({"provider":"mock", "model":"stand-in", "variant":"high"}),
        None,
    )
    .await;
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail.unwrap()["field"], "model.variant");

    let rig = SessionRig::new();
    let loud = json!({"provider":"mock", "model":"stand-in", "variant":"loud"});
    let refusal = rig
        .send(
            json!({"prompt":"not sent", "send_id":"first", "tools":[], "model":loud}),
            None,
        )
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(refusal.detail.unwrap()["field"], "model.variant");
    rig.close().await;
}

async fn refuse_start(model: Value, thinking_response: Option<&str>) -> Refusal {
    let script = thinking_response.map_or(RESPONDING_PI.to_owned(), |response| {
        RESPONDING_PI.replace(
            "      *)\n",
            &format!(
                "      *'\"type\":\"set_thinking_level\"'*)\n        printf '{response}\\n' \"$id\" \"$command\" ;;\n      *)\n"
            ),
        )
    });
    refuse_start_of(&script, model).await
}

async fn refuse_start_of(script: &str, model: Value) -> Refusal {
    let rig = SessionRig::new();
    thalamus_harness::test_support::write_executable(
        &rig.supervisor.settings.hosted.pi,
        script.as_bytes(),
    )
    .unwrap();
    let mut send = rig.send(
        json!({"prompt":"not sent", "send_id":"first", "tools":[], "model":model}),
        None,
    );
    let (generation, pid, token) = rig.await_spawn(None, &mut send).await;
    let (_, opened) = rig.open(&generation, &token, "not-taken").await;
    assert_eq!(
        rig.order(&generation, "not-taken", &opened, &opened["session_token"])
            .await
            .0,
        503
    );
    let refusal = tokio::time::timeout(WAIT, send)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    if refusal.code == "transient" {
        assert_eq!(
            refusal.detail,
            Some(json!({"host_error":"pi_model_failed"}))
        );
    }
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    assert!(!rig.rpc(&generation, pid).contains("\"type\":\"prompt\""));
    rig.close().await;
    refusal
}

/// A withdrawn model catalog replaces a Pi without cutting its turn: the turn finishes, no
/// other starts, and the Pi stops. Nothing is launched until the catalog is trusted again,
/// and the Pi launched then holds facts of the new trust period.
#[tokio::test]
async fn pi_session_is_replaced_after_its_turn_when_its_catalog_is_withdrawn() {
    use crate::catalog_trust::tests::{recover, verified, withdrawn, write_trust};
    use crate::{
        config::LaunchConfig,
        holder_launch::{compat::Compat, digest},
        model_facts::{held, publish_trusted_version},
    };

    let (first_id, second_id) = ("a".repeat(32), "b".repeat(32));
    let config = Arc::new(LaunchConfig {
        model_facts_enabled: true,
        ..Default::default()
    });
    let rig = SessionRig::with(|settings| {
        let root = &settings.data;
        publish_trusted_version(root, 42, true, Some(&first_id));
        write_trust(root, &verified(&first_id));
        let mut compat: Compat = crate::wire::start_compat(root, config.clone());
        compat.source = Some(digest::source(root, config.clone()));
        settings.compat = Arc::new(compat);
        settings
            .host
            .catalog_trust
            .set_launches(settings.compat.clone());
    });
    let root = &rig.layout.data;
    let compat = rig.supervisor.settings.compat.clone();
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    rig.supervisor.replace_outdated().await;
    let host = &first.request.paths.host_id;
    assert!(rig.runner.host_drain_deadline(host).is_none());

    write_trust(root, &withdrawn());
    compat.trust.expire();
    rig.supervisor.replace_outdated().await;
    rig.supervisor.replace_outdated().await;
    assert!(rig.runner.host_drain_deadline(host).is_some());
    assert!(alive(pid), "the withdrawal cut the turn in progress");
    let refused = async |send_id: &str| {
        let refusal = rig
            .send(json!({"send_id":send_id, "prompt":"not now"}), None)
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(refusal.code, "catalog_withdrawn", "{refusal:?}");
        assert_eq!(refusal.detail, Some(json!({})));
    };
    refused("during").await;

    let run = rig.status("first").await["run_id"].clone();
    rig.journal_prompt(&first, true).await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "completed", "{end}");
    rig.supervisor.replace_outdated().await;
    assert!(!alive(pid), "the Pi with withdrawn facts still runs");
    assert!(rig.runner.host_drain_deadline(host).is_none());
    refused("after").await;
    assert!(rig.supervisor.room.lock().unwrap().slots.is_empty());

    let facts = recover(root, &compat, config, 43, &second_id);
    let (second, pid, _) = rig
        .attach_send(
            rig.send(json!({"send_id":"next", "prompt":"wake"}), None),
            Some(first.id()),
        )
        .await;
    let holders = thalamus_holder::holders_dir(root);
    assert_eq!(
        held::read(&holders, second.holder.get().unwrap()),
        Some(facts.clone())
    );
    #[cfg(target_os = "linux")]
    crate::model_facts::assert_process_paths(pid, &crate::model_facts::server::pi_paths(&facts));
    rig.supervisor.replace_outdated().await;
    assert!(alive(pid));
    rig.close().await;
}

/// A Pi that was started at the office goes on at home while its turn runs, and nothing is held
/// back for its replacement. A turn that ends without a connection is noted for this Pi. The next
/// message starts one with the settings of now, which stays.
#[tokio::test]
async fn pi_session_with_an_old_proxy_is_replaced_once_its_turn_is_over() {
    use crate::proxy_change::tests::{was_started_with, Computer};

    let computer = Computer::at_the_office();
    let rig = SessionRig::with(|settings| computer.install_impatient(&settings.host.proxy));
    let changes = &rig.host.proxy;
    let secrets = &rig.supervisor.settings.secrets;
    let (first, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&first, false).await;
    let host = &first.request.paths.host_id;
    let passes = async |count: usize| {
        let enough = computer.readings() + count;
        while computer.readings() < enough {
            rig.supervisor.replace_outdated().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    passes(6).await;
    assert_eq!(changes.counted(host), None);
    assert!(was_started_with(secrets, first.holder.get().unwrap(), &computer.variables()).await);

    computer.set(None);
    let counting = async {
        while changes.counted(host).is_none() {
            passes(1).await;
        }
    };
    tokio::time::timeout(WAIT, counting).await.unwrap();
    passes(6).await;
    assert_eq!(changes.counted(host), Some(false));
    assert!(rig.runner.host_drain_deadline(host).is_none());
    assert!(alive(pid), "the change cut the turn in progress");

    let run = rig.status("first").await["run_id"].clone();
    let at = crate::now().0;
    let timestamp = crate::runner::store::entry_codec::pi::timestamp(at);
    append_journal_entry(
        &first,
        &json!({"type":"message", "id":"reply", "parentId":"user", "timestamp":timestamp,
        "message":{"role":"assistant", "content":[], "timestamp":at, "stopReason":"error",
            "errorMessage":"Connection error.: connect ECONNREFUSED 203.0.113.7:3128",
            "provider":"mock", "model":"stand-in"}}),
    );
    rig.journal_prompt(&first, false).await;
    let end = open_tests::run_end(&rig.runner, &rig.binding, &run).await;
    assert_eq!(end["state"], "error", "{end}");
    assert_eq!(changes.counted(host), Some(true), "{end}");
    let waiting = async {
        while alive(pid) {
            rig.supervisor.replace_outdated().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(WAIT, waiting).await.unwrap();
    assert!(rig.runner.host_drain_deadline(host).is_none());

    let next = rig.send(json!({"send_id":"next", "prompt":"again"}), None);
    let (second, pid, _) = rig.attach_send(next, Some(first.id())).await;
    assert!(was_started_with(secrets, second.holder.get().unwrap(), &computer.variables()).await);
    passes(20).await;
    assert_eq!(changes.counted(host), None);
    assert!(alive(pid));
    rig.close().await;
}
