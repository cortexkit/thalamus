use super::*;
use crate::bridge::shim_v4::{PI_OUTBOX, PI_TOOLS_EXECUTE, WATCH};
use crate::pi_head::open::tests as open_tests;
use crate::runner::{Binding, Refusal, SEND_RECORDED_BARRIER};

const RESPONDING_PI: &str = r#"#!/bin/sh
printf '%s\n' "$THALAMUS_HEAD_LAUNCH" > "$PWD/pi-$$"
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

impl SessionRig {
    fn new() -> Self {
        crate::holder::image().expect("holder image");
        let layout = Layout::new("demo");
        let (home_dir, home) = home_with(json!(["../../auth/@cortexkit/pi-anthropic-auth"]));
        let mut settings = settings(&layout, &home, Some("012345678"));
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
        let (halt, halted) = watch::channel(Halt::Run);
        let supervisor = Arc::new(Supervisor::new(
            Arc::new(settings),
            Arc::downgrade(&runner),
            halted,
        ));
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
                &crate::holder::holders_dir(&self.layout.data),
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
            "pi_version":crate::pi_head::open::SUPPORTED_PI_VERSIONS[0], "outbox":1,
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
        self.exchange(
            generation,
            id,
            WATCH,
            json!({"after_seq":0, "session_token":credential,
            "tool_order":{"generation":opened["surface_generation"],"names":[]}}),
        )
        .await
    }

    fn rpc(&self, generation: &Generation, pid: u32) -> String {
        std::fs::read_to_string(generation.working_dir.join(format!("rpc-{pid}")))
            .unwrap_or_default()
    }

    async fn close(&self) {
        self.halt.send_replace(Halt::Stop);
        tokio::time::timeout(WAIT, self.supervisor.settled())
            .await
            .unwrap();
    }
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
    std::fs::create_dir(&paths.session_dir).unwrap();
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

#[tokio::test]
async fn pi_session_failed_model_rpc_never_commits_or_sends_a_prompt() {
    let rig = SessionRig::new();
    let mut send = rig.send(
        json!({"prompt":"not sent", "send_id":"first", "tools":[],
        "model":{"provider":"mock", "model":"missing"}}),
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
    let refusal = send.await.unwrap().unwrap_err();
    assert_eq!(refusal.detail.unwrap()["host_error"], "pi_model_failed");
    assert!(!alive(pid));
    assert!(rig.runner.session(&rig.reference).unwrap().is_none());
    assert!(!rig.rpc(&generation, pid).contains("\"type\":\"prompt\""));
    rig.close().await;
}
