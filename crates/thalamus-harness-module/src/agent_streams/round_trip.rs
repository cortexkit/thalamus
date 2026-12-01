//! What the real-host round trips share. Each host's round trip lives beside that host's
//! own test rig (`runner::tests_opencode2_real`, `runner::tests_claude_code_real` and
//! `pi_head::open::tests`) and uses these: the runner's sessions streamed to a stand-in
//! session door by the producer, driven a round at a time, and the restore that rebuilds
//! their harness data from those streams.
use super::cursor::Cursors;
use super::door::{Door, Transport};
use super::frame::Decoder;
use super::producer::{Driver, Head, Heads, Hosts, Parts};
use super::restore::{ImportHost, Replay, RestoreHeads, RunnerRecords};
use super::stand_in::StandInDoor;
use super::{ContainerNaming, Pacing, RestoreRequest, Restorer};
use crate::runner::Runner;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const FILE_MOVE_CUT: &str = "3ca04221932c46e1bddce3c22c15ad97";

pub(crate) struct FileMove {
    reference: String,
    kind: &'static str,
    door: Arc<StandInDoor>,
    _producer: super::producer::Producer,
}

impl FileMove {
    fn request(&self, operation: &str) -> cortexkit_role_agent_data::request::Request {
        self.request_at(operation, FILE_MOVE_CUT, serde_json::Value::Null)
    }

    fn request_at(
        &self,
        operation: &str,
        cut: &str,
        archive: serde_json::Value,
    ) -> cortexkit_role_agent_data::request::Request {
        let mut params =
            serde_json::json!({"cutId":cut,"refs":[{"ref_kind":self.kind,"ref":self.reference}]});
        if !archive.is_null() {
            params["archive"] = archive;
        }
        cortexkit_role_agent_data::request::Request::decode(operation, &params).unwrap()
    }

    pub(crate) async fn return_copy(
        &self,
        source: &Runner,
        binding: &crate::runner::Binding,
        root: &std::path::Path,
        host: crate::agent_data::receive::FileHost,
        path: &std::path::Path,
        peer: Option<(&Runner, &std::path::Path)>,
    ) {
        use crate::agent_data::receive::{test_root, Receiver, TestInventory};
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        const RESTORE: &str = "f5dd0b926aba4700a6389615b5e43a88";
        const ARCHIVE: &str = "f5dd0b926aba4700a6389615b5e43a89";
        let folder = binding.project_root().unwrap();
        let (pi, claude_code) = match host {
            #[cfg(any(unix, windows))]
            crate::agent_data::receive::FileHost::Pi(_) => (Some(host), None),
            crate::agent_data::receive::FileHost::ClaudeCode(_) => (None, Some(host)),
            crate::agent_data::receive::FileHost::Fixture { .. } => {
                unreachable!("real-host return requires a real host")
            }
        };
        source.set_move_receiver(
            Receiver::new(
                root,
                self.door.clone(),
                Arc::new(TestInventory {
                    roots: vec![test_root(folder, "bound")],
                    resolves: "the-project",
                }),
                None,
            )
            .with_file_hosts(pi, claude_code),
        );
        let release = if peer.is_some() {
            cortexkit_role_agent_data::request::Request::decode("agent_data.release", &serde_json::json!({"cutId":FILE_MOVE_CUT,"refs":[{"ref_kind":self.kind,"ref":self.reference}],"holder":"the-receiver"})).unwrap()
        } else {
            self.request_at(
                "agent_data.release",
                FILE_MOVE_CUT,
                serde_json::json!(ARCHIVE),
            )
        };
        for _ in 0..2 {
            assert_eq!(
                source.agent_data(release.clone()).await.unwrap(),
                serde_json::json!({"enforced":true})
            );
        }
        let body = serde_json::json!({"method":"session.send","params":{"prompt":"must not run","send_id":"closed"}}).to_string();
        let error = Box::pin(source.dispatch(binding, body.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
        );
        if peer.is_none() {
            assert_eq!(error.detail.unwrap()["archive"], ARCHIVE);
        }
        #[cfg(unix)]
        let old = std::fs::metadata(path).unwrap();
        let bytes = std::fs::read(path).unwrap();
        let mut end = self.door.records(&self.reference).last().unwrap().1;
        if let Some((runner, journal)) = peer {
            let (harness, version) = if self.kind == "pi-session" {
                ("pi", crate::agent_data::receive::PI_MOVE_VERSION)
            } else {
                (
                    "claude-code",
                    crate::agent_data::receive::CLAUDE_MOVE_VERSION,
                )
            };
            let state = runner.move_snapshot_with_source_for_test(
                &self.reference,
                Some(crate::runner_snapshot::Source {
                    harness: harness.into(),
                    host_version: version.into(),
                    agent_id: "agent-1".into(),
                }),
            );
            end = self
                .append_return(
                    end,
                    super::frame::Kind::FileSnapshot,
                    &std::fs::read(journal).unwrap(),
                    &state,
                )
                .await;
        } else {
            // Even when the archive retains no stream payload, equality is proven by
            // the cut's end and digest, not by reading the bytes below the floor.
            assert_eq!(
                Door::new(self.door.clone())
                    .discard(&self.reference)
                    .await
                    .unwrap(),
                end
            );
        }
        self.door.seal_for_move(RESTORE, &self.reference, end);
        let payload_reads = self.door.cut_payload_reads();
        for method in [
            "agent_data.diverged",
            "agent_data.import",
            "agent_data.activate",
        ] {
            let reply = source
                .agent_data(self.request_at(method, RESTORE, serde_json::Value::Null))
                .await
                .unwrap_or_else(|error| panic!("{method} refused: {error:?}"));
            if method == "agent_data.diverged" {
                assert_eq!(reply["refs"][0]["state"], "at_cut");
            }
            if peer.is_some() && method == "agent_data.activate" {
                #[cfg(unix)]
                assert_ne!(std::fs::metadata(path).unwrap().ino(), old.ino());
                assert_ne!(std::fs::read(path).unwrap(), bytes);
                assert!(source.session(&self.reference).unwrap().is_none());
                continue;
            }
            #[cfg(unix)]
            assert_eq!(
                std::fs::metadata(path).unwrap().ino(),
                old.ino(),
                "{method} replaced the closed journal"
            );
            assert_eq!(
                std::fs::read(path).unwrap(),
                bytes,
                "{method} changed the closed journal"
            );
        }
        if peer.is_none() {
            assert_eq!(
                self.door.cut_payload_reads(),
                payload_reads,
                "an equal cut was downloaded"
            );
        }
    }

    async fn append_return(
        &self,
        end: u64,
        kind: super::frame::Kind,
        history: &[u8],
        state: &[u8],
    ) -> u64 {
        append_return(&self.door, &self.reference, end, kind, history, state).await
    }

    pub(crate) async fn export(source: &Arc<Runner>, reference: &str, kind: &'static str) -> Self {
        use cortexkit_role_agent_data::errors::RefusalCode;
        let door = Arc::new(StandInDoor::uploading());
        let producer = super::producer::spawn(Parts {
            store: source.move_store_for_test(),
            door: door.clone(),
            heads: Listed::new(source, &[reference]),
            hosts: Arc::new(FileHosts("unknown".into())),
            pacing: Pacing::default(),
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap();
        source.set_move_cover(producer.cover.clone());
        let moved = Self {
            reference: reference.to_owned(),
            kind,
            door,
            _producer: producer,
        };
        let until = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            match source.agent_data(moved.request("agent_data.prepare")).await {
                Ok(_) => break,
                Err(error)
                    if error.code == RefusalCode::Busy && tokio::time::Instant::now() < until =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(error) => panic!("source prepare refused: {error:?}"),
            }
        }
        let export = source
            .agent_data(moved.request("agent_data.export"))
            .await
            .unwrap();
        moved.door.seal_for_move(
            FILE_MOVE_CUT,
            reference,
            export["items"][0]["endOffset"].as_u64().unwrap(),
        );
        moved
    }

    pub(crate) async fn receive(
        &self,
        receiver: &Runner,
        root: &std::path::Path,
        folder: &std::path::Path,
        pi: Option<crate::agent_data::receive::FileHost>,
        claude_code: Option<crate::agent_data::receive::FileHost>,
        target: &std::path::Path,
    ) {
        use crate::agent_data::receive::{test_root, Receiver, TestInventory};
        receiver.set_move_receiver(
            Receiver::new(
                root,
                self.door.clone(),
                Arc::new(TestInventory {
                    roots: vec![test_root(folder, "bound")],
                    resolves: "the-project",
                }),
                None,
            )
            .with_file_hosts(pi, claude_code),
        );
        receiver
            .agent_data(self.request("agent_data.import"))
            .await
            .unwrap();
        assert!(!target.exists(), "import touched the native host");
        receiver
            .agent_data(self.request("agent_data.activate"))
            .await
            .unwrap();
        assert!(
            receiver.session(&self.reference).unwrap().is_none(),
            "activate admitted a runner session"
        );
    }

    pub(crate) async fn assert_fenced(&self, receiver: &Arc<Runner>) {
        let door = Arc::new(StandInDoor::uploading());
        let mut driver = Driver::new(Parts {
            store: receiver.move_store_for_test(),
            door: door.clone(),
            heads: Listed::new(receiver, &[&self.reference]),
            hosts: Arc::new(FileHosts("unknown".into())),
            pacing: Pacing::default(),
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap();
        driver.settle().await;
        assert_eq!(door.calls("session.admit"), 0);
        assert!(driver.cursors().load(&self.reference).unwrap().is_none());
    }
}

/// A stand-in for the receiver writer: continue the first cut at its exact end
/// with the real host's new history and the receiver's portable runner rows.
pub(crate) async fn append_return(
    door: &Arc<StandInDoor>,
    reference: &str,
    mut end: u64,
    kind: super::frame::Kind,
    history: &[u8],
    state: &[u8],
) -> u64 {
    let door = Door::new(door.clone());
    for (kind, payload) in [(kind, history), (super::frame::Kind::RunnerState, state)] {
        for bytes in super::frame::encode(kind, payload).chunks(super::door::PAYLOAD_CAP) {
            end = door
                .admit(reference, end, bytes)
                .await
                .unwrap()
                .durable_offset;
        }
    }
    end
}

pub(crate) fn for_agent_move(mut binding: crate::runner::Binding) -> crate::runner::Binding {
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some("agent-1".into());
    stamp.project_id = Some("the-project".into());
    binding
}

/// A separate receiver gets the same cut. Change only its recorded `cwd` to measure
/// whether that field changes the provider request at the same actual working folder.
pub(crate) fn change_cwd_for_measurement(
    journal: &std::path::Path,
    source: &std::path::Path,
    destination: &std::path::Path,
) {
    let field =
        |path: &std::path::Path| format!("\"cwd\":{}", serde_json::to_string(path).unwrap());
    let original = std::fs::read_to_string(journal).unwrap();
    let changed = original.replace(&field(source), &field(destination));
    assert!(changed != original, "the cut did not record the source cwd");
    std::fs::write(journal, changed).unwrap();
}

/// The sessions a round trip streams, found where the runner records their harness data,
/// as the module's own heads are. They are listed by reference rather than picked out as
/// agent heads, since the rigs' sessions aren't launched for an agent. A test that
/// restarts its runner hands the new one over with [`Self::set_runner`].
pub(crate) struct Listed {
    runner: Mutex<Arc<Runner>>,
    sessions: Vec<String>,
}

impl Listed {
    pub(crate) fn new(runner: &Arc<Runner>, sessions: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            runner: Mutex::new(runner.clone()),
            sessions: sessions.iter().map(|s| (*s).to_owned()).collect(),
        })
    }

    pub(crate) fn set_runner(&self, runner: &Arc<Runner>) {
        *self.runner.lock().unwrap() = runner.clone();
    }

    fn records(&self) -> RunnerRecords {
        RunnerRecords(Arc::downgrade(&self.runner.lock().unwrap()))
    }
}

#[async_trait::async_trait]
impl Heads for Listed {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        let records = self.records();
        Ok(self
            .sessions
            .iter()
            .filter_map(|session| records.head(session))
            .collect())
    }
}

impl RestoreHeads for Listed {
    fn head(&self, session_ref: &str) -> Option<Head> {
        self.records().head(session_ref)
    }
}

/// The hosts of sessions kept in files: no session info, and one version for the header.
pub(crate) struct FileHosts(pub String);

#[async_trait::async_trait]
impl Hosts for FileHosts {
    async fn session_info(&self, _native: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }
    async fn version(&self, _head: &Head) -> Option<String> {
        Some(self.0.clone())
    }
}

/// The stand-in door whose cloud copy keeps up with every admit, the cursor store, and the
/// producer a round trip streams through.
pub(crate) struct Streaming {
    pub door: Arc<StandInDoor>,
    store: Arc<cortexkit_store::SqliteStore>,
    _ledger: crate::management::SharedLedger,
    _dir: tempfile::TempDir,
    listed: Arc<Listed>,
    driver: Option<Driver>,
}

impl Streaming {
    pub(crate) fn start(listed: Arc<Listed>, hosts: Arc<dyn Hosts>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let door = Arc::new(StandInDoor::uploading());
        let driver = Driver::new(Parts {
            store: store.clone(),
            door: door.clone(),
            heads: listed.clone(),
            hosts,
            pacing: Pacing {
                sweep: Duration::ZERO,
                poll: Duration::ZERO,
                backoff_start: Duration::ZERO,
                backoff_max: Duration::ZERO,
                ..Pacing::default()
            },
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|reason| assert!(reason.is_none(), "a stream stopped: {reason:?}")),
        })
        .unwrap();
        Self {
            door,
            store,
            _ledger: ledger,
            _dir: dir,
            listed,
            driver: Some(driver),
        }
    }

    /// Stream everything the sessions' harness data holds now; no stream may stop.
    pub(crate) async fn settle(&mut self) {
        let driver = self.driver.as_mut().expect("the streams were stopped");
        driver.settle().await;
        for session in &self.listed.sessions {
            assert_eq!(driver.stopped(session), None, "{session}'s stream stopped");
        }
    }

    /// Stop streaming: whatever the harness data gains from here on stays out of the
    /// streams.
    pub(crate) fn stop(&mut self) {
        self.driver = None;
    }

    /// What `session_ref`'s stream replays to, read from the door's floor.
    pub(crate) fn replay(&self, session_ref: &str) -> Replay {
        let (floor, bytes) = self.door.stream(session_ref);
        let mut replay = Replay::default();
        let mut decoder = Decoder::new(floor);
        for frame in decoder.feed(&bytes).unwrap() {
            replay.apply(frame).unwrap();
        }
        decoder.finish().unwrap();
        replay
    }

    /// Rebuild `session_ref`'s missing harness data from its stream, as `restore-agents`
    /// has the module do: a dry run lists the session for a rebuild and changes nothing,
    /// the run rebuilds it, and a second dry run then finds it present.
    pub(crate) async fn restore(&self, session_ref: &str, opencode2: Option<Arc<dyn ImportHost>>) {
        let restorer = Restorer {
            door: Door::new(self.door.clone() as Arc<dyn Transport>),
            cursors: Arc::new(Cursors::open(self.store.clone()).unwrap()),
            move_cursors: None,
            heads: self.listed.clone(),
            opencode2,
        }
        .with_move_cursors(self.store.clone())
        .unwrap();
        let request = |dry_run| RestoreRequest {
            dry_run,
            sessions: Some(vec![session_ref.to_owned()]),
        };
        let plan = restorer.run(request(true)).await.unwrap();
        assert_eq!(plan["sessions"][0]["action"], "rebuild", "{plan}");
        let done = restorer.run(request(false)).await.unwrap();
        assert_eq!(done["sessions"][0]["action"], "rebuilt", "{done}");
        let again = restorer.run(request(true)).await.unwrap();
        assert_eq!(again["sessions"][0]["action"], "present", "{again}");
    }
}

/// Freeze a real host's idle session, check its covered stream and exported runner
/// snapshot against the frozen store, then unfreeze it.
pub(crate) async fn check_move_cut(
    runner: &Arc<Runner>,
    binding: &crate::runner::Binding,
    ref_kind: &str,
    hosts: Arc<dyn Hosts>,
) {
    use cortexkit_role_agent_data::{
        errors::RefusalCode, export::ExportReply, prepare::PrepareReply, request::Request,
    };
    use serde_json::json;

    let reference = binding.session_ref().unwrap();
    let mut record = runner.session(&reference).unwrap().unwrap();
    // The host rigs stand in for Prefrontal's agent registration. The real host
    // already ran its initial turn and wrote the history that this move covers.
    record.launch.agent = Some("real-host-move-test".into());
    runner
        .store_for_test()
        .write(&reference, |tx| tx.put_session(&record, crate::now().0))
        .unwrap();
    assert!(super::is_agent_head(&record));

    let head = super::producer::head_of(&reference, &record).unwrap();
    let source = Some(crate::runner_snapshot::Source {
        agent_id: "real-host-move-test".into(),
        harness: record.harness.clone(),
        host_version: hosts.version(&head).await.unwrap(),
    });

    let door = Arc::new(StandInDoor::new());
    let producer = super::producer::spawn(Parts {
        store: runner.move_store_for_test(),
        door: door.clone(),
        heads: Listed::new(runner, &[&reference]),
        hosts,
        pacing: Pacing::default(),
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    runner.set_move_cover(producer.cover.clone());

    let cut = "0123456789abcdef0123456789abcdef";
    let params = json!({"cutId":cut, "refs": [{"ref_kind":ref_kind,"ref":reference}]});
    let req = |op| Request::decode(op, &params).unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(15);
    let prepared = loop {
        match runner.agent_data(req("agent_data.prepare")).await {
            Ok(reply) => break serde_json::from_value::<PrepareReply>(reply).unwrap(),
            Err(error)
                if error.code == RefusalCode::Busy && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => panic!("idle {ref_kind} prepare refused: {error:?}"),
        }
    };
    assert!(prepared.external.is_empty());
    let [item] = prepared.items.as_slice() else {
        panic!("expected one cut item: {prepared:?}")
    };
    assert!(!door.records(&reference).is_empty());
    assert!(door.records(&super::container_ref(&reference)).is_empty());
    let container = &item.session_ref;
    let door = Door::new(door);
    let digest = door.digest(container, None).await.unwrap();
    assert!(item.frozen && item.end_offset > 0);
    assert_eq!(item.session_ref, reference);
    assert_eq!(
        (item.end_offset, &item.digest),
        (digest.end, &digest.digest)
    );
    assert_eq!(
        door.offsets(container).await.unwrap().cloud_offset,
        item.end_offset
    );

    let send = json!({"method":"session.send","params":{"prompt":"Must not reach the model", "send_id":"frozen-send"}});
    let body = send.to_string();
    let refusal = Box::pin(runner.dispatch(binding, body.as_bytes()))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "session_moving");
    assert_eq!(refusal.detail.unwrap(), json!({"cutId":cut}));

    let expected = runner.move_snapshot_with_source_for_test(&reference, source);
    let exported: ExportReply =
        serde_json::from_value(runner.agent_data(req("agent_data.export")).await.unwrap()).unwrap();
    let [exported] = exported.items.as_slice() else {
        panic!("expected one exported item")
    };
    assert_eq!(exported.session_ref, reference);
    assert_eq!(
        exported.end_offset,
        item.end_offset + super::frame::HEADER_LEN as u64 + expected.len() as u64
    );
    let offsets = door.offsets(container).await.unwrap();
    assert_eq!(offsets.covered(), exported.end_offset);
    let mut runner_frames = Vec::new();
    super::restore::read_stream(&door, container, |frame| {
        if frame.kind == super::frame::Kind::RunnerState {
            runner_frames.push(frame);
        }
        Ok(())
    })
    .await
    .unwrap();
    let [frame] = runner_frames.as_slice() else {
        panic!("expected exactly one runner_state frame")
    };
    assert_eq!(frame.start, item.end_offset);
    assert_eq!(frame.payload, expected);

    assert_eq!(
        runner.agent_data(req("agent_data.abort")).await.unwrap(),
        json!({})
    );

    let head = super::producer::head_of(&reference, &record).unwrap();
    if let super::sources::Source::File { path } = head.source {
        let held = path.with_extension("move-source-test-held");
        std::fs::rename(&path, &held).unwrap();
        let missing = json!({"cutId":"123456789abcdef0123456789abcdef0",
            "refs": [{"ref_kind":ref_kind,"ref":reference}]});
        let refusal = runner
            .agent_data(Request::decode("agent_data.prepare", &missing).unwrap())
            .await;
        std::fs::rename(held, path).unwrap();
        let refusal =
            refusal.expect_err("prepare sealed a stream after its host file went missing");
        assert_eq!(refusal.code, RefusalCode::Busy);
        assert_eq!(
            refusal.detail.unwrap()["refs"][0]["reason_code"],
            "stream_source_missing"
        );
    }
}
