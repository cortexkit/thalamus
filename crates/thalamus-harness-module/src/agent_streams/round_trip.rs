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
use super::stand_in::{StandInDoor, Takeover};
use super::{ContainerNaming, Pacing, RestoreRequest, Restorer};
use crate::{runner::Runner, wire::move_samples::Samples};
use cortexkit_role_agent_data::{
    errors::{ErrorBody, RefusalCode},
    request::Request,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

const FILE_MOVE_CUT: &str = "3ca04221932c46e1bddce3c22c15ad97";
/// The id of a chat's second move. The store keeps the first move's id as finished, and refuses
/// another move that names the same id.
const ONWARD_MOVE_CUT: &str = "3ca04221932c46e1bddce3c22c15ad98";

pub(crate) const MOVE_RIDE: &str = "Clock note that moved with its tool result.";

pub(crate) fn check_move_billing_root(
    manifest: &std::path::Path,
    harness: &str,
    reference: &str,
    cutoff: u64,
    record: bool,
) {
    let document: Value = serde_json::from_slice(&std::fs::read(manifest).unwrap()).unwrap();
    assert_eq!(document["version"], 1);
    let root = document["roots"].as_array().unwrap();
    let shared = harness == "opencode2";
    let (mut root, mut entry) = if shared {
        root.iter()
            .find_map(|root| {
                let entry = root
                    .get("sessions")?
                    .as_array()?
                    .iter()
                    .find(|entry| entry["session_ref"] == reference)?;
                Some((root.clone(), entry.clone()))
            })
            .expect("the moved session has a shared-store billing entry")
    } else {
        (
            Value::Null,
            root.iter()
                .find(|entry| entry["session_ref"] == reference)
                .expect("the moved session has a billing root")
                .clone(),
        )
    };
    let field = if shared {
        "imported_through_seq"
    } else {
        "imported_through_bytes"
    };
    assert_eq!(
        entry[field], cutoff,
        "{harness} roots must skip only the copied history"
    );
    let Some(directory) =
        std::env::var_os("THALAMUS_TEST_MOVE_BILLING_SAMPLES_DIR").filter(|_| record)
    else {
        return;
    };
    entry["session_ref"] = json!(crate::move_sessions::session_ref(
        crate::MODULE_ID,
        harness,
        "moved-example"
    ));
    entry["session"] = json!(match harness {
        "opencode2" => "ses_example_moved",
        "pi" => "11111111-2222-4333-8444-555555555555",
        "claude-code" => "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        _ => unreachable!(),
    });
    if let Some(name) = entry.get_mut("owner_session") {
        *name = json!("moved-example");
    }
    if shared {
        root["path"] = json!("/example/thalamus/opencode2-server/data/opencode");
        root["sessions"] = json!([entry]);
    } else {
        entry["path"] = json!(match harness {
            "pi" => "/example/thalamus/pi-sessions/0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            _ => "/example/thalamus/claude-code/sessions/aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee/config",
        });
        root = entry;
    }
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let sample = json!({"version": document["version"], "roots": [root]});
    std::fs::write(
        directory.join(format!("{harness}-roots.json")),
        format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
    )
    .unwrap();
}

pub(crate) async fn queue_move_ride(
    runner: &Runner,
    owner: &crate::runner::Binding,
    id: &str,
    text: &str,
) {
    let reply = move_ride_call(
        runner,
        owner,
        "session.send",
        json!({
            "send_id":id, "prompt":text, "delivery":["tool_result"]
        }),
    )
    .await;
    assert_eq!(reply["state"], "pending", "{reply}");
}

pub(crate) async fn check_move_ride(runner: &Runner, owner: &crate::runner::Binding, id: &str) {
    let reply = move_ride_call(runner, owner, "send.status", json!({"send_id": id})).await;
    assert_eq!(reply["delivered"]["as"], "step", "{reply}");
}

async fn move_ride_call(
    runner: &Runner,
    owner: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Value {
    let mut sender = owner.clone();
    sender.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let body = json!({"method":method,"params":params}).to_string();
    let reply = runner.dispatch(&sender, body.as_bytes()).await.unwrap();
    serde_json::from_str(&reply).unwrap()
}

pub(crate) struct StreamMove {
    reference: String,
    name: Option<String>,
    kind: &'static str,
    move_cut: &'static str,
    format: String,
    takeover: Arc<Takeover>,
    producer: Option<super::producer::Producer>,
    restarted_source: Option<Driver>,
    cut: (u64, Vec<u8>),
    end: u64,
    source_admits: usize,
    rebuild: bool,
}

struct ReturnBillingPause {
    reached: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
}

impl StreamMove {
    fn ordinary_samples(&self) -> Samples {
        // Both tests perform the ordinary move first. Take its samples from one test
        // so the prepare and export offsets refer to the same stream.
        self.samples(!self.rebuild)
    }

    fn samples(&self, record: bool) -> Samples {
        Samples::move_refs(self.kind, record, self.name.is_some())
    }

    fn wire_ref(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.reference)
    }

    pub(crate) async fn receive_step(&self, runner: &Arc<Runner>, step: &str) -> Value {
        let method = format!("agent_data.{step}");
        self.ordinary_samples()
            .call(runner, self.request(&method), step)
            .await
            .unwrap()
    }

    /// Ask `runner` what it declares, recording the answer with the ordinary move's samples.
    pub(crate) async fn describe(&self, runner: &Arc<Runner>) -> Value {
        self.ordinary_samples()
            .call(
                runner,
                Request::decode("agent_data.describe", &json!({})).unwrap(),
                "describe",
            )
            .await
            .unwrap()
    }

    pub(crate) async fn release(&self, runner: &Arc<Runner>, archive: Option<&str>) -> Value {
        let name = if archive.is_some() {
            "release-archive"
        } else {
            "release-holder"
        };
        self.samples(true)
            .call(runner, self.release_request(archive), name)
            .await
            .unwrap()
    }

    pub(crate) fn held_write(&self, archive: bool, refusal: &crate::runner::Refusal) {
        self.samples(true)
            .held_write(if archive { "archive" } else { "holder" }, refusal);
    }

    pub(crate) async fn return_step(
        &self,
        runner: &Arc<Runner>,
        method: &str,
        cut: &str,
    ) -> Result<Value, ErrorBody> {
        let path = if self.rebuild { "advanced" } else { "exact" };
        let step = method.strip_prefix("agent_data.").unwrap();
        let samples = self.samples(true);
        let reply = samples
            .call(
                runner,
                self.return_request(method, cut),
                &format!("return-{path}-{step}"),
            )
            .await;
        if reply.is_ok() && !self.rebuild && step == "import" {
            // The steps are keyed by the restore's own cutId, so the same import naming
            // another archive's cut is a different request for that key.
            let mut params = self.return_request(method, cut).params();
            params["sourceCutId"] = json!("0f".repeat(16));
            let refused = samples
                .call(
                    runner,
                    cortexkit_role_agent_data::request::Request::decode(method, &params).unwrap(),
                    "return-exact-import-other-source",
                )
                .await
                .unwrap_err();
            assert_eq!(refused.code, RefusalCode::IdReused);
        }
        reply
    }

    /// A step of the move back under `cut`. Without an advanced copy elsewhere the source
    /// restores the archive it released to, so `import`, `activate` and `abort` also name
    /// the cut the archive was sealed under.
    pub(crate) fn return_request(
        &self,
        method: &str,
        cut: &str,
    ) -> cortexkit_role_agent_data::request::Request {
        let mut params =
            serde_json::json!({"cutId":cut,"refs":[{"ref_kind":self.kind,"ref":self.wire_ref()}]});
        if !self.rebuild && method != "agent_data.diverged" {
            params["sourceCutId"] = serde_json::json!(self.move_cut);
        }
        cortexkit_role_agent_data::request::Request::decode(method, &params).unwrap()
    }

    /// Abort a staged archive restore. The abort names the archive's original cut and
    /// leaves the released local copy intact for the next restore attempt.
    pub(crate) async fn abort_a_restore(&self, runner: &Arc<Runner>, end: u64) {
        const ABORTED: &str = "5e1f0c8a2d7b4e9f8a6c3b1d0e2f4a77";
        if self.rebuild {
            return;
        }
        self.door().seal_for_move(ABORTED, &self.reference, end);
        runner
            .agent_data(self.return_request("agent_data.import", ABORTED))
            .await
            .unwrap();
        assert_eq!(
            self.return_step(runner, "agent_data.abort", ABORTED)
                .await
                .unwrap(),
            json!({})
        );
    }

    pub(crate) fn request(&self, operation: &str) -> cortexkit_role_agent_data::request::Request {
        self.request_at(operation, self.move_cut)
    }

    pub(crate) fn request_at(
        &self,
        operation: &str,
        cut: &str,
    ) -> cortexkit_role_agent_data::request::Request {
        let params =
            serde_json::json!({"cutId":cut,"refs":[{"ref_kind":self.kind,"ref":self.wire_ref()}]});
        cortexkit_role_agent_data::request::Request::decode(operation, &params).unwrap()
    }

    fn release_request(
        &self,
        archive: Option<&str>,
    ) -> cortexkit_role_agent_data::request::Request {
        let mut params = serde_json::json!({"cutId":self.move_cut,
            "refs":[{"ref_kind":self.kind,"ref":self.wire_ref()}]});
        if let Some(archive) = archive {
            params["archive"] = serde_json::json!(archive);
        } else {
            params["holder"] = serde_json::json!("the-receiver");
        }
        cortexkit_role_agent_data::request::Request::decode("agent_data.release", &params).unwrap()
    }

    pub(crate) async fn return_copy(
        &mut self,
        source: &Arc<Runner>,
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
        let (pi, claude_code) = file_host(host);
        let receiver = Receiver::new(
            root,
            self.door().clone(),
            Arc::new(TestInventory {
                roots: vec![test_root(folder, "bound")],
                resolves: "the-project",
            }),
            None,
        )
        .with_file_hosts(pi, claude_code);
        let (receiver, mut billing_pause) = if peer.is_some() {
            let (paused, reached) = oneshot::channel();
            let (resume, released) = oneshot::channel();
            let receiver = receiver.with_after_return_cutoff(move || {
                let _ = paused.send(());
                // If an assertion panics, dropping the resume sender releases activation.
                let _ = released.blocking_recv();
            });
            (receiver, Some(ReturnBillingPause { reached, resume }))
        } else {
            (receiver, None)
        };
        source.set_move_receiver(receiver);
        let archive = peer.is_none().then_some(ARCHIVE);
        assert_eq!(
            self.release(source, archive).await,
            json!({"enforced":true})
        );
        assert_eq!(
            source
                .agent_data(self.release_request(archive))
                .await
                .unwrap(),
            json!({"enforced":true})
        );
        self.stop_source();
        let body = serde_json::json!({"method":"session.send","params":{"prompt":"must not run","send_id":"closed"}}).to_string();
        let error = Box::pin(source.dispatch(binding, body.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
        );
        self.held_write(archive.is_some(), &error);
        if peer.is_none() {
            assert_eq!(error.detail.unwrap()["archive"], ARCHIVE);
        }
        #[cfg(unix)]
        let old = std::fs::metadata(path).unwrap();
        let bytes = std::fs::read(path).unwrap();
        let mut end = self.door().records(&self.reference).last().unwrap().1;
        if let Some((runner, journal)) = peer {
            let mut format = self.format.split('/');
            let harness = format.next().unwrap();
            let version = format.next().unwrap();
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
                Door::new(self.door().clone())
                    .discard(&self.reference)
                    .await
                    .unwrap(),
                end
            );
        }
        self.door().seal_for_move(RESTORE, &self.reference, end);
        self.abort_a_restore(source, end).await;
        // The driver asks this first, and brings the chat back only when nothing is in use here.
        assert_eq!(
            source
                .agent_data(busy_request(self.kind, self.wire_ref()))
                .await
                .unwrap(),
            json!({"refs":[{"state":"idle"}]})
        );
        let payload_reads = self.door().cut_payload_reads();
        for method in [
            "agent_data.diverged",
            "agent_data.import",
            "agent_data.activate",
        ] {
            if let Some(pause) = billing_pause.take_if(|_| method == "agent_data.activate") {
                self.check_return_billing(source, root, path, &bytes, RESTORE, pause)
                    .await;
                #[cfg(unix)]
                assert_ne!(std::fs::metadata(path).unwrap().ino(), old.ino());
                assert_ne!(std::fs::read(path).unwrap(), bytes);
                assert!(source.session(&self.reference).unwrap().is_none());
                continue;
            }
            let reply = self
                .return_step(source, method, RESTORE)
                .await
                .unwrap_or_else(|error| panic!("{method} refused: {error:?}"));
            if method == "agent_data.diverged" {
                assert_eq!(reply["refs"][0]["state"], "at_cut");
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
                self.door().cut_payload_reads(),
                payload_reads,
                "an equal cut was downloaded"
            );
        }
    }

    async fn check_return_billing(
        &self,
        runner: &Arc<Runner>,
        root: &std::path::Path,
        journal: &std::path::Path,
        old: &[u8],
        cut: &str,
        pause: ReturnBillingPause,
    ) {
        use std::{fs, io::Read};
        let harness = self.format.split('/').next().unwrap();
        let roots = root.join(harness).join("roots.json");
        let mut closed_file = fs::File::open(journal).unwrap();
        let activate = runner.agent_data(self.return_request("agent_data.activate", cut));
        tokio::pin!(activate);
        tokio::select! {
            result = &mut activate => panic!("activation finished before the cutoff pause: {result:?}"),
            reached = tokio::time::timeout(Duration::from_secs(20), pause.reached) => {
                reached.expect("return did not reach the billing cutoff pause")
                    .expect("billing cutoff hook was dropped before activation paused");
            }
        }
        let document: Value = serde_json::from_slice(&fs::read(&roots).unwrap()).unwrap();
        let entry = document["roots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["session_ref"] == self.reference)
            .unwrap();
        let cutoff = entry["imported_through_bytes"]
            .as_u64()
            .expect("the return billing cutoff must be on disk before replacement");
        // Claude Code may append shutdown bookkeeping to the closed file as it stops.
        // Compare with the still-open original, not the pre-stop snapshot.
        let mut closed = Vec::new();
        closed_file.read_to_end(&mut closed).unwrap();
        drop(closed_file);
        assert!(closed.starts_with(old));
        assert!(cutoff > closed.len() as u64);
        assert_eq!(
            fs::read(journal).unwrap(),
            closed,
            "the cutoff must precede replacement"
        );
        let store = runner.move_store_for_test();
        tokio::time::timeout(
            Duration::from_secs(2),
            tokio::task::spawn_blocking(move || store.with_conn_fenced(|_| Ok(()))),
        )
        .await
        .expect("the store writer was held at the billing cutoff pause")
        .unwrap()
        .unwrap();

        let saved = if harness == "pi" {
            // Exercise the file hosts' common replacement failure path on Pi.
            let saved = journal.with_extension("closed-for-test");
            fs::rename(journal, &saved).unwrap();
            fs::create_dir(journal).unwrap();
            Some(saved)
        } else {
            None
        };
        pause
            .resume
            .send(())
            .expect("billing cutoff hook stopped waiting");
        if let Some(saved) = saved {
            let error = activate.await.unwrap_err();
            assert!(
                error.message.contains("journal path is occupied"),
                "{error:?}"
            );
            assert_eq!(fs::read(&saved).unwrap(), closed);
            check_move_billing_root(&roots, harness, &self.reference, cutoff, false);

            fs::remove_dir(journal).unwrap();
            fs::rename(&saved, journal).unwrap();
        } else {
            activate.await.unwrap();
        }
        // Retry the failed replacement on Pi, or record the successful reply for sample output.
        self.return_step(runner, "agent_data.activate", cut)
            .await
            .unwrap();
        assert_eq!(fs::metadata(journal).unwrap().len(), cutoff);
        check_move_billing_root(&roots, harness, &self.reference, cutoff, false);
    }

    async fn append_return(
        &self,
        end: u64,
        kind: super::frame::Kind,
        history: &[u8],
        state: &[u8],
    ) -> u64 {
        append_return(self.door(), &self.reference, end, kind, history, state).await
    }

    pub(crate) fn door(&self) -> &Arc<StandInDoor> {
        &self.takeover.door
    }

    pub(crate) async fn export(
        source: &Arc<Runner>,
        reference: &str,
        name: Option<&str>,
        kind: &'static str,
        rebuild: bool,
    ) -> Self {
        Self::export_with_hosts(
            source,
            reference,
            name,
            kind,
            Arc::new(FileHosts("unknown".into())),
            rebuild,
        )
        .await
    }

    pub(crate) async fn export_with_hosts(
        source: &Arc<Runner>,
        reference: &str,
        name: Option<&str>,
        kind: &'static str,
        hosts: Arc<dyn Hosts>,
        rebuild: bool,
    ) -> Self {
        let first = (Takeover::new(), FILE_MOVE_CUT);
        Self::export_cut(source, reference, name, kind, hosts, rebuild, first).await
    }

    /// Move a chat on whose computer brought it back from the backup. Its stream in `door` goes
    /// on where the lost computer left it.
    pub(crate) async fn export_restored(
        source: &Arc<Runner>,
        reference: &str,
        kind: &'static str,
        door: Arc<StandInDoor>,
    ) -> Self {
        let hosts = Arc::new(FileHosts("unknown".into()));
        let onward = (Takeover::over(door), ONWARD_MOVE_CUT);
        Self::export_cut(source, reference, None, kind, hosts, true, onward).await
    }

    async fn export_cut(
        source: &Arc<Runner>,
        reference: &str,
        name: Option<&str>,
        kind: &'static str,
        hosts: Arc<dyn Hosts>,
        rebuild: bool,
        (takeover, move_cut): (Arc<Takeover>, &'static str),
    ) -> Self {
        let parts = Parts {
            store: source.move_store_for_test(),
            door: takeover.route(false),
            heads: Listed::new(source, &[reference]),
            hosts,
            pacing: Pacing::default(),
            // The module tells its producer so after a restore, which then compares its
            // cursors with the streams.
            restored: move_cut == ONWARD_MOVE_CUT,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        };
        let producer = super::producer::spawn(Parts {
            store: parts.store.clone(),
            door: parts.door.clone(),
            heads: parts.heads.clone(),
            hosts: parts.hosts.clone(),
            pacing: parts.pacing.clone(),
            stops: parts.stops.clone(),
            ..parts
        })
        .unwrap();
        source.set_move_cover(producer.cover.clone());
        let mut moved = Self {
            reference: reference.to_owned(),
            name: name.map(str::to_owned),
            kind,
            move_cut,
            format: String::new(),
            takeover,
            producer: Some(producer),
            restarted_source: None,
            cut: (0, Vec::new()),
            end: 0,
            source_admits: 0,
            rebuild,
        };
        let samples = moved.ordinary_samples();
        if !rebuild {
            samples
                .busy_idle(source, busy_request(kind, moved.wire_ref()))
                .await;
        }
        let prepare = samples
            .prepare(source, moved.request("agent_data.prepare"), "prepare")
            .await;
        assert_eq!(prepare["items"][0]["ref"], moved.wire_ref());
        assert_eq!(prepare["items"][0]["sessionRef"], reference);
        assert_eq!(
            prepare["items"][0]["stream"],
            format!("reserved:{}", crate::MODULE_ID)
        );
        // Seal with prepare's values before export, the strictest order Entorhinal may
        // use: prepare's end already includes the runner state, so export must answer
        // the same end without writing.
        moved.end = prepare["items"][0]["endOffset"].as_u64().unwrap();
        moved.format = prepare["items"][0]["format"].as_str().unwrap().to_owned();
        moved.takeover.seal(move_cut, reference, moved.end);
        let export = samples
            .call(source, moved.request("agent_data.export"), "export")
            .await
            .unwrap();
        assert_eq!(export["items"][0]["endOffset"], moved.end);
        assert_eq!(export["items"][0]["sessionRef"], reference);
        moved.cut = moved.takeover.door.stream(reference);
        assert_eq!(
            moved.cut.0 + moved.cut.1.len() as u64,
            moved.end,
            "export appended to the sealed stream"
        );
        samples.runner_state(&moved.cut, moved.end);
        moved.source_admits = moved.takeover.source_admits();
        let mut restarted_source = Driver::new(parts).unwrap();
        restarted_source.settle().await;
        assert_eq!(
            moved.takeover.source_admits(),
            moved.source_admits,
            "source attempted to admit after its cut"
        );
        moved.restarted_source = Some(restarted_source);
        moved
    }

    pub(crate) fn receiver_door(&self) -> Arc<dyn Transport> {
        self.takeover.accept();
        self.takeover.route(true)
    }

    pub(crate) async fn receive(
        &self,
        receiver: &Arc<Runner>,
        root: &std::path::Path,
        folder: &std::path::Path,
        host: crate::agent_data::receive::FileHost,
        target: &std::path::Path,
        primary: bool,
    ) {
        use crate::agent_data::receive::{test_root, Receiver, TestInventory};
        let (pi, claude_code) = file_host(host);
        receiver.set_move_receiver(
            Receiver::new(
                root,
                self.receiver_door(),
                Arc::new(TestInventory {
                    roots: vec![test_root(folder, "bound")],
                    resolves: "the-project",
                }),
                None,
            )
            .with_file_hosts(pi, claude_code),
        );
        let samples = self.samples(primary && !self.rebuild);
        // `describe` declares only the harnesses whose hosts this receiver runs.
        let described = samples
            .call(
                receiver,
                Request::decode("agent_data.describe", &json!({})).unwrap(),
                "describe",
            )
            .await
            .unwrap();
        assert_eq!(described["ref_kinds"], json!([self.kind]));
        assert_eq!(described["formats"]["writes"][self.kind], self.format);
        let reads = described["formats"]["reads"].as_array().unwrap();
        // Its own format, and for Claude Code those of the earlier versions beside it.
        assert_eq!(reads[0], json!(self.format));
        let imported = samples
            .call(receiver, self.request("agent_data.import"), "import")
            .await
            .unwrap();
        assert_eq!(imported["items"][0]["sessionRef"], self.reference);
        assert!(!target.exists(), "import touched the native host");
        samples
            .call(receiver, self.request("agent_data.activate"), "activate")
            .await
            .unwrap();
        assert!(
            receiver.session(&self.reference).unwrap().is_none(),
            "activate admitted a runner session"
        );
    }

    pub(crate) fn stop_source(&mut self) {
        // The first source route stays closed after handoff, even when a new cut returns.
        self.producer.take();
    }

    fn driver(&self, receiver: &Arc<Runner>, hosts: Arc<dyn Hosts>) -> Driver {
        Driver::new(Parts {
            store: receiver.move_store_for_test(),
            door: self.takeover.route(true),
            heads: Listed::new(receiver, &[&self.reference]),
            hosts,
            pacing: Pacing::default(),
            restored: false,
            naming: ContainerNaming::SessionRef,
            stops: Arc::new(|_| {}),
        })
        .unwrap()
    }

    /// Drop the entire producer before its first admit; only the activation transaction
    /// can carry the cursor into the next instance.
    pub(crate) async fn restart_receiver(&self, receiver: &Arc<Runner>) {
        let mut driver = self.driver(receiver, Arc::new(FileHosts("unknown".into())));
        driver.settle().await;
        assert_eq!(self.takeover.door.stream(&self.reference), self.cut);
        let seeded = driver
            .cursors()
            .load(&self.reference)
            .unwrap()
            .expect("activated cut cursor");
        assert_eq!(seeded.end, self.end);
    }

    /// Stream what the chat holds at the receiver behind the cut that brought it, and answer
    /// the door to the whole stream.
    pub(crate) async fn go_on(
        &self,
        receiver: &Arc<Runner>,
        hosts: Arc<dyn Hosts>,
    ) -> Arc<StandInDoor> {
        let mut driver = self.driver(receiver, hosts);
        for _ in 0..3 {
            receiver.note_agent_stream_change(&self.reference, super::Change::RunEnded);
            driver.settle().await;
        }
        assert_eq!(driver.stopped(&self.reference), None);
        self.takeover.door.clone()
    }

    pub(crate) async fn file_tail(&self, receiver: &Arc<Runner>) -> Vec<u8> {
        self.continued_frames(receiver, Arc::new(FileHosts("unknown".into())))
            .await
            .into_iter()
            .flat_map(|frame| {
                assert_eq!(frame.kind, super::frame::Kind::FileAppend);
                frame.payload
            })
            .collect()
    }

    pub(crate) async fn continued_frames(
        &self,
        receiver: &Arc<Runner>,
        hosts: Arc<dyn Hosts>,
    ) -> Vec<super::frame::Frame> {
        let mut driver = self.driver(receiver, hosts);
        let frames = self
            .frames_after_cut(&mut driver, &self.cut, self.end)
            .await;
        assert_eq!(
            self.takeover.source_admits(),
            self.source_admits,
            "source attempted to write after its cut"
        );
        frames
    }

    pub(crate) async fn returned_frames(
        &mut self,
        cut: &(u64, Vec<u8>),
        end: u64,
    ) -> Vec<super::frame::Frame> {
        self.takeover.accept_return();
        // Keep the task that saw the closed source, so a stale in-memory cursor
        // cannot be hidden by restarting the producer after activation.
        let mut driver = self.restarted_source.take().unwrap();
        self.frames_after_cut(&mut driver, cut, end).await
    }

    async fn frames_after_cut(
        &self,
        driver: &mut Driver,
        cut: &(u64, Vec<u8>),
        end: u64,
    ) -> Vec<super::frame::Frame> {
        driver.settle().await;
        assert_eq!(driver.stopped(&self.reference), None);
        let (floor, bytes) = self.takeover.door.stream(&self.reference);
        assert_eq!(floor, cut.0);
        let tail = bytes
            .strip_prefix(cut.1.as_slice())
            .expect("cut prefix changed");
        assert!(
            !tail.is_empty(),
            "the receiver did not append after the cut"
        );
        let admits = self.takeover.door.records(&self.reference);
        assert_eq!(
            admits.iter().find(|(_, after)| *after > end).unwrap().0,
            end
        );
        let cursor = driver.cursors().load(&self.reference).unwrap().unwrap();
        let door = Door::new(self.takeover.route(true));
        let digest = door.digest(&self.reference, None).await.unwrap();
        assert_eq!(cursor.end, digest.end);
        assert_eq!(
            super::hash::load(&cursor.hash).unwrap().hex(),
            digest.digest
        );
        let mut decoder = Decoder::new(end);
        let frames = decoder.feed(tail).unwrap();
        decoder.finish().unwrap();
        frames
    }
}

fn file_host(
    host: crate::agent_data::receive::FileHost,
) -> (
    Option<crate::agent_data::receive::FileHost>,
    Option<crate::agent_data::receive::FileHost>,
) {
    use crate::agent_data::receive::FileHost;
    match host {
        #[cfg(any(unix, windows))]
        FileHost::Pi(_) => (Some(host), None),
        FileHost::ClaudeCode(_) => (None, Some(host)),
        FileHost::Fixture { .. } => unreachable!("a real-host move requires a real host"),
    }
}

fn busy_request(kind: &str, reference: &str) -> Request {
    Request::decode(
        "agent_data.busy",
        &json!({"refs":[{"ref_kind":kind,"ref":reference}]}),
    )
    .unwrap()
}

pub(crate) async fn check_running_move(
    runner: &Arc<Runner>,
    kind: &str,
    reference: &str,
    run_id: &Value,
) {
    use cortexkit_role_agent_data::busy::reason_codes::RUN_ACTIVE;
    let samples = Samples::move_refs(
        kind,
        true,
        !cortexkit_role_agent_data::refs::is_session_ref(reference),
    );
    let busy = samples
        .call(runner, busy_request(kind, reference), "busy-running")
        .await
        .unwrap();
    assert_eq!(busy["refs"][0]["state"], "busy");
    assert_eq!(busy["refs"][0]["reason_code"], RUN_ACTIVE);
    assert_eq!(busy["refs"][0]["detail"], json!({"run_id": run_id}));
    let prepare = Request::decode(
        "agent_data.prepare",
        &json!({
            "cutId":"0987654321fedcba0987654321fedcba", "refs":[{"ref_kind":kind,"ref":reference}]
        }),
    )
    .unwrap();
    let refusal = samples
        .call(runner, prepare, "prepare-running")
        .await
        .unwrap_err();
    assert_eq!(refusal.code, RefusalCode::Busy);
    let detail = refusal.detail.unwrap();
    assert_eq!(detail["refs"][0]["reason_code"], RUN_ACTIVE);
    assert_eq!(detail["refs"][0]["ref"], reference);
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

pub(crate) use thalamus_harness_runner::agent_streams::producer::FileHosts;

/// The stand-in door whose cloud copy keeps up with every admit, the cursor store, and the
/// producer a round trip streams through.
pub(crate) struct Streaming {
    pub door: Arc<StandInDoor>,
    store: Arc<cortexkit_store::SqliteStore>,
    _ledger: crate::management::SharedLedger,
    _dir: tempfile::TempDir,
    heads: Arc<dyn StreamedHeads>,
    sessions: Vec<String>,
    driver: Option<Driver>,
}

/// The sessions a producer streams, as a restore asks for them too.
pub(crate) trait StreamedHeads: Heads + RestoreHeads {}
impl<T: Heads + RestoreHeads> StreamedHeads for T {}

/// One session that no runner has.
struct OneHead(Head);

#[async_trait::async_trait]
impl Heads for OneHead {
    async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
        Ok(vec![self.0.clone()])
    }
}

impl RestoreHeads for OneHead {
    fn head(&self, session_ref: &str) -> Option<Head> {
        (session_ref == self.0.session_ref).then(|| self.0.clone())
    }
}

impl Streaming {
    pub(crate) fn start(listed: Arc<Listed>, hosts: Arc<dyn Hosts>) -> Self {
        let sessions = listed.sessions.clone();
        Self::of(listed, sessions, hosts)
    }

    /// Stream one session that no runner has.
    pub(crate) fn of_head(head: Head, hosts: Arc<dyn Hosts>) -> Self {
        let sessions = vec![head.session_ref.clone()];
        Self::of(Arc::new(OneHead(head)), sessions, hosts)
    }

    fn of(heads: Arc<dyn StreamedHeads>, sessions: Vec<String>, hosts: Arc<dyn Hosts>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (store, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let door = Arc::new(StandInDoor::uploading());
        let driver = Driver::new(Parts {
            store: store.clone(),
            door: door.clone(),
            heads: heads.clone(),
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
            heads,
            sessions,
            driver: Some(driver),
        }
    }

    /// Stream everything the sessions' harness data holds now; no stream may stop.
    pub(crate) async fn settle(&mut self) {
        let driver = self.driver.as_mut().expect("the streams were stopped");
        driver.settle().await;
        for session in &self.sessions {
            assert_eq!(driver.stopped(session), None, "{session}'s stream stopped");
        }
    }

    pub(crate) fn note(&self, session: &str, change: super::Change) {
        super::note_change_for_test(&self.store, session, change);
    }

    /// Stop streaming: whatever the harness data gains from here on stays out of the
    /// streams.
    pub(crate) fn stop(&mut self) {
        self.driver = None;
    }

    /// What `session_ref`'s stream replays to, read from the door's floor.
    pub(crate) fn replay(&self, session_ref: &str) -> Replay {
        replay(&self.door, session_ref)
    }

    /// Rebuild `session_ref`'s missing harness data from its stream, as `restore-agents`
    /// has the module do: a dry run lists the session for a rebuild and changes nothing,
    /// the run rebuilds it, and a second dry run then finds it present.
    pub(crate) async fn restore(&self, session_ref: &str, opencode2: Option<Arc<dyn ImportHost>>) {
        self.restore_with(session_ref, opencode2, None).await;
    }

    /// [`Self::restore`], for a host that keeps each chat in a database of its own too.
    pub(crate) async fn restore_with(
        &self,
        session_ref: &str,
        opencode2: Option<Arc<dyn ImportHost>>,
        journals: Option<Arc<dyn super::journal::ChatFolders>>,
    ) {
        let restorer = Restorer {
            door: Door::new(self.door.clone() as Arc<dyn Transport>),
            cursors: Arc::new(Cursors::open(self.store.clone()).unwrap()),
            move_cursors: None,
            heads: self.heads.clone(),
            opencode2,
            journals,
            residence: Default::default(),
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

    // As on a computer that nobody set up cloud backup for.
    let door = Arc::new(StandInDoor::without_backup());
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

    let samples = Samples::new(ref_kind, true);
    let first = json!({"cutId":"fedcba9876543210fedcba9876543210", "refs":[{"ref_kind":ref_kind,"ref":reference}]});
    let first = |op| Request::decode(op, &first).unwrap();
    Samples::new(ref_kind, false)
        .prepare(runner, first("agent_data.prepare"), "prepare")
        .await;
    assert_eq!(
        samples
            .call(runner, first("agent_data.abort"), "abort-after-prepare")
            .await
            .unwrap(),
        json!({})
    );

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
        door.offsets(container).await.unwrap().durable_offset,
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
    // Prepare already wrote the runner state; export confirms the same end.
    assert_eq!(exported.end_offset, item.end_offset);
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
    // The aborted first cut's prepare left its frame; this cut's frame is the newest.
    let [_aborted, frame] = runner_frames.as_slice() else {
        panic!("expected the aborted cut's and this cut's runner_state frames")
    };
    assert_eq!(frame.end(), item.end_offset);
    assert_eq!(frame.payload, expected);

    assert_eq!(
        samples
            .call(runner, req("agent_data.abort"), "abort-after-export")
            .await
            .unwrap(),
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

/// What `session_ref`'s stream in `door` replays to, read from the oldest byte that the stream
/// still holds.
pub(crate) fn replay(door: &StandInDoor, session_ref: &str) -> Replay {
    let (floor, bytes) = door.stream(session_ref);
    let mut replay = Replay::default();
    let mut decoder = Decoder::new(floor);
    for frame in decoder.feed(&bytes).unwrap() {
        replay.apply(frame).unwrap();
    }
    decoder.finish().unwrap();
    replay
}

/// Agents and Projects, which knows none of the chats.
struct NoAgents;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RestoreStory {
    WasClosed,
    WasOpen,
}

struct RestoreResidence(bool);

#[async_trait::async_trait]
impl super::bring_back::Residence for RestoreResidence {
    async fn residence(&self, _: &str) -> Result<Value, super::door::DoorError> {
        Ok(if self.0 {
            json!({"state":"here"})
        } else {
            json!({"state":"elsewhere", "holder_name":"The other computer"})
        })
    }
}

pub(crate) async fn check_restored_chat(
    runner: &Arc<Runner>,
    binding: &crate::runner::Binding,
    door: &Arc<StandInDoor>,
    importer: Option<Arc<dyn ImportHost>>,
    story: RestoreStory,
) {
    use super::bring_back::Service;
    let reference = binding.session_ref().unwrap();
    let here = story == RestoreStory::WasClosed;
    if here {
        door.set_status(&reference, json!({"place":"this_computer", "inUse":true}));
    }
    let store = runner.move_store_for_test();
    let restorer = Restorer::new(store.clone(), door.clone(), runner, importer)
        .unwrap()
        .with_move_cursors(store.clone())
        .unwrap();
    let status = Box::pin(Service::check_one_for_test(
        store,
        door.clone(),
        Arc::new(RestoreResidence(here)),
        Arc::new(restorer),
        runner,
    ))
    .await;
    assert!(status.failed.is_none(), "{status:?}");
    assert_eq!(status.chats["checking"], 0);
    if !here {
        let body = json!({"method":"session.send", "params":{"prompt":"must not run", "send_id":"restored-held"}}).to_string();
        let refusal = Box::pin(runner.dispatch(binding, body.as_bytes()))
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "session_held_elsewhere");
        assert!(refusal.message.contains("The other computer"));
    }
}

#[async_trait::async_trait]
impl super::bring_back::Residence for NoAgents {
    async fn residence(&self, _: &str) -> Result<Value, super::door::DoorError> {
        Ok(json!({"state": "not_registered"}))
    }
}

/// The policy of a chat without an agent whose starter asks for a backup.
pub(crate) fn backed_up() -> Value {
    json!({"keep":"forever", "archive_after_days":0, "backup":true, "request_dumps":false})
}

/// The chat's harness data are gone and only the cloud holds its stream, as on a new
/// computer whose store came back from the backup. The chat refuses its callers, comes back
/// by itself, and serves them again.
pub(crate) async fn comes_back_by_itself(
    runner: &Arc<Runner>,
    binding: &crate::runner::Binding,
    door: &Arc<StandInDoor>,
    opencode2: Option<Arc<dyn ImportHost>>,
) {
    let reference = binding.session_ref().unwrap();
    let store = runner.move_store_for_test();
    door.keep_only_in_cloud(&reference);
    assert!(super::bring_back::prepare(&store, true).unwrap());
    runner.close_returning_for_test();
    let read = json!({"method":"session.read", "params":{}}).to_string();
    let refused = Box::pin(runner.dispatch(binding, read.as_bytes())).await;
    assert_eq!(refused.unwrap_err().code, "session_restoring");

    let restorer = Restorer::new(store.clone(), door.clone(), runner, opencode2)
        .unwrap()
        .with_move_cursors(store.clone())
        .unwrap();
    let service = super::bring_back::Service::start(
        store,
        door.clone(),
        Arc::new(NoAgents),
        Arc::new(restorer),
        runner,
    );
    let back = async {
        while runner.is_returning(&reference) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    if tokio::time::timeout(Duration::from_secs(120), back)
        .await
        .is_err()
    {
        panic!("not back: {:?}", service.status.lock().unwrap());
    }
}

/// The daemon of a computer that a person has just set up: the chat's scope isn't live until
/// somebody chooses its folder.
struct ChosenFolder {
    stamp: subc_protocol::scope::ScopeStamp,
    chosen: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl crate::scope_epochs::Describe for ChosenFolder {
    async fn describe(
        &self,
        _: &subc_protocol::Principal,
        _: &str,
    ) -> Result<crate::scope_epochs::Described, crate::scope_epochs::NoAnswer> {
        let chosen = self.chosen.load(std::sync::atomic::Ordering::SeqCst);
        Ok(crate::scope_epochs::Described {
            live: chosen.then(|| self.stamp.clone()),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    }
}

/// Copy the runner's store in `from` to the new computer's folder `to`, as its backup.
pub(crate) fn back_up_store(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    rusqlite::Connection::open(from.join("store.db"))
        .unwrap()
        .execute("VACUUM INTO ?1", [to.join("store.db").to_str().unwrap()])
        .unwrap();
}

/// When `THALAMUS_RETURNED_CHATS_OUTPUT` names a folder, keep there under `name` what the module
/// that counts usage reads of the computer whose data lies in `data`: the lists of chats and the
/// agent programs' own files. This module's stores aren't copied, as they can still be open here.
pub(crate) fn keep_for_billing(name: &str, data: &std::path::Path) {
    let Some(output) = std::env::var_os("THALAMUS_RETURNED_CHATS_OUTPUT") else {
        return;
    };
    let output = std::path::PathBuf::from(output).join(name);
    let mut folders: Vec<_> = [
        "claude-code",
        "opencode-sessions",
        "opencode2-server",
        "pi",
        "pi-sessions",
    ]
    .map(|folder| data.join(folder))
    .into();
    while let Some(folder) = folders.pop() {
        let Ok(files) = std::fs::read_dir(&folder) else {
            continue;
        };
        for file in files.map(Result::unwrap) {
            let path = file.path();
            if file.file_type().unwrap().is_dir() {
                folders.push(path);
                continue;
            }
            let read = file.file_name() == "roots.json"
                || [".jsonl", ".db", ".db-wal"]
                    .iter()
                    .any(|end| file.file_name().to_string_lossy().ends_with(end));
            if read {
                let to = output.join(path.strip_prefix(data).unwrap());
                std::fs::create_dir_all(to.parent().unwrap()).unwrap();
                std::fs::copy(&path, to).unwrap();
            }
        }
    }
    // The lists name whole paths, so a reader has to know where the data lay.
    std::fs::create_dir_all(&output).unwrap();
    std::fs::write(output.join("lay-in.txt"), data.to_str().unwrap()).unwrap();
}

/// Everything `session.read` serves of the chat: each message with its number and its id.
pub(crate) async fn whole_chat(
    runner: &Arc<Runner>,
    binding: &crate::runner::Binding,
) -> Vec<Value> {
    let read = json!({"method":"session.read", "params":{"from_ordinal":1, "limit":200}});
    let read = read.to_string();
    let page = Box::pin(runner.dispatch(binding, read.as_bytes()));
    let page: Value = serde_json::from_str(&page.await.unwrap()).unwrap();
    let kept = |entry: &Value| json!({"ordinal": entry["ordinal"], "mid": entry["mid"], "message": entry["message"]});
    let messages = page["messages"].as_array().unwrap();
    messages.iter().map(kept).collect()
}

/// What another computer than the chat's own brings the chat back with.
#[derive(Clone, Default)]
pub(crate) struct NewComputer {
    pub opencode2: Option<Arc<dyn ImportHost>>,
    pub journals: Option<Arc<dyn super::journal::ChatFolders>>,
}

/// `runner` is a new computer's, over the store in the backup of a computer whose user had
/// another home folder. The chat waits for its folder, which was `old_folder`; then the folder
/// of `binding` is chosen, and the chat comes back by itself. No run starts for it.
pub(crate) async fn comes_back_on_another_computer(
    runner: &Arc<Runner>,
    binding: &crate::runner::Binding,
    door: &Arc<StandInDoor>,
    new: &NewComputer,
    old_folder: &str,
) {
    let reference = binding.session_ref().unwrap();
    let daemon = Arc::new(ChosenFolder {
        stamp: binding.stamp.clone().unwrap(),
        chosen: Default::default(),
    });
    let folder = daemon.stamp.workdir.clone().unwrap();
    assert!(!std::path::Path::new(old_folder).exists());
    runner.daemon_upgrade.scopes.ask_through(daemon.clone());
    let store = runner.move_store_for_test();
    let runs = || -> i64 {
        let count = |conn: &rusqlite::Connection| {
            conn.query_row("SELECT count(*) FROM harness_runner_run", [], |row| {
                row.get(0)
            })
        };
        store.with_read(count).unwrap()
    };
    let before = runs();
    door.keep_only_in_cloud(&reference);
    let reads = door.calls("session.read");
    assert!(super::bring_back::prepare(&store, true).unwrap());
    runner.close_returning_for_test();
    // As the module's start does: what the restored store lost is repaired chat by chat, for a
    // chat without its data once these are back.
    crate::high_water::runner_state::settle_lost_sessions(
        &store,
        &crate::high_water::test_handle(&store),
        &mut crate::high_water::Transition(runner),
    )
    .unwrap();
    // The module's start recovers its sessions in the background while the chats are brought
    // back. A chat that comes back after that is recovered once it is there.
    tokio::spawn(runner.background_recovery());
    let restorer = Restorer::new(store.clone(), door.clone(), runner, new.opencode2.clone())
        .unwrap()
        .with_journals(new.journals.clone())
        .with_move_cursors(store.clone())
        .unwrap();
    let service = super::bring_back::Service::start(
        store.clone(),
        door.clone(),
        Arc::new(NoAgents),
        Arc::new(restorer),
        runner,
    );
    let ask = || async {
        let read = json!({"method":"session.read", "params":{}}).to_string();
        Box::pin(runner.dispatch(binding, read.as_bytes())).await
    };
    let waits = async {
        loop {
            let refused = ask().await.expect_err("the chat has no folder yet");
            assert_eq!(refused.code, "session_restoring");
            let detail = refused.detail.unwrap();
            if detail["reason"] == "needs_folder" {
                assert_eq!(detail["folder"], old_folder);
                return;
            }
            assert_eq!(detail["reason"], "restoring", "{detail}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), waits)
        .await
        .expect("the chat never waited for its folder");
    assert_eq!(door.calls("session.read"), reads, "nothing is downloaded");

    let chosen = &daemon.chosen;
    chosen.store(true, std::sync::atomic::Ordering::SeqCst);
    let back = async {
        while ask().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await
        }
    };
    if tokio::time::timeout(Duration::from_secs(120), back)
        .await
        .is_err()
    {
        panic!("not back: {:?}", service.status.lock().unwrap());
    }
    let record = runner.session(&reference).unwrap().unwrap();
    assert_eq!(record.project_root, folder);
    assert_eq!(record.launch.project_root, folder);
    assert_eq!(runs(), before, "no run starts for what came with the chat");
    let repaired = |conn: &rusqlite::Connection| {
        let left = "SELECT count(*) FROM high_water_affected WHERE subject=?1";
        conn.query_row(left, [&reference], |row| row.get::<_, i64>(0))
    };
    assert_eq!(store.with_read(repaired).unwrap(), 0);
    assert!(!std::path::Path::new(old_folder).exists());
}

/// The chat's entry in the list `manifest` of what is billed.
pub(crate) fn billed(manifest: &std::path::Path, reference: &str) -> Option<Value> {
    let document: Value = serde_json::from_slice(&std::fs::read(manifest).ok()?).unwrap();
    let mut entries = document["roots"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|root| {
            let shared = root["sessions"].as_array().into_iter().flatten();
            shared.chain([root])
        });
    entries
        .find(|entry| entry["session_ref"] == reference)
        .cloned()
}
