use crate::runner::import::app::request_digest;
use crate::runner::import::app::Install;
use crate::runner::import::app::Prepare;
use crate::runner::import::install::already_installed;
use crate::runner::import::install::claim;
use crate::runner::import::install::destination_exists;
use crate::runner::import::install::file_digest;
use crate::runner::import::install::host_unavailable;
use crate::runner::import::install::mark_prepared;
use crate::runner::import::install::needs_preparation;
use crate::runner::import::install::pi;
use crate::runner::import::install::prepare;
use crate::runner::import::install::prepared::{self as preparation, prepare_id};
use crate::runner::import::install::serve_from;
use crate::runner::import::install::Claim;
use crate::runner::import::install::Destination;
use crate::runner::import::install::Gate;
use crate::runner::import::install::Prepared;
use crate::runner::import::install::Reply;
use crate::runner::import::list::opencode2::list;
use crate::runner::move_hosts::MoveHosts;
use crate::runner::Refusal;
#[cfg(feature = "test-support")]
use crate::runner::Runner;
use crate::{
    management::OpenModel,
    runner::{
        host::ModelsUnknown,
        move_hosts::{
            BeforeImport, ClaudeJournalFormat, Conversion, NotConverted, OpenCodeMove, ScenarioCopy,
        },
        stand_in::{fixture_for, owner, Fixture, StandInSession},
        store::harness_content::ContentLocator,
    },
};
use cortexkit_role_compaction::part::PartBody;
use cortexkit_role_compaction::read::Entry;
use rusqlite::params;
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::json;
use serde_json::Value;
use sha2::Digest;
use sha2::Sha256;
use std::fs;
use std::fs::File;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use std::{
    io::Read,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio::sync::oneshot;
use uuid::Uuid;

pub(crate) const PI_ID: &str = "B41066F2-A457-4AF0-B448-84966AC0BAEB";
pub(crate) const OC_ID: &str = "ses_00000000000000000000000000000001";
const OC_MARKER_KEY: &str = "io.cortexkit.thalamus.import_id";

#[path = "prepare_opencode1_tests.rs"]
pub(crate) mod prepare_opencode1_tests;
#[path = "prepare_tests.rs"]
mod prepare_tests;

type SessionLookupPause = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Clone, Default)]
pub(crate) struct Hosts(Arc<HostState>);

#[derive(Default)]
pub(crate) struct HostState {
    posted: Mutex<Vec<String>>,
    destination: Mutex<Option<Value>>,
    destination_mids: Mutex<Vec<String>>,
    dropped_mid: Mutex<Option<String>>,
    post_reply: Mutex<Option<Value>>,
    lose_reply: AtomicBool,
    session_lookup_pause: Mutex<Option<SessionLookupPause>>,
    session_lookups: AtomicUsize,
    pub(crate) converter: Arc<prepare_opencode1_tests::Converter>,
}

impl std::ops::Deref for Hosts {
    type Target = HostState;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Hosts {
    #[cfg(feature = "test-support")]
    pub(crate) fn converting(converter: Arc<prepare_opencode1_tests::Converter>) -> Self {
        Self(Arc::new(HostState {
            converter,
            ..HostState::default()
        }))
    }
}

#[async_trait::async_trait]
impl MoveHosts for Hosts {
    fn has_opencode2(&self) -> bool {
        true
    }
    fn hydrate_opencode(&self, message: &str, parts: &[String]) -> Result<String, crate::Error> {
        crate::runner_assembly::test_move_hosts().hydrate_opencode(message, parts)
    }
    async fn opencode_session(&self, _: &str) -> Result<Option<Value>, Refusal> {
        self.session_lookups.fetch_add(1, Ordering::SeqCst);
        let pause = self.session_lookup_pause.lock().unwrap().take();
        if let Some((entered, resume)) = pause {
            entered.send(()).unwrap();
            resume.await.unwrap();
        }
        Ok(self.destination.lock().unwrap().clone())
    }
    async fn import_destination_has_rows(&self, native: &str) -> Result<bool, Refusal> {
        Ok(self
            .destination
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|info| info["id"] == native))
    }
    async fn delete_import_destination(&self, native: &str) -> Result<(), Refusal> {
        let mut destination = self.destination.lock().unwrap();
        if destination
            .as_ref()
            .is_some_and(|info| info["id"] == native)
        {
            *destination = None;
            self.destination_mids.lock().unwrap().clear();
        }
        Ok(())
    }
    async fn install_opencode(&self, mut body: File, bytes: u64) -> Result<Value, Refusal> {
        let mut json = String::new();
        body.read_to_string(&mut json).unwrap();
        assert_eq!(json.len() as u64, bytes);
        let body: Value = serde_json::from_str(&json).unwrap();
        let info = body["info"].clone();
        self.posted.lock().unwrap().push(json);
        let mut destination = self.destination.lock().unwrap();
        if destination.is_some() {
            return Err(host_unavailable("duplicate native id"));
        }
        *destination = Some(info.clone());
        let dropped = self.dropped_mid.lock().unwrap();
        *self.destination_mids.lock().unwrap() = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| match row["type"].as_str() {
                Some("compaction" | "idle" | "agent-switched") => false,
                Some("shell") => row["metadata"]["background"] != true,
                _ => true,
            })
            .map(|row| row["id"].as_str().unwrap())
            .filter(|mid| Some(*mid) != dropped.as_deref())
            .map(str::to_owned)
            .collect();
        if self.lose_reply.load(Ordering::SeqCst) {
            Err(host_unavailable("reply lost"))
        } else {
            Ok(self.post_reply.lock().unwrap().take().unwrap_or(info))
        }
    }
    fn verify_opencode_messages(
        &self,
        native: &str,
        expected: &crate::neutral::mapping::MessageRanges,
    ) -> Result<(), Refusal> {
        assert_eq!(
            self.destination.lock().unwrap().as_ref().unwrap()["id"],
            native
        );
        if self
            .destination_mids
            .lock()
            .unwrap()
            .iter()
            .ne(expected.iter().map(|(mid, _)| mid))
        {
            return Err(host_unavailable(
                "installed OpenCode 2 messages do not match the prepared session",
            ));
        }
        Ok(())
    }
    async fn convert_opencode(&self, conversion: Conversion) -> Result<PathBuf, NotConverted> {
        self.converter.convert(conversion).await
    }
    fn import_pi_path(&self, data: &Path, reference: &str) -> io::Result<PathBuf> {
        crate::runner_assembly::test_move_hosts().import_pi_path(data, reference)
    }

    fn import_pi_host_paths(
        &self,
        data: &Path,
        reference: &str,
    ) -> io::Result<crate::runner::host::PrivateHostPaths> {
        crate::runner_assembly::test_move_hosts().import_pi_host_paths(data, reference)
    }
    fn import_pi_rows(&self, path: &Path, native: &str) -> std::io::Result<Vec<Value>> {
        crate::runner_assembly::test_move_hosts().import_pi_rows(path, native)
    }
    fn pi_header(&self, path: &Path) -> std::io::Result<Option<Value>> {
        crate::runner_assembly::test_move_hosts().pi_header(path)
    }
    async fn opencode_limits(
        &self,
        _: &OpenModel,
        _: &str,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        unreachable!()
    }
    async fn import_opencode(
        &self,
        _: File,
        _: &OpenCodeMove<'_>,
        _: BeforeImport<'_>,
    ) -> Result<(), Refusal> {
        unreachable!()
    }
    async fn abort_opencode(&self, _: &OpenCodeMove<'_>) -> Result<(), Refusal> {
        unreachable!()
    }
    async fn copy_opencode_scenario(
        &self,
        _: Option<&ContentLocator>,
        _: &str,
    ) -> Result<ScenarioCopy, (&'static str, String)> {
        unreachable!()
    }
    fn opencode_default_agent(&self) -> &'static str {
        unreachable!()
    }
    fn claude_limits(&self, _: &OpenModel) -> Option<(u64, u64)> {
        unreachable!()
    }
    fn claude_session_file(&self, _: &Path, _: &Path, _: Uuid) -> PathBuf {
        unreachable!()
    }
    fn claude_journal_format(&self) -> ClaudeJournalFormat {
        unreachable!()
    }
    fn claude_message_hash(&self, _: &Value) -> String {
        unreachable!()
    }
    fn claude_transcript_message(&self, _: &str, _: &str, _: &Value, _: Option<u64>) -> Value {
        unreachable!()
    }
    fn claude_marker_text(&self, _: &str, _: u64) -> String {
        unreachable!()
    }
    fn claude_boundary_rows(&self, _: String) -> [String; 4] {
        unreachable!()
    }
    fn claude_model_tool_name<'a>(&self, _: &'a str) -> Option<&'a str> {
        unreachable!()
    }
    fn claude_has_model_reply(&self, _: &Path) -> Result<bool, String> {
        unreachable!()
    }
}

pub(crate) struct Rig {
    f: Fixture,
    location: PathBuf,
    hosts: Arc<Hosts>,
}

impl Rig {
    pub(crate) fn new() -> Self {
        Self::for_harness("opencode2")
    }

    pub(crate) fn for_harness(harness: &'static str) -> Self {
        let f = fixture_for(harness);
        f.runner.set_harness_move_root(f._dir.path().to_owned());
        Self {
            location: f._dir.path().join("opencode.db"),
            f,
            hosts: Arc::default(),
        }
    }

    pub(crate) fn root(&self) -> &Path {
        self.f._dir.path()
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn recording_source(&self) -> Connection {
        opencode_source(&self.location)
    }

    #[cfg(feature = "test-support")]
    pub(crate) fn runner(&self) -> &Runner {
        &self.f.runner
    }

    fn restart(&mut self) {
        self.f.restart();
        self.f.runner.set_harness_move_root(self.root().to_owned());
    }

    fn restart_with_import_hosts(&mut self) {
        self.f
            .restart_with_move_hosts(Box::new((*self.hosts).clone()));
        self.f.runner.set_harness_move_root(self.root().to_owned());
    }

    fn dest(&self, request: &Install) -> Destination {
        let source = serde_json::to_value(&request.source).unwrap();
        let count = self.f.store.with_read(|conn| conn.query_row(
            "SELECT COALESCE((SELECT deletions FROM thalamus_import_deletion WHERE harness=?1 AND session=?2),0)",
            (source["harness"].as_str().unwrap(), &request.source.session), |row| row.get::<_, i64>(0),
        )).unwrap();
        Destination::new(
            self.root(),
            request,
            &request_digest(request).unwrap(),
            count.try_into().unwrap(),
        )
    }

    pub(crate) async fn serve(&self, request: Install) -> Reply {
        self.serve_check(request, || {}).await
    }

    async fn serve_check(&self, request: Install, check: impl FnOnce() + Send + 'static) -> Reply {
        serve_from(
            &self.f.runner,
            request,
            Some(self.location.clone()),
            self.hosts.clone(),
            check,
        )
        .await
    }

    fn begin(&self, request: &Install) -> Claim {
        self.f
            .runner
            .store
            .write("", |tx| {
                claim(
                    tx.tx,
                    request,
                    &self.dest(request),
                    &request_digest(request).unwrap(),
                    self.f.runner.now(),
                )
            })
            .unwrap()
    }

    async fn stop_before_post(&self, call: Install) {
        let posts = self.hosts.posted.lock().unwrap().len();
        let _admission = self.f.runner.send_gate(&self.dest(&call).reference).await;
        // An install reaches the admission gate after sealing or taking the snapshot,
        // but before sending the POST. Drop its future there to model an interrupted install.
        let native = call.source.session.clone();
        let claimed = async {
            loop {
                let prepared = self
                    .f
                    .store
                    .with_read(|conn| {
                        conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM thalamus_import_claim
                         WHERE harness='opencode2' AND session=?1 AND phase='prepared')",
                            [&native],
                            |row| row.get::<_, bool>(0),
                        )
                    })
                    .unwrap();
                if prepared {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = self.serve(call) => panic!("install returned before the gate: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), claimed) => result.unwrap(),
        }
        assert_eq!(self.hosts.posted.lock().unwrap().len(), posts);
    }

    fn prepare(
        &self,
        request: &Install,
        before_check: impl FnOnce(),
    ) -> Result<(Prepared, Value), Refusal> {
        prepare(
            self.hosts.as_ref(),
            &self.dest(request),
            self.root(),
            Some(&self.location),
            &request.source.session,
            request.tag_floor,
            before_check,
        )
    }

    /// Import an OpenCode 2 chat as Prefrontal does: `import.prepare` (see [`oc_prepare`]),
    /// then `import.install` of that preparation keyed `key`. A refused preparation is the
    /// answer. A retry replays the stored preparation and then retries the install.
    async fn serve_prepared(&self, native: &str, key: &str) -> Reply {
        self.serve_prepared_check(native, key, || {}).await
    }

    /// [`Self::serve_prepared`], running `check` just before the preparation checks
    /// the source again.
    async fn serve_prepared_check(
        &self,
        native: &str,
        key: &str,
        check: impl FnOnce() + Send + 'static,
    ) -> Reply {
        self.serve_prepare(oc_prepare(native, key), check).await?;
        self.serve(oc_install(native, key)).await
    }

    /// Serve `import.prepare` from this rig's source and hosts, running `check` just
    /// before the source is checked again.
    pub(crate) async fn serve_prepare(
        &self,
        request: Prepare,
        check: impl FnOnce() + Send + 'static,
    ) -> Reply {
        preparation::serve_from(
            &self.f.runner,
            request,
            Some(self.location.clone()),
            self.hosts.clone(),
            check,
        )
        .await
    }

    /// Take the claim that an earlier build's OpenCode 2 install without a preparation
    /// took before it read the source.
    fn claim_direct(&self, key: &str) -> Install {
        let call = request("opencode2", OC_ID, key);
        let dest = self.dest(&call);
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO thalamus_import_claim
                     (harness, session, request_key, request_digest, session_ref_new, phase)
                     VALUES ('opencode2', ?1, ?2, ?3, ?4, 'claimed')",
                    params![OC_ID, key, request_digest(&call).unwrap(), dest.reference],
                )
            })
            .unwrap();
        call
    }

    /// Leave what an earlier build's OpenCode 2 install without a preparation left once it
    /// had sealed the chat, before it sent the chat to OpenCode.
    fn seal_direct(&self, key: &str) -> Destination {
        let call = self.claim_direct(key);
        let (prepared, fingerprint) = self.prepare(&call, || {}).unwrap();
        mark_prepared(&self.f.runner, &call, &prepared.digests, &fingerprint).unwrap();
        self.dest(&call)
    }

    fn install_receipts(&self) -> i64 {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM thalamus_import_receipt WHERE op='import.install'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap()
    }

    fn pi_destination(&self, request: &Install) -> PathBuf {
        self.hosts
            .import_pi_path(self.root(), &self.dest(request).reference)
            .unwrap()
    }

    fn receipts(&self) -> i64 {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row("SELECT count(*) FROM thalamus_import_receipt", [], |row| {
                    row.get(0)
                })
            })
            .unwrap()
    }

    pub(crate) fn pi_source(&mut self, rows: &[Value]) -> PathBuf {
        self.location = self.root().join("sessions");
        let project = self.location.join("project");
        fs::create_dir_all(&project).unwrap();
        let path = project.join("journal.jsonl");
        let header = json!({"type":"session", "version":3, "id":PI_ID, "cwd":"/work", "timestamp":"2026-01-01T00:00:00Z"});
        let text: String = std::iter::once(&header)
            .chain(rows)
            .map(|row| format!("{row}\n"))
            .collect();
        fs::write(&path, text).unwrap();
        path
    }

    /// Install an empty view of the chat that `request` imported, start the chat and return its
    /// binding with the plan that it started with.
    async fn start_imported(
        &self,
        request: &Install,
        reply: &Value,
        key: &str,
    ) -> (crate::runner::Binding, Value) {
        let dest = self.dest(request);
        self.f.host.compaction.store(true, Ordering::SeqCst);
        *self.f.host.limits.lock().unwrap() = Some((100_000, Some(10_000)));
        let binding = self.imported_binding(reply);
        let (model, provider) = if dest.harness == "pi" {
            ("claude-sonnet-5", "anthropic")
        } else {
            ("gpt-5.4", "openai")
        };

        self.install_empty_view(&binding, reply, key).await;
        let mut plan = crate::runner::tests::worker_plan();
        plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
        self.f
            .call(
                &binding,
                "harness.host_start",
                json!({
                    "send_id":"start", "plan":plan, "model":{"provider":provider,"model":model},
                }),
            )
            .await
            .unwrap();
        (binding, plan)
    }

    async fn install_empty_view(&self, binding: &crate::runner::Binding, reply: &Value, key: &str) {
        use cortexkit_role_compaction::view::View;

        let action = json!({"method":"import.install_view", "params":{
            "request_key":key, "session_id_new":binding.identity.session,
            "view":View::seal(1, Vec::new()), "tag_checkpoint":reply["installed"]["tag_highest"],
        }});
        let action =
            crate::runner::import::app::decode(&serde_json::to_vec(&action).unwrap()).unwrap();
        crate::runner::import::app::serve(&self.f.runner, action, false)
            .await
            .unwrap();
    }

    fn imported_binding(&self, reply: &Value) -> crate::runner::Binding {
        let mut binding = owner();
        let installed = &reply["installed"];
        binding.identity.harness = installed["harness"].as_str().unwrap().into();
        binding.identity.session = installed["session_id_new"].as_str().unwrap().into();
        binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
        let folder: String = self
            .f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT folder FROM thalamus_import_installed WHERE session_ref_new=?1",
                    [installed["session_ref_new"].as_str().unwrap()],
                    |row| row.get(0),
                )
            })
            .unwrap();
        binding.set_folder(&folder);
        binding
    }

    /// Adopt the started chat and let its owner delete it. The stand-in host leaves Pi's
    /// journal, which a real one deletes.
    async fn delete_imported(&self, binding: &crate::runner::Binding, plan: Value) -> Value {
        self.f
            .call(
                binding,
                "session.adopt",
                json!({"send_id":"adopt","plan":plan}),
            )
            .await
            .unwrap();
        let deleted = self
            .f
            .call(binding, "session.release", json!({}))
            .await
            .unwrap();
        let reference = binding.session_ref().unwrap();
        let record = self.f.runner.session(&reference).unwrap().unwrap();
        assert!(self
            .f
            .runner
            .cleanup_complete(&reference, &record.lineage)
            .unwrap());
        if binding.identity.harness == "pi" {
            fs::remove_file(self.hosts.import_pi_path(self.root(), &reference).unwrap()).unwrap();
        }
        deleted
    }

    /// How many files below `imports/` hold `text`, and how many records say that a chat is
    /// installed.
    fn left_of_imports(&self, text: &str) -> (usize, i64) {
        fn holding(folder: &Path, text: &str) -> usize {
            fs::read_dir(folder)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .map(|path| match path.is_dir() {
                    true => holding(&path, text),
                    false => String::from_utf8_lossy(&fs::read(&path).unwrap())
                        .contains(text)
                        .into(),
                })
                .sum()
        }
        let records = self
            .f
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT (SELECT count(*) FROM thalamus_import_installed)
                          + (SELECT count(*) FROM thalamus_import_range)
                          + (SELECT count(*) FROM thalamus_import_claim)",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        (holding(&self.root().join("imports"), text), records)
    }

    /// Old native rows can still be present when the runner believes a deletion is complete.
    async fn assert_opencode_reimport(&mut self, source: &str, first_call: &Install, first: Value) {
        assert_eq!(first["installed"]["session_id_new"], source);
        let (binding, plan) = self.start_imported(first_call, &first, "first-view").await;
        self.delete_imported(&binding, plan).await;
        assert_eq!(self.left_of_imports("").1, 0);
        assert!(self.hosts.destination.lock().unwrap().is_some());
        let prepare_call = || oc_prepare(source, "again");
        let receipts = self.receipts();
        let refused = self.serve_prepare(prepare_call(), || {}).await.unwrap_err();
        assert_eq!(refused.code, "busy");
        assert_eq!(
            refused.message,
            "the deleted chat is still being removed; try again in a few minutes"
        );
        assert_eq!(self.receipts(), receipts);
        assert_eq!(self.hosts.posted.lock().unwrap().len(), 1);
        self.hosts.destination.lock().unwrap().take();
        self.hosts.destination_mids.lock().unwrap().clear();

        loop {
            let reply = self.serve_prepare(prepare_call(), || {}).await.unwrap();
            if reply["state"] != "running" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let again = || oc_install(source, "again");
        self.stop_before_post(again()).await;
        self.restart();
        let second = self.serve(again()).await.unwrap();
        assert_ne!(
            second["installed"]["session_ref_new"],
            first["installed"]["session_ref_new"]
        );
        assert_eq!(second["installed"]["native_session"], source);
        assert_eq!(
            second["installed"]["tag_highest"],
            first["installed"]["tag_highest"]
        );
        assert_eq!(
            second["installed"]["list"]["sha256"],
            first["installed"]["list"]["sha256"]
        );
        assert_eq!(self.serve(again()).await.unwrap(), second);
        self.restart();
        assert_eq!(self.serve(again()).await.unwrap(), second);

        let (first_body, second_body): (Value, Value) = {
            let posts = self.hosts.posted.lock().unwrap();
            assert_eq!(posts.len(), 2);
            (
                serde_json::from_str(&posts[0]).unwrap(),
                serde_json::from_str(&posts[1]).unwrap(),
            )
        };
        assert_eq!(first_body["info"]["id"], source);
        assert_eq!(
            second_body["info"]["id"],
            second["installed"]["session_id_new"]
        );
        assert_eq!(first_body["messages"], second_body["messages"]);

        self.restart_with_import_hosts();
        let second_binding = self.imported_binding(&second);
        assert_eq!(
            self.f
                .call(&second_binding, "session.release", json!({}))
                .await
                .unwrap(),
            json!({"state":"released"})
        );
        assert!(self.hosts.destination.lock().unwrap().is_none());
        // A restored OpenCode store may contain the first copy, not the most recent one.
        *self.hosts.destination.lock().unwrap() = Some(first_body["info"].clone());
        let refused = self
            .serve_prepare(oc_prepare(source, "third"), || {})
            .await
            .unwrap_err();
        assert_eq!(refused.code, "busy");
        self.hosts.destination.lock().unwrap().take();
        let third = loop {
            let reply = self
                .serve_prepare(oc_prepare(source, "third"), || {})
                .await
                .unwrap();
            if reply["state"] != "running" {
                break self.serve(oc_install(source, "third")).await.unwrap();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        for earlier in [&first, &second] {
            assert_ne!(
                third["installed"]["session_ref_new"],
                earlier["installed"]["session_ref_new"]
            );
            assert_eq!(
                third["installed"]["list"]["sha256"],
                earlier["installed"]["list"]["sha256"]
            );
        }
    }

    async fn assert_served_parts(&self, request: &Install, reply: &Value, rows: Vec<Value>) {
        use cortexkit_role_compaction::read::{Detail, ReadRequest, Select};

        let dest = self.dest(request);
        let list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
        let sealed: Vec<Entry> =
            serde_json::from_slice(&fs::read(dest.entries()).unwrap()).unwrap();
        self.f.host.sessions.lock().unwrap().insert(
            "installed host history".into(),
            StandInSession {
                native: request.source.session.clone(),
                rows,
                ..StandInSession::default()
            },
        );
        let (mut binding, _) = self.start_imported(request, reply, "view").await;

        binding.principal = Some(subc_protocol::Principal::Reserved {
            module_id: "magic-context".into(),
        });
        binding.role_versions = Some([("compaction-runner".into(), "v1".into())].into());
        let select = ReadRequest::new(
            Select::After {
                after_ordinal: None,
                limit: Some(50),
            },
            Detail::Full,
        );
        let reply = self
            .f
            .call(
                &binding,
                "session.entries",
                serde_json::to_value(select).unwrap(),
            )
            .await
            .unwrap();
        let served: Vec<Entry> = serde_json::from_value(reply["entries"].clone()).unwrap();

        let messages = list["messages"].as_array().unwrap();
        assert_eq!(messages.len(), served.len());
        assert_eq!(messages.len(), sealed.len());
        for ((row, entry), sealed) in messages.iter().zip(served).zip(sealed) {
            assert_eq!(row["entry"], entry.ordinal);
            assert_eq!(row["mid"], entry.mid);
            let parts = row["parts"].as_array().unwrap();
            assert_eq!(parts.len(), entry.parts.len(), "{}", entry.mid);
            assert_eq!(parts.len(), sealed.parts.len(), "{}", entry.mid);
            let mut tags = Vec::new();
            for (index, ((descriptor, part), sealed)) in
                parts.iter().zip(entry.parts).zip(sealed.parts).enumerate()
            {
                assert_eq!(part.id, sealed.id, "{} part {index}", entry.mid);
                assert_eq!(part.digest, sealed.digest, "{} part {index}", entry.mid);
                assert_eq!(descriptor["edit_id"], part.id, "{} part {index}", entry.mid);
                assert_eq!(
                    descriptor["digest"],
                    json!(part.digest),
                    "{} part {index}",
                    entry.mid
                );
                let kind = match part.body {
                    PartBody::Text { .. } => "text",
                    PartBody::Reasoning { .. } => "reasoning",
                    PartBody::File(_) => "file",
                    PartBody::Tool(tool) => {
                        assert_eq!(descriptor["call_id"], tool.call_id);
                        "tool_call"
                    }
                    _ => panic!("unexpected fixture part kind"),
                };
                assert_eq!(descriptor["kind"], kind, "{} part {index}", entry.mid);
                if let Some(number) = part.tag {
                    tags.push(json!({"part":index,"number":number}));
                }
            }
            assert_eq!(row["numbers"], json!(tags), "{}", entry.mid);
        }
    }
}

// The part parity tests compare edit targets to served entries independently of
// these assertions about the draft positions and the rest of the list shape.
fn without_edit_targets(mut rows: Value) -> Value {
    for row in rows.as_array_mut().unwrap() {
        for part in row["parts"].as_array_mut().unwrap() {
            let part = part.as_object_mut().unwrap();
            part.remove("edit_id");
            part.remove("digest");
        }
    }
    rows
}

fn request(harness: &str, native: &str, key: &str) -> Install {
    serde_json::from_value(json!({"request_key":key,"import_id":"test-import",
        "source":{"harness":harness,"session":native},"tag_floor":41}))
    .unwrap()
}

/// The preparation of the OpenCode 2 chat `native` for the install keyed `key`.
fn oc_prepare(native: &str, key: &str) -> Prepare {
    serde_json::from_value(
        json!({"request_key":format!("{key}-prepare"),"import_id":"test-import",
        "source":{"harness":"opencode2","session":native},"tag_floor":41}),
    )
    .unwrap()
}

/// The install keyed `key` of the preparation that [`oc_prepare`] makes.
fn oc_install(native: &str, key: &str) -> Install {
    let mut install = request("opencode2", native, key);
    install.prepare_id = Some(prepare_id(
        &request_digest(&oc_prepare(native, key)).unwrap(),
    ));
    install
}

fn pi_row(id: &str, parent: Option<&str>) -> Value {
    json!({"type":"message","id":id,"parentId":parent,"timestamp":"2026-01-01T00:00:00Z",
           "message":{"role":"user","timestamp":1,"content":[{"type":"text","text":id}]}})
}

fn append_pi(path: &Path, row: Value) {
    let mut file = File::options().append(true).open(path).unwrap();
    writeln!(file, "{row}").unwrap();
}

pub(crate) fn pi_ordinal_rows() -> [Value; 6] {
    let stamp = "2026-01-01T00:00:00Z";
    [
        json!({"type":"message","id":"sample-user","parentId":null,"timestamp":stamp,
               "message":{"role":"user","content":"Read the example."}}),
        json!({"type":"message","id":"sample-answer","parentId":"sample-user","timestamp":stamp,
        "message":{"role":"assistant","content":[
            {"type":"thinking","thinking":"Consider the example."},
            {"type":"text","text":"The example starts with a heading."},
            {"type":"text","text":"A paragraph follows."}
        ]}}),
        json!({"type":"message","id":"sample-image","parentId":"sample-answer","timestamp":stamp,
        "message":{"role":"user","content":[
            {"type":"image","mimeType":"image/png","data":"YQ=="},
            {"type":"text","text":"Describe this example image."}
        ]}}),
        json!({"type":"message","id":"sample-gap","parentId":"sample-image","timestamp":stamp,
        "message":{"role":"assistant","content":[
            {"type":"thinking","thinking":"Consider the image."},
            {"type":"text","text":"An example caption."},
            {"type":"text","text":""},
            {"type":"text","text":"An example credit."}
        ]}}),
        json!({"type":"branch_summary","id":"sample-summary","parentId":"sample-gap","timestamp":stamp,
               "fromId":"sample-answer","summary":"Earlier example discussion."}),
        json!({"type":"custom_message","customType":"example","id":"sample-custom",
               "parentId":"sample-summary","timestamp":stamp,"content":"Example custom message.", "display":true}),
    ]
}

/// The module's start keeps the folder of a chat that waits for its first start. Nothing else
/// says so: such a chat has no record of a session yet.
#[tokio::test]
async fn an_imported_pi_chat_waits_until_its_first_start() {
    let mut rig = Rig::for_harness("pi");
    rig.pi_source(&pi_ordinal_rows());
    let call = || request("pi", PI_ID, "waits-for-its-start");
    let reply = rig.serve(call()).await.unwrap();
    let waiting = |rig: &Rig| {
        let folder = |key: &str| Ok(Path::new("/chats").join(key));
        rig.f.runner.unstarted_pi_folders(folder).unwrap()
    };
    let reference = rig.imported_binding(&reply).session_ref().unwrap();
    assert_eq!(waiting(&rig), [Path::new("/chats").join(&reference)]);
    rig.start_imported(&call(), &reply, "waits-for-its-start")
        .await;
    assert_eq!(waiting(&rig), Vec::<PathBuf>::new());
}

async fn pi_ordinal_parts(mid: &str) -> Value {
    let mut rig = Rig::for_harness("pi");
    rig.pi_source(&pi_ordinal_rows());
    let call = request("pi", PI_ID, "install-text-ordinals");
    let dest = rig.dest(&call);
    rig.serve(call).await.unwrap();
    let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
    let mut rows = without_edit_targets(list["messages"].take());
    rows.as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["mid"] == mid)
        .unwrap()["parts"]
        .take()
}

#[tokio::test]
async fn import_install_pi_text_ordinals_skip_thinking() {
    assert_eq!(
        pi_ordinal_parts("sample-answer").await,
        json!([
            {"part":"sample-answer:0","kind":"reasoning"},
            {"part":"sample-answer:1","kind":"text","text_ordinal":0},
            {"part":"sample-answer:2","kind":"text","text_ordinal":1}
        ])
    );
}

#[tokio::test]
async fn import_install_pi_text_ordinals_skip_images() {
    assert_eq!(
        pi_ordinal_parts("sample-image").await,
        json!([
            {"part":"sample-image:0","kind":"file"},
            {"part":"sample-image:1","kind":"text","text_ordinal":0}
        ])
    );
}

#[tokio::test]
async fn import_install_pi_text_ordinals_accept_plain_strings() {
    assert_eq!(
        pi_ordinal_parts("sample-user").await,
        json!([{"part":"sample-user:0","kind":"text","text_ordinal":0}])
    );
}

#[tokio::test]
async fn import_install_pi_text_ordinals_count_omitted_empty_text() {
    assert_eq!(
        pi_ordinal_parts("sample-gap").await,
        json!([
            {"part":"sample-gap:0","kind":"reasoning"},
            {"part":"sample-gap:1","kind":"text","text_ordinal":0},
            {"part":"sample-gap:3","kind":"text","text_ordinal":2}
        ])
    );
}

#[tokio::test]
async fn import_install_pi_text_ordinals_exclude_branch_summaries() {
    assert_eq!(
        pi_ordinal_parts("sample-summary").await,
        json!([{"part":"sample-summary:0","kind":"text"}])
    );
}

#[tokio::test]
async fn import_install_pi_text_ordinals_exclude_custom_messages() {
    assert_eq!(
        pi_ordinal_parts("sample-custom").await,
        json!([{"part":"sample-custom:0","kind":"text"}])
    );
}

#[tokio::test]
async fn import_install_pi_list_parts_match_served_entries() {
    let mut rig = Rig::for_harness("pi");
    let stamp = "2026-01-01T00:00:00Z";
    rig.pi_source(&[
        pi_row("u1", None),
        json!({"type":"message","id":"a1","parentId":"u1","timestamp":stamp,
               "message":{"role":"assistant","content":[
                   {"type":"thinking","thinking":"fixture reasoning","thinkingSignature":"fixture signature"},
                   {"type":"text","text":""},
                   {"type":"toolCall","id":"call_read","name":"read","arguments":{}},
                   {"type":"text","text":"fixture answer"}
               ]}}),
        json!({"type":"message","id":"r1","parentId":"a1","timestamp":stamp,
               "message":{"role":"toolResult","toolCallId":"call_read","content":[
                   {"type":"text","text":"fixture result"}
               ]}}),
        json!({"type":"message","id":"r2","parentId":"r1","timestamp":stamp,
               "message":{"role":"toolResult","content":[
                   {"type":"text","text":"unmatched result"}
               ]}}),
        json!({"type":"compaction","id":"c1","parentId":"r2","timestamp":stamp,
               "firstKeptEntryId":"u1","summary":"fixture compaction","tokensBefore":100}),
    ]);
    let call = || request("pi", PI_ID, "install-parts");
    let dest = rig.dest(&call());
    let reply = rig.serve(call()).await.unwrap();
    let bytes = fs::read(dest.list()).unwrap();
    let mut list: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        without_edit_targets(list["messages"].take()),
        json!([
            {"entry":1,"mid":"u1","source_mid":"u1","pi":{"type":"message","role":"user"},
             "numbers":[{"part":0,"number":42}],"parts":[{"part":"u1:0","kind":"text","text_ordinal":0}]},
            {"entry":2,"mid":"a1","source_mid":"a1","pi":{"type":"message","role":"assistant"},
             "numbers":[{"part":1,"number":43},{"part":2,"number":44}],"parts":[
                {"part":"a1:0","kind":"reasoning","signed":true},
                {"part":"a1:2","kind":"tool_call","call_id":"call_read"},
                {"part":"a1:3","kind":"text","text_ordinal":1}],"source_parts":[0,2,3]},
            {"entry":3,"mid":"r1","source_mid":"r1",
             "pi":{"type":"message","role":"toolResult","has_tool_call_id":true},
             "numbers":[],"parts":[],"source_parts":[]},
            {"entry":4,"mid":"r2","source_mid":"r2","pi":{"type":"message","role":"toolResult"},
             "numbers":[],"parts":[],"source_parts":[]},
        ])
    );
    assert_eq!(list["newest"], json!({"entry":4,"mid":"r2"}));
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains(concat!(
        r#""source_mid":"u1","pi":{"type":"message","role":"user"},"numbers":[{"number":42,"part":0}],"parts":"#,
        r#"[{"part":"u1:0","kind":"text","text_ordinal":0,"edit_id":"#,
    )));
    let rows = rig
        .hosts
        .import_pi_rows(&rig.pi_destination(&call()), PI_ID)
        .unwrap();
    rig.assert_served_parts(&call(), &reply, rows).await;
}

#[tokio::test]
async fn import_install_pi_preserves_bytes_and_stages_only_the_line() {
    let mut rig = Rig::new();
    let journal = rig.pi_source(&[
        pi_row("first", None),
        pi_row("abandoned", Some("first")),
        json!({"type":"context_edit","id":"edit","parentId":"first","targetId":"first",
            "timestamp":"2026-01-01T00:00:00Z", "replacement":{"content":[
                {"type":"text","text":"edited"},{"type":"text","text":"second part"}]}}),
    ]);
    let call = || request("pi", PI_ID, "install");
    let dest = rig.dest(&call());
    let reply = rig.serve(call()).await.unwrap();
    assert_eq!(
        reply["installed"]["session_id_new"],
        "ses_b41066f2a4574af0b44884966ac0baeb"
    );
    assert_eq!(reply["installed"]["native_session"], PI_ID);
    assert_eq!(reply["installed"]["tag_highest"], 43);
    assert_eq!(
        fs::read(rig.pi_destination(&call())).unwrap(),
        fs::read(journal).unwrap()
    );
    assert!(!dest.staging.exists());
    let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
    list["messages"] = without_edit_targets(list["messages"].take());
    assert_eq!(
        list,
        json!({"source_runner_entries":false,"tag_floor":41,
        "messages":[{"entry":1,"mid":"first","source_mid":"first",
                     "pi":{"type":"message","role":"user"},
                     "numbers":[{"part":0,"number":42},{"part":1,"number":43}],
                     "parts":[{"part":"first:0","kind":"text","text_ordinal":0},
                              {"part":"first:1","kind":"text","text_ordinal":1}]}],
        "newest":{"entry":1,"mid":"first"}})
    );
    let (sha, bytes) = file_digest(&dest.list()).unwrap();
    assert_eq!(reply["installed"]["list"]["sha256"], sha);
    assert_eq!(reply["installed"]["list"]["bytes"], bytes);
    let mut entries: Vec<cortexkit_role_compaction::read::Entry> =
        serde_json::from_slice(&fs::read(dest.entries()).unwrap()).unwrap();
    assert!(entries
        .iter()
        .flat_map(|entry| &entry.parts)
        .all(|part| part.tag.is_none()));
    crate::neutral::number(41, &mut entries);
    assert_eq!(
        entries[0]
            .parts
            .iter()
            .map(|part| part.tag)
            .collect::<Vec<_>>(),
        [Some(42), Some(43)]
    );
    rig.f
        .store
        .with_read(|conn| {
            let snapshot: Vec<u8> = conn.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&dest.reference],
                |row| row.get(0),
            )?;
            let snapshot: Value = serde_json::from_slice(&snapshot).unwrap();
            assert!(snapshot["session"]["lineage"]
                .as_str()
                .unwrap()
                .starts_with("lin_move_"));
            let tables = snapshot["tables"].as_object().unwrap();
            assert_eq!(tables.len(), 3);
            assert!(tables.contains_key("harness_runner_lineage"));
            assert!(tables.contains_key("harness_runner_window"));
            let table = &tables["runner_compaction_session"];
            let column = table["columns"]
                .as_array()
                .unwrap()
                .iter()
                .position(|name| name == "views")
                .unwrap();
            let views: Value =
                serde_json::from_str(table["rows"][0][column].as_str().unwrap()).unwrap();
            assert!(views["moved"].is_null());
            assert!(views["translated_seed"].is_null());
            let intent: i64 =
                conn.query_row("SELECT count(*) FROM runner_move_reply", [], |row| {
                    row.get(0)
                })?;
            assert_eq!(intent, 0);
            let range = conn.query_row(
                "SELECT mid,low,high FROM thalamus_import_range WHERE session_ref_new=?1",
                [&dest.reference],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )?;
            assert_eq!(range, ("first".into(), 42, 43));
            Ok(())
        })
        .unwrap();
    rig.restart();
    assert_eq!(
        serde_json::to_vec(&rig.serve(call()).await.unwrap()).unwrap(),
        serde_json::to_vec(&reply).unwrap()
    );
}

const PRIVATE: &str = "a sentence that goes with its chat";

fn private_row() -> Value {
    let mut row = pi_row("first", None);
    row["message"]["content"][0]["text"] = json!(PRIVATE);
    row
}

#[tokio::test]
async fn import_install_pi_takes_a_deleted_chat_again_and_keeps_none_of_its_text() {
    let mut rig = Rig::for_harness("pi");
    let journal = rig.pi_source(&[private_row()]);
    let first = request("pi", PI_ID, "install-first");
    let original_list = rig.dest(&first).list();
    let reply = rig
        .serve(request("pi", PI_ID, "install-first"))
        .await
        .unwrap();
    let (binding, plan) = rig.start_imported(&first, &reply, "view-first").await;
    let list = fs::read(&original_list).unwrap();
    assert!(rig.left_of_imports(PRIVATE).0 > 0);

    let deleted = rig.delete_imported(&binding, plan).await;
    assert_eq!(rig.left_of_imports(PRIVATE), (0, 0));
    let old_reference = binding.session_ref().unwrap();
    // The backup discard still names the deleted route, even after its import is gone.
    rig.f.store.with_conn_fenced(|tx| tx.execute(
        "INSERT INTO harness_runner_stream_discard (session_ref, agent_id, active_container, due_at_ms)
         VALUES (?1, 'old-agent', 'old-backup', 1000000)
         ON CONFLICT (session_ref) DO UPDATE SET due_at_ms=excluded.due_at_ms",
        [&old_reference],
    )).unwrap();

    let second = request("pi", PI_ID, "install-second");
    let again = rig
        .serve(request("pi", PI_ID, "install-second"))
        .await
        .unwrap();
    assert_ne!(
        again["installed"]["session_ref_new"],
        reply["installed"]["session_ref_new"]
    );
    assert_eq!(fs::read(rig.dest(&second).list()).unwrap(), list);
    let first_bytes = fs::read_to_string(journal).unwrap();
    let second_bytes = fs::read_to_string(rig.pi_destination(&second)).unwrap();
    let (header, entries) = second_bytes.split_once('\n').unwrap();
    let header: Value = serde_json::from_str(header).unwrap();
    assert_ne!(header["id"], PI_ID);
    let native = Uuid::parse_str(header["id"].as_str().unwrap()).unwrap();
    assert_eq!(
        again["installed"]["session_id_new"],
        format!("ses_{}", native.simple())
    );
    assert_eq!(first_bytes.split_once('\n').unwrap().1, entries);
    assert_eq!(
        rig.serve(request("pi", PI_ID, "install-second"))
            .await
            .unwrap(),
        again
    );
    rig.restart();
    assert_eq!(
        rig.serve(request("pi", PI_ID, "install-second"))
            .await
            .unwrap(),
        again
    );
    assert_eq!(rig.serve(first).await.unwrap(), reply);

    let second_binding = rig.imported_binding(&again);
    assert_eq!(
        rig.f
            .call(&second_binding, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"released"})
    );
    let third = rig
        .serve(request("pi", PI_ID, "install-third"))
        .await
        .unwrap();
    for prior in [&reply, &again] {
        assert_ne!(
            third["installed"]["session_ref_new"],
            prior["installed"]["session_ref_new"]
        );
    }

    let vectors =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/thalamus-import-samples-v2.4");
    for (name, body) in [
        (
            "first-install.request.json",
            json!({"method": "import.install", "params": request("pi", PI_ID, "install-first")}),
        ),
        ("first-install.reply.json", json!({"result": reply})),
        (
            "release.request.json",
            json!({"method": "session.release", "params": {}}),
        ),
        ("release.reply.json", json!({"result": deleted})),
        (
            "second-install.request.json",
            json!({"method": "import.install", "params": second}),
        ),
        ("second-install.reply.json", json!({"result": again})),
    ] {
        if std::env::var_os("THALAMUS_PRINT_IMPORT_SAMPLES_V2_4").is_some() {
            println!("{name} {}", serde_json::to_string(&body).unwrap());
        } else {
            let checked: Value =
                serde_json::from_slice(&fs::read(vectors.join(name)).unwrap()).unwrap();
            assert_eq!(body, checked, "{name}");
        }
    }
}

#[tokio::test]
async fn import_install_pi_cleans_up_after_a_chat_whose_import_outlived_it() {
    let mut rig = Rig::for_harness("pi");
    rig.pi_source(&[private_row()]);
    let first = request("pi", PI_ID, "install-first");
    let reply = rig
        .serve(request("pi", PI_ID, "install-first"))
        .await
        .unwrap();
    let (binding, plan) = rig.start_imported(&first, &reply, "view-first").await;
    // While the source is in use, the deletion leaves the import alone, so everything of it
    // stays, as after a deletion by a build that knew nothing of the import.
    let gate = Gate::take(&rig.f.runner, "pi", PI_ID).unwrap();
    rig.delete_imported(&binding, plan).await;
    drop(gate);
    assert!(rig.left_of_imports(PRIVATE).0 > 0);

    rig.restart();
    rig.f.runner.clean_import_preparations().await;
    assert_eq!(rig.left_of_imports(PRIVATE), (0, 0));
    rig.serve(request("pi", PI_ID, "install-second"))
        .await
        .unwrap();
}

#[tokio::test]
async fn import_install_pi_skips_a_deleted_route_from_a_build_that_kept_no_count() {
    let mut rig = Rig::for_harness("pi");
    rig.pi_source(&[private_row()]);
    let first_call = request("pi", PI_ID, "install-first");
    let first_list = rig.dest(&first_call).list();
    let first = rig
        .serve(request("pi", PI_ID, "install-first"))
        .await
        .unwrap();
    let list = fs::read(first_list).unwrap();
    let (binding, plan) = rig.start_imported(&first_call, &first, "first-view").await;
    rig.delete_imported(&binding, plan).await;
    assert_eq!(rig.left_of_imports(PRIVATE), (0, 0));
    rig.f
        .store
        .with_conn_fenced(|tx| tx.execute("DELETE FROM thalamus_import_deletion", []))
        .unwrap();
    rig.restart();

    let again_call = request("pi", PI_ID, "install-again");
    let again = rig
        .serve(request("pi", PI_ID, "install-again"))
        .await
        .unwrap();
    assert_ne!(
        again["installed"]["session_ref_new"],
        first["installed"]["session_ref_new"]
    );
    assert_eq!(fs::read(rig.dest(&again_call).list()).unwrap(), list);
    let journal = fs::read_to_string(rig.pi_destination(&again_call)).unwrap();
    assert!(journal.lines().skip(1).any(|line| line.contains(PRIVATE)));
    assert_eq!(rig.serve(first_call).await.unwrap(), first);
}

#[tokio::test]
async fn import_release_pending_pi_survives_restart_and_retires_its_old_preparation() {
    let mut rig = Rig::for_harness("pi");
    rig.pi_source(&[private_row()]);
    let source = json!({"harness":"pi","session":PI_ID});
    let prepare_call = || {
        serde_json::from_value(json!({
            "request_key":"old-snapshot","import_id":"test-import","source":source,"tag_floor":41,
        }))
        .unwrap()
    };
    let prepared = rig.serve_prepare(prepare_call(), || {}).await.unwrap();
    let id = prepared["prepared"]["prepare_id"].as_str().unwrap();
    let install = |key| {
        let mut call = request("pi", PI_ID, key);
        call.prepare_id = Some(id.to_owned());
        call
    };
    let first = rig.serve(install("first")).await.unwrap();
    let path = rig.pi_destination(&install("first"));
    let binding = rig.imported_binding(&first);
    let mut unscoped = binding.clone();
    unscoped.stamp.take();
    assert_eq!(
        rig.f
            .call(&unscoped, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"absent"})
    );
    assert!(path.exists());

    // Keep an old ready row, as if a store that had sealed it were brought back.
    rig.f.store.with_conn_fenced(|tx| tx.execute(
        "UPDATE thalamus_import_preparation SET state='ready', install_key=NULL, released=0, cleaned=0
         WHERE prepare_id=?1", [id],
    )).unwrap();
    // Release must commit its intent even when the source's gate prevents cleanup.
    let gate = Gate::take(&rig.f.runner, "pi", PI_ID).unwrap();
    assert_eq!(
        rig.f
            .call(&binding, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"released"})
    );
    drop(gate);
    assert!(path.exists());
    for method in ["harness.host_start", "session.send"] {
        assert_eq!(
            rig.f
                .call(&binding, method, json!({}))
                .await
                .unwrap_err()
                .code,
            cortexkit_role_llm_runner::errors::EXPIRED,
        );
    }
    let blocked_install = || request("pi", PI_ID, "again");
    let before = rig.receipts();
    let refusal = rig.serve(blocked_install()).await.unwrap_err();
    assert_eq!(refusal.code, "busy");
    assert_eq!(
        refusal.message,
        "the deleted chat is still being removed; try again in a few minutes"
    );
    let prepare_again = || {
        serde_json::from_value(json!({
            "request_key":"prepare-again","import_id":"test-import","source":source,"tag_floor":41,
        }))
        .unwrap()
    };
    assert_eq!(
        rig.serve_prepare(prepare_again(), || {}).await.unwrap_err(),
        refusal
    );
    assert_eq!(rig.receipts(), before);

    rig.restart();
    rig.f.runner.clean_import_preparations().await;
    assert!(!path.exists());
    assert_eq!(
        rig.f
            .call(&binding, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"absent"})
    );
    assert_eq!(
        rig.serve(install("stale")).await.unwrap_err().code,
        "prepare_gone"
    );
    let prepared_again = rig.serve_prepare(prepare_again(), || {}).await.unwrap();
    let mut call = blocked_install();
    call.prepare_id = Some(
        prepared_again["prepared"]["prepare_id"]
            .as_str()
            .unwrap()
            .into(),
    );
    let again = rig.serve(call).await.unwrap();
    assert_ne!(
        again["installed"]["session_id_new"],
        first["installed"]["session_id_new"]
    );
}

#[tokio::test]
async fn import_install_pi_rebuilds_claimed_and_recovers_prepared() {
    for placed in [false, true] {
        let mut rig = Rig::new();
        let journal = rig.pi_source(&[pi_row("first", None)]);
        let original = fs::read(&journal).unwrap();
        let call = || request("pi", PI_ID, "recover");
        let dest = rig.dest(&call());
        assert!(matches!(rig.begin(&call()), Claim::NewOrClaimed));
        let (prepared, fingerprint) = rig.prepare(&call(), || {}).unwrap();
        let manifest: Value =
            serde_json::from_slice(&fs::read(dest.staging.join("ranges.json")).unwrap()).unwrap();
        assert!(manifest.get("opencode_marker").is_none());
        if placed {
            mark_prepared(&rig.f.runner, &call(), &prepared.digests, &fingerprint).unwrap();
            pi::place(
                &dest.image(),
                &rig.pi_destination(&call()),
                &prepared.digests.image,
                false,
            )
            .unwrap();
        }
        append_pi(&journal, pi_row("next", Some("first")));
        rig.restart();
        let reply = rig.serve(call()).await.unwrap();
        assert_eq!(
            reply["installed"]["tag_highest"],
            if placed { 42 } else { 43 }
        );
        assert_eq!(
            fs::read(rig.pi_destination(&call())).unwrap(),
            if placed {
                original
            } else {
                fs::read(journal).unwrap()
            }
        );
        if placed {
            assert_eq!(reply["installed"]["list"]["sha256"], prepared.digests.list);
        }
        assert_eq!(rig.receipts(), 1);
    }
}

#[tokio::test]
async fn import_install_pi_append_and_replace_refuse_before_placement() {
    for replace in [false, true] {
        let mut rig = Rig::new();
        let journal = rig.pi_source(&[pi_row("first", None)]);
        let call = || request("pi", PI_ID, "changed");
        let err = rig
            .serve_check(call(), move || {
                if replace {
                    let replacement = journal.with_extension("replacement");
                    fs::copy(&journal, &replacement).unwrap();
                    // This replacement changes only file identity, not size or mtime.
                    File::options()
                        .write(true)
                        .open(&replacement)
                        .unwrap()
                        .set_times(
                            fs::FileTimes::new()
                                .set_modified(journal.metadata().unwrap().modified().unwrap()),
                        )
                        .unwrap();
                    fs::rename(replacement, journal).unwrap();
                } else {
                    append_pi(&journal, pi_row("next", Some("first")));
                }
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "source_changed");
        assert!(!rig.pi_destination(&call()).exists());
        assert!(!rig.dest(&call()).staging.exists());
        assert_eq!(rig.receipts(), 0);
        let reply = rig.serve(call()).await.unwrap();
        assert_eq!(
            reply["installed"]["tag_highest"],
            if replace { 42 } else { 43 }
        );
    }
}

#[tokio::test]
async fn import_install_pi_reserves_keys_and_never_touches_an_occupied_path() {
    let mut rig = Rig::new();
    rig.pi_source(&[]);
    let call = || request("pi", PI_ID, "first");
    let dest = rig.dest(&call());
    assert!(matches!(rig.begin(&call()), Claim::NewOrClaimed));
    let gate = Gate::take(&rig.f.runner, "pi", PI_ID).unwrap();
    assert_eq!(rig.serve(call()).await.unwrap_err().code, "busy");
    assert_eq!(
        rig.serve(request("pi", PI_ID, "second"))
            .await
            .unwrap_err()
            .code,
        "busy"
    );
    drop(gate);
    assert_eq!(
        rig.serve(request("pi", PI_ID, "second"))
            .await
            .unwrap_err()
            .code,
        "busy"
    );
    let mut conflict = call();
    conflict.tag_floor += 1;
    assert_eq!(
        rig.serve(conflict).await.unwrap_err().code,
        "request_key_conflict"
    );
    assert_eq!(rig.receipts(), 0);

    let target = rig.pi_destination(&call());
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, "occupied").unwrap();
    rig.restart();
    let refusal = rig.serve(call()).await.unwrap_err();
    assert_eq!(refusal, destination_exists());
    assert_eq!(fs::read_to_string(&target).unwrap(), "occupied");
    assert!(!dest.staging.exists());
    fs::remove_file(target).unwrap();
    rig.restart();
    assert_eq!(
        serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
        serde_json::to_vec(&refusal).unwrap()
    );
    let reply = rig.serve(request("pi", PI_ID, "second")).await.unwrap();
    assert!(reply["installed"]["tag_highest"].is_null());
    let installed = rig.dest(&request("pi", PI_ID, "second"));
    let list: Value = serde_json::from_slice(&fs::read(installed.list()).unwrap()).unwrap();
    assert_eq!(list["messages"], json!([]));
    assert!(list["newest"].is_null());
    assert_eq!(
        rig.serve(request("pi", PI_ID, "third")).await.unwrap_err(),
        already_installed(&dest.reference)
    );
}

#[tokio::test]
async fn import_install_pi_refusals_match_classification_and_survive_restart() {
    let mut rig = Rig::new();
    let journal = rig.pi_source(&[]);
    let header = fs::read_to_string(&journal).unwrap();
    fs::write(&journal, "{\"type\":\"message\",\"id\":\"no-header\"}\n").unwrap();
    let call = || request("pi", PI_ID, "not-found");
    let missing = rig.serve(call()).await.unwrap_err();
    assert_eq!(missing.code, "not_found");
    fs::write(&journal, &header).unwrap();
    rig.restart();
    assert_eq!(
        serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
        serde_json::to_vec(&missing).unwrap()
    );

    for (code, entry, contents) in [
        (
            "unproven_version",
            None,
            header.replace("\"version\":3", "\"version\":2"),
        ),
        (
            "unknown_entry",
            Some("unknown"),
            format!("{header}{{\"id\":\"unknown\",\"type\":\"alien\"}}\n"),
        ),
        (
            "invalid_journal",
            Some("loop"),
            format!("{header}{}\n", pi_row("loop", Some("loop"))),
        ),
    ] {
        let call = || request("pi", PI_ID, code);
        fs::write(&journal, contents).unwrap();
        let refused = rig.serve(call()).await.unwrap_err();
        assert_eq!(refused.code, "unsupported");
        assert_eq!(refused.detail, Some(json!({"code":code,"entry":entry})));
        fs::write(&journal, &header).unwrap();
        rig.restart();
        assert_eq!(
            serde_json::to_vec(&rig.serve(call()).await.unwrap_err()).unwrap(),
            serde_json::to_vec(&refused).unwrap()
        );
    }
    fs::copy(&journal, journal.with_file_name("duplicate.jsonl")).unwrap();
    let refused = rig
        .serve(request("pi", PI_ID, "duplicate"))
        .await
        .unwrap_err();
    assert_eq!(
        refused.detail,
        Some(json!({"code":"duplicate_session","entry":null}))
    );
}

/// Pi keeps a name that the person chose apart only within one project folder, so the chat gets a
/// UUID of its own here. The same name always gets the same one.
#[tokio::test]
async fn import_install_pi_gives_a_chat_with_a_name_of_its_own_a_uuid() {
    let mut rig = Rig::new();
    let journal = rig.pi_source(&[pi_row("first", None)]);
    let text = fs::read_to_string(&journal).unwrap();
    fs::write(&journal, text.replace(PI_ID, "p1")).unwrap();
    let call = || request("pi", "p1", "named");
    let reply = rig.serve(call()).await.unwrap();
    assert_eq!(reply["installed"]["native_session"], "p1", "the source's");
    let route = reply["installed"]["session_id_new"].as_str().unwrap();
    let id = uuid::Uuid::parse_str(route.strip_prefix("ses_").unwrap()).unwrap();
    let placed = fs::read_to_string(rig.pi_destination(&call())).unwrap();
    let header: Value = serde_json::from_str(placed.lines().next().unwrap()).unwrap();
    assert_eq!(header["id"], id.to_string());
    let before = fs::read_to_string(&journal).unwrap();
    assert_eq!(placed.lines().nth(1), before.lines().nth(1));
    assert_eq!(rig.serve(call()).await.unwrap(), reply);
}

fn opencode_db(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL;
        CREATE TABLE session_v2(id TEXT PRIMARY KEY, parent_id TEXT, title TEXT, directory TEXT,
          time_created INTEGER, time_updated INTEGER, version TEXT, project_id TEXT DEFAULT 'project',
          cost REAL DEFAULT 0, tokens_input INTEGER DEFAULT 0, tokens_output INTEGER DEFAULT 0,
          tokens_reasoning INTEGER DEFAULT 0, tokens_cache_read INTEGER DEFAULT 0, tokens_cache_write INTEGER DEFAULT 0,
          agent TEXT, idle_outcome TEXT, model TEXT, metadata TEXT, revert TEXT, permission TEXT,
          time_busy INTEGER, time_idle INTEGER, time_viewed INTEGER, time_compacting INTEGER,
          time_archived INTEGER, time_suspended INTEGER);").unwrap();
    conn.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    conn.execute(
        "INSERT INTO session_v2(id,title,directory,time_created,time_updated,version)
                  VALUES (?1,'Split fixture','/fixture/open-code',100,100,'2.4.6')",
        [OC_ID],
    )
    .unwrap();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/src/opencode2/testdata/split_parts/split.json"
    ))
    .unwrap();
    for row in fixture["session_message"].as_array().unwrap() {
        conn.execute(
            "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
                      VALUES (?1,?2,?3,?4,100,100,?5)",
            params![
                row["id"].as_str(),
                OC_ID,
                row["type"].as_str(),
                row["seq"].as_i64(),
                row["data"].as_str()
            ],
        )
        .unwrap();
    }
    for row in fixture["session_part"].as_array().unwrap() {
        conn.execute("INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
                      VALUES (?1,?2,?3,'fixture',100,100,?4)", params![row["message_id"].as_str(), OC_ID, row["ordinal"].as_i64(), row["data"].as_str()]).unwrap();
    }
    conn
}

fn append_oc(conn: &Connection, kind: &str, data: &str) {
    conn.execute(
        "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
                  VALUES ('next',?1,?2,600,200,200,?3)",
        params![OC_ID, kind, data],
    )
    .unwrap();
}

fn opencode_source(path: &Path) -> Connection {
    let conn = opencode_db(path);
    conn.execute_batch("DELETE FROM session_part; DELETE FROM session_message;")
        .unwrap();
    conn
}

#[tokio::test]
async fn import_install_opencode_reimports_after_old_native_rows_are_gone() {
    let mut rig = Rig::new();
    let conn = opencode_source(&rig.location);
    add_oc_row(
        &conn,
        1,
        "msg_asked",
        "user",
        json!({"time":{"created":100}, "text":"Question"}),
        false,
    );
    add_oc_row(
        &conn,
        2,
        "msg_answer",
        "assistant",
        json!({
            "time":{"created":101,"completed":101}, "finish":"stop",
            "content":[{"type":"text","text":"Answer"}],
        }),
        true,
    );
    let first = rig.serve_prepared(OC_ID, "first").await.unwrap();
    rig.assert_opencode_reimport(OC_ID, &oc_install(OC_ID, "first"), first)
        .await;
}

#[tokio::test]
async fn import_release_wins_over_a_queued_first_start() {
    let mut rig = Rig::new();
    rig.restart_with_import_hosts();
    let conn = opencode_source(&rig.location);
    add_oc_row(
        &conn,
        1,
        "msg_asked",
        "user",
        json!({"time":{"created":100}, "text":"Question"}),
        false,
    );
    let first = rig.serve_prepared(OC_ID, "first").await.unwrap();
    let binding = rig.imported_binding(&first);
    rig.install_empty_view(&binding, &first, "first-view").await;
    let reference = binding.session_ref().unwrap();
    let gate = rig.f.runner.send_gate(&reference).await;
    let release = rig.f.call(&binding, "session.release", json!({}));
    let mut plan = crate::runner::tests::worker_plan();
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    let start = rig.f.call(
        &binding,
        "harness.host_start",
        json!({
            "send_id":"first-start", "plan":plan, "model":{"provider":"openai","model":"gpt-5.4"},
        }),
    );
    tokio::pin!(release, start);
    // Both calls must get as far as the send gate; release queues before host_start.
    tokio::select! { biased;
        result = &mut release => panic!("release bypassed its gate: {result:?}"),
        result = &mut start => panic!("start bypassed its gate: {result:?}"),
        () = tokio::task::yield_now() => {},
    }
    drop(gate);
    let (release, start) = tokio::join!(release, start);
    assert_eq!(release.unwrap(), json!({"state":"released"}));
    assert_eq!(
        start.unwrap_err().code,
        cortexkit_role_llm_runner::errors::EXPIRED
    );
    assert!(rig.f.runner.session(&reference).unwrap().is_none());
    assert!(rig.hosts.destination.lock().unwrap().is_none());
    assert!(rig.f.host.launches.lock().unwrap().is_empty());
    let second = rig.serve_prepared(OC_ID, "second").await.unwrap();
    assert_ne!(second["installed"]["session_ref_new"], reference);
    assert_eq!(
        second["installed"]["list"]["sha256"],
        first["installed"]["list"]["sha256"]
    );
}

pub(crate) fn add_oc_row(
    conn: &Connection,
    seq: i64,
    id: &str,
    kind: &str,
    mut data: Value,
    split: bool,
) {
    if split {
        let parts = data["content"].take();
        data["content"] = json!([]);
        for (ordinal, item) in parts.as_array().unwrap().iter().enumerate() {
            conn.execute(
                "INSERT INTO session_part(message_id,session_id,ordinal,type,time_created,time_updated,data)
                 VALUES(?1,?2,?3,?4,100,100,?5)",
                params![id, OC_ID, ordinal as i64, item["type"].as_str(), item.to_string()],
            ).unwrap();
        }
    }
    conn.execute(
        "INSERT INTO session_message(id,session_id,type,seq,time_created,time_updated,data)
         VALUES(?1,?2,?3,?4,100,100,?5)",
        params![id, OC_ID, kind, seq, data.to_string()],
    )
    .unwrap();
}

/// OpenCode 2 builds before 2.1 stored some members under another name, and OpenCode reads them
/// in today's form ever since. A chat that such a build converted from OpenCode 1 comes along.
#[tokio::test]
async fn import_opencode_reads_older_stored_shapes_as_opencode_does() {
    for (version, kind, older, now) in [
        (
            "1.2.21",
            "compaction",
            json!({"status":"completed","summary":"Watered.","recent":""}),
            json!({"status":"completed","summary":"Watered."}),
        ),
        (
            "1.19.6",
            "compaction",
            json!({"status":"completed","summary":"Watered.","recent":"Last words"}),
            json!({"status":"completed","summary":"Watered.","metadata":{"recent":"Last words"}}),
        ),
        (
            "1.18.35",
            "assistant",
            json!({"content":[{"type":"text","text":"Done.","state":{"a":1}}]}),
            json!({"content":[{"type":"text","text":"Done.","native":{"a":1}}]}),
        ),
        (
            "1.19.6",
            "assistant",
            json!({"content":[{"type":"reasoning","text":"Hm.","state":{"a":1}}]}),
            json!({"content":[{"type":"reasoning","text":"Hm.","native":{"a":1}}]}),
        ),
        (
            "1.19.6",
            "assistant",
            json!({"content":[{"type":"tool","id":"c","name":"read","providerState":{"a":1},
                "state":{"status":"completed","input":{},"content":[]}}]}),
            json!({"content":[{"type":"tool","id":"c","name":"read","native":{"a":1},
                "state":{"status":"completed","input":{},"content":[]}}]}),
        ),
    ] {
        for split in [false, true] {
            if split && kind != "assistant" {
                continue;
            }
            let rig = Rig::new();
            let conn = opencode_source(&rig.location);
            conn.execute("UPDATE session_v2 SET version = ?1", [version])
                .unwrap();
            add_oc_row(
                &conn,
                1,
                "msg_ask",
                "user",
                json!({"text":"Water them","time":{"created":100}}),
                false,
            );
            let mut older = older.clone();
            older["time"] = json!({"created":100,"completed":100});
            add_oc_row(&conn, 2, "msg_older", kind, older, split);
            let context = format!("{version} {kind} {now} split={split}");
            let page = serde_json::to_value(list(&rig.location, None, None, 1)).unwrap();
            assert_eq!(page["sessions"][0]["supported"], true, "{context}");
            rig.serve_prepared(OC_ID, "older").await.unwrap();
            let posted = rig.hosts.posted.lock().unwrap();
            let posted: Value = serde_json::from_str(&posted[0]).unwrap();
            let message = &posted["messages"][1];
            for (member, value) in now.as_object().unwrap() {
                assert_eq!(&message[member], value, "{context}");
            }
            assert!(message.get("recent").is_none(), "{context}");
        }
    }
}

#[tokio::test]
async fn import_opencode_refuses_versions_that_nobody_checked() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    let code = json!({"code":"unproven_version","entry":null});
    for (case, version) in ["2.3.2", "1.19.6-beta", "1.19.", "1.19.6.1"]
        .into_iter()
        .enumerate()
    {
        conn.execute_batch("DELETE FROM session_part; DELETE FROM session_message;")
            .unwrap();
        conn.execute("UPDATE session_v2 SET version = ?1", [version])
            .unwrap();
        add_oc_row(
            &conn,
            1,
            "msg_user",
            "user",
            json!({"text":"Ordinary prompt"}),
            false,
        );
        let page = serde_json::to_value(list(&rig.location, None, None, 1)).unwrap();
        assert_eq!(page["sessions"][0]["supported"], false, "{version}");
        assert_eq!(page["sessions"][0]["unsupported"], code, "{version}");
        let key = format!("refused-{case}");
        let dest = rig.dest(&oc_install(OC_ID, &key));
        let refused = rig.serve_prepared(OC_ID, &key).await.unwrap_err();
        assert_eq!(refused.code, "unsupported", "{version}");
        assert_eq!(refused.detail.as_ref(), Some(&code), "{version}");
        assert!(!dest.staging.exists(), "{version}");
        assert!(!dest.list().exists(), "{version}");
        assert!(!dest.entries().exists(), "{version}");
        assert_eq!(rig.receipts(), case as i64 + 1, "{version}");
    }
    let has_import = rig
        .f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM thalamus_import_claim
                                UNION ALL SELECT 1 FROM thalamus_import_preparation
                                UNION ALL SELECT 1 FROM thalamus_import_installed
                                UNION ALL SELECT 1 FROM thalamus_import_range
                                UNION ALL SELECT 1 FROM harness_runner_pending_import)",
                [],
                |row| row.get::<_, bool>(0),
            )
        })
        .unwrap();
    assert!(!has_import);
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
}

/// npm's `@opencode-ai/cli` still installs a build from before OpenCode 2's first release.
/// Its store has no table for parts and lacks some of a chat's columns.
#[tokio::test]
async fn import_opencode_takes_a_chat_from_a_store_of_an_early_build() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    conn.execute_batch(
        "UPDATE session_v2 SET version = '1.19.6';
         DROP TABLE session_part;
         ALTER TABLE session_v2 DROP COLUMN time_busy;
         ALTER TABLE session_v2 DROP COLUMN time_idle;
         ALTER TABLE session_v2 DROP COLUMN time_viewed;
         ALTER TABLE session_v2 DROP COLUMN idle_outcome;",
    )
    .unwrap();
    add_oc_row(
        &conn,
        1,
        "msg_ask",
        "user",
        json!({"text":"Water the plants","time":{"created":100}}),
        false,
    );
    add_oc_row(
        &conn,
        2,
        "msg_answer",
        "assistant",
        json!({"content":[{"type":"text","text":"Done."}], "time":{"created":100,"completed":100}}),
        false,
    );
    let page = serde_json::to_value(list(&rig.location, None, None, 1)).unwrap();
    assert_eq!(page["sessions"][0]["supported"], true);

    rig.serve_prepared(OC_ID, "early").await.unwrap();
    let posted = rig.hosts.posted.lock().unwrap();
    let posted: Value = serde_json::from_str(&posted[0]).unwrap();
    assert_eq!(posted["messages"][0]["text"], "Water the plants");
    assert_eq!(posted["messages"][1]["content"][0]["text"], "Done.");
    // The person's store is only read.
    let parts: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='session_part'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(parts, 0);
}

#[tokio::test]
async fn import_opencode_260_refuses_blob_references_by_message() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    conn.execute_batch(
        "UPDATE session_v2 SET version = '2.6.0';
         CREATE TABLE blob_ref_v2 (session_id TEXT, message_id TEXT, blob_id TEXT, seq INTEGER,
             PRIMARY KEY (session_id, message_id, blob_id));
         CREATE INDEX blob_ref_v2_session_seq_idx ON blob_ref_v2(session_id, seq);",
    )
    .unwrap();
    let index = |mid: &str| {
        conn.execute(
            "INSERT INTO blob_ref_v2 VALUES (?1,?2,'blob',2)",
            (OC_ID, mid),
        )
        .unwrap();
    };
    add_oc_row(
        &conn,
        1,
        "msg_ordinary",
        "user",
        json!({"text":"media: as plain text"}),
        false,
    );
    let page = || serde_json::to_value(list(&rig.location, None, None, 1)).unwrap();
    assert_eq!(page()["sessions"][0]["supported"], true);
    for (case, kind, data, split) in [
        (
            "user-file",
            "user",
            json!({"files":[{"mime":"image/png","uri":"media:test"}]}),
            false,
        ),
        (
            "inline-tool",
            "assistant",
            json!({"content":[{"type":"tool","state":{"status":"error","content":[{"type":"file","uri":"media:test"}]}}]}),
            false,
        ),
        (
            "split-tool",
            "assistant",
            json!({"content":[{"type":"tool","state":{"status":"completed","content":[{"type":"file","uri":"media:test"}]}}]}),
            true,
        ),
    ] {
        add_oc_row(&conn, 2, "msg_blob", kind, data, split);
        let detail = json!({"code":"opencode_media_blob","entry":"msg_blob"});
        // Even a missing index entry must not let an external attachment through
        // the check that precedes destination creation.
        let Err(refusal) = rig.prepare(&request("opencode2", OC_ID, case), || {}) else {
            panic!("unindexed attachment accepted: {case}");
        };
        assert_eq!(refusal.detail.as_ref(), Some(&detail));
        index("msg_blob");
        assert_eq!(page()["sessions"][0]["unsupported"], detail, "{case}");
        let refused = rig.serve_prepared(OC_ID, case).await.unwrap_err();
        assert_eq!(refused.code, "unsupported");
        assert_eq!(refused.detail, Some(detail));
        conn.execute_batch(
            "DELETE FROM blob_ref_v2; DELETE FROM session_part; DELETE FROM session_message WHERE id = 'msg_blob';",
        )
        .unwrap();
    }
    // OpenCode 2.6 can add a blob reference without changing the creation version.
    conn.execute_batch("UPDATE session_v2 SET version = '2.5.1';")
        .unwrap();
    index("msg_mixed");
    assert_eq!(
        page()["sessions"][0]["supported"],
        true,
        "orphaned index entry"
    );
    add_oc_row(
        &conn,
        2,
        "msg_mixed",
        "user",
        json!({"files":[{"mime":"image/png","uri":"media:test"}]}),
        false,
    );
    assert_eq!(
        page()["sessions"][0]["unsupported"],
        json!({"code":"opencode_media_blob","entry":"msg_mixed"})
    );
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
}

#[tokio::test]
async fn import_install_opencode_list_parts_match_served_entries() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    add_oc_row(
        &conn,
        1,
        "msg_user",
        "user",
        json!({
            "time":{"created":100}, "text":"fixture prompt", "files":[
                {"mime":"image/png","name":"first.png","data":"YQ==","source":{"type":"inline"}},
                {"mime":"image/png","name":"second.png","data":"Yg==","source":{"type":"inline"}}
            ],
        }),
        false,
    );
    add_oc_row(
        &conn,
        2,
        "msg_assistant",
        "assistant",
        json!({
            "time":{"created":101,"completed":101}, "finish":"tool-calls", "credentialID":"cred_source", "content":[
                {"type":"text","text":""},
                {"type":"reasoning","text":"fixture reasoning","native":{"signature":"fixture signature"}},
                {"type":"tool","id":"call_read","name":"read","state":{"status":"completed",
                    "input":{},"content":[{"type":"text","text":"fixture result"}]}},
                {"type":"text","text":"fixture answer"},
            ],
        }),
        true,
    );

    let call = || oc_install(OC_ID, "install-parts");
    let dest = rig.dest(&call());
    let reply = rig.serve_prepared(OC_ID, "install-parts").await.unwrap();
    let bytes = fs::read(dest.list()).unwrap();
    let mut list: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        without_edit_targets(list["messages"].take()),
        json!([
            {"entry":1,"mid":"msg_user","source_mid":"msg_user","numbers":[{"part":0,"number":42}],"parts":[
                 {"part":"msg_user:0","kind":"text"},
                 {"part":"msg_user:1","kind":"file"},
                 {"part":"msg_user:2","kind":"file"}]},
            {"entry":2,"mid":"msg_assistant","source_mid":"msg_assistant",
             "numbers":[{"part":1,"number":43},{"part":2,"number":44}],"parts":[
                 {"part":"msg_assistant:0","kind":"reasoning","signed":true},
                 {"part":"msg_assistant:1","kind":"tool_call","call_id":"call_read"},
                 {"part":"msg_assistant:2","kind":"text"}],"source_parts":[0,1,2]},
        ])
    );
    assert_eq!(reply["installed"]["list"]["bytes"], bytes.len());
    assert_eq!(
        reply["installed"]["list"]["sha256"],
        format!("{:x}", Sha256::digest(&bytes))
    );
    let envelope: Value = serde_json::from_str(&rig.hosts.posted.lock().unwrap()[0]).unwrap();
    assert!(envelope["messages"][1].get("credentialID").is_none());
    assert_eq!(
        envelope["messages"][1]["content"][1]["native"]["signature"],
        "fixture signature"
    );
    rig.assert_served_parts(
        &call(),
        &reply,
        envelope["messages"].as_array().unwrap().clone(),
    )
    .await;
}

#[tokio::test]
async fn import_install_opencode_list_uses_the_next_reply_model_for_reasoning_positions() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    let first = json!({"providerID":"probe","id":"first-model"});
    let second = json!({"providerID":"probe","id":"second-model"});
    conn.execute("UPDATE session_v2 SET model=?1", [second.to_string()])
        .unwrap();
    let answer = |model: &Value| {
        json!({"time":{"created":100,"completed":100},
            "finish":"stop", "model":model, "content":[
                {"type":"reasoning","text":"","native":{"signature":"fixture signature"}},
                {"type":"text","text":"fixture answer"},
            ],
        })
    };
    add_oc_row(&conn, 1, "msg_same", "assistant", answer(&first), true);
    add_oc_row(
        &conn,
        2,
        "msg_before_switch",
        "assistant",
        answer(&first),
        true,
    );
    add_oc_row(
        &conn,
        3,
        "msg_switch",
        "model-switched",
        json!({"time":{"created":101},"model":second}),
        false,
    );
    add_oc_row(
        &conn,
        4,
        "msg_after_switch",
        "assistant",
        answer(&second),
        false,
    );
    let dest = rig.dest(&oc_install(OC_ID, "install-switch"));
    rig.serve_prepared(OC_ID, "install-switch").await.unwrap();
    let mut list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
    assert_eq!(
        without_edit_targets(list["messages"].take()),
        json!([
            {"entry":1,"mid":"msg_same","source_mid":"msg_same","numbers":[{"part":1,"number":42}],"parts":[
                {"part":"msg_same:0","kind":"reasoning","signed":true},
                {"part":"msg_same:1","kind":"text"}]},
            {"entry":2,"mid":"msg_before_switch","source_mid":"msg_before_switch","numbers":[{"part":1,"number":43}],"parts":[
                {"part":"msg_before_switch:stored:0","kind":"reasoning","signed":true},
                {"part":"msg_before_switch:0","kind":"text"}],"source_parts":[null,0]},
            {"entry":3,"mid":"msg_switch","source_mid":"msg_switch","numbers":[],"parts":[]},
            {"entry":4,"mid":"msg_after_switch","source_mid":"msg_after_switch","numbers":[{"part":1,"number":44}],"parts":[
                {"part":"msg_after_switch:0","kind":"reasoning","signed":true},
                {"part":"msg_after_switch:1","kind":"text"}]},
        ])
    );
}

#[tokio::test]
async fn import_install_opencode_list_leaves_version_sensitive_positions_unresolved() {
    let rig = Rig::new();
    let conn = opencode_source(&rig.location);
    add_oc_row(
        &conn,
        1,
        "msg_error",
        "assistant",
        json!({
            "time":{"created":100,"completed":100}, "finish":"tool-calls",
            "error":{"type":"fixture-error"}, "content":[
                {"type":"text","text":"fixture call follows"},
                {"type":"tool","id":"call_before_error","name":"read",
                 "time":{"ran":100},"state":{"status":"completed","input":{},"content":[]}},
            ],
        }),
        true,
    );
    add_oc_row(
        &conn,
        2,
        "msg_cut",
        "assistant",
        json!({
            "time":{"created":101}, "content":[{"type":"text","text":"cut reply"}],
        }),
        true,
    );
    add_oc_row(
        &conn,
        3,
        "msg_mention",
        "user",
        json!({
            "time":{"created":102}, "text":"see @picture.png", "files":[
                {"mime":"image/png","name":"picture.png","data":"YQ==","source":{"type":"inline"},
                 "mention":{"text":"@picture.png"}}
            ],
        }),
        false,
    );
    add_oc_row(
        &conn,
        4,
        "msg_ordinary",
        "user",
        json!({
            "time":{"created":103}, "text":"ordinary message",
        }),
        false,
    );
    let key = "install-version-sensitive";
    let dest = rig.dest(&oc_install(OC_ID, key));
    rig.serve_prepared(OC_ID, key).await.unwrap();
    let list: Value = serde_json::from_slice(&fs::read(dest.list()).unwrap()).unwrap();
    let messages = without_edit_targets(list["messages"].clone());
    let messages = messages.as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|message| &message["mid"])
            .collect::<Vec<_>>(),
        [
            &json!("msg_error"),
            &json!("msg_cut"),
            &json!("msg_mention"),
            &json!("msg_ordinary")
        ]
    );
    assert_eq!(messages[0]["source_parts"], json!([null, null]));
    assert_eq!(
        messages[0]["parts"][1],
        json!({"part":"msg_error:stored:1","kind":"tool_call","call_id":"call_before_error"})
    );
    assert_eq!(messages[1]["source_parts"], json!([null]));
    assert_eq!(messages[2]["source_parts"], json!([null, null]));
    assert!(messages[3].get("source_parts").is_none());
    assert_eq!(
        messages[3]["parts"],
        json!([{"part":"msg_ordinary:0","kind":"text"}])
    );
}

#[tokio::test]
async fn import_install_opencode_replays_the_prepared_body_after_a_lost_post_reply() {
    let mut rig = Rig::new();
    let conn = opencode_db(&rig.location);
    let metadata = json!({
        (OC_MARKER_KEY): "existing marker-shaped metadata",
        (format!("{OC_MARKER_KEY}.1")): null,
        "nested": {"links": [1, {"label": "unchanged"}]}
    });
    conn.execute("UPDATE session_v2 SET metadata=?1", [metadata.to_string()])
        .unwrap();
    let call = || oc_install(OC_ID, "retry");
    let dest = rig.dest(&call());
    rig.hosts.lose_reply.store(true, Ordering::SeqCst);
    assert_eq!(
        rig.serve_prepared(OC_ID, "retry").await.unwrap_err().code,
        "host_unavailable"
    );
    assert_eq!(rig.install_receipts(), 0);
    let old_list = fs::read(dest.staging.join("list.json")).unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(dest.staging.join("ranges.json")).unwrap()).unwrap();
    append_oc(
        &conn,
        "user",
        r#"{"time":{"created":200},"text":"source has grown"}"#,
    );
    rig.restart();
    let reply = rig.serve(call()).await.unwrap();
    assert_eq!(fs::read(dest.list()).unwrap(), old_list);
    assert_eq!(rig.install_receipts(), 1);
    let posted = rig.hosts.posted.lock().unwrap();
    assert_eq!(posted.len(), 1);
    let body: Value = serde_json::from_str(&posted[0]).unwrap();
    assert_eq!(body["info"]["id"], OC_ID);
    let marker_key = format!("{OC_MARKER_KEY}.2");
    let mut actual_metadata = body["info"]["metadata"].as_object().unwrap().clone();
    let marker = actual_metadata.remove(&marker_key).unwrap();
    let uuid = Uuid::parse_str(marker.as_str().unwrap()).unwrap();
    assert_eq!(uuid.get_version(), Some(uuid::Version::Random));
    assert_eq!(
        manifest["opencode_marker"],
        json!({"key": marker_key, "value": marker})
    );
    assert_eq!(Value::Object(actual_metadata), metadata);
    assert_eq!(
        conn.query_row("SELECT metadata FROM session_v2", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        metadata.to_string()
    );
    assert!(!reply.to_string().contains(marker.as_str().unwrap()));
    assert!(!std::str::from_utf8(&old_list)
        .unwrap()
        .contains(marker.as_str().unwrap()));
    assert_eq!(body["location"]["directory"], "/fixture/open-code");
    let inline: Value = serde_json::from_str(include_str!(
        "../../../../thalamus-harness-module/src/opencode2/testdata/split_parts/inline.json"
    ))
    .unwrap();
    let rows: Vec<_> = inline["session_message"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            crate::agent_streams::records::record(
                row["id"].as_str().unwrap(),
                row["type"].as_str().unwrap(),
                row["data"].as_str().unwrap(),
            )
        })
        .collect();
    #[derive(Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        messages: Vec<&'a serde_json::value::RawValue>,
    }
    let raw: Envelope<'_> = serde_json::from_str(&posted[0]).unwrap();
    assert_eq!(
        raw.messages
            .iter()
            .map(|row| row.get().as_bytes())
            .collect::<Vec<_>>(),
        rows.iter().map(Vec::as_slice).collect::<Vec<_>>()
    );
    assert_eq!(reply["installed"]["list"]["messages"], 3);
}

async fn refuses_missing_landed_mid(lose_reply: bool) {
    let mut rig = Rig::new();
    let conn = opencode_db(&rig.location);
    let missing: String = conn
        .query_row(
            "SELECT id FROM session_message WHERE type='assistant' LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    *rig.hosts.dropped_mid.lock().unwrap() = Some(missing);
    rig.hosts.lose_reply.store(lose_reply, Ordering::SeqCst);
    let call = || oc_install(OC_ID, "missing-mid");
    let dest = rig.dest(&call());
    let first = rig.serve_prepared(OC_ID, "missing-mid").await.unwrap_err();
    let expected =
        host_unavailable("installed OpenCode 2 messages do not match the prepared session");
    if lose_reply {
        assert_eq!(first, host_unavailable("reply lost"));
    } else {
        assert_eq!(first, expected);
    }
    let info = rig.hosts.destination.lock().unwrap().clone().unwrap();
    let sealed = import_rows(&rig);
    assert!(matches!(rig.begin(&call()), Claim::Prepared(_)));
    let staged = fs::read(dest.staging.join("list.json")).unwrap();
    rig.restart();
    assert_eq!(rig.serve(call()).await, Err(expected));
    assert_eq!(import_rows(&rig), sealed);
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
    assert_eq!(rig.hosts.destination.lock().unwrap().as_ref(), Some(&info));
    assert_eq!(fs::read(dest.staging.join("list.json")).unwrap(), staged);
    assert!(!dest.list().exists());
    assert!(!dest.entries().exists());
    assert_eq!(rig.install_receipts(), 0);
}

#[tokio::test]
async fn import_install_opencode_refuses_missing_landed_mid_after_post() {
    refuses_missing_landed_mid(false).await;
}

#[tokio::test]
async fn import_install_opencode_refuses_missing_landed_mid_after_lost_reply() {
    refuses_missing_landed_mid(true).await;
}

impl Rig {
    async fn assert_opencode_retry_refuses_unproven_session(
        &self,
        call: impl Fn() -> Install,
        info: Value,
    ) {
        let dest = self.dest(&call());
        let receipts = self.receipts();
        let staged = fs::read(dest.staging.join("list.json")).unwrap();
        let posts = self.hosts.posted.lock().unwrap().len();
        *self.hosts.destination.lock().unwrap() = Some(info.clone());
        assert_eq!(self.serve(call()).await.unwrap_err().code, "unavailable");
        assert_eq!(self.hosts.destination.lock().unwrap().as_ref(), Some(&info));
        assert_eq!(self.hosts.posted.lock().unwrap().len(), posts);
        assert!(!dest.list().exists());
        assert!(!dest.entries().exists());
        assert_eq!(fs::read(dest.staging.join("list.json")).unwrap(), staged);
        assert_eq!(self.receipts(), receipts);
        assert!(matches!(self.begin(&call()), Claim::Prepared(_)));
    }
}

#[tokio::test]
async fn import_install_opencode_retry_of_a_sealed_direct_claim_refuses_an_unproven_session() {
    let mut rig = Rig::new();
    drop(opencode_db(&rig.location));
    let call = || request("opencode2", OC_ID, "interrupted");
    rig.seal_direct("interrupted");
    fs::remove_file(&rig.location).unwrap();
    rig.restart();
    let unrelated = json!({"id": OC_ID, "title": "unrelated", "metadata": {
        (OC_MARKER_KEY): Uuid::new_v4()
    }});
    rig.assert_opencode_retry_refuses_unproven_session(call, unrelated)
        .await;
    rig.assert_opencode_retry_refuses_unproven_session(call, json!({"id": OC_ID}))
        .await;
    // Only the claim's own key may finish it.
    let sealed = import_rows(&rig);
    assert_eq!(
        rig.serve(request("opencode2", OC_ID, "other")).await,
        Err(needs_preparation())
    );
    assert_eq!(import_rows(&rig), sealed);
    *rig.hosts.destination.lock().unwrap() = None;
    assert!(rig.serve(call()).await.is_ok());
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn import_install_opencode_retry_of_old_manifest_needs_an_empty_destination() {
    let mut rig = Rig::new();
    let conn = opencode_db(&rig.location);
    let metadata = json!({ (OC_MARKER_KEY): Uuid::new_v4() });
    conn.execute("UPDATE session_v2 SET metadata=?1", [metadata.to_string()])
        .unwrap();
    let call = || request("opencode2", OC_ID, "old-snapshot");
    let dest = rig.dest(&call());
    rig.claim_direct("old-snapshot");
    let (prepared, fingerprint) = rig.prepare(&call(), || {}).unwrap();
    mark_prepared(&rig.f.runner, &call(), &prepared.digests, &fingerprint).unwrap();
    // Recreate what an earlier build sealed: no private marker in ranges.json,
    // and only the source's original metadata in the image.
    let ranges = dest.staging.join("ranges.json");
    let mut manifest: Value = serde_json::from_slice(&fs::read(&ranges).unwrap()).unwrap();
    manifest.as_object_mut().unwrap().remove("opencode_marker");
    fs::write(&ranges, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let mut image: Value = serde_json::from_slice(&fs::read(dest.image()).unwrap()).unwrap();
    image["info"]["metadata"] = metadata;
    fs::write(dest.image(), serde_json::to_vec(&image).unwrap()).unwrap();
    let image_digest = file_digest(&dest.image()).unwrap().0;
    let ranges_digest = file_digest(&ranges).unwrap().0;
    rig.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE thalamus_import_claim SET image_sha256=?1, ranges_sha256=?2
                 WHERE request_key='old-snapshot'",
                params![image_digest, ranges_digest],
            )
        })
        .unwrap();
    drop(conn);
    fs::remove_file(&rig.location).unwrap();
    rig.restart();

    rig.assert_opencode_retry_refuses_unproven_session(call, image["info"].clone())
        .await;
    *rig.hosts.destination.lock().unwrap() = None;
    assert!(rig.serve(call()).await.is_ok());
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
    assert_eq!(
        rig.hosts.destination.lock().unwrap().as_ref(),
        Some(&image["info"])
    );
}

/// The import tables and how many rows each holds.
fn import_rows(rig: &Rig) -> Vec<(&'static str, i64)> {
    [
        "thalamus_import_claim",
        "thalamus_import_preparation",
        "thalamus_import_receipt",
        "thalamus_import_installed",
        "thalamus_import_pending_cleanup",
        "harness_runner_pending_import",
    ]
    .into_iter()
    .map(|table| {
        let count = rig
            .f
            .store
            .with_read(|conn| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
            })
            .unwrap();
        (table, count)
    })
    .collect()
}

fn staging_folders(rig: &Rig) -> usize {
    fs::read_dir(rig.root().join("imports").join("staging")).map_or(0, |dir| dir.count())
}

// An older build that this one may be rolled back to finishes an unfinished OpenCode 2
// install without a preparation after checking only the chat's OpenCode id. So this
// build refuses such an install before it writes anything or asks OpenCode about the chat.
#[tokio::test]
async fn import_install_opencode_without_a_preparation_is_refused_before_anything_is_written() {
    let mut rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let direct = || request("opencode2", OC_ID, "direct");
    let empty = import_rows(&rig);
    assert!(empty.iter().all(|(_, count)| *count == 0), "{empty:?}");
    assert_eq!(rig.serve(direct()).await, Err(needs_preparation()));
    let body = json!({"method":"import.install","params":direct()});
    let action = crate::runner::import::app::decode(&serde_json::to_vec(&body).unwrap()).unwrap();
    assert_eq!(
        crate::runner::import::app::serve(&rig.f.runner, action, false).await,
        Err(needs_preparation())
    );
    assert_eq!(
        needs_preparation().detail,
        Some(json!({"field":"prepare_id"}))
    );
    assert_eq!(import_rows(&rig), empty);
    assert_eq!(staging_folders(&rig), 0);
    assert!(!rig.dest(&direct()).list().exists());
    assert_eq!(rig.hosts.session_lookups.load(Ordering::SeqCst), 0);
    assert!(rig.hosts.posted.lock().unwrap().is_empty());

    // The chat installs through a preparation. Afterwards the refusal is the same and
    // still writes nothing: no `already_installed` receipt is kept for these keys.
    let reply = rig.serve_prepared(OC_ID, "prepared").await.unwrap();
    let installed = import_rows(&rig);
    for key in ["direct", "another"] {
        assert_eq!(
            rig.serve(request("opencode2", OC_ID, key)).await,
            Err(needs_preparation()),
            "{key}"
        );
    }
    assert_eq!(import_rows(&rig), installed);
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
    assert_eq!(rig.serve(oc_install(OC_ID, "prepared")).await, Ok(reply));

    // A Pi install without a preparation still reads the source and installs.
    rig.pi_source(&[pi_row("first", None)]);
    let pi = rig.serve(request("pi", PI_ID, "pi-direct")).await.unwrap();
    assert_eq!(pi["installed"]["harness"], "pi");
    assert_eq!(pi["installed"]["tag_highest"], 42);
}

#[tokio::test]
async fn import_install_opencode_without_a_preparation_releases_its_unsealed_claim() {
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    // An earlier build took this claim and stopped before it sealed the chat.
    let call = rig.claim_direct("unsealed");
    let dest = rig.dest(&call);
    fs::create_dir_all(&dest.staging).unwrap();
    fs::write(dest.staging.join("image"), "partial").unwrap();
    let prepare = || rig.serve_prepare(oc_prepare(OC_ID, "after"), || {});
    assert_eq!(prepare().await.unwrap_err().code, "busy");
    // Another key leaves the claim alone.
    let claimed = import_rows(&rig);
    assert_eq!(
        rig.serve(request("opencode2", OC_ID, "other")).await,
        Err(needs_preparation())
    );
    assert_eq!(import_rows(&rig), claimed);
    assert!(dest.staging.join("image").exists());
    // The claim's own retry removes the claim and its staging, and is refused.
    assert_eq!(rig.serve(call).await, Err(needs_preparation()));
    let rows = import_rows(&rig);
    assert!(rows.iter().all(|(_, count)| *count == 0), "{rows:?}");
    assert!(!dest.staging.exists());
    assert_eq!(rig.hosts.session_lookups.load(Ordering::SeqCst), 0);
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
    // The chat can now be prepared and installed.
    prepare().await.unwrap();
    rig.serve(oc_install(OC_ID, "after")).await.unwrap();
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn import_install_opencode_does_not_publish_from_an_unproven_post_reply() {
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let call = || oc_install(OC_ID, "unproven-post");
    let dest = rig.dest(&call());
    *rig.hosts.post_reply.lock().unwrap() = Some(json!({"id": OC_ID}));
    assert_eq!(
        rig.serve_prepared(OC_ID, "unproven-post")
            .await
            .unwrap_err()
            .code,
        "unavailable"
    );
    assert!(!dest.list().exists());
    assert_eq!(rig.install_receipts(), 0);
    // The host did commit; only a retry that proves ownership may publish the list.
    assert!(rig.serve(call()).await.is_ok());
    assert_eq!(rig.hosts.posted.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn import_install_opencode_message_insert_and_part_edit_refuse_before_post() {
    for part_edit in [false, true] {
        let rig = Rig::new();
        let conn = opencode_db(&rig.location);
        let call = || oc_install(OC_ID, "changed");
        let err = rig.serve_prepared_check(OC_ID, "changed", move || {
            if part_edit {
                conn.execute("UPDATE session_part SET data=json_set(data,'$.text','new text'), time_updated=200
                              WHERE type='fixture' AND json_extract(data,'$.type')='text'", []).unwrap();
            } else {
                append_oc(&conn, "user", r#"{"time":{"created":200},"text":"new"}"#);
            }
        }).await.unwrap_err();
        assert_eq!(err.code, "source_changed");
        assert!(rig.hosts.posted.lock().unwrap().is_empty());
        assert!(!rig.dest(&call()).staging.exists());
        assert_eq!(rig.receipts(), 0);
        rig.serve_prepared(OC_ID, "changed").await.unwrap();
        let posted = rig.hosts.posted.lock().unwrap();
        assert_eq!(posted.len(), 1);
        assert!(posted[0].contains(if part_edit {
            "new text"
        } else {
            "\"id\":\"next\""
        }));
    }
}

#[tokio::test]
async fn import_install_opencode_excludes_children_and_its_own_db_and_refuses_unreadable_rows() {
    let rig = Rig::new();
    let conn = opencode_db(&rig.location);
    conn.execute(
        "INSERT INTO session_v2(id,parent_id,version,time_updated) VALUES ('child',?1,'2.4.6',1)",
        [OC_ID],
    )
    .unwrap();
    assert_eq!(
        rig.serve_prepared("child", "child").await.unwrap_err().code,
        "not_found"
    );
    for (index, version) in [
        None,
        Some("2.3.8"),
        Some("2.4.6-a"),
        Some("2.7.0-rc"),
        Some("2.8.0"),
    ]
    .into_iter()
    .enumerate()
    {
        conn.execute(
            "UPDATE session_v2 SET version=?1 WHERE id=?2",
            params![version, OC_ID],
        )
        .unwrap();
        let err = rig
            .serve_prepared(OC_ID, &format!("version-{index}"))
            .await
            .unwrap_err();
        assert_eq!(err.code, "unsupported");
        assert_eq!(
            err.detail,
            Some(json!({"code":"unproven_version","entry":null}))
        );
    }
    conn.execute("UPDATE session_v2 SET version='2.4.6' WHERE id=?1", [OC_ID])
        .unwrap();
    append_oc(&conn, "location-switched", "{}");
    let err = rig.serve_prepared(OC_ID, "mapper").await.unwrap_err();
    assert_eq!(
        err.detail,
        Some(json!({"code":"unreadable","entry":"next"}))
    );

    let own = rig
        .root()
        .join("opencode2-server/data/opencode/opencode.db");
    fs::create_dir_all(own.parent().unwrap()).unwrap();
    fs::hard_link(&rig.location, own).unwrap();
    assert_eq!(
        rig.serve_prepared(OC_ID, "own").await.unwrap_err().code,
        "not_found"
    );
    assert!(rig.hosts.posted.lock().unwrap().is_empty());
}

/// Copy the folder `from` into `to`, leaving out the top-level entries named in `skip`.
fn copy_tree(from: &Path, to: &Path, skip: &[&str]) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if skip.iter().any(|skipped| name == *skipped) {
            continue;
        }
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to.join(&name), &[]);
        } else {
            fs::copy(entry.path(), to.join(&name)).unwrap();
        }
    }
}

impl Rig {
    /// Save this rig's data folder to `dir`: the store as one consistent file,
    /// `store.db`, and every other file except the source chats. `case` is written
    /// beside it as `case.json`, with the import tables' row counts and claims.
    fn save(&self, dir: &Path, mut case: Value) {
        let data = dir.join("data");
        copy_tree(
            self.root(),
            &data,
            &[
                "store.db",
                "store.db-wal",
                "store.db-shm",
                "opencode.db",
                "opencode.db-wal",
                "opencode.db-shm",
                "sessions",
            ],
        );
        let store = Connection::open(self.root().join("store.db")).unwrap();
        store
            .execute("VACUUM INTO ?1", [data.join("store.db").to_str().unwrap()])
            .unwrap();
        let mut claims = store
            .prepare(
                "SELECT harness, session, request_key, request_digest, phase
                 FROM thalamus_import_claim ORDER BY harness, session",
            )
            .unwrap();
        let claims: Vec<Value> = claims
            .query_map([], |row| {
                Ok(json!({"harness": row.get::<_, String>(0)?, "session": row.get::<_, String>(1)?,
                    "request_key": row.get::<_, String>(2)?, "request_digest": row.get::<_, String>(3)?,
                    "phase": row.get::<_, String>(4)?}))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        case["claims"] = json!(claims);
        case["rows"] = json!(import_rows(self)
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>());
        case["opencode_destination"] = json!(*self.hosts.destination.lock().unwrap());
        case["posts"] = json!(self.hosts.posted.lock().unwrap().len());
        fs::write(
            dir.join("case.json"),
            serde_json::to_vec_pretty(&case).unwrap(),
        )
        .unwrap();
    }
}

/// Leave stores in the states a rollback to an earlier build can meet, for a check of
/// that build's own install handler against them. Set `THALAMUS_TEST_IMPORT_ROLLBACK_DIR`
/// to an empty folder; each case is written to a folder of its own (see [`Rig::save`]).
#[tokio::test]
async fn import_record_rollback_stores() {
    let Some(output) = std::env::var_os("THALAMUS_TEST_IMPORT_ROLLBACK_DIR") else {
        return;
    };
    let output = PathBuf::from(output);

    // A prepared OpenCode 2 install that sent the chat to OpenCode and lost the reply.
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    rig.hosts.lose_reply.store(true, Ordering::SeqCst);
    let reply = rig.serve_prepared(OC_ID, "install").await;
    assert_eq!(reply.as_ref().unwrap_err().code, "host_unavailable");
    rig.save(
        &output.join("prepared-interrupted"),
        json!({"install": oc_install(OC_ID, "install"), "reply": reply}),
    );

    // A prepared OpenCode 2 install that finished.
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    let reply = rig.serve_prepared(OC_ID, "install").await;
    assert!(reply.is_ok(), "{reply:?}");
    rig.save(
        &output.join("prepared-completed"),
        json!({"install": oc_install(OC_ID, "install"), "reply": reply}),
    );

    // An OpenCode 2 install without a preparation, whose reply is lost if it is sent.
    let rig = Rig::new();
    let _source = opencode_db(&rig.location);
    rig.hosts.lose_reply.store(true, Ordering::SeqCst);
    let install = request("opencode2", OC_ID, "install");
    let reply = rig.serve(request("opencode2", OC_ID, "install")).await;
    let case = if reply == Err(needs_preparation()) {
        "direct-refused"
    } else {
        assert_eq!(reply.as_ref().unwrap_err().code, "host_unavailable");
        "direct-interrupted"
    };
    rig.save(
        &output.join(case),
        json!({"install": install, "reply": reply}),
    );

    // A Pi install without a preparation that finished.
    let mut rig = Rig::new();
    rig.pi_source(&[pi_row("first", None)]);
    let install = request("pi", PI_ID, "install");
    let reply = rig.serve(request("pi", PI_ID, "install")).await;
    assert!(reply.is_ok(), "{reply:?}");
    rig.save(
        &output.join("pi-completed"),
        json!({"install": install, "reply": reply}),
    );
}
