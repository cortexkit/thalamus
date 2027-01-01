//! The contract's move calls over chats whose closed messages stay in sealed files: whole
//! moves with a restart of the runner between every two calls, and each refusal.
use super::border::{
    answer, called, chat, counted_store, journal_rows, new_ids, owner_of, per_turn, pi_rows,
    source_of, undo, COUNTING, STEPS,
};
use super::*;
use crate::neutral::antigravity::StepNames;
use crate::runner::closed::files::{ClosedFiles, ClosedKeys};
use crate::runner::compaction::rig::{surface, Rig, Shape, WindowHost};
use crate::runner::harness_move::calls;
use crate::runner::host::{
    Host, HostState, Launch, Launched, ModelsUnknown, ANTIGRAVITY, CLAUDE_CODE, PI,
};
use crate::runner::move_hosts::{
    BeforeImport, ClaudeJournalFormat, MoveHosts, OpenCodeMove, ScenarioCopy,
};
use crate::runner::stand_in::{FakeProvider, ProviderHandle};
use crate::runner::store::harness_content::{ContentLocator, HarnessContent, Row as HostRow};
use crate::runner::test_providers::attach_to_runner;
use crate::runner::Runner;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use cortexkit_role_llm_runner::sealed::{
    check_parts, check_successor, ExportRequest, FreezeRequest, ImportRequest, LeaveRequest,
    ReleasePartRequest, SealedPart,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;
use subc_protocol::Principal;
use thalamus_harness::contract::{
    DeliverError, HarnessIdentity, HostHandle, HostId, InterruptError, SessionHandle, SessionId,
};
use thalamus_harness::ledger::{DeliveryRequest, Receipt};
use thalamus_harness::read_surface::{ReadError, Usage};
use thalamus_harness_archive::{add_key, DeploymentKey};

#[path = "waiting_notes.rs"]
mod waiting_notes;

const LINEAGE: u64 = 100;
const INSTALL_FIRST_VIEW: &str = "session.install_view";

/// A vault that holds one key, can be locked, and can keep a caller waiting.
#[derive(Default)]
struct Vault {
    locked: AtomicBool,
    slow: AtomicBool,
}

#[async_trait::async_trait]
impl ClosedKeys for Vault {
    async fn load(&self, ring: &DeploymentKey, every: bool) -> Result<(), String> {
        while self.slow.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if self.locked.load(Ordering::SeqCst) {
            return Err("locked".into());
        }
        // Listing readable keys does not select a key for the writer.
        add_key(ring, 1, &[7; 32], !every);
        Ok(())
    }
}

/// What the destinations' hosts were given.
#[derive(Clone, Default)]
struct Moves {
    opencode: Arc<Mutex<BTreeMap<String, Value>>>,
    antigravity: Arc<Mutex<BTreeMap<Uuid, Vec<Value>>>>,
    /// The Pi journals that were there when the runner asked whether a Pi still runs on them.
    pi: Arc<Mutex<Vec<PathBuf>>>,
    /// Whether a Pi can't be shown to have ended.
    pi_runs: Arc<AtomicBool>,
    /// Whether OpenCode takes an import and never answers.
    opencode_hangs: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl MoveHosts for Moves {
    fn has_opencode2(&self) -> bool {
        true
    }
    async fn opencode_limits(
        &self,
        _model: &crate::management::OpenModel,
        _directory: &str,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        Ok(Some((200_000, 32_000)))
    }
    async fn import_opencode(
        &self,
        file: std::fs::File,
        target: &OpenCodeMove<'_>,
        before_send: BeforeImport<'_>,
    ) -> Result<(), Refusal> {
        before_send()?;
        while self.opencode_hangs.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let body = serde_json::from_reader(file).unwrap();
        self.opencode
            .lock()
            .unwrap()
            .insert(target.native.clone(), body);
        Ok(())
    }
    async fn abort_opencode(&self, target: &OpenCodeMove<'_>) -> Result<(), Refusal> {
        self.opencode.lock().unwrap().remove(&target.native);
        Ok(())
    }
    fn hydrate_opencode(&self, message: &str, parts: &[String]) -> Result<String, crate::Error> {
        hosts().hydrate_opencode(message, parts)
    }
    async fn opencode_session(&self, _native: &str) -> Result<Option<Value>, Refusal> {
        Ok(None)
    }
    async fn install_opencode(&self, _body: std::fs::File, _bytes: u64) -> Result<Value, Refusal> {
        unreachable!("a harness move doesn't install a chat")
    }
    fn verify_opencode_messages(
        &self,
        _native: &str,
        _expected: &crate::neutral::mapping::MessageRanges,
    ) -> Result<(), Refusal> {
        unreachable!("a harness move doesn't install a chat")
    }
    fn import_pi_path(&self, data: &Path, reference: &str) -> std::io::Result<PathBuf> {
        hosts().import_pi_path(data, reference)
    }
    fn import_pi_host_paths(
        &self,
        data: &Path,
        reference: &str,
    ) -> std::io::Result<crate::runner::host::PrivateHostPaths> {
        hosts().import_pi_host_paths(data, reference)
    }
    fn import_pi_rows(&self, path: &Path, native: &str) -> std::io::Result<Vec<Value>> {
        hosts().import_pi_rows(path, native)
    }
    fn pi_header(&self, path: &Path) -> std::io::Result<Option<Value>> {
        hosts().pi_header(path)
    }
    async fn copy_opencode_scenario(
        &self,
        _source: Option<&ContentLocator>,
        _native: &str,
    ) -> Result<ScenarioCopy, (&'static str, String)> {
        unreachable!("a harness move copies no scenario")
    }
    fn opencode_default_agent(&self) -> &'static str {
        hosts().opencode_default_agent()
    }
    fn claude_limits(&self, model: &crate::management::OpenModel) -> Option<(u64, u64)> {
        hosts().claude_limits(model)
    }
    fn claude_session_file(&self, folder: &Path, project: &Path, session: Uuid) -> PathBuf {
        hosts().claude_session_file(folder, project, session)
    }
    fn claude_journal_format(&self) -> ClaudeJournalFormat {
        hosts().claude_journal_format()
    }
    fn claude_message_hash(&self, message: &Value) -> String {
        hosts().claude_message_hash(message)
    }
    fn claude_transcript_message(
        &self,
        mid: &str,
        role: &str,
        message: &Value,
        created: Option<u64>,
    ) -> Value {
        hosts().claude_transcript_message(mid, role, message, created)
    }
    fn claude_marker_text(&self, id: &str, checkpoint: u64) -> String {
        hosts().claude_marker_text(id, checkpoint)
    }
    fn claude_boundary_rows(&self, marker: String) -> [String; 4] {
        hosts().claude_boundary_rows(marker)
    }
    fn claude_model_tool_name<'a>(&self, name: &'a str) -> Option<&'a str> {
        hosts().claude_model_tool_name(name)
    }
    fn claude_has_model_reply(&self, path: &Path) -> Result<bool, String> {
        hosts().claude_has_model_reply(path)
    }
    fn pi_limits(
        &self,
        _model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        Ok(Some((200_000, 32_000)))
    }
    async fn settle_pi(&self, data: &Path, reference: &str) -> Result<(), Refusal> {
        if self.pi_runs.load(Ordering::SeqCst) {
            return Err(Refusal::new("unavailable", "a Pi still runs", None));
        }
        let journal = self.import_pi_path(data, reference).unwrap();
        self.pi
            .lock()
            .unwrap()
            .extend(journal.exists().then_some(journal));
        Ok(())
    }
    fn has_antigravity(&self) -> bool {
        true
    }
    fn antigravity_limits(&self, _model: &crate::management::OpenModel) -> Option<(u64, u64)> {
        Some((1_000_000, 65_000))
    }
    async fn publish_antigravity(
        &self,
        id: Uuid,
        _model: &crate::management::OpenModel,
        steps: std::fs::File,
    ) -> Result<(), Refusal> {
        let text = std::io::read_to_string(steps).unwrap();
        let steps = text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        self.antigravity.lock().unwrap().insert(id, steps);
        Ok(())
    }
    async fn abort_antigravity(&self, id: Uuid) -> Result<(), Refusal> {
        self.antigravity.lock().unwrap().remove(&id);
        Ok(())
    }
}

/// A harness that lists the rows of `rows` and can stop and delete its sessions, which the
/// rig's own host can't.
struct Harness {
    rows: Arc<WindowHost>,
    started: AtomicUsize,
    /// Whether it starts a session when asked, and what it was asked to start.
    launches: AtomicBool,
    launched: Mutex<Vec<Launch>>,
    /// The file it says the started session uses.
    content: Mutex<Option<ContentLocator>>,
    deleted: Mutex<Vec<String>>,
    stopped: Mutex<Vec<String>>,
    /// Whether a turn runs there.
    busy: AtomicBool,
    /// What happens the next time a message is read by its id.
    on_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Harness {
    fn before_read(&self) {
        let happens = self.on_read.lock().unwrap().take();
        if let Some(happens) = happens {
            happens();
        }
    }
}

#[async_trait::async_trait]
impl Host for Harness {
    fn starts_sessions(&self) -> bool {
        true
    }
    fn renders_compaction(&self) -> bool {
        true
    }
    fn marker_id(&self) -> String {
        self.rows.marker_id()
    }
    async fn place_marker(&self, _: &str, _: &SessionId, _: &str) -> Result<(), String> {
        Ok(())
    }
    async fn transcript_after(
        &self,
        key: &str,
        session: &SessionId,
        after: Option<&str>,
    ) -> Result<Option<Vec<HostRow>>, ReadError> {
        let rows = self.rows.transcript_after(key, session, after).await?;
        let of_antigravity = ["saved_parts", "pictures"];
        let saved = |row: HostRow| match of_antigravity.iter().any(|own| row.get(own).is_some()) {
            true => Arc::new(packaged::saved_copy(&row)),
            false => row,
        };
        Ok(rows.map(|rows| rows.into_iter().map(saved).collect()))
    }
    async fn model_limits(
        &self,
        key: &str,
        session: &SessionId,
        model: &crate::management::OpenModel,
    ) -> Result<Option<(u64, Option<u64>)>, crate::Error> {
        self.rows.model_limits(key, session, model).await
    }
    // The runner then takes the tools from the plan it admitted.
    fn serves_admitted_tools(&self) -> bool {
        self.launches.load(Ordering::SeqCst)
    }
    async fn model_route(
        &self,
        _: &crate::management::OpenModel,
        _: &str,
    ) -> Result<Option<String>, ModelsUnknown> {
        let launches = self.launches.load(Ordering::SeqCst);
        Ok(launches.then(|| "anthropic.messages".to_owned()))
    }
    async fn launch(
        &self,
        _: &str,
        launch: &Launch,
        _: Option<&subc_protocol::scope::ScopeStamp>,
    ) -> Result<Launched, Value> {
        self.started.fetch_add(1, Ordering::SeqCst);
        if !self.launches.load(Ordering::SeqCst) {
            return Err(json!("this harness launches nothing"));
        }
        self.launched.lock().unwrap().push(launch.clone());
        let native = launch.native_id.clone().expect("a moved chat has an id");
        Ok(Launched {
            model: launch.model.clone(),
            content: self.content.lock().unwrap().clone(),
            session: SessionHandle {
                id: SessionId(format!("running:{}", native.0)),
                host: HostHandle {
                    id: HostId("host".into()),
                    harness: HarnessIdentity::Opencode2,
                },
                native_id: native,
            },
            registrations: Vec::new(),
            created: false,
            private_host_paths: None,
            commit: Default::default(),
        })
    }
    async fn deliver(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        // These chats have no program behind them that could take a prompt.
        Err(DeliverError::TransportUnavailable)
    }
    async fn prepare_ids(&self, _: &str, _: DeliveryRequest) -> Result<Receipt, DeliverError> {
        unreachable!("no prompt goes out in these tests")
    }
    async fn interrupt(&self, _: &str, _: &SessionId) -> Result<(), InterruptError> {
        unreachable!("nothing runs in these tests")
    }
    async fn message(
        &self,
        key: &str,
        session: &SessionId,
        mid: &str,
    ) -> Result<Option<Box<serde_json::value::RawValue>>, ReadError> {
        self.before_read();
        self.rows.message(key, session, mid).await
    }
    async fn transcript_rows(
        &self,
        key: &str,
        session: &SessionId,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, Value>, ReadError> {
        self.before_read();
        let rows = self.rows.transcript_rows(key, session, mids).await?;
        let saved = rows
            .iter()
            .map(|(mid, row)| (mid.clone(), packaged::saved_copy(row)));
        Ok(saved.collect())
    }
    async fn newest(
        &self,
        _: &str,
        _: &SessionId,
    ) -> Result<Vec<Box<serde_json::value::RawValue>>, ReadError> {
        Ok(Vec::new())
    }
    async fn state(&self, _: &str, _: &SessionId) -> Result<(HostState, Option<Usage>), ReadError> {
        let state = if self.busy.load(Ordering::SeqCst) {
            HostState::Busy
        } else {
            HostState::Idle
        };
        Ok((state, None))
    }
    async fn delete(&self, _: &str, session: &SessionId) -> bool {
        self.deleted.lock().unwrap().push(session.0.clone());
        true
    }
    async fn stop(&self, _: &str, session: &SessionId) -> Result<(), crate::Error> {
        self.stopped.lock().unwrap().push(session.0.clone());
        Ok(())
    }
}

/// Claude Code's facts beside a message come from its journal. These chats have none.
struct NoJournal;

impl HarnessContent for NoJournal {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }
    fn messages(&self, _: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        unreachable!("the harness serves the bodies")
    }
}

fn harness_of(shape: Shape, rows: Arc<WindowHost>) -> Arc<Harness> {
    rows.serves_bodies
        .store(shape == Shape::ClaudeCode, Ordering::Relaxed);
    Arc::new(Harness {
        rows,
        started: AtomicUsize::new(0),
        launches: AtomicBool::new(false),
        launched: Mutex::default(),
        content: Mutex::default(),
        deleted: Mutex::default(),
        stopped: Mutex::default(),
        busy: AtomicBool::new(false),
        on_read: Mutex::default(),
    })
}

/// One computer: its store, harnesses, folders and vault, under one runner after the other.
struct World {
    store: Arc<cortexkit_store::SqliteStore>,
    harnesses: BTreeMap<&'static str, Arc<Harness>>,
    moves: Moves,
    vault: Arc<Vault>,
    folder: tempfile::TempDir,
    mc: Arc<crate::runner::test_providers::Mc>,
    tools: Arc<FakeProvider>,
    available_archive_bytes: Option<u64>,
    /// The sessions on Claude Code, whose facts the runner looks up beside their rows.
    claude: Vec<String>,
    /// The session on Antigravity and its rows, which the runner reads from the agent's store.
    antigravity: Option<(String, Arc<WindowHost>)>,
    clock: Arc<std::sync::atomic::AtomicU64>,
    /// Another module's runner on this computer.
    other: Arc<elsewhere::OtherRunner>,
}

impl World {
    fn root(&self) -> PathBuf {
        self.folder.path().canonicalize().unwrap()
    }

    /// A new runner on the store, as after a restart of the module.
    fn runner(&self) -> Arc<Runner> {
        self.open_runner(true)
    }

    fn open_runner(&self, with_archive: bool) -> Arc<Runner> {
        let ledger = thalamus_harness::ledger::Ledger::open(
            self.store.clone(),
            thalamus_harness::ledger::HoldLimit(60_000),
        )
        .unwrap();
        let clock = self.clock.clone();
        let runner = Runner::build(
            self.store.clone(),
            crate::high_water::test_handle(&self.store),
            Arc::new(Mutex::new(ledger)),
            self.harnesses
                .iter()
                .map(|(name, host)| ((*name).to_owned(), host.clone() as Arc<dyn Host>))
                .collect(),
            Some(Arc::new(ProviderHandle(self.tools.clone()))),
            Arc::new(move || clock.fetch_add(1, Ordering::SeqCst)),
            Default::default(),
            crate::runner_assembly::adapters(),
            Box::new(self.moves.clone()),
            crate::runner::RunnerMode::Managed,
        )
        .unwrap();
        // The chats' folders are made up.
        runner.look_for_folders(|_| false);
        attach_to_runner(&runner, &self.store, &self.mc);
        for session in &self.claude {
            runner
                .store
                .install_test_reader(session, Arc::new(NoJournal));
        }
        if let Some((session, rows)) = &self.antigravity {
            let reader = packaged::Steps::new(rows.clone());
            runner.store.install_test_reader(session, Arc::new(reader));
        }
        runner.set_harness_move_root(self.root());
        runner.set_package_source(self.other.clone());
        if with_archive {
            let files = ClosedFiles::new(&self.root().join("closed-history"), self.vault.clone());
            if let Some(bytes) = self.available_archive_bytes {
                files.set_available_space_for_test(bytes);
            }
            runner.set_closed_files(files);
        }
        runner
    }
}

/// A chat with an applied cut, and its computer.
async fn world(shape: Shape, rows: Vec<Value>, kept: usize) -> (World, Rig) {
    around(source_of(shape, unlike_the_rigs(rows), kept).await).await
}

/// The rig counts the ids of every chat from 0, and a chat's ids are unique across its
/// sessions.
fn unlike_the_rigs(rows: Vec<Value>) -> Vec<Value> {
    rows.iter()
        .map(|row| serde_json::from_str(&row.to_string().replace("msg_0", "msg_5")).unwrap())
        .collect()
}

/// The world of a chat that `rig` holds.
async fn around(mut rig: Rig) -> (World, Rig) {
    let shape = rig.shape;
    let mut harnesses = BTreeMap::new();
    for other in [Shape::Opencode2, Shape::ClaudeCode, Shape::Pi] {
        let listed = if other == shape {
            rig.host.clone()
        } else {
            Arc::<WindowHost>::default()
        };
        harnesses.insert(other.harness(), harness_of(other, listed));
    }
    harnesses.insert(
        ANTIGRAVITY,
        harness_of(Shape::Opencode2, Arc::<WindowHost>::default()),
    );
    let world = World {
        store: rig.runner.move_store_for_test(),
        harnesses,
        moves: Moves::default(),
        vault: Arc::default(),
        folder: tempfile::tempdir().unwrap(),
        mc: rig.mc.clone(),
        tools: FakeProvider::with_modules(&["prefrontal-core"]),
        available_archive_bytes: None,
        claude: (shape == Shape::ClaudeCode)
            .then(|| rig.key.clone())
            .into_iter()
            .collect(),
        antigravity: None,
        clock: Arc::new(std::sync::atomic::AtomicU64::new(rig.runner.now())),
        other: Arc::default(),
    };
    // The harness reads the project folder of a chat it takes over.
    let project = world.root().join("project");
    std::fs::create_dir_all(&project).unwrap();
    rig.rewrite(|session| session.project_root = project.to_str().unwrap().to_owned());
    rig.runner = world.runner();
    (world, rig)
}

/// `turns` prompts with their answers and no tool calls, after `before` other messages.
fn talk(shape: Shape, before: usize, turns: usize) -> Vec<Value> {
    (0..turns)
        .flat_map(|turn| {
            let n = before + 2 * turn;
            let at = 1_000 + 10 * n as u64;
            let prompt = shape.prompt(n, at).remove(0);
            [prompt, answer(shape, n + 1, at + 10)]
        })
        .collect()
}

/// A chat of about 40 messages with tool calls in every turn, of which the newest two turns are
/// in use.
async fn usual(shape: Shape) -> (World, Rig) {
    world(shape, chat(shape, 10), 2 * per_turn(shape)).await
}

async fn call(
    runner: &Arc<Runner>,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    let body = body.as_bytes();
    if let Some(operation) = calls::operation(body) {
        assert!(runner.serves_sealed_history());
        return Box::pin(calls::serve(
            runner,
            operation,
            binding.principal.as_ref(),
            Some(binding),
            body,
        ))
        .await;
    }
    let route = admit(
        method,
        binding.principal.as_ref(),
        binding.stamp.is_some(),
        Some(binding),
    )?;
    Box::pin(serve_route(runner, route, body)).await
}

pub(super) async fn dispatch(
    runner: &Arc<Runner>,
    binding: &Binding,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    let body = json!({"method": method, "params": params}).to_string();
    Box::pin(runner.dispatch(binding, body.as_bytes()))
        .await
        .map(|text| serde_json::from_str(&text).unwrap())
}

fn model(to: &str) -> Value {
    if to == ANTIGRAVITY {
        json!({"provider": "google", "model": "gemini-3-pro"})
    } else {
        json!({"provider": "anthropic", "model": "claude-haiku-5-5"})
    }
}

fn freeze_request(move_id: &str, key: &str, to: &str, limit: Option<u64>) -> Value {
    let mut request = json!({"move_id": move_id, "request_key": key,
        "sealed": {"to": {"harness": to, "model": model(to)}}});
    if let Some(limit) = limit {
        request["sealed"]["input_limit"] = json!(limit);
    }
    request
}

/// Ask until the source is idle, as the coordinator does.
async fn freeze(
    runner: &Arc<Runner>,
    owner: &Binding,
    move_id: &str,
    to: &str,
) -> Result<Value, Refusal> {
    let request = freeze_request(move_id, &format!("{move_id}/freeze"), to, None);
    until_idle(runner, owner, request).await
}

/// Give the chat the rig's one run, which starts as an OpenCode 2 chat's.
fn begin_turn(rig: &Rig) {
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_run(session_ref, run_id, seq, record, summary)
                 SELECT ?1, run_id, seq, record, summary FROM harness_runner_run",
                [&rig.key],
            )
        })
        .unwrap();
}

/// The rig's chats keep their run open: its host never says that a turn ended.
fn end_turn(runner: &Arc<Runner>, reference: &str) {
    if runner.store.cuts.gate.check(reference).is_err() {
        return;
    }
    runner
        .store
        .write(reference, |tx| {
            // The rig gives its chat a new line after the run began on another.
            tx.tx.execute(
                "UPDATE harness_runner_run SET summary=json_set(summary,'$.state','completed')
                 WHERE session_ref=?1",
                [reference],
            )?;
            tx.tx.execute(
                "UPDATE harness_runner_send SET record=json_set(record,'$.state','expired')
                 WHERE session_ref=?1 AND json_extract(record,'$.delivered') IS NULL",
                [reference],
            )?;
            Ok(())
        })
        .unwrap();
}

async fn until_idle(
    runner: &Arc<Runner>,
    owner: &Binding,
    request: Value,
) -> Result<Value, Refusal> {
    let mut last = Value::Null;
    end_turn(runner, &owner.session_ref().unwrap());
    for _ in 0..200 {
        last = match call(runner, owner, FREEZE, request.clone()).await {
            Ok(answer) => answer,
            // The numbers of the session's messages are still being filled in.
            Err(refused) if refused.code == "transient" => {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                last = json!(refused);
                continue;
            }
            Err(refused) => {
                let why = runner.why_unsealed(&owner.session_ref().unwrap());
                println!("freeze refused: {refused:?}, not sealed because: {why:?}");
                return Err(refused);
            }
        };
        if last["idle"] == true {
            let why = runner.why_unsealed(&owner.session_ref().unwrap());
            assert_eq!(why, None, "every message of these chats can be sealed");
            return Ok(last);
        }
        assert_eq!(last["idle"], false);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let why = call(runner, owner, FREEZE, json!({})).await;
    panic!("the source never got idle: {last}, {why:?}");
}

fn export_request(move_id: &str, frozen: &Value) -> Value {
    json!({"move_id": move_id, "through_mid": frozen["through"]["mid"],
        "reader": "thalamus-harness", "request_key": format!("{move_id}/export"), "sealed": true})
}

fn import_request(move_id: &str, to: &str, frozen: &Value, package: &Value) -> Value {
    json!({"package": {"runner_module": "thalamus-harness", "package_id": package["package_id"],
            "bytes": package["bytes"], "sha256": package["sha256"]},
        "move_id": move_id, "to": to, "model": model(to),
        "session_name": format!("chat-{move_id}"),
        "request_key": format!("{move_id}/import"),
        "sealed": {"parts": frozen["sealed"]["parts"]}})
}

/// The coordinator's route to the new chat `name` on harness `to`.
fn destination_route(owner: &Binding, to: &str, name: &str) -> Binding {
    let mut route = owner.clone();
    route.identity = subc_protocol::BindIdentity::new(to, name);
    route
}

/// Where a first view cuts.
#[derive(Clone, Copy, PartialEq)]
enum FirstCut {
    Translated,
    Border,
}

fn staged(rig: &Rig) -> (Intent, state::Ready) {
    let (intent, _, ready) = rig
        .runner
        .store
        .read(&rig.key, |tx| state::at_source(tx.tx, &rig.key))
        .unwrap()
        .unwrap();
    (intent, ready.unwrap())
}

fn first_view(version: u64, through: &str) -> View {
    let summary = EditOp::Insert {
        at: InsertAt::Start,
        message: InsertedMessage::new("head", Role::User, vec!["summary".into()]),
    };
    let cut = EditOp::Cut {
        through: through.into(),
    };
    View::seal(
        version,
        vec![Edit::new(version, summary), Edit::new(version, cut)],
    )
}

/// `view` with a drop for each signed part that it breaks: a provider owes these to a model
/// whose signatures cover the messages before them.
fn without_broken_signatures(
    mut view: View,
    list: &cortexkit_role_compaction::move_list::MoveList,
) -> View {
    use cortexkit_compaction_view::rules::{invalid_signed_parts, Floor};
    let entries: Vec<_> = list.messages.iter().map(|row| row.entry.clone()).collect();
    loop {
        let broken = invalid_signed_parts(&entries, &view.edits, &list.rules, Floor::none());
        if broken.is_empty() {
            return view;
        }
        let mut edits = view.edits;
        edits.extend(broken.into_iter().map(|(mid, part)| {
            let part = Some(part);
            Edit::new(view.version, EditOp::Drop { mid, part })
        }));
        view = View::seal(view.version, edits);
    }
}

/// Install the first view and start the destination, as the coordinator does after an import.
/// The start is the write that the runner's `harness.host_start` makes once the harness runs.
async fn start(
    world: &mut World,
    rig: &Rig,
    imported: &Value,
    first_cut: FirstCut,
) -> (Intent, View) {
    let new = imported["session_ref_new"].as_str().unwrap();
    let (intent, ready) = rig.runner.test_staged_at(new).unwrap();
    let ready = ready.unwrap();
    let border = intent.border.clone().unwrap();
    let through = match first_cut {
        FirstCut::Translated => &ready.cut,
        FirstCut::Border => &border.mid,
    };
    let view =
        without_broken_signatures(first_view(1, through), &packaged::list_of(world, &intent));
    let route = destination_route(
        &owner_of(rig),
        intent.setup_target(imported),
        &intent.route_name(),
    );
    assert_ne!(
        intent.route_name(),
        intent.native(),
        "the name isn't the harness's id"
    );
    let answer = json!({"version": 1, "checksum": view.checksum});
    for params in [
        json!({"view": view}),
        json!({"view": view, "tag_checkpoint": border.tag_checkpoint.max(ready.tag_floor)}),
    ] {
        let installed = call(&rig.runner, &route, INSTALL_FIRST_VIEW, params)
            .await
            .unwrap();
        assert_eq!(installed, answer);
    }
    started(world, rig, imported, intent, view)
}

/// The second half of [`start`]: the host start itself.
fn started(
    world: &mut World,
    rig: &Rig,
    imported: &Value,
    intent: Intent,
    view: View,
) -> (Intent, View) {
    let mut session = rig.runner.session(&rig.key).unwrap().unwrap();
    session.harness = intent.setup_target(imported).into();
    session.session = intent.route_name();
    // Host start begins a line of its own, and the staged one takes its place.
    session.lineage = format!("lin_started_{}", intent.id.simple());
    session.launch.session_ref.clone_from(&intent.destination);
    session.launch.native_id = Some(serde_json::from_value(json!(intent.native())).unwrap());
    if session.harness == Shape::ClaudeCode.harness() {
        world.claude.push(intent.destination.clone());
    }
    // The host asks how the chat names its steps before this write, when it launches the agent,
    // and again at every later start.
    let names = || rig.runner.step_names(&intent.destination, intent.id);
    // Only behind closed messages can another conversation of the chat have the same steps.
    let expected = match &intent.border {
        Some(border) if border.ordinal > 0 => StepNames::after_border(intent.id),
        _ => StepNames::plain(),
    };
    assert_eq!(names().unwrap(), expected, "before the start is recorded");
    rig.runner
        .store
        .write(&intent.destination, |tx| {
            tx.put_session(&session, rig.runner.now())?;
            assert!(runner_snapshot::take_pending(tx.tx, &intent.destination).unwrap());
            state::commit(tx.tx, &intent)
        })
        .unwrap();
    assert_eq!(names().unwrap(), expected, "after the start");
    (intent, view)
}

/// The harness of an imported chat's session reference isn't in the intent's public form.
trait SetupTarget {
    fn setup_target(&self, imported: &Value) -> &'static str;
}

impl SetupTarget for Intent {
    fn setup_target(&self, imported: &Value) -> &'static str {
        let name = imported["session_id_new"].as_str().unwrap();
        [
            Shape::Opencode2.harness(),
            Shape::ClaudeCode.harness(),
            Shape::Pi.harness(),
            ANTIGRAVITY,
        ]
        .into_iter()
        .find(|harness| route_session_ref(harness, name) == self.destination)
        .unwrap()
    }
}

/// The started destination as a chat of its own: its harness lists the messages it was given,
/// and the runner has taken them in.
fn chat_at(world: &World, source: &Rig, shape: Shape, intent: &Intent, view: &View) -> Rig {
    let rows = match shape {
        Shape::ClaudeCode => {
            let files = Files::new(&world.root(), intent, hosts());
            journal_rows(&std::fs::read(files.file.unwrap()).unwrap())
        }
        Shape::Pi => {
            let files = Files::new(&world.root(), intent, hosts());
            pi_rows(&std::fs::read(files.file.unwrap()).unwrap())
        }
        Shape::Opencode2 => world.moves.opencode.lock().unwrap()[&intent.native()]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["type"] != "compaction")
            .cloned()
            .collect(),
    };
    chat_on(world, source, (shape, shape.harness()), rows, intent, view)
}

/// [`chat_at`] for a harness whose own `rows` are given. `shape` is what the rig takes it for.
fn chat_on(
    world: &World,
    source: &Rig,
    (shape, name): (Shape, &'static str),
    rows: Vec<Value>,
    intent: &Intent,
    view: &View,
) -> Rig {
    let rig = taken_over(world, source, shape, name, rows, intent, view);
    if name == ANTIGRAVITY {
        packaged::index(&rig, name, Some(&packaged::Steps::new(rig.host.clone())));
    } else {
        rig.index();
    }
    rig
}

/// The chat that `intent` moved to `harness`, which lists `rows`. Its messages aren't taken in
/// yet.
fn taken_over(
    world: &World,
    source: &Rig,
    shape: Shape,
    harness: &str,
    rows: Vec<Value>,
    intent: &Intent,
    view: &View,
) -> Rig {
    let mut rig = source.sibling("placeholder");
    source
        .runner
        .store
        .write(&rig.key, |tx| {
            for table in ["harness_runner_session", "runner_compaction_session"] {
                tx.tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    [&rig.key],
                )?;
            }
            // Host start lets the intake take the newest message in like the others.
            tx.tx.execute(
                "DELETE FROM harness_runner_message_index WHERE session_ref=?1",
                [&intent.destination],
            )
        })
        .unwrap();
    let host = &world.harnesses[harness].rows;
    *host.rows.lock().unwrap() = rows;
    rig.host = host.clone();
    rig.shape = shape;
    rig.key.clone_from(&intent.destination);
    rig.provider.identity = subc_protocol::BindIdentity::new(harness, intent.route_name());
    rig.version = view.version;
    rig.runner = world.runner();
    // The generation the rig's intake expects of a line it may append to.
    rig.rewrite(|session| session.lineage_generation = LINEAGE);
    rig.runner = world.runner();
    rig
}

struct Moved {
    frozen: Value,
    imported: Value,
    intent: Intent,
    view: View,
}

/// Freeze, export, import and start, each on a runner of its own.
async fn move_chat(world: &mut World, rig: &mut Rig, move_id: &str, to: &str) -> Moved {
    move_chat_cut(world, rig, move_id, to, FirstCut::Translated).await
}

async fn move_chat_cut(
    world: &mut World,
    rig: &mut Rig,
    move_id: &str,
    to: &str,
    first_cut: FirstCut,
) -> Moved {
    let owner = owner_of(rig);
    let frozen = freeze(&rig.runner, &owner, move_id, to).await.unwrap();
    rig.runner = world.runner();
    let again = freeze(&rig.runner, &owner, move_id, to).await.unwrap();
    assert_eq!(again, frozen, "the kept answer");

    let request = export_request(move_id, &frozen);
    let package = call(&rig.runner, &owner, "harness_move.export", request.clone())
        .await
        .unwrap();
    rig.runner = world.runner();
    let again = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    assert_eq!(again, package, "the kept answer");

    let route = destination_route(&owner, to, &format!("chat-{move_id}"));
    let request = import_request(move_id, to, &frozen, &package);
    let imported = call(&rig.runner, &route, "harness_move.import", request.clone())
        .await
        .unwrap();
    rig.runner = world.runner();
    let again = call(&rig.runner, &route, "harness_move.import", request)
        .await
        .unwrap();
    assert_eq!(again, imported, "the kept answer");

    // Between the import and the start the session isn't left yet.
    let leave = json!({"move_id": move_id, "request_key": format!("{move_id}/leave")});
    let early = call(&rig.runner, &owner, "sealed_history.leave", leave.clone())
        .await
        .unwrap_err();
    assert_eq!(early.code, "session_not_frozen");

    let (intent, view) = start(world, rig, &imported, first_cut).await;
    rig.runner = world.runner();
    for _ in 0..2 {
        let left = call(&rig.runner, &owner, "sealed_history.leave", leave.clone())
            .await
            .unwrap();
        assert_eq!(left, json!({}));
        rig.runner = world.runner();
    }
    Moved {
        frozen,
        imported,
        intent,
        view,
    }
}

fn mids(rig: &Rig) -> Vec<String> {
    let rows = rig.host.rows.lock().unwrap();
    rows.iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

/// The ids and the text of the messages up to `last`, read through the chat's current session.
async fn closed_messages(
    runner: &Arc<Runner>,
    owner: &Binding,
    last: u64,
) -> Vec<(u64, String, String)> {
    let mut read = Vec::new();
    let mut from = 1;
    while from <= last {
        let page = dispatch(
            runner,
            owner,
            "session.read",
            json!({"from_ordinal": from, "limit": 7, "include_sealed": true}),
        )
        .await
        .unwrap();
        assert_eq!(page["row_shape"], "broca", "{page}");
        for row in page["messages"].as_array().unwrap() {
            read.push((
                row["ordinal"].as_u64().unwrap(),
                row["mid"].as_str().unwrap().to_owned(),
                row["message"].to_string(),
            ));
        }
        // A session that has taken in nothing after the border ends with it.
        from = match page["next_from_ordinal"].as_u64() {
            Some(next) => next,
            None => read.last().unwrap().0 + 1,
        };
    }
    assert_eq!(from, last + 1, "the page ends at the border");
    read
}

fn border_of(frozen: &Value) -> u64 {
    let parts = frozen["sealed"]["parts"].as_array().unwrap();
    parts.last().unwrap()["through"]["ordinal"]
        .as_u64()
        .unwrap()
}

fn sealed_parts(frozen: &Value) -> Vec<SealedPart> {
    serde_json::from_value(frozen["sealed"]["parts"].clone()).unwrap()
}

/// Every operation that a left session refuses, and the ones it still answers.
async fn assert_left(rig: &Rig) {
    assert_only_answers_what_was(rig).await;
    let owner = owner_of(rig);
    let release = dispatch(&rig.runner, &owner, "session.release", json!({})).await;
    assert_eq!(release.unwrap_err().code, "sealed_part_in_use");
}

/// The chat has left the session, whoever holds its messages now.
async fn assert_only_answers_what_was(rig: &Rig) {
    let owner = owner_of(rig);
    let mut stranger = owner.clone();
    stranger.principal = Some(Principal::Reserved {
        module_id: "stranger".into(),
    });
    let provider = &rig.provider;
    for (binding, method, params) in [
        (
            &owner,
            "session.send",
            json!({"prompt": "late", "send_id": "late"}),
        ),
        (&owner, "session.read", json!({"include_sealed": true})),
        (&owner, "session.history", json!({})),
        (&owner, "session.head", json!({})),
        (&owner, "session.adopt", json!({"send_id": "late"})),
        (&owner, "harness.host_start", json!({"send_id": "late"})),
        (
            provider,
            "session.entries",
            json!({"select": {"by": "after"}}),
        ),
        (provider, "session.apply_view", json!({"view": {}})),
    ] {
        let refused = dispatch(&rig.runner, binding, method, params)
            .await
            .unwrap_err();
        assert_eq!(refused.code, "session_left", "{method}: {refused:?}");
    }
    let refused = rig
        .runner
        .subscribe(&owner, &json!({}))
        .await
        .err()
        .unwrap();
    assert_eq!(refused.code, "session_left");
    for (method, params) in [
        (FREEZE, json!({})),
        (FREEZE, freeze_request("again", "again", OPENCODE2, None)),
    ] {
        let refused = call(&rig.runner, &owner, method, params).await.unwrap_err();
        assert_eq!(refused.code, "session_left", "{method}");
    }
    for (method, params) in [
        ("session.send_status", json!({"send_id": "first"})),
        ("run.status", json!({"run_id": "run-never-made"})),
        ("run.result", json!({"run_id": "run-never-made"})),
    ] {
        // What is still answered is answered to the same callers as before the move.
        let refused = dispatch(&rig.runner, &stranger, method, params.clone())
            .await
            .unwrap_err();
        assert_eq!(refused.code, "scope_owner_mismatch", "{method}");
        let answer = dispatch(&rig.runner, &owner, method, params).await;
        assert!(
            !matches!(&answer, Err(refused) if refused.code == "session_left"),
            "{method}: {answer:?}"
        );
    }
}

/// Nothing goes on for a session that its chat has left: its harness has ended it, and its
/// compaction provider isn't told of it again and again.
async fn assert_at_rest(world: &World, rig: &Rig) {
    let reference = owner_of(rig).session_ref().unwrap();
    let session = rig.runner.session(&reference).unwrap().unwrap();
    let host = session.host.expect("a started session").id.0;
    let harness = &world.harnesses[session.harness.as_str()];
    let notices = || world.mc.calls_to("compaction.notice").len();
    let told = notices();
    rig.runner.compaction_wrote(&reference);
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !harness.stopped.lock().unwrap().contains(&host)
            || rig.runner.notice_waits(&reference)
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the left session is stopped and its notice given up");
    assert_eq!(notices(), told, "the provider hears nothing of it");
}

/// A turn at the chat's current harness, so that the next cut has something to close.
async fn take_turns(rig: &mut Rig, turns: usize) {
    let (system, tools) = surface();
    for _ in 0..turns {
        let before = rig.next();
        rig.prompt();
        new_ids(rig, before);
        rig.index();
        rig.step(&system, &tools).await;
        // What OpenCode adds here is sealed later ([`usual`]).
        if rig.shape != Shape::Opencode2 {
            rig.reply();
            new_ids(rig, before);
            rig.index();
            rig.step(&system, &tools).await;
        }
        let n = rig.next();
        rig.push(answer(rig.shape, n, rig.at_ms + 1));
        new_ids(rig, before);
        rig.index();
    }
}

#[tokio::test]
async fn a_chat_moves_twice_and_every_session_reads_its_old_messages() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = usual(from).await;
        let ids = mids(&first);
        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        assert_left(&first).await;
        assert_at_rest(&world, &first).await;
        let border = border_of(&moved.frozen);
        let parts = sealed_parts(&moved.frozen);
        check_parts(&parts).unwrap();
        assert_eq!(parts.len(), 1, "{case}");
        assert_eq!(moved.imported["session_ref_new"], moved.intent.destination);

        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        let read = closed_messages(&second.runner, &owner_of(&second), border).await;
        assert_eq!(
            read.iter().map(|row| row.1.clone()).collect::<Vec<_>>(),
            ids[..border as usize],
            "{case}"
        );
        assert!(read[0].2.contains("[0]"), "{case}: {}", read[0].2);

        // The chat goes on, closes more messages, and goes back.
        take_turns(&mut second, 4).await;
        second.hand_over(4).await;
        second.step(&system, &tools).await;
        let back = move_chat(&mut world, &mut second, "two", from.harness()).await;
        assert_left(&second).await;
        let grown = sealed_parts(&back.frozen);
        check_successor(&parts, &grown).unwrap();
        assert_eq!(grown.len(), 1, "{case}: the same part grows");
        let last = border_of(&back.frozen);
        assert!(last > border, "{case}");

        let mut third = chat_at(&world, &second, from, &back.intent, &back.view);
        third.step(&system, &tools).await;
        let again = closed_messages(&third.runner, &owner_of(&third), last).await;
        assert_eq!(again[..border as usize], read, "{case}");
        assert_eq!(again.len() as u64, last, "{case}");

        // One part holds messages of three sessions, and goes only when the chat is gone.
        let part = &grown[0];
        let release = json!({"part": {"store": part.store, "locator": part.locator,
            "incarnation": part.incarnation}, "request_key": "release"});
        let owner = owner_of(&third);
        let in_use = call(
            &third.runner,
            &owner,
            "sealed_history.release_part",
            release.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(in_use.code, "sealed_part_in_use", "{case}");
        third.runner = world.runner();
        dispatch(&third.runner, &owner, "session.release", json!({}))
            .await
            .unwrap();
        for _ in 0..2 {
            let gone = call(
                &third.runner,
                &owner,
                "sealed_history.release_part",
                release.clone(),
            )
            .await
            .unwrap();
            assert_eq!(gone, json!({"released": true}), "{case}: and its replay");
            third.runner = world.runner();
        }
        let mut other_key = release;
        other_key["request_key"] = json!("release again");
        let gone = call(
            &third.runner,
            &owner,
            "sealed_history.release_part",
            other_key,
        )
        .await
        .unwrap();
        assert_eq!(gone, json!({"released": false}), "{case}");
        for session in [&first.key, &second.key] {
            let left = third.runner.session(session).unwrap().unwrap();
            assert!(left.expired_at.is_some(), "{case}: {session} is deleted");
        }
        assert_eq!(rows_left(&world), (0, 0, 0), "{case}");
    }
}

/// Between a switch and the chat's first message there, the first view waits. Before that message
/// the person can switch the chat again, or make the provider hand over a newer view.
#[tokio::test]
async fn a_chat_can_change_before_its_first_message_after_a_switch() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        for newer_view in [false, true] {
            for switches_again in [false, true] {
                let case = format!("{from:?} to {to:?}, {newer_view}, {switches_again}");
                let (mut world, mut first) = usual(from).await;
                let ids = mids(&first);
                let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
                let border = border_of(&moved.frozen);
                let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
                second.version = moved.view.version;
                if newer_view {
                    second.hand_over(1).await;
                }
                let newest = second.version;
                let (last, mut chat) = if switches_again {
                    second.mc.unrecorded.store(false, Ordering::SeqCst);
                    let known = second.mc.calls_to("compaction.setup").len();
                    let on = move_chat(&mut world, &mut second, "two", from.harness()).await;
                    let setups = second.mc.calls_to("compaction.setup");
                    assert_eq!(setups.len(), known + 1, "{case}");
                    let applied = &setups[known]["params"]["applied_view"]["version"];
                    assert_eq!(*applied, json!(moved.view.version), "{case}");
                    assert!(border_of(&on.frozen) >= border, "{case}");
                    let third = chat_at(&world, &second, from, &on.intent, &on.view);
                    (border_of(&on.frozen), third)
                } else {
                    (border, second)
                };
                chat.step(&system, &tools).await;
                let views = chat.runner.compaction().unwrap();
                let applied = views.sessions.views(&chat.key).unwrap().applied.clone();
                let version = applied.unwrap().version;
                assert!(switches_again || version == newest, "{case}: {version}");
                let read = closed_messages(&chat.runner, &owner_of(&chat), last).await;
                let read: Vec<_> = read.iter().map(|row| row.1.clone()).collect();
                assert_eq!(read[..border as usize], ids[..border as usize], "{case}");
                take_turns(&mut chat, 1).await;
            }
        }
    }
}

/// A side question can come before the chat's first message after a switch. Its request is made
/// from the chat's messages, and the older ones are only in the summary of the first view.
#[tokio::test]
async fn a_side_question_right_after_a_switch_has_the_summary() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let (mut world, mut first) = usual(from).await;
        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.version = moved.view.version;
        second.hand_over(1).await;
        // The later view waits for the chat's own next request, as in every chat.
        for _ in 0..2 {
            let asked = second.runner.fork_view_version_for_test(&second.key).await;
            assert_eq!(asked, Some(moved.view.version), "{from:?} to {to:?}");
        }
        second.step(&system, &tools).await;
        let asked = second.runner.fork_view_version_for_test(&second.key).await;
        assert_eq!(asked, Some(second.version), "{from:?} to {to:?}");
    }
}

/// How many parts, sessions with a part, and moves the store still names.
fn rows_left(world: &World) -> (u64, u64, u64) {
    world
        .store
        .with_read(|conn| {
            let count = |table: &str| {
                conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
            };
            Ok((
                count("harness_runner_closed_part")? as u64,
                count("harness_runner_closed_session")? as u64,
                count("harness_runner_sealed_move")? as u64,
            ))
        })
        .unwrap()
}

#[tokio::test]
async fn a_chat_moves_to_antigravity_and_reads_its_old_messages_there() {
    let shape = Shape::Opencode2;
    let (mut world, mut rig) = usual(shape).await;
    let ids = mids(&rig);
    let moved = move_chat(&mut world, &mut rig, "one", ANTIGRAVITY).await;
    assert_left(&rig).await;
    let border = border_of(&moved.frozen);
    let steps = world.moves.antigravity.lock().unwrap()[&moved.intent.id].clone();
    assert!(!steps.is_empty());
    let first_moved = steps[0]["text"].as_str().unwrap();
    // The message at the applied cut is the first one that travels.
    assert_eq!(first_moved, format!("answer {border}"));
    let route = destination_route(&owner_of(&rig), ANTIGRAVITY, &moved.intent.route_name());
    let runner = world.runner();
    let read = closed_messages(&runner, &route, border).await;
    assert_eq!(
        read.into_iter().map(|row| row.1).collect::<Vec<_>>(),
        ids[..border as usize]
    );
}

/// The freeze knows how large the last request was, and that it went out under the view that
/// applies, also when the module was restarted since the chat's last turn.
#[tokio::test]
async fn the_freeze_says_whether_the_messages_in_use_fit() {
    let shape = Shape::Opencode2;
    let (system, tools) = surface();
    // The rig's replies report 123,000 input tokens, cache included.
    for (limit, stepped, fits) in [
        (Some(123_000), true, true),
        (Some(122_999), true, false),
        (None, true, false),
        (Some(1_000_000), false, false),
    ] {
        for restarted in [false, true] {
            let (world, mut rig) = usual(shape).await;
            if stepped {
                rig.step(&system, &tools).await;
                rig.reply();
                rig.index();
            }
            if restarted {
                rig.runner = world.runner();
            }
            let owner = owner_of(&rig);
            let request = freeze_request("one", "k", CLAUDE_CODE, limit);
            let answer = until_idle(&rig.runner, &owner, request).await.unwrap();
            let case = format!("{limit:?} stepped {stepped} restarted {restarted}");
            assert_eq!(answer["sealed"]["fits"], fits, "{case}");
            assert_eq!(
                answer["sealed"].get("size"),
                stepped.then_some(json!(123_000)).as_ref(),
                "{case}"
            );
            if restarted {
                if let Some(dir) = std::env::var_os("THALAMUS_FREEZE_SIZE_SAMPLES") {
                    let name = match (stepped, limit, fits) {
                        (false, _, _) => "unmeasured",
                        (_, None, _) => "no-limit",
                        (_, _, true) => "fits",
                        _ => "too-large",
                    };
                    std::fs::write(
                        std::path::Path::new(&dir).join(format!("{name}.json")),
                        serde_json::to_vec_pretty(&answer).unwrap(),
                    )
                    .unwrap();
                }
            }
        }
    }
}

/// A summary made for a switch is a view that no request has used yet. The chat leaves with
/// that view's cut, and a turn that is going keeps the view it started with.
#[tokio::test]
async fn a_freeze_takes_the_view_that_waits_for_the_next_request() {
    async fn applied(rig: &Rig) -> Value {
        let body = json!({"method":"session.applied_view","params":{}}).to_string();
        let answer = Box::pin(rig.runner.dispatch(&rig.provider, body.as_bytes())).await;
        let answer: Value = serde_json::from_str(&answer.unwrap()).unwrap();
        answer["view"]["version"].clone()
    }
    for shape in [Shape::Opencode2, Shape::ClaudeCode] {
        let (_world, mut rig) = usual(shape).await;
        let to = match shape {
            Shape::ClaudeCode => OPENCODE2,
            _ => CLAUDE_CODE,
        };
        let owner = owner_of(&rig);
        let before = applied(&rig).await;
        rig.hand_over(per_turn(shape)).await;
        assert_eq!(applied(&rig).await, before, "{shape:?}: no request came");

        let request = freeze_request("one", "one/freeze", to, None);
        begin_turn(&rig);
        let busy = call(&rig.runner, &owner, FREEZE, request).await.unwrap();
        assert_eq!(busy["idle"], false, "{shape:?}: {busy}");
        assert_eq!(applied(&rig).await, before, "{shape:?}: a turn is going");

        let frozen = freeze(&rig.runner, &owner, "one", to).await.unwrap();
        let after = applied(&rig).await;
        assert!(after.as_u64() > before.as_u64(), "{shape:?}: {after}");
        let through = frozen["sealed"]["parts"][0]["through"]["ordinal"].as_u64();
        let newest = frozen["through"]["source_entry"].as_u64().unwrap();
        // The summary ends with the turn before the newest one, and the border lies just
        // before the message it ends with.
        let turn = per_turn(shape) as u64;
        assert!(
            (newest - 2 * turn..newest - turn).contains(&through.unwrap()),
            "{shape:?}: {frozen}"
        );

        // A summary that is made only after the first freeze counts with the next one, and
        // the package from before is gone.
        let mut export = export_request("one", &frozen);
        export["reader"] = json!("broca");
        let package = call(&rig.runner, &owner, "harness_move.export", export).await;
        let page = json!({"package_id": package.unwrap()["package_id"], "offset": 0, "limit": 10});
        let method = "harness_move.package_page";
        let there = call(&rig.runner, &owner, method, page.clone()).await;
        assert!(there.is_ok(), "{shape:?}: {there:?}");
        rig.hand_over(1).await;
        let request = freeze_request("one", "one/again", to, None);
        let again = until_idle(&rig.runner, &owner, request).await.unwrap();
        assert!(applied(&rig).await.as_u64() > after.as_u64(), "{shape:?}");
        let later = again["sealed"]["parts"][0]["through"]["ordinal"].as_u64();
        assert!(later > through, "{shape:?}: {again}");
        let gone = call(&rig.runner, &owner, method, page).await;
        assert_eq!(
            gone.unwrap_err().code,
            "harness_move_package_gone",
            "{shape:?}"
        );
    }
}

/// A chat that switches before its first request since the module started: the provider reads it
/// again before it is held, because it may know messages by ids of an earlier version.
#[tokio::test]
async fn a_freeze_sets_the_provider_up_that_this_process_has_not_told_yet() {
    for shape in [Shape::Opencode2, Shape::ClaudeCode] {
        let (_world, rig) = usual(shape).await;
        let to = match shape {
            Shape::ClaudeCode => OPENCODE2,
            _ => CLAUDE_CODE,
        };
        let owner = owner_of(&rig);
        rig.mc.unrecorded.store(false, Ordering::SeqCst);
        begin_turn(&rig);
        let request = freeze_request("one", "one/freeze", to, None);
        call(&rig.runner, &owner, FREEZE, request).await.unwrap();
        let setups = || rig.mc.calls_to("compaction.setup").len();
        assert_eq!(setups(), 0, "{shape:?}: a turn that is going sends its own");

        freeze(&rig.runner, &owner, "one", to).await.unwrap();
        assert_eq!(setups(), 1, "{shape:?}");
        let again = freeze_request("one", "one/again", to, None);
        until_idle(&rig.runner, &owner, again).await.unwrap();
        assert_eq!(setups(), 1, "{shape:?}: once for this process");
    }
}

/// While messages are left to seal, nothing is held; the hold comes with the first answer
/// that doesn't say `sealing`.
#[tokio::test]
async fn a_freeze_holds_nothing_while_it_seals() {
    let (world, rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    world.vault.slow.store(true, Ordering::SeqCst);
    end_turn(&rig.runner, &rig.key);
    let request = freeze_request("one", "k", CLAUDE_CODE, None);
    for _ in 0..2 {
        let answer = call(&rig.runner, &owner, FREEZE, request.clone())
            .await
            .unwrap();
        let border = answer["sealing"]["total"].as_u64().unwrap();
        assert_eq!(
            answer,
            json!({"idle": false, "queued": 0, "sealing": {"done": 0, "total": border}})
        );
        rig.runner.check_move_intake(&rig.key).unwrap();
        assert_eq!(rows_left(&world).2, 0);
    }
    // An abort has nothing to lift.
    let abort = json!({"move_id": "one", "request_key": "abort"});
    assert_eq!(
        call(&rig.runner, &owner, ABORT, abort).await.unwrap(),
        json!({})
    );
    world.vault.slow.store(false, Ordering::SeqCst);
    let answer = freeze(&rig.runner, &owner, "one", CLAUDE_CODE).await;
    assert!(answer.unwrap()["sealed"].is_object());
    assert_eq!(
        rig.runner.check_move_intake(&rig.key).unwrap_err().code,
        "session_moving"
    );
}

#[tokio::test]
async fn sealed_freeze_refuses_the_current_harness_without_holding_the_chat() {
    let (_world, rig) = usual(Shape::Opencode2).await;
    let refusal = freeze(&rig.runner, &owner_of(&rig), "same-program", OPENCODE2)
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_unsupported");
    rig.runner.check_move_intake(&rig.key).unwrap();
}

#[tokio::test]
async fn a_freeze_belongs_to_one_move_and_one_key() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    rig.runner = world.runner();
    let other = freeze(&rig.runner, &owner, "two", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(other.code, "session_moving");
    let reused = freeze_request("one", "one/freeze", ANTIGRAVITY, None);
    let reused = call(&rig.runner, &owner, FREEZE, reused).await.unwrap_err();
    assert_eq!(reused.code, "harness_move_key_reused");
    let mut stranger = owner.clone();
    stranger.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let refused = call(
        &rig.runner,
        &stranger,
        "sealed_history.leave",
        json!({"move_id": "one", "request_key": "k"}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "harness_move_not_permitted");

    // Abort lifts it, also after a restart, and may be repeated.
    let abort = json!({"move_id": "one", "request_key": "abort"});
    for _ in 0..2 {
        assert_eq!(
            call(&rig.runner, &owner, ABORT, abort.clone())
                .await
                .unwrap(),
            json!({})
        );
        rig.runner = world.runner();
        rig.runner.check_move_intake(&rig.key).unwrap();
    }
    move_chat(&mut world, &mut rig, "two", CLAUDE_CODE).await;
}

/// A caller that waited too long asks again with the same key while the package is still written.
/// Both calls name the same package, and the import can read it.
#[tokio::test]
async fn an_export_asked_for_again_while_it_runs_gives_the_same_package() {
    let (_world, first) = usual(Shape::Opencode2).await;
    let owner = owner_of(&first);
    let frozen = freeze(&first.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let request = export_request("one", &frozen);
    let ask = || {
        call(
            &first.runner,
            &owner,
            "harness_move.export",
            request.clone(),
        )
    };
    let (package, again) = tokio::join!(ask(), ask());
    let package = package.unwrap();
    assert_eq!(again.unwrap(), package);
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let request = import_request("one", CLAUDE_CODE, &frozen, &package);
    call(&first.runner, &route, "harness_move.import", request)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_locked_vault_refuses_both_freezes_without_holding_either_chat() {
    async fn assert_accepts_a_notice(rig: &Rig, owner: &Binding) {
        let accepted = dispatch(
            &rig.runner,
            owner,
            "session.send",
            json!({
                "prompt":"Still taking messages", "send_id":"while-locked", "notice":true,
                "delivery":["tool_result", "steer"],
            }),
        )
        .await
        .unwrap();
        assert_eq!(accepted["state"], "pending");
    }

    let (system, tools) = surface();
    let (mut world, mut first) = usual(Shape::Opencode2).await;
    world.vault.locked.store(true, Ordering::SeqCst);
    let owner = owner_of(&first);
    let refused = freeze(&first.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable");
    assert_eq!(refused.detail, Some(json!({"reason": "key_unavailable"})));
    first.runner.check_move_intake(&first.key).unwrap();
    assert!(first
        .runner
        .store
        .read(&first.key, |tx| state::hold_at_source(tx.tx, &first.key))
        .unwrap()
        .is_none());
    assert_accepts_a_notice(&first, &owner).await;

    world.vault.locked.store(false, Ordering::SeqCst);
    first.runner = world.runner();
    let moved = move_chat(&mut world, &mut first, "one", CLAUDE_CODE).await;
    let mut second = chat_at(
        &world,
        &first,
        Shape::ClaudeCode,
        &moved.intent,
        &moved.view,
    );
    second.step(&system, &tools).await;
    take_turns(&mut second, 4).await;
    second.hand_over(4).await;
    second.step(&system, &tools).await;
    let owner = owner_of(&second);
    let plain = json!({"move_id": "two", "request_key": "plain"});
    let refused = call(&second.runner, &owner, FREEZE, plain)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_required");

    world.vault.locked.store(true, Ordering::SeqCst);
    second.runner = world.runner();
    second.runner.fill_numbers_now(&second.key).await;
    let refused = freeze(&second.runner, &owner, "two", OPENCODE2)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable");
    assert_eq!(refused.detail, Some(json!({"reason": "key_unavailable"})));
    second.runner.check_move_intake(&second.key).unwrap();
    assert!(second
        .runner
        .store
        .read(&second.key, |tx| state::hold_at_source(tx.tx, &second.key))
        .unwrap()
        .is_none());
    assert_accepts_a_notice(&second, &owner).await;
    world.vault.locked.store(false, Ordering::SeqCst);
    second.runner = world.runner();
    let answer = freeze(&second.runner, &owner, "two", OPENCODE2)
        .await
        .unwrap();
    assert_eq!(answer["idle"], true);
    assert!(answer["sealed"].is_object());
}

/// The free space that a change of program needs.
const FLOOR: u64 = 512 * 1024 * 1024;

/// A later summary leaves more to seal while the chat is already held for its move.
#[tokio::test]
async fn sealed_freeze_lets_go_of_a_held_chat_when_the_disk_has_filled_up() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    assert!(rig.runner.check_move_intake(&rig.key).is_err());
    rig.hand_over(1).await;

    world.available_archive_bytes = Some(FLOOR - 1);
    rig.runner = world.runner();
    let request = freeze_request("one", "one/again", CLAUDE_CODE, None);
    let refused = until_idle(&rig.runner, &owner, request).await.unwrap_err();
    assert_eq!(refused.detail.unwrap()["reason"], "not_enough_space");
    rig.runner.check_move_intake(&rig.key).unwrap();
    assert!(state_of(&rig).is_none());
}

#[tokio::test]
async fn sealed_freeze_refuses_low_archive_space_before_holding_the_chat() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    world.available_archive_bytes = Some(FLOOR - 1);
    rig.runner = world.runner();
    let owner = owner_of(&rig);
    let refused = freeze(&rig.runner, &owner, "low-space", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable");
    assert_eq!(
        refused.detail,
        Some(json!({
            "reason": "not_enough_space",
            "free_bytes": FLOOR - 1,
            "needed_bytes": FLOOR,
        }))
    );
    assert_eq!(
        refused.message,
        "the disk has 511 MiB free, and moving this chat needs 512 MiB"
    );
    rig.runner.check_move_intake(&rig.key).unwrap();

    let health = crate::health::Health::default();
    health.runner(&rig.runner);
    let (_, _, metrics) = health.report();
    let sealed = &metrics["components"]["sealed_history"];
    assert_eq!(sealed["ready"], false);
    assert!(sealed["reason"].as_str().unwrap().contains("5 GiB"));
    assert_eq!(
        sealed["chats"],
        json!({"total": 0, "waiting": 0, "refused": 0}),
        "the move was refused before the job heard of the chat"
    );

    world.available_archive_bytes = Some(FLOOR);
    rig.runner = world.runner();
    let answer = freeze(&rig.runner, &owner, "low-space", CLAUDE_CODE)
        .await
        .unwrap();
    assert_eq!(answer["idle"], true);
    let parts = sealed_parts(&answer);
    assert!(!parts.is_empty());
    let health = crate::health::Health::default();
    health.runner(&rig.runner);
    let (_, _, metrics) = health.report();
    let chats = &metrics["components"]["sealed_history"]["chats"];
    assert_eq!((&chats["total"], &chats["refused"]), (&json!(1), &json!(0)));
    call(
        &rig.runner,
        &owner,
        ABORT,
        json!({"move_id": "low-space", "request_key": "abort"}),
    )
    .await
    .unwrap();

    world.available_archive_bytes = Some(FLOOR - 1);
    rig.runner = world.runner();
    let answer = freeze(&rig.runner, &owner, "already-sealed", CLAUDE_CODE)
        .await
        .unwrap();
    assert_eq!(answer["idle"], true);
    assert_eq!(sealed_parts(&answer), parts);
}

#[tokio::test]
async fn sealed_chat_reopened_without_an_archive_keeps_its_live_messages() {
    let (system, tools) = surface();
    let (mut world, mut first) = usual(Shape::Opencode2).await;
    let moved = move_chat(&mut world, &mut first, "one", CLAUDE_CODE).await;
    let border = border_of(&moved.frozen);
    let mut second = chat_at(
        &world,
        &first,
        Shape::ClaudeCode,
        &moved.intent,
        &moved.view,
    );
    second.step(&system, &tools).await;
    let owner = owner_of(&second);

    // Older builds can reopen the same store without wiring the archive.
    second.runner = world.open_runner(false);
    let recent = dispatch(&second.runner, &owner, "session.read", json!({"limit": 5}))
        .await
        .unwrap();
    let messages = recent["messages"].as_array().unwrap();
    assert!(!messages.is_empty());
    assert!(messages
        .iter()
        .all(|row| row["ordinal"].as_u64().unwrap() > border));
    let refused = dispatch(
        &second.runner,
        &owner,
        "session.read",
        json!({"from_ordinal": 1, "limit": 1}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "sealed_history_not_requested");
    let refused = dispatch(
        &second.runner,
        &owner,
        "session.read",
        json!({"from_ordinal": 1, "limit": 1, "include_sealed": true}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(refused.detail.unwrap()["field"], "include_sealed");
    let refused = freeze(&second.runner, &owner, "after-rollback", OPENCODE2)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable");
    assert_eq!(refused.detail, Some(json!({"reason":"unsupported"})));
    second.runner.check_move_intake(&second.key).unwrap();

    second.runner = world.runner();
    assert_eq!(
        closed_messages(&second.runner, &owner, border).await.len() as u64,
        border
    );
}

#[tokio::test]
async fn a_freeze_waits_for_an_agent_data_cut() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    world
        .store
        .with_conn_fenced(|conn| {
            conn.execute(
                "INSERT INTO runner_move_cut VALUES ('0123456789abcdef0123456789abcdef','[]','prepared')",
                [],
            )?;
            conn.execute(
                "INSERT INTO runner_move_freeze(cut_id,session_ref,runner_session,native_session)
                 VALUES ('0123456789abcdef0123456789abcdef',?1,'s','n')",
                [&rig.key],
            )
        })
        .unwrap();
    rig.runner = world.runner();
    let refused = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "harness_move_conflict");
}

#[tokio::test]
async fn an_export_needs_the_frozen_newest_message() {
    let (_world, rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let newest = mids(&rig).last().unwrap().clone();
    let ask = |move_id: &str, mid: &str, reader: &str, key: &str| {
        json!({"move_id": move_id, "through_mid": mid, "reader": reader, "request_key": key,
            "sealed": true})
    };
    let export = "harness_move.export";
    let early = call(
        &rig.runner,
        &owner,
        export,
        ask("one", &newest, "thalamus-harness", "e"),
    )
    .await
    .unwrap_err();
    assert_eq!(early.code, "harness_move_not_frozen");
    freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    for (request, code, detail) in [
        (
            ask("two", &newest, "thalamus-harness", "e"),
            "harness_move_not_frozen",
            None,
        ),
        (
            ask("one", "msg_old", "thalamus-harness", "e1"),
            "harness_move_source_advanced",
            Some(json!({"newest_mid": newest})),
        ),
    ] {
        let refused = call(&rig.runner, &owner, export, request)
            .await
            .unwrap_err();
        assert_eq!(refused.code, code);
        assert_eq!(refused.detail, detail);
    }
    // A refusal that passes isn't kept under its key.
    let package = call(
        &rig.runner,
        &owner,
        export,
        ask("one", &newest, "thalamus-harness", "e"),
    )
    .await
    .unwrap();
    assert_eq!(package["entries"], 0);
}

#[tokio::test]
async fn an_import_takes_only_what_the_source_exported() {
    let (world, rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let package = call(
        &rig.runner,
        &owner,
        "harness_move.export",
        export_request("one", &frozen),
    )
    .await
    .unwrap();
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let good = import_request("one", CLAUDE_CODE, &frozen, &package);
    let changed = |path: &str, value: Value| {
        let mut request = good.clone();
        *request.pointer_mut(path).unwrap() = value;
        request["request_key"] = json!(path);
        request
    };
    let mut no_parts = good.clone();
    no_parts.as_object_mut().unwrap().remove("sealed");
    let mut no_name = good.clone();
    no_name.as_object_mut().unwrap().remove("session_name");
    let import = "harness_move.import";
    let cases = [
        (
            changed("/package/package_id", json!("pkg_other")),
            "harness_move_package_gone",
            None,
        ),
        (
            changed("/package/sha256", json!("00")),
            "harness_move_package_invalid",
            Some(json!({"reason": "digest_mismatch"})),
        ),
        (
            changed("/package/bytes", json!(1)),
            "harness_move_package_invalid",
            Some(json!({"reason": "digest_mismatch"})),
        ),
        (
            changed("/move_id", json!("two")),
            "harness_move_package_invalid",
            Some(json!({"reason": "move_mismatch"})),
        ),
        (
            changed("/sealed/parts/0/through/ordinal", json!(2)),
            "harness_move_package_invalid",
            Some(json!({"reason": "sealed_mismatch"})),
        ),
        (
            changed("/sealed/parts/0/position", json!("1:1:00:1")),
            "harness_move_package_invalid",
            Some(json!({"reason": "sealed_mismatch"})),
        ),
        (
            // This route has no agent and no folder, and this module has no record of another
            // runner's chat to take them from.
            changed("/package/runner_module", json!("broca")),
            "invalid_request",
            None,
        ),
        (
            no_parts,
            "harness_move_unsupported",
            Some(json!({"harness": CLAUDE_CODE})),
        ),
        (
            changed("/session_name", json!("another-chat")),
            "invalid_params",
            Some(json!({"field": "session_name"})),
        ),
        (
            no_name,
            "invalid_params",
            Some(json!({"field": "session_name"})),
        ),
    ];
    for (request, code, detail) in cases {
        let refused = call(&rig.runner, &route, import, request)
            .await
            .unwrap_err();
        assert_eq!(refused.code, code);
        assert_eq!(refused.detail, detail);
    }
    assert!(state_of(&rig).is_none(), "nothing was staged");

    // The sealed files are gone: no destination is made that couldn't read the old messages.
    let sealed = world.root().join("closed-history");
    let kept = world.root().join("kept");
    std::fs::rename(&sealed, &kept).unwrap();
    let mut fresh = import_request("one", CLAUDE_CODE, &frozen, &package);
    fresh["request_key"] = json!("no files");
    let runner = world.runner();
    let refused = call(&runner, &route, import, fresh).await.unwrap_err();
    assert_eq!(refused.code, "sealed_part_unreadable");
    assert_eq!(
        refused.detail.unwrap()["through"],
        frozen["sealed"]["parts"][0]["through"]
    );
    assert!(state_of(&rig).is_none(), "nothing was staged");
    let _ = std::fs::remove_dir_all(&sealed);
    std::fs::rename(&kept, &sealed).unwrap();
    let package_file = std::fs::read_dir(world.root().join("harness-moves"))
        .unwrap()
        .map(|entry| entry.unwrap().path().join("package/package.jsonl"))
        .find(|path| path.is_file())
        .unwrap();
    let parked = package_file.with_extension("parked");
    std::fs::rename(&package_file, &parked).unwrap();
    std::fs::create_dir(&package_file).unwrap();
    let refused = call(&runner, &route, import, good.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "unavailable");
    assert!(state_of(&rig).is_none(), "nothing was staged");
    std::fs::remove_dir(&package_file).unwrap();
    std::fs::rename(parked, package_file).unwrap();
    call(&runner, &route, import, good).await.unwrap();
}

fn state_of(rig: &Rig) -> Option<Intent> {
    rig.runner
        .store
        .read(&rig.key, |tx| state::at_source(tx.tx, &rig.key))
        .unwrap()
        .map(|(intent, ..)| intent)
}

/// If the chat is too large, the coordinator discards the staged destination,
/// leaves more messages in the archive and retries under a new destination
/// session name. A late cancellation of the first attempt must spare the second.
#[tokio::test]
async fn an_aborted_destination_can_take_the_new_package_under_the_same_move() {
    for (shape, to) in [
        (Shape::Opencode2, CLAUDE_CODE),
        (Shape::ClaudeCode, OPENCODE2),
        (Shape::Opencode2, ANTIGRAVITY),
        (Shape::Opencode2, PI),
    ] {
        let (world, mut rig) = usual(shape).await;
        let owner = owner_of(&rig);
        let first = freeze(&rig.runner, &owner, "one", to).await.unwrap();
        let old = call(
            &rig.runner,
            &owner,
            "harness_move.export",
            export_request("one", &first),
        )
        .await
        .unwrap();
        let route = destination_route(&owner, to, "chat-one");
        call(
            &rig.runner,
            &route,
            "harness_move.import",
            import_request("one", to, &first, &old),
        )
        .await
        .unwrap();
        let abort = json!({"move_id":"one","request_key":"first-abort"});
        call(&rig.runner, &route, ABORT, abort.clone())
            .await
            .unwrap();
        assert!(rig.runner.check_move_intake(&rig.key).is_err());
        rig.hand_over(1).await;
        let next = until_idle(
            &rig.runner,
            &owner,
            freeze_request("one", "second-freeze", to, None),
        )
        .await
        .unwrap();
        assert!(border_of(&next) > border_of(&first));
        let mut export = export_request("one", &next);
        export["request_key"] = json!("second-export");
        let package = call(&rig.runner, &owner, "harness_move.export", export)
            .await
            .unwrap();
        assert_ne!(package["sha256"], old["sha256"]);
        let mut import = import_request("one", to, &next, &package);
        import["session_name"] = json!("chat-second");
        import["request_key"] = json!("second-import");
        let there = destination_route(&owner, to, "chat-second");
        call(&rig.runner, &there, "harness_move.import", import)
            .await
            .unwrap();
        rig.runner = world.runner();
        call(&rig.runner, &route, ABORT, abort).await.unwrap();
        assert_eq!(staged(&rig).0.destination, there.session_ref().unwrap());
        call(
            &rig.runner,
            &route,
            ABORT,
            json!({"move_id":"one","request_key":"late-old-abort"}),
        )
        .await
        .unwrap();
        assert_eq!(staged(&rig).0.destination, there.session_ref().unwrap());
    }
}

/// On the destination's route an abort takes back the import only; on the source's, all of it.
#[tokio::test]
async fn an_abort_on_either_side_drops_what_that_side_has() {
    for to in [CLAUDE_CODE, ANTIGRAVITY] {
        let (world, mut rig) = usual(Shape::Opencode2).await;
        let owner = owner_of(&rig);
        let frozen = freeze(&rig.runner, &owner, "one", to).await.unwrap();
        let package = call(
            &rig.runner,
            &owner,
            "harness_move.export",
            export_request("one", &frozen),
        )
        .await
        .unwrap();
        let route = destination_route(&owner, to, "chat-one");
        let import = import_request("one", to, &frozen, &package);
        call(&rig.runner, &route, "harness_move.import", import.clone())
            .await
            .unwrap();
        assert_eq!(rows_left(&world), (1, 2, 1));

        rig.runner = world.runner();
        let abort = json!({"move_id": "one", "request_key": "abort"});
        call(&rig.runner, &route, ABORT, abort.clone())
            .await
            .unwrap();
        assert_eq!(
            rows_left(&world),
            (1, 1, 1),
            "{to}: the staged chat is gone"
        );
        assert!(rig.runner.check_move_intake(&rig.key).is_err());
        let mut again = import;
        again["request_key"] = json!("again");
        call(&rig.runner, &route, "harness_move.import", again)
            .await
            .unwrap();

        rig.runner = world.runner();
        call(&rig.runner, &owner, ABORT, abort).await.unwrap();
        assert_eq!(rows_left(&world), (1, 1, 0), "{to}");
        rig.runner.check_move_intake(&rig.key).unwrap();
        let released = json!({"package_id": package["package_id"]});
        for _ in 0..2 {
            assert_eq!(
                call(
                    &rig.runner,
                    &owner,
                    "harness_move.release_package",
                    released.clone()
                )
                .await
                .unwrap(),
                json!({})
            );
        }
        assert_eq!(find(&world.root(), "package.jsonl"), Vec::<PathBuf>::new());
    }
}

/// The files named `name` under `folder`.
fn find(folder: &Path, name: &str) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(find(&path, name));
        } else if path.file_name().unwrap() == name {
            found.push(path);
        }
    }
    found
}

#[tokio::test]
async fn an_abort_after_the_start_is_refused() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    let moved = move_chat(&mut world, &mut rig, "one", CLAUDE_CODE).await;
    let owner = owner_of(&rig);
    let route = destination_route(&owner, CLAUDE_CODE, &moved.intent.route_name());
    for binding in [&owner, &route] {
        let abort = json!({"move_id": "one", "request_key": "abort"});
        let refused = call(&rig.runner, binding, ABORT, abort).await.unwrap_err();
        assert_eq!(refused.code, "harness_move_started", "{refused:?}");
    }
    assert_left(&rig).await;
    let other = json!({"move_id": "two", "request_key": "k"});
    let refused = call(&rig.runner, &owner, "sealed_history.leave", other)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "session_not_frozen");
}

/// A left session is kept past its retention, because the chat still reads its messages.
#[tokio::test]
async fn a_left_sessions_retention_clock_stands_still() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    rig.rewrite(|session| session.retention = Some(1));
    move_chat(&mut world, &mut rig, "one", CLAUDE_CODE).await;
    world.clock.fetch_add(1_000_000_000, Ordering::SeqCst);
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    assert_eq!(rig.runner.expiry(&rig.key, &session), None);
}

#[tokio::test]
async fn role_describe_advertises_sealed_history() {
    let (world, rig) = usual(Shape::Opencode2).await;
    crate::agent_streams::kept_part_file::attach_without_backup(&rig.runner, &world.root());
    let owner = owner_of(&rig);
    let answer = dispatch(&rig.runner, &owner, "role.describe", json!({}))
        .await
        .unwrap();
    cortexkit_role_llm_runner::describe::check_describe(&answer).unwrap();
    let mut readable = thalamus_harness_archive::readable_formats();
    readable.push("reply-section-signs/v1".into());
    readable.sort_unstable();
    assert_eq!(
        answer["sealed_history"],
        json!({"store": "thalamus-harness", "reads": ["thalamus-harness", "broca"],
            "formats": {"thalamus-harness": readable, "broca": readable}})
    );
    let four = json!([OPENCODE2, CLAUDE_CODE, PI, ANTIGRAVITY]);
    for direction in ["exports", "imports"] {
        assert_eq!(answer["harness_move"][direction], four);
    }
    crate::runner::causes::without_causes_for_test(async {
        let answer = dispatch(&rig.runner, &owner, "role.describe", json!({}))
            .await
            .unwrap();
        record_describe(&answer);
    })
    .await;
    rig.runner.stop_kept_parts();
}

/// A release changes the implementation version, not the shape of the recorded answer.
fn record_describe(answer: &Value) {
    if let Some(folder) = std::env::var_os("THALAMUS_DESCRIBE_SAMPLE_DIR") {
        let text = serde_json::to_string_pretty(answer).unwrap();
        std::fs::write(
            Path::new(&folder).join("role-describe.json"),
            format!("{text}\n"),
        )
        .unwrap();
        return;
    }
    let mut recorded: Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/thalamus-sealed-history-describe-v5.15/role-describe.json"
    ))
    .unwrap();
    assert_eq!(answer["implementation_version"], env!("CARGO_PKG_VERSION"));
    recorded["implementation_version"] = answer["implementation_version"].clone();
    assert_eq!(*answer, recorded);
}

/// A file of the contract's recorded samples.
fn recorded(name: &str) -> &'static str {
    let files = cortexkit_role_llm_runner::vectors::sealed_history::FILES;
    let found = files.iter().find(|(file, _)| *file == name);
    found.unwrap_or_else(|| panic!("no sample {name}")).1
}

fn sample(name: &str) -> Value {
    serde_json::from_str(recorded(&format!("{name}.json"))).unwrap()
}

/// The member names of `value`, those of its members, and those of its lists' first items.
fn members(value: &Value, at: &str, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                let at = format!("{at}.{name}");
                members(value, &at, found);
                found.insert(at);
            }
        }
        Value::Array(items) => {
            if let Some(first) = items.first() {
                members(first, &format!("{at}[]"), found);
            }
        }
        _ => {}
    }
}

#[track_caller]
fn assert_same_members(answer: &Value, recorded: &str) {
    let (mut ours, mut theirs) = (BTreeSet::new(), BTreeSet::new());
    members(answer, "", &mut ours);
    members(&sample(recorded), "", &mut theirs);
    assert_eq!(ours, theirs, "{recorded}");
}

#[tokio::test]
async fn the_answers_have_the_contracts_recorded_members() {
    macro_rules! decode {
        ($($request:ty: $name:literal),*) => {$(
            let recorded = sample($name);
            let decoded: $request = serde_json::from_value(recorded.clone()).unwrap();
            assert_eq!(serde_json::to_value(&decoded).unwrap(), recorded, $name);
        )*};
    }
    decode!(FreezeRequest: "freeze-request", ExportRequest: "export-request",
        ImportRequest: "import-request", LeaveRequest: "leave-request",
        ReleasePartRequest: "release-part-request");

    let (world, rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    world.vault.slow.store(true, Ordering::SeqCst);
    end_turn(&rig.runner, &rig.key);
    let request = freeze_request("one", "one/freeze", CLAUDE_CODE, None);
    let sealing = call(&rig.runner, &owner, FREEZE, request).await.unwrap();
    assert_same_members(&sealing, "freeze-sealing");
    world.vault.slow.store(false, Ordering::SeqCst);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let mut without_formats = frozen.clone();
    let sealed = without_formats["sealed"].as_object_mut().unwrap();
    assert!(sealed.remove("formats").is_some());
    assert_same_members(&without_formats, "freeze-does-not-fit");
    let package = call(
        &rig.runner,
        &owner,
        "harness_move.export",
        export_request("one", &frozen),
    )
    .await
    .unwrap();
    assert_same_members(&package, "export-answer");
    let files = find(&world.root(), "package.jsonl");
    let bytes = std::fs::read(&files[0]).unwrap();
    assert_eq!(package["bytes"], bytes.len());
    assert_eq!(package["sha256"], format!("{:x}", sha2_digest(&bytes)));
    let decoder = cortexkit_role_llm_runner::harness_move::Decoder::new(&bytes[..]).unwrap();
    let header = serde_json::to_value(decoder.header()).unwrap();
    decoder.finish().unwrap();
    assert_eq!(header["sealed"]["parts"], frozen["sealed"]["parts"]);
    let recorded = recorded("export-package-compaction.jsonl").lines().next();
    let (mut ours, mut theirs) = (BTreeSet::new(), BTreeSet::new());
    let mut header = header;
    // The recorded view has no edits. Their form belongs to the compaction contract.
    let edits = header["compaction"]["view"]["edits"]
        .as_array_mut()
        .unwrap();
    assert!(!edits.is_empty());
    edits.clear();
    // The recorded package doesn't name its session, which the contract asks for since.
    let source = header["source"].as_object_mut().unwrap();
    let named = &rig.runner.session(&rig.key).unwrap().unwrap().session;
    assert_eq!(source.remove("session"), Some(json!(named)));
    members(&header, "", &mut ours);
    members(
        &serde_json::from_str(recorded.unwrap()).unwrap(),
        "",
        &mut theirs,
    );
    assert_eq!(ours, theirs);
    let imported = call(
        &rig.runner,
        &destination_route(&owner, CLAUDE_CODE, "chat-one"),
        "harness_move.import",
        import_request("one", CLAUDE_CODE, &frozen, &package),
    )
    .await
    .unwrap();
    assert_same_members(&imported, "import-answer");
}

fn sha2_digest(bytes: &[u8]) -> impl std::fmt::LowerHex {
    use sha2::Digest;
    sha2::Sha256::digest(bytes)
}

/// A first view may keep every message that moved: it then cuts at the border, whose message
/// the destination's harness doesn't hold.
#[tokio::test]
async fn a_first_view_can_cut_at_the_border() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let (mut world, mut first) = usual(from).await;
        let moved = move_chat_cut(
            &mut world,
            &mut first,
            "one",
            to.harness(),
            FirstCut::Border,
        )
        .await;
        let border = border_of(&moved.frozen);
        let mut rig = chat_at(&world, &first, to, &moved.intent, &moved.view);
        let step = rig.step(&system, &tools).await;
        assert_eq!(step.view_version, Some(1));
        let session = rig.runner.session(&rig.key).unwrap().unwrap();
        let (_, entries, _) = rig
            .runner
            .compaction_transcript(&rig.key, &session)
            .await
            .unwrap();
        assert_eq!(entries[0].ordinal, border + 1, "{from:?}");
        assert_eq!(entries.len(), mids(&rig).len(), "{from:?}");
        take_turns(&mut rig, 1).await;
        closed_messages(&rig.runner, &owner_of(&rig), border).await;
        // It can move on at once: nothing was closed since.
        let on = move_chat(&mut world, &mut rig, "two", from.harness()).await;
        assert_eq!(border_of(&on.frozen), border, "{from:?}");
    }
}

#[tokio::test]
async fn a_first_view_is_installed_once_by_the_owner_on_a_staged_session() {
    let (mut world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let install = async |runner: &Arc<Runner>, binding: &Binding, params: Value| {
        call(runner, binding, INSTALL_FIRST_VIEW, params).await
    };
    let early = install(&rig.runner, &route, json!({"view": first_view(1, "m")})).await;
    assert_eq!(early.unwrap_err().code, "install_view_refused");

    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let request = export_request("one", &frozen);
    let package = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    let import = import_request("one", CLAUDE_CODE, &frozen, &package);
    let imported = call(&rig.runner, &route, "harness_move.import", import)
        .await
        .unwrap();
    let (intent, ready) = staged(&rig);
    let expected = intent
        .border
        .as_ref()
        .unwrap()
        .tag_checkpoint
        .max(ready.tag_floor);
    let good = first_view(1, &ready.cut);
    let mut stranger = route.clone();
    stranger.principal = Some(Principal::Reserved {
        module_id: "magic-context".into(),
    });
    let mut broken = json!(good);
    broken["edits"][1]["through"] = json!("another");
    for (binding, params, code, detail) in [
        (&stranger, json!({"view": good}), "owner_required", None),
        (
            &route,
            json!({"view": first_view(2, &ready.cut)}),
            "invalid_params",
            Some(json!({"field": "view.version"})),
        ),
        (
            &route,
            json!({"view": good, "tag_checkpoint": expected + 1}),
            "tag_checkpoint_mismatch",
            Some(json!({"expected": expected, "sent": expected + 1})),
        ),
        (
            &route,
            json!({"view": broken}),
            "install_view_refused",
            None,
        ),
        (
            &route,
            json!({"view": first_view(1, "msg_unknown")}),
            "install_view_refused",
            None,
        ),
        (&owner, json!({"view": good}), "install_view_refused", None),
    ] {
        let refused = install(&rig.runner, binding, params).await.unwrap_err();
        assert_eq!(refused.code, code, "{refused:?}");
        assert_eq!(refused.detail, detail);
    }
    let answer = install(&rig.runner, &route, json!({"view": good}))
        .await
        .unwrap();
    rig.runner = world.runner();
    let border = &intent.border.as_ref().unwrap().mid;
    let other = install(&rig.runner, &route, json!({"view": first_view(1, border)})).await;
    assert_eq!(other.unwrap_err().code, "install_view_refused");
    // The same view gets the same answer, also once the session has started.
    start(&mut world, &rig, &imported, FirstCut::Translated).await;
    rig.runner = world.runner();
    let again = install(&rig.runner, &route, json!({"view": good})).await;
    assert_eq!(again.unwrap(), answer);
}

/// Another runner gets the messages in use with the package, and only it and the owner may
/// read them.
#[tokio::test]
async fn a_package_for_another_runner_holds_the_messages_in_use() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use cortexkit_role_llm_runner::harness_move::Decoder;
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let mut request = export_request("one", &frozen);
    request["reader"] = json!("broca");
    let package = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    assert_same_members(&package, "export-answer");
    let in_use = mids(&rig).len() as u64 - border_of(&frozen);
    assert_eq!(package["entries"], in_use);
    let as_module = |id: &str| {
        let mut binding = owner.clone();
        binding.principal = Some(Principal::Reserved {
            module_id: id.into(),
        });
        binding
    };
    let page = |offset: u64| json!({"package_id": package["package_id"], "offset": offset, "limit": 1_000});
    rig.runner = world.runner();
    let method = "harness_move.package_page";
    let refused = call(&rig.runner, &as_module("magic-context"), method, page(0))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "harness_move_not_permitted");
    for reader in [&as_module("broca"), &owner] {
        let mut bytes = Vec::new();
        let mut next = Some(0);
        while let Some(offset) = next {
            let answer = call(&rig.runner, reader, method, page(offset))
                .await
                .unwrap();
            assert_eq!(answer["offset"], offset);
            let data = STANDARD
                .decode(answer["data_base64"].as_str().unwrap())
                .unwrap();
            assert_eq!(answer["sha256"], format!("{:x}", sha2_digest(&data)));
            bytes.extend(data);
            next = answer["next_offset"].as_u64();
        }
        assert_eq!(package["bytes"], bytes.len());
        assert_eq!(package["sha256"], format!("{:x}", sha2_digest(&bytes)));
        let mut decoder = Decoder::new(&bytes[..]).unwrap();
        assert_eq!(
            json!(decoder.header())["sealed"]["parts"],
            frozen["sealed"]["parts"]
        );
        let mut entries = 0;
        while decoder.next_entry().unwrap().is_some() {
            entries += 1;
        }
        assert_eq!(entries, in_use);
    }
    world
        .clock
        .fetch_add(24 * 60 * 60 * 1_000, Ordering::SeqCst);
    let gone = call(&rig.runner, &owner, method, page(0))
        .await
        .unwrap_err();
    assert_eq!(gone.code, "harness_move_package_gone");
}

/// The calls of a move with `closed` sealed messages: the database instructions of their
/// reads, and the messages they read from the harness.
async fn cost(closed: usize) -> (u64, usize) {
    let shape = Shape::Opencode2;
    let (mut world, mut rig) = world(shape, talk(shape, 0, closed / 2 + 20), 38).await;
    let owner = owner_of(&rig);
    freeze(&rig.runner, &owner, "seal", CLAUDE_CODE)
        .await
        .unwrap();
    let abort = json!({"move_id": "seal", "request_key": "abort"});
    call(&rig.runner, &owner, ABORT, abort).await.unwrap();

    let copy = world.root().join("counted").join("store.db");
    std::fs::create_dir_all(copy.parent().unwrap()).unwrap();
    rig.copy_store(&copy);
    world.store = counted_store(&copy);
    rig.runner = world.runner();
    let bodies = rig.host.messages.load(Ordering::Relaxed);
    STEPS.store(0, Ordering::Relaxed);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    assert!(border_of(&frozen).abs_diff(closed as u64) <= 2);
    let request = export_request("one", &frozen);
    let package = call(&rig.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let import = import_request("one", CLAUDE_CODE, &frozen, &package);
    call(&rig.runner, &route, "harness_move.import", import)
        .await
        .unwrap();
    (
        STEPS.load(Ordering::Relaxed),
        rig.host.messages.load(Ordering::Relaxed) - bodies,
    )
}

#[tokio::test]
async fn the_calls_cost_the_same_whatever_is_sealed() {
    let _counting = COUNTING.lock().await;
    let (few, few_bodies) = cost(1_000).await;
    let (many, many_bodies) = cost(20_000).await;
    assert!(few > 0, "the reads weren't counted");
    assert_eq!(few_bodies, many_bodies, "messages read from the harness");
    // Finding a row in a larger index takes a few steps more, never one per message.
    assert!(
        many < few + few / 10,
        "{few} database steps with 1,000 sealed messages, {many} with 20,000"
    );
}

/// The new session's name on the route is the coordinator's, and the harness's id for it is
/// this module's. A start gives the harness its own id, and everything after it finds the
/// session by its name, also after a restart.
#[tokio::test]
async fn a_moved_chat_starts_under_its_name_and_the_harnesss_own_id() {
    for (from, to) in [
        (Shape::ClaudeCode, Shape::Opencode2.harness()),
        (Shape::Opencode2, ANTIGRAVITY),
        (Shape::Opencode2, CLAUDE_CODE),
        (Shape::ClaudeCode, PI),
    ] {
        let (mut world, mut rig) = usual(from).await;
        let owner = owner_of(&rig);
        let frozen = freeze(&rig.runner, &owner, "one", to).await.unwrap();
        let package = call(
            &rig.runner,
            &owner,
            "harness_move.export",
            export_request("one", &frozen),
        )
        .await
        .unwrap();
        let name = format!("ses_{}", Uuid::new_v4().simple());
        let mut import = import_request("one", to, &frozen, &package);
        import["session_name"] = json!(name);
        let mut route = destination_route(&owner, to, &name);
        call(&rig.runner, &route, "harness_move.import", import)
            .await
            .unwrap();
        let (intent, ready) = staged(&rig);
        let native = intent.native();
        assert_eq!(intent.route_name(), name, "{to}");
        assert_ne!(native, name, "{to}");
        let stamp = route.stamp.as_mut().unwrap();
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        stamp.owner_authorized = true;
        stamp.attributes.agent_id = Some(intent.agent.clone());
        stamp.project_id.clone_from(&intent.project);
        route.set_folder(&intent.folder);

        let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
        plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
        let start = json!({"plan": plan, "send_id": "start", "model": model(to)});
        let harness = world.harnesses[to].clone();
        harness.launches.store(true, Ordering::SeqCst);
        if to == CLAUDE_CODE {
            let journals = find(&world.root(), &format!("{native}.jsonl"));
            assert_eq!(journals.len(), 1, "the staged journal has the harness's id");
            *harness.content.lock().unwrap() = Some(ContentLocator::ClaudeCode {
                file: journals[0].clone(),
                session: native.clone(),
            });
            world.claude.push(intent.destination.clone());
        }
        if to == PI {
            let paths = hosts()
                .import_pi_host_paths(&world.root(), &intent.destination)
                .unwrap();
            *harness.content.lock().unwrap() = Some(ContentLocator::Pi {
                file: paths.session_dir.join("session.jsonl"),
                session: native.clone(),
            });
        }
        let early = dispatch(&rig.runner, &route, "harness.host_start", start.clone()).await;
        assert_eq!(
            early.unwrap_err().code,
            "session_moving",
            "{to}: no view yet"
        );
        assert!(harness.launched.lock().unwrap().is_empty(), "{to}");

        let view = json!({"view": first_view(1, &ready.cut)});
        call(&rig.runner, &route, INSTALL_FIRST_VIEW, view)
            .await
            .unwrap();
        rig.runner = world.runner();
        let started = dispatch(&rig.runner, &route, "harness.host_start", start.clone())
            .await
            .unwrap();
        assert_eq!(started["started"], true, "{to}");
        {
            let launched = harness.launched.lock().unwrap();
            assert_eq!(launched.len(), 1, "{to}");
            assert_eq!(launched[0].native_id.as_ref().unwrap().0, native, "{to}");
            assert_eq!(launched[0].session_ref, intent.destination, "{to}");
            // Only a start that names the journal's own folder makes Pi open what is there.
            let folder = launched[0]
                .private_host_paths
                .as_ref()
                .map(|paths| paths.session_dir.join("session.jsonl"));
            let journal = (to == PI).then(|| {
                hosts()
                    .import_pi_path(&world.root(), &intent.destination)
                    .unwrap()
            });
            assert_eq!(folder, journal, "{to}");
        }
        assert_left(&rig).await;

        rig.runner = world.runner();
        let again = dispatch(&rig.runner, &route, "harness.host_start", start)
            .await
            .unwrap();
        assert_eq!(again, started, "{to}: the kept answer");
        assert_eq!(harness.launched.lock().unwrap().len(), 1, "{to}");
        let adopt = json!({"plan": plan, "send_id": "adopt"});
        dispatch(&rig.runner, &route, "session.adopt", adopt)
            .await
            .unwrap();
        rig.runner = world.runner();
        let session = rig.runner.session(&intent.destination).unwrap().unwrap();
        assert_eq!(session.session, name, "{to}");
        let host = session.host.as_ref().unwrap();
        assert_eq!(host.native_id.0, native, "{to}");
        assert!(!session.awaiting_adopt, "{to}");
        let border = border_of(&frozen);
        let read = closed_messages(&rig.runner, &route, border).await;
        assert_eq!(read.len() as u64, border, "{to}");

        dispatch(&rig.runner, &route, "session.release", json!({}))
            .await
            .unwrap();
        // The deletion reaches the harness under the harness's id.
        let deleted = harness.deleted.lock().unwrap().clone();
        assert_eq!(deleted, [format!("running:{native}")], "{to}");
    }
}

#[path = "sealed_beside.rs"]
mod beside;

#[path = "sealed_carried.rs"]
mod carried;
#[path = "sealed_calls_elsewhere.rs"]
mod elsewhere;
#[path = "sealed_formats.rs"]
mod formats;
#[path = "left_out.rs"]
mod left_out;
#[path = "packaged.rs"]
mod packaged;
#[path = "sealed_calls_pi.rs"]
mod pi;

#[path = "sealed_repeated.rs"]
mod repeated;

#[path = "sealed_calls_restored.rs"]
mod restored;
