use super::{backup_marker, fetched, module, round_tests, tests::retention_ack, Source};
use crate::agent_streams::{
    journal::{self, ChatFolders, JournalRules, Key, NoFacts, Row, Stand, StepFile},
    producer::{Driver, Head, Hosts, Parts, RunnerHeads},
    restore::RestoreRequest,
    sources::{Program, Source as StreamSource},
    stand_in::StandInDoor,
    ContainerNaming, Pacing, Restorer,
};
use crate::runner::{
    host::{ANTIGRAVITY, CLAUDE_CODE, PI},
    stand_in::{self, Fixture},
    store::harness_content::ContentLocator,
    Binding, SessionRecord,
};
use serde_json::{json, Map, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use thalamus_high_water::restore_install::{
    self as install, Backup, Fault, Placed, Refusal, Request, Seen, UndoOutcome, UndoPhase,
};

const NATIVE: &str = "03719e40-c9b4-43e7-a3e0-e9cfea2f3a5d";
const PI_PLACE: &str = "pi-sessions/fetched";
const SHARED: &str = "pi-heads/shared/session.jsonl";
const TEXT: &[u8] = b"{\"type\":\"session\",\"id\":\"native-pi\",\"version\":3}\n";

fn binding(harness: &str, name: &str) -> Binding {
    let mut binding = stand_in::owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, name);
    binding
}

fn ag_file(folder: &Path) -> PathBuf {
    folder
        .join("home/.gemini/antigravity-cli/conversations")
        .join(format!("{NATIVE}.db"))
}

fn program() -> Program {
    Program {
        executable: PathBuf::from("stand-in"),
        version: "1".into(),
        sha256: "unused".into(),
    }
}

struct Agent(PathBuf);

#[async_trait::async_trait]
impl ChatFolders for Agent {
    fn root(&self) -> &Path {
        &self.0
    }
    fn folder(&self, file: &Path) -> Option<PathBuf> {
        file.ancestors().nth(5).map(Path::to_owned)
    }
    fn journal(&self, folder: &Path, _: &str) -> Result<PathBuf, String> {
        Ok(ag_file(folder))
    }
    fn file(&self, _: &Path, _: &str, _: &str) -> Option<PathBuf> {
        None
    }
    fn steps(&self) -> &'static str {
        "steps"
    }
    fn step(&self, _: &str, mid: &str) -> Option<Key> {
        mid.parse().ok().map(Key::Number)
    }
    fn idle(&self, _: &Path) -> Result<(), String> {
        Ok(())
    }
    fn source(
        &self,
        folder: &Path,
        id: &str,
        _: &Map<String, Value>,
    ) -> Result<StreamSource, String> {
        Ok(StreamSource::Journal {
            file: ag_file(folder),
            native: id.into(),
            program: program(),
        })
    }
    fn take_facts(
        &self,
        _: &Path,
        _: &Path,
        _: &str,
        _: &Map<String, Value>,
    ) -> Result<(), String> {
        Ok(())
    }
    fn rules(&self, _: &StreamSource) -> Result<Arc<dyn JournalRules>, String> {
        Ok(Arc::new(Rules))
    }
    async fn version(&self) -> Result<Option<String>, String> {
        Ok(Some("1".into()))
    }
}

struct Rules;

impl JournalRules for Rules {
    fn steps(&self) -> &str {
        "steps"
    }
    fn facts(&self) -> Result<Map<String, Value>, NoFacts> {
        Ok(Map::from_iter([(
            journal::CONVERSATION.into(),
            json!(NATIVE),
        )]))
    }
    fn stand(&self, _: &mut Row) -> std::io::Result<Stand> {
        Ok(Stand::Finished)
    }
    fn files(&self, _: &Row) -> std::io::Result<Vec<StepFile>> {
        Ok(Vec::new())
    }
}

#[async_trait::async_trait]
impl Hosts for Agent {
    async fn session_info(&self, _: &str, _: &str) -> Result<Option<Vec<u8>>, String> {
        Ok(None)
    }
    async fn version(&self, _: &Head) -> Option<String> {
        Some("1".into())
    }
    fn journals(&self) -> Option<Arc<dyn ChatFolders>> {
        Some(Arc::new(Agent(self.0.clone())))
    }
}

fn open(dir: tempfile::TempDir) -> Fixture {
    crate::runner_assembly::use_for_stand_in();
    let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
    let f = stand_in::fixture_over(dir, PI, &[PI, CLAUDE_CODE, ANTIGRAVITY], store, ledger);
    f.runner.set_harness_move_root(f._dir.path().to_path_buf());
    f.runner.set_session_holds(true);
    f
}

fn close(f: Fixture) -> tempfile::TempDir {
    f.ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    f._dir
}

fn write(path: &Path, bytes: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

async fn chat(f: &Fixture, owner: &Binding, file: PathBuf, journal: bool) {
    round_tests::send_to(
        f,
        owner,
        json!({"send_id":"first","prompt":"before the backup", "retention_policy": {
            "keep":"forever", "archive_after_days":0, "backup":true, "request_dumps":false
        }}),
    )
    .await;
    round_tests::answer_in(f, owner, "in the backup").await;
    let reference = owner.session_ref().unwrap();
    let content = if journal {
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        rusqlite::Connection::open(&file).unwrap().execute_batch(
            "CREATE TABLE steps(idx INTEGER PRIMARY KEY, message TEXT); INSERT INTO steps VALUES (0,'antigravity history');",
        ).unwrap();
        ContentLocator::Antigravity {
            file,
            session: NATIVE.into(),
            executable: program().executable,
            version: "1".into(),
            sha256: "unused".into(),
        }
    } else if file.ancestors().any(|path| path.ends_with("claude-code")) {
        write(&file, b"{\"message\":\"claude history\"}\n");
        ContentLocator::ClaudeCode {
            file,
            session: NATIVE.into(),
        }
    } else {
        write(&file, TEXT);
        ContentLocator::Pi {
            file,
            session: "native-pi".into(),
        }
    };
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.content = Some(content);
            tx.put_session(&session, f.runner.now())
        })
        .unwrap();
}

fn root_entry(path: &Path, reference: &str) -> Value {
    json!({"path":path,"session":NATIVE,"session_ref":reference,"owner_session":"session",
        "owner_principal":"thalamus-harness","state":"active","done_at_ms":null,"imported_through_bytes":731})
}

fn manifests(root: &Path, harness: &str, entries: &[Value]) {
    write(
        &root.join(harness).join("roots.json"),
        &serde_json::to_vec(&json!({"version":1,"roots":entries})).unwrap(),
    );
}

fn roots(root: &Path, harness: &str) -> Vec<Value> {
    let document: Value =
        serde_json::from_slice(&fs::read(root.join(harness).join("roots.json")).unwrap()).unwrap();
    document["roots"].as_array().unwrap().clone()
}

fn undo(data: &Path, folder: &Path) -> Placed {
    match install::undo(
        &module(data.to_path_buf()),
        data,
        folder,
        &mut Seen::default(),
        Fault::None,
        &install::progress::silent(),
    )
    .unwrap()
    {
        UndoOutcome::Undone(placed) => placed,
        UndoOutcome::Nothing => panic!("the restore was not undone"),
    }
}

struct Round {
    live: Fixture,
    placed: Placed,
    claude: Binding,
    pi: Binding,
    ag: Binding,
    paths: Vec<PathBuf>,
}

async fn restored(external: Option<PathBuf>) -> Round {
    let live = close(open(tempfile::tempdir().unwrap()));
    let data = live.path().canonicalize().unwrap();
    let claude = binding(CLAUDE_CODE, "fetched-claude");
    let pi = binding(PI, "fetched-pi");
    let ag = binding(ANTIGRAVITY, "fetched-agent");
    let local = binding(PI, "already-here");
    let shared = binding(PI, "fetched-shared");
    let paths = vec![
        data.join("claude-code/sessions").join(NATIVE),
        data.join(PI_PLACE),
        data.join("antigravity").join(NATIVE),
    ];
    let old = open(tempfile::tempdir().unwrap());
    chat(
        &old,
        &claude,
        paths[0]
            .join("config/projects/project")
            .join(format!("{NATIVE}.jsonl")),
        false,
    )
    .await;
    chat(&old, &pi, paths[1].join("session.jsonl"), false).await;
    chat(&old, &ag, ag_file(&paths[2]), true).await;
    chat(
        &old,
        &local,
        data.join("pi-sessions/local/session.jsonl"),
        false,
    )
    .await;
    chat(&old, &shared, data.join(SHARED), false).await;
    write(&data.join("pi-heads/shared/other.jsonl"), b"already here");
    let door = Arc::new(StandInDoor::uploading());
    Driver::new(Parts {
        store: old.store.clone(),
        door: door.clone(),
        heads: Arc::new(RunnerHeads::new(old.store.clone(), &old.runner)),
        hosts: Arc::new(Agent(data.join("antigravity"))),
        pacing: Pacing {
            poll: Duration::ZERO,
            sweep: Duration::ZERO,
            ..Pacing::default()
        },
        naming: ContainerNaming::SessionRef,
        restored: false,
        stops: Arc::new(|_| {}),
    })
    .unwrap()
    .settle()
    .await;
    for chat in [&claude, &pi, &ag, &local, &shared] {
        let container = chat.session_ref().unwrap();
        assert!(
            !door.stream(&container).1.is_empty(),
            "{container} was not streamed"
        );
        door.keep_only_in_cloud(&container);
    }
    old.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_fetched VALUES (?1,'pi','pi-sessions/local','native-pi',9999999999999)",
            [local.session_ref().unwrap()])?;
        Ok(())
    }).unwrap();
    let old = close(old);
    let scratch = old.path().join("backup.db");
    round_tests::copy_database(&old.path().join("store.db"), &scratch);
    for path in &paths {
        fs::remove_dir_all(path).unwrap();
    }
    fs::remove_file(data.join(SHARED)).unwrap();
    let placed = install::restore(
        &module(data.clone()),
        &Request {
            scratch,
            into: data.clone(),
        },
        &Backup {
            undo_dir: external,
            ..Backup::default()
        },
        &mut Seen::default(),
        Fault::None,
        &install::progress::silent(),
        |path| backup_marker(path, Source::Backup),
    )
    .unwrap()
    .expect("placed the backup");
    let f = open(live);
    f.clock
        .fetch_add(60_000, std::sync::atomic::Ordering::SeqCst);
    let refs: Vec<_> = [&claude, &pi, &ag, &local, &shared]
        .into_iter()
        .map(|chat| chat.session_ref().unwrap())
        .collect();
    let restorer = Restorer::new(f.store.clone(), door, &f.runner, None)
        .unwrap()
        .with_journals(Some(Arc::new(Agent(data.join("antigravity")))))
        .with_move_cursors(f.store.clone())
        .unwrap();
    let reply = restorer
        .run(RestoreRequest {
            dry_run: false,
            sessions: Some(refs.clone()),
        })
        .await
        .unwrap();
    let action = |reference: &str| {
        reply["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["session_ref"] == reference)
            .unwrap()["action"]
            .as_str()
            .unwrap_or("refused")
    };
    assert_eq!(action(&refs[3]), "present", "{reply}");
    for at in [0, 1, 2, 4] {
        assert_eq!(action(&refs[at]), "rebuilt", "{reply}");
    }
    let claude_entry = root_entry(&paths[0].join("config"), &refs[0]);
    let pi_entry = root_entry(&paths[1], &refs[1]);
    manifests(&data, "claude-code", &[claude_entry]);
    manifests(
        &data,
        "pi",
        &[
            pi_entry,
            root_entry(&data.join("pi-sessions/local"), &refs[3]),
        ],
    );
    Round {
        live: f,
        placed,
        claude,
        pi,
        ag,
        paths,
    }
}

#[tokio::test]
async fn fetched_chats_go_with_undo_and_return_with_identical_files_and_billing_cuts() {
    let external = tempfile::tempdir().unwrap();
    let Round {
        live,
        placed,
        paths,
        ..
    } = restored(Some(external.path().to_path_buf())).await;
    let data = close(live);
    let root = data.path().canonicalize().unwrap();
    let old_roots = [roots(&root, "claude-code"), roots(&root, "pi")];
    let before: Vec<_> = paths
        .iter()
        .map(|path| super::tests::snapshot(path))
        .collect();
    let local_path = root.join("pi-sessions/local/session.jsonl");
    let local = fs::read(&local_path).unwrap();
    let reverted = undo(&root, &placed.undo);
    assert!(reverted.stayed.is_empty(), "{:?}", reverted.stayed);
    for (folder, snapshot) in paths.iter().zip(&before) {
        assert!(!folder.exists(), "{}", folder.display());
        let destination = reverted.undo.join(folder.strip_prefix(&root).unwrap());
        assert_eq!(&super::tests::snapshot(&destination), snapshot);
    }
    assert_eq!(fs::read(reverted.undo.join(SHARED)).unwrap(), TEXT);
    assert_eq!(
        fs::read(root.join("pi-heads/shared/other.jsonl")).unwrap(),
        b"already here"
    );
    assert_eq!(fs::read(&local_path).unwrap(), local);
    assert!(
        roots(&root, "claude-code").is_empty(),
        "the entry must go in the command, before any start"
    );
    assert_eq!(roots(&root, "pi"), old_roots[1][1..]);
    let data = close(open(data));
    assert!(roots(&root, "claude-code").is_empty());
    assert_eq!(roots(&root, "pi"), old_roots[1][1..]);
    undo(&root, &reverted.undo);
    for (folder, snapshot) in paths.iter().zip(&before) {
        assert_eq!(&super::tests::snapshot(folder), snapshot);
    }
    assert_eq!(fs::read(root.join(SHARED)).unwrap(), TEXT);
    let _f = open(data);
    assert_eq!(roots(&root, "claude-code"), old_roots[0]);
    let pi_roots = roots(&root, "pi");
    for entry in &old_roots[1] {
        assert!(pi_roots.contains(entry), "{pi_roots:?}");
    }
    assert_eq!(pi_roots.len(), old_roots[1].len());
    assert!(!root.join("undone-fetches.json").exists());
}

#[tokio::test]
async fn fetched_chat_written_in_or_pointing_elsewhere_stays_and_is_named() {
    let Round {
        live,
        placed,
        paths,
        claude,
        pi,
        ag,
    } = restored(None).await;
    live.call(&pi, "session.hold", json!({"on":true,"rev":1}))
        .await
        .unwrap();
    live.call(
        &pi,
        "session.send",
        json!({"send_id":"new","prompt":"written here"}),
    )
    .await
    .unwrap();
    let claude_ref = claude.session_ref().unwrap();
    let ag_ref = ag.session_ref().unwrap();
    live.store.with_conn_fenced(|tx| {
        tx.execute("UPDATE harness_runner_fetched SET place='claude-code/sessions/changed' WHERE session_ref=?1", [&claude_ref])?;
        Ok(())
    }).unwrap();
    let outside = tempfile::tempdir().unwrap();
    live.runner
        .store
        .write(&ag_ref, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            if let Some(ContentLocator::Antigravity { file, .. }) = &mut session.content {
                *file = ag_file(outside.path());
            }
            tx.put_session(&session, live.runner.now())
        })
        .unwrap();
    let data = close(live);
    let answer = undo(data.path(), &placed.undo);
    for (name, reason) in [
        (claude_ref, "where"),
        (pi.session_ref().unwrap(), "wrote"),
        (ag_ref, "outside"),
    ] {
        assert!(
            answer
                .stayed
                .iter()
                .any(|entry| entry.name == name && entry.reason.contains(reason)),
            "{:?}",
            answer.stayed
        );
    }
    for path in paths {
        assert!(path.exists(), "{}", path.display());
    }
}

#[test]
fn billing_cleanup_retries_after_saving_the_entry_and_prefers_a_new_entry() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().canonicalize().unwrap();
    let path = PathBuf::from(PI_PLACE);
    let old = root_entry(&root.join(&path), "old");
    manifests(&root, "pi", std::slice::from_ref(&old));
    // The start stopped after preserving the old entry, before publishing the registry.
    write(
        &root.join("undone-fetches.json"),
        &serde_json::to_vec(&json!({
            "paths":[path],"kept":{(PI_PLACE):old}
        }))
        .unwrap(),
    );
    fetched::clean_billing(&root).unwrap();
    assert!(roots(&root, "pi").is_empty());
    let note: Value =
        serde_json::from_slice(&fs::read(root.join("undone-fetches.json")).unwrap()).unwrap();
    assert_eq!(note["kept"][PI_PLACE], old);
    fs::create_dir_all(root.join(&path)).unwrap();
    let fresh = root_entry(&root.join(&path), "new-fetch");
    manifests(&root, "pi", std::slice::from_ref(&fresh));
    fetched::clean_billing(&root).unwrap();
    assert_eq!(roots(&root, "pi"), vec![fresh]);
    assert!(!root.join("undone-fetches.json").exists());
}

#[test]
fn billing_cleanup_leaves_existing_folders_and_unreadable_notes_alone() {
    let data = tempfile::tempdir().unwrap();
    let root = data.path().canonicalize().unwrap();
    let path = root.join(PI_PLACE);
    fs::create_dir_all(&path).unwrap();
    let entry = root_entry(&path, "undo-rolled-back");
    manifests(&root, "pi", std::slice::from_ref(&entry));
    let note = root.join("undone-fetches.json");
    write(
        &note,
        &serde_json::to_vec(&json!({"paths":[PI_PLACE],"kept":{}})).unwrap(),
    );
    fetched::clean_billing(&root).unwrap();
    assert!(!note.exists());
    assert_eq!(roots(&root, "pi"), vec![entry.clone()]);
    write(&note, b"unreadable");
    fetched::clean_billing(&root).unwrap();
    assert_eq!(roots(&root, "pi"), vec![entry]);
    assert_eq!(fs::read(note).unwrap(), b"unreadable");
}

fn stop_after_note(root: &Path, phase: UndoPhase<'_>) -> Result<(), Refusal> {
    match phase {
        UndoPhase::Prepare(paths) => {
            fetched::prepare_billing(root, paths, || panic!("cut after note"))
                .map_err(|why| Refusal::Io(why.to_string()))
        }
        phase => fetched::undo_files(root, phase),
    }
}

fn stop_after_roots(root: &Path, phase: UndoPhase<'_>) -> Result<(), Refusal> {
    let preparing = matches!(phase, UndoPhase::Prepare(_));
    fetched::undo_files(root, phase)?;
    assert!(!preparing, "cut after roots");
    Ok(())
}

#[tokio::test]
async fn billing_and_files_recover_after_a_stop_after_the_note_roots_or_first_rename() {
    let Round {
        live,
        placed,
        paths,
        ..
    } = restored(None).await;
    let data = close(live);
    let root = data.path().canonicalize().unwrap();
    let before = [roots(&root, "claude-code"), roots(&root, "pi")];
    let reporter = install::progress::silent();
    let mut data = data;
    for (at, callback) in [
        Some(stop_after_note as install::UndoFiles),
        Some(stop_after_roots),
        None,
    ]
    .into_iter()
    .enumerate()
    {
        let mut settings = module(root.clone());
        if callback.is_some() {
            settings.undo_files = callback;
        }
        let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            install::undo(
                &settings,
                &root,
                &placed.undo,
                &mut Seen::default(),
                if at == 2 {
                    Fault::CrashAfterRename(1)
                } else {
                    Fault::None
                },
                &reporter,
            )
        }));
        if at == 2 {
            assert!(matches!(
                stopped.unwrap(),
                Err(Refusal::PlaceFailed {
                    rolled_back: false,
                    ..
                })
            ));
            assert!(
                !root.join("store.db").exists(),
                "the first rename did not happen"
            );
        } else {
            assert!(stopped.is_err(), "did not stop at step {at}");
            assert!(
                root.join("store.db").exists(),
                "the store moved at step {at}"
            );
        }
        if at == 0 {
            assert_eq!(roots(&root, "claude-code"), before[0]);
            let note: Value =
                serde_json::from_slice(&fs::read(root.join("undone-fetches.json")).unwrap())
                    .unwrap();
            assert_eq!(note["kept"].as_object().unwrap().len(), 2);
        } else {
            assert!(roots(&root, "claude-code").is_empty());
            assert_eq!(roots(&root, "pi"), before[1][1..]);
        }
        assert!(install::is_interrupted(&root));
        let mut settings = module(root.clone());
        // Recover the stopped exchange, then decline the new attempt at the undo.
        settings.confirm = Some(&|| Err(Refusal::RunUnknown("test declines a new undo".into())));
        assert!(matches!(
            install::undo(
                &settings,
                &root,
                &placed.undo,
                &mut Seen::default(),
                Fault::None,
                &reporter
            ),
            Err(Refusal::RunUnknown(_))
        ));
        assert!(!install::is_interrupted(&root));
        data = close(open(data));
        for path in &paths {
            assert!(path.exists(), "{}", path.display());
        }
        for (harness, entries) in ["claude-code", "pi"].into_iter().zip(&before) {
            let current = roots(&root, harness);
            assert_eq!(current.len(), entries.len());
            assert!(entries.iter().all(|entry| current.contains(entry)));
        }
        assert!(!root.join("undone-fetches.json").exists());
        // Roots appended by repair need not have their earlier positions in the array.
        manifests(&root, "pi", &before[1]);
    }
}

#[tokio::test]
async fn a_failed_exchange_repairs_billing_before_the_command_returns() {
    let Round {
        live,
        placed,
        paths,
        ..
    } = restored(None).await;
    let data = close(live);
    let root = data.path();
    let before = roots(root, "claude-code");
    let result = install::undo(
        &module(root.to_path_buf()),
        root,
        &placed.undo,
        &mut Seen::default(),
        Fault::FailAfterUndo,
        &install::progress::silent(),
    );
    assert!(matches!(
        result,
        Err(Refusal::PlaceFailed {
            rolled_back: true,
            ..
        })
    ));
    assert!(paths.iter().all(|path| path.exists()));
    assert_eq!(roots(root, "claude-code"), before);
    assert!(!root.join("undone-fetches.json").exists());
}
