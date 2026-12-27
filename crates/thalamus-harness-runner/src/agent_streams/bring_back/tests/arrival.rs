//! A move brings a chat to this computer while its restored record waits, because another
//! computer has the chat.
use super::*;
use crate::agent_data::receive::{test_root, FileHost, JournalHost, Receiver, TestInventory};
use crate::agent_streams::frame::{encode, Kind};
use crate::move_sessions::{self, SnapshotTreatment};
use crate::runner::host::PrivateHostPaths;
use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use cortexkit_role_agent_data::request::Request;
use std::collections::BTreeSet;
use std::path::Path;

const CUT: &str = "00000000000000000000000000000042";
/// The agent and the version that the test registry and the test host know.
const MOVED_AGENT: &str = "agent-1";
const PI_VERSION: &str = "1.11.0";
const ELSEWHERE_CODE: &str = "session_held_elsewhere";

/// Where this computer keeps the journals of chats that move in.
struct Journals {
    root: PathBuf,
    cuts: Mutex<Vec<(PathBuf, u64)>>,
    replace: AtomicBool,
}

#[async_trait::async_trait]
impl JournalHost for Journals {
    fn data_root(&self) -> &Path {
        &self.root
    }
    async fn move_version(&self) -> Result<String, crate::runner::program_refusal::NoProgram> {
        Ok(PI_VERSION.into())
    }
    fn target(
        &self,
        _root: &Path,
        key: &str,
        _native: &str,
        _project: &Path,
        stored: Option<&PrivateHostPaths>,
    ) -> Result<PathBuf, ErrorBody> {
        let paths = stored.cloned().map_or_else(|| self.pi_paths(key), Ok)?;
        Ok(paths.session_dir.join("session.jsonl"))
    }
    fn pi_paths(&self, key: &str) -> Result<PrivateHostPaths, ErrorBody> {
        Ok(PrivateHostPaths {
            holder_id: format!("pi-{key}"),
            session_dir: self.root.join("moved-in").join(key),
        })
    }
    fn advance_return_billing_cut(
        &self,
        journal: &Path,
        _key: &str,
        _native: &str,
        bytes: u64,
    ) -> Result<(), String> {
        if self.replace.load(SeqCst) {
            assert_eq!(std::fs::read(journal).unwrap(), b"older local copy\n");
        } else {
            assert!(!journal.exists(), "the limit comes before the journal");
        }
        self.cuts.lock().unwrap().push((journal.into(), bytes));
        Ok(())
    }
    fn verify(
        &self,
        _path: &Path,
        _file: std::fs::File,
        _staging: &Path,
        _native: &str,
        _newest: Option<&str>,
    ) -> Result<bool, ErrorBody> {
        Ok(true)
    }
}

struct Arrival {
    rig: Rig,
    journals: Arc<Journals>,
}

fn request(op: &str) -> Request {
    let refs = json!([{"ref_kind":"pi-session", "ref":reference("pattern")}]);
    let params = match op {
        "describe" => json!({}),
        "busy" => json!({ "refs": refs }),
        _ => json!({"cutId":CUT, "refs":refs}),
    };
    Request::decode(&format!("agent_data.{op}"), &params).unwrap()
}

/// The binding of the agent's own chat, as the agents' module uses it after a move.
fn head_binding(project: &Path) -> Binding {
    let mut binding = binding("pattern");
    let stamp = binding.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.project_id = Some("the-project".into());
    stamp.attributes =
        subc_protocol::scope::ScopeAttributes::new().with_agent_id(Some(MOVED_AGENT.into()));
    binding.set_folder(project.to_str().unwrap());
    binding
}

/// The chat as the other computer sends it: another history line, and none of the sends here.
fn arriving_state(reference: &str, entries: &[(&str, &str)]) -> Vec<u8> {
    let mut db = Connection::open_in_memory().unwrap();
    for (_, chain) in crate::store_schema::CHAINS {
        for migration in chain {
            db.execute_batch(migration.statements).unwrap();
        }
    }
    let tx = db.transaction().unwrap();
    let session = json!({"harness":PI, "session":"pattern", "lineage":"arrived", "lineage_no":7,
        "last_activity":100});
    tx.execute(
        "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
        params![reference, session.to_string()],
    )
    .unwrap();
    for sql in [
        "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,'arrived',0)",
        "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,'arrived',1)",
    ] {
        tx.execute(sql, [reference]).unwrap();
    }
    index_entries(&tx, reference, "arrived", entries).unwrap();
    let source = crate::runner_snapshot::Source {
        agent_id: MOVED_AGENT.into(),
        harness: PI.into(),
        host_version: PI_VERSION.into(),
    };
    crate::runner_snapshot::snapshot_with_source(&tx, reference, Some(source)).unwrap()
}

fn index_entries(
    conn: &Connection,
    key: &str,
    line: &str,
    entries: &[(&str, &str)],
) -> rusqlite::Result<()> {
    for (ordinal, (mid, digest)) in entries.iter().enumerate() {
        conn.execute(
            "INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,
                 origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes)
             VALUES (?1,?2,?3,?4,100,'user','host',?5,?5,0,1)",
            params![key, line, i64::try_from(ordinal + 1).unwrap(), mid, digest],
        )?;
    }
    Ok(())
}

impl Arrival {
    /// The restored computer: the chat had a run here when its store was copied, and since
    /// then it goes on at another computer, which now sends it back.
    async fn new() -> Self {
        Self::with_saved_location(None).await
    }

    async fn with_saved_location(local_file_present: Option<bool>) -> Self {
        Self::with_index(local_file_present, &[]).await
    }

    async fn with_index(local_file_present: Option<bool>, incoming: &[(&str, &str)]) -> Self {
        let rig = Rig::streaming(&["pattern"]).await;
        rig.change("pattern", |record| {
            record.launch.agent = Some(MOVED_AGENT.into());
            record.retention_policy = None;
        });
        let key = reference("pattern");
        let journal = json!({"type":"session", "version":3, "id":"native-pattern", "cwd":"/there"});
        let state = arriving_state(&key, incoming);
        let door = Door::new(rig.door.clone());
        let mut end = rig.door.stream(&key).1.len() as u64;
        for (kind, bytes) in [
            (Kind::FileSnapshot, format!("{journal}\n").as_bytes()),
            (Kind::RunnerState, &state),
        ] {
            let admitted = door.admit(&key, end, &encode(kind, bytes)).await.unwrap();
            end = admitted.durable_offset;
        }
        rig.door.seal_for_move(CUT, &key, end);
        rig.residence(
            "pattern",
            Ok(json!({"state":"elsewhere", "agent_id":MOVED_AGENT, "holder_name":"Example"})),
        );
        let root = rig.f._dir.path().canonicalize().unwrap();
        std::fs::create_dir_all(root.join("project")).unwrap();
        let journals = Arc::new(Journals {
            root,
            cuts: Mutex::default(),
            replace: AtomicBool::new(false),
        });
        let mut this = Self { rig, journals };
        if let Some(present) = local_file_present {
            let paths = this.journals.pi_paths(&key).unwrap();
            let file = this.target();
            if present {
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(&file, b"older local copy\n").unwrap();
            }
            this.rig.change("pattern", |record| {
                record.launch.private_host_paths = Some(paths);
                record.content = Some(ContentLocator::Pi {
                    file,
                    session: "native-pattern".into(),
                });
            });
        }
        if local_file_present == Some(true) {
            this.rig.f.clock.fetch_add(SECOND, SeqCst);
            assert!(this.rig.start(true));
        } else {
            this.rig.lose(&["pattern"]);
        }
        this.receive();
        this
    }

    fn restored_index(&self, entries: &[(&str, &str)]) {
        self.rig
            .f
            .store
            .with_conn_fenced(|tx| {
                let key = reference("pattern");
                let lineage: String = tx.query_row(
                    "SELECT json_extract(record,'$.lineage') FROM harness_runner_session WHERE session_ref=?1",
                    [&key],
                    |row| row.get(0),
                )?;
                tx.execute(
                    "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
                    params![key, lineage],
                )?;
                index_entries(tx, &key, &lineage, entries)
            })
            .unwrap();
    }

    /// [`Self::new`], and the bring-back task has learned that the chat is elsewhere.
    async fn elsewhere() -> Self {
        let this = Self::new().await;
        this.rig.work(&this.rig.worker()).await;
        assert_eq!(this.row().unwrap().state, ELSEWHERE);
        this
    }

    fn project(&self) -> PathBuf {
        self.journals.root.join("project")
    }

    fn target(&self) -> PathBuf {
        let paths = self.journals.pi_paths(&reference("pattern")).unwrap();
        paths.session_dir.join("session.jsonl")
    }

    fn receive(&self) {
        let receiver = Receiver::new(
            &self.journals.root,
            self.rig.door.clone(),
            Arc::new(TestInventory {
                roots: vec![test_root(self.project(), "bound")],
                resolves: "the-project",
            }),
            None,
        );
        let host = FileHost::Pi(self.journals.clone());
        self.rig
            .f
            .runner
            .set_move_receiver(receiver.with_file_hosts(Some(host), None));
    }

    fn restart(&mut self) {
        self.rig.start(false);
        self.receive();
    }

    async fn call(&self, op: &str) -> Result<Value, ErrorBody> {
        self.rig.f.runner.agent_data(request(op)).await
    }

    fn row(&self) -> Option<Row> {
        self.rig.row("pattern")
    }

    /// The chat's owner deletes it here.
    async fn delete(&self) -> Value {
        let owner = binding("pattern");
        let released = self.rig.f.call(&owner, "session.release", json!({}));
        released.await.unwrap()
    }

    /// Let the chat's next look be due, and take it.
    async fn look(&self, worker: &Worker) {
        self.rig.f.clock.fetch_add(REST, SeqCst);
        self.rig.work(worker).await;
    }

    async fn code(&self) -> String {
        self.rig.send("pattern").await.unwrap_err().code
    }

    fn sql(&self, sql: &str) {
        self.rig
            .f
            .store
            .with_conn_fenced(|tx| tx.execute(sql, [reference("pattern")]))
            .unwrap();
    }

    fn records(&self) -> BTreeMap<String, Vec<String>> {
        self.rig.records("pattern")
    }

    /// Give the old record a row in every table that keeps something of a chat, as a busy chat
    /// has. The rows of the payer queue and of the session's own parts have a shape that the
    /// erasing reads, so they are left to the tests of those.
    fn fill(&self) -> BTreeSet<String> {
        let key = reference("pattern");
        let mut filled = BTreeSet::new();
        self.rig
            .f
            .store
            .with_conn_fenced(|tx| {
                for (table, _, _, treatment) in move_sessions::TABLES {
                    let kept = matches!(
                        treatment,
                        SnapshotTreatment::Keep
                            | SnapshotTreatment::Entry
                            | SnapshotTreatment::Display
                            | SnapshotTreatment::OutputContent
                            | SnapshotTreatment::Local
                    );
                    let own = ["runner_move_", "harness_runner_payer_", "harness_agent_"];
                    let skipped = [
                        "harness_runner_pending_import",
                        "harness_runner_retirement_erase",
                        "harness_runner_tombstone",
                        "harness_runner_stream_discard",
                    ];
                    if !kept
                        || skipped.contains(table)
                        || own.iter().any(|prefix| table.starts_with(prefix))
                    {
                        continue;
                    }
                    let columns: Vec<(String, String, bool)> = tx
                        .prepare("SELECT name, upper(type), \"notnull\" OR pk>0 FROM pragma_table_info(?1)")?
                        .query_map([table], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
                        .collect::<rusqlite::Result<_>>()?;
                    if !columns.iter().any(|(name, _, _)| name == "session_ref") {
                        continue;
                    }
                    let (names, values): (Vec<_>, Vec<_>) = columns
                        .iter()
                        .filter(|(_, _, required)| *required)
                        .map(|(name, kind, _)| {
                            let value = match (name.as_str(), kind.as_str()) {
                                ("session_ref", _) => format!("'{key}'"),
                                (_, "INTEGER") => "987654".into(),
                                (_, "BLOB") => "x'7b7d'".into(),
                                _ => "'{}'".to_string(),
                            };
                            (move_sessions::quote(name), value)
                        })
                        .unzip();
                    // Some tables only take rows that fit others. The run that began the chat
                    // left rows in the most important of them.
                    let sql = format!(
                        "INSERT INTO {table} ({}) VALUES ({})",
                        names.join(","),
                        values.join(",")
                    );
                    if tx.execute(&sql, []).is_ok() {
                        filled.insert((*table).to_owned());
                    }
                }
                Ok(())
            })
            .unwrap();
        filled
    }
}

#[tokio::test]
async fn a_move_replaces_the_present_files_of_a_chat_checked_elsewhere() {
    let this = Arrival::with_saved_location(Some(true)).await;
    let target = this.target();
    this.journals.replace.store(true, SeqCst);
    assert_eq!(this.row().unwrap().state, CHECK);
    assert_eq!(this.rig.work(&this.rig.worker()).await, Some(REST));
    assert!(this.row().unwrap().held_files);
    let refused = this.rig.send("pattern").await.unwrap_err();
    assert_eq!(refused.code, ELSEWHERE_CODE);
    assert!(refused.message.contains("Example"));
    assert_eq!(
        this.call("diverged").await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    this.call("import").await.unwrap();
    this.call("activate").await.unwrap();
    assert!(this.row().is_none());
    let journal = std::fs::read_to_string(target).unwrap();
    assert!(journal.contains("native-pattern"));
    assert!(!journal.contains("older local copy"));
}

const MISSING_MESSAGES: &str =
    "The destination already has messages that aren't in the chat being moved.";
const RESTORED: [(&str, &str); 2] = [("one", "first-digest"), ("two", "last-digest")];

async fn assert_restored_index(incoming: &[(&str, &str)], accepted: bool) {
    let this = Arrival::with_index(None, incoming).await;
    this.rig.work(&this.rig.worker()).await;
    assert_eq!(this.row().unwrap().state, ELSEWHERE);
    this.restored_index(&RESTORED);
    let before = this.records();
    assert_eq!(
        this.call("diverged").await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    let imported = this.call("import").await;
    if accepted {
        imported.unwrap();
        this.call("activate").await.unwrap();
        assert!(this.row().is_none());
        assert!(this.target().is_file());
    } else {
        let refused = imported.unwrap_err();
        assert_eq!(refused.code, RefusalCode::LocalAdvanced);
        assert_eq!(refused.message, MISSING_MESSAGES);
        assert_eq!(this.records(), before);
        assert!(!this.target().exists());
        assert!(!this
            .journals
            .root
            .join("agent-move-staging")
            .join(CUT)
            .exists());
    }
}

#[tokio::test]
async fn restored_arrival_requires_the_newest_indexed_message() {
    assert_restored_index(&RESTORED[..1], false).await;
    assert_restored_index(&RESTORED, true).await;
}

#[tokio::test]
async fn restored_arrival_rejects_the_same_id_with_a_different_digest() {
    assert_restored_index(&[RESTORED[0], ("two", "different-text")], false).await;
}

#[tokio::test]
async fn restored_arrival_rejects_a_fork_before_a_matching_newest_message() {
    assert_restored_index(&[("one", "a-fork"), RESTORED[1]], false).await;
}

#[tokio::test]
async fn restored_arrival_rejects_matching_messages_in_different_ordinals() {
    assert_restored_index(&[RESTORED[1], RESTORED[0]], false).await;
}

#[tokio::test]
async fn restored_arrival_checks_a_message_only_the_native_file_has() {
    let tail = [("native-only", "digest-of-native-only")];
    for (incoming, accepted) in [(&[][..], false), (&tail[..], true)] {
        let this = Arrival::with_index(Some(true), incoming).await;
        this.rig.work(&this.rig.worker()).await;
        assert!(this.row().unwrap().held_files);
        this.restored_index(&[]);
        *this.rig.f.host.stored_tail.lock().unwrap() = Some((tail[0].0.into(), tail[0].1.into()));
        this.journals.replace.store(true, SeqCst);
        let before = this.records();
        let imported = this.call("import").await;
        if accepted {
            imported.unwrap();
            this.call("activate").await.unwrap();
            assert!(this.row().is_none());
            assert_ne!(std::fs::read(this.target()).unwrap(), b"older local copy\n");
        } else {
            let refused = imported.unwrap_err();
            assert_eq!(refused.code, RefusalCode::LocalAdvanced);
            assert_eq!(refused.message, MISSING_MESSAGES);
            assert_eq!(this.records(), before);
            assert_eq!(std::fs::read(this.target()).unwrap(), b"older local copy\n");
        }
    }
}

#[tokio::test]
async fn backup_restore_ends_imported_arrival_and_another_cut_can_arrive() {
    let mut this = Arrival::elsewhere().await;
    this.rig.arrived_once("pattern");
    let before = this.records();
    this.call("import").await.unwrap();
    let staging = this.journals.root.join("agent-move-staging").join(CUT);
    let parts = this.journals.root.join("closed-history-arriving").join(CUT);
    std::fs::create_dir_all(&parts).unwrap();
    std::fs::write(parts.join("sealed-part"), b"not installed").unwrap();
    assert!(staging.join(reference("pattern")).is_file());

    crate::runner::from_backup::end_open_moves_except(
        &this.rig.f.store,
        &this.journals.root,
        this.rig.f.runner.now(),
        &BTreeSet::new(),
    )
    .unwrap();
    this.restart();
    assert!(!staging.exists());
    assert!(!parts.exists());
    assert!(!this.target().exists());
    assert_eq!(this.records(), before);
    assert_eq!(
        this.call("activate").await.unwrap_err().code,
        RefusalCode::CutUnknown
    );

    let new_cut = "00000000000000000000000000000052";
    let key = reference("pattern");
    let end = this.rig.door.stream(&key).1.len() as u64;
    this.rig.door.seal_for_move(new_cut, &key, end);
    for op in ["import", "activate"] {
        let req = Request::decode(
            &format!("agent_data.{op}"),
            &json!({"cutId":new_cut, "refs":[{"ref_kind":"pi-session","ref":key}]}),
        )
        .unwrap();
        this.rig.f.runner.agent_data(req).await.unwrap();
    }
    assert!(this.target().is_file());
    assert!(this.row().is_none());
}

#[tokio::test]
async fn missing_closed_files_rebuild_from_a_move_or_an_archive() {
    for archive in [false, true] {
        let mut this = Arrival::with_saved_location(Some(false)).await;
        let key = reference("pattern");
        let mut digest = Door::new(this.rig.door.clone())
            .cut_metadata(CUT, &key)
            .await
            .unwrap();
        if !archive {
            digest.end -= 1;
        }
        this.rig.closed("pattern", &digest);
        assert!(this.rig.start(true));
        this.receive();
        let request = |op| {
            let mut params = json!({"cutId": CUT, "refs":[{"ref_kind":"pi-session","ref":key}]});
            if archive {
                params["sourceCutId"] = json!("00000000000000000000000000000051");
            }
            Request::decode(&format!("agent_data.{op}"), &params).unwrap()
        };
        for op in ["import", "activate"] {
            this.rig
                .f
                .runner
                .agent_data(request(op))
                .await
                .unwrap_or_else(|why| panic!("archive={archive}, {op}: {why:?}"));
        }
        assert!(!this.rig.f.runner.store.cuts.gate.closed(&key));
        assert!(this.row().is_none());
        assert!(std::fs::read_to_string(this.target())
            .unwrap()
            .contains("native-pattern"));
    }
}

/// The whole path, in the order the move's driver takes it.
#[tokio::test]
async fn a_move_brings_a_chat_to_the_restored_computer_that_waits_for_it() {
    let mut this = Arrival::elsewhere().await;
    let key = reference("pattern");
    let filled = this.fill();
    // A side question that was open when the store was copied.
    this.sql("INSERT INTO harness_runner_fork_ask SELECT fork_id,'ask','{\"flight\":{\"run_id\":\"r\"}}' FROM harness_runner_fork WHERE session_ref=?1");
    // The check whether the agent was deleted, from an earlier stay of the chat here. Were it
    // still there afterwards, it could delete the backup of the chat that arrives.
    this.sql(
        "INSERT INTO harness_runner_stream_discard(session_ref,agent_id) VALUES (?1,'agent-1')",
    );
    let old = this.records();
    for table in [
        "harness_runner_stream_discard",
        "harness_runner_session",
        "harness_runner_send",
        "harness_runner_run",
        "harness_runner_move_stream",
        "harness_runner_agent_stream",
        "harness_runner_stream_version",
        "harness_runner_closed_session",
        "harness_runner_upload",
        "harness_runner_bring_back",
    ] {
        assert!(old.contains_key(table), "{table}: {filled:?}");
    }
    assert!(filled.len() > 40, "{filled:?}");
    assert_eq!(this.code().await, ELSEWHERE_CODE);

    let formats = this.call("describe").await.unwrap();
    assert_eq!(
        formats["formats"]["writes"]["pi-session"],
        format!("pi/{PI_VERSION}/1")
    );
    let at_cut = json!({"refs":[{"state":"at_cut"}]});
    let idle = json!({"refs":[{"state":"idle"}]});
    assert_eq!(this.call("diverged").await.unwrap(), at_cut);
    assert_eq!(this.call("busy").await.unwrap(), idle);
    let imported = this.call("import").await.unwrap();
    assert_eq!(imported["items"][0]["sessionRef"], key);
    assert_eq!(this.call("import").await.unwrap(), imported);
    assert_eq!(this.call("busy").await.unwrap(), idle);
    let staged = this.records();
    for (table, rows) in &old {
        assert_eq!(staged.get(table), Some(rows), "{table}");
    }
    assert_eq!(this.code().await, ELSEWHERE_CODE);
    assert!(!this.target().exists());

    assert_eq!(this.call("activate").await.unwrap(), json!({}));
    let journal = std::fs::read(this.target()).unwrap();
    assert_eq!(
        *this.journals.cuts.lock().unwrap(),
        [(this.target(), journal.len() as u64)]
    );
    // Of the old record nothing is left, table by table. What stands there now is the move's.
    let new = this.records();
    let left: BTreeMap<_, _> = new
        .iter()
        .map(|(t, rows)| (t.as_str(), rows.len()))
        .collect();
    let mut expected = BTreeMap::from([
        ("harness_runner_move_stream", 1),
        ("harness_runner_pending_import", 1),
        ("runner_move_receive", 1),
    ]);
    // These speak for something else than the chat's state: an event that was already told, the
    // deletion of the stream that a backup had before streams were named by their session, and
    // a side question's own child session and files, which are removed through its row.
    for table in [
        "harness_event_body",
        "harness_runner_legacy_discard",
        "harness_runner_fork",
    ] {
        if filled.contains(table) {
            expected.insert(table, 1);
        }
    }
    assert_eq!(left, expected);
    let (revoked, asks): (bool, i64) = this
        .rig
        .f
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT json_extract(record,'$.revoked'), (SELECT count(*) FROM harness_runner_fork_ask)
                 FROM harness_runner_fork WHERE session_ref=?1",
                [&key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })
        .unwrap();
    assert!(revoked && asks == 0);
    assert_ne!(
        new["harness_runner_move_stream"],
        old["harness_runner_move_stream"]
    );
    assert!(!this.rig.f.runner.is_returning(&key));
    assert!(!this.rig.f.runner.is_arriving(&key));
    assert_eq!(this.call("activate").await.unwrap(), json!({}));
    assert_eq!(this.call("import").await.unwrap(), imported);
    assert_eq!(this.records(), new);

    // The chat answers, and goes on from what arrived. The rows that the test made up for the
    // tables above can't be read by what uses them.
    for table in ["harness_event_body", "harness_runner_fork"] {
        this.sql(&format!("DELETE FROM {table} WHERE session_ref=?1"));
    }
    let head = head_binding(&this.project());
    for restarted in [false, true] {
        if restarted {
            this.restart();
        }
        let read = this.rig.f.call(&head, "session.head", json!({})).await;
        if let Err(refused) = read {
            assert_ne!(refused.code, ELSEWHERE_CODE);
            assert_ne!(refused.code, "session_restoring");
        }
    }
    let send = json!({"prompt":"go on", "send_id":"after-the-move"});
    this.rig.f.call(&head, "session.send", send).await.unwrap();
    this.rig.f.handover_finished(&key).await;
    this.rig
        .f
        .call(&head, "session.head", json!({}))
        .await
        .unwrap();
    let record = this.rig.f.runner.session(&key).unwrap().unwrap();
    assert_eq!((record.lineage_no, record.lineage.as_str()), (7, "arrived"));
    let sends: Vec<String> = this
        .rig
        .f
        .store
        .with_read(|conn| {
            conn.prepare("SELECT send_id FROM harness_runner_send WHERE session_ref=?1")?
                .query_map([&key], |row| row.get(0))?
                .collect()
        })
        .unwrap();
    // A send is stored under its sender's name and its own.
    assert_eq!(sends, [r#"["prefrontal-core","after-the-move"]"#]);
    // Nobody waits for the chat any more, and an answer from before doesn't change that.
    this.rig
        .f
        .runner
        .set_returning(&key, Returning::Elsewhere(None));
    assert!(!this.rig.f.runner.is_returning(&key));
    assert!(this.row().is_none());
    assert_eq!(this.rig.work(&this.rig.worker()).await, None);
}

/// As long as nobody can say who has the chat, or its data are here, nothing is replaced. While
/// the owner's deletion of the waiting record isn't over, the move is told to repeat its call.
#[tokio::test]
async fn only_a_chat_that_is_elsewhere_and_has_no_data_here_makes_way_for_a_move() {
    for case in [
        WAITING,
        IMPORTING,
        NOT_BACKED_UP,
        "data",
        "released",
        "parked",
    ] {
        let mut this = Arrival::elsewhere().await;
        match case {
            "data" => std::fs::write(this.rig.file("pattern"), b"a chat\n").unwrap(),
            "released" => this.sql(
                "UPDATE harness_runner_session SET record=json_set(record,'$.released',
                 json('{\"at_ms\":1,\"grace_until_ms\":1}')) WHERE session_ref=?1",
            ),
            "parked" => this.sql(&format!(
                "UPDATE harness_runner_bring_back SET due_at_ms={PARKED} WHERE session_ref=?1"
            )),
            state => {
                this.sql(&format!(
                    "UPDATE harness_runner_bring_back SET state='{state}' WHERE session_ref=?1"
                ));
                this.restart();
            }
        }
        let before = this.records();
        let diverged = this.call("diverged").await;
        // The owner's release parks the row in the transaction that stores it.
        let goes = case == "parked";
        if goes {
            assert_eq!(diverged.unwrap_err().code, RefusalCode::Unavailable);
        } else {
            let unknown = json!({"refs":[{"state":"unknown"}]});
            assert_eq!(diverged.unwrap(), unknown, "{case}");
        }
        if !goes && case != "released" {
            let busy = this.call("busy").await.unwrap();
            assert_eq!(busy["refs"][0]["state"], "busy", "{case}");
        }
        let refused = this.call("import").await.unwrap_err();
        let code = if goes {
            RefusalCode::Unavailable
        } else {
            RefusalCode::LocalAdvanced
        };
        assert_eq!(refused.code, code, "{case}");
        assert_eq!(this.records(), before, "{case}");
        assert!(!this.target().exists(), "{case}");
        this.call("abort").await.unwrap();
        assert_eq!(this.records(), before, "{case}");
    }
}

/// An aborted move, a failed import and a refused activation leave the chat as it was, with
/// the receipt of the move that had brought it here once.
#[tokio::test]
async fn a_move_that_does_not_happen_leaves_the_waiting_chat_as_it_was() {
    let mut this = Arrival::elsewhere().await;
    this.rig.arrived_once("pattern");
    let before = this.records();
    let unchanged = async |this: &Arrival, why: &str| {
        assert_eq!(this.records(), before, "{why}");
        assert_eq!(this.code().await, ELSEWHERE_CODE, "{why}");
    };

    // The import fails while the cut is read. The chat stays with the move all the same.
    this.rig
        .door
        .refuse_next("session.read", "cut_import_pending", Value::Null);
    let failed = this.call("import").await.unwrap_err();
    assert_eq!(failed.code, RefusalCode::CutNotReady);
    unchanged(&this, "a failed import").await;
    assert!(this.rig.f.runner.is_arriving(&reference("pattern")));

    // The data that somebody put there meanwhile are nobody's to replace.
    this.call("import").await.unwrap();
    std::fs::create_dir_all(this.target().parent().unwrap()).unwrap();
    std::fs::write(this.target(), b"somebody's").unwrap();
    let refused = this.call("activate").await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::LocalAdvanced);
    assert_eq!(std::fs::read(this.target()).unwrap(), b"somebody's");
    std::fs::remove_file(this.target()).unwrap();
    this.call("abort").await.unwrap();
    unchanged(&this, "a refused activation").await;
    assert!(!this.rig.f.runner.is_arriving(&reference("pattern")));
    this.restart();
    unchanged(&this, "a restart").await;
    assert!(!this.rig.f.runner.is_arriving(&reference("pattern")));
}

/// The transaction that would replace the records fails after the journal was written. The
/// old records and the wait are whole, and the same activation finishes later.
#[tokio::test]
async fn an_activation_that_stops_half_way_keeps_the_old_records_until_it_is_repeated() {
    let mut this = Arrival::elsewhere().await;
    this.call("import").await.unwrap();
    let mut before = this.records();
    let store = this.rig.f.store.clone();
    store.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER stop BEFORE INSERT ON harness_runner_pending_import BEGIN SELECT RAISE(FAIL, 'stop'); END;")).unwrap();
    this.call("activate").await.unwrap_err();
    let mut after = this.records();
    // Only the receipt says that the journal is being written.
    before.remove("runner_move_receive");
    after.remove("runner_move_receive");
    assert_eq!(after, before);
    assert_eq!(this.code().await, ELSEWHERE_CODE);
    assert!(this.target().exists());

    store
        .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER stop"))
        .unwrap();
    this.restart();
    this.rig.residence("pattern", Ok(json!({"state":"here"})));
    this.look(&this.rig.worker()).await;
    assert_eq!(this.row().unwrap().state, ELSEWHERE);
    assert_eq!(this.call("activate").await.unwrap(), json!({}));
    assert!(this.row().is_none());
}

/// Backup and Restore answers that the chat is on this computer as soon as the move's records
/// are there. The bring-back task doesn't act on that while the move is open.
#[tokio::test]
async fn the_bring_back_task_leaves_a_chat_alone_while_a_move_brings_it() {
    let mut this = Arrival::elsewhere().await;
    let key = reference("pattern");
    let here = || Ok(json!({"state":"here", "epoch":4, "agent_id":MOVED_AGENT}));
    this.rig.residence("pattern", here());
    this.rig
        .door
        .set_status(&key, json!({"place":"this_computer", "inUse":true}));
    let untouched = |this: &Arrival, before: &Option<Row>, at: &str| {
        assert_eq!(this.row(), *before, "{at}");
        assert!(!this.rig.file("pattern").exists(), "{at}");
    };
    let before = this.row();
    let worker = this.rig.worker();

    // The cut is still being read.
    this.rig.door.stall("session.read");
    {
        let import = this.call("import");
        tokio::pin!(import);
        tokio::select! {
            answer = &mut import => panic!("the import didn't wait: {answer:?}"),
            _ = async {
                while this.rig.door.held() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            } => {}
        }
        this.look(&worker).await;
        untouched(&this, &before, "while the cut is read");
        // Nor may the operator's restore, nor a deletion.
        let restore = crate::agent_streams::restore::RestoreRequest {
            dry_run: false,
            sessions: Some(vec![key.clone()]),
        };
        let restored = worker.restorer.run(restore).await.unwrap();
        assert_eq!(
            restored["sessions"][0]["refused"]["code"], "session_moving",
            "{restored}"
        );
        untouched(&this, &before, "after the operator's restore");
        assert!(!this.rig.f.runner.may_delete_for_test(&key));
        this.rig.door.release("session.read");
        import.await.unwrap();
    }
    this.look(&worker).await;
    untouched(&this, &before, "after the import");
    this.restart();
    let worker = this.rig.worker();
    this.look(&worker).await;
    untouched(&this, &before, "after a restart");
    // The move is given up: now the answer counts.
    this.call("abort").await.unwrap();
    this.look(&worker).await;
    assert!(this.row().is_none());
    assert!(this.rig.file("pattern").exists());
}

/// Also when the first import failed and the module started again before the next one.
#[tokio::test]
async fn a_move_whose_import_failed_still_keeps_the_bring_back_task_away() {
    let mut this = Arrival::elsewhere().await;
    this.rig
        .door
        .refuse_next("session.read", "cut_import_pending", Value::Null);
    this.call("import").await.unwrap_err();
    let before = this.row();
    this.restart();
    this.rig.residence("pattern", Ok(json!({"state":"here"})));
    this.look(&this.rig.worker()).await;
    assert_eq!(this.row(), before);
    assert!(!this.rig.file("pattern").exists());
    this.call("import").await.unwrap();
    this.call("activate").await.unwrap();
    assert!(this.target().exists());
}

/// Agents and Projects, whose answer is still on its way while something else happens.
pub(super) struct Slow<F>(pub(super) F);

#[async_trait::async_trait]
impl<F, R> Residence for Slow<F>
where
    F: Fn() -> R + Send + Sync,
    R: std::future::Future<Output = Value> + Send,
{
    async fn residence(&self, _: &str) -> Result<Value, DoorError> {
        Ok((self.0)().await)
    }
}

#[tokio::test]
async fn an_answer_from_before_the_import_no_longer_counts() {
    for answer in [
        json!({"state":"here", "epoch":4}),
        json!({"state":"unknown"}),
        json!({"state":"elsewhere", "holder_name":"Another"}),
    ] {
        let this = Arrival::elsewhere().await;
        this.rig.door.set_status(
            &reference("pattern"),
            json!({"place":"this_computer", "inUse":true}),
        );
        let before = this.row();
        let mut worker = this.rig.worker();
        let runner = this.rig.f.runner.clone();
        let late = answer.clone();
        worker.residence = Arc::new(Slow(move || {
            let (runner, late) = (runner.clone(), late.clone());
            async move {
                runner.agent_data(request("import")).await.unwrap();
                late
            }
        }));
        this.look(&worker).await;
        assert_eq!(this.row(), before, "{answer}");
        assert!(!this.rig.file("pattern").exists(), "{answer}");
        assert_eq!(this.code().await, ELSEWHERE_CODE, "{answer}");
        assert_eq!(this.call("activate").await.unwrap(), json!({}), "{answer}");
    }
}

/// The chat is deleted while the answer about it is on its way. Its row is what holds the name
/// then, and no late answer takes it off or lets the row be due again, also over a restart.
#[tokio::test]
async fn a_late_answer_does_not_free_the_name_of_a_chat_that_was_deleted_meanwhile() {
    for answer in [
        json!({"state":"not_an_agent"}),
        json!({"state":"here"}),
        json!({"state":"unknown"}),
        json!({"state":"elsewhere", "holder_name":"Another"}),
    ] {
        let mut this = Arrival::elsewhere().await;
        let key = reference("pattern");
        this.rig
            .door
            .set_status(&key, json!({"place":"this_computer", "inUse":true}));
        let mut worker = this.rig.worker();
        let runner = this.rig.f.runner.clone();
        let late = answer.clone();
        worker.residence = Arc::new(Slow(move || {
            let (runner, late) = (runner.clone(), late.clone());
            async move {
                let release = br#"{"method":"session.release","params":{}}"#;
                let deleted = runner.dispatch(&binding("pattern"), release).await.unwrap();
                let deleted: Value = serde_json::from_str(&deleted).unwrap();
                assert_eq!(deleted, json!({"state":"deleted"}));
                late
            }
        }));
        this.look(&worker).await;
        assert_eq!(this.code().await, ELSEWHERE_CODE, "{answer}");
        let parked = |conn: &Connection| is_parked(conn, &key);
        assert!(this.rig.f.store.with_read(parked).unwrap(), "{answer}");
        assert!(!this.rig.file("pattern").exists(), "{answer}");
        this.restart();
        assert_eq!(
            this.code().await,
            ELSEWHERE_CODE,
            "after a restart: {answer}"
        );
    }
}

/// The owner says which state of the chat it wants deleted. Only an old copy is here, which
/// can't tell whether the chat is still in that state.
#[tokio::test]
async fn a_deletion_that_expects_a_state_is_refused_for_a_chat_elsewhere() {
    let this = Arrival::elsewhere().await;
    let owner = binding("pattern");
    let expect = json!({"expect":{"incarnation":"another", "history_version":1}});
    let refused = this.rig.f.call(&owner, "session.release", expect);
    assert_eq!(refused.await.unwrap_err().code, ELSEWHERE_CODE);
    assert_eq!(this.row().unwrap().state, ELSEWHERE);
    assert_eq!(this.delete().await, json!({"state":"deleted"}));
}

/// The move begins with Agents and Projects, which says so at once. The chat is as much
/// elsewhere as before, so the steps that follow find what they need. A chat of which nobody
/// said yet that it is elsewhere stays one that waits.
#[tokio::test]
async fn the_notice_that_its_agent_moves_does_not_close_the_way_for_a_chat_elsewhere() {
    for known in [true, false] {
        let this = match known {
            true => Arrival::elsewhere().await,
            false => Arrival::new().await,
        };
        let worker = this.rig.worker();
        let moving = json!({"state":"moving", "agent_id":MOVED_AGENT});
        this.rig.residence("pattern", Ok(moving));
        worker.moved.store(true, SeqCst);
        this.rig.work(&worker).await;
        let row = this.row().unwrap();
        assert_eq!(row.code.as_deref(), Some(MOVING));
        let diverged = this.call("diverged").await.unwrap()["refs"][0]["state"].clone();
        let busy = this.call("busy").await.unwrap()["refs"][0]["state"].clone();
        let import = this.call("import").await;
        if known {
            assert_eq!(row.state, ELSEWHERE);
            // The computer that callers are told of stays the same.
            assert_eq!(row.reason.as_deref(), Some("Example"));
            let refused = this.rig.send("pattern").await.unwrap_err();
            assert_eq!(refused.message, "This chat is in use on Example.");
            assert_eq!((diverged, busy), (json!("at_cut"), json!("idle")));
            import.unwrap();
        } else {
            assert_eq!(row.state, WAITING);
            assert_eq!(this.code().await, "session_restoring");
            assert_eq!((diverged, busy), (json!("unknown"), json!("busy")));
            import.unwrap_err();
        }
    }
}

/// The owner deletes the waiting record of a chat that another computer has. The name stays
/// held, so nobody begins another chat under it, and a move brings the chat as one that was
/// never here.
#[tokio::test]
async fn a_chat_that_was_deleted_here_keeps_its_name_held_until_a_move_brings_it() {
    let mut this = Arrival::elsewhere().await;
    let key = reference("pattern");
    let stream = this.rig.door.stream(&key);
    assert_eq!(this.delete().await, json!({"state":"deleted"}));
    // A restart, and then another computer that starts with a copy of this one's store.
    for start in [None, Some(false), Some(true)] {
        if let Some(copied) = start {
            this.rig.start(copied);
            this.receive();
        }
        this.look(&this.rig.worker()).await;
        this.rig.f.runner.sweep().await;
        assert_eq!(this.delete().await, json!({"state":"absent"}), "{start:?}");
        assert_eq!(this.code().await, ELSEWHERE_CODE, "{start:?}");
        let owner = binding("pattern");
        let read = this.rig.f.call(&owner, "session.head", json!({}));
        assert_eq!(read.await.unwrap_err().code, ELSEWHERE_CODE, "{start:?}");
        this.rig.producer(false).settle().await;
        assert_eq!(this.rig.door.stream(&key), stream, "{start:?}");
    }
    assert_eq!(this.rig.door.calls("session.discard"), 0);

    let at_cut = json!({"refs":[{"state":"at_cut"}]});
    assert_eq!(this.call("diverged").await.unwrap(), at_cut);
    this.call("import").await.unwrap();
    assert_eq!(this.code().await, ELSEWHERE_CODE);
    assert_eq!(this.call("activate").await.unwrap(), json!({}));
    assert!(this.target().exists());
    // What the deletion left is gone, too. Beside the move's own rows there is the mark that
    // keeps out writers from before the deletion.
    let left: Vec<_> = this.records().into_keys().collect();
    let moves = [
        "harness_runner_move_stream",
        "harness_runner_pending_import",
        "runner_move_receive",
        "runner_retention",
    ];
    assert_eq!(left, moves);
    this.restart();
    let send = json!({"prompt":"go on", "send_id":"after-the-move"});
    let head = head_binding(&this.project());
    this.rig.f.call(&head, "session.send", send).await.unwrap();
    this.rig.f.handover_finished(&key).await;
    let record = this.rig.f.runner.session(&key).unwrap().unwrap();
    assert_eq!((record.lineage_no, record.lineage.as_str()), (7, "arrived"));
}
