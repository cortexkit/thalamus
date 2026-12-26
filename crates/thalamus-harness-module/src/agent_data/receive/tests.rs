use crate::agent_data::receive::check_version;
use crate::agent_data::receive::host;
use crate::agent_data::receive::*;
use crate::agent_streams::door::Door;
use crate::agent_streams::frame::FRAME_VERSION;
use crate::agent_streams::{
    frame::{encode, Kind},
    stand_in::StandInDoor,
};
use crate::runner_snapshot;
use cortexkit_role_agent_data::errors::ErrorBody;
use cortexkit_role_agent_data::errors::RefusalCode;
use cortexkit_role_agent_data::request::Request;
use rusqlite::params;
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::Value;
use serde_json::{json, value::RawValue};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

const CUT: &str = "00000000000000000000000000000042";
const NATIVE: &str = "ses_incoming";
const VERSION: &str = "2.4.3";

#[cfg(any(unix, windows))]
#[path = "tests/file.rs"]
mod file;

#[derive(Default)]
struct Server {
    info: Mutex<Option<Value>>,
    messages: Mutex<Vec<String>>,
    imports: AtomicUsize,
    stop_after_write: AtomicBool,
    before_import: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    written: tokio::sync::Notify,
}

struct HostFixture(Arc<Server>, PathBuf);

#[async_trait::async_trait]
impl Host for HostFixture {
    async fn connect(&self) -> Result<host::Connected, ErrorBody> {
        Ok(host::Connected::OpenCode(self.0.clone()))
    }

    fn stream_database(&self) -> Option<PathBuf> {
        Some(self.1.clone())
    }
}

#[async_trait::async_trait]
impl host::Server for Server {
    async fn version(&self) -> Result<String, ErrorBody> {
        Ok(VERSION.into())
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        assert_eq!(native, NATIVE);
        Ok(self.info.lock().unwrap().clone())
    }

    async fn import(&self, file: fs::File, len: u64) -> Result<Value, ErrorBody> {
        #[derive(Deserialize)]
        struct Body {
            info: Value,
            location: Value,
            messages: Vec<Box<RawValue>>,
        }
        assert_eq!(file.metadata().unwrap().len(), len);
        if let Some(look) = self.before_import.lock().unwrap().take() {
            look();
        }
        let body: Body = serde_json::from_reader(std::io::BufReader::new(file)).unwrap();
        self.imports.fetch_add(1, Ordering::SeqCst);
        let mut info = body.info;
        info["location"] = body.location;
        *self.info.lock().unwrap() = Some(info.clone());
        *self.messages.lock().unwrap() = body
            .messages
            .iter()
            .map(|message| message.get().to_owned())
            .collect();
        if self.stop_after_write.load(Ordering::SeqCst) {
            self.written.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(info)
    }

    async fn remove(&self, native: &str) -> Result<(), ErrorBody> {
        assert_eq!(native, NATIVE);
        *self.info.lock().unwrap() = None;
        self.messages.lock().unwrap().clear();
        Ok(())
    }

    async fn messages(
        &self,
        _: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody> {
        let at = cursor.map_or(0, |cursor| cursor.parse::<usize>().unwrap());
        let messages = self.messages.lock().unwrap();
        let page = messages
            .get(at)
            .map(|row| RawValue::from_string(row.clone()).unwrap())
            .into_iter()
            .collect();
        let next = (at + 1 < messages.len()).then(|| (at + 1).to_string());
        Ok((page, next))
    }
}

struct Fixture {
    local: crate::runner::stand_in::Fixture,
    door: Arc<StandInDoor>,
    server: Arc<Server>,
    reference: String,
    end: u64,
    project: PathBuf,
    snapshot: Vec<u8>,
}

impl Fixture {
    async fn new(version: &str, trimmed: bool) -> Self {
        Self::with_frame(version, trimmed, FRAME_VERSION).await
    }

    async fn with_frame(version: &str, trimmed: bool, frame: u64) -> Self {
        Self::with_name(version, trimmed, frame, NATIVE).await
    }

    async fn with_name(version: &str, trimmed: bool, frame: u64, name: &str) -> Self {
        let reply =
            json!({"id":"m2","type":"assistant","text":"done","credentialID":"cred_source"});
        Self::with_reply(version, trimmed, frame, name, reply).await
    }

    async fn with_reply(
        version: &str,
        trimmed: bool,
        frame: u64,
        name: &str,
        reply: Value,
    ) -> Self {
        let local = crate::runner::stand_in::fixture();
        let reference = crate::move_sessions::session_ref(crate::MODULE_ID, "opencode2", name);
        let mut source_db = Connection::open_in_memory().unwrap();
        for (_, chain) in crate::store_schema::CHAINS {
            for migration in chain {
                source_db.execute_batch(migration.statements).unwrap();
            }
        }
        let source = source_db.transaction().unwrap();
        let session = json!({"harness":"opencode2", "session":name,"lineage":"line","lineage_no":1,"last_activity":100});
        source
            .execute(
                "INSERT INTO harness_runner_session VALUES (?1,?2,100)",
                params![reference, session.to_string()],
            )
            .unwrap();
        source.execute("INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count) VALUES (?1,'line',1)", [&reference]).unwrap();
        source.execute("INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal) VALUES (?1,'line',1)", [&reference]).unwrap();
        let mut snapshot = runner_snapshot::snapshot_with_source(
            &source,
            &reference,
            Some(runner_snapshot::Source {
                agent_id: "agent-1".into(),
                harness: "opencode2".into(),
                host_version: version.into(),
            }),
        )
        .unwrap();
        snapshot.extend_from_slice(b"\n \n");

        let door = Arc::new(StandInDoor::uploading());
        let transport = Door::new(door.clone());
        let header = json!({"format":frame, "harness":"opencode2", "session_ref":reference,"native_session":NATIVE,"host_version":version});
        let info = json!({"id":NATIVE, "location":{"directory":"/sender"}});
        let messages = json!([{"id":"m1","type":"user","text":"hi"}, reply]);
        let frames = [
            encode(Kind::Header, &serde_json::to_vec(&header).unwrap()),
            encode(
                Kind::RecordSnapshot,
                &serde_json::to_vec(&json!({"info":info,"messages":messages})).unwrap(),
            ),
            encode(Kind::RunnerState, &snapshot),
        ];
        let mut end = 0;
        for frame in &frames {
            end = transport
                .admit(&reference, end, frame)
                .await
                .unwrap()
                .durable_offset;
        }
        if trimmed {
            let floor = frames[0].len() as u64;
            transport
                .checkpoint(&reference, floor, floor + frames[1].len() as u64)
                .await
                .unwrap();
            assert_eq!(transport.trim(&reference, floor).await.unwrap().1, floor);
        }
        door.seal_for_move(CUT, &reference, end);
        let project = local._dir.path().join("project-on-receiver");
        fs::create_dir(&project).unwrap();
        let rig = Self {
            local,
            door,
            server: Arc::default(),
            reference,
            end,
            project,
            snapshot,
        };
        rig.configure();
        rig
    }

    fn configure(&self) {
        self.configure_at(self.local._dir.path());
    }

    fn configure_at(&self, root: &std::path::Path) {
        let database = self.local._dir.path().join("opencode.db");
        let conn = Connection::open(&database).unwrap();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS session_message (
            session_id TEXT, id TEXT, type TEXT, seq INTEGER, time_updated INTEGER, data TEXT);
            DELETE FROM session_message;",
        )
        .unwrap();
        for (id, kind, seq, text) in [("m1", "user", 42, "hi"), ("m2", "assistant", 49, "done")] {
            conn.execute(
                "INSERT INTO session_message VALUES (?1,?2,?3,?4,?5,?6)",
                params![
                    NATIVE,
                    id,
                    kind,
                    seq,
                    1_000 + seq,
                    json!({"text":text}).to_string()
                ],
            )
            .unwrap();
        }
        self.local.runner.set_move_receiver(Receiver::new(
            root,
            self.door.clone(),
            Arc::new(TestInventory {
                roots: vec![test_root(&self.project, "bound")],
                resolves: "the-project",
            }),
            Some(Arc::new(HostFixture(self.server.clone(), database))),
        ));
    }

    fn request(&self, op: &str) -> Request {
        self.request_from(op, None)
    }

    /// A request as a restore from an archive file sends it, naming the cut the archive
    /// was sealed under when `source` is given.
    fn request_from(&self, op: &str, source: Option<&str>) -> Request {
        let mut params =
            json!({"cutId":CUT,"refs":[{"ref_kind":"opencode2-session","ref":self.reference}]});
        if let Some(source) = source {
            params["sourceCutId"] = json!(source);
        }
        Request::decode(&format!("agent_data.{op}"), &params).unwrap()
    }

    async fn call(&self, op: &str) -> Result<Value, ErrorBody> {
        self.local.runner.agent_data(self.request(op)).await
    }

    async fn call_with_ref(&self, op: &str, reference: &str) -> Result<Value, ErrorBody> {
        let request = Request::decode(
            &format!("agent_data.{op}"),
            &json!({"cutId":CUT,"refs":[{"ref_kind":"opencode2-session","ref":reference}]}),
        )
        .unwrap();
        self.local.runner.agent_data(request).await
    }

    fn writes(&self) -> (bool, bool) {
        self.local.store.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1),
             EXISTS(SELECT 1 FROM harness_runner_session WHERE session_ref=?1)", [&self.reference], |r| Ok((r.get(0)?, r.get(1)?)),
        )).unwrap()
    }

    fn stage_exists(&self) -> bool {
        self.local
            ._dir
            .path()
            .join("agent-move-staging")
            .join(CUT)
            .exists()
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_receive_spool_accepts_a_resolved_data_root_but_refuses_a_staging_link() {
    use std::os::unix::fs::symlink;

    let temp = crate::tests::module_data_dir();
    let volume = temp.path().join("volume");
    let actual = volume.join("module");
    fs::create_dir_all(&actual).unwrap();
    let alias = temp.path().join("alias");
    symlink(&volume, &alias).unwrap();
    let (_store, _ledger, root) =
        crate::wire::open_ledger(&crate::tests::ack(&alias.join("module/store.db"))).unwrap();
    let mut rig = Fixture::new(VERSION, false).await;
    rig.local.restart();
    rig.configure_at(&root);

    let staging = actual.join("agent-move-staging");
    fs::create_dir(&staging).unwrap();
    let outside = temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let cut = staging.join(CUT);
    symlink(&outside, &cut).unwrap();
    assert_eq!(
        rig.call("import").await.unwrap_err().code,
        RefusalCode::Unavailable
    );
    assert_eq!(fs::read_dir(&outside).unwrap().count(), 0);
    assert_eq!(rig.writes(), (false, false));

    assert!(cut.is_symlink());
    fs::remove_file(&cut).unwrap();
    let imported = rig.call("import").await.unwrap();
    assert_eq!(imported["items"][0]["sessionRef"], rig.reference);
    assert!(cut.is_dir());
}

#[cfg(unix)]
#[tokio::test]
async fn refused_import_leaves_a_linked_staging_root_and_its_foreign_cut_alone() {
    let rig = Fixture::new(VERSION, false).await;
    let outside = crate::tests::module_data_dir();
    let foreign_cut = outside.path().join(CUT);
    fs::create_dir(&foreign_cut).unwrap();
    let sentinel = foreign_cut.join("keep");
    fs::write(&sentinel, b"unrelated data").unwrap();
    let staging = rig.local._dir.path().join("agent-move-staging");
    std::os::unix::fs::symlink(outside.path(), &staging).unwrap();

    let refusal = rig.call("import").await.unwrap_err();
    assert_eq!(refusal.code, RefusalCode::Unavailable);
    assert!(staging.is_symlink(), "the staging link was changed");
    assert_eq!(
        fs::read(&sentinel).expect("the foreign cut was removed"),
        b"unrelated data"
    );
    assert_eq!(rig.writes(), (false, false));
}

#[tokio::test]
async fn import_with_the_registered_name_stages_the_hashed_stream() {
    let rig = Fixture::new(VERSION, false).await;
    let imported = rig.call_with_ref("import", NATIVE).await.unwrap();
    assert_eq!(imported["items"][0]["sessionRef"], rig.reference);
    assert_eq!(imported["items"][0]["endOffset"], rig.end);
    assert!(rig.stage_exists());
}

#[tokio::test]
async fn activate_with_the_registered_name_keeps_the_same_route_identity_after_restart() {
    let mut rig = Fixture::new(VERSION, false).await;
    rig.call_with_ref("import", NATIVE).await.unwrap();
    rig.local.restart();
    rig.configure();
    assert_eq!(
        rig.call_with_ref("activate", NATIVE).await.unwrap(),
        json!({})
    );
    assert_eq!(rig.writes(), (true, false));
    let row: Vec<u8> = rig
        .local
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&rig.reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&row).unwrap()["session"]["session"],
        NATIVE
    );
}

#[tokio::test]
async fn import_prefers_the_derived_item_for_an_unheld_hex_session_name() {
    let name = "1234567890abcdef1234567890abcdef";
    let rig = Fixture::with_name(VERSION, false, FRAME_VERSION, name).await;
    // Both keys exist in the cut. Only the derived item carries the requested session.
    let legacy = Door::new(rig.door.clone())
        .admit(name, 0, b"other item")
        .await
        .unwrap()
        .durable_offset;
    rig.door.seal_for_move(CUT, name, legacy);
    let imported = rig.call_with_ref("import", name).await.unwrap();
    assert_eq!(imported["items"][0]["sessionRef"], rig.reference);
}

#[tokio::test]
async fn import_falls_back_to_the_literal_hash_only_if_the_derived_item_is_missing() {
    let rig = Fixture::new(VERSION, false).await;
    rig.door
        .refuse_next("session.read", "cut_import_pending", Value::Null);
    let before_pending = rig.door.calls("session.read");
    assert_eq!(
        rig.call("import").await.unwrap_err().code,
        RefusalCode::CutNotReady
    );
    assert_eq!(rig.door.calls("session.read") - before_pending, 1);

    let reads = rig.door.calls("session.read");
    let imported = rig.call("import").await.unwrap();
    assert_eq!(imported["items"][0]["sessionRef"], rig.reference);
    assert_eq!(rig.door.calls("session.read") - reads, 2);
}

#[test]
fn only_a_proven_version_pair_is_accepted() {
    // OpenCode suggests the version it runs, so the file hosts' fallbacks are unused here.
    let fallbacks = crate::agent_data::receive::MoveFallbacks {
        pi: "unused",
        claude_code: "unused",
    };
    check_version(
        crate::agent_data::receive::Kind::OpenCode,
        "2.4.3",
        "2.4.3",
        &fallbacks,
    )
    .unwrap();
    let refused = check_version(
        crate::agent_data::receive::Kind::OpenCode,
        "2.4.2",
        "2.4.3",
        &fallbacks,
    )
    .unwrap_err();
    assert_eq!(refused.code, RefusalCode::IncompatibleVersion);
    assert_eq!(
        refused.detail.unwrap(),
        serde_json::json!({"found":"opencode2/2.4.2/1","required":"opencode2/2.4.3/1"})
    );
}

#[tokio::test]
async fn a_cut_in_a_format_this_build_does_not_read_is_refused_at_import() {
    let rig = Fixture::with_frame(VERSION, false, FRAME_VERSION + 1).await;
    let refused = rig.call("import").await.unwrap_err();
    assert_eq!(refused.code, RefusalCode::IncompatibleVersion);
    assert_eq!(
        refused.detail.unwrap(),
        json!({"found":"opencode2/2.4.3/2","required":"opencode2/2.4.3/1"})
    );
    assert_eq!(rig.call("status").await.unwrap(), json!({"step":"none"}));
    assert!(!rig.stage_exists());
    assert_eq!(rig.writes(), (false, false));
}

#[tokio::test]
async fn moved_opencode_billing_cut_is_the_last_copied_sequence() {
    let rig = Fixture::new(VERSION, false).await;
    rig.call("import").await.unwrap();
    assert!(billing_cut(&rig.local, &rig.reference).is_null());
    rig.call("activate").await.unwrap();
    assert_eq!(billing_cut(&rig.local, &rig.reference), json!({"seq":49}));
}

#[tokio::test]
async fn agent_data_activation_checks_the_account_neutral_rows_it_installs() {
    let rig = Fixture::new(VERSION, false).await;
    rig.call("import").await.unwrap();
    rig.call("activate").await.unwrap();
    let posted = rig.server.messages.lock().unwrap();
    let assistant: Value = serde_json::from_str(&posted[1]).unwrap();
    assert_eq!(
        assistant,
        json!({"id":"m2","type":"assistant","text":"done"})
    );
}

/// Give the receiver the record of a chat that its restored store lists as in use elsewhere,
/// with its data missing at `content`.
async fn restored_elsewhere(
    local: &crate::runner::stand_in::Fixture,
    reference: &str,
    name: &str,
    content: crate::runner::store::harness_content::ContentLocator,
) {
    let owner = crate::runner::stand_in::owner();
    let start = json!({"prompt":"hello", "send_id":"first"});
    local.call(&owner, "session.send", start).await.unwrap();
    let like = owner.session_ref().unwrap();
    local.handover_finished(&like).await;
    local
        .runner
        .restore_elsewhere_for_test(&like, reference, name, content);
}

/// What the move's driver asks before it moves a chat to this computer.
async fn lets_a_move_in(
    local: &crate::runner::stand_in::Fixture,
    kind: &str,
    reference: &str,
) -> bool {
    let refs = json!([{"ref_kind":kind,"ref":reference}]);
    let ask = async |op: &str, params: Value| {
        let request = Request::decode(op, &params).unwrap();
        local.runner.agent_data(request).await.unwrap()["refs"][0]["state"].clone()
    };
    let diverged = ask("agent_data.diverged", json!({"cutId":CUT,"refs":refs})).await;
    let busy = ask("agent_data.busy", json!({"refs":refs})).await;
    diverged == "at_cut" && busy == "idle"
}

/// Astrocyte's list names the restored chat. It learns how much of the chat was billed
/// elsewhere before OpenCode has a message of it.
#[tokio::test]
async fn a_move_to_a_restored_computer_replaces_the_record_that_waits() {
    let reply = json!({"id":"m2","type":"assistant","text":"done","time":{"completed":2}});
    let rig = Fixture::with_reply(VERSION, false, FRAME_VERSION, NATIVE, reply).await;
    let root = rig.local._dir.path().to_owned();
    let server = root.join("opencode2-server");
    fs::create_dir_all(server.join("data/opencode")).unwrap();
    let content = crate::runner::store::harness_content::ContentLocator::Opencode2 {
        session: NATIVE.into(),
        server: server.to_str().unwrap().into(),
    };
    restored_elsewhere(&rig.local, &rig.reference, NATIVE, content).await;
    rig.local.runner.enable_billing(&root, None).unwrap();
    let listed = move || {
        let roots = fs::read(root.join("opencode-sessions/roots.json")).unwrap();
        let roots: Value = serde_json::from_slice(&roots).unwrap();
        let stores = roots["roots"].as_array().unwrap().clone();
        let sessions = stores
            .iter()
            .flat_map(|store| store["sessions"].as_array().unwrap());
        let item = sessions.into_iter().find(|item| item["session"] == NATIVE);
        item.expect("the restored chat is listed")["imported_through_seq"].clone()
    };
    assert!(listed().is_null());
    assert!(lets_a_move_in(&rig.local, "opencode2-session", &rig.reference).await);
    let imported = rig.call("import").await.unwrap();
    assert_eq!(rig.writes(), (false, true));
    let seen = Arc::new(Mutex::new(Value::Null));
    let told = seen.clone();
    *rig.server.before_import.lock().unwrap() =
        Some(Box::new(move || *told.lock().unwrap() = listed()));
    assert_eq!(rig.call("activate").await.unwrap(), json!({}));
    assert_eq!(*seen.lock().unwrap(), json!(2));
    assert_eq!(rig.writes(), (true, false));
    assert!(!rig.local.runner.is_returning(&rig.reference));
    assert_eq!(billing_cut(&rig.local, &rig.reference), json!({"seq":49}));
    assert_eq!(rig.call("import").await.unwrap(), imported);
    assert_eq!(rig.call("activate").await.unwrap(), json!({}));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 1);
}

fn billing_cut(local: &crate::runner::stand_in::Fixture, reference: &str) -> Value {
    let metadata: String = local
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT metadata FROM runner_move_receive WHERE session_ref=?1",
                [reference],
                |row| row.get(0),
            )
        })
        .unwrap();
    serde_json::from_str::<Value>(&metadata).unwrap()["billing_cut"].clone()
}

#[tokio::test]
async fn a_restore_on_a_computer_without_a_closed_copy_imports_the_cut() {
    const ARCHIVE_CUT: &str = "00000000000000000000000000000041";
    let rig = Fixture::new(VERSION, false).await;
    let restore = |op| {
        rig.local
            .runner
            .agent_data(rig.request_from(op, Some(ARCHIVE_CUT)))
    };
    let imported = restore("import").await.unwrap();
    assert_eq!(imported["items"][0]["endOffset"], rig.end);
    assert!(
        rig.stage_exists(),
        "a fresh restore stages the downloaded cut"
    );
    // The steps stay keyed by the restore's own cutId; naming another archive cut, or
    // none, is a different request.
    for other in [Some("00000000000000000000000000000040"), None] {
        let request = rig.request_from("import", other);
        let refused = rig.local.runner.agent_data(request).await.unwrap_err();
        assert_eq!(refused.code, RefusalCode::IdReused, "{other:?}");
    }
    assert_eq!(restore("import").await.unwrap(), imported);
    assert_eq!(restore("activate").await.unwrap(), json!({}));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 1);
    assert_eq!(rig.writes(), (true, false));
    let persisted = rig
        .local
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [&rig.reference],
                |r| r.get::<_, Vec<u8>>(0),
            )
        })
        .unwrap();
    assert_eq!(
        persisted, rig.snapshot,
        "the old reader sees the original BLOB bytes"
    );
    assert_eq!(
        rig.call("status").await.unwrap(),
        json!({"step":"activated"})
    );
}

#[tokio::test]
async fn a_restore_aborted_after_import_drops_its_staging() {
    const ARCHIVE_CUT: &str = "00000000000000000000000000000041";
    let rig = Fixture::new(VERSION, false).await;
    let restore = |op| {
        rig.local
            .runner
            .agent_data(rig.request_from(op, Some(ARCHIVE_CUT)))
    };
    restore("import").await.unwrap();
    assert_eq!(restore("abort").await.unwrap(), json!({}));
    assert_eq!(
        rig.call("abort").await.unwrap_err().code,
        RefusalCode::IdReused
    );
    assert!(!rig.stage_exists());
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(rig.call("status").await.unwrap(), json!({"step":"aborted"}));
}

#[tokio::test]
async fn version_refusal_does_not_leave_staging() {
    let rig = Fixture::new("2.4.2", true).await;
    // Through the daemon's handler, so a recording run keeps the request and its refusal.
    let refused = crate::wire::move_samples::Samples::new("opencode2-session", true)
        .call_with_request(
            &rig.local.runner,
            rig.request("import"),
            "import-incompatible-format",
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, RefusalCode::IncompatibleVersion);
    assert_eq!(
        refused.detail.unwrap(),
        json!({"found":"opencode2/2.4.2/1","required":"opencode2/2.4.3/1"})
    );
    assert_eq!(rig.call("status").await.unwrap(), json!({"step":"none"}));
    assert!(!rig.stage_exists());
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wrong_engram_digest_refuses_before_importing() {
    let rig = Fixture::new(VERSION, false).await;
    rig.door.misreport_cut_digest(CUT, &rig.reference);
    assert_eq!(
        rig.call("import").await.unwrap_err().code,
        RefusalCode::DigestMismatch
    );
    assert_eq!(rig.call("status").await.unwrap(), json!({"step":"none"}));
    assert!(!rig.stage_exists());
    assert_eq!(rig.writes(), (false, false));
}

#[tokio::test]
async fn activated_trimmed_cut_keeps_hash_and_remapped_record_cursor_after_restart() {
    use crate::agent_streams::{
        cursor::{Cursors, Position},
        hash, ContainerNaming,
    };
    let mut rig = Fixture::new(VERSION, true).await;
    let transport = Door::new(rig.door.clone());
    let expected = transport
        .digest(&rig.reference, Some(rig.end))
        .await
        .unwrap();
    rig.call("import").await.unwrap();
    let cursor = |rig: &Fixture| {
        Cursors::for_naming(rig.local.store.clone(), ContainerNaming::SessionRef).unwrap()
    };
    assert!(cursor(&rig).load(&rig.reference).unwrap().is_none());
    rig.call("activate").await.unwrap();
    assert!(!rig.stage_exists());
    rig.local.restart();
    let db = cursor(&rig);
    let saved = db
        .load(&rig.reference)
        .unwrap()
        .expect("activated cut cursor");
    assert_eq!(saved.container, rig.reference);
    assert_eq!((saved.end, saved.first_fill_end), (rig.end, Some(rig.end)));
    assert_eq!(hash::load(&saved.hash).unwrap().hex(), expected.digest);
    let Position::Records {
        seq,
        time_updated,
        count,
        ..
    } = saved.position
    else {
        panic!("expected a record cursor")
    };
    assert_eq!((seq, time_updated, count), (49, 1049, 2));
    assert_eq!(
        db.ids(&rig.reference).unwrap(),
        ["m1".into(), "m2".into()].into()
    );
    assert_eq!(
        rig.door.calls("session.admit"),
        3,
        "receiver admitted before its next turn"
    );
}

#[tokio::test]
async fn repeat_import_and_activate_after_restart_do_not_use_the_door_or_post_twice() {
    let mut rig = Fixture::new(VERSION, true).await;
    let imported = rig.call("import").await.unwrap();
    assert_eq!(imported["items"][0]["endOffset"], rig.end);
    let read = rig.door.calls("session.read");
    assert!(read >= 2, "must have discovered the trimmed floor");
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 0);
    rig.local.restart();
    rig.configure();
    assert_eq!(rig.call("import").await.unwrap(), imported);
    assert_eq!(rig.door.calls("session.read"), read);
    let activated = rig.call("activate").await.unwrap();
    assert_eq!(activated, json!({}));
    assert_eq!(rig.writes(), (true, false));
    assert!(!rig.stage_exists());
    rig.local.restart();
    rig.configure();
    assert_eq!(rig.call("activate").await.unwrap(), activated);
    assert_eq!(rig.call("import").await.unwrap(), imported);
    assert_eq!(
        rig.call("status").await.unwrap(),
        json!({"step":"activated"})
    );
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 1);
    assert_eq!(rig.door.calls("session.read"), read);
}

#[tokio::test]
async fn abort_before_native_intent_drops_only_the_private_staging() {
    let rig = Fixture::new(VERSION, false).await;
    rig.call("import").await.unwrap();
    assert!(rig.stage_exists());
    assert_eq!(rig.call("abort").await.unwrap(), json!({}));
    assert_eq!(rig.call("abort").await.unwrap(), json!({}));
    assert_eq!(
        rig.call("activate").await.unwrap_err().code,
        RefusalCode::InvalidState
    );
    assert!(!rig.stage_exists());
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn crash_after_native_write_rolls_forward_to_one_clean_pending_import() {
    let mut rig = Fixture::new(VERSION, false).await;
    rig.call("import").await.unwrap();
    rig.server.stop_after_write.store(true, Ordering::SeqCst);
    {
        let activate = rig.call("activate");
        tokio::pin!(activate);
        tokio::select! {
            result = &mut activate => panic!("activation answered before the crash: {result:?}"),
            _ = tokio::time::timeout(std::time::Duration::from_secs(5), rig.server.written.notified()) => {
                assert_eq!(rig.server.imports.load(Ordering::SeqCst), 1);
            }
        }
    }
    rig.local.restart();
    rig.configure();
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(
        rig.call("status").await.unwrap(),
        json!({"step":"imported"})
    );
    assert_eq!(
        rig.call("abort").await.unwrap_err().code,
        RefusalCode::Unavailable
    );
    assert!(rig.stage_exists());
    assert_eq!(rig.call("activate").await.unwrap(), json!({}));
    assert_eq!(rig.writes(), (true, false));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn changed_or_missing_staging_refuses_activate_but_not_abort() {
    for missing in [false, true] {
        let rig = Fixture::new(VERSION, false).await;
        rig.call("import").await.unwrap();
        let staged = rig
            .local
            ._dir
            .path()
            .join("agent-move-staging")
            .join(CUT)
            .join(&rig.reference);
        if missing {
            fs::remove_file(staged).unwrap();
        } else {
            fs::write(staged, b"corrupt").unwrap();
        }
        let refused = rig.call("activate").await.unwrap_err();
        if !missing {
            assert_eq!(refused.code, RefusalCode::DigestMismatch);
        }
        assert_eq!(
            rig.call("status").await.unwrap(),
            json!({"step":"imported"})
        );
        assert_eq!(rig.call("abort").await.unwrap(), json!({}));
        assert_eq!(rig.call("status").await.unwrap(), json!({"step":"aborted"}));
        assert!(!rig.stage_exists());
        assert_eq!(rig.writes(), (false, false));
        assert_eq!(rig.server.imports.load(Ordering::SeqCst), 0);

        // Nothing of the aborted cut stands in the way of the chat's next move.
        const NEXT: &str = "00000000000000000000000000000043";
        rig.door.seal_for_move(NEXT, &rig.reference, rig.end);
        let next = Request::decode(
            "agent_data.import",
            &json!({"cutId":NEXT,"refs":[{"ref_kind":"opencode2-session","ref":rig.reference}]}),
        )
        .unwrap();
        rig.local.runner.agent_data(next).await.unwrap();
    }
}

#[tokio::test]
async fn a_native_copy_without_this_cuts_intent_is_not_taken_over() {
    let rig = Fixture::new(VERSION, false).await;
    rig.call("import").await.unwrap();
    *rig.server.info.lock().unwrap() = Some(json!({"id":NATIVE}));
    let error = rig.call("activate").await.unwrap_err();
    assert_eq!(error.code, RefusalCode::LocalAdvanced);
    assert!(error.message.contains("cannot be proved to be at the cut"));
    assert_eq!(rig.writes(), (false, false));
    assert_eq!(rig.server.imports.load(Ordering::SeqCst), 0);
    rig.call("abort").await.unwrap();
    assert_eq!(
        rig.server.info.lock().unwrap().as_ref().unwrap()["id"],
        NATIVE
    );
}
