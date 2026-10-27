use super::*;
use crate::{
    engram_door::{tests::FakeDoor, EngramDoor},
    opencode_rows::{self, Cell, Record},
};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use rusqlite::Connection;
use serde_json::json;
use std::{fs, io::Write, path::Path};
use thalamus_harness::{
    agent_data::{HostReader, HostView},
    ledger::HoldLimit,
};

#[path = "adoption_tests.rs"]
mod adoption_tests;
#[path = "audit_regressions.rs"]
mod audit_regressions;
#[path = "checkpoint_tests.rs"]
mod checkpoint_tests;
#[path = "cloud_tests.rs"]
mod cloud_tests;
#[path = "door_failure_tests.rs"]
mod door_failure_tests;
#[path = "identity_tests.rs"]
mod identity_tests;
#[path = "recovery_tests.rs"]
mod recovery_tests;
#[path = "resource_tests.rs"]
mod resource_tests;
#[path = "scan_cache_tests.rs"]
mod scan_cache_tests;
#[path = "stream_ref_tests.rs"]
mod stream_ref_tests;

struct Heads(Vec<Head>);
impl HeadSource for Heads {
    fn heads(&self) -> Result<Vec<Head>> {
        Ok(self.0.clone())
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    backup: Backup,
    ledger: Ledger,
    rows: crate::opencode_rows::Config,
    head: Head,
    fake: Arc<FakeDoor>,
}
impl Fixture {
    fn new(harness: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        fs::create_dir(&project).unwrap();
        let stock = dir.path().join("stock.db");
        let conn = Connection::open(&stock).unwrap();
        conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
        conn.execute_batch(include_str!("../opencode_rows/tests/schema.sql"))
            .unwrap();
        for (id, parent) in [
            ("head", None),
            ("child", Some("head")),
            ("worker", None),
            ("worker-child", Some("worker")),
        ] {
            conn.execute("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES (?1,'proj',?2,'slug',?3,'title','1.18.35',1,1)", params![id,parent,project.to_str().unwrap()]).unwrap();
            conn.execute(
                "INSERT INTO message VALUES (?1,?2,1,1,?3)",
                params![
                    format!("msg-{id}"),
                    id,
                    r#"{"role":"assistant","time":{"completed":1}}"#
                ],
            )
            .unwrap();
        }
        drop(conn);
        let database = dir.path().join("copy.db");
        fs::copy(stock, &database).unwrap();
        // Keep valid WAL companions on this private copy without retaining an
        // idle connection that would interfere with exclusive activation tests.
        let copied = Connection::open(&database).unwrap();
        copied
            .set_db_config(
                rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                true,
            )
            .unwrap();
        copied
            .execute_batch("PRAGMA journal_mode=WAL; PRAGMA user_version=1;")
            .unwrap();
        drop(copied);
        let rows = crate::opencode_rows::Config {
            database,
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 100,
        };
        let store = Arc::new(
            crate::removals::open(&StorageDescriptor {
                module_id: "thalamus-harness".into(),
                storage_namespace: "thalamus-harness".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.path().join("module.db").to_str().unwrap().into(),
                },
            })
            .unwrap(),
        );
        let ledger = Ledger::open(store.clone(), HoldLimit(60_000)).unwrap();
        let participant = Participant::open(store.clone(), Some(rows.clone()))
            .unwrap()
            .map(Arc::new);
        let config = Config {
            enabled: true,
            pi_sessions: Some(dir.path().join("pi")),
        };
        let mut backup = Backup::open(store, config, participant).unwrap();
        backup.set_space(Arc::new(resource_tests::Space::new(u64::MAX)));
        let head = Head {
            name: "operator".into(),
            harness: harness.into(),
            native_id: "head".into(),
            project_root: project.to_str().unwrap().into(),
        };
        backup.set_source(Arc::new(Heads(vec![head.clone()])));
        Self {
            dir,
            backup,
            ledger,
            rows,
            head,
            fake: Arc::new(FakeDoor::default()),
        }
    }
    fn reopen(&self) -> Backup {
        let mut backup = Backup::open(
            self.backup.store.clone(),
            self.backup.config.clone(),
            self.backup.opencode.clone(),
        )
        .unwrap();
        backup.set_space(self.backup.space.clone());
        backup
    }
    fn door(&self) -> EngramDoor<crate::engram_door::tests::FakeClient> {
        EngramDoor::new(self.fake.client())
    }
    fn tick(&mut self, now: u64) {
        let door = self.door();
        self.backup.tick(&door, now).unwrap();
    }
    fn state(&self) -> State {
        self.backup.state(&self.head.reference()).unwrap().unwrap()
    }
    fn database(&self) -> Connection {
        let conn = Connection::open(&self.rows.database).unwrap();
        conn.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        conn
    }
    fn pi_file(&self) -> PathBuf {
        let folder = pi::project_directory(
            self.backup.config.pi_sessions.as_deref().unwrap(),
            &self.head.project_root,
        );
        fs::create_dir_all(&folder).unwrap();
        let path = folder.join("timestamp_head.jsonl");
        if !path.exists() {
            fs::write(&path, format!("{}\n",json!({"type":"session","version":3,"id":"head","timestamp":"2026-10-20T00:00:00Z","cwd":self.head.project_root}))).unwrap();
        }
        path
    }
    fn stream_bytes(&self, segment: &Segment) -> Vec<u8> {
        let base = self.backup.digests.base(&segment.path).unwrap();
        let remote = self.fake.stream(&self.head.reference(), STREAM);
        assert!(remote.len() as u64 >= base, "door lacks the trimmed prefix");
        let mut bytes = remote[..base as usize].to_vec();
        let mut offset = base;
        let mut buffer = vec![0; 1_048_576];
        while offset < segment.length {
            let n = self
                .backup
                .digests
                .read_at(&segment.path, segment.length, offset, &mut buffer)
                .unwrap();
            assert!(n > 0);
            bytes.extend_from_slice(&buffer[..n]);
            offset += n as u64;
        }
        assert_eq!(
            thalamus_harness::agent_data::digest(&bytes),
            segment.sha256,
            "door prefix differs from the declared whole-stream digest"
        );
        bytes
    }
    fn full_stream(&self, segment: &Segment) -> Segment {
        let path = self
            .dir
            .path()
            .join(format!("test-{}.stream", uuid::Uuid::new_v4()));
        fs::write(&path, self.stream_bytes(segment)).unwrap();
        Segment {
            path,
            length: segment.length,
            sha256: segment.sha256.clone(),
        }
    }
    fn folded_keys(&self) -> Vec<String> {
        let p = self.backup.opencode.as_ref().unwrap();
        let (fold, _) = crate::agent_data::container::fold(
            &p.engine,
            &self.full_stream(&self.state().stream),
            &self.head.reference(),
        )
        .unwrap();
        let mut keys = Vec::new();
        fold.visit(|r| {
            if let Record::Row { key, .. } = r {
                keys.push(key);
            }
            Ok(())
        })
        .unwrap();
        keys
    }
}

#[test]
fn cursor_closure_excludes_non_heads_and_tracks_tombstones() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let keys = f.folded_keys();
    assert!(keys.contains(&"head".into()));
    assert!(keys.contains(&"child".into()));
    assert!(!keys.iter().any(|k| k.contains("worker")));
    assert!(f
        .backup
        .state(&opencode_rows::reference_for(&opencode_rows::Root {
            id: "worker".into(),
            directory: f.head.project_root.clone()
        }))
        .unwrap()
        .is_none());
    let first = f.state();
    f.tick(60);
    assert_eq!(f.state().stream.length, first.stream.length);
    f.database()
        .execute("DELETE FROM message WHERE id='msg-child'", [])
        .unwrap();
    f.database()
        .execute(
            "UPDATE message SET data='changed',time_updated=2 WHERE id='msg-head'",
            [],
        )
        .unwrap();
    f.tick(120);
    assert!(!f.folded_keys().contains(&"msg-child".into()));
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut changed = false;
    fold.visit(|r| {
        if let Record::Row { key, row, .. } = r {
            if key == "msg-head" {
                changed = row["data"] == Cell::Text("changed".into());
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(changed);
    assert!(f.state().stream.length > first.stream.length);
}

#[test]
fn read_only_change_connection_rejects_writes() {
    let f = Fixture::new("opencode");
    let conn = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .change_connection()
        .unwrap();
    assert!(conn.is_readonly(rusqlite::DatabaseName::Main).unwrap());
    assert_eq!(
        conn.query_row("PRAGMA query_only", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(conn
        .execute("UPDATE session SET title='must not write'", [])
        .is_err());
}

#[test]
fn spool_holds_near_cap_and_flushes_on_backstop() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    assert!(f.fake.stream(&f.head.reference(), STREAM).is_empty());
    f.tick(899);
    assert!(f.fake.stream(&f.head.reference(), STREAM).is_empty());
    f.tick(959);
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len() as u64,
        f.state().stream.length
    );
    let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(&vec![b'x'; 1_048_576]).unwrap();
    f.tick(1019);
    assert_eq!(f.state().uploaded, f.state().stream.length);
    assert!(f
        .fake
        .calls()
        .iter()
        .filter(|(m, _)| m == "session.admit")
        .all(|(_, p)| p["bytes"].as_str().unwrap().len() <= 2 * 1_048_576));
}

#[test]
fn pi_appends_exact_bytes_and_ledger_and_refuses_bad_envelopes() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    let extra = b"{\"message\":\"exact  spaces\"}\npartial\0\xff";
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(extra)
        .unwrap();
    f.tick(60);
    let state = f
        .backup
        .append_pi(&f.head, Some(f.state()), b"ledger snapshot".to_vec(), 61)
        .unwrap();
    let mut native = Vec::new();
    assert_eq!(
        pi::unwrap(&f.full_stream(&state.stream), &mut native).unwrap(),
        b"ledger snapshot"
    );
    assert_eq!(native, fs::read(path).unwrap());
    let mut broken = f.full_stream(&state.stream);
    broken.length -= 1;
    assert_eq!(
        pi::unwrap(&broken, &mut Vec::new())
            .unwrap_err()
            .to_string(),
        "pi_envelope_malformed"
    );
    let unknown = f.dir.path().join("unknown");
    fs::write(&unknown, b"PIMOVE\0\x02").unwrap();
    broken.path = unknown;
    broken.length = 8;
    assert_eq!(
        pi::unwrap(&broken, &mut Vec::new())
            .unwrap_err()
            .to_string(),
        "pi_envelope_unknown_version"
    );
}

#[test]
fn pi_project_local_ambiguity_and_missing_never_truncate_spool() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    let first = f.state();
    fs::copy(&path, path.with_file_name("duplicate.jsonl")).unwrap();
    f.tick(60);
    assert_eq!(f.state().stream, first.stream);
    fs::remove_file(path).unwrap();
    fs::remove_file(
        pi::project_directory(
            f.backup.config.pi_sessions.as_deref().unwrap(),
            &f.head.project_root,
        )
        .join("duplicate.jsonl"),
    )
    .unwrap();
    f.tick(120);
    assert_eq!(f.state().stream, first.stream);
}

struct Idle;
impl HostReader for Idle {
    fn read(&self, _: &SessionRecord, _: Option<&Path>) -> HostView {
        HostView {
            busy: cortexkit_role_agent_data::busy::BusyState::Idle,
            messages: Some(vec![]),
        }
    }
}
fn request(op: &str, head: &Head) -> Request {
    Request::decode(op,&json!({"cutId":"0123456789abcdef0123456789abcdef","refs":[{"ref_kind":format!("{}-session",head.harness),"ref":head.reference()}]})).unwrap()
}
#[test]
fn pi_move_uses_backup_stream_without_ledger_only_upload() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    let before = f.state().stream.length;
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"latest bytes")
        .unwrap();
    let door = f.door();
    let prepare = request("agent_data.prepare", &f.head);
    let reply = f
        .backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap();
    assert_eq!(reply["items"][0]["format"], pi::FORMAT);
    let frozen = f.state();
    assert!(frozen.stream.length > before);
    let export = request("agent_data.export", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &export, &door, |l, d| {
            l.agent_data(&export, &Idle, d)
        })
        .unwrap();
    let bytes = f.fake.stream(&f.head.reference(), STREAM);
    assert_eq!(bytes, f.stream_bytes(&frozen.stream));
    let mut native = Vec::new();
    let ledger = pi::unwrap(&f.full_stream(&frozen.stream), &mut native).unwrap();
    assert_eq!(native, fs::read(path).unwrap());
    assert!(!ledger.is_empty());
    assert!(f
        .fake
        .calls()
        .iter()
        .filter(|(m, _)| m == "session.admit")
        .all(|(_, p)| p["sessionRef"] == f.head.reference()));
    f.fake.publish("0123456789abcdef0123456789abcdef");
    let incoming = PiDoor {
        backup: &f.backup,
        door: &door,
        native: vec![f.head.role_ref()],
        heads: vec![f.head.role_ref()],
    }
    .read(export.cut_id().unwrap(), export.refs().unwrap())
    .unwrap();
    assert_eq!(incoming[0].bytes, ledger);
    let mut receiver = Fixture::new("pi");
    let import = request("agent_data.import", &f.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &Idle, d)
        })
        .unwrap();
}

#[derive(Default)]
struct QueriesFake {
    pages: Mutex<Vec<Value>>,
    enumeration: Mutex<Value>,
    calls: Mutex<Vec<Value>>,
}
impl source::Queries for QueriesFake {
    fn list(&self, params: Value) -> Result<Value> {
        self.calls.lock().unwrap().push(params);
        Ok(self.pages.lock().unwrap().remove(0))
    }
    fn enumerate(&self) -> Result<Value> {
        Ok(self.enumeration.lock().unwrap().clone())
    }
}
fn agent(id: &str, role: &str, state: &str) -> Value {
    json!({"agent_id":id,"name":id,"name_version":1,"tag":null,"labels":{},"role":role,"project_id":"proj","sleep":null,"wake_policy_version":0,"residence":{"machine_id":"11111111111111111111111111111111","harness":"opencode","address_json":{"session":"head","directory":"/never/trust/address"},"residence_epoch":1,"residence_state":state},"reachability":{"state":"unknown"},"created_at":1})
}
fn enumeration(roots: &[PathBuf]) -> Value {
    json!({"workspaces":[{"workspaceId":"workspace","name":"workspace"}],"projects":[{"projectId":"proj","name":"project","workspaceId":"workspace","roots":roots,"rootRecords":roots.iter().map(|root|json!({"root":root,"identity":"bound","approval":{"state":"pending","journalSeq":7},"rootKey":"key"})).collect::<Vec<_>>()}],"generation":1,"incarnation":"registry-incarnation"})
}
#[test]
fn core_paging_excludes_gone_workers_and_non_live_residences() {
    let f = Fixture::new("opencode");
    let q = Arc::new(QueriesFake::default());
    *q.enumeration.lock().unwrap() = enumeration(&[PathBuf::from(&f.head.project_root)]);
    let mut absent = agent("no-residence", "head", "live");
    absent.as_object_mut().unwrap().remove("residence");
    *q.pages.lock().unwrap() = vec![
        json!({"agents":[agent("head","head","live"),agent("worker","worker","live"),agent("moving","head","migrating")],"gone":[{"agent_id":"gone","gone":{"reason":"retired"}}],"next_cursor":"page-two"}),
        json!({"agents":[agent("pending","head","forced_flip_pending"),absent]}),
    ];
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    let source = source::CoreHeads::new(
        q.clone(),
        roots,
        Some(subc_protocol::MachineId::parse("11111111111111111111111111111111").unwrap()),
    );
    let listing = source.listing().unwrap();
    assert!(listing.local_identities.contains("no-residence"));
    assert!(listing.local_identities.contains("moving"));
    assert!(!listing.local_identities.contains("worker"));
    assert_eq!(
        listing
            .identities
            .get(&f.head.reference())
            .map(String::as_str),
        Some("head")
    );
    let heads = listing.heads;
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].native_id, "head");
    assert_eq!(heads[0].project_root, f.head.project_root);
    assert_eq!(
        *q.calls.lock().unwrap(),
        vec![
            json!({"role":"head"}),
            json!({"role":"head","cursor":"page-two"})
        ]
    );
}
#[test]
fn bound_root_evidence_selects_one_of_three_and_refuses_no_match() {
    use source::RootResolver;
    let f = Fixture::new("opencode");
    let other = f.dir.path().join("other");
    let third = f.dir.path().join("third");
    fs::create_dir(&other).unwrap();
    fs::create_dir(&third).unwrap();
    let q = Arc::new(QueriesFake::default());
    *q.enumeration.lock().unwrap() = enumeration(&[
        other.clone(),
        PathBuf::from(&f.head.project_root),
        third.clone(),
    ]);
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    roots.refresh().unwrap();
    assert_eq!(
        roots.root("proj", "opencode", "head").unwrap(),
        f.head.project_root
    );
    // With an unchanged registry generation, refresh retains the cached root list.
    *q.enumeration.lock().unwrap() = enumeration(&[other.clone(), third.clone()]);
    roots.refresh().unwrap();
    assert_eq!(
        roots.root("proj", "opencode", "head").unwrap(),
        f.head.project_root
    );
    q.enumeration.lock().unwrap()["generation"] = 2.into();
    roots.refresh().unwrap();
    assert_eq!(
        roots
            .root("proj", "opencode", "head")
            .unwrap_err()
            .to_string(),
        "head_project_no_session_root"
    );
    let mut registry = enumeration(&[PathBuf::from(&f.head.project_root), f.dir.path().to_owned()]);
    registry["generation"] = 3.into();
    *q.enumeration.lock().unwrap() = registry;
    roots.refresh().unwrap();
    assert_eq!(
        roots
            .root("proj", "opencode", "head")
            .unwrap_err()
            .to_string(),
        "head_project_multiple_session_roots"
    );
}
#[test]
fn missing_source_and_missing_head_fail_closed() {
    let mut f = Fixture::new("opencode");
    f.backup.set_source(Arc::new(UnavailableHeadSource));
    let door = f.door();
    assert_eq!(
        f.backup.tick(&door, 0).unwrap_err().to_string(),
        "head_source_unavailable"
    );
    f.head.native_id = "absent".into();
    f.backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    f.tick(60);
    f.tick(120);
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    assert!(f.fake.calls().is_empty());
    assert_eq!(f.backup.runtime.lock().unwrap().notices.len(), 1);
}

#[test]
fn restart_keeps_cursor_and_retries_lost_admission_without_duplicate_prefix() {
    let f = Fixture::new("pi");
    let path = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(&vec![b'x'; 1_048_576])
        .unwrap();
    f.fake.lose_next_admit_reply();
    let door = f.door();
    assert!(f.backup.tick(&door, 0).is_err());
    let prior = f.fake.stream(&f.head.reference(), STREAM);
    assert!(!prior.is_empty());
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    backup.tick(&door, 60).unwrap();
    let state = backup.state(&f.head.reference()).unwrap().unwrap();
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&state.stream)
    );
    assert_eq!(
        f.fake
            .calls()
            .iter()
            .filter(|(m, p)| m == "session.admit" && p["fromOffset"] == 0)
            .count(),
        1
    );
}

async fn idle_server() -> (String, tokio::task::JoinHandle<()>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 4096];
            let _ = socket.read(&mut bytes).await;
            socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").await.unwrap();
        }
    });
    (url, server)
}

#[tokio::test]
async fn opencode_move_appends_only_to_continuous_row_stream() {
    let (url, server) = idle_server().await;
    tokio::task::spawn_blocking(move || {
        let mut f = Fixture::new("opencode");
        f.rows.server_url = url;
        f.backup.opencode = Participant::open(f.backup.store.clone(), Some(f.rows.clone()))
            .unwrap()
            .map(Arc::new);
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .continuous
            .store(true, std::sync::atomic::Ordering::Relaxed);
        f.tick(0);
        f.tick(900);
        let prefix = f.fake.stream(&f.head.reference(), STREAM);
        assert!(!prefix.is_empty());
        f.database()
            .execute(
                "UPDATE message SET data=?1,time_updated=2 WHERE id='msg-head'",
                [r#"{"role":"assistant","time":{"completed":2},"text":"latest"}"#],
            )
            .unwrap();
        let p = f.backup.opencode.as_ref().unwrap().clone();
        let door = f.door();
        let prepare = request("agent_data.prepare", &f.head);
        f.backup
            .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
                p.dispatch(l, &prepare, d)
            })
            .unwrap();
        let export = request("agent_data.export", &f.head);
        f.backup
            .dispatch(&mut f.ledger, &export, &door, |l, d| {
                p.dispatch(l, &export, d)
            })
            .unwrap();
        let bytes = f.fake.stream(&f.head.reference(), STREAM);
        assert!(bytes.starts_with(&prefix));
        assert_eq!(bytes, f.stream_bytes(&f.state().stream));
        assert!(f
            .fake
            .calls()
            .iter()
            .filter(|(m, _)| m == "session.admit")
            .all(|(_, v)| v["sessionRef"] == f.head.reference()));
        let (fold, ledger) = crate::agent_data::container::fold(
            &p.engine,
            &f.full_stream(&f.state().stream),
            &f.head.reference(),
        )
        .unwrap();
        assert!(!ledger.is_empty());
        let mut latest = false;
        fold.visit(|r| {
            if let Record::Row { key, row, .. } = r {
                if key == "msg-head" {
                    latest = row["data"]
                        == Cell::Text(
                            r#"{"role":"assistant","time":{"completed":2},"text":"latest"}"#.into(),
                        );
                }
            }
            Ok(())
        })
        .unwrap();
        assert!(latest);
    })
    .await
    .unwrap();
    server.abort();
    let _ = server.await;
}

#[test]
fn moves_reuse_only_live_heads_and_refuse_flips_with_allowed_codes() {
    let mut f = Fixture::new("opencode");
    let q = Arc::new(QueriesFake::default());
    *q.enumeration.lock().unwrap() = enumeration(&[PathBuf::from(&f.head.project_root)]);
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    f.backup.set_source(Arc::new(source::CoreHeads::new(
        q.clone(),
        roots,
        Some(subc_protocol::MachineId::parse("11111111111111111111111111111111").unwrap()),
    )));
    q.pages
        .lock()
        .unwrap()
        .push(json!({"agents":[agent("head","head","migrating")]}));
    f.tick(0);
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    let door = f.door();
    for (op, code) in [
        ("agent_data.prepare", RefusalCode::Busy),
        ("agent_data.export", RefusalCode::InvalidState),
    ] {
        if op == "agent_data.export" {
            // Prepare the export's cut before testing the native-stream check.
            f.ledger
                .register_agent_session(
                    &SessionId(f.head.reference()),
                    &SessionRecord {
                        harness: HarnessIdentity::Opencode,
                        native_id: NativeSessionId(f.head.native_id.clone()),
                        project_root: f.head.project_root.clone(),
                        lane: "opencode".into(),
                    },
                    None,
                )
                .unwrap();
            let prepare = request("agent_data.prepare", &f.head);
            f.ledger.agent_data(&prepare, &Idle, &door).unwrap();
        }
        let request = request(op, &f.head);
        for state in ["migrating", "forced_flip_pending"] {
            q.pages
                .lock()
                .unwrap()
                .push(json!({"agents":[agent("head","head",state)]}));
            let error = f
                .backup
                .dispatch(&mut f.ledger, &request, &door, |_, _| {
                    Err(unavailable("participant reached"))
                })
                .unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(error.message, "head flip in progress");
            assert_allowed(&request, &error);
        }
        q.pages
            .lock()
            .unwrap()
            .push(json!({"agents":[agent("head","head","live")]}));
        let error = f
            .backup
            .dispatch(&mut f.ledger, &request, &door, |_, _| {
                Err(unavailable("participant reached"))
            })
            .unwrap_err();
        assert_eq!(error.message, "participant reached");
        assert_allowed(&request, &error);
        let mut wrong = agent("head", "head", "live");
        wrong["residence"]["address_json"]["session"] = "another-session".into();
        let mut missing = agent("head", "head", "live");
        missing.as_object_mut().unwrap().remove("residence");
        for entry in [
            Some(agent("head", "worker", "live")),
            Some(wrong),
            Some(missing),
            None,
        ] {
            q.pages
                .lock()
                .unwrap()
                .push(json!({"agents":entry.into_iter().collect::<Vec<_>>()}));
            let error = f
                .backup
                .dispatch(&mut f.ledger, &request, &door, |_, _| {
                    Err(unavailable("legacy participant reached"))
                })
                .unwrap_err();
            assert_eq!(error.message, "legacy participant reached");
            assert_allowed(&request, &error);
        }
    }
    f.backup.set_source(Arc::new(UnavailableHeadSource));
    for op in ["agent_data.prepare", "agent_data.export"] {
        let request = request(op, &f.head);
        let error = f
            .backup
            .dispatch(&mut f.ledger, &request, &door, |_, _| {
                panic!("unavailable source reached participant")
            })
            .unwrap_err();
        assert_eq!(error.message, "head_source_unavailable");
        assert_allowed(&request, &error);
    }
}

fn assert_allowed(request: &Request, error: &ErrorBody) {
    let decoded: ErrorBody = serde_json::from_value(serde_json::to_value(error).unwrap()).unwrap();
    assert!(cortexkit_role_agent_data::errors::may_refuse(
        request.op(),
        &decoded.code
    ));
}

#[test]
fn non_head_pi_session_keeps_legacy_move_and_import() {
    let mut f = Fixture::new("pi");
    f.backup.set_source(Arc::new(Heads(vec![])));
    f.ledger
        .register_agent_session(
            &SessionId(f.head.reference()),
            &SessionRecord {
                harness: HarnessIdentity::Pi,
                native_id: NativeSessionId(f.head.native_id.clone()),
                project_root: f.head.project_root.clone(),
                lane: "pi".into(),
            },
            None,
        )
        .unwrap();
    let door = f.door();
    let prepare = request("agent_data.prepare", &f.head);
    let reply = f
        .backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap();
    assert_eq!(
        reply["items"][0]["format"],
        thalamus_harness::agent_data::FORMAT
    );
    let export = request("agent_data.export", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &export, &door, |l, d| {
            l.agent_data(&export, &Idle, d)
        })
        .unwrap();
    let bytes = f.fake.stream(&f.head.reference(), STREAM);
    assert!(!bytes.is_empty());
    assert!(!bytes.starts_with(b"PIMOVE"));
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
    f.fake.publish("0123456789abcdef0123456789abcdef");
    let mut receiver = Fixture::new("pi");
    let import = request("agent_data.import", &f.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &Idle, d)
        })
        .unwrap();
}

fn parts(f: &Fixture, count: usize) {
    let mut conn = f.database();
    let tx = conn.transaction().unwrap();
    for i in 0..count {
        tx.execute(
            "INSERT INTO part VALUES (?1,'msg-head','head',1,1,?2)",
            params![
                format!("part-{i:06}"),
                format!("{{\"type\":\"text\",\"text\":\"{}\"}}", "x".repeat(128))
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
}

#[test]
fn unchanged_head_never_reads_finished_part_payloads() {
    use std::sync::atomic::Ordering;
    let mut f = Fixture::new("opencode");
    parts(&f, 1000);
    f.tick(0);
    let engine = f.backup.opencode.as_ref().unwrap();
    let before = engine.engine.reads.part_rows.load(Ordering::Relaxed);
    let length = f.state().stream.length;
    f.database()
        .execute(
            "UPDATE message SET data='worker changed',time_updated=2 WHERE id='msg-worker'",
            [],
        )
        .unwrap();
    f.tick(60);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .part_rows
            .load(Ordering::Relaxed)
            - before,
        0
    );
    assert_eq!(f.state().stream.length, length);
    f.database()
        .execute(
            "UPDATE part SET data='late compacted output',time_updated=2 WHERE id='part-000001'",
            [],
        )
        .unwrap();
    f.tick(120);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .part_rows
            .load(Ordering::Relaxed)
            - before,
        1
    );
    assert!(f.state().stream.length > length);
}

#[test]
fn reused_rowid_is_a_delete_and_insert_and_todos_replace_exactly() {
    let mut f = Fixture::new("opencode");
    parts(&f, 1);
    f.database()
        .execute(
            "INSERT INTO todo VALUES ('head','before','pending','high',0,1,1)",
            [],
        )
        .unwrap();
    f.tick(0);
    let db = f.database();
    let rowid: i64 = db
        .query_row("SELECT rowid FROM part WHERE id='part-000000'", [], |r| {
            r.get(0)
        })
        .unwrap();
    db.execute("DELETE FROM part WHERE id='part-000000'", [])
        .unwrap();
    db.execute("INSERT INTO part(rowid,id,message_id,session_id,time_created,time_updated,data) VALUES (?1,'replacement','msg-head','head',2,2,'new key')",[rowid]).unwrap();
    db.execute("DELETE FROM todo WHERE session_id='head'", [])
        .unwrap();
    db.execute(
        "INSERT INTO todo VALUES ('head','after','done','low',0,2,2)",
        [],
    )
    .unwrap();
    f.tick(60);
    let keys = f.folded_keys();
    assert!(!keys.contains(&"part-000000".to_owned()));
    assert!(keys.contains(&"replacement".to_owned()));
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut todo = false;
    fold.visit(|r| {
        if let Record::Row { table, row, .. } = r {
            if table == "todo" {
                todo = row["content"] == Cell::Text("after".into());
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(todo);
}

#[test]
fn session_accounting_without_timestamp_is_caught_by_slow_payload_check() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.database()
        .execute("UPDATE session SET tokens_input=42 WHERE id='head'", [])
        .unwrap();
    f.tick(60);
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut found = false;
    fold.visit(|r| {
        if let Record::Row { key, row, .. } = r {
            if key == "head" {
                found = row["tokens_input"] == Cell::Integer(42);
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(found);
}

#[test]
fn reconciliation_resumes_its_budget_and_never_tombstones_a_partial_census() {
    let mut f = Fixture::new("opencode");
    parts(&f, 5000);
    f.tick(0);
    let first = f.state().stream.length;
    f.tick(60);
    assert_eq!(f.state().stream.length, first);
    f.database()
        .execute("DELETE FROM part WHERE id='part-000000'", [])
        .unwrap();
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    let door = f.door();
    backup.tick(&door, 120).unwrap();
    backup.tick(&door, 180).unwrap();
    let state = backup.state(&f.head.reference()).unwrap().unwrap();
    let p = backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&state.stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut count = 0;
    fold.visit(|r| {
        if let Record::Row { table, key, .. } = r {
            if table == "part" {
                assert_ne!(key, "part-000000");
                count += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(count, 4999);
}

#[test]
fn spool_append_and_restart_use_persisted_suffix_checkpoints() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&vec![b'x'; 2 * 1024 * 1024])
        .unwrap();
    f.tick(0);
    let before = f.backup.digests.bytes_hashed();
    let first = f.state();
    let delta = b"\nappended bytes";
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(delta)
        .unwrap();
    f.tick(60);
    let second = f.state();
    assert_eq!(
        f.backup.digests.bytes_hashed() - before,
        delta.len() as u64 + second.stream.length - first.stream.length
    );
    assert_eq!(
        second.stream.sha256,
        thalamus_harness::agent_data::digest(&f.stream_bytes(&second.stream))
    );
    f.backup
        .upload(&f.head.reference(), &mut second.clone(), &f.door())
        .unwrap();
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(delta)
        .unwrap();
    backup.tick(&f.door(), 120).unwrap();
    let cold = backup.digests.bytes_hashed();
    let previous = backup.state(&f.head.reference()).unwrap().unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(delta)
        .unwrap();
    // Exercise the storage checkpoint directly. Background polling waits for
    // the prior batch to upload instead of extending an unconfirmed batch.
    backup
        .append_pi(&f.head, Some(previous.clone()), Vec::new(), 180)
        .unwrap();
    let current = backup.state(&f.head.reference()).unwrap().unwrap();
    assert_eq!(
        backup.digests.bytes_hashed() - cold,
        delta.len() as u64 + current.stream.length - previous.stream.length
    );
    assert_eq!(
        current.stream.sha256,
        thalamus_harness::agent_data::digest(&f.stream_bytes(&current.stream))
    );
}

#[test]
fn startup_removes_orphan_scratch_but_preserves_durable_spools() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let p = f.backup.opencode.as_ref().unwrap();
    let abandoned = p.engine.scratch("index");
    let rows = p.engine.scratch("rows");
    fs::write(&abandoned, b"crashed index").unwrap();
    fs::write(&rows, b"partial rows").unwrap();
    let ordinary = f.dir.path().join("not-scratch.txt");
    fs::write(&ordinary, b"keep").unwrap();
    let stream = f.state().stream;
    f.reopen();
    assert!(!abandoned.exists());
    assert!(!rows.exists());
    assert!(ordinary.exists());
    assert_eq!(
        thalamus_harness::agent_data::digest(&f.stream_bytes(&stream)),
        stream.sha256
    );
}

#[test]
fn open_parts_change_without_waiting_for_the_metadata_rotation() {
    use std::sync::atomic::Ordering;
    let mut f = Fixture::new("opencode");
    parts(&f, 5000);
    f.database()
        .execute(
            "UPDATE message SET data=?1 WHERE id='msg-head'",
            [r#"{"role":"assistant","time":{"created":1}}"#],
        )
        .unwrap();
    f.database()
        .execute(
            "UPDATE part SET data=?1 WHERE id='part-000000'",
            [r#"{"type":"text","text":"open","time":{"start":1}}"#],
        )
        .unwrap();
    f.tick(0);
    let before = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .part_rows
        .load(Ordering::Relaxed);
    f.database()
        .execute(
            "UPDATE part SET data=?1,time_updated=2 WHERE id='part-000000'",
            [r#"{"type":"text","text":"streamed","time":{"start":1}}"#],
        )
        .unwrap();
    f.tick(60);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .part_rows
            .load(Ordering::Relaxed)
            - before,
        1
    );
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut changed = false;
    fold.visit(|r| {
        if let Record::Row { key, row, .. } = r {
            if key == "part-000000" {
                changed = row["data"]
                    == Cell::Text(r#"{"type":"text","text":"streamed","time":{"start":1}}"#.into());
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(changed);
    f.database()
        .execute(
            "UPDATE part SET data=?1,time_updated=3 WHERE id='part-000000'",
            [r#"{"type":"text","text":"done","time":{"start":1,"end":3}}"#],
        )
        .unwrap();
    f.tick(120);
    let finished = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .part_rows
        .load(Ordering::Relaxed);
    f.tick(180);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .part_rows
            .load(Ordering::Relaxed),
        finished
    );
}

#[test]
fn old_users_expire_but_active_turns_and_summary_grace_stay_hot() {
    use std::sync::atomic::Ordering;
    let mut f = Fixture::new("opencode");
    let now = crate::now().0;
    let mut db = f.database();
    db.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
    let tx = db.transaction().unwrap();
    for i in 0..200 {
        let session = format!("historical-{i:04}");
        tx.execute("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES (?1,'proj','head','slug',?2,'title','1.18.35',1,1)",params![session,f.head.project_root]).unwrap();
        tx.execute(
            "INSERT INTO message VALUES (?1,?2,1,1,?3)",
            params![format!("user-{i:04}"), session, r#"{"role":"user"}"#],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    f.tick(now / 1000);
    let before = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .point_queries
        .load(Ordering::Relaxed);
    db.execute(
        "UPDATE message SET time_updated=60 WHERE id='msg-worker'",
        [],
    )
    .unwrap();
    f.tick(now / 1000 + 60);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .point_queries
            .load(Ordering::Relaxed)
            - before,
        0
    );
    db.execute(
        "INSERT INTO message VALUES ('active','historical-0000',?1,?1,?2)",
        params![
            now as i64,
            r#"{"role":"assistant","finish":"tool-calls","time":{"created":1}}"#
        ],
    )
    .unwrap();
    f.tick(now / 1000 + 120);
    let active = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .point_queries
        .load(Ordering::Relaxed);
    db.execute(
        "UPDATE message SET time_updated=180 WHERE id='msg-worker'",
        [],
    )
    .unwrap();
    f.tick(now / 1000 + 180);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .point_queries
            .load(Ordering::Relaxed)
            - active,
        2
    );
    let completed = now + 180_000;
    db.execute(
        "UPDATE message SET data=?1,time_updated=?2 WHERE id='active'",
        params![
            format!("{{\"role\":\"assistant\",\"time\":{{\"completed\":{completed}}}}}"),
            completed as i64
        ],
    )
    .unwrap();
    f.tick(now / 1000 + 240);
    let grace = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .point_queries
        .load(Ordering::Relaxed);
    db.execute(
        "UPDATE message SET time_updated=300 WHERE id='msg-worker'",
        [],
    )
    .unwrap();
    f.tick(now / 1000 + 300);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .point_queries
            .load(Ordering::Relaxed)
            - grace,
        1
    );
    let after = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .point_queries
        .load(Ordering::Relaxed);
    db.execute(
        "UPDATE message SET time_updated=600 WHERE id='msg-worker'",
        [],
    )
    .unwrap();
    f.tick(now / 1000 + 600);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .point_queries
            .load(Ordering::Relaxed)
            - after,
        0
    );
}

#[test]
fn todos_are_batched_across_closures_and_never_back_up_workers() {
    let mut f = Fixture::new("opencode");
    let mut db = f.database();
    db.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
    let tx = db.transaction().unwrap();
    for i in 0..200 {
        tx.execute("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES (?1,'proj','head','slug',?2,'title','1.18.35',1,1)",params![format!("empty-{i:04}"),f.head.project_root]).unwrap();
    }
    tx.execute(
        "INSERT INTO todo VALUES ('head','owned','pending','high',0,1,1)",
        [],
    )
    .unwrap();
    tx.execute(
        "INSERT INTO todo VALUES ('worker','never back up','pending','high',0,1,1)",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
    f.tick(0);
    let before = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .queries("todo_global_metadata");
    db.execute(
        "UPDATE message SET time_updated=2 WHERE id='msg-worker'",
        [],
    )
    .unwrap();
    f.tick(60);
    assert_eq!(
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .engine
            .reads
            .queries("todo_global_metadata")
            - before,
        1
    );
    let p = f.backup.opencode.as_ref().unwrap();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut count = 0;
    fold.visit(|r| {
        if let Record::Row { table, row, .. } = r {
            if table == "todo" {
                assert_eq!(row["session_id"], Cell::Text("head".into()));
                count += 1;
            }
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(count, 1);
    let tx = db.transaction().unwrap();
    for i in 1..1100 {
        tx.execute(
            "INSERT INTO todo VALUES ('worker','worker task','pending','high',?1,1,1)",
            [i],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let before = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .queries("todo_indexed_metadata");
    f.tick(120);
    let queries = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .queries("todo_indexed_metadata")
        - before;
    assert!(
        queries <= 2,
        "todo index queries grew with individual sessions: {queries}"
    );
}

#[test]
fn activation_releases_its_own_backup_wal_observer() {
    let mut f = Fixture::new("opencode");
    f.database()
        .execute_batch("PRAGMA journal_mode=WAL;")
        .unwrap();
    f.tick(0);
    let database = f.rows.database.clone();
    let request = request("agent_data.activate", &f.head);
    let door = f.door();
    let error = f
        .backup
        .dispatch(&mut f.ledger, &request, &door, |_, _| {
            let conn = Connection::open(database).unwrap();
            conn.busy_timeout(std::time::Duration::ZERO).unwrap();
            match conn.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;") {
                Ok(()) => Err(unavailable("observer closed")),
                Err(error) => Err(unavailable(format!("exclusive lock failed: {error}"))),
            }
        })
        .unwrap_err();
    assert_eq!(error.message, "observer closed");
}

#[tokio::test]
async fn aborted_partial_move_is_repaired_before_background_append() {
    let (url, server) = idle_server().await;
    tokio::task::spawn_blocking(move || {
        let mut f = Fixture::new("opencode");
        f.rows.server_url = url;
        f.backup.opencode = Participant::open(f.backup.store.clone(),Some(f.rows.clone())).unwrap().map(Arc::new);
        f.backup.opencode.as_ref().unwrap().continuous.store(true,std::sync::atomic::Ordering::Relaxed);
        f.tick(0);
        f.tick(900);
        let original = f.fake.stream(&f.head.reference(),STREAM);
        f.database().execute("INSERT INTO part VALUES ('recovery-part','msg-head','head',2,2,?1)",[format!("{{\"type\":\"text\",\"text\":\"{}\"}}","x".repeat(2_300_000))]).unwrap();
        let p = f.backup.opencode.as_ref().unwrap().clone();
        let door = f.door();
        let prepare = request("agent_data.prepare",&f.head);
        let prepared = f.backup.dispatch(&mut f.ledger,&prepare,&door,|l,d|p.dispatch(l,&prepare,d)).unwrap();
        let prepared_end = prepared["items"][0]["endOffset"].as_u64().unwrap();
        f.fake.lose_next_admit_reply();
        let export = request("agent_data.export",&f.head);
        assert!(f.backup.dispatch(&mut f.ledger,&export,&door,|l,d|p.dispatch(l,&export,d)).is_err());
        let partial = f.fake.stream(&f.head.reference(),STREAM);
        assert_eq!(partial.len(),original.len()+crate::engram_door::PAYLOAD_CAP);
        assert!((partial.len() as u64)<prepared_end);
        let abort = request("agent_data.abort",&f.head);
        f.backup.dispatch(&mut f.ledger,&abort,&door,|l,d|p.dispatch(l,&abort,d)).unwrap();
        f.tick(960);
        let state = f.state();
        let remote = f.fake.stream(&f.head.reference(),STREAM);
        assert!(remote == f.stream_bytes(&state.stream),"background append spliced into an abandoned move frame");
        assert_eq!(remote.len() as u64,state.stream.length);
        assert_eq!(state.uploaded,state.stream.length);
        let mut offset = 0u64;
        for (method,params) in f.fake.calls() {
            if method == "session.admit" {
                assert_eq!(params["fromOffset"].as_u64(),Some(offset),"an append range was repeated or skipped");
                offset += params["bytes"].as_str().unwrap().len() as u64/2;
            }
        }
        assert_eq!(offset,state.stream.length);
        let (fold,_) = crate::agent_data::container::fold(&p.engine,&f.full_stream(&state.stream),&f.head.reference()).unwrap();
        let mut restored = std::collections::BTreeMap::new();
        fold.visit(|r| { if let Record::Row {table,key,row,..} = r { restored.insert((table,key),row); } Ok(()) }).unwrap();
        let mut expected = std::collections::BTreeMap::new();
        let conn = f.database();
        for table in ["session","message","part","todo"] {
            let owner = if table == "session" {"id"} else {"session_id"};
            let mut q = conn.prepare(&format!("WITH RECURSIVE c(id) AS (SELECT id FROM session WHERE id=?1 UNION SELECT s.id FROM session s JOIN c ON s.parent_id=c.id) SELECT * FROM {table} WHERE {owner} IN (SELECT id FROM c)")).unwrap();
            let names:Vec<_> = q.column_names().iter().map(|s|s.to_string()).collect();
            let mut rows = q.query([&f.head.native_id]).unwrap();
            while let Some(raw) = rows.next().unwrap() {
                let mut row = opencode_rows::Row::new();
                for (i,name) in names.iter().enumerate() { row.insert(name.clone(),Cell::from_sql(raw.get_ref(i).unwrap())); }
                let key = if table == "todo" {
                    let Cell::Integer(position) = &row["position"] else { panic!("todo position"); };
                    serde_json::to_string(&(row["session_id"].text().unwrap(),position)).unwrap()
                } else { row["id"].text().unwrap().to_owned() };
                expected.insert((table.to_owned(),key),row);
            }
        }
        assert!(restored == expected,"restoring the repaired stream did not reproduce the native session closure");
    }).await.unwrap();
    server.abort();
    let _ = server.await;
}

fn exported_pi() -> Fixture {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"exact initial bytes\n")
        .unwrap();
    f.tick(0);
    let door = f.door();
    let prepare = request("agent_data.prepare", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap();
    let export = request("agent_data.export", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &export, &door, |l, d| {
            l.agent_data(&export, &Idle, d)
        })
        .unwrap();
    f.fake.publish("0123456789abcdef0123456789abcdef");
    f
}

fn pi_receiver(source: &Fixture) -> Fixture {
    let mut receiver = Fixture::new("pi");
    receiver.head = source.head.clone();
    receiver.fake = source.fake.clone();
    receiver
        .backup
        .set_source(Arc::new(Heads(vec![receiver.head.clone()])));
    fs::copy(source.pi_file(), receiver.pi_file()).unwrap();
    receiver
}

#[test]
fn pi_activation_promotes_the_verified_prefix_before_the_first_tick() {
    let source = exported_pi();
    let mut receiver = pi_receiver(&source);
    let door = receiver.door();
    let import = request("agent_data.import", &receiver.head);
    let imported = receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &Idle, d)
        })
        .unwrap();
    let prefix = receiver.fake.stream(&receiver.head.reference(), STREAM);
    assert_eq!(imported["items"][0]["endOffset"], prefix.len() as u64);
    assert_eq!(
        imported["items"][0]["digest"],
        thalamus_harness::agent_data::digest(&prefix)
    );
    assert!(receiver
        .backup
        .state(&receiver.head.reference())
        .unwrap()
        .is_none());
    let incoming = receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .unwrap();
    assert!(incoming.state.stream.path.exists());
    let activate = request("agent_data.activate", &receiver.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &activate, &door, |l, d| {
            l.agent_data(&activate, &Idle, d)
        })
        .unwrap();
    let baseline = receiver
        .backup
        .state(&receiver.head.reference())
        .unwrap()
        .expect("activation did not publish the received prefix");
    assert_eq!(baseline.stream.length, prefix.len() as u64);
    assert!(receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .is_none());
    receiver.fake.handoff_complete();
    let before = receiver.fake.calls().len();
    fs::OpenOptions::new()
        .append(true)
        .open(receiver.pi_file())
        .unwrap()
        .write_all(&vec![b'z'; 1_200_000])
        .unwrap();
    receiver.tick(60);
    let state = receiver.state();
    let remote = receiver.fake.stream(&receiver.head.reference(), STREAM);
    assert!(remote.starts_with(&prefix));
    assert_eq!(state.uploaded, remote.len() as u64);
    assert_eq!(
        state.stream.sha256,
        thalamus_harness::agent_data::digest(&remote)
    );
    assert!(remote == receiver.stream_bytes(&state.stream));
    let mut next = prefix.len() as u64;
    for (method, params) in receiver.fake.calls().into_iter().skip(before) {
        if method == "session.admit" {
            assert_eq!(params["fromOffset"].as_u64(), Some(next));
            next += params["bytes"].as_str().unwrap().len() as u64 / 2;
        }
    }
    assert_eq!(next, state.stream.length);
    let mut restored = Vec::new();
    pi::unwrap(&receiver.full_stream(&state.stream), &mut restored).unwrap();
    assert!(restored == fs::read(receiver.pi_file()).unwrap());
    let old_fake = Arc::new(FakeDoor::default());
    let old_door = EngramDoor::new(old_fake.client());
    old_door
        .admit(&CutItem {
            reference: receiver.head.role_ref(),
            session_ref: receiver.head.reference(),
            stream: STREAM.into(),
            end_offset: prefix.len() as u64,
            digest: thalamus_harness::agent_data::digest(&prefix),
            format: thalamus_harness::agent_data::FORMAT.into(),
            bytes: prefix,
        })
        .unwrap();
    old_fake.publish("0123456789abcdef0123456789abcdef");
    receiver
        .backup
        .receive_pi(&receiver.head.role_ref(), import.cut_id(), &old_door)
        .unwrap();
    receiver.backup.recover_incoming(false).unwrap();
    assert_eq!(
        receiver.state().stream,
        state.stream,
        "an old activated cut rewound a newer backup prefix"
    );
}

#[test]
fn pi_abort_discards_staging_and_new_prepare_reads_the_current_door_prefix() {
    let source = exported_pi();
    let mut receiver = pi_receiver(&source);
    let door = receiver.door();
    let import = request("agent_data.import", &receiver.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &Idle, d)
        })
        .unwrap();
    let staged = receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .unwrap()
        .state
        .stream
        .path;
    let abort = request("agent_data.abort", &receiver.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &abort, &door, |l, d| {
            l.agent_data(&abort, &Idle, d)
        })
        .unwrap();
    assert!(!staged.exists());
    assert!(receiver
        .backup
        .state(&receiver.head.reference())
        .unwrap()
        .is_none());
    assert!(receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .is_none());
    receiver.fake.handoff_complete();
    let prefix = receiver.fake.stream(&receiver.head.reference(), STREAM);
    let new_request = |op| {
        Request::decode(
            op,
            &json!({"cutId":"1123456789abcdef0123456789abcdef","refs":[receiver.head.role_ref()]}),
        )
        .unwrap()
    };
    let prepare = new_request("agent_data.prepare");
    let export = new_request("agent_data.export");
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &prepare, &door, |l, d| {
            l.agent_data(&prepare, &Idle, d)
        })
        .unwrap();
    let before = receiver.fake.calls().len();
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &export, &door, |l, d| {
            l.agent_data(&export, &Idle, d)
        })
        .unwrap();
    let state = receiver.state();
    let remote = receiver.fake.stream(&receiver.head.reference(), STREAM);
    assert!(remote.starts_with(&prefix));
    assert!(remote == receiver.stream_bytes(&state.stream));
    let mut offset = prefix.len() as u64;
    for (method, params) in receiver.fake.calls().into_iter().skip(before) {
        if method == "session.admit" {
            assert_eq!(params["fromOffset"].as_u64(), Some(offset));
            offset += params["bytes"].as_str().unwrap().len() as u64 / 2;
        }
    }
    assert_eq!(offset, remote.len() as u64);
    let mut restored = Vec::new();
    pi::unwrap(&receiver.full_stream(&state.stream), &mut restored).unwrap();
    assert!(restored == fs::read(receiver.pi_file()).unwrap());
}

struct BusyNative;
impl HostReader for BusyNative {
    fn read(&self, _: &SessionRecord, _: Option<&Path>) -> HostView {
        HostView {
            busy: cortexkit_role_agent_data::busy::BusyState::Busy,
            messages: Some(Vec::new()),
        }
    }
}

#[test]
fn refused_pi_import_removes_the_verified_staging_file() {
    let source = exported_pi();
    let mut receiver = pi_receiver(&source);
    let door = receiver.door();
    receiver
        .ledger
        .register_agent_session(
            &SessionId(receiver.head.reference()),
            &SessionRecord {
                harness: HarnessIdentity::Pi,
                native_id: NativeSessionId(receiver.head.native_id.clone()),
                project_root: receiver.head.project_root.clone(),
                lane: "pi".into(),
            },
            None,
        )
        .unwrap();
    let import = request("agent_data.import", &receiver.head);
    PiDoor {
        backup: &receiver.backup,
        door: &door,
        native: Vec::new(),
        heads: Vec::new(),
    }
    .read(import.cut_id().unwrap(), import.refs().unwrap())
    .unwrap();
    let staged = receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .unwrap()
        .state
        .stream
        .path;
    let error = receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &BusyNative, d)
        })
        .unwrap_err();
    assert_allowed(&import, &error);
    assert!(!staged.exists());
    assert!(receiver
        .backup
        .state(&receiver.head.reference())
        .unwrap()
        .is_none());
    assert!(receiver
        .backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .is_none());
}

#[test]
fn pi_import_refusals_keep_their_names_and_leave_no_staged_bytes() {
    for (bytes, reason) in [
        (b"PIMOVE\0\x02".to_vec(), "pi_envelope_unknown_version"),
        (
            b"PIMOVE\0\x01\0\0\0\0\0\0\0\x64{".to_vec(),
            "pi_envelope_malformed",
        ),
    ] {
        let mut receiver = Fixture::new("pi");
        let door = receiver.door();
        let item = CutItem {
            reference: receiver.head.role_ref(),
            session_ref: receiver.head.reference(),
            stream: STREAM.into(),
            end_offset: bytes.len() as u64,
            digest: thalamus_harness::agent_data::digest(&bytes),
            format: thalamus_harness::agent_data::FORMAT.into(),
            bytes,
        };
        door.admit(&item).unwrap();
        receiver.fake.publish("0123456789abcdef0123456789abcdef");
        let import = request("agent_data.import", &receiver.head);
        let error = receiver
            .backup
            .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
                l.agent_data(&import, &Idle, d)
            })
            .unwrap_err();
        assert_eq!(error.message, reason);
        assert_allowed(&import, &error);
        assert!(receiver
            .backup
            .state(&receiver.head.reference())
            .unwrap()
            .is_none());
        assert!(receiver
            .backup
            .incoming(import.cut_id().unwrap(), &receiver.head.reference())
            .unwrap()
            .is_none());
        assert!(fs::read_dir(&receiver.backup.directory).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("head-")));
    }
}

#[test]
fn activated_pi_prefix_recovers_if_reply_processing_crashes() {
    let source = exported_pi();
    let mut receiver = pi_receiver(&source);
    let door = receiver.door();
    let import = request("agent_data.import", &receiver.head);
    receiver
        .backup
        .dispatch(&mut receiver.ledger, &import, &door, |l, d| {
            l.agent_data(&import, &Idle, d)
        })
        .unwrap();
    let activate = request("agent_data.activate", &receiver.head);
    let crashed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = receiver
            .backup
            .dispatch(&mut receiver.ledger, &activate, &door, |l, d| {
                l.agent_data(&activate, &Idle, d).unwrap();
                panic!("simulated crash after ledger activation");
            });
    }));
    assert!(crashed.is_err());
    assert!(receiver
        .backup
        .state(&receiver.head.reference())
        .unwrap()
        .is_none());
    let backup = receiver.reopen();
    let state = backup
        .state(&receiver.head.reference())
        .unwrap()
        .expect("activated receiver baseline was not recovered");
    assert!(state.stream.path.exists());
    assert_eq!(
        state.stream.sha256,
        thalamus_harness::agent_data::digest(
            &receiver.fake.stream(&receiver.head.reference(), STREAM)
        )
    );
    assert!(backup
        .incoming(import.cut_id().unwrap(), &receiver.head.reference())
        .unwrap()
        .is_none());
}

#[test]
fn durable_prefix_is_removed_and_logical_source_refuses_old_reads() {
    use thalamus_harness::agent_data::CutSource;
    let mut f = Fixture::new("pi");
    let native = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(native)
        .unwrap()
        .write_all(&vec![b'p'; 2_100_000])
        .unwrap();
    f.tick(0);
    let state = f.state();
    assert_eq!(
        f.backup.digests.disk_bytes(&state.stream.path).unwrap(),
        0,
        "acknowledged bytes remain on disk"
    );
    assert_eq!(
        f.backup.digests.base(&state.stream.path).unwrap(),
        state.stream.length
    );
    let source = f.backup.digests.source(&state.stream).unwrap();
    assert_eq!(source.len(), state.stream.length);
    assert!(source.read_at(0, &mut [0; 8]).is_err());
    assert_eq!(source.read_at(state.stream.length, &mut [0; 8]).unwrap(), 0);
    assert_eq!(
        source.digest(),
        thalamus_harness::agent_data::digest(&f.fake.stream(&f.head.reference(), STREAM))
    );
}

#[test]
fn cold_first_append_restores_checkpoint_with_only_suffix_and_bounded_guard_reads() {
    let mut f = Fixture::new("pi");
    let native = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(&native)
        .unwrap()
        .write_all(&vec![b'q'; 2_100_000])
        .unwrap();
    f.tick(0);
    let previous = f.state();
    let backup = f.reopen();
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    assert_eq!(backup.digests.bytes_read(), 0);
    assert_eq!(backup.digests.bytes_hashed(), 0);
    let delta = b"cold appended bytes";
    fs::OpenOptions::new()
        .append(true)
        .open(&native)
        .unwrap()
        .write_all(delta)
        .unwrap();
    backup.tick(&f.door(), 60).unwrap();
    let current = backup.state(&f.head.reference()).unwrap().unwrap();
    let (guard_reads, guard_hashes) = backup.digests.guard_bytes();
    assert!(
        guard_reads > 0 && guard_reads <= 8 * (64 * 1024 + 4096),
        "prefix guard reads exceeded their fixed windows"
    );
    assert!(
        guard_hashes > 0 && guard_hashes <= 8 * (64 * 1024 + 4096),
        "prefix guard hashes exceeded their fixed windows"
    );
    let suffix = current.stream.length - previous.stream.length;
    assert_eq!(
        backup.digests.bytes_read(),
        delta.len() as u64,
        "cold start re-read a prefix"
    );
    assert_eq!(
        backup.digests.bytes_hashed(),
        delta.len() as u64 + suffix,
        "cold start re-hashed a prefix"
    );
    assert_eq!(
        backup.digests.disk_bytes(&current.stream.path).unwrap(),
        suffix
    );
    assert_eq!(
        backup.digests.base(&current.stream.path).unwrap(),
        previous.stream.length
    );
}

#[test]
fn repeated_export_uses_cut_metadata_after_its_prefix_was_trimmed() {
    let mut f = exported_pi();
    let door = f.door();
    let old_end = f.state().stream.length;
    let abort = request("agent_data.abort", &f.head);
    f.backup
        .dispatch(&mut f.ledger, &abort, &door, |l, d| {
            l.agent_data(&abort, &Idle, d)
        })
        .unwrap();
    f.fake.handoff_complete();
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![b'r'; 1_200_000])
        .unwrap();
    f.tick(60);
    let current = f.state();
    assert!(f.backup.digests.base(&current.stream.path).unwrap() > old_end);
    assert_eq!(
        f.backup.digests.disk_bytes(&current.stream.path).unwrap(),
        0
    );
    let calls = f.fake.calls().len();
    let export = request("agent_data.export", &f.head);
    let reply = f
        .backup
        .dispatch(&mut f.ledger, &export, &door, |l, d| {
            l.agent_data(&export, &Idle, d)
        })
        .unwrap();
    assert_eq!(reply["items"][0]["endOffset"], old_end);
    assert_eq!(f.state().stream, current.stream);
    assert_eq!(f.state().uploaded, current.uploaded);
    assert_eq!(
        f.fake.calls().len(),
        calls,
        "cached export attempted to reread or resend a trimmed cut"
    );
}

#[test]
fn startup_quarantines_missing_or_truncated_pending_chunks_without_zero_extension() {
    let f = Fixture::new("pi");
    let path = f.dir.path().join("test-spool");
    let bytes = vec![b's'; 128];
    let mut writer = f.backup.digests.writer(&path, None).unwrap();
    writer.write_all(&bytes).unwrap();
    let segment = writer.finish().unwrap();
    let chunk = fs::read_dir(&path).unwrap().next().unwrap().unwrap().path();
    fs::OpenOptions::new()
        .write(true)
        .open(&chunk)
        .unwrap()
        .set_len(64)
        .unwrap();
    let reopen = || crate::spool_digest::Cache::open(f.backup.store.clone());
    let cache = reopen().expect("bad spool prevented cache startup");
    let error = cache
        .source(&segment)
        .err()
        .expect("truncated pending chunk was accepted");
    assert!(error.to_string().contains("spool_pending_chunk_truncated"));
    let mut healthy = cache
        .writer(&f.dir.path().join("healthy-spool"), None)
        .unwrap();
    healthy.write_all(b"healthy").unwrap();
    let healthy = healthy.finish().unwrap();
    assert!(
        cache.source(&healthy).is_ok(),
        "one bad spool quarantined unrelated paths"
    );
    assert_eq!(fs::metadata(&chunk).unwrap().len(), 64);
    fs::write(&chunk, &bytes).unwrap();
    fs::remove_file(&chunk).unwrap();
    let cache = reopen().expect("bad spool prevented cache startup");
    let error = cache
        .source(&segment)
        .err()
        .expect("missing pending chunk was accepted");
    assert!(error.to_string().contains("spool_pending_chunk_missing"));
    fs::write(&chunk, &bytes).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&chunk)
        .unwrap()
        .write_all(b"unpublished bytes")
        .unwrap();
    let orphan = path.join("orphan.chunk");
    fs::write(&orphan, b"unpublished chunk").unwrap();
    let cache = reopen().unwrap();
    assert_eq!(fs::read(&chunk).unwrap(), bytes);
    assert!(!orphan.exists());
    assert_eq!(cache.bytes_read(), 0);
    assert_eq!(cache.bytes_hashed(), 0);
}
