use super::*;

fn fresh_backup(f: &Fixture) -> Backup {
    let directory = f.dir.path().join("fresh-store");
    fs::create_dir(&directory).unwrap();
    let store = Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "thalamus-harness".into(),
            storage_namespace: "thalamus-harness".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: directory.join("module.db").to_str().unwrap().into(),
            },
        })
        .unwrap(),
    );
    Ledger::open(store.clone(), HoldLimit(60_000)).unwrap();
    let participant = Participant::open(store.clone(), Some(f.rows.clone()))
        .unwrap()
        .map(Arc::new);
    let mut backup = Backup::open(store, f.backup.config.clone(), participant).unwrap();
    backup.set_space(f.backup.space.clone());
    backup.set_source(Arc::new(Heads(vec![f.head.clone()])));
    backup
}

#[test]
fn fresh_opencode_store_refuses_nonempty_remote_before_creating_a_stream() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let before = f.fake.stream(&f.head.reference(), STREAM);
    let backup = fresh_backup(&f);
    let error = backup
        .tick(&f.door(), 0)
        .expect_err("fresh store accepted existing remote bytes");
    assert!(
        error.to_string().contains("backup_baseline_missing"),
        "{error}"
    );
    assert!(backup.state(&f.head.reference()).unwrap().is_none());
    assert_eq!(f.fake.stream(&f.head.reference(), STREAM), before);
}

#[test]
fn unjournaled_matching_remote_advance_stops_without_confirming() {
    let mut f = Fixture::new("pi");
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![b'p'; 5000])
        .unwrap();
    f.tick(0);
    let state = f.state();
    let bytes = f.stream_bytes(&state.stream);
    let hex: String = bytes[..100].iter().map(|b| format!("{b:02x}")).collect();
    crate::engram_door::Client::call(
        &f.fake.client(),
        "session.admit",
        json!({"sessionRef":f.head.reference(),"fromOffset":0,"bytes":hex}),
    )
    .unwrap();
    let error = f
        .backup
        .tick(&f.door(), 60)
        .expect_err("unjournaled remote advance was accepted");
    assert!(
        error.to_string().contains("head_backup_stream_diverged"),
        "{error}"
    );
    assert_eq!(f.backup.digests.base(&state.stream.path).unwrap(), 0);
    assert_eq!(f.state().stream, state.stream);
    let calls = f.fake.calls().len();
    f.backup.tick(&f.door(), 120).unwrap();
    assert_eq!(
        f.fake.calls().len(),
        calls,
        "diverged head retried the door"
    );
}

#[test]
fn remote_rollback_below_base_stops_before_new_spool_bytes() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let state = f.state();
    assert!(f.backup.digests.base(&state.stream.path).unwrap() > 0);
    f.fake.reset_stream(&f.head.reference());
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(b"new bytes")
        .unwrap();
    let error = f
        .backup
        .tick(&f.door(), BACKSTOP_SECONDS + 60)
        .expect_err("remote reset allowed new spool bytes");
    assert!(
        error.to_string().contains("head_backup_stream_diverged"),
        "{error}"
    );
    assert_eq!(f.state().stream, state.stream);
}

#[test]
fn tampered_inflight_prefix_stops_without_confirming() {
    let f = Fixture::new("pi");
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![b'p'; 1_200_000])
        .unwrap();
    f.fake.lose_next_admit_reply();
    assert!(f.backup.tick(&f.door(), 0).is_err());
    let state = f.state();
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len(),
        crate::engram_door::PAYLOAD_CAP
    );
    f.fake.damage_stream_prefix(&f.head.reference());
    let error = f
        .backup
        .tick(&f.door(), 60)
        .expect_err("tampered inflight prefix was accepted");
    assert!(
        error.to_string().contains("head_backup_stream_diverged"),
        "{error}"
    );
    assert_eq!(f.backup.digests.base(&state.stream.path).unwrap(), 0);
    assert_eq!(f.state().stream, state.stream);
}

#[test]
fn lost_reply_recovers_only_after_verifying_the_journaled_prefix() {
    let mut f = Fixture::new("pi");
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![b'p'; 1_200_000])
        .unwrap();
    f.fake.lose_next_admit_reply();
    assert!(f.backup.tick(&f.door(), 0).is_err());
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM).len(),
        crate::engram_door::PAYLOAD_CAP
    );
    f.tick(60);
    assert!(
        f.fake.calls().iter().any(|(op, _)| op == "session.read"),
        "lost reply resumed without verifying Engram's bytes"
    );
    assert_eq!(
        f.fake.stream(&f.head.reference(), STREAM),
        f.stream_bytes(&f.state().stream)
    );
}

#[test]
fn remote_advance_beyond_attempted_chunk_stops_even_if_bytes_match() {
    let f = Fixture::new("pi");
    fs::OpenOptions::new()
        .append(true)
        .open(f.pi_file())
        .unwrap()
        .write_all(&vec![b'p'; 1_200_000])
        .unwrap();
    f.fake.lose_next_admit_reply();
    assert!(f.backup.tick(&f.door(), 0).is_err());
    let state = f.state();
    crate::engram_door::Client::call(&f.fake.client(),"session.admit",json!({"sessionRef":f.head.reference(),"fromOffset":crate::engram_door::PAYLOAD_CAP,"bytes":"70"})).unwrap();
    let error = f
        .backup
        .tick(&f.door(), 60)
        .expect_err("remote advance exceeded our attempted range");
    assert!(error.to_string().contains("head_backup_stream_diverged"));
    assert_eq!(f.backup.digests.base(&state.stream.path).unwrap(), 0);
}

struct RefusingClient {
    inner: crate::engram_door::tests::FakeClient,
    code: &'static str,
    attempts: Arc<std::sync::atomic::AtomicUsize>,
}
impl crate::engram_door::Client for RefusingClient {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, crate::engram_door::DoorError> {
        if method == "session.admit" {
            self.attempts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Err(crate::engram_door::DoorError {
                code: self.code.into(),
                expected_offset: Some(0),
                cause: None,
            });
        }
        crate::engram_door::Client::call(&self.inner, method, params)
    }
}

#[test]
fn offset_and_lease_refusals_pause_only_the_head_without_retrying() {
    for (code, notice) in [
        ("offset_mismatch", "head_backup_stream_diverged"),
        ("taken_over", "head_backup_taken_over"),
        ("lease_held_elsewhere", "head_backup_lease_refused"),
    ] {
        let f = Fixture::new("pi");
        fs::OpenOptions::new()
            .append(true)
            .open(f.pi_file())
            .unwrap()
            .write_all(&vec![b'p'; 1_100_000])
            .unwrap();
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let door = EngramDoor::new(RefusingClient {
            inner: f.fake.client(),
            code,
            attempts: attempts.clone(),
        });
        let error = f.backup.tick(&door, 0).unwrap_err();
        assert!(error.to_string().contains(notice), "{error}");
        assert_eq!(
            f.backup.paused(&f.head.reference()).unwrap().as_deref(),
            Some(notice)
        );
        let state = f.state();
        f.backup.tick(&door, 60).unwrap();
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "terminal refusal retried admission"
        );
        assert_eq!(f.state().stream, state.stream);
    }
}

struct WrongDigest(crate::engram_door::tests::FakeClient);
impl crate::engram_door::Client for WrongDigest {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, crate::engram_door::DoorError> {
        let mut reply = crate::engram_door::Client::call(&self.0, method, params)?;
        if method == "session.offsets" {
            reply["durableDigest"] = "0".repeat(64).into();
        }
        Ok(reply)
    }
}
#[test]
fn reported_durable_digest_must_match_even_at_the_recorded_offset() {
    let mut f = Fixture::new("pi");
    f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let state = f.state();
    let door = EngramDoor::new(WrongDigest(f.fake.client()));
    let error = f
        .backup
        .tick(&door, BACKSTOP_SECONDS + 60)
        .expect_err("mismatched durable digest was accepted");
    assert!(error.to_string().contains("head_backup_stream_diverged"));
    assert_eq!(f.state().stream, state.stream);
}

#[test]
fn closed_native_database_is_read_immutably_and_partial_pairs_are_refused() {
    for present in [None, Some("-wal"), Some("-shm")] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("native.db");
        {
            let conn = Connection::open(&database).unwrap();
            conn.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE session(id TEXT,directory TEXT); INSERT INTO session VALUES ('s','/p');").unwrap();
        }
        if let Some(suffix) = present {
            fs::write(
                format!("{}{suffix}", database.display()),
                b"existing companion",
            )
            .unwrap();
        }
        let names = || {
            let mut entries: Vec<_> = fs::read_dir(directory.path())
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .collect();
            entries.sort();
            entries
        };
        let before = names();
        let config = opencode_rows::Config {
            database,
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 20,
        };
        let result = opencode_rows::session_directory(&config, "s");
        assert_eq!(names(), before, "native reader created a companion file");
        if present.is_none() {
            assert_eq!(result.unwrap(), Some("/p".into()));
        } else {
            assert_eq!(
                result.unwrap_err().to_string(),
                "opencode_wal_pair_incomplete"
            );
        }
    }
}

#[test]
fn immutable_result_is_discarded_if_the_main_file_changes_during_read() {
    let f = Fixture::new("opencode");
    f.database()
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")
        .unwrap();
    let p = f.backup.opencode.as_ref().unwrap();
    let reader = p.engine.change_connection().unwrap();
    assert!(reader.closed_stamp().is_some());
    let result = reader.read(|conn| {
        let value: String =
            conn.query_row("SELECT title FROM session WHERE id='head'", [], |r| {
                r.get(0)
            })?;
        f.database().execute(
            "UPDATE session SET title='changed during the read' WHERE id='head'",
            [],
        )?;
        fs::File::options()
            .write(true)
            .open(&f.rows.database)?
            .set_times(
                fs::FileTimes::new()
                    .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(42)),
            )?;
        Ok(value)
    });
    assert_eq!(
        result
            .expect_err("immutable read exposed data after its file changed")
            .to_string(),
        "opencode_read_busy"
    );
}

#[test]
fn growing_pi_rewrites_of_header_or_saved_tail_stop_before_append() {
    for header in [true, false] {
        let mut f = Fixture::new("pi");
        let path = f.pi_file();
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&vec![b'x'; 8192])
            .unwrap();
        f.tick(0);
        f.tick(BACKSTOP_SECONDS);
        let state = f.state();
        let identity = crate::spool_digest::Cache::native_identity(&path).unwrap();
        let mut bytes = fs::read(&path).unwrap();
        if header {
            let position = bytes.windows(4).position(|w| w == b"2026").unwrap();
            bytes[position + 3] = b'7';
        } else {
            let index = bytes.len() - 42;
            bytes[index] = b'y';
        }
        bytes.extend_from_slice(b"appended during rewrite");
        fs::write(&path, &bytes).unwrap();
        assert_eq!(
            crate::spool_digest::Cache::native_identity(&path).unwrap(),
            identity
        );
        let error = f
            .backup
            .tick(&f.door(), BACKSTOP_SECONDS + 60)
            .expect_err("growing same-inode Pi rewrite was appended");
        assert!(
            error.to_string().contains("pi_session_rewritten"),
            "{error}"
        );
        assert_eq!(f.state().stream, state.stream);
        assert_eq!(
            f.backup.paused(&f.head.reference()).unwrap().as_deref(),
            Some("pi_session_rewritten")
        );
        assert_eq!(
            f.fake.stream(&f.head.reference(), STREAM),
            f.stream_bytes(&state.stream)
        );
    }
}

#[test]
fn pi_header_identity_rewrite_is_not_misreported_as_a_missing_session() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let state = f.state();
    let bytes = fs::read(&path).unwrap();
    let end = bytes.iter().position(|b| *b == b'\n').unwrap();
    let mut header: Value = serde_json::from_slice(&bytes[..end]).unwrap();
    header["id"] = "other-session".into();
    fs::write(&path, format!("{header}\nnew bytes")).unwrap();
    let error = f
        .backup
        .tick(&f.door(), BACKSTOP_SECONDS + 60)
        .expect_err("header identity rewrite was treated as a missing session");
    assert!(
        error.to_string().contains("pi_session_rewritten"),
        "{error}"
    );
    assert_eq!(f.state().stream, state.stream);
}

#[test]
fn pi_rewrite_is_detected_during_core_root_evidence_resolution_too() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let evidence = source::NativeEvidence {
        store: Some(f.backup.store.clone()),
        opencode: None,
        pi_sessions: f.backup.config.pi_sessions.clone(),
    };
    let mut header: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    header["id"] = "rewritten".into();
    fs::write(path, format!("{header}\nnew bytes")).unwrap();
    let error =
        source::SessionEvidence::matches(&evidence, Path::new(&f.head.project_root), "pi", "head")
            .unwrap_err();
    assert!(error.to_string().contains("pi_session_rewritten"));
    assert_eq!(
        f.backup.paused(&f.head.reference()).unwrap().as_deref(),
        Some("pi_session_rewritten")
    );
}

#[test]
fn pi_first_line_cache_reuses_unchanged_inode_and_mtime_but_refreshes_changes() {
    let f = Fixture::new("pi");
    let path = f.pi_file();
    let other = path.parent().unwrap().join("other.jsonl");
    let original = format!(
        "{}\n",
        json!({"type":"session","id":"other","cwd":f.head.project_root})
    );
    fs::write(&other, &original).unwrap();
    let start = pi::header_reads();
    assert_eq!(
        pi::find(f.backup.config.pi_sessions.as_deref().unwrap(), &f.head).unwrap(),
        path
    );
    assert_eq!(pi::header_reads() - start, 2);
    pi::find(f.backup.config.pi_sessions.as_deref().unwrap(), &f.head).unwrap();
    assert_eq!(
        pi::header_reads() - start,
        2,
        "unchanged Pi first lines were reopened"
    );
    let modified =
        fs::metadata(&other).unwrap().modified().unwrap() + std::time::Duration::from_secs(2);
    let duplicate = format!(
        "{} \n",
        json!({"type":"session","id":"head","cwd":f.head.project_root})
    );
    assert_eq!(duplicate.len(), original.len());
    fs::write(&other, duplicate).unwrap();
    fs::File::options()
        .write(true)
        .open(&other)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    assert_eq!(
        pi::find(f.backup.config.pi_sessions.as_deref().unwrap(), &f.head)
            .unwrap_err()
            .to_string(),
        "pi_session_ambiguous"
    );
    assert_eq!(
        pi::header_reads() - start,
        3,
        "mtime-only change left a stale cached first line"
    );
    let replacement = other.with_extension("replacement");
    fs::write(&replacement, original).unwrap();
    fs::File::options()
        .write(true)
        .open(&replacement)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    fs::rename(replacement, &other).unwrap();
    assert_eq!(
        pi::find(f.backup.config.pi_sessions.as_deref().unwrap(), &f.head).unwrap(),
        path
    );
    assert_eq!(
        pi::header_reads() - start,
        4,
        "new inode with identical size and mtime reused a stale first line"
    );
}

#[test]
fn an_eof_pi_header_can_gain_its_newline_without_becoming_a_rewrite() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    let mut bytes = fs::read(&path).unwrap();
    bytes.pop();
    fs::write(&path, &bytes).unwrap();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"\nappended bytes")
        .unwrap();
    f.tick(BACKSTOP_SECONDS + 60);
    let mut restored = Vec::new();
    pi::unwrap(&f.full_stream(&f.state().stream), &mut restored).unwrap();
    assert_eq!(restored, fs::read(path).unwrap());
}

#[test]
fn pi_rewrite_during_copy_discards_unpublished_chunks_and_keeps_the_cursor() {
    let mut f = Fixture::new("pi");
    let path = f.pi_file();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&vec![b'x'; 8192])
        .unwrap();
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let before = f.state();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&vec![b'y'; 8192])
        .unwrap();
    let offset = before.native_offset as usize;
    pi::after_copy(move || {
        let mut bytes = fs::read(&path).unwrap();
        bytes[offset - 42] = b'z';
        fs::write(path, bytes).unwrap();
    });
    let error = f
        .backup
        .tick(&f.door(), BACKSTOP_SECONDS + 60)
        .expect_err("Pi rewrite during copy was published");
    assert!(
        error.to_string().contains("pi_session_rewritten"),
        "{error}"
    );
    assert_eq!(f.state().stream, before.stream);
    assert_eq!(f.state().native_offset, before.native_offset);
    assert_eq!(
        f.backup.digests.disk_bytes(&before.stream.path).unwrap(),
        0,
        "unpublished chunks survived refusal"
    );
}

#[test]
fn immutable_result_is_discarded_if_opencode_starts_a_wal_during_read() {
    let f = Fixture::new("opencode");
    let closer = f.database();
    closer
        .query_row("SELECT COUNT(*) FROM session", [], |r| r.get::<_, i64>(0))
        .unwrap();
    closer
        .set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            false,
        )
        .unwrap();
    drop(closer);
    let reader = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .change_connection()
        .unwrap();
    let stamp = reader.closed_stamp().unwrap();
    let writer = std::cell::RefCell::new(None);
    let result = reader.read(|conn| {
        let value: String =
            conn.query_row("SELECT title FROM session WHERE id='head'", [], |r| {
                r.get(0)
            })?;
        let live = f.database();
        live.execute(
            "UPDATE session SET title='new WAL commit' WHERE id='head'",
            [],
        )?;
        assert_eq!(
            opencode_rows::native::FileStamp::capture(&f.rows.database)?,
            stamp
        );
        *writer.borrow_mut() = Some(live);
        Ok(value)
    });
    assert_eq!(
        result
            .expect_err("immutable read ignored a newly started WAL")
            .to_string(),
        "opencode_read_busy"
    );
}

#[test]
fn final_close_changes_are_backed_up_then_unchanged_closed_ticks_open_nothing() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let before = f.state().stream;
    let p = f.backup.opencode.as_ref().unwrap().clone();
    p.engine.pause_observer().unwrap();
    let last = r#"{"role":"assistant","time":{"completed":5},"text":"last close"}"#;
    let writer = f.database();
    writer
        .execute(
            "UPDATE message SET data=?1,time_updated=5 WHERE id='msg-head'",
            [last],
        )
        .unwrap();
    writer
        .execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")
        .unwrap();
    drop(writer);
    let companions_absent = || {
        for suffix in ["-wal", "-shm"] {
            assert!(!Path::new(&format!("{}{suffix}", f.rows.database.display())).exists());
        }
    };
    companions_absent();
    f.backup.tick(&f.door(), BACKSTOP_SECONDS + 60).unwrap();
    assert!(f.state().stream.length > before.length);
    companions_absent();
    let (fold, _) = crate::agent_data::container::fold(
        &p.engine,
        &f.full_stream(&f.state().stream),
        &f.head.reference(),
    )
    .unwrap();
    let mut found = false;
    fold.visit(|record| {
        if let Record::Row { key, row, .. } = record {
            if key == "msg-head" {
                found = row["data"] == Cell::Text(last.into());
            }
        }
        Ok(())
    })
    .unwrap();
    assert!(found, "final pre-close message was not backed up");
    let opens = opencode_rows::native::open_count();
    f.backup.tick(&f.door(), BACKSTOP_SECONDS + 120).unwrap();
    assert_eq!(
        opencode_rows::native::open_count(),
        opens,
        "unchanged closed tick reopened the native database"
    );
    companions_absent();
}

#[tokio::test]
async fn busy_http_wait_holds_no_native_read_transaction() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let f = Fixture::new("opencode");
    let writer = f.database();
    writer
        .execute_batch("PRAGMA journal_mode=WAL; UPDATE session SET title='writer active';")
        .unwrap();
    writer
        .busy_timeout(std::time::Duration::from_millis(20))
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = f.rows.clone();
    config.server_url = format!("http://{}", listener.local_addr().unwrap());
    let p = Participant::open(f.backup.store.clone(), Some(config))
        .unwrap()
        .unwrap();
    let (arrived, ready) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 4096];
        let count = socket.read(&mut buffer).await.unwrap();
        assert!(count > 0);
        arrived.send(()).unwrap();
        released.await.unwrap();
        socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}").await.unwrap();
    });
    let reference = f.head.reference();
    let checkpoint = async {
        ready.await.unwrap();
        let busy: i64 = writer
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(
            busy, 0,
            "busy() pinned a native read transaction across HTTP"
        );
    };
    let (busy, ()) = tokio::join!(p.engine.busy(&reference), checkpoint);
    busy.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn non_head_move_does_not_install_continuous_scan_rows() {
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
        f.backup.set_space(f.backup.space.clone());
        let worker = Head {
            native_id: "worker".into(),
            name: "worker".into(),
            ..f.head.clone()
        };
        let prepare = request("agent_data.prepare", &worker);
        let door = f.door();
        let p = f.backup.opencode.as_ref().unwrap().clone();
        f.backup
            .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
                p.dispatch(l, &prepare, d)
            })
            .unwrap();
        let rows: u64 = f
            .backup
            .store
            .with_conn(|c| {
                c.query_row(
                    "SELECT COUNT(*) FROM hb_scan_owner WHERE ref=?1",
                    [worker.reference()],
                    |r| r.get(0),
                )
            })
            .unwrap();
        assert_eq!(rows, 0, "non-head move entered the continuous scan path");
    })
    .await
    .unwrap();
    server.abort();
}

#[test]
fn legacy_plain_file_stream_refuses_by_name_without_changing_bytes() {
    let f = Fixture::new("opencode");
    let path = f.dir.path().join("legacy.stream");
    let bytes = b"old cumulative conversation stream";
    fs::write(&path, bytes).unwrap();
    let segment = Segment {
        path: path.clone(),
        length: bytes.len() as u64,
        sha256: thalamus_harness::agent_data::digest(bytes),
    };
    f.backup
        .opencode
        .as_ref()
        .unwrap()
        .confirm_stream(&f.head.role_ref(), &segment)
        .unwrap();
    let error = f.backup.tick(&f.door(), 0).unwrap_err();
    assert!(
        error.to_string().contains("legacy_stream_unsupported"),
        "wrong refusal: {error}"
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(f.fake.stream(&f.head.reference(), STREAM).is_empty());
}

#[test]
fn foreign_machine_head_is_never_admitted_or_appended() {
    let f = Fixture::new("opencode");
    let q = Arc::new(QueriesFake::default());
    *q.enumeration.lock().unwrap() = enumeration(&[PathBuf::from(&f.head.project_root)]);
    let mut remote = agent("remote", "head", "live");
    remote["residence"]["machine_id"] = "22222222222222222222222222222222".into();
    q.pages.lock().unwrap().push(json!({"agents":[remote]}));
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    f.backup.set_source(Arc::new(source::CoreHeads::new(
        q,
        roots,
        Some(subc_protocol::MachineId::parse("11111111111111111111111111111111").unwrap()),
    )));
    f.backup.tick(&f.door(), 0).unwrap();
    assert!(
        f.backup.state(&f.head.reference()).unwrap().is_none(),
        "foreign machine's head was appended"
    );
    assert!(f.fake.calls().is_empty());
}

#[test]
fn absent_authenticated_machine_identity_backs_up_nothing() {
    let f = Fixture::new("opencode");
    let q = Arc::new(QueriesFake::default());
    let roots = source::RegistryRoots::new(
        q.clone(),
        source::NativeEvidence {
            store: None,
            opencode: Some(f.rows.clone()),
            pi_sessions: None,
        },
    );
    f.backup
        .set_source(Arc::new(source::CoreHeads::new(q.clone(), roots, None)));
    let error = f.backup.tick(&f.door(), 0).unwrap_err();
    assert_eq!(error.to_string(), "head_backup_machine_unknown");
    assert!(q.calls.lock().unwrap().is_empty());
    assert!(f.fake.calls().is_empty());
    assert!(f.backup.state(&f.head.reference()).unwrap().is_none());
}

#[test]
fn module_session_id_fence_blocks_background_changes() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.tick(BACKSTOP_SECONDS);
    let before = f.state().stream;
    f.ledger
        .register_agent_session(
            &SessionId("ses_module_opened".into()),
            &SessionRecord {
                harness: HarnessIdentity::Opencode,
                native_id: NativeSessionId("head".into()),
                project_root: f.head.project_root.clone(),
                lane: "opencode".into(),
            },
            None,
        )
        .unwrap();
    f.backup.store.with_conn(|c| c.execute("INSERT INTO harness_agent_fence(session,cut,holder) VALUES ('ses_module_opened','0123456789abcdef0123456789abcdef',NULL)", [])).unwrap();
    f.database()
        .execute(
            "UPDATE message SET data='moved',time_updated=5 WHERE id='msg-head'",
            [],
        )
        .unwrap();
    f.tick(BACKSTOP_SECONDS + 60);
    assert_eq!(
        f.state().stream,
        before,
        "module-opened session fence was ignored"
    );
}

#[tokio::test]
async fn tick_between_prepare_and_export_cannot_touch_a_module_opened_spool() {
    let (url, server) = idle_server().await;
    tokio::task::spawn_blocking(move || {
        let mut f = Fixture::new("opencode");
        f.rows.server_url = url;
        f.backup.opencode = Participant::open(f.backup.store.clone(), Some(f.rows.clone()))
            .unwrap()
            .map(Arc::new);
        f.backup.set_space(f.backup.space.clone());
        f.backup
            .opencode
            .as_ref()
            .unwrap()
            .continuous
            .store(true, std::sync::atomic::Ordering::Relaxed);
        f.ledger
            .register_agent_session(
                &SessionId("ses_module_opened".into()),
                &SessionRecord {
                    harness: HarnessIdentity::Opencode,
                    native_id: NativeSessionId("head".into()),
                    project_root: f.head.project_root.clone(),
                    lane: "opencode".into(),
                },
                None,
            )
            .unwrap();
        f.tick(0);
        f.tick(BACKSTOP_SECONDS);
        let p = f.backup.opencode.as_ref().unwrap().clone();
        let door = f.door();
        let prepare = request("agent_data.prepare", &f.head);
        f.backup
            .dispatch(&mut f.ledger, &prepare, &door, |l, d| {
                p.dispatch(l, &prepare, d)
            })
            .unwrap();
        let data: String = f
            .backup
            .store
            .with_conn(|c| {
                c.query_row(
                    "SELECT bundle FROM oc_agent_bundle WHERE cut=?1 AND ref=?2",
                    params![prepare.cut_id().unwrap().as_str(), f.head.reference()],
                    |r| r.get(0),
                )
            })
            .unwrap();
        let data: Value = serde_json::from_str(&data).unwrap();
        let stream: Segment = serde_json::from_value(data["stream"].clone()).unwrap();
        let before = f.stream_bytes(&stream);
        f.database()
            .execute(
                "UPDATE message SET data='after prepare',time_updated=5 WHERE id='msg-head'",
                [],
            )
            .unwrap();
        f.tick(BACKSTOP_SECONDS + 60);
        assert_eq!(
            f.stream_bytes(&stream),
            before,
            "tick changed prepared bytes"
        );
        let export = request("agent_data.export", &f.head);
        f.backup
            .dispatch(&mut f.ledger, &export, &door, |l, d| {
                p.dispatch(l, &export, d)
            })
            .unwrap();
        assert_eq!(f.fake.stream(&f.head.reference(), STREAM), before);
    })
    .await
    .unwrap();
    server.abort();
}

fn pending_rows(f: &Fixture) -> State {
    let p = f.backup.opencode.as_ref().unwrap();
    f.database().execute("UPDATE session SET title='committed background frame B',time_updated=123 WHERE id='head'", []).unwrap();
    p.engine
        .observe_heads(&[(f.head.reference(), f.head.native_id.clone())], 60_000)
        .unwrap();
    let prepared = p
        .engine
        .prepare_changes_bounded(
            &f.head.reference(),
            &p.engine.scratch("rows"),
            false,
            1_000_000,
        )
        .unwrap()
        .unwrap();
    let mut state = f.state();
    state.stream = crate::agent_data::container::append_spooled_bounded(
        &p.engine,
        Some(&state.stream),
        &prepared,
        Vec::new(),
        1_048_576,
    )
    .unwrap();
    state.prepared = Some(prepared);
    f.backup.save(&f.head.reference(), &state).unwrap();
    state
}

#[test]
fn committed_background_frame_survives_older_transport_confirmation() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let state = pending_rows(&f);
    f.backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .commit(&state.prepared.as_ref().unwrap().token)
        .unwrap();
    let reopened = f.reopen();
    reopened.set_source(Arc::new(Heads(vec![f.head.clone()])));
    reopened.tick(&f.door(), BACKSTOP_SECONDS).unwrap();
    let saved = reopened.state(&f.head.reference()).unwrap().unwrap();
    assert_eq!(
        saved.stream, state.stream,
        "committed frame B was replaced by confirmation A"
    );
    assert!(saved.prepared.is_none());
    assert_eq!(saved.uploaded, state.stream.length);
}

#[test]
fn fenced_background_preparation_is_aborted_without_committing_its_cursor() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let state = pending_rows(&f);
    let engine = &f.backup.opencode.as_ref().unwrap().engine;
    let before = engine.index(&f.head.reference()).unwrap().unwrap();
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO harness_agent_session(session,record) VALUES (?1,?2)",
                params![
                    "module-session",
                    serde_json::to_string(&SessionRecord {
                        harness: HarnessIdentity::Opencode,
                        native_id: NativeSessionId(f.head.native_id.clone()),
                        project_root: f.head.project_root.clone(),
                        lane: "opencode".into()
                    })
                    .unwrap()
                ],
            )?;
            c.execute(
                "INSERT INTO harness_agent_fence(session,cut) VALUES ('module-session','move')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    f.backup.tick(&f.door(), 60).unwrap();
    assert!(
        f.state().prepared.is_none(),
        "fenced head retained a stale background preparation"
    );
    assert_eq!(engine.index(&f.head.reference()).unwrap().unwrap(), before);
    let token = &state.prepared.unwrap().token;
    assert_eq!(
        f.backup
            .store
            .with_conn(|c| c.query_row(
                "SELECT COUNT(*) FROM oc_rows_prepare WHERE token=?1",
                [token],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

#[test]
fn corrupt_head_metadata_does_not_prevent_another_head_tick() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "UPDATE hb_state SET state='bad json' WHERE ref=?1",
                [f.head.reference()],
            )?;
            Ok(())
        })
        .unwrap();
    let other = Head {
        name: "healthy".into(),
        native_id: "worker".into(),
        ..f.head.clone()
    };
    f.backup
        .set_source(Arc::new(Heads(vec![f.head.clone(), other.clone()])));
    let _ = f.backup.tick(&f.door(), 60);
    assert!(
        f.backup.state(&other.reference()).unwrap().is_some(),
        "one corrupt head prevented an independent head's pass"
    );
    assert!(
        Backup::open(
            f.backup.store.clone(),
            f.backup.config.clone(),
            f.backup.opencode.clone()
        )
        .is_ok(),
        "one corrupt head prevented module startup"
    );
}

#[cfg(test)]
struct SlowAdmission {
    inner: crate::engram_door::tests::FakeClient,
    entered: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}
#[cfg(test)]
impl crate::engram_door::Client for SlowAdmission {
    fn call(
        &self,
        method: &str,
        params: Value,
    ) -> std::result::Result<Value, crate::engram_door::DoorError> {
        if method == "session.admit" {
            if let Some(entered) = self.entered.lock().unwrap().take() {
                entered.send(()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(20))
                    .unwrap();
            }
        }
        crate::engram_door::Client::call(&self.inner, method, params)
    }
}

#[test]
fn slow_head_upload_blocks_only_its_own_move_and_never_status() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let (entered, wait) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let door = EngramDoor::new(SlowAdmission {
        inner: f.fake.client(),
        entered: Mutex::new(Some(entered)),
        release: Mutex::new(released),
    });
    std::thread::scope(|scope| {
        let upload = scope.spawn(|| f.backup.tick(&door, BACKSTOP_SECONDS));
        wait.recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let status = request("agent_data.status", &f.head);
        let other = Head {
            native_id: "worker".into(),
            ..f.head.clone()
        };
        let prepare_other = request("agent_data.prepare", &other);
        let prepare_own = request("agent_data.abort", &f.head);
        let ledger = &f.ledger;
        let backup = &f.backup;
        let tx_status = tx.clone();
        let plain = f.door();
        scope.spawn(move || {
            let _ = backup.dispatch(&mut ledger.agent_data_handle(), &status, &plain, |_, _| {
                tx_status.send("status").unwrap();
                Ok(json!({}))
            });
        });
        let tx_other = tx.clone();
        let plain = f.door();
        scope.spawn(move || {
            let _ = backup.dispatch(
                &mut ledger.agent_data_handle(),
                &prepare_other,
                &plain,
                |_, _| {
                    tx_other.send("other").unwrap();
                    Ok(json!({}))
                },
            );
        });
        let plain = f.door();
        scope.spawn(move || {
            let _ = backup.dispatch(
                &mut ledger.agent_data_handle(),
                &prepare_own,
                &plain,
                |_, _| {
                    tx.send("own").unwrap();
                    Ok(json!({}))
                },
            );
        });
        let first = rx.recv_timeout(std::time::Duration::from_secs(2));
        let second = rx.recv_timeout(std::time::Duration::from_secs(2));
        let own_waited = rx.try_recv().is_err();
        release.send(()).unwrap();
        upload.join().unwrap().unwrap();
        assert!(own_waited, "same-head move crossed its upload pass");
        assert_eq!(
            rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap(),
            "own"
        );
        assert_eq!(
            [first.unwrap(), second.unwrap()]
                .into_iter()
                .collect::<HashSet<_>>(),
            HashSet::from(["status", "other"])
        );
    });
}

#[test]
fn per_head_discovery_does_not_advance_a_fenced_heads_insert_cursor() {
    let mut f = Fixture::new("opencode");
    let other = Head {
        native_id: "worker".into(),
        ..f.head.clone()
    };
    f.backup
        .set_source(Arc::new(Heads(vec![f.head.clone(), other.clone()])));
    f.tick(0);
    let p = &f.backup.opencode.as_ref().unwrap();
    f.database()
        .execute(
            "INSERT INTO message VALUES ('new-head','head',2,2,'new head payload')",
            [],
        )
        .unwrap();
    f.database().execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<128) INSERT INTO message SELECT 'tail-noise-'||i,'worker',3,3,'unrelated tail' FROM n;").unwrap();
    p.engine
        .observe_fast(&[(other.reference(), other.native_id.clone())], 60_000)
        .unwrap();
    p.engine
        .observe_fast(&[(f.head.reference(), f.head.native_id.clone())], 60_000)
        .unwrap();
    let dirty: bool = f
        .backup
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM hb_scan_dirty WHERE ref=?1 AND row_key='new-head')",
                [f.head.reference()],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(
        dirty,
        "another head advanced discovery past an unobserved head's insert"
    );
}

#[test]
fn notices_dedupe_by_head_and_code_and_bound_changing_errors() {
    let mut notices = notices::Notices::default();
    assert!(notices.insert("head", "spool_quarantined: /one"));
    assert!(!notices.insert("head", "spool_quarantined: /two"));
    assert!(notices.insert("other", "spool_quarantined: /two"));
    for i in 0..4096 {
        notices.insert(&format!("head-{i}"), "head_session_missing");
    }
    assert!(
        notices.len() <= 1024,
        "notice identities grew without a bound"
    );
}

#[test]
fn former_head_prunes_only_after_authoritative_absence_and_full_durability() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let reference = f.head.reference();
    let empty = || HeadListing {
        heads: Vec::new(),
        identities: HashMap::new(),
        local_identities: HashSet::new(),
    };
    f.backup
        .upload(&reference, &mut f.state(), &f.door())
        .unwrap();
    let mut missing_root = empty();
    missing_root.local_identities.insert(reference.clone());
    f.backup.retain_heads(&missing_root, 10).unwrap();
    f.backup.retain_heads(&missing_root, 8 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_some(),
        "missing root retired a still-local registry head"
    );
    f.backup.retain_heads(&empty(), 9 * 86400).unwrap();
    f.backup.retain_heads(&empty(), 15 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_some(),
        "head pruned before seven absent days"
    );
    f.backup.store.with_conn(|c| { c.execute("INSERT INTO oc_agent_bundle VALUES ('abandoned',?1,'{\"aborted\":true,\"repaired\":false}')", [&reference])?; Ok(()) }).unwrap();
    f.backup.retain_heads(&empty(), 16 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_some(),
        "head with abandoned move recovery was pruned"
    );
    f.backup
        .store
        .with_conn(|c| {
            c.execute("DELETE FROM oc_agent_bundle WHERE cut='abandoned'", [])?;
            Ok(())
        })
        .unwrap();
    let current = f.state();
    let mut writer = f
        .backup
        .digests
        .writer(&current.stream.path, Some(&current.stream))
        .unwrap();
    writer
        .write_all(b"published spool tail awaiting state publication")
        .unwrap();
    writer.finish().unwrap();
    f.backup.retain_heads(&empty(), 16 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_some(),
        "pending spool tail beyond saved state was pruned"
    );
    f.backup
        .digests
        .writer(&current.stream.path, Some(&current.stream))
        .unwrap()
        .finish()
        .unwrap();
    let mut undurable = f.state();
    undurable.uploaded = 0;
    f.backup.save(&reference, &undurable).unwrap();
    f.backup.retain_heads(&empty(), 16 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_some(),
        "undurable stream was pruned"
    );
    f.backup
        .upload(&reference, &mut f.state(), &f.door())
        .unwrap();
    f.backup.retain_heads(&empty(), 16 * 86400).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_none(),
        "durable former head survived seven days of authoritative absence"
    );
    assert_eq!(
        f.backup
            .store
            .with_conn(|c| c.query_row(
                "SELECT COUNT(*) FROM hb_scan_row WHERE ref=?1",
                [&reference],
                |r| r.get::<_, i64>(0)
            ))
            .unwrap(),
        0
    );
}

/// Retention journals each prune before erasing, so a copy of the store taken before
/// the prune, opened beside the journal (as Engram restores both, the journal captured
/// after the database), comes back without the stream.
#[test]
fn a_pruned_stream_stays_pruned_in_a_copy_taken_before_the_prune() {
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let reference = f.head.reference();
    let empty = || HeadListing {
        heads: Vec::new(),
        identities: HashMap::new(),
        local_identities: HashSet::new(),
    };
    f.backup
        .upload(&reference, &mut f.state(), &f.door())
        .unwrap();
    f.backup.retain_heads(&empty(), 1).unwrap();
    let restored = f.dir.path().join("restored");
    fs::create_dir(&restored).unwrap();
    let copy = restored.join("module.db");
    {
        let source = Connection::open(f.dir.path().join("module.db")).unwrap();
        let mut target = Connection::open(&copy).unwrap();
        rusqlite::backup::Backup::new(&source, &mut target)
            .unwrap()
            .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
            .unwrap();
    }
    f.backup.retain_heads(&empty(), 8 * 86400 + 1).unwrap();
    assert!(
        f.backup.state(&reference).unwrap().is_none(),
        "the stream must have been pruned"
    );
    let journal = fs::read_to_string(f.dir.path().join("removals").join("journal")).unwrap();
    assert!(
        journal.contains(crate::removals::HEAD_BACKUP_STREAM) && journal.contains(&reference),
        "the prune must be journaled: {journal}"
    );

    let count = |conn: &Connection, table: &str| -> i64 {
        conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE ref=?1"),
            [&reference],
            |r| r.get(0),
        )
        .unwrap()
    };
    {
        let conn = Connection::open(&copy).unwrap();
        assert_eq!(count(&conn, "hb_state"), 1, "the copy predates the prune");
    }
    fs::create_dir(restored.join("removals")).unwrap();
    fs::write(restored.join("removals").join("journal"), &journal).unwrap();
    let store = crate::removals::open(&StorageDescriptor {
        module_id: "thalamus-harness".into(),
        storage_namespace: "thalamus-harness".into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: copy.to_str().unwrap().into(),
        },
    })
    .unwrap();
    store
        .with_conn(|conn| {
            for table in ["hb_state", "hb_head", "hb_retention", "oc_rows_cut"] {
                assert_eq!(count(conn, table), 0, "{table} came back");
            }
            // The scan rows never come back with a copy: they live in scan.db,
            // which backups exclude, and a cache naming a cut the store no
            // longer has is forgotten when the engine opens.
            let scan_rows: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='hb_scan_row')",
                [],
                |r| r.get(0),
            )?;
            assert!(!scan_rows, "the copy still carries the scan cache");
            Ok(())
        })
        .unwrap();
}

#[test]
fn reconciliation_budget_is_shared_across_all_heads_in_one_tick() {
    use std::sync::atomic::Ordering;
    let mut f = Fixture::new("opencode");
    let other = Head {
        native_id: "worker".into(),
        ..f.head.clone()
    };
    f.database().execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5000) INSERT INTO message SELECT 'bulk-'||i,'head',1,1,'{}' FROM n; WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5000) INSERT INTO message SELECT 'other-'||i,'worker',1,1,'{}' FROM n;").unwrap();
    f.backup
        .set_source(Arc::new(Heads(vec![f.head.clone(), other.clone()])));
    f.tick(0);
    let engine = &f.backup.opencode.as_ref().unwrap().engine;
    f.database()
        .execute(
            "UPDATE session SET title='schedule a cold reconciliation' WHERE id='head'",
            [],
        )
        .unwrap();
    engine
        .observe_fast(
            &[
                (f.head.reference(), f.head.native_id.clone()),
                (other.reference(), other.native_id.clone()),
            ],
            60_000,
        )
        .unwrap();
    let before = engine.reads.metadata_rows.load(Ordering::Relaxed);
    f.backup.tick(&f.door(), 60).unwrap();
    let visited = engine.reads.metadata_rows.load(Ordering::Relaxed) - before;
    assert!(
        visited > 0 && visited <= 4096,
        "one tick spent {visited} metadata rows instead of one shared 4096-row budget"
    );
}

#[test]
fn malformed_incoming_recovery_is_local_to_its_reference() {
    let f = Fixture::new("opencode");
    f.backup
        .store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO hb_move VALUES ('broken-cut','broken-head','{\"incoming\":true}')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let reopened = f.reopen();
    reopened.set_source(Arc::new(Heads(vec![f.head.clone()])));
    reopened.tick(&f.door(), 0).unwrap();
    assert!(reopened.state(&f.head.reference()).unwrap().is_some());
}

#[test]
fn unchanged_native_generation_does_not_spend_a_reconciliation_budget() {
    use std::sync::atomic::Ordering;
    let mut f = Fixture::new("opencode");
    f.tick(0);
    let before = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .metadata_rows
        .load(Ordering::Relaxed);
    f.tick(60);
    let after = f
        .backup
        .opencode
        .as_ref()
        .unwrap()
        .engine
        .reads
        .metadata_rows
        .load(Ordering::Relaxed);
    assert_eq!(
        after, before,
        "idle native database spent a reconciliation budget"
    );
}

#[test]
fn writes_during_a_multi_minute_census_leave_another_reconciliation_due() {
    let mut f = Fixture::new("opencode");
    f.database().execute_batch("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<5000) INSERT INTO message SELECT 'census-'||i,'head',1,1,'{}' FROM n;").unwrap();
    f.tick(0);
    f.database()
        .execute(
            "UPDATE session SET title='first native change' WHERE id='head'",
            [],
        )
        .unwrap();
    f.tick(60);
    let engine = &f.backup.opencode.as_ref().unwrap().engine;
    assert!(engine.reconciliation_needed(&f.head.reference()).unwrap());
    f.database()
        .execute(
            "UPDATE message SET data='changed after its census page' WHERE id='census-1'",
            [],
        )
        .unwrap();
    f.backup.tick(&f.door(), 120).unwrap();
    assert!(
        engine.reconciliation_needed(&f.head.reference()).unwrap(),
        "completing an older census erased a newer native observation"
    );
}

#[test]
fn poisoned_head_lock_does_not_prevent_another_heads_pass() {
    let f = Fixture::new("opencode");
    let other = Head {
        native_id: "worker".into(),
        ..f.head.clone()
    };
    f.backup
        .set_source(Arc::new(Heads(vec![f.head.clone(), other.clone()])));
    let lock = f.backup.head_lock(&f.head.reference());
    let held = lock.clone();
    assert!(std::thread::spawn(move || {
        let _guard = held.lock().unwrap();
        panic!("injected head failure");
    })
    .join()
    .is_err());
    let error = f.backup.tick(&f.door(), 0).unwrap_err();
    assert!(error.to_string().contains("head_backup_head_poisoned"));
    assert!(
        f.backup.state(&other.reference()).unwrap().is_some(),
        "one poisoned head prevented another head's pass"
    );
}
