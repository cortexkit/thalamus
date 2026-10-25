use super::*;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    io::{BufReader, Read},
    time::Instant,
};

struct Fixture {
    directory: tempfile::TempDir,
    config: Config,
    store: Arc<SqliteStore>,
    engine: Engine,
    reference: String,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("opencode.db");
        let conn = Connection::open(&database).unwrap();
        conn.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=OFF; PRAGMA journal_mode=WAL; PRAGMA cache_size=-2048;",
        )
        .unwrap();
        conn.execute_batch(include_str!("tests/schema.sql"))
            .unwrap();
        session(&conn, "ses_root", None, 1);
        conn.execute(
            "INSERT INTO message VALUES ('msg_z','ses_root',10,10,?1)",
            [r#"{ "role":"assistant", "time":{"created":10,"completed":11} }"#],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO part VALUES ('part_z','msg_z','ses_root',10,10,?1)",
            [r#"{ "type":"text", "text":"before wrap" }"#],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO part VALUES ('part_a','msg_z','ses_root',20,20,?1)",
            [r#"{"type":"text","text":"after wrap"}"#],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO todo VALUES ('ses_root','keep exact','pending','high',3,30,30)",
            [],
        )
        .unwrap();
        let path = directory.path().join("module.sqlite");
        let store = Arc::new(
            crate::removals::open(&StorageDescriptor {
                module_id: "thalamus-harness".into(),
                storage_namespace: "thalamus-harness".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: path.to_str().unwrap().to_owned(),
                },
            })
            .unwrap(),
        );
        let config = Config {
            database,
            server_url: "http://127.0.0.1:1".into(),
            busy_timeout_ms: 100,
        };
        let engine = Engine::open(store.clone(), Some(config.clone()))
            .unwrap()
            .unwrap();
        let reference = reference_for(&Root {
            id: "ses_root".into(),
            directory: "/exact/path/../repo & ?雪".into(),
        });
        Self {
            directory,
            config,
            store,
            engine,
            reference,
        }
    }
    fn database(&self) -> Connection {
        let conn = Connection::open(&self.config.database).unwrap();
        conn.set_db_config(
            rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
            true,
        )
        .unwrap();
        // Project is intentionally absent: exports must not depend on that table.
        conn.execute_batch("PRAGMA foreign_keys=OFF;").unwrap();
        conn
    }
    fn export(&self) -> Prepared {
        self.engine
            .prepare(
                &self.reference,
                &self
                    .directory
                    .path()
                    .join(format!("{}.rows", uuid::Uuid::new_v4())),
            )
            .unwrap()
    }
    fn reopen(&self) -> Engine {
        Engine::open(self.store.clone(), Some(self.config.clone()))
            .unwrap()
            .unwrap()
    }
}

fn session(conn: &Connection, id: &str, parent: Option<&str>, time: i64) {
    conn.execute("INSERT INTO session(id,project_id,parent_id,slug,directory,title,version,time_created,time_updated) VALUES (?1,'proj',?2,'slug','/exact/path/../repo & ?雪','title','1.18.35',?3,?3)", params![id, parent, time]).unwrap();
}

fn records(segment: &Segment) -> Vec<Record> {
    let mut reader = BufReader::new(segment.reader().unwrap());
    let mut magic = [0; 8];
    reader.read_exact(&mut magic).unwrap();
    assert_eq!(&magic, MAGIC);
    let mut remaining = segment.length - 8;
    let _: Cut = codec::read_frame(&mut reader, &mut remaining)
        .unwrap()
        .unwrap();
    let mut result = vec![];
    while let Some(record) = codec::read_frame(&mut reader, &mut remaining).unwrap() {
        result.push(record);
    }
    result
}

#[test]
fn first_and_unchanged_export() {
    let f = Fixture::new();
    let first = f.export();
    let rows = records(&first.segment);
    assert_eq!(rows.len(), 5);
    assert!(rows.iter().all(|r| matches!(r, Record::Row { .. })));
    let Record::Row { row, .. } = &rows[0] else {
        panic!("missing session row");
    };
    assert_eq!(row.len(), 29);
    assert_eq!(row["cost"], Cell::Real(0f64.to_bits()));
    assert_eq!(row["summary_diffs"], Cell::Null);
    assert_eq!(f.engine.index(&f.reference).unwrap(), None);
    f.engine.commit(&first.token).unwrap();
    let second = f.export();
    assert!(records(&second.segment).is_empty());
    assert_eq!(
        second.cut.base_cut.as_deref(),
        Some(first.cut.cut_id.as_str())
    );
    assert_eq!(second.cut.start_offset, first.end_offset);
    f.engine.commit(&second.token).unwrap();
    assert_eq!(
        f.engine.index(&f.reference).unwrap().unwrap().end_offset,
        second.end_offset
    );
}

#[test]
fn changed_parts_are_not_keyed_only_by_id() {
    let f = Fixture::new();
    let first = f.export();
    f.engine.commit(&first.token).unwrap();
    f.database()
        .execute(
            "UPDATE part SET data=' {\"type\":\"text\",\"text\":\"changed\"}  ' WHERE id='part_a'",
            [],
        )
        .unwrap();
    let second = f.export();
    let rows = records(&second.segment);
    assert_eq!(rows.len(), 1);
    assert!(
        matches!(&rows[0], Record::Row {table, key, row, ..} if table == "part" && key == "part_a" && row["data"] == Cell::Text(" {\"type\":\"text\",\"text\":\"changed\"}  ".into()))
    );
}

#[test]
fn deletion_emits_tombstone_and_fold_removes_row() {
    let f = Fixture::new();
    let first = f.export();
    let initial = f.engine.stage(&first.segment, None).unwrap();
    f.engine.commit(&first.token).unwrap();
    f.database()
        .execute("DELETE FROM part WHERE id='part_a'", [])
        .unwrap();
    let second = f.export();
    assert_eq!(
        records(&second.segment),
        vec![Record::Deleted {
            table: "part".into(),
            key: "part_a".into(),
            deleted: true
        }]
    );
    let final_stage = f.engine.stage(&second.segment, Some(&initial)).unwrap();
    let mut count = 0;
    final_stage
        .visit(|r| {
            assert_ne!(r.table_key(), ("part", "part_a"));
            count += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 4);
    let reopened = Staged::open(&final_stage.path).unwrap();
    assert_eq!(reopened.cut, second.cut);
    assert_eq!(reopened.end_offset, second.end_offset);
    assert_eq!(
        f.engine.index(&f.reference).unwrap().unwrap().cut_id,
        first.cut.cut_id
    );
}

#[test]
fn wrapped_ids_sort_by_creation_time() {
    let f = Fixture::new();
    f.database()
        .execute(
            "INSERT INTO part VALUES ('part_b','msg_z','ses_root',20,20,'{}')",
            [],
        )
        .unwrap();
    let rows = records(&f.export().segment);
    let ids: Vec<_> = rows
        .iter()
        .filter(|r| r.table_key().0 == "part")
        .map(|r| r.table_key().1)
        .collect();
    assert_eq!(ids, ["part_z", "part_a", "part_b"]);
}

#[test]
fn recursive_descendants_and_verbatim_refs() {
    let f = Fixture::new();
    let db = f.database();
    session(&db, "ses_child", Some("ses_root"), 2);
    session(&db, "ses_grandchild", Some("ses_child"), 3);
    session(&db, "ses_unrelated", None, 4);
    db.execute(
        "INSERT INTO message VALUES ('child_msg','ses_grandchild',4,4,'{}')",
        [],
    )
    .unwrap();
    db.execute(
        "INSERT INTO part VALUES ('child_part','child_msg','ses_grandchild',4,4,'{}')",
        [],
    )
    .unwrap();
    db.execute(
        "INSERT INTO todo VALUES ('ses_child','child todo','pending','low',0,5,5)",
        [],
    )
    .unwrap();
    let rows = records(&f.export().segment);
    let keys: Vec<_> = rows.iter().map(Record::table_key).collect();
    for item in [
        ("session", "ses_root"),
        ("session", "ses_child"),
        ("session", "ses_grandchild"),
        ("message", "child_msg"),
        ("part", "child_part"),
        ("todo", "[\"ses_child\",0]"),
    ] {
        assert!(keys.contains(&item), "{item:?}");
    }
    assert!(!keys.contains(&("session", "ses_unrelated")));
    assert_eq!(
        f.engine.lookup(&f.reference).unwrap().directory,
        "/exact/path/../repo & ?雪"
    );
    let normalized =
        thalamus_harness::frozen_ref::frozen_ref("opencode", "/exact/repo", "ses_root");
    assert_eq!(
        f.engine.lookup(&normalized).unwrap_err().to_string(),
        "unknown_ref"
    );
}

#[test]
fn interrupted_export_does_not_advance_index() {
    let f = Fixture::new();
    let first = f.export();
    f.engine.commit(&first.token).unwrap();
    let before = f.engine.index(&f.reference).unwrap();
    f.database()
        .execute("UPDATE part SET data='changed' WHERE id='part_a'", [])
        .unwrap();
    let abandoned = f.export();
    assert_eq!(f.reopen().index(&f.reference).unwrap(), before);
    f.reopen().abort(&abandoned.token).unwrap();
    assert_eq!(f.engine.index(&f.reference).unwrap(), before);
    assert_eq!(records(&f.export().segment).len(), 1);
}

#[test]
fn concurrent_preparations_cannot_overwrite_newer_cut() {
    let f = Fixture::new();
    let one = f.export();
    let two = f.export();
    f.engine.commit(&one.token).unwrap();
    assert_eq!(
        f.engine.commit(&two.token).unwrap_err().to_string(),
        "stale_preparation"
    );
    assert_eq!(
        f.engine.index(&f.reference).unwrap().unwrap().cut_id,
        one.cut.cut_id
    );
}

#[test]
fn divergence_at_cut_advanced_unknown_and_empty() {
    let f = Fixture::new();
    let first = f.export();
    assert_eq!(f.engine.diverged(&first.cut).unwrap(), Diverged::Unknown);
    f.engine.commit(&first.token).unwrap();
    let incoming = f.export();
    assert_eq!(f.engine.diverged(&incoming.cut).unwrap(), Diverged::AtCut);
    let mut wrong_base = incoming.cut.clone();
    wrong_base.base_cut = Some("other".into());
    assert_eq!(f.engine.diverged(&wrong_base).unwrap(), Diverged::Advanced);
    let db = f.database();
    db.execute(
        "INSERT INTO part VALUES ('new_part','msg_z','ses_root',40,40,'{}')",
        [],
    )
    .unwrap();
    assert_eq!(
        f.engine.diverged(&incoming.cut).unwrap(),
        Diverged::Advanced
    );
    db.execute("DELETE FROM part WHERE id='new_part'", [])
        .unwrap();
    db.execute("UPDATE part SET data='changed' WHERE id='part_a'", [])
        .unwrap();
    assert_eq!(
        f.engine.diverged(&incoming.cut).unwrap(),
        Diverged::Advanced
    );
    db.execute("DELETE FROM part WHERE id='part_a'", [])
        .unwrap();
    assert_eq!(
        f.engine.diverged(&incoming.cut).unwrap(),
        Diverged::Advanced
    );
    db.execute("DELETE FROM session", []).unwrap();
    assert_eq!(f.engine.diverged(&incoming.cut).unwrap(), Diverged::AtCut);
}

#[test]
fn incompatible_format_is_refused() {
    let f = Fixture::new();
    let exported = f.export();
    let mut incoming = exported.cut.clone();
    incoming.format = "opencode-v1-rows:1:other".into();
    assert_eq!(
        f.engine.diverged(&incoming).unwrap_err().to_string(),
        "incompatible_version"
    );
    f.engine.commit(&exported.token).unwrap();
    f.database()
        .execute("ALTER TABLE part ADD COLUMN changed_column TEXT", [])
        .unwrap();
    assert_eq!(
        f.engine
            .stage(&exported.segment, None)
            .unwrap_err()
            .to_string(),
        "incompatible_version"
    );
    assert_eq!(
        f.engine
            .prepare(&f.reference, &f.directory.path().join("future.rows"))
            .unwrap_err()
            .to_string(),
        "incompatible_version"
    );
}

#[test]
fn schema_digest_ignores_extra_tables_but_rejects_altered_columns() {
    let stock = Fixture::new();
    let extended = Fixture::new();
    let stock_format = stock.engine.format().unwrap();
    assert!(stock_format.starts_with("opencode-v1-rows:1:"));
    assert_eq!(stock_format.len(), "opencode-v1-rows:1:".len() + 64);
    extended.database().execute_batch("CREATE TABLE private_runtime(id TEXT PRIMARY KEY, active INTEGER); CREATE TABLE migration(id TEXT PRIMARY KEY); INSERT INTO migration VALUES ('private-9999');").unwrap();
    assert_eq!(extended.engine.format().unwrap(), stock_format);
    let private_cut = extended.export();
    let private_stage = stock.engine.stage(&private_cut.segment, None).unwrap();
    assert_eq!(private_stage.cut.format, stock_format);
    extended
        .database()
        .execute(
            "ALTER TABLE part ADD COLUMN changed_column TEXT DEFAULT 'new'",
            [],
        )
        .unwrap();
    assert_ne!(extended.engine.format().unwrap(), stock_format);
    let incompatible = extended.export();
    assert_eq!(
        stock
            .engine
            .diverged(&incompatible.cut)
            .unwrap_err()
            .to_string(),
        "incompatible_version"
    );
    assert_eq!(
        stock
            .engine
            .stage(&incompatible.segment, None)
            .unwrap_err()
            .to_string(),
        "incompatible_version"
    );
}

#[test]
fn source_version_is_newest_in_closure_and_tracing_only() {
    let f = Fixture::new();
    let db = f.database();
    session(&db, "ses_child", Some("ses_root"), 2);
    db.execute(
        "UPDATE session SET version='99.0.0' WHERE id='ses_root'",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE session SET version='1.18.36' WHERE id='ses_child'",
        [],
    )
    .unwrap();
    let exported = f.export();
    assert_eq!(exported.cut.source_version, "1.18.36");
    f.engine.commit(&exported.token).unwrap();
    let mut incoming = f.export().cut;
    incoming.source_version = "different-or-unknown".into();
    assert_eq!(f.engine.diverged(&incoming).unwrap(), Diverged::AtCut);
    let snapshot = Snapshot::open(&f.config).unwrap();
    assert_eq!(
        snapshot
            .source_version(&Root {
                id: "not_here".into(),
                directory: String::new()
            })
            .unwrap(),
        "unknown"
    );
}

#[test]
fn receiver_index_changes_only_on_explicit_confirmation() {
    let source = Fixture::new();
    let receiver = Fixture::new();
    let first = source.export();
    let staged = receiver.engine.stage(&first.segment, None).unwrap();
    assert!(receiver
        .reopen()
        .index(&receiver.reference)
        .unwrap()
        .is_none());
    receiver.reopen().commit_staged(&staged).unwrap();
    assert_eq!(
        receiver
            .engine
            .index(&receiver.reference)
            .unwrap()
            .unwrap()
            .cut_id,
        first.cut.cut_id
    );
    assert!(records(&receiver.export().segment).is_empty());
    source.engine.commit(&first.token).unwrap();
    let next = source.export();
    assert_eq!(
        receiver.engine.diverged(&next.cut).unwrap(),
        Diverged::AtCut
    );
    let extended = receiver.engine.stage(&next.segment, Some(&staged)).unwrap();
    receiver.engine.commit_staged(&extended).unwrap();
    assert_eq!(
        receiver
            .engine
            .index(&receiver.reference)
            .unwrap()
            .unwrap()
            .end_offset,
        next.end_offset
    );
}

#[test]
fn framing_truncation_and_wrong_versions_are_refused() {
    let f = Fixture::new();
    let first = f.export();
    let original = std::fs::read(&first.segment.path).unwrap();
    let mut cases = Vec::new();
    let mut version = original.clone();
    version[7] = 2;
    cases.push(version);
    cases.push(original[..10].to_vec());
    cases.push(original[..original.len() - 1].to_vec());
    let mut huge_length = original.clone();
    huge_length[8..16].copy_from_slice(&u64::MAX.to_be_bytes());
    cases.push(huge_length);
    for (number, bytes) in cases.iter().enumerate() {
        let path = f.directory.path().join(format!("bad-{number}.rows"));
        std::fs::write(&path, bytes).unwrap();
        let segment = Segment {
            path,
            length: bytes.len() as u64,
            sha256: format!("{:x}", Sha256::digest(bytes)),
        };
        assert!(f.engine.stage(&segment, None).is_err(), "case {number}");
    }
}

#[test]
fn large_row_reconstructs_across_transport_chunks_and_corruption_is_refused() {
    let f = Fixture::new();
    let text = format!(
        " {{\"type\":\"text\",\"text\":\"{}雪\"}}  ",
        "x".repeat(2 * 1024 * 1024 + 17)
    );
    f.database()
        .execute("UPDATE part SET data=?1 WHERE id='part_a'", [&text])
        .unwrap();
    let exported = f.export();
    let path = f.directory.path().join("received.rows");
    let mut output = File::create(&path).unwrap();
    let mut input = exported.segment.reader().unwrap();
    let mut chunk = vec![0; 1024 * 1024];
    let mut chunks = 0;
    loop {
        let count = input.read(&mut chunk).unwrap();
        if count == 0 {
            break;
        }
        output.write_all(&chunk[..count]).unwrap();
        chunks += 1;
    }
    assert!(chunks >= 3);
    drop(output);
    let received = Segment {
        path,
        ..exported.segment.clone()
    };
    let stage = f.engine.stage(&received, None).unwrap();
    // macOS spells one temp folder as both /var/... and /private/var/..., so compare resolved paths.
    assert_eq!(
        stage.path.parent().map(|p| p.canonicalize().unwrap()),
        Some(f.directory.path().canonicalize().unwrap())
    );
    let mut found = false;
    stage
        .visit(|r| {
            if let Record::Row { key, row, .. } = r {
                if key == "part_a" {
                    assert_eq!(row["data"], Cell::Text(text.clone()));
                    found = true;
                }
            }
            Ok(())
        })
        .unwrap();
    assert!(found);
    let mut bad = received.clone();
    bad.sha256 = "0".repeat(64);
    assert_eq!(
        f.engine.stage(&bad, None).unwrap_err().to_string(),
        "segment SHA-256 mismatch"
    );
    let mut bad_length = received.clone();
    bad_length.length += 1;
    assert_eq!(
        f.engine.stage(&bad_length, None).unwrap_err().to_string(),
        "segment length mismatch"
    );
    assert!(f.engine.stage(&received, Some(&stage)).is_err());
}

#[test]
fn read_transaction_pins_rows_and_descendants() {
    let f = Fixture::new();
    let snapshot = Snapshot::open(&f.config).unwrap();
    let root = snapshot.lookup(&f.reference).unwrap().unwrap();
    let db = f.database();
    session(&db, "late_child", Some("ses_root"), 2);
    db.execute("UPDATE part SET data='later' WHERE id='part_a'", [])
        .unwrap();
    let mut count = 0;
    snapshot
        .rows(&root, |_, key, row| {
            count += 1;
            assert_ne!(key, "late_child");
            if key == "part_a" {
                assert_ne!(row["data"], Cell::Text("later".into()));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 5);
    assert!(snapshot
        .conn
        .execute("UPDATE session SET title='not allowed'", [])
        .is_err());
}

#[test]
fn absent_configuration_is_unavailable_without_opening_opencode() {
    let f = Fixture::new();
    assert!(Engine::open(f.store.clone(), None).unwrap().is_none());
    let mut bad = f.config.clone();
    bad.server_url = "file:///wrong".into();
    assert!(Engine::open(f.store.clone(), Some(bad)).is_err());
}

#[test]
fn row_hash_preserves_storage_classes_and_exact_json_text() {
    let mut row = Row::from([("data".into(), Cell::Text("{\"a\":1}".into()))]);
    let original = row_hash(&row);
    row.insert("data".into(), Cell::Text("{ \"a\":1 }".into()));
    assert_ne!(original, row_hash(&row));
    row.insert("data".into(), Cell::Blob(b"{\"a\":1}".to_vec()));
    assert_ne!(original, row_hash(&row));
    row.insert("data".into(), Cell::RawText(b"{\"a\":1}".to_vec()));
    assert_eq!(original, row_hash(&row));
}

#[test]
fn fifty_thousand_parts_bounded_memory() {
    if !cfg!(target_os = "linux") {
        return;
    }
    const CHILD: &str = "OC_ROWS_MEMORY_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "opencode_rows::tests::fifty_thousand_parts_bounded_memory",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        println!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success());
        return;
    }
    let f = Fixture::new();
    {
        let mut db = f.database();
        db.execute_batch("PRAGMA cache_size=-2048;").unwrap();
        let tx = db.transaction().unwrap();
        {
            let payload = format!("{{\"type\":\"text\",\"text\":\"{}\"}}", "m".repeat(4096));
            let mut insert = tx
                .prepare("INSERT INTO part VALUES (?1,'msg_z','ses_root',?2,?2,?3)")
                .unwrap();
            for index in 0..50_000 {
                insert
                    .execute(params![format!("bulk_{index:06}"), index + 100, payload])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
    }
    let start = Instant::now();
    let exported = f.export();
    let elapsed = start.elapsed();
    let proc = std::fs::read_to_string("/proc/self/status").unwrap();
    let peak: u64 = proc
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap()
        * 1024;
    println!(
        "50,000-part export: {:?}; log={} bytes; peak RSS={} bytes",
        elapsed, exported.segment.length, peak
    );
    assert!(exported.segment.length > 200_000_000);
    assert!(
        peak < exported.segment.length / 4,
        "peak RSS {peak}, log {}",
        exported.segment.length
    );
}

mod activation;
mod network;
mod scan_cache;
mod timing;
