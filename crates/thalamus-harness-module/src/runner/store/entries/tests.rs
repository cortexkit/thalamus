use super::*;
use crate::runner::store::Store;
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_harness::ledger::llm_runner::{self, MIGRATIONS, NAMESPACE, VERSION};

fn open_db(path: &Path) -> Arc<SqliteStore> {
    Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "entry-tests".into(),
            storage_namespace: "entry-tests".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        })
        .unwrap(),
    )
}
fn database(name: &str) -> (PathBuf, Arc<SqliteStore>) {
    let path = crate::tests::scratch::scratch(name).join("entries.sqlite");
    let db = open_db(&path);
    (path, db)
}
fn fixture() -> (Arc<SqliteStore>, Store) {
    let (_, db) = database("entry-store");
    let store = Store::open(db.clone()).unwrap();
    store
        .write("session", |tx| tx.create_lineage("lineage"))
        .unwrap();
    (db, store)
}
fn input<'a>(mid: &'a str, raw: &'a str) -> EntryInput<'a> {
    EntryInput {
        mid,
        raw,
        written_at: 123,
        role: "assistant",
        parent_mid: Some("parent"),
        origin: "host",
        host_semantic_digest: "semantic",
        entry_digest: "content",
        run_id: Some("run"),
        delivered_as: None,
        anchor_mid: None,
        tag_rendered: false,
    }
}
fn raw(mid: &str, bytes: usize) -> String {
    raw_text(mid, &"x".repeat(bytes))
}
fn raw_text(mid: &str, text: &str) -> String {
    serde_json::json!({"info":{"id":mid,"sessionID":"native","role":"assistant",
        "parentID":"parent","time":{"created":100,"completed":101},"finish":"stop"},
        "parts":[{"id":format!("part_{mid}"),"type":"text","text":text}]})
    .to_string()
}
fn seed(store: &Store, count: usize) -> Vec<String> {
    let rows: Vec<_> = (0..count)
        .map(|n| {
            raw(
                &format!("msg_{n}"),
                if n == 0 || n == count - 1 {
                    600_000
                } else {
                    512 + n % 7 * 100
                },
            )
        })
        .collect();
    store
        .write("session", |tx| {
            let mids: Vec<_> = (0..count).map(|n| format!("msg_{n}")).collect();
            let inputs: Vec<_> = mids
                .iter()
                .zip(&rows)
                .map(|(mid, raw)| input(mid, raw))
                .collect();
            assert_eq!(
                tx.append_entries("lineage", &inputs, SourceCheckpoint::default())?,
                count as u64
            );
            Ok(())
        })
        .unwrap();
    rows
}

#[test]
fn fresh_and_missing_namespace_install_all_entry_tables() {
    for unrelated in [false, true] {
        let (_, db) = database("entry-fresh");
        if unrelated {
            db.migrate("unrelated", &[Migration { version: 1, statements: "CREATE TABLE unrelated(value TEXT); INSERT INTO unrelated VALUES ('keep');" }]).unwrap();
        }
        let store = Store::open(db.clone()).unwrap();
        db.with_read(|c| {
            let names: Vec<String> = c.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name IN ('harness_runner_lineage','harness_runner_entry','harness_runner_run_summary','harness_runner_crash_edit') ORDER BY name")?
                .query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
            assert_eq!(names.len(), 4);
            if unrelated { assert_eq!(c.query_row("SELECT value FROM unrelated", [], |r| r.get::<_, String>(0))?, "keep"); }
            Ok(())
        }).unwrap();
        store
            .write("session", |tx| tx.create_lineage("lineage"))
            .unwrap();
        store
            .snapshot("session", |tx| {
                assert_eq!(tx.entry_catalog("lineage")?.entry_count, 0);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn empty_legacy_migrates_and_nonempty_or_unknown_history_refuses_without_changes() {
    for record in [
        r#"{"history":[]}"#,
        r#"{"history":["original raw"]}"#,
        r#"{}"#,
        r#"{"history":null}"#,
        "not json",
    ] {
        let (_, db) = database("entry-legacy");
        db.migrate(NAMESPACE, &MIGRATIONS[..2]).unwrap();
        db.with_conn(|c| {
            c.execute(
                "INSERT INTO harness_runner_session VALUES ('legacy',?1,1)",
                [record],
            )?;
            Ok(())
        })
        .unwrap();
        let result = llm_runner::enable(&db);
        let empty = record == r#"{"history":[]}"#;
        if empty {
            result.unwrap();
        } else {
            let error = result.unwrap_err().to_string();
            assert!(
                error.contains(
                    "legacy development runner store requires explicit reset or offline conversion"
                ),
                "{error}"
            );
        }
        db.with_read(|c| {
            assert_eq!(
                c.query_row("SELECT record FROM harness_runner_session", [], |r| r
                    .get::<_, String>(0))?,
                if empty { r#"{}"# } else { record }
            );
            let installed: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='harness_runner_entry')",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(installed, empty);
            Ok(())
        })
        .unwrap();
        let outcome = db.migrate(NAMESPACE, &MIGRATIONS[..2]).unwrap();
        assert_eq!(outcome.recorded, if empty { VERSION } else { 2 });
    }
}

#[test]
fn schema_ahead_and_rollback_floor_still_refuse() {
    let (_, db) = database("entry-ahead");
    llm_runner::enable(&db).unwrap();
    assert!(db
        .migrate(NAMESPACE, &MIGRATIONS[..2])
        .unwrap()
        .store_ahead());
    let mut ahead = MIGRATIONS.to_vec();
    ahead.push(Migration {
        version: VERSION + 1,
        statements: "CREATE TABLE future_runner(value TEXT);",
    });
    db.migrate(NAMESPACE, &ahead).unwrap();
    let error = llm_runner::enable(&db).unwrap_err().to_string();
    assert!(error.contains("SchemaAhead"), "{error}");
    assert!(db.migrate(NAMESPACE, MIGRATIONS).unwrap().store_ahead());
}

#[test]
fn huge_entry_is_storage_too_large_without_truncation_or_cursor_advance() {
    let (_, store) = fixture();
    let body = raw("huge", MAX_ENTRY_BYTES);
    let error = store
        .write("session", |tx| {
            tx.append_entries(
                "lineage",
                &[input("huge", &body)],
                SourceCheckpoint {
                    epoch: Some("epoch"),
                    revision: Some("1"),
                    cursor: Some("cursor"),
                },
            )
        })
        .unwrap_err();
    assert!(
        error.to_string().contains("entry_storage_too_large"),
        "{error}"
    );
    store
        .snapshot("session", |tx| {
            let snapshot = tx.full_entry_snapshot("lineage")?;
            assert_eq!(snapshot.catalog.entry_count, 0);
            assert_eq!(snapshot.catalog.source_cursor, None);
            assert!(snapshot.entries.is_empty());
            Ok(())
        })
        .unwrap();
}

#[test]
fn unique_ordinals_mids_and_rollback_preserve_count_and_cursors() {
    let (_, store) = fixture();
    let first = raw("first", 100);
    let next = raw("next", 200);
    store
        .write("session", |tx| {
            assert_eq!(
                tx.append_entries(
                    "lineage",
                    &[input("first", &first)],
                    SourceCheckpoint {
                        epoch: Some("e"),
                        revision: Some("1"),
                        cursor: Some("c1")
                    }
                )?,
                1
            );
            tx.event(serde_json::json!({"type":"message"}));
            Ok(())
        })
        .unwrap();
    let cursor = store.last_cursor("session").unwrap();
    // The first insert succeeds before the duplicate MID fails; the transaction must
    // roll both back, including the queued event and source checkpoint.
    assert!(store
        .write("session", |tx| {
            tx.event(serde_json::json!({"type":"must_rollback"}));
            tx.append_entries(
                "lineage",
                &[input("next", &next), input("first", &first)],
                SourceCheckpoint {
                    epoch: Some("e"),
                    revision: Some("2"),
                    cursor: Some("c2"),
                },
            )
        })
        .is_err());
    assert_eq!(store.last_cursor("session").unwrap(), cursor);
    assert!(store
        .write("session", |tx| tx.append_entries(
            "lineage",
            &[input("", &next)],
            SourceCheckpoint::default()
        ))
        .is_err());
    store
        .snapshot("session", |tx| {
            let catalog = tx.entry_catalog("lineage")?;
            assert_eq!(catalog.entry_count, 1);
            assert_eq!(catalog.source_cursor.as_deref(), Some("c1"));
            assert!(tx.entry_by_mid("lineage", "next")?.is_none());
            Ok(())
        })
        .unwrap();
    store
        .write("session", |tx| {
            assert_eq!(
                tx.append_entries(
                    "lineage",
                    &[input("next", &next)],
                    SourceCheckpoint::default()
                )?,
                2
            );
            Ok(())
        })
        .unwrap();
    store
        .snapshot("session", |tx| {
            let snapshot = tx.full_entry_snapshot("lineage")?;
            assert_eq!(
                snapshot
                    .entries
                    .iter()
                    .map(|e| e.ordinal)
                    .collect::<Vec<_>>(),
                [0, 1]
            );
            assert_eq!(snapshot.catalog.entry_count, 2);
            assert_eq!(snapshot.catalog.host_count, 2);
            assert_eq!(tx.newest_entry("lineage")?.unwrap().mid, "next");
            assert_eq!(tx.entry_ordinal("lineage", "first")?, Some(0));
            Ok(())
        })
        .unwrap();
}

#[test]
fn append_uses_catalog_count_even_when_rows_disagree() {
    let (_, store) = fixture();
    let original = raw("first", 30);
    store
        .write("session", |tx| {
            tx.append_entries(
                "lineage",
                &[input("first", &original)],
                SourceCheckpoint::default(),
            )?;
            Ok(())
        })
        .unwrap();
    let collision = store.write("session", |tx| {
        // Simulate a conflicting staged row without advancing the catalog. Append
        // must collide at ordinal 1, not skip to MAX(ordinal)+1 and hide the mismatch.
        tx.tx.execute("INSERT INTO harness_runner_entry SELECT session_ref,lineage,1,'conflict',written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw FROM harness_runner_entry WHERE ordinal=0", [])?;
        tx.append_entries("lineage", &[input("next", &original)], SourceCheckpoint::default())?;
        Ok(())
    });
    assert!(
        collision.is_err(),
        "append skipped a catalog ordinal collision"
    );
    store
        .snapshot("session", |tx| {
            let snapshot = tx.full_entry_snapshot("lineage")?;
            assert_eq!(snapshot.catalog.entry_count, 1);
            assert_eq!(snapshot.entries.len(), 1);
            assert_eq!(snapshot.entries[0].mid, "first");
            Ok(())
        })
        .unwrap();
}

#[test]
fn crash_edits_use_stable_part_keys_and_whole_message_wildcard() {
    let (db, _) = fixture();
    db.with_conn(|c| {
        for key in ["prt_retained", "prt_pending", "*"] {
            c.execute(
                "INSERT INTO harness_runner_crash_edit(session_ref,native_mid,part_key,transition_id) VALUES ('session','msg_native',?1,'transition')",
                [key],
            )?;
        }
        let keys: Vec<String> = c.prepare("SELECT part_key FROM harness_runner_crash_edit WHERE session_ref='session' AND native_mid='msg_native' ORDER BY part_key")?
            .query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(keys, ["*", "prt_pending", "prt_retained"]);
        for key in ["", "prt_retained"] {
            assert!(c.execute(
                "INSERT INTO harness_runner_crash_edit(session_ref,native_mid,part_key,transition_id) VALUES ('session','msg_native',?1,'another-transition')",
                [key],
            ).is_err());
        }
        Ok(())
    }).unwrap();
}

#[test]
fn entry_tag_rendered_round_trips_for_the_writing_run() {
    let (_, store) = fixture();
    let tagged_raw = raw("tagged", 100);
    let untagged_raw = raw("untagged", 100);
    let mut tagged = input("tagged", &tagged_raw);
    tagged.tag_rendered = true;
    let untagged = input("untagged", &untagged_raw);
    store
        .write("session", |tx| {
            assert_eq!(
                tx.append_entries("lineage", &[tagged, untagged], SourceCheckpoint::default())?,
                2
            );
            Ok(())
        })
        .unwrap();
    store
        .snapshot("session", |tx| {
            assert!(tx.entry_by_mid("lineage", "tagged")?.unwrap().tag_rendered);
            assert!(
                !tx.entry_by_mid("lineage", "untagged")?
                    .unwrap()
                    .tag_rendered
            );
            let page = tx.entry_page("lineage", PageFrom::Range(0), 2, MAX_ENTRY_BYTES)?;
            assert_eq!(
                page.entries
                    .iter()
                    .map(|entry| entry.tag_rendered)
                    .collect::<Vec<_>>(),
                [true, false]
            );
            assert_eq!(tx.full_entry_snapshot("lineage")?.entries, page.entries);
            assert!(!tx.newest_entry("lineage")?.unwrap().tag_rendered);
            let values: Vec<i64> = tx
                .tx
                .prepare("SELECT tag_rendered FROM harness_runner_entry ORDER BY ordinal")?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            assert_eq!(values, [1, 0]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn first_seen_raw_bytes_and_timestamp_are_never_reencoded() {
    let (_, store) = fixture();
    let original = " { \"parts\": [{\"text\":\"\\u0061 / ü\", \"type\":\"text\"}], \"info\": {\"role\":\"assistant\",\"id\":\"first\"} } \n";
    store
        .write("session", |tx| {
            tx.append_entries(
                "lineage",
                &[input("first", original)],
                SourceCheckpoint::default(),
            )?;
            Ok(())
        })
        .unwrap();
    store
        .snapshot("session", |tx| {
            let found = tx.entry_by_mid("lineage", "first")?.unwrap();
            assert_eq!(
                found.raw.as_bytes(),
                original.as_bytes(),
                "first-seen raw bytes were re-encoded"
            );
            assert_eq!(found.written_at, 123);
            assert_eq!(tx.newest_entry("lineage")?.unwrap(), found);
            assert_eq!(tx.full_entry_snapshot("lineage")?.entries, [found]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn page_reads_only_returned_rows_and_bytes_with_indexed_plans() {
    let (_, store) = fixture();
    let rows = seed(&store, 2048);
    store.snapshot("session", |tx| {
        // Warm the same query, then count actual body extraction on the real page.
        tx.entry_page("lineage", PageFrom::Range(700), 100, MAX_ENTRY_BYTES)?;
        take_visits();
        let page = tx.entry_page("lineage", PageFrom::Range(700), 100, MAX_ENTRY_BYTES)?;
        assert_eq!(page.catalog.entry_count, 2048);
        assert_eq!(page.entries.len(), 100);
        for (offset, entry) in page.entries.iter().enumerate() {
            assert_eq!(entry.ordinal, (700 + offset) as u64);
            assert_eq!(entry.raw, rows[700 + offset]);
        }
        let visits = take_visits();
        assert_eq!(visits.body_rows, 100, "page visited an unserved transcript entry");
        assert_eq!(visits.body_bytes, rows[700..800].iter().map(String::len).sum::<usize>());
        assert_eq!(visits.written_rows, 0);
        assert_eq!(visits.written_bytes, 0);
        assert_eq!(visits.rebuild_rows, 0);
        assert!(visits.vm_steps < 5000, "page scanned a prefix: {visits:?}");
        for sql in [RANGE, TAIL] {
            let plans: Vec<String> = tx.tx.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                .query_map(params!["session", "lineage", 700, 100], |r| r.get(3))?.collect::<rusqlite::Result<_>>()?;
            assert!(plans.iter().any(|p| p.contains("SEARCH harness_runner_entry USING PRIMARY KEY") && p.contains("ordinal>?")), "{plans:?}");
            assert!(!plans.iter().any(|p| p.contains("SCAN ") || p.contains("TEMP B-TREE")), "{plans:?}");
        }
        let plan: String = tx.tx.query_row("EXPLAIN QUERY PLAN SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3", params!["session", "lineage", "msg_700"], |r| r.get(3))?;
        assert!(plan.contains("harness_runner_entry_mid"), "{plan}");
        take_visits();
        let capped = tx.entry_page("lineage", PageFrom::AfterMid("msg_699"), 500, rows[700].len() + rows[701].len())?;
        assert_eq!(capped.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(), [700, 701]);
        let visits = take_visits();
        assert_eq!(visits.body_rows, 2, "byte cap materialized lookahead bodies");
        assert_eq!(visits.body_bytes, rows[700].len() + rows[701].len());
        let tail = tx.entry_page("lineage", PageFrom::Tail, 500, rows[2047].len())?;
        assert_eq!(tail.entries.len(), 1);
        assert_eq!(tail.entries[0].ordinal, 2047);
        let visits = take_visits();
        assert_eq!(visits.body_rows, 1);
        assert_eq!(visits.body_bytes, rows[2047].len());
        Ok(())
    }).unwrap();
}

#[test]
fn range_after_mid_tail_and_byte_cap_return_exact_results() {
    let (_, store) = fixture();
    let rows = seed(&store, 1000);
    store
        .snapshot("session", |tx| {
            take_visits();
            let cap = rows[700].len() + rows[701].len();
            let page = tx.entry_page("lineage", PageFrom::AfterMid("msg_699"), 100, cap)?;
            assert_eq!(
                page.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(),
                [700, 701]
            );
            let tail = tx.entry_page("lineage", PageFrom::Tail, 3, MAX_ENTRY_BYTES)?;
            assert_eq!(
                tail.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(),
                [997, 998, 999]
            );
            assert_eq!(tail.entries[2].raw, rows[999]);
            let cap = rows[999].len();
            let tail = tx.entry_page("lineage", PageFrom::Tail, 50, cap)?;
            assert_eq!(tail.entries.len(), 1);
            assert_eq!(tail.entries[0].ordinal, 999);
            assert!(tx
                .entry_page("lineage", PageFrom::Range(0), 10, 10)
                .unwrap_err()
                .to_string()
                .contains("reply_too_large"));
            assert!(tx
                .entry_page("lineage", PageFrom::AfterMid("absent"), 10, cap)
                .is_err());
            assert!(tx
                .entry_page("lineage", PageFrom::Range(1000), 10, cap)?
                .entries
                .is_empty());
            assert!(tx
                .entry_page("lineage", PageFrom::Tail, 0, cap)?
                .entries
                .is_empty());
            let snapshot = tx.full_entry_snapshot("lineage")?;
            assert_eq!(snapshot.entries.len(), 1000);
            assert_eq!(snapshot.entries[700].raw, rows[700]);
            Ok(())
        })
        .unwrap();
}

#[test]
fn page_catalog_active_lineage_and_summary_share_one_snapshot() {
    let (path, db) = database("entry-snapshot");
    let reader = Store::open(db).unwrap();
    let original = raw("old", 100);
    reader.write("session", |tx| {
        tx.create_lineage("old")?;
        tx.append_entries("old", &[input("old", &original)], SourceCheckpoint::default())?;
        tx.tx.execute("INSERT INTO harness_runner_session VALUES ('session','{\"lineage\":\"old\",\"history\":[]}',1)", [])?;
        // The append above already wrote this run's summary row; mark it so the snapshot
        // can tell it from the concurrent writer's change.
        assert_eq!(tx.tx.execute("UPDATE harness_runner_run_summary SET state='old-state' WHERE session_ref='session' AND lineage='old' AND run_id='run'", [])?, 1);
        Ok(())
    }).unwrap();
    // The managed store leases its identity exclusively. A second SQLite connection
    // simulates an independent commit while the leased reader holds its snapshot.
    let mut writer = rusqlite::Connection::open(&path).unwrap();
    reader.snapshot("session", |tx| {
        let before: serde_json::Value = tx.session()?.unwrap();
        assert_eq!(before["lineage"], "old");
        let write_tx = writer.transaction()?;
        {
                let tx = Tx::detached(&write_tx, "session");
            tx.create_lineage("new")?;
            tx.append_entries("new", &[input("new", &raw("new", 200))], SourceCheckpoint::default())?;
            tx.tx.execute("UPDATE harness_runner_session SET record='{\"lineage\":\"new\",\"history\":[]}'", [])?;
            tx.tx.execute("UPDATE harness_runner_run_summary SET state='changed' WHERE lineage='old'", [])?;
        }
        write_tx.commit()?;
        let page = tx.entry_page("old", PageFrom::Range(0), 100, MAX_ENTRY_BYTES)?;
        assert_eq!(page.catalog.lineage, "old");
        assert_eq!(page.catalog.entry_count, 1);
        assert_eq!(page.entries[0].raw, original);
        assert_eq!(tx.session::<serde_json::Value>()?.unwrap()["lineage"], "old");
        assert_eq!(tx.tx.query_row("SELECT state FROM harness_runner_run_summary WHERE lineage='old'", [], |r| r.get::<_, String>(0))?, "old-state");
        Ok(())
    }).unwrap();
    reader
        .snapshot("session", |tx| {
            assert_eq!(
                tx.session::<serde_json::Value>()?.unwrap()["lineage"],
                "new"
            );
            assert_eq!(
                tx.entry_page("new", PageFrom::Tail, 1, MAX_ENTRY_BYTES)?
                    .entries[0]
                    .mid,
                "new"
            );
            Ok(())
        })
        .unwrap();
}

#[test]
#[ignore = "175,000 synthetic entries (~1.95 GB); explicit Linux capacity and resource measurement"]
fn stores_175000_entries_beyond_single_value_limit_and_pages() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("capacity.sqlite");
    let db = open_db(&path);
    let store = Store::open(db.clone()).unwrap();
    store
        .write("session", |tx| tx.create_lineage("lineage"))
        .unwrap();
    let start = std::time::Instant::now();
    let mut raw_bytes = 0usize;
    for base in (0..175_000).step_by(100) {
        let mids: Vec<_> = (base..base + 100).map(|n| format!("msg_{n:06}")).collect();
        let rows: Vec<_> = (base..base+100).zip(&mids).map(|(n, mid)| {
            let size = match n % 100 { 0..=59 => 512, 60..=89 => 4096, 90..=98 => 32768, _ => 600_000 };
            // Include the completed-tool long tail, not just large uniform text rows.
            if n % 100 >= 90 {
                serde_json::json!({"info":{"id":mid,"sessionID":"native","role":"assistant","parentID":"parent","providerID":"fake","modelID":"synthetic","finish":"tool-calls","time":{"created":1,"completed":2},"tokens":{"input":1,"output":1}},
                    "parts":[{"id":format!("part_{mid}"),"type":"tool","callID":format!("call_{mid}"),"tool":"synthetic","state":{"status":"completed","input":{"path":"synthetic"},"output":synthetic_payload(size),"time":{"start":1,"end":2}}}]}).to_string()
            } else { raw_text(mid, &synthetic_payload(size)) }
        }).collect();
        raw_bytes += rows.iter().map(String::len).sum::<usize>();
        store
            .write("session", |tx| {
                let inputs: Vec<_> = mids
                    .iter()
                    .zip(&rows)
                    .map(|(mid, row)| input(mid, row))
                    .collect();
                assert_eq!(
                    tx.append_entries("lineage", &inputs, SourceCheckpoint::default())?,
                    (base + 100) as u64
                );
                Ok(())
            })
            .unwrap();
    }
    let seed_ms = start.elapsed().as_millis();
    assert!(
        raw_bytes > 1_900_000_000 && raw_bytes < 2_050_000_000,
        "{raw_bytes}"
    );
    let page_start = std::time::Instant::now();
    store
        .snapshot("session", |tx| {
            take_visits();
            let page = tx.entry_page("lineage", PageFrom::Range(170_000), 100, MAX_ENTRY_BYTES)?;
            assert_eq!(page.catalog.entry_count, 175_000);
            assert_eq!(page.entries.len(), 100);
            assert_eq!(page.entries[0].mid, "msg_170000");
            assert_eq!(page.entries[99].mid, "msg_170099");
            let tool: serde_json::Value = serde_json::from_str(&page.entries[99].raw).unwrap();
            assert_eq!(
                tool["parts"][0]["state"]["output"],
                synthetic_payload(600_000)
            );
            let visits = take_visits();
            assert_eq!(visits.body_rows, 100);
            assert_eq!(
                visits.body_bytes,
                page.entries.iter().map(|e| e.raw.len()).sum::<usize>()
            );
            assert!(visits.vm_steps < 5000, "{visits:?}");
            assert_eq!(tx.newest_entry("lineage")?.unwrap().mid, "msg_174999");
            println!("CAPACITY visits={visits:?}");
            Ok(())
        })
        .unwrap();
    let page_ms = page_start.elapsed().as_millis();
    let disk = [
        path.clone(),
        PathBuf::from(format!("{}-wal", path.display())),
        PathBuf::from(format!("{}-shm", path.display())),
    ]
    .iter()
    .filter_map(|p| std::fs::metadata(p).ok())
    .map(|m| m.len())
    .sum::<u64>();
    let peak = std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .unwrap()
        .to_owned();
    println!("CAPACITY rows=175000 raw_bytes={raw_bytes} seed_ms={seed_ms} page_ms={page_ms} disk_bytes={disk} {peak}");
    drop(store);
    drop(db);
}

fn synthetic_payload(size: usize) -> String {
    // Escaped newlines reproduce the design's ~1.95 GB encoded-byte scale while
    // preserving its 512/4096/32768/600000-byte unencoded payload distribution.
    let mut text = "xxxxxxxxxxxxxxxxxxxxxxxx\n".repeat(size.div_ceil(25));
    text.truncate(size);
    text
}

/// A raw assistant step reporting `input` uncached input tokens.
fn step_raw(mid: &str, input: u64) -> String {
    serde_json::json!({"info":{"id":mid,"role":"assistant","parentID":"parent","providerID":"p","modelID":"m",
        "time":{"created":1,"completed":2},"finish":"stop","tokens":{"input":input,"output":0,"reasoning":0,"cache":{"read":0,"write":0}}},
        "parts":[{"id":format!("part_{mid}"),"type":"text","text":"t"}]})
    .to_string()
}

fn append_steps(store: &Store, lineage: &str, steps: &[(&str, u64)]) {
    let raws: Vec<_> = steps
        .iter()
        .map(|(mid, input)| step_raw(mid, *input))
        .collect();
    store
        .write("session", |tx| {
            for ((mid, _), raw) in steps.iter().zip(&raws) {
                tx.append_entries(lineage, &[input(mid, raw)], SourceCheckpoint::default())?;
            }
            Ok(())
        })
        .unwrap();
}

fn facts(store: &Store, lineage: &str) -> super::super::projections::RunFacts {
    store
        .snapshot("session", |tx| tx.run_facts(lineage, "run"))
        .unwrap()
        .expect("the run has a summary")
}

#[test]
fn a_replayed_fold_never_counts_an_entry_twice() {
    let (_, store) = fixture();
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    let once = facts(&store, "lineage");
    assert_eq!(
        (once.usage.steps, once.usage.input_tokens, once.through),
        (2, Some(7), Some(1))
    );
    // Fold the same appended entry again, as a retried projection would.
    let raw = step_raw("b", 4);
    store
        .write("session", |tx| {
            tx.project_appended("lineage", 1, &[input("b", &raw)])
        })
        .unwrap();
    assert_eq!(
        facts(&store, "lineage"),
        once,
        "a replayed fold counted an entry twice"
    );
}

#[test]
fn copied_lineage_keeps_its_run_summaries() {
    let (_, store) = fixture();
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    store
        .write("session", |tx| tx.copy_lineage("lineage", "moved"))
        .unwrap();
    assert_eq!(facts(&store, "moved"), facts(&store, "lineage"));
    // The copy goes on folding from where the original stopped.
    append_steps(&store, "moved", &[("c", 5)]);
    assert_eq!(facts(&store, "moved").usage.input_tokens, Some(12));
}

/// Delete every run summary row and reset each lineage's projection checkpoint, which is
/// how a store written before run summaries were added looks.
fn forget_summaries(db: &SqliteStore) {
    db.with_conn(|c| {
        c.execute_batch("DELETE FROM harness_runner_run_summary; UPDATE harness_runner_lineage SET projection_through=NULL;")
    })
    .unwrap();
}

#[test]
fn entries_stored_without_summaries_get_them_when_the_store_opens() {
    let (path, db) = database("entry-projection-open");
    let store = Store::open(db.clone()).unwrap();
    store
        .write("session", |tx| tx.create_lineage("lineage"))
        .unwrap();
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    let expected = facts(&store, "lineage");
    forget_summaries(&db);
    drop(store);
    drop(db);
    let reopened = Store::open(open_db(&path)).unwrap();
    assert_eq!(facts(&reopened, "lineage"), expected);
}

#[test]
fn an_append_after_lost_summaries_rebuilds_them_first() {
    let (db, store) = fixture();
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    forget_summaries(&db);
    append_steps(&store, "lineage", &[("c", 5)]);
    let rebuilt = facts(&store, "lineage");
    assert_eq!(
        (rebuilt.usage.steps, rebuilt.usage.input_tokens),
        (3, Some(12))
    );
}

/// Entries with each compaction fact: a user naming its model, an assistant with a
/// measured request, a provider overflow refusal and plain text.
fn fact_rows() -> Vec<(String, String)> {
    let rows = [
        serde_json::json!({"info": {"id": "u", "role": "user", "agent": "build", "model": {"providerID": "p", "modelID": "m"}}, "parts": [{"type": "text", "text": "héllo"}]}),
        serde_json::json!({"info": {"id": "a", "role": "assistant", "finish": "stop", "path": {"cwd": "/"}, "tokens": {"input": 9, "output": 2, "reasoning": 0, "cache": {"read": 1, "write": 0}}}, "parts": [{"type": "text", "text": "abc"}]}),
        serde_json::json!({"info": {"id": "o", "role": "assistant", "error": {"name": "ContextOverflowError", "data": {"message": "300 tokens > 200 maximum"}}}, "parts": []}),
        serde_json::json!({"info": {"id": "t", "role": "assistant", "finish": "tool-calls"}, "parts": [{"type": "text", "text": "z"}]}),
    ];
    rows.iter()
        .map(|row| {
            (
                row["info"]["id"].as_str().unwrap().to_owned(),
                row.to_string(),
            )
        })
        .collect()
}

fn append_fact_rows(store: &Store) {
    let rows = fact_rows();
    store
        .write("session", |tx| {
            for (mid, raw) in &rows {
                tx.append_entries("lineage", &[input(mid, raw)], SourceCheckpoint::default())?;
            }
            Ok(())
        })
        .unwrap();
}

/// The facts the complete-list functions give for the first `count` rows.
fn expected_facts(count: usize) -> crate::compaction::source::LineageFacts {
    use crate::compaction::source::{EntrySource, FullSlice};
    let entries = fact_rows()
        .into_iter()
        .take(count)
        .enumerate()
        .map(|(n, (_, raw))| (n as u64, serde_json::from_str(&raw).unwrap()))
        .collect();
    FullSlice::new(entries).facts(count as u64).unwrap()
}

#[test]
fn appended_entries_answer_compaction_facts_for_every_prefix() {
    let (_, store) = fixture();
    append_fact_rows(&store);
    for count in 0..=4u64 {
        let stored = store
            .snapshot("session", |tx| tx.compaction_facts("lineage", count))
            .unwrap();
        assert_eq!(stored.facts, expected_facts(count as usize), "{count}");
    }
    assert_eq!(stored_shapes(&store), expected_shapes());
    // Only messages below the count asked for are found.
    let below = store
        .snapshot("session", |tx| tx.part_shapes_of("lineage", &["u", "t"], 2))
        .unwrap();
    assert_eq!(below.len(), 1);
    assert_eq!(below[0].0, "u");
}

#[test]
fn entries_stored_without_compaction_facts_get_them_when_the_store_opens() {
    let (path, db) = database("entry-compaction-facts-open");
    let store = Store::open(db.clone()).unwrap();
    store
        .write("session", |tx| tx.create_lineage("lineage"))
        .unwrap();
    append_fact_rows(&store);
    db.with_conn(|c| c.execute_batch("DELETE FROM harness_runner_entry_fact"))
        .unwrap();
    drop(store);
    drop(db);
    let reopened = Store::open(open_db(&path)).unwrap();
    let stored = reopened
        .snapshot("session", |tx| tx.compaction_facts("lineage", 4))
        .unwrap();
    assert_eq!(stored.facts, expected_facts(4));
    assert_eq!(stored_shapes(&reopened), expected_shapes());
}

/// Every fact row's part shapes, found by message id.
fn stored_shapes(store: &Store) -> Vec<(String, u64, crate::compaction::opencode::PartShapes)> {
    let rows = fact_rows();
    let mids: Vec<&str> = rows.iter().map(|(mid, _)| mid.as_str()).collect();
    let mut found = store
        .snapshot("session", |tx| tx.part_shapes_of("lineage", &mids, 4))
        .unwrap();
    found.sort_by_key(|(_, ordinal, _)| *ordinal);
    found
}

fn expected_shapes() -> Vec<(String, u64, crate::compaction::opencode::PartShapes)> {
    fact_rows()
        .into_iter()
        .enumerate()
        .map(|(n, (mid, raw))| {
            let message = serde_json::from_str(&raw).unwrap();
            (
                mid,
                n as u64,
                crate::compaction::opencode::part_shapes(&message),
            )
        })
        .collect()
}

/// The stored descriptor record of `lineage`'s entry at `ordinal`, as JSON for comparison.
fn record(store: &Store, lineage: &str, ordinal: u64) -> Option<serde_json::Value> {
    store
        .snapshot("session", |tx| {
            tx.described_entry(
                crate::runner::store::entry_codec::for_profile(
                    crate::compaction::SERIALIZER_PROFILE,
                )?,
                lineage,
                ordinal,
                true,
            )
        })
        .unwrap()
        .map(|found| {
            serde_json::json!({"digest": found.digest, "parts": found.parts,
                "base": found.described.base, "optional": found.described.optional})
        })
}

#[test]
fn an_appended_entry_stores_its_descriptor_record_without_a_copy_of_the_message() {
    let (_, store) = fixture();
    append_steps(&store, "lineage", &[("a", 3)]);
    // The record keeps digests and payload references only, never the described
    // message: this small message has no payload to reference.
    let payloads: String = store
        .snapshot("session", |tx| {
            tx.tx.query_row(
                "SELECT payloads FROM harness_runner_entry_media WHERE lineage='lineage' AND ordinal=0",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(payloads, "[]");
    take_visits();
    let found = record(&store, "lineage", 0).expect("intake stores the record");
    let visits = take_visits();
    let inline: serde_json::Value = serde_json::from_str(&step_raw("a", 3)).unwrap();
    assert_eq!(
        found["digest"],
        cortexkit_role_llm_runner::content_digest::content_digest(&inline)
    );
    // Reading rebuilds the described message from the message itself.
    assert_eq!(found["base"], inline);
    assert_eq!((visits.body_rows, visits.media_rows), (1, 1));
}

#[test]
fn copied_lineage_keeps_its_descriptor_records() {
    let (_, store) = fixture();
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    store
        .write("session", |tx| tx.copy_lineage("lineage", "moved"))
        .unwrap();
    for ordinal in 0..2 {
        assert!(
            record(&store, "moved", ordinal).is_some(),
            "entry {ordinal}"
        );
        assert_eq!(
            record(&store, "moved", ordinal),
            record(&store, "lineage", ordinal)
        );
    }
}

/// The stored lineage decides which turns have completed, and which completed
/// reasoning the request still carries forward, from the fact rows alone; after every
/// append it must answer as the complete-list functions do. The script covers a steer
/// and a prompt queued while busy (both join the running run), a run that answers in
/// text, a run aborted mid tool call, and a delivered send.
#[test]
fn stored_turns_answer_as_the_complete_list_does() {
    use crate::runner::compaction_source::StoredLineage;
    use thalamus_runner_core::compaction::Source;
    let user = |id: &str, model: &str| serde_json::json!({"info":{"id":id,"role":"user","model":{"providerID":"anthropic","modelID":model}},"parts":[{"type":"text","text":"go"}]});
    let step = |id: &str, finish: &str| {
        serde_json::json!({"info":{"id":id,"role":"assistant","finish":finish},"parts":[
            {"type":"reasoning","text":"t","metadata":{"anthropic":{"signature":"s"}}},
            {"type":"tool","callID":format!("call_{id}"),"tool":"read","state":{"status":"completed","input":{},"output":"o"}}]})
    };
    let aborted = serde_json::json!({"info":{"id":"x","role":"assistant","error":{"name":"MessageAbortedError","data":{"message":"Aborted"}}},"parts":[
        {"type":"reasoning","text":"t","metadata":{"anthropic":{"signature":"s"}}},
        {"type":"tool","callID":"call_x","tool":"read","state":{"status":"error","input":{},"error":"Tool execution aborted","metadata":{"interrupted":true}}}]});
    let answer = serde_json::json!({"info":{"id":"done","role":"assistant","finish":"stop"},"parts":[
        {"type":"reasoning","text":"t","metadata":{"anthropic":{"signature":"s"}}},{"type":"text","text":"ok"}]});
    let delivered = serde_json::json!({"info":{"id":"send","role":"user","thalamus_delivery":{"send_id":"s","mode":"tool_result","call_key":"call_b"}},"parts":[{"type":"text","text":"note"}]});
    let mut script = Vec::new();
    for model in ["claude-opus-5-5", "claude-opus-4-5"] {
        script.extend([
            user(&format!("u-{model}"), model),
            step(&format!("a-{model}"), "tool-calls"),
            user(&format!("steer-{model}"), model),
            step(&format!("b-{model}"), "tool-calls"),
            delivered.clone(),
            user(&format!("queued-{model}"), model),
            answer.clone(),
            user(&format!("next-{model}"), model),
            aborted.clone(),
            user(&format!("after-{model}"), model),
        ]);
    }
    let (_, store) = fixture();
    let mut entries = Vec::new();
    for (ordinal, message) in script.into_iter().enumerate() {
        let mid = format!("{}-{ordinal}", message["info"]["id"].as_str().unwrap());
        let mut message = message;
        message["info"]["id"] = serde_json::json!(mid);
        let raw = message.to_string();
        store
            .write("session", |tx| {
                tx.append_entries("lineage", &[input(&mid, &raw)], SourceCheckpoint::default())
            })
            .unwrap();
        entries.push((ordinal as u64, message));
        let stored = StoredLineage::open(&store, "session", "lineage").unwrap();
        let stored = stored.suffix(0).unwrap();
        let expected = crate::compaction::opencode::transcript(&entries, &[]);
        let turns = |t: &[thalamus_runner_core::compaction::Transcript]| {
            t.iter()
                .map(|e| (e.mid.clone(), e.completed_turn, e.keep_signed))
                .collect::<Vec<_>>()
        };
        assert_eq!(turns(&stored), turns(&expected), "after {mid}");
    }
    // The script ends with a prompt after a run aborted under an unlisted model, so the
    // comparison above covered reasoning that must be kept as sent.
    let last = crate::compaction::opencode::transcript(&entries, &[]);
    assert!(last.iter().any(|e| e.keep_signed));
}
