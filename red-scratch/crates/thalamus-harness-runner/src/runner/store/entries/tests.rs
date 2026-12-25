use super::*;
use crate::runner::store::Store;
use crate::sqlite_integer::{read_u64, sql_i64};
use crate::StoreAssembly;
use cortexkit_store::{Migration, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_harness::ledger::{self, HARNESS_LEDGER_NAMESPACE, MIGRATIONS, MIGRATION_VERSION};

impl Tx<'_> {
    fn entry_page(
        &self,
        lineage: &str,
        start: u64,
        limit: usize,
        max_bytes: usize,
    ) -> rusqlite::Result<Page> {
        let Page { catalog, entries } = self.entry_page_index(lineage, start, limit, max_bytes)?;
        Ok(Page {
            catalog,
            entries: self.hydrate(entries)?,
        })
    }

    fn full_entry_snapshot(&self, lineage: &str) -> rusqlite::Result<Page> {
        let Page { catalog, entries } = self.full_entry_index(lineage)?;
        Ok(Page {
            catalog,
            entries: self.hydrate(entries)?,
        })
    }

    fn newest_entry(&self, lineage: &str) -> rusqlite::Result<Option<Entry>> {
        let catalog = self.entry_catalog(lineage)?;
        if catalog.end == catalog.first_ordinal {
            return Ok(None);
        }
        let page = self.entry_page(lineage, catalog.end - 1, 1, MAX_ENTRY_BYTES)?;
        Ok(page.entries.into_iter().next())
    }
}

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
    serde_json::json!({"id":mid,"type":"assistant","time":{"created":100,"completed":101},
        "finish":"stop","content":[{"type":"text","text":text}]})
    .to_string()
}

#[test]
fn intake_uses_the_moved_checkpoint_after_the_fill_restored_positional_numbers() {
    use crate::neutral::store::{CompactionStore, Stored as CompactionState};
    use crate::neutral::views::{Moved, Views};
    use crate::runner::store::message_numbers::Stored;
    use crate::runner::store::number_fill::Next;

    for moved in [false, true] {
        let (db, store) = fixture();
        let compaction = CompactionStore::open(db).unwrap();
        if moved {
            compaction
                .put(
                    "session",
                    &CompactionState {
                        views: Arc::new(Views {
                            moved: Some(Moved {
                                through: "cut".into(),
                                checkpoint: 10_000,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let append = |tx: &Tx<'_>, mid: &str| {
            tx.append_entries(
                "lineage",
                &[input(mid, &raw_text(mid, mid))],
                SourceCheckpoint::default(),
            )
        };
        store
            .write("session", |tx| {
                tx.put_session(&serde_json::json!({"lineage":"lineage"}), 1)?;
                append(tx, "first")?;
                append(tx, "cut")?;
                if moved {
                    assert_eq!(tx.forget_message_numbers("cut")?, 1);
                    let next = tx.number_fill_next("lineage", Some(("cut", 10_000)))?;
                    assert!(matches!(
                        next,
                        Next::Up {
                            from: 2,
                            through: 2,
                            after: 1
                        }
                    ));
                    assert!(tx.put_numbers_up("lineage", 1, &[(2, "cut".into(), Some((2, 2)))])?);
                }
                append(tx, "later")?;
                let next = if moved { 10_001 } else { 3 };
                assert_eq!(
                    tx.message_numbers(&["first", "cut", "later"])?,
                    vec![
                        Stored::Row(Some((1, 1))),
                        Stored::Row(Some((2, 2))),
                        Stored::Row(Some((next, next))),
                    ]
                );
                Ok(())
            })
            .unwrap();
    }
}
/// A moved chat whose message kept after the move's cut is numbered at the checkpoint
/// itself: the fill's check finds the window's first number one below what the checkpoint
/// predicts, with nothing walked below to mark unknown. The fill must finish, not report
/// the same miss at every step (that kept a core busy and held every other session's fill
/// behind it).
#[test]
fn a_moved_window_numbered_at_its_checkpoint_finishes_its_fill() {
    use crate::neutral::store::{CompactionStore, Stored as CompactionState};
    use crate::neutral::views::{Moved, Views};
    use crate::runner::store::number_fill::Next;

    let (db, store) = fixture();
    let compaction = CompactionStore::open(db).unwrap();
    compaction
        .put(
            "session",
            &CompactionState {
                views: Arc::new(Views {
                    moved: Some(Moved {
                        through: "cut".into(),
                        checkpoint: 10_000,
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
    store
        .write("session", |tx| {
            tx.put_session(&serde_json::json!({"lineage":"lineage"}), 1)?;
            for mid in ["first", "cut", "newest"] {
                tx.append_entries(
                    "lineage",
                    &[input(mid, &raw_text(mid, mid))],
                    SourceCheckpoint::default(),
                )?;
            }
            tx.tx.execute(
                "UPDATE harness_runner_message_numbers SET low=10000, high=10000
                 WHERE session_ref='session' AND mid='newest'",
                [],
            )?;
            for _ in 0..3 {
                let next = tx.number_fill_next("lineage", Some(("cut", 10_000)))?;
                assert!(
                    !matches!(next, Next::Unfillable { .. }),
                    "the fill reported the same miss again"
                );
                if matches!(next, Next::Filled) {
                    return Ok(());
                }
            }
            panic!("the fill did not finish");
        })
        .unwrap();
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
                count as u64 + 1
            );
            Ok(())
        })
        .unwrap();
    rows
}

#[test]
fn the_newest_host_message_is_read_per_session_and_line_and_skips_runner_entries() {
    let (_, store) = fixture();
    let append = |session: &str, line: &str, rows: &[(&str, &str, &str)]| {
        store
            .write(session, |tx| {
                tx.create_lineage(line)?;
                for &(mid, role, origin) in rows {
                    let raw = serde_json::json!({
                        "id": mid, "type": role, "content": [{"type":"text", "text":mid}]
                    })
                    .to_string();
                    tx.append_entries(
                        line,
                        &[EntryInput {
                            role,
                            origin,
                            ..input(mid, &raw)
                        }],
                        SourceCheckpoint::default(),
                    )?;
                }
                Ok(())
            })
            .unwrap();
    };
    append("session", "lineage", &[("base", "assistant", "host")]);
    // Neither another line of this session nor the same line name in another
    // session can make the base stale.
    for (session, line) in [("session", "other-line"), ("other-session", "lineage")] {
        append(
            session,
            line,
            &[
                ("other-1", "assistant", "host"),
                ("other-2", "assistant", "host"),
            ],
        );
    }
    let newest =
        |session: &str, line: &str| store.read(session, |tx| tx.newest_host_mid(line)).unwrap();
    assert_eq!(newest("session", "lineage").as_deref(), Some("base"));
    assert_eq!(newest("session", "other-line").as_deref(), Some("other-2"));
    assert_eq!(newest("session", "no-such-line"), None);
    // An entry the runner wrote itself is not one of the host's messages.
    append(
        "session",
        "lineage",
        &[("user", "user", "host"), ("runner", "assistant", "runner")],
    );
    assert_eq!(newest("session", "lineage").as_deref(), Some("user"));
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
                assert_eq!(tx.entry_catalog("lineage")?.end, 1);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn schema_ahead_and_rollback_floor_still_refuse() {
    let (_, db) = database("entry-ahead");
    ledger::migrate(&db).unwrap();
    assert!(db
        .migrate(HARNESS_LEDGER_NAMESPACE, &[])
        .unwrap()
        .store_ahead());
    let mut ahead = MIGRATIONS.to_vec();
    ahead.push(Migration {
        version: MIGRATION_VERSION + 1,
        statements: "CREATE TABLE future_runner(value TEXT);",
    });
    db.migrate(HARNESS_LEDGER_NAMESPACE, &ahead).unwrap();
    let error = ledger::migrate(&db).unwrap_err().to_string();
    assert!(error.contains("SchemaAhead"), "{error}");
    assert!(db
        .migrate(HARNESS_LEDGER_NAMESPACE, MIGRATIONS)
        .unwrap()
        .store_ahead());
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
            assert_eq!(snapshot.catalog.end, 1);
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
                2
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
            assert_eq!(catalog.end, 2);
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
                3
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
                [1, 2]
            );
            assert_eq!(snapshot.catalog.end, 3);
            assert_eq!(snapshot.catalog.host_count, 2);
            assert_eq!(tx.newest_entry("lineage")?.unwrap().mid, "next");
            assert_eq!(tx.entry_ordinal("lineage", "first")?, Some(1));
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
        // must collide at ordinal 2, not skip to MAX(ordinal)+1 and hide the mismatch.
        tx.tx.execute("INSERT INTO harness_runner_entry SELECT session_ref,lineage,2,'conflict',written_at,role,parent_mid,origin,host_semantic_digest,entry_digest,run_id,delivered_as,anchor_mid,tag_rendered,raw_bytes,raw FROM harness_runner_entry WHERE ordinal=1", [])?;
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
            assert_eq!(snapshot.catalog.end, 2);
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
                3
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
            let page = tx.entry_page("lineage", 0, 2, MAX_ENTRY_BYTES)?;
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
    let original = " { \"content\": [{\"text\":\"\\u0061 / ü\", \"type\":\"text\"}], \"type\":\"assistant\", \"id\":\"first\", \"time\": {\"created\":1} } \n";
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
        tx.entry_page("lineage", 700, 100, MAX_ENTRY_BYTES)?;
        take_visits();
        let page = tx.entry_page("lineage", 700, 100, MAX_ENTRY_BYTES)?;
        assert_eq!(page.catalog.end, 2049);
        assert_eq!(page.entries.len(), 100);
        // Ordinal n holds row n - 1: a line's first entry takes ordinal 1.
        for (offset, entry) in page.entries.iter().enumerate() {
            assert_eq!(entry.ordinal, (700 + offset) as u64);
            assert_eq!(entry.raw, rows[699 + offset]);
        }
        let visits = take_visits();
        assert_eq!(visits.body_rows, 100, "page visited an unserved transcript entry");
        assert_eq!(visits.body_bytes, rows[699..799].iter().map(String::len).sum::<usize>());
        assert_eq!(visits.written_rows, 0);
        assert_eq!(visits.written_bytes, 0);
        assert_eq!(visits.rebuild_rows, 0);
        assert!(visits.vm_steps < 5000, "page scanned a prefix: {visits:?}");
        let plans: Vec<String> = tx.tx.prepare(&format!("EXPLAIN QUERY PLAN {RANGE}"))?
            .query_map(params!["session", "lineage", 700, 100], |r| r.get(3))?.collect::<rusqlite::Result<_>>()?;
        assert!(plans.iter().any(|p| p.contains("SEARCH harness_runner_entry USING PRIMARY KEY") && p.contains("ordinal>?")), "{plans:?}");
        assert!(!plans.iter().any(|p| p.contains("SCAN ") || p.contains("TEMP B-TREE")), "{plans:?}");
        let plan: String = tx.tx.query_row("EXPLAIN QUERY PLAN SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2 AND mid=?3", params!["session", "lineage", "msg_700"], |r| r.get(3))?;
        assert!(plan.contains("harness_runner_entry_mid"), "{plan}");
        take_visits();
        let capped = tx.entry_page("lineage", 701, 500, rows[700].len() + rows[701].len())?;
        assert_eq!(capped.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(), [701, 702]);
        let visits = take_visits();
        assert_eq!(visits.body_rows, 2, "byte cap materialized lookahead bodies");
        assert_eq!(visits.body_bytes, rows[700].len() + rows[701].len());
        let last = tx.entry_page("lineage", 2048, 500, rows[2047].len())?;
        assert_eq!(last.entries.len(), 1);
        assert_eq!(last.entries[0].ordinal, 2048);
        let visits = take_visits();
        assert_eq!(visits.body_rows, 1);
        assert_eq!(visits.body_bytes, rows[2047].len());
        Ok(())
    }).unwrap();
}

#[test]
fn entry_page_range_and_byte_cap_return_exact_results() {
    let (_, store) = fixture();
    let rows = seed(&store, 1000);
    store
        .snapshot("session", |tx| {
            take_visits();
            let cap = rows[700].len() + rows[701].len();
            let start = tx.entry_ordinal("lineage", "msg_699")?.unwrap() + 1;
            let page = tx.entry_page("lineage", start, 100, cap)?;
            assert_eq!(
                page.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(),
                [701, 702]
            );
            let last = tx.entry_page("lineage", 998, 3, MAX_ENTRY_BYTES)?;
            assert_eq!(
                last.entries.iter().map(|e| e.ordinal).collect::<Vec<_>>(),
                [998, 999, 1000]
            );
            assert_eq!(last.entries[2].raw, rows[999]);
            let cap = rows[999].len();
            let last = tx.entry_page("lineage", 1000, 50, cap)?;
            assert_eq!(last.entries.len(), 1);
            assert_eq!(last.entries[0].ordinal, 1000);
            assert!(tx
                .entry_page("lineage", 0, 10, 10)
                .unwrap_err()
                .to_string()
                .contains("reply_too_large"));
            assert_eq!(tx.entry_ordinal("lineage", "absent")?, None);
            assert!(tx.entry_page("lineage", 1001, 10, cap)?.entries.is_empty());
            assert!(tx.entry_page("lineage", 1, 0, cap)?.entries.is_empty());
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
        let page = tx.entry_page("old", 0, 100, MAX_ENTRY_BYTES)?;
        assert_eq!(page.catalog.lineage, "old");
        assert_eq!(page.catalog.end, 2);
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
                tx.entry_page("new", 0, 1, MAX_ENTRY_BYTES)?.entries[0].mid,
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
                serde_json::json!({"id":mid,"type":"assistant","model":{"providerID":"fake","id":"synthetic"},"finish":"tool-calls","time":{"created":1,"completed":2},"tokens":{"input":1,"output":1},
                    "content":[{"type":"tool","id":format!("call_{mid}"),"name":"synthetic","time":{"created":1,"ran":1,"completed":2},"state":{"status":"completed","input":{"path":"synthetic"},"content":[{"type":"text","text":synthetic_payload(size)}]}}]}).to_string()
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
                    (base + 101) as u64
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
            let page = tx.entry_page("lineage", 170_001, 100, MAX_ENTRY_BYTES)?;
            assert_eq!(page.catalog.end, 175_001);
            assert_eq!(page.entries.len(), 100);
            assert_eq!(page.entries[0].mid, "msg_170000");
            assert_eq!(page.entries[99].mid, "msg_170099");
            let tool: serde_json::Value = serde_json::from_str(&page.entries[99].raw).unwrap();
            assert_eq!(
                tool["content"][0]["state"]["content"][0]["text"],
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
    serde_json::json!({"id":mid,"type":"assistant","model":{"providerID":"p","id":"m"},
        "time":{"created":1,"completed":2},"finish":"stop","tokens":{"input":input,"output":0,"reasoning":0,"cache":{"read":0,"write":0}},
        "content":[{"type":"text","text":"t"}]})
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
        (2, Some(7), Some(2))
    );
    // Fold the same appended entry again, as a retried projection would.
    let raw = step_raw("b", 4);
    store
        .write("session", |tx| {
            tx.project_appended("lineage", 2, &[input("b", &raw)])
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

/// Record that session `session` is hosted by `harness`: a summary rebuilt from stored
/// entries reads them by that host's codec. Only the harness is recorded.
fn name_host(db: &SqliteStore, harness: &str) {
    db.with_conn(|c| {
        c.execute(
            "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES ('session',?1,0)",
            [serde_json::json!({ "harness": harness }).to_string()],
        )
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
    name_host(&db, crate::runner::host::OPENCODE2);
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
    name_host(&db, crate::runner::host::OPENCODE2);
    append_steps(&store, "lineage", &[("a", 3), ("b", 4)]);
    forget_summaries(&db);
    append_steps(&store, "lineage", &[("c", 5)]);
    let rebuilt = facts(&store, "lineage");
    assert_eq!(
        (rebuilt.usage.steps, rebuilt.usage.input_tokens),
        (3, Some(12))
    );
}

/// A Pi step, as Pi's journal stores it, that reported `input` uncached input tokens.
fn pi_step_raw(mid: &str, input: u64) -> String {
    serde_json::json!({"type":"message","id":mid,"parentId":null,
        "timestamp":"2026-01-01T00:00:00.000Z",
        "message":{"role":"assistant","provider":"p","model":"m","stopReason":"stop",
            "usage":{"input":input,"output":1,"cacheRead":0,"cacheWrite":0},
            "content":[{"type":"text","text":"t"}],"timestamp":1}})
    .to_string()
}

/// A summary rebuilt from a Pi session's stored entries reads each by Pi's own codec, so
/// its steps and their tokens count again, as they did when the entries were stored.
#[test]
fn a_pi_sessions_lost_summaries_are_rebuilt_from_its_own_entries() {
    let (db, store) = fixture();
    name_host(&db, crate::runner::host::PI);
    let append = |steps: &[(&str, u64)]| {
        store
            .write("session", |tx| {
                for (mid, tokens) in steps {
                    let raw = pi_step_raw(mid, *tokens);
                    tx.append_entries_as(
                        crate::compaction::PI_SERIALIZER_PROFILE,
                        "lineage",
                        &[input(mid, &raw)],
                        SourceCheckpoint::default(),
                    )?;
                }
                Ok(())
            })
            .unwrap();
    };
    append(&[("a", 3), ("b", 4)]);
    let stored = facts(&store, "lineage");
    assert_eq!(
        (stored.usage.steps, stored.usage.input_tokens),
        (2, Some(7))
    );
    forget_summaries(&db);
    append(&[("c", 5)]);
    let rebuilt = facts(&store, "lineage");
    assert_eq!(
        (
            rebuilt.usage.steps,
            rebuilt.usage.input_tokens,
            rebuilt.final_assistant
        ),
        (3, Some(12), Some(3))
    );
}

/// The stored descriptor record of `lineage`'s entry at `ordinal`, as JSON for comparison.
fn record(store: &Store, lineage: &str, ordinal: u64) -> Option<serde_json::Value> {
    store
        .snapshot("session", |tx| {
            tx.described_entry(
                crate::runner::store::entry_codec::for_profile(
                    crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                )?,
                lineage,
                ordinal,
                true,
                None,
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
                "SELECT payloads FROM harness_runner_entry_media WHERE lineage='lineage' AND ordinal=1",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(payloads, "[]");
    take_visits();
    let found = record(&store, "lineage", 1).expect("intake stores the record");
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
    for ordinal in 1..3 {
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

/// The host messages a restore's repair kept (`restore_calls`) stay until a reply of the
/// model's is stored past every one of them. An older reply stored again first, as a new
/// history line stores its host's messages again, and the kept message's own storing,
/// both leave them.
#[test]
fn kept_restore_messages_go_only_once_a_reply_is_stored_past_them() {
    let (_db, store) = fixture();
    store
        .write("session", |tx| {
            tx.keep_restore_messages(&["msg_lacked".into()], 1)
        })
        .unwrap();
    let guarded = |store: &Store| {
        store
            .snapshot("session", |tx| tx.restore_message_call("msg_lacked/call_1"))
            .unwrap()
    };
    let append = |store: &Store, mid: &str| {
        let raw = raw(mid, 10);
        store
            .write("session", |tx| {
                tx.append_entries("lineage", &[input(mid, &raw)], SourceCheckpoint::default())
                    .map(drop)
            })
            .unwrap();
    };
    assert!(guarded(&store));
    append(&store, "msg_older");
    assert!(
        guarded(&store),
        "an older reply stored first ended the guard"
    );
    append(&store, "msg_lacked");
    assert!(
        guarded(&store),
        "storing the lacked message itself ended the guard"
    );
    append(&store, "msg_later");
    assert!(
        !guarded(&store),
        "a reply stored past the lacked message left the guard"
    );
}

/// The entries the runner wrote itself on a line, up to an ordinal, are read from the
/// origin index alone, which holds only them for the query's origin: on a line of 50,000
/// entries and on one of 250,000, each with a body, the read walks the same three entries
/// and reads no body. The times, printed beside a scan of the whole line for comparison,
/// are reported by running this test with `--nocapture`.
#[test]
fn runner_written_entries_are_read_from_the_origin_index_alone() {
    for size in [50_000u64, 250_000] {
        let (_db, store) = fixture();
        let written = [10, size / 2, size - 5];
        store
            .write("session", |tx| {
                tx.tx.execute(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1)
                     INSERT INTO harness_runner_entry (session_ref,lineage,ordinal,mid,written_at,
                         role,origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes,raw)
                     SELECT 'session','lineage',i,'msg_'||i,i,'user',
                         CASE WHEN i IN (?2,?3,?4) THEN 'runner' ELSE 'host' END,
                         's','d',0,400,substr(hex(zeroblob(200)),1,400) FROM n",
                    params![
                        sql_i64(size)?,
                        sql_i64(written[0])?,
                        sql_i64(written[1])?,
                        sql_i64(written[2])?
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        store
            .snapshot("session", |tx| {
                let plans: Vec<String> = tx
                    .tx
                    .prepare(&format!("EXPLAIN QUERY PLAN {RUNNER_WRITTEN}"))?
                    .query_map(params!["session", "lineage", sql_i64(size)?], |r| r.get(3))?
                    .collect::<rusqlite::Result<_>>()?;
                assert!(
                    plans.iter().any(|plan| plan
                        .contains("USING COVERING INDEX harness_runner_entry_origin_order")),
                    "{plans:?}"
                );
                assert!(
                    !plans
                        .iter()
                        .any(|plan| plan.contains("SCAN ") || plan.contains("TEMP B-TREE")),
                    "{plans:?}"
                );
                assert_eq!(tx.runner_written_through("lineage", size)?, written);
                assert_eq!(
                    tx.runner_written_through("lineage", size / 2)?,
                    written[..2]
                );
                const READS: u32 = 200;
                let started = std::time::Instant::now();
                for _ in 0..READS {
                    std::hint::black_box(tx.runner_written_through("lineage", size)?);
                }
                let indexed = started.elapsed() / READS;
                let started = std::time::Instant::now();
                let scanned: u64 = tx.tx.query_row(
                    "SELECT count(*) FROM harness_runner_entry
                     WHERE session_ref=?1 AND lineage=?2 AND ordinal<=?3 AND +origin='runner'",
                    params!["session", "lineage", sql_i64(size)?],
                    |r| read_u64(r, 0),
                )?;
                let scan = started.elapsed();
                assert_eq!(scanned, 3);
                let held: u64 = tx.tx.query_row(
                    "SELECT count(*) FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2",
                    params!["session", "lineage"],
                    |r| read_u64(r, 0),
                )?;
                assert_eq!(held, size, "the line holds every entry");
                eprintln!(
                    "a line of {size} entries: the runner-written entries read in {indexed:?} \
                     from the origin index; a scan of the line takes {scan:?}"
                );
                Ok(())
            })
            .unwrap();
    }
}
