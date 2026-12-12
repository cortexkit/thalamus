use super::*;
use crate::sqlite_integer::sql_i64;
use crate::StoreAssembly;
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(crate) const S: &str = "session";
pub(crate) const CURRENT: &str = "lin_g2_current";
pub(crate) const DEAD_LINE: &str = "lin_g1_dead";

/// Tables that name a line but are kept when it is deleted: each is keyed by session,
/// or holds evidence about a retired lifetime that outlives the line.
///
/// `harness_runner_number_fill` holds one row per session, saying how far the fill of
/// old part numbers got and on which line. A row naming a line the session has left is
/// never used: its readers take it only when it names the session's current line, and
/// the fill's next step on the new line overwrites it.
const KEPT: &[&str] = &[
    "harness_runner_tombstone",
    "harness_runner_cleanup",
    "harness_runner_system",
    "harness_runner_window_view",
    "harness_runner_number_fill",
];

fn open_db(path: &Path) -> Arc<SqliteStore> {
    Arc::new(
        crate::removals::open(&StorageDescriptor {
            module_id: "dead-lines-tests".into(),
            storage_namespace: "dead-lines-tests".into(),
            isolation: Isolation::Module,
            backend: StorageBackend::Sqlite {
                path: path.display().to_string(),
            },
        })
        .unwrap(),
    )
}

fn database(name: &str) -> (PathBuf, Arc<SqliteStore>, Store) {
    let path = crate::tests::scratch::scratch(name).join("store.db");
    let db = open_db(&path);
    let store = Store::open(db.clone()).unwrap();
    (path, db, store)
}

/// Record session `session` with `record` as its record row.
pub(crate) fn session(db: &SqliteStore, session: &str, record: Value) {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,0)
             ON CONFLICT(session_ref) DO UPDATE SET record=excluded.record",
            params![session, record.to_string()],
        )
    })
    .unwrap();
}

/// Store line `lineage` of `session` with `entries` entries (ordinals 1 on), each with a
/// row in every per-entry table (every tenth entry also in the sparse ones), and the
/// catalog and window rows the open-time check expects for them.
pub(crate) fn fill(db: &SqliteStore, session: &str, lineage: &str, entries: u64) {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_lineage(session_ref,lineage,entry_count,projection_through) VALUES (?1,?2,?3,?3)",
            params![session, lineage, sql_i64(entries + 1)?],
        )?;
        tx.execute(
            "INSERT INTO harness_runner_window(session_ref,lineage,first_ordinal,row_count) VALUES (?1,?2,1,?3)",
            params![session, lineage, sql_i64(entries)?],
        )?;
        let mut entry = tx.prepare("INSERT INTO harness_runner_entry(session_ref,lineage,ordinal,mid,written_at,role,origin,host_semantic_digest,entry_digest,tag_rendered,raw_bytes,raw) VALUES (?1,?2,?3,?4,1,'assistant','host','h','d',0,?5,?6)")?;
        let mut media = tx.prepare("INSERT INTO harness_runner_entry_media(session_ref,lineage,ordinal,digest,parts,payloads) VALUES (?1,?2,?3,'d','[]','[]')")?;
        let mut part = tx.prepare("INSERT INTO harness_runner_entry_part(session_ref,lineage,mid,wire_part,native_id,native_position,content_digest) VALUES (?1,?2,?3,0,?3,0,'c')")?;
        let mut tag = tx.prepare("INSERT INTO harness_runner_window_tag(session_ref,lineage,mid,part_id,n) VALUES (?1,?2,?3,'p',?4)")?;
        let mut indexed = tx.prepare("INSERT INTO harness_runner_media(session_ref,lineage,sha256,mid,path,mime,size) VALUES (?1,?2,'sha',?3,'/0','image/png',1)")?;
        let mut staged = tx.prepare("INSERT INTO harness_runner_media_backfill_staged(session_ref,lineage,ordinal,mid,entry_digest,digest,parts,payloads,media) VALUES (?1,?2,?3,?4,'d','d','[]','[]','[]')")?;
        let mut fact = tx.prepare("INSERT INTO harness_runner_entry_fact(session_ref,lineage,ordinal,mid,parts,chars_through,facts) VALUES (?1,?2,?3,?4,'[]',0,'{}')")?;
        let mut summary = tx.prepare("INSERT INTO harness_runner_run_summary(session_ref,lineage,run_id,state,usage) VALUES (?1,?2,?3,'finished','{}')")?;
        for ordinal in 1..=entries {
            let mid = format!("msg_{lineage}_{ordinal:08}");
            let raw = json!({"id": mid}).to_string();
            let ordinal = sql_i64(ordinal)?;
            entry.execute(params![session, lineage, ordinal, mid, sql_i64(raw.len())?, raw])?;
            media.execute(params![session, lineage, ordinal])?;
            part.execute(params![session, lineage, mid])?;
            tag.execute(params![session, lineage, mid, ordinal])?;
            indexed.execute(params![session, lineage, mid])?;
            if ordinal % 10 == 0 {
                staged.execute(params![session, lineage, ordinal, mid])?;
                fact.execute(params![session, lineage, ordinal, mid])?;
                summary.execute(params![session, lineage, format!("run_{ordinal}")])?;
            }
        }
        Ok(())
    })
    .unwrap();
}

/// Every table of the store with both a `session_ref` and a `lineage` column, but the
/// ones a line's delete keeps: found from the schema, not from the routine's own list,
/// so a table added later that the routine misses fails these tests.
fn line_tables(conn: &rusqlite::Connection) -> Vec<String> {
    let mut query = conn
        .prepare(
            "SELECT m.name FROM sqlite_master m WHERE m.type='table'
               AND EXISTS(SELECT 1 FROM pragma_table_info(m.name) WHERE name='session_ref')
               AND EXISTS(SELECT 1 FROM pragma_table_info(m.name) WHERE name='lineage')
             ORDER BY m.name",
        )
        .unwrap();
    let tables: Vec<String> = query
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    tables
        .into_iter()
        .filter(|table| !KEPT.contains(&table.as_str()))
        .collect()
}

/// Rows of line `lineage` of `session`, by table, in every table [`line_tables`] finds.
pub(crate) fn rows_by_table(
    db: &SqliteStore,
    session: &str,
    lineage: &str,
) -> BTreeMap<String, u64> {
    db.with_read(|conn| {
        let mut rows = BTreeMap::new();
        for table in line_tables(conn) {
            let count: i64 = conn.query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE session_ref=?1 AND lineage=?2"),
                params![session, lineage],
                |r| r.get(0),
            )?;
            rows.insert(table, count as u64);
        }
        Ok(rows)
    })
    .unwrap()
}

pub(crate) fn rows(db: &SqliteStore, session: &str, lineage: &str) -> u64 {
    rows_by_table(db, session, lineage).values().sum()
}

/// Every row of every table of the store, in one string, to show a call changed
/// nothing at all.
fn everything(db: &SqliteStore) -> String {
    db.with_read(|conn| {
        let mut query = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let tables: Vec<String> = query
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut all = String::new();
        for table in tables {
            let mut rows = conn.prepare(&format!("SELECT * FROM \"{table}\""))?;
            let width = rows.column_count();
            let mut found: Vec<String> = rows
                .query_map([], |r| {
                    Ok((0..width)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join(","))
                })?
                .collect::<rusqlite::Result<_>>()?;
            found.sort();
            all.push_str(&format!("{table}: {}\n", found.join(" | ")));
        }
        Ok(all)
    })
    .unwrap()
}

/// A live session on line `CURRENT` that left line `DEAD_LINE`, with the transition
/// that left it.
pub(crate) fn live_session_with_a_dead_line(db: &SqliteStore, entries: u64) {
    session(db, S, json!({"lineage": CURRENT}));
    fill(db, S, DEAD_LINE, entries);
    fill(db, S, CURRENT, 5);
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_transition(session_ref,old_lineage,new_lineage,prefix_count) VALUES (?1,?2,?3,0)",
            params![S, DEAD_LINE, CURRENT],
        )
    })
    .unwrap();
}

/// Run `delete` to its end, answering what each write returned.
fn run(delete: &mut LineDelete, store: &Store, batch: usize) -> Vec<Step> {
    let mut steps = Vec::new();
    loop {
        let step = delete.step(store, batch).unwrap();
        steps.push(step);
        if !matches!(step, Step::More(_)) {
            return steps;
        }
        assert!(steps.len() < 10_000, "the delete never ends");
    }
}

/// A dead line of a live session is deleted from every table that holds its rows; the
/// session's current line, its other records and the transition that left the line
/// (now completed) stay, and the rows the delete counts are the rows a dry run counts.
#[test]
fn a_dead_line_is_deleted_from_every_table_and_nothing_else_is() {
    let (_, db, store) = database("dead-lines-deleted");
    live_session_with_a_dead_line(&db, 40);
    let counted = db.with_read(|c| line_rows(c, S, DEAD_LINE)).unwrap();
    assert_eq!(counted, rows(&db, S, DEAD_LINE));
    // Each per-line table the schema has holds rows of the line, so none is missed
    // unseen; the legacy descriptor table exists only in stores not yet converted.
    for (table, count) in rows_by_table(&db, S, DEAD_LINE) {
        assert!(count > 0, "{table} holds no row of the line");
    }
    let current = rows_by_table(&db, S, CURRENT);
    assert_eq!(
        db.with_read(|c| dead_lines(c, None)).unwrap(),
        vec![(S.to_owned(), DEAD_LINE.to_owned())]
    );
    let mut delete = LineDelete::new(S, DEAD_LINE);
    let steps = run(&mut delete, &store, BATCH);
    assert_eq!(steps.last(), Some(&Step::Done(counted)));
    assert_eq!(rows(&db, S, DEAD_LINE), 0);
    assert_eq!(rows_by_table(&db, S, CURRENT), current);
    let completed: i64 = db
        .with_read(|c| {
            c.query_row(
                "SELECT completed FROM harness_runner_transition WHERE session_ref=?1 AND old_lineage=?2",
                params![S, DEAD_LINE],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert_eq!(completed, 1);
    assert!(db.with_read(|c| dead_lines(c, None)).unwrap().is_empty());
}

/// The session's current line, every line of an expired or a retired session, and a
/// catalog row whose session row is absent are left exactly as they are, whether they
/// are listed or named to the delete directly.
#[test]
fn the_current_line_and_lines_retention_owns_are_never_touched() {
    let (_, db, store) = database("dead-lines-untouched");
    session(&db, S, json!({"lineage": CURRENT}));
    fill(&db, S, CURRENT, 30);
    session(&db, "expired", json!({"lineage": CURRENT, "expired_at": 7}));
    fill(&db, "expired", CURRENT, 3);
    fill(&db, "expired", DEAD_LINE, 3);
    session(&db, "retired", json!({"lineage": CURRENT}));
    fill(&db, "retired", CURRENT, 3);
    fill(&db, "retired", DEAD_LINE, 3);
    db.with_conn_fenced(|tx| tx.execute("INSERT INTO runner_retention VALUES ('retired',1,1)", []))
        .unwrap();
    fill(&db, "absent", DEAD_LINE, 3);
    assert!(db.with_read(|c| dead_lines(c, None)).unwrap().is_empty());
    let before = everything(&db);
    for (session, lineage) in [
        (S, CURRENT),
        ("expired", DEAD_LINE),
        ("expired", CURRENT),
        ("retired", DEAD_LINE),
        ("absent", DEAD_LINE),
    ] {
        let mut delete = LineDelete::new(session, lineage);
        assert_eq!(
            delete.step(&store, BATCH).unwrap(),
            Step::Stopped,
            "{session} {lineage}"
        );
        assert_eq!(delete.phase, Phase::Window);
    }
    assert_eq!(everything(&db), before);
}

/// A line that is the session's current line again when a write of its delete runs
/// stops the delete there, with its rows left as the earlier writes left them.
#[test]
fn a_line_made_current_between_two_writes_stops_its_delete() {
    let (_, db, store) = database("dead-lines-current-again");
    live_session_with_a_dead_line(&db, 20);
    let mut delete = LineDelete::new(S, DEAD_LINE);
    assert_eq!(delete.step(&store, 5).unwrap(), Step::More(1));
    assert_eq!(delete.step(&store, 5).unwrap(), Step::More(5));
    let left = rows_by_table(&db, S, DEAD_LINE);
    session(&db, S, json!({"lineage": DEAD_LINE}));
    assert_eq!(delete.step(&store, 5).unwrap(), Step::Stopped);
    assert_eq!(delete.phase, Phase::Rows);
    assert_eq!(rows_by_table(&db, S, DEAD_LINE), left);
    assert!(left["harness_runner_entry"] == 20 && left["harness_runner_lineage"] == 1);
}

/// No write of a delete removes more than 5,000 rows, counted from the store before and
/// after each write, and the entries go only once every other row of the line is gone.
/// The bound is spelled out rather than read from [`BATCH`], so raising the constant
/// fails here too.
#[test]
fn no_write_deletes_more_than_a_batch() {
    let (_, db, store) = database("dead-lines-batch");
    live_session_with_a_dead_line(&db, 6_000);
    let mut left = rows(&db, S, DEAD_LINE);
    assert!(left > 4 * BATCH as u64, "{left}");
    let mut delete = LineDelete::new(S, DEAD_LINE);
    loop {
        let step = delete.step(&store, BATCH).unwrap();
        let now = rows_by_table(&db, S, DEAD_LINE);
        let total: u64 = now.values().sum();
        assert!(
            left - total <= 5_000,
            "one write deleted {} rows",
            left - total
        );
        if now["harness_runner_entry"] < 6_000 {
            let others: u64 = now
                .iter()
                .filter(|(table, _)| {
                    !["harness_runner_entry", "harness_runner_lineage"].contains(&table.as_str())
                })
                .map(|(_, rows)| rows)
                .sum();
            assert_eq!(others, 0, "entries deleted before {now:?}");
        }
        left = total;
        if !matches!(step, Step::More(_)) {
            break;
        }
    }
    assert_eq!(left, 0);
    assert!(delete.writes > 6, "{}", delete.writes);
}

/// A stop after any write of a delete leaves a store that opens with the open-time check
/// on every line's entries: after step 1, part way through step 2, after step 2 and after
/// step 3. The control state at the end (a line with its window row and fewer entries
/// than it records) is refused, which shows the check is the one these states meet.
#[test]
fn every_intermediate_state_of_a_delete_opens() {
    let (path, db, store) = database("dead-lines-states");
    live_session_with_a_dead_line(&db, 25);
    let reopen = |store: Store, db: Arc<SqliteStore>| {
        drop((store, db));
        let db = open_db(&path);
        let store = Store::open(db.clone()).expect("the store opens");
        (db, store)
    };
    let mut delete = LineDelete::new(S, DEAD_LINE);
    let (mut db, mut store) = (db, store);
    let mut seen = Vec::new();
    loop {
        let step = delete.step(&store, 10).unwrap();
        let state = (
            delete.phase,
            rows_by_table(&db, S, DEAD_LINE)["harness_runner_entry"],
        );
        (db, store) = reopen(store, db);
        seen.push(state);
        if !matches!(step, Step::More(_)) {
            break;
        }
    }
    // After step 1; part way through step 2 (entries still stored, and part of them);
    // after step 2; after step 3.
    assert_eq!(seen.first(), Some(&(Phase::Rows, 25)));
    assert!(
        seen.iter()
            .any(|&(phase, entries)| phase == Phase::Rows && entries > 0 && entries < 25),
        "{seen:?}"
    );
    assert!(seen.contains(&(Phase::Catalog, 0)), "{seen:?}");
    assert_eq!(seen.last(), Some(&(Phase::Done, 0)));
    assert_eq!(rows(&db, S, DEAD_LINE), 0);
    // The control: the same partial delete without step 1 first.
    fill(&db, S, "lin_g0_control", 10);
    db.with_conn_fenced(|tx| {
        tx.execute(
            "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND lineage='lin_g0_control' AND ordinal>5",
            [S],
        )
    })
    .unwrap();
    drop((store, db));
    assert!(Store::open(open_db(&path)).is_err());
}

/// A reader that took the deleted line's id before the session moved, here the lazy
/// descriptor fill of a page read, finds no entry on it and writes nothing back to it:
/// its write answers no description, which the read refuses as transient, and the
/// version the move raised sends the retry to the current line.
#[test]
fn a_reader_holding_a_deleted_line_finds_no_rows() {
    let (_, db, store) = database("dead-lines-reader");
    live_session_with_a_dead_line(&db, 5);
    let mid = format!("msg_{DEAD_LINE}_{:08}", 3);
    let fill_description = |store: &Store| {
        store
            .write(S, |tx| {
                let found = tx.entry_identity(DEAD_LINE, 3)?;
                if found.as_ref().is_some_and(|(at, _)| *at == mid) {
                    tx.describe_entry(DEAD_LINE, 3, &mid, &json!({"id": mid}).to_string(), false);
                }
                Ok((found.is_some(), tx.has_entry_description(DEAD_LINE, 3)?))
            })
            .unwrap()
    };
    // Before the delete the old line's entry is still there, as after any move.
    assert_eq!(fill_description(&store), (true, true));
    run(&mut LineDelete::new(S, DEAD_LINE), &store, BATCH);
    assert_eq!(fill_description(&store), (false, false));
    assert_eq!(rows(&db, S, DEAD_LINE), 0);
    assert!(store.read(S, |tx| tx.entry_catalog(DEAD_LINE)).is_err());
}

/// The delete rate on a line the size of the largest ones a long-running session left:
/// 200,000 entries, each with a row in every per-entry table. Prints the rows per second
/// and the longest single write.
#[test]
#[ignore = "a capacity measurement; run on Linux with --ignored --nocapture"]
fn deletes_a_line_of_200000_entries_in_short_writes() {
    let (_, db, store) = database("dead-lines-capacity");
    let filled = std::time::Instant::now();
    live_session_with_a_dead_line(&db, 200_000);
    let total = rows(&db, S, DEAD_LINE);
    eprintln!("filled {total} rows in {:?}", filled.elapsed());
    let started = std::time::Instant::now();
    let mut delete = LineDelete::new(S, DEAD_LINE);
    run(&mut delete, &store, BATCH);
    let took = started.elapsed();
    eprintln!(
        "DEAD_LINE rows={} writes={} total={took:?} rows_per_second={:.0} longest_write={:?}",
        delete.rows,
        delete.writes,
        delete.rows as f64 / took.as_secs_f64(),
        delete.longest_write
    );
    assert_eq!(delete.rows, total);
    assert_eq!(rows(&db, S, DEAD_LINE), 0);
}

/// The write that moves a session to another line raises it for the dead-line task. A
/// session whose lock is busy when the task reaches it is skipped and raised again, and a
/// later pass deletes its dead line.
#[tokio::test]
async fn a_busy_session_is_skipped_and_its_dead_line_deleted_at_a_later_pass() {
    let f = crate::runner::stand_in::fixture();
    let store = &f.runner.store;
    session(&f.store, S, json!({"lineage": DEAD_LINE}));
    fill(&f.store, S, DEAD_LINE, 30);
    fill(&f.store, S, CURRENT, 5);
    let left = rows(&f.store, S, DEAD_LINE);
    assert!(!store.lines_changed.any());
    store
        .write(S, |tx| tx.put_session(&json!({"lineage": CURRENT}), 1))
        .unwrap();
    assert!(store.lines_changed.any());
    let busy = f.runner.try_lock_quiet(S).unwrap();
    f.runner.delete_changed_lines().await;
    assert_eq!(rows(&f.store, S, DEAD_LINE), left);
    assert!(store.lines_changed.any(), "the busy session was dropped");
    drop(busy);
    f.runner.delete_changed_lines().await;
    assert_eq!(rows(&f.store, S, DEAD_LINE), 0);
    assert!(!store.lines_changed.any());
    assert_eq!(rows(&f.store, S, CURRENT), 5 * 5 + 2);
}

/// A sweep with no session moved makes no store read or write for dead lines, even with
/// a dead line stored; once a session is raised, the sweep starts the task that deletes
/// it.
#[tokio::test]
async fn a_sweep_with_no_line_changed_reads_nothing_for_dead_lines() {
    let f = crate::runner::stand_in::fixture();
    let store = &f.runner.store;
    live_session_with_a_dead_line(&f.store, 3);
    let before = store.lines_changed.queries();
    f.runner.sweep().await;
    f.runner.sweep().await;
    assert_eq!(store.lines_changed.queries(), before);
    assert_eq!(rows(&f.store, S, DEAD_LINE), 3 * 5 + 2);
    store.lines_changed.raise(S);
    f.runner.sweep().await;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while rows(&f.store, S, DEAD_LINE) > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the raised session's dead line was not deleted");
    assert!(store.lines_changed.queries() > before);
}

/// A refused claim leaves the running task's claim in place: while one task runs, every
/// further start is refused, and the claim frees only when that task's value drops.
#[test]
fn a_refused_start_leaves_the_running_claim_held() {
    let changed = Changed::default();
    let running = changed.start().expect("the first start claims the task");
    assert!(changed.start().is_none(), "a second start while one runs");
    assert!(
        changed.start().is_none(),
        "a third start while one still runs"
    );
    drop(running);
    assert!(
        changed.start().is_some(),
        "the claim frees once the task ends"
    );
}
