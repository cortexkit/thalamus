//! A retired session stays retired in an older copy of the store: its transcript,
//! configuration and user-command records do not come back when a copy taken before
//! the deletion is opened beside the removals journal or placed by restore-install.
use super::*;
use std::path::{Path, PathBuf};

/// A session with an accepted user command whose reply and progress bodies are held
/// in the store, and a consistent copy of the store taken at that point.
async fn session_with_command_records(f: &Fixture, copy: &Path) -> String {
    install(f);
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"accepted","text":"private before deletion","job":"private job"}),
    );
    let mut first = send("ordinary prompt", "start");
    first["plan"] = plan(&["magic-context"], None);
    f.call(&owner(), ops::SESSION_SEND, first).await.unwrap();
    f.call(
        &owner(),
        ops::SESSION_USER_COMMAND,
        invoke("before-deletion"),
    )
    .await
    .unwrap();
    let key = owner().session_ref().unwrap();
    assert!(
        commands(&f.store, &key) > 0,
        "the fixture holds no command records"
    );
    snapshot(&f.store, copy);
    key
}

/// `VACUUM INTO`: a consistent copy of the live store, standing in for an Engram backup.
fn snapshot(store: &cortexkit_store::SqliteStore, to: &Path) {
    store
        .with_conn(|c| {
            c.execute("VACUUM INTO ?1", [to.to_str().unwrap()])
                .map(|_| ())
        })
        .unwrap();
}

fn count(conn: &rusqlite::Connection, table: &str, key: &str) -> i64 {
    conn.query_row(
        &format!("SELECT count(*) FROM {table} WHERE session_ref=?1"),
        [key],
        |r| r.get(0),
    )
    .unwrap()
}

fn commands(store: &cortexkit_store::SqliteStore, key: &str) -> i64 {
    store
        .with_conn(|c| Ok(count(c, "harness_runner_user_command", key)))
        .unwrap()
}

/// The session's per-run summary rows, its run records' summary copies and its
/// per-entry compaction fact rows: the projections status, result, page and
/// compaction reads answer from.
fn projections(conn: &rusqlite::Connection, key: &str) -> i64 {
    count(conn, "harness_runner_run_summary", key)
        + count(conn, "harness_runner_entry_fact", key)
        + conn
            .query_row(
                "SELECT count(*) FROM harness_runner_run WHERE session_ref=?1 AND summary IS NOT NULL",
                [key],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
}

/// What a copy of the store holds of session `key` once it has been opened or placed:
/// its command records, its transcript entries, its run projections, and whether the
/// session is still live (`expired_at` is null; expiry sets it when it strips the
/// launch configuration).
fn held(path: &Path, key: &str) -> (i64, i64, i64, i64, bool) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let record: String = conn
        .query_row(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1",
            [key],
            |r| r.get(0),
        )
        .unwrap();
    let record: Value = serde_json::from_str(&record).unwrap();
    (
        count(&conn, "harness_runner_user_command", key),
        count(&conn, "harness_runner_entry", key),
        projections(&conn, key),
        // Each entry's descriptor record, which holds a described copy of its message.
        count(&conn, "harness_runner_entry_media", key),
        record["expired_at"].is_null(),
    )
}

/// The live store's journal directory, copied beside `dir`'s `store.db`, as Engram
/// restores it (captured after the database).
fn restore_journal(live: &Path, dir: &Path) {
    let to = dir.join("removals");
    std::fs::create_dir_all(&to).unwrap();
    std::fs::copy(live.join("removals").join("journal"), to.join("journal")).unwrap();
}

fn fresh(root: &Path, name: &str) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir(&dir).unwrap();
    dir
}

#[tokio::test]
async fn a_copy_from_before_a_deletion_does_not_bring_the_command_records_back() {
    let f = fixture();
    let root = f._dir.path().to_path_buf();
    let copy = root.join("before-deletion.db");
    let key = session_with_command_records(&f, &copy).await;
    let record = f.runner.session(&key).unwrap().unwrap();
    f.runner.expire(&key, record).await.unwrap();
    assert_eq!(commands(&f.store, &key), 0);
    assert_eq!(
        f.store.with_conn(|c| Ok(projections(c, &key))).unwrap(),
        0,
        "expiry left run projections behind"
    );
    let journal = std::fs::read_to_string(root.join("removals").join("journal")).unwrap();
    assert!(
        journal.contains(crate::removals::RUNNER_SESSION) && journal.contains(&key),
        "the deletion must be journaled: {journal}"
    );
    let (copied_commands, copied_entries, copied_projections, copied_media, copied_live) =
        held(&copy, &key);
    assert!(
        copied_commands > 0
            && copied_entries > 0
            && copied_projections > 0
            && copied_media > 0
            && copied_live,
        "the copy predates the deletion"
    );

    // The module's normal open of the copy, with the journal restored beside it.
    let opened = fresh(&root, "opened");
    std::fs::copy(&copy, opened.join("store.db")).unwrap();
    restore_journal(&root, &opened);
    drop(crate::tests::open(&opened.join("store.db")));
    assert_eq!(
        held(&opened.join("store.db"), &key),
        (0, 0, 0, 0, false),
        "the normal open must replay the deletion onto the copy"
    );

    // restore-install placing the copy where the live journal is.
    let placed = fresh(&root, "placed");
    restore_journal(&root, &placed);
    let installed = thalamus_high_water::restore_install::install(
        &crate::restore_install::module(placed.clone()),
        &thalamus_high_water::restore_install::Request {
            scratch: copy.clone(),
            into: placed.clone(),
        },
        thalamus_high_water::restore_install::Fault::None,
    )
    .unwrap();
    assert_eq!(
        held(&installed.store, &key),
        (0, 0, 0, 0, false),
        "restore-install must replay the deletion before placing the copy"
    );
}

#[tokio::test]
async fn the_first_open_backfills_a_deletion_made_before_the_journal() {
    let f = fixture();
    let root = f._dir.path().to_path_buf();
    let before = root.join("before-deletion.db");
    let key = session_with_command_records(&f, &before).await;
    let record = f.runner.session(&key).unwrap().unwrap();
    let lineage = record.lineage.clone();
    f.runner.expire(&key, record).await.unwrap();

    // The store as a build without the journal would have left it: the deletion's
    // tombstone and receipts, no journal and no applied removal.
    let adopting = fresh(&root, "adopting");
    snapshot(&f.store, &adopting.join("store.db"));
    rusqlite::Connection::open(adopting.join("store.db"))
        .unwrap()
        .execute_batch("DROP TABLE cortexkit_removals")
        .unwrap();
    let untouched = held(&adopting.join("store.db"), &key);
    drop(crate::tests::open(&adopting.join("store.db")));
    let journal = std::fs::read_to_string(adopting.join("removals").join("journal")).unwrap();
    let records: Vec<Value> = journal
        .lines()
        .skip(1)
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(records.len(), 1, "one record per tombstone: {journal}");
    assert_eq!(records[0]["kind"], crate::removals::RUNNER_SESSION);
    assert_eq!(records[0]["ids"][0], key);
    assert_eq!(records[0]["ids"][1], lineage);
    assert_eq!(records[0]["ids"][3], "expired");
    assert_eq!(
        held(&adopting.join("store.db"), &key),
        untouched,
        "a backfilled record is already applied where it came from"
    );

    // A copy older than the deletion, restored beside the backfilled journal.
    let older = fresh(&root, "older");
    std::fs::copy(&before, older.join("store.db")).unwrap();
    rusqlite::Connection::open(older.join("store.db"))
        .unwrap()
        .execute_batch("DROP TABLE IF EXISTS cortexkit_removals")
        .unwrap();
    restore_journal(&adopting, &older);
    drop(crate::tests::open(&older.join("store.db")));
    assert_eq!(held(&older.join("store.db"), &key), (0, 0, 0, 0, false));
}

/// A superseded writer is refused before its removal reaches the journal. A newer
/// writer's fenced write has stamped a fence epoch above this store's lease epoch (as
/// when an older process is still running after another took the lease). The runner's
/// journaled removal must then fail without appending a record, which every later
/// open would replay against the newer writer's data, and without running its erase.
///
/// The runner adds no fence check of its own: cortexkit-store 0.4.1 refuses inside
/// `SqliteStore::remove`. Under 0.4.0 the record was appended and the erase ran, so
/// this test fails if the dependency ever goes back to it.
#[tokio::test]
async fn a_superseded_writer_appends_no_removal_and_erases_nothing() {
    let f = fixture();
    let root = f._dir.path().to_path_buf();
    let store = crate::runner::store::Store::open(f.store.clone()).unwrap();
    let journal = root.join("removals").join("journal");
    let journal_before = std::fs::read(&journal).unwrap();

    // A newer writer claims the database: its fence epoch is above this store's.
    let newer = f.store.epoch() + 1;
    let raw = rusqlite::Connection::open(root.join("store.db")).unwrap();
    raw.execute_batch(
        "CREATE TABLE IF NOT EXISTS cortexkit_fence (
             id INTEGER PRIMARY KEY CHECK (id = 0), epoch INTEGER NOT NULL)",
    )
    .unwrap();
    raw.execute(
        "INSERT INTO cortexkit_fence (id, epoch) VALUES (0, ?1)
         ON CONFLICT(id) DO UPDATE SET epoch = excluded.epoch",
        [newer as i64],
    )
    .unwrap();

    let mut erased = false;
    let result = store.remove(
        "superseded-session",
        crate::removals::RUNNER_SESSION,
        vec!["superseded-session".into()],
        |_tx| {
            erased = true;
            Ok(())
        },
    );
    let error = result.expect_err("a superseded writer's removal must be refused");
    assert!(
        error.to_string().contains("fenced write rejected"),
        "refused for the wrong reason: {error}"
    );
    assert!(!erased, "a refused removal ran its erase");
    assert_eq!(
        std::fs::read(&journal).unwrap(),
        journal_before,
        "a refused removal changed the journal"
    );
    let fence_epoch: i64 = raw
        .query_row(
            "SELECT COALESCE((SELECT epoch FROM cortexkit_fence WHERE id = 0), 0)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        fence_epoch, newer as i64,
        "the newer writer's claim was overwritten"
    );
}
