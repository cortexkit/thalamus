use super::*;
use crate::runner::store::dead_lines::tests::{
    fill, live_session_with_a_dead_line, rows, session, CURRENT, DEAD_LINE, S,
};
use crate::sqlite_integer::{read_u64, sql_i64};
use crate::StoreAssembly;
use cortexkit_store::SqliteStore;
use rusqlite::params;
use serde_json::json;

/// A module data folder whose store holds a live session with one dead line of 120
/// entries, one with two small dead lines, and one with none. The store is closed again,
/// so no lease is held when the command opens it.
fn data(name: &str) -> PathBuf {
    let dir = crate::tests::scratch::scratch(name);
    let (db, ledger) = crate::tests::open(&dir.join(STORE_FILE));
    let store = crate::runner::store::Store::open(db.clone()).unwrap();
    live_session_with_a_dead_line(&db, 120);
    session(&db, "other", json!({"lineage": CURRENT}));
    fill(&db, "other", CURRENT, 4);
    fill(&db, "other", "lin_g0_first", 2);
    fill(&db, "other", "lin_g1_second", 3);
    // A session with no dead line whose window a compaction cut moved to ordinal 3.
    session(&db, "quiet", json!({"lineage": CURRENT}));
    fill(&db, "quiet", CURRENT, 6);
    session(&db, "expired", json!({"lineage": CURRENT, "expired_at": 9}));
    let on_line = format!("msg_{CURRENT}_{:08}", 4);
    let dead_only = format!("msg_{DEAD_LINE}_{:08}", 7);
    db.with_conn_fenced(|tx| {
        tx.execute(
            "DELETE FROM harness_runner_entry WHERE session_ref='quiet' AND ordinal<3",
            [],
        )?;
        tx.execute(
            "UPDATE harness_runner_window SET first_ordinal=3, row_count=4 WHERE session_ref='quiet'",
            [],
        )?;
        let mut number = tx.prepare(
            "INSERT INTO harness_runner_message_index(session_ref,mid,ordinal,written_at) VALUES (?1,?2,?3,1)",
        )?;
        for (session, mid, ordinal, _) in NUMBERS {
            let mid = match *mid {
                "on-line" => on_line.as_str(),
                "dead-only" => dead_only.as_str(),
                mid => mid,
            };
            number.execute(params![session, mid, sql_i64(*ordinal)?])?;
        }
        Ok(())
    })
    .unwrap();
    drop((store, db, ledger));
    dir
}

/// Lifetime index rows planted by [`data`]: `(session, message, number, kept)`.
const NUMBERS: &[(&str, &str, u64, bool)] = &[
    // Below the retained window: a compaction cut removed the entry, not the message.
    ("quiet", "msg_below", 2, true),
    // A message the current line holds.
    ("quiet", "on-line", 4, true),
    // Messages the history no longer holds, from the window's first number on.
    ("quiet", "msg_gone", 5, false),
    ("quiet", "msg_later", 9, false),
    // A message only the dead line held.
    (S, "dead-only", 7, false),
    // An expired session's numbers are retention's.
    ("expired", "msg_gone", 50, true),
];

/// The lifetime index rows, as `(session, number)`.
fn numbers(db: &SqliteStore) -> Vec<(String, u64)> {
    db.with_read(|c| {
        let mut query = c.prepare(
            "SELECT session_ref, ordinal FROM harness_runner_message_index ORDER BY 1, 2",
        )?;
        let rows = query
            .query_map([], |r| Ok((r.get(0)?, read_u64(r, 1)?)))?
            .collect();
        rows
    })
    .unwrap()
}

/// The length and digest of the store's file and of its `-wal`. A `-wal` without bytes,
/// which SQLite creates for any reader of a store that has none, holds nothing of the
/// store and counts as absent.
fn bytes(dir: &Path) -> [Option<(usize, String)>; 2] {
    use sha2::{Digest, Sha256};
    let path = dir.join(STORE_FILE);
    [path.clone(), wal(&path)].map(|file| {
        std::fs::read(file)
            .ok()
            .filter(|bytes| !bytes.is_empty())
            .map(|bytes| (bytes.len(), format!("{:x}", Sha256::digest(&bytes))))
    })
}

fn args(dir: &Path, dry_run: bool) -> Args {
    Args {
        data: dir.to_owned(),
        dry_run,
    }
}

fn plenty(_: &Path) -> std::io::Result<u64> {
    Ok(u64::MAX)
}

/// A dry run prints the counts the real run then deletes and changes no byte of the
/// store; the real run leaves no dead line, keeps every current line, and the compacted
/// file passes `PRAGMA integrity_check`.
#[test]
fn a_dry_run_counts_what_the_run_deletes_and_writes_nothing() {
    let dir = data("reclaim-lines-dry-run");
    let before = bytes(&dir);
    let mut printed = Vec::new();
    let dry = reclaim(&args(&dir, true), &plenty, &mut printed).unwrap();
    assert_eq!(bytes(&dir), before, "the dry run changed the store");
    let expected = vec![
        Session {
            session: "other".into(),
            lines: 2,
            rows: (2 * 5 + 2) + (3 * 5 + 2),
            numbers: 0,
        },
        Session {
            session: "quiet".into(),
            lines: 0,
            rows: 0,
            numbers: 2,
        },
        Session {
            session: S.into(),
            lines: 1,
            rows: 120 * 5 + 2 + 3 * 12,
            numbers: 1,
        },
    ];
    assert_eq!(dry.sessions, expected);
    let printed = String::from_utf8(printed).unwrap();
    assert!(
        printed.contains(
            "session other: 2 dead lines, 29 rows to delete, 0 stale message numbers to forget"
        ),
        "{printed}"
    );
    assert!(
        printed.contains("dry run: nothing was written"),
        "{printed}"
    );
    let mut printed = Vec::new();
    let real = reclaim(&args(&dir, false), &plenty, &mut printed).unwrap();
    let printed = String::from_utf8(printed).unwrap();
    assert_eq!(real.sessions, expected, "{printed}");
    assert_eq!(real.integrity.as_deref(), Some("ok"));
    assert!(real.size_after.unwrap() <= real.size_before, "{printed}");
    for line in [
        "session other: 2 dead lines, 29 rows deleted, 0 stale message numbers forgotten",
        "session quiet: 0 dead lines, 0 rows deleted, 2 stale message numbers forgotten",
        "integrity_check: ok",
        "vacuum: ",
        "size: ",
    ] {
        assert!(printed.contains(line), "{line}: {printed}");
    }
    let (db, _ledger) = crate::tests::open(&dir.join(STORE_FILE));
    assert!(db
        .with_read(|c| dead_lines::dead_lines(c, None))
        .unwrap()
        .is_empty());
    assert_eq!(rows(&db, S, DEAD_LINE), 0);
    assert_eq!(rows(&db, S, CURRENT), 5 * 5 + 2);
    assert_eq!(rows(&db, "other", CURRENT), 4 * 5 + 2);
    assert_eq!(rows(&db, "quiet", CURRENT), 6 * 5 + 2 - 2);
    let mut kept: Vec<(String, u64)> = NUMBERS
        .iter()
        .filter(|(_, _, _, kept)| *kept)
        .map(|(session, _, number, _)| (session.to_string(), *number))
        .collect();
    kept.sort();
    assert_eq!(numbers(&db), kept);
}

/// While a module holds the store's writer lease the run is refused by name, and
/// nothing is deleted.
#[test]
fn a_run_is_refused_while_a_module_holds_the_store() {
    let dir = data("reclaim-lines-leased");
    let (db, _ledger) = crate::tests::open(&dir.join(STORE_FILE));
    let before = rows(&db, S, DEAD_LINE);
    let error = reclaim(&args(&dir, false), &plenty, &mut Vec::new())
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("module_running: "), "{error}");
    assert_eq!(rows(&db, S, DEAD_LINE), before);
}

/// A folder without room for one more copy of the store is refused by name before
/// anything is written, naming the bytes needed and the bytes available.
#[test]
fn a_run_without_room_for_the_compaction_is_refused_before_writing() {
    let dir = data("reclaim-lines-no-room");
    let before = bytes(&dir);
    let needed = size(&dir.join(STORE_FILE));
    let error = reclaim(&args(&dir, false), &|_| Ok(needed - 1), &mut Vec::new())
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("not_enough_space: "), "{error}");
    assert!(
        error.contains(&format!("needs {needed} bytes"))
            && error.contains(&format!("{} are available", needed - 1)),
        "{error}"
    );
    assert_eq!(bytes(&dir), before);
}

/// Arguments are read whole before anything is opened: an unknown flag, a repeated one or
/// a missing `--data` is refused, and the data folder is never looked at.
#[test]
fn arguments_are_refused_before_the_store_is_opened() {
    let dir = crate::tests::scratch::scratch("reclaim-lines-arguments");
    let data = dir.join("never-read");
    let owned = data.to_string_lossy().into_owned();
    let text: &str = &owned;
    for (given, refusal) in [
        (vec!["--data", text, "--bogus"], "unknown argument: --bogus"),
        (vec!["--bogus", "--data", text], "unknown argument: --bogus"),
        (
            vec!["--data", text, "--dry-run", "--dry-run"],
            "unknown argument: --dry-run",
        ),
        (
            vec!["--data", text, "--data", text],
            "unknown argument: --data",
        ),
        (vec!["--dry-run"], "--data <module data folder> is required"),
        (vec!["--data"], "--data requires a value"),
    ] {
        let given: Vec<OsString> = given.into_iter().map(OsString::from).collect();
        let error = parse(given.clone()).unwrap_err();
        assert!(error.starts_with(refusal), "{error}");
        assert_eq!(run(given), 2);
        assert!(!data.exists());
    }
    assert_eq!(
        parse(vec!["--dry-run".into(), "--data".into(), text.into()]).unwrap(),
        Args {
            data: data.clone(),
            dry_run: true
        }
    );
}
