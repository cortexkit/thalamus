//! What the write fences of moves cost, and that they stand after a restart and an update.

use super::*;
use crate::{agent_data::fences, StoreAssembly};
use rusqlite::{params, Connection};

/// Record session `n` as one that a finished move left behind, as many moves would.
fn left_behind(conn: &Connection, n: usize) -> rusqlite::Result<String> {
    let cut = format!("{n:032x}");
    conn.execute(
        "INSERT INTO runner_move_cut VALUES (?1,'[]','released')",
        [&cut],
    )?;
    conn.execute(
        "INSERT INTO runner_move_freeze VALUES (?1,?2,?3,?4)",
        params![
            format!("left-{n}"),
            cut,
            format!("runner-{n}"),
            format!("native-{n}")
        ],
    )?;
    Ok(cut)
}

/// All triggers in the file, and the temporary ones of the moves (the store has some of its own, too).
fn triggers(conn: &Connection) -> rusqlite::Result<(i64, i64)> {
    conn.query_row(
        "SELECT (SELECT COUNT(*) FROM main.sqlite_schema WHERE type='trigger'),
                (SELECT COUNT(*) FROM temp.sqlite_schema
                 WHERE type='trigger' AND name GLOB 'runner_move_fence_*')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
}

/// The code that refuses a write to `table` in the name of `session`.
fn refused(conn: &Connection, table: &str, key: &str, session: &str) -> String {
    conn.execute(
        &format!("UPDATE {table} SET {key}={key} WHERE {key}=?1"),
        [session],
    )
    .and_then(|_| {
        conn.execute(
            &format!("INSERT INTO {table} ({key}) VALUES (?1)"),
            [session],
        )
    })
    .map_or_else(|error| error.to_string(), |_| "written".into())
}

const ELSEWHERE: &str = cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE;

/// Every chat that moves or changes its harness leaves a fenced copy behind for good. A
/// person's computer has hundreds of them one day, and each write looks at the fences.
#[test]
fn a_hundred_chats_that_left_add_no_triggers() {
    let f = fixture();
    f.store
        .with_conn_fenced(|tx| {
            let (in_file, none) = triggers(tx)?;
            assert_eq!(none, 0, "a computer without moves has no fences");
            let first = left_behind(tx, 0)?;
            fences::install(tx, &first)?;
            let one = triggers(tx)?;
            assert!(one.1 > 100, "{one:?}");
            for n in 1..100 {
                let cut = left_behind(tx, n)?;
                fences::install(tx, &cut)?;
            }
            assert_eq!(triggers(tx)?, (in_file, one.1));
            for n in [0, 57, 99] {
                let native = refused(tx, "harness_delivery", "session", &format!("native-{n}"));
                assert!(native.contains(ELSEWHERE), "{native}");
                let left = refused(
                    tx,
                    "harness_runner_window_tag",
                    "session_ref",
                    &format!("left-{n}"),
                );
                assert!(left.contains(ELSEWHERE), "{left}");
            }
            let other = refused(tx, "harness_runner_window_tag", "session_ref", "in-use");
            assert!(!other.contains(ELSEWHERE), "{other}");
            // A host's id names no session of the runner's.
            let id = refused(tx, "harness_runner_window_tag", "session_ref", "native-57");
            assert!(!id.contains(ELSEWHERE), "{id}");
            // One of them comes back, and the others stay fenced.
            fences::remove(tx, &format!("{:032x}", 57))?;
            let back = refused(tx, "harness_runner_window_tag", "session_ref", "left-57");
            assert!(!back.contains(ELSEWHERE), "{back}");
            let still = refused(tx, "harness_runner_window_tag", "session_ref", "left-58");
            assert!(still.contains(ELSEWHERE), "{still}");
            Ok(())
        })
        .unwrap();
}

/// An event that was not sent yet when its chat moved away. The events of all chats go out in
/// their order, so it has to be stored, marked and pruned like any other.
#[test]
fn an_unsent_event_of_a_chat_that_left_holds_up_no_other() {
    let f = fixture();
    let rows = f.store.with_conn_fenced(|tx| {
        let cut = left_behind(tx, 1)?;
        fences::install(tx, &cut)?;
        tx.execute_batch(
            "INSERT INTO harness_event_body
               (event_key,event_name,body,digest,session_ref,retained_at)
               VALUES ('event','turn_ended','{}','digest','left-1',1);
             UPDATE harness_event_body SET published_at=2 WHERE event_key='event';",
        )?;
        tx.execute("DELETE FROM harness_event_body", [])
    });
    assert_eq!(rows.unwrap(), 1);
}

/// A transaction that fails takes the fences it set up with it, and the next one sets them up.
#[test]
fn fences_of_a_failed_transaction_are_gone_and_come_back() {
    let f = fixture();
    let failed = f.store.with_conn_fenced(|tx| {
        let cut = left_behind(tx, 1)?;
        fences::install(tx, &cut)?;
        Err::<(), _>(rusqlite::Error::InvalidQuery)
    });
    failed.unwrap_err();
    f.store
        .with_conn_fenced(|tx| {
            assert_eq!(triggers(tx)?.1, 0);
            let cut = left_behind(tx, 1)?;
            fences::install(tx, &cut)?;
            let left = refused(tx, "harness_runner_window_tag", "session_ref", "left-1");
            assert!(left.contains(ELSEWHERE), "{left}");
            Ok(())
        })
        .unwrap();
}

/// Builds up to 5ac46c8a8 wrote triggers into the file for each move. The first open drops
/// them, and the sessions stay fenced, there and after every later open.
#[test]
fn a_store_of_an_older_build_loses_its_triggers_and_keeps_its_fences() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("store.db");
    let left = "left-1";
    {
        let (store, _ledger) = crate::tests::open(&path);
        store
            .with_conn_fenced(|tx| {
                let cut = left_behind(tx, 1)?;
                for op in ["INSERT", "DELETE"] {
                    let row = if op == "INSERT" { "NEW" } else { "OLD" };
                    tx.execute_batch(&format!(
                        "CREATE TRIGGER \"runner_move_block_{cut}_{op}_harness_runner_window_tag\"
                         BEFORE {op} ON harness_runner_window_tag
                         WHEN {row}.session_ref IN (CAST(X'6C6566742D31' AS TEXT))
                         BEGIN SELECT RAISE(ABORT, 'session_held_elsewhere'); END;"
                    ))?;
                }
                Ok(())
            })
            .unwrap();
    }
    for _ in 0..2 {
        let (store, _ledger) = crate::tests::open(&path);
        let _runner_store = crate::runner::store::Store::open(store.clone()).unwrap();
        store
            .with_conn_fenced(|tx| {
                let old: i64 = tx.query_row(
                    "SELECT COUNT(*) FROM main.sqlite_schema WHERE name GLOB 'runner_move_*'
                     AND type='trigger'",
                    [],
                    |row| row.get(0),
                )?;
                assert_eq!(old, 0, "the file keeps no trigger of a move");
                let refused = refused(tx, "harness_runner_window_tag", "session_ref", left);
                assert!(refused.contains(ELSEWHERE), "{refused}");
                Ok(())
            })
            .unwrap();
    }
}
