//! The harness store's removals journal through the module's normal open
//! (`wire::open_ledger`): a crash between the journal append and the erase is finished
//! by the next open, records replay idempotently, and a damaged journal stops the open
//! with its reason name. That a replayed runner-session removal erases the session's
//! rows from a restored copy is covered by the runner's user-command removal tests.

use std::path::{Path, PathBuf};

use cortexkit_store::{RemovalJournal, RemovalRecord, RemovalsHandler, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

use crate::removals::{HEAD_BACKUP_STREAM, REMOVALS, RUNNER_SESSION};
use crate::{tests::scratch::scratch, wire, MODULE_ID};

fn descriptor(path: &Path) -> StorageDescriptor {
    StorageDescriptor {
        module_id: MODULE_ID.into(),
        storage_namespace: MODULE_ID.into(),
        isolation: Isolation::Module,
        backend: StorageBackend::Sqlite {
            path: path.display().to_string(),
        },
    }
}

fn journal(path: &Path) -> PathBuf {
    RemovalJournal::path(&descriptor(path)).unwrap()
}

/// The module's normal open. Returns the store with every other holder dropped, so
/// dropping it releases the lease.
fn start(path: &Path) -> std::sync::Arc<SqliteStore> {
    let (store, ledger) = crate::tests::open(path);
    drop(ledger);
    store
}

/// The ids of a runner-session removal for `session`, a session this store doesn't
/// hold, so its replay has nothing to erase.
fn ids(session: &str) -> [String; 4] {
    [session.into(), "lin".into(), "0".into(), "expired".into()]
}

/// Journal the removal of `session`, as runner retention does on expiry.
fn retire(store: &SqliteStore, session: &str) -> RemovalRecord {
    store
        .remove(RUNNER_SESSION, ids(session), |_, _| Ok(()))
        .unwrap()
}

/// How often SQLite prepared a cached statement again while it was run three times.
fn prepared_again(conn: &rusqlite::Connection) -> rusqlite::Result<i32> {
    let mut again = 0;
    for session in ["a", "b", "c"] {
        let mut statement = conn.prepare_cached(
            "SELECT record FROM harness_runner_session WHERE session_ref=?1 ORDER BY session_ref",
        )?;
        let _ = statement.exists([session])?;
        again = statement.get_status(rusqlite::StatementStatus::RePrepare);
    }
    Ok(again)
}

#[test]
fn a_cached_statement_is_prepared_once() {
    // Without the setting. SQLite prepares this statement again on macOS, but not on Linux.
    #[cfg(target_os = "macos")]
    {
        let plain = rusqlite::Connection::open_in_memory().unwrap();
        plain
            .execute_batch(
                "CREATE TABLE harness_runner_session(session_ref TEXT PRIMARY KEY, record TEXT)",
            )
            .unwrap();
        assert_eq!(
            prepared_again(&plain).unwrap(),
            2,
            "SQLite no longer needs the setting"
        );
    }

    let store = start(&scratch("removals-plan-once").join("store.db"));
    assert_eq!(store.with_read(prepared_again).unwrap(), 0);
    assert_eq!(store.with_conn(prepared_again).unwrap(), 0);
}

#[test]
fn the_first_open_adopts_the_journal_and_a_plain_open_is_then_refused() {
    let path = scratch("removals-adopt").join("store.db");
    drop(start(&path));
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    assert_eq!(text.lines().count(), 1, "a header and no records: {text}");
    assert!(text.contains(MODULE_ID), "{text}");
    let refused = cortexkit_store::open_sqlite(&descriptor(&path))
        .err()
        .expect("an open without the handler would skip the journal");
    assert_eq!(
        crate::removals::reason(&refused),
        Some("removals_handler_required")
    );
}

#[test]
fn a_crash_between_the_journal_append_and_the_erase_is_finished_by_the_next_open() {
    let path = scratch("removals-crash").join("store.db");
    {
        let store = start(&path);
        // The erase fails after the record is synced, as a process killed between the
        // two steps would leave it: the record is durable and the erase is not applied.
        let error = store
            .remove(RUNNER_SESSION, ids("expired"), |_, _| {
                Err(rusqlite::Error::InvalidQuery)
            })
            .unwrap_err();
        assert!(error.to_string().contains("record 1"), "{error}");
        assert_eq!(store.applied_removal_seq().unwrap(), 0);
    }
    let store = start(&path);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    // The next removal follows on from the replayed one.
    assert_eq!(retire(&store, "next").seq, 2);
}

#[test]
fn replaying_a_record_twice_succeeds_both_times() {
    let path = scratch("removals-idempotent").join("store.db");
    let store = start(&path);
    for kind in [RUNNER_SESSION, HEAD_BACKUP_STREAM] {
        let record = RemovalRecord {
            seq: 1,
            kind: kind.into(),
            ids: if kind == RUNNER_SESSION {
                ids("gone").to_vec()
            } else {
                vec!["stream".into()]
            },
            at_ms: 0,
        };
        for _ in 0..2 {
            store
                .with_conn(|c| {
                    let tx = c.unchecked_transaction()?;
                    REMOVALS.replay(&tx, &record)?;
                    tx.commit()
                })
                .unwrap();
        }
    }
}

#[test]
fn a_record_of_an_unknown_kind_stops_the_open() {
    let path = scratch("removals-unknown-kind").join("store.db");
    {
        let store = start(&path);
        store
            .remove("from_a_newer_build", ["x"], |_, _| Ok(()))
            .unwrap();
    }
    // Back to before the record, so the open has to replay it.
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute("UPDATE cortexkit_removals SET applied_removal_seq = 0", [])
            .unwrap();
    }
    let error = wire_error(&path);
    assert!(error.contains("from_a_newer_build"), "{error}");
}

/// The text `open_ledger` fails with, which is what the storage health detail shows.
fn wire_error(path: &Path) -> String {
    let ack = subc_protocol::ModuleHelloAckBody {
        resume_token: None,
        negotiated_ver: 2,
        subc_ops: vec![],
        subc_capabilities: vec![],
        machine_id: None,
        storage: Some(serde_json::to_value(descriptor(path)).unwrap()),
    };
    wire::open_ledger(&ack)
        .err()
        .expect("the open must be refused")
        .to_string()
}

/// Three journaled removals, then the module stops.
fn three_removals(label: &str) -> PathBuf {
    let path = scratch(label).join("store.db");
    let store = start(&path);
    for session in ["a", "b", "c"] {
        retire(&store, session);
    }
    path
}

#[test]
fn a_torn_final_line_is_dropped() {
    let path = scratch("removals-torn").join("store.db");
    {
        let store = start(&path);
        retire(&store, "a");
    }
    let complete = std::fs::read(journal(&path)).unwrap();
    // A crash part-way through appending record 2.
    let mut torn = complete.clone();
    torn.extend_from_slice(br#"{"seq":2,"kind":"runner_session","ids":["b""#);
    std::fs::write(journal(&path), &torn).unwrap();

    let store = start(&path);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    assert_eq!(
        std::fs::read(journal(&path)).unwrap(),
        complete,
        "the torn line must be cut away"
    );
    assert_eq!(
        retire(&store, "b").seq,
        2,
        "the next record reuses the torn one's number"
    );
}

#[test]
fn a_sequence_gap_stops_the_open_by_name() {
    let path = three_removals("removals-gap");
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    // Header, record 1, record 3: record 2 is lost.
    std::fs::write(
        journal(&path),
        format!("{}\n{}\n{}\n", lines[0], lines[1], lines[3]),
    )
    .unwrap();
    let error = wire_error(&path);
    assert!(
        error.starts_with("removals_journal_unreadable: "),
        "{error}"
    );
    assert!(error.contains("a sequence gap"), "{error}");
}

#[test]
fn a_repeated_sequence_stops_the_open_by_name() {
    let path = three_removals("removals-repeat");
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    std::fs::write(
        journal(&path),
        format!(
            "{}\n{}\n{}\n{}\n{}\n",
            lines[0], lines[1], lines[2], lines[2], lines[3]
        ),
    )
    .unwrap();
    let error = wire_error(&path);
    assert!(
        error.starts_with("removals_journal_unreadable: "),
        "{error}"
    );
    assert!(error.contains("a repeated sequence"), "{error}");
}

#[test]
fn a_journal_older_than_the_store_stops_the_open_by_name() {
    let path = three_removals("removals-behind");
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    std::fs::write(journal(&path), format!("{}\n{}\n", lines[0], lines[1])).unwrap();
    let error = wire_error(&path);
    assert!(
        error.starts_with("removals_journal_behind_store: "),
        "{error}"
    );
}

#[test]
fn a_missing_journal_stops_the_open_by_name() {
    let path = three_removals("removals-missing");
    std::fs::remove_dir_all(journal(&path).parent().unwrap()).unwrap();
    let error = wire_error(&path);
    assert!(error.starts_with("removals_journal_missing: "), "{error}");
}

#[test]
fn a_journal_naming_another_owner_stops_the_open_by_name() {
    let path = three_removals("removals-owner");
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    std::fs::write(journal(&path), text.replacen(MODULE_ID, "someone-else", 1)).unwrap();
    let error = wire_error(&path);
    assert!(
        error.starts_with("removals_journal_owner_mismatch: "),
        "{error}"
    );
}

/// The module's writer flushes checkpoints fully and commits plainly. On Apple
/// platforms cortexkit-store opens with both set to a full flush, so (0, 1) here is
/// this module's setting, not the default.
#[test]
fn the_writer_flushes_checkpoints_fully_and_commits_plainly() {
    let path = scratch("removals-flush").join("store.db");
    let store = start(&path);
    let (commit, checkpoint) = store
        .with_conn(|conn| {
            Ok((
                conn.pragma_query_value(None, "fullfsync", |row| row.get::<_, i64>(0))?,
                conn.pragma_query_value(None, "checkpoint_fullfsync", |row| row.get::<_, i64>(0))?,
            ))
        })
        .unwrap();
    assert_eq!((commit, checkpoint), (0, 1));
}
