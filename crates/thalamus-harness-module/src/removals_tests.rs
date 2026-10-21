//! The harness store's removals journal through the module's normal open
//! (`wire::open_ledger`): a removal recorded after a backup is replayed onto that
//! backup, a crash between the journal append and the erase is finished by the next
//! open, and a damaged journal stops the open with its reason name.

use std::path::{Path, PathBuf};

use cortexkit_store::{Migration, RemovalJournal, RemovalRecord, RemovalsHandler, SqliteStore};
use cortexkit_store_types::{Isolation, StorageBackend, StorageDescriptor};

use super::{HEAD_BACKUP_STREAM, REMOVALS};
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

/// The head-backup tables, created the way `Backup::open` creates them, holding the
/// streams `refs`.
fn add_streams(store: &SqliteStore, refs: &[&str]) {
    store
        .migrate(
            "harness_head_backup",
            &[Migration {
                version: 1,
                statements: include_str!("head_backup/schema.sql"),
            }],
        )
        .unwrap();
    store
        .with_conn(|c| {
            for reference in refs {
                c.execute("INSERT INTO hb_state VALUES (?1, '{}')", [reference])?;
                c.execute(
                    "INSERT INTO hb_head VALUES (?1, 'opencode', 'native', '/project')",
                    [reference],
                )?;
            }
            Ok(())
        })
        .unwrap();
}

/// The streams whose `hb_state` row a store file holds, read without opening it as a
/// store.
fn streams(path: &Path) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut statement = conn
        .prepare("SELECT ref FROM hb_state ORDER BY ref")
        .unwrap();
    let rows = statement
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<String>>>()
        .unwrap();
    rows
}

fn prune(store: &SqliteStore, reference: &str) -> RemovalRecord {
    store
        .remove(HEAD_BACKUP_STREAM, [reference], |tx, _| {
            crate::head_backup::erase_stream(tx, reference)
        })
        .unwrap()
}

fn backup(from: &Path, to: &Path) {
    let source = rusqlite::Connection::open(from).unwrap();
    let mut copy = rusqlite::Connection::open(to).unwrap();
    rusqlite::backup::Backup::new(&source, &mut copy)
        .unwrap()
        .run_to_completion(i32::MAX, std::time::Duration::ZERO, None)
        .unwrap();
}

/// Put `copy` where the stopped module's `store.db` was, as an operator restoring a
/// backup by hand would, leaving the journal beside it alone.
fn place_by_hand(copy: &Path, live: &Path) {
    for suffix in ["-wal", "-shm"] {
        let mut name = live.as_os_str().to_owned();
        name.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(name));
    }
    std::fs::copy(copy, live).unwrap();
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
    assert_eq!(super::reason(&refused), Some("removals_handler_required"));
}

#[test]
fn a_backup_from_before_a_prune_does_not_bring_the_stream_back_through_the_normal_open() {
    let dir = scratch("removals-restore");
    let path = dir.join("store.db");
    let copy = dir.join("before-prune.db");
    {
        let store = start(&path);
        add_streams(&store, &["kept", "pruned"]);
        backup(&path, &copy);
        let record = prune(&store, "pruned");
        assert_eq!(
            (record.seq, record.ids.as_slice()),
            (1, ["pruned".to_owned()].as_slice())
        );
    }
    assert_eq!(
        streams(&copy),
        ["kept", "pruned"],
        "the backup predates the prune"
    );
    place_by_hand(&copy, &path);
    let store = start(&path);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    drop(store);
    assert_eq!(streams(&path), ["kept"]);
}

#[test]
fn a_crash_between_the_journal_append_and_the_erase_is_finished_by_the_next_open() {
    let path = scratch("removals-crash").join("store.db");
    {
        let store = start(&path);
        add_streams(&store, &["kept", "pruned"]);
        // The erase fails after the record is synced, as a process killed between the
        // two steps would leave it: the record is durable and the rows are not erased.
        let error = store
            .remove(HEAD_BACKUP_STREAM, ["pruned"], |_, _| {
                Err(rusqlite::Error::InvalidQuery)
            })
            .unwrap_err();
        assert!(error.to_string().contains("record 1"), "{error}");
        assert_eq!(store.applied_removal_seq().unwrap(), 0);
    }
    assert_eq!(streams(&path), ["kept", "pruned"]);
    let store = start(&path);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    // The next removal follows on from the replayed one.
    assert_eq!(prune(&store, "kept").seq, 2);
    drop(store);
    assert!(streams(&path).is_empty());
}

#[test]
fn replaying_a_record_twice_erases_once_and_succeeds_both_times() {
    let path = scratch("removals-idempotent").join("store.db");
    let store = start(&path);
    add_streams(&store, &["kept", "pruned"]);
    let record = RemovalRecord {
        seq: 1,
        kind: HEAD_BACKUP_STREAM.into(),
        ids: vec!["pruned".into()],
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
    drop(store);
    assert_eq!(streams(&path), ["kept"]);
}

#[test]
fn a_replay_onto_a_copy_without_the_head_backup_tables_succeeds() {
    let path = scratch("removals-old-schema").join("store.db");
    let store = start(&path);
    let record = RemovalRecord {
        seq: 1,
        kind: HEAD_BACKUP_STREAM.into(),
        ids: vec!["pruned".into()],
        at_ms: 0,
    };
    store
        .with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            REMOVALS.replay(&tx, &record)?;
            tx.commit()
        })
        .unwrap();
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

/// Three journaled prunes, then the module stops.
fn three_prunes(label: &str) -> PathBuf {
    let path = scratch(label).join("store.db");
    let store = start(&path);
    add_streams(&store, &["a", "b", "c", "d"]);
    for reference in ["a", "b", "c"] {
        prune(&store, reference);
    }
    path
}

#[test]
fn a_torn_final_line_is_dropped_and_its_erase_never_runs() {
    let path = scratch("removals-torn").join("store.db");
    {
        let store = start(&path);
        add_streams(&store, &["a", "b"]);
        prune(&store, "a");
    }
    let complete = std::fs::read(journal(&path)).unwrap();
    // A crash part-way through appending record 2.
    let mut torn = complete.clone();
    torn.extend_from_slice(br#"{"seq":2,"kind":"head_backup_stream","ids":["b""#);
    std::fs::write(journal(&path), &torn).unwrap();

    let store = start(&path);
    assert_eq!(store.applied_removal_seq().unwrap(), 1);
    assert_eq!(
        std::fs::read(journal(&path)).unwrap(),
        complete,
        "the torn line must be cut away"
    );
    assert_eq!(
        prune(&store, "b").seq,
        2,
        "the next record reuses the torn one's number"
    );
}

#[test]
fn a_sequence_gap_stops_the_open_by_name() {
    let path = three_prunes("removals-gap");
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
    let path = three_prunes("removals-repeat");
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
    let path = three_prunes("removals-behind");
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
    let path = three_prunes("removals-missing");
    std::fs::remove_dir_all(journal(&path).parent().unwrap()).unwrap();
    let error = wire_error(&path);
    assert!(error.starts_with("removals_journal_missing: "), "{error}");
}

#[test]
fn a_journal_naming_another_owner_stops_the_open_by_name() {
    let path = three_prunes("removals-owner");
    let text = std::fs::read_to_string(journal(&path)).unwrap();
    std::fs::write(journal(&path), text.replacen(MODULE_ID, "someone-else", 1)).unwrap();
    let error = wire_error(&path);
    assert!(
        error.starts_with("removals_journal_owner_mismatch: "),
        "{error}"
    );
}
