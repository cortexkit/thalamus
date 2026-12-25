use cortexkit_role_compaction::view::View;

use super::{CompactionStore, Stored};
use std::sync::Arc;

fn open() -> (tempfile::TempDir, CompactionStore) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, CompactionStore::open(store).unwrap())
}

#[test]
fn a_missing_number_floor_is_restored_on_open_before_loading_views() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let previous = CompactionStore::open(store.clone()).unwrap();
    previous.put("ordinary", &Stored::default()).unwrap();
    let mut admitted = Stored::default();
    Arc::make_mut(&mut admitted.views).import_tag_floor = Some(8);
    previous.put("has_floor", &admitted).unwrap();
    store.with_conn(|conn| conn.execute(
        "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES(?1,?2,'{\"seq\":0}','{}')",
        rusqlite::params!["missing", r#"{"requests":[{"at_ms":5,"estimate":9}]}"#],
    )).unwrap();
    drop(previous);

    let opened = CompactionStore::open_with_number_floor(
        store.clone(),
        |conn| {
            assert!(!conn.is_autocommit());
            Ok(vec!["missing".into(), "has_floor".into()])
        },
        |conn, session| {
            if session == "ordinary" {
                return Ok(None);
            }
            assert_eq!(session, "missing", "a stored floor needs no lookup");
            assert!(!conn.is_autocommit());
            Ok(Some(90))
        },
    )
    .unwrap();
    let serialized = |session| {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT views FROM runner_compaction_session WHERE session_ref=?1",
                    [session],
                    |row| row.get::<_, String>(0),
                )
            })
            .unwrap()
    };
    let restored: serde_json::Value = serde_json::from_str(&serialized("missing")).unwrap();
    assert_eq!(restored["import_tag_floor"], 90);
    assert_eq!(restored["requests"][0]["at_ms"], 5);
    assert_eq!(
        opened.load("missing").unwrap().views.import_tag_floor,
        Some(90)
    );
    assert_eq!(
        opened.load("has_floor").unwrap().views.import_tag_floor,
        Some(8)
    );
    assert_eq!(
        opened.load("ordinary").unwrap().views.import_tag_floor,
        None
    );
    assert!(!serialized("ordinary").contains("import_tag_floor"));
}

#[test]
fn ordinary_views_do_not_check_for_floors_at_open_or_on_cache_hits() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let previous = CompactionStore::open(store.clone()).unwrap();
    previous.put("ordinary", &Stored::default()).unwrap();
    store.with_conn(|conn| conn.execute(
        "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES('no_views','{}',0)",
        [],
    )).unwrap();
    drop(previous);

    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let opened = CompactionStore::open_with_number_floor(
        store,
        |_| Ok(Vec::new()),
        move |_, _| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(None)
        },
    )
    .unwrap();
    let sessions = crate::neutral::session::Compaction::new(opened);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    for session in ["ordinary", "no_views"] {
        let before = calls.load(Ordering::Relaxed);
        assert_eq!(sessions.views(session).unwrap().import_tag_floor, None);
        let after = calls.load(Ordering::Relaxed);
        assert_eq!(after, before + 1);
        for _ in 0..3 {
            assert_eq!(sessions.views(session).unwrap().import_tag_floor, None);
        }
        assert_eq!(calls.load(Ordering::Relaxed), after);
    }
}

#[test]
fn loading_uncached_views_restores_the_number_floor_to_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let opened = CompactionStore::open_with_number_floor(
        store.clone(),
        |_| Ok(Vec::new()),
        |_, session| Ok((session == "s1").then_some(0)),
    )
    .unwrap();
    assert_eq!(opened.load("s1").unwrap().views.import_tag_floor, Some(0));
    drop(opened);
    let reopened_without_source = CompactionStore::open(store).unwrap();
    assert_eq!(
        reopened_without_source
            .load("s1")
            .unwrap()
            .views
            .import_tag_floor,
        Some(0)
    );
}

/// A session's views, outbox and window base are stored, so a module restart neither
/// loses a view nor reads the whole transcript again to find where its window starts.
#[test]
fn a_sessions_views_and_outbox_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let mut stored = Stored::default();
    Arc::make_mut(&mut stored.views).applied = Some(View::seal(3, Vec::new()));
    Arc::make_mut(&mut stored.views).base = Some(crate::neutral::views::WindowBase {
        through: "m40".into(),
        ordinal: 40,
        checkpoint: 77,
    });
    stored.outbox.wrote();
    {
        let (store, _ledger) = crate::tests::open(&path);
        let compaction = CompactionStore::open(store).unwrap();
        assert_eq!(compaction.load("s1").unwrap(), Stored::default());
        compaction.put("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = CompactionStore::open(store).unwrap();
    assert_eq!(compaction.load("s1").unwrap(), stored);
    assert_eq!(compaction.load("s2").unwrap(), Stored::default());
}

#[test]
fn erasing_a_session_keeps_its_history_floor_which_only_rises() {
    let (_dir, compaction) = open();
    let mut stored = Stored::default();
    stored.outbox.wrote();
    compaction.put("s1", &stored).unwrap();
    compaction.raise_history_floor("s1", 4).unwrap();
    compaction.raise_history_floor("s1", 2).unwrap();
    assert_eq!(
        compaction.history_floor("s1").unwrap(),
        4,
        "a lower version never lowers it"
    );
    compaction.erase("s1").unwrap();
    assert_eq!(compaction.load("s1").unwrap(), Stored::default());
    assert_eq!(
        compaction.history_floor("s1").unwrap(),
        4,
        "a re-moved session starts above it"
    );
    assert_eq!(compaction.history_floor("s2").unwrap(), 0);
}

/// A revert can give a removed part's number to a new part. A reference keeps the part
/// its number named when the reply was written, before or after the reuse.
#[test]
fn a_reused_number_resolves_to_the_part_shown_at_the_time() {
    let (_dir, store) = open();
    let first = [(5, "m1".to_owned(), "0".to_owned())];
    store.record_numbers("s1", 100, &first).unwrap();
    // Shown again unchanged: no new record.
    store.record_numbers("s1", 150, &first).unwrap();
    store
        .record_numbers("s1", 200, &[(5, "m2".to_owned(), "1".to_owned())])
        .unwrap();
    let named = |at| store.numbered("s1", 5, at).unwrap();
    assert_eq!(named(99), None);
    assert_eq!(named(150), Some(("m1".to_owned(), "0".to_owned())));
    assert_eq!(named(199), Some(("m1".to_owned(), "0".to_owned())));
    assert_eq!(named(200), Some(("m2".to_owned(), "1".to_owned())));
    assert_eq!(store.numbered("s2", 5, 300).unwrap(), None);
    store.erase("s1").unwrap();
    assert_eq!(named(300), None);
}

/// A session stored by a build that kept its outbox and Setup status in the views' row,
/// and its requests inside the views, loads as that build left it. Its first save moves
/// them to the progress row, and the old row keeps them as they were, for a build rolled
/// back to; later changes go to the progress row only.
#[test]
fn an_older_builds_row_moves_its_outbox_setup_and_requests_on_the_first_save() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let compaction = CompactionStore::open(store.clone()).unwrap();
    let old_outbox = r#"{"seq":4,"dirty":true}"#;
    let old_setup = r#"{"ready":true}"#;
    store
        .with_conn(|conn| {
            conn.execute(
                "INSERT INTO runner_compaction_session(session_ref,views,outbox,setup) VALUES(?1,?2,?3,?4)",
                rusqlite::params![
                    "s1",
                    r#"{"requests":[{"at_ms":5,"estimate":9}],"moved":{"through":"m1","checkpoint":2}}"#,
                    old_outbox,
                    old_setup
                ],
            )
        })
        .unwrap();
    let old_row = || {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT views,outbox,setup FROM runner_compaction_session WHERE session_ref='s1'",
                    [],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, String>(2)?)),
                )
            })
            .unwrap()
    };
    let before = old_row();

    let mut loaded = compaction.load_to_change("s1").unwrap();
    assert_eq!(loaded.outbox.seq, 4);
    assert!(loaded.outbox.dirty && loaded.setup.ready);
    assert_eq!(loaded.requests.len(), 1);
    assert_eq!(loaded.requests[0].at_ms, 5);
    assert_eq!(loaded.requests[0].estimate, Some(9));
    assert!(loaded.views.moved.is_some());
    let migrated = loaded.clone();
    compaction.save("s1", &mut loaded).unwrap();
    assert_eq!(
        compaction.load("s1").unwrap(),
        migrated,
        "moving the state changed it"
    );
    assert_eq!(old_row(), before, "the move rewrote the old row");

    loaded.outbox.seq = 5;
    loaded.requests.clear();
    compaction.save("s1", &mut loaded).unwrap();
    let reloaded = compaction.load("s1").unwrap();
    assert_eq!(reloaded.outbox.seq, 5);
    assert!(
        reloaded.requests.is_empty(),
        "the old row's requests came back"
    );
    assert_eq!(old_row(), before, "a state change rewrote the views' row");
}

#[test]
fn cached_views_follow_committed_writes_and_erase() {
    let (_dir, compaction) = open();
    let empty = compaction.load("s1").unwrap();
    let mut stored = Stored::default();
    Arc::make_mut(&mut stored.views).pending = Some(View::seal(1, vec![]));
    compaction.put("s1", &stored).unwrap();
    let first = compaction.load("s1").unwrap();
    assert_eq!(first.views.pending.as_ref().unwrap().version, 1);
    assert!(!Arc::ptr_eq(&empty.views, &first.views));

    let mut loaded = compaction.load_to_change("s1").unwrap();
    assert!(Arc::ptr_eq(&loaded.views, &first.views));
    assert!(Arc::ptr_eq(&loaded.views, &loaded.saved_views));
    Arc::make_mut(&mut loaded.views).pending = Some(View::seal(2, vec![]));
    compaction.save("s1", &mut loaded).unwrap();
    let next = compaction.load("s1").unwrap();
    assert_eq!(next.views.pending.as_ref().unwrap().version, 2);
    assert!(Arc::ptr_eq(&next.views, &loaded.saved_views));
    assert_eq!(first.views.pending.as_ref().unwrap().version, 1);
    compaction.erase("s1").unwrap();
    assert!(!compaction.views.lock().unwrap().contains_key("s1"));
    assert_eq!(compaction.load("s1").unwrap(), Stored::default());
    assert_eq!(
        compaction.parse_count(),
        0,
        "writes populate the cache without parsing"
    );
}

#[test]
fn a_failed_views_transaction_keeps_the_cached_committed_views() {
    let (_dir, compaction) = open();
    let mut original = Stored::default();
    Arc::make_mut(&mut original.views).pending = Some(View::seal(1, vec![]));
    compaction.put("s1", &original).unwrap();
    compaction
        .store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER refuse_progress BEFORE INSERT ON runner_compaction_progress
         BEGIN SELECT RAISE(ABORT, 'injected progress failure'); END;",
            )
        })
        .unwrap();

    let mut loaded = compaction.load_to_change("s1").unwrap();
    Arc::make_mut(&mut loaded.views).pending = Some(View::seal(2, vec![]));
    loaded.setup.ready = true;
    for result in [
        compaction.save("s1", &mut loaded),
        compaction.put("s1", &loaded),
    ] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("injected progress failure"));
        let next = compaction.load("s1").unwrap();
        assert!(Arc::ptr_eq(&next.views, &original.views));
        assert!(Arc::ptr_eq(&loaded.saved_views, &original.views));
        let disk: String = compaction
            .store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT views FROM runner_compaction_session WHERE session_ref='s1'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            serde_json::from_str::<super::Views>(&disk).unwrap(),
            *next.views
        );
        assert_eq!(next, original);
    }
    compaction
        .store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER refuse_erase BEFORE DELETE ON runner_compaction_progress
         BEGIN SELECT RAISE(ABORT, 'injected erase failure'); END;",
            )
        })
        .unwrap();
    assert!(compaction
        .erase("s1")
        .unwrap_err()
        .to_string()
        .contains("injected erase failure"));
    assert_eq!(compaction.load("s1").unwrap(), original);
}

#[test]
fn a_blocked_session_save_does_not_block_other_sessions_cached_or_uncached_fetches() {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };
    let (_dir, compaction) = open();
    let compaction = Arc::new(compaction);
    let cached = compaction.load("cached").unwrap();
    let mut stored = Stored::default();
    Arc::make_mut(&mut stored.views).pending = Some(View::seal(7, vec![]));
    compaction.put("uncached", &stored).unwrap();
    compaction.views.lock().unwrap().remove("uncached");
    let mut loaded = compaction.load_to_change("blocked").unwrap();
    loaded.setup.ready = true;
    let slot = compaction.slot("blocked");
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let writer = {
        let store = compaction.store.clone();
        std::thread::spawn(move || {
            store
                .with_conn(|_| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                })
                .unwrap()
        })
    };
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let saving = {
        let compaction = compaction.clone();
        std::thread::spawn(move || compaction.save("blocked", &mut loaded).unwrap())
    };
    let deadline = Instant::now() + Duration::from_secs(2);
    while slot.try_lock().is_ok() {
        assert!(Instant::now() < deadline, "save never took its slot");
        std::thread::yield_now();
    }
    let (fetched_tx, fetched_rx) = mpsc::channel();
    let fetching = {
        let compaction = compaction.clone();
        std::thread::spawn(move || {
            fetched_tx
                .send((
                    compaction.load("cached").unwrap(),
                    compaction.load("uncached").unwrap(),
                ))
                .unwrap()
        })
    };
    let result = fetched_rx.recv_timeout(Duration::from_millis(100));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    saving.join().unwrap();
    fetching.join().unwrap();
    let (hit, miss) = result.expect("another session's fetch waited for the writer");
    assert!(Arc::ptr_eq(&hit.views, &cached.views));
    assert_eq!(miss, stored);
    assert_eq!(compaction.parse_count(), 1);
}

#[test]
fn a_fetch_with_an_old_slot_retries_after_erase() {
    let (_dir, compaction) = open();
    let compaction = Arc::new(compaction);
    compaction.load("s1").unwrap();
    let cloned = Arc::new(std::sync::Barrier::new(2));
    let erased = Arc::new(std::sync::Barrier::new(2));
    let fetching = {
        let compaction = compaction.clone();
        let cloned = cloned.clone();
        let erased = erased.clone();
        std::thread::spawn(move || {
            let old = compaction.slot("s1");
            cloned.wait();
            erased.wait();
            let fetched = compaction
                .with_slot_from("s1", old.clone(), |slot, _| {
                    compaction.fetch_cached("s1", &mut slot.cached)
                })
                .unwrap()
                .0;
            assert!(old.lock().unwrap().retired);
            assert!(old.lock().unwrap().cached.is_none());
            fetched
        })
    };
    cloned.wait();
    compaction.erase("s1").unwrap();
    let later = compaction.load("s1").unwrap();
    erased.wait();
    let fetched = fetching.join().unwrap();
    assert!(Arc::ptr_eq(&later.views, &fetched.views));
}

#[test]
fn erase_then_write_starts_from_a_fresh_empty_slot() {
    let (_dir, compaction) = open();
    let mut stored = Stored::default();
    Arc::make_mut(&mut stored.views).pending = Some(View::seal(1, vec![]));
    compaction.put("s1", &stored).unwrap();
    let old = compaction.slot("s1");
    compaction.erase("s1").unwrap();
    let fresh = compaction.slot("s1");
    assert!(!Arc::ptr_eq(&old, &fresh));
    assert!(fresh.lock().unwrap().cached.is_none());
    assert!(!fresh.lock().unwrap().retired);
    Arc::make_mut(&mut stored.views).pending = Some(View::seal(2, vec![]));
    compaction.put("s1", &stored).unwrap();
    assert!(Arc::ptr_eq(
        &compaction.load("s1").unwrap().views,
        &stored.views
    ));
    assert!(old.lock().unwrap().cached.is_none());
}
