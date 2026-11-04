use cortexkit_role_compaction::view::View;

use super::{CompactionStore, Stored};

fn open() -> (tempfile::TempDir, CompactionStore) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, CompactionStore::open(store).unwrap())
}

/// A session's views, outbox and window base are stored, so a module restart neither
/// loses a view nor reads the whole transcript again to find where its window starts.
#[test]
fn a_sessions_views_and_outbox_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let mut stored = Stored::default();
    stored.views.applied = Some(View::seal(3, Vec::new()));
    stored.views.base = Some(crate::neutral::views::WindowBase {
        through: "m40".into(),
        ordinal: 40,
        checkpoint: 77,
    });
    stored.outbox.wrote();
    {
        let (store, _ledger) = crate::tests::open(&path);
        let compaction = CompactionStore::open(store).unwrap();
        assert_eq!(compaction.load("s1").unwrap(), Stored::default());
        compaction.save("s1", &stored).unwrap();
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
    compaction.save("s1", &stored).unwrap();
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
