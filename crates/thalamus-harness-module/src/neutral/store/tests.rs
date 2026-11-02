use cortexkit_role_compaction::view::View;

use super::{CompactionStore, Stored};

fn open() -> (tempfile::TempDir, CompactionStore) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, CompactionStore::open(store).unwrap())
}

#[test]
fn a_sessions_views_and_outbox_survive_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let mut stored = Stored::default();
    stored.views.applied = Some(View::seal(3, Vec::new()));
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
