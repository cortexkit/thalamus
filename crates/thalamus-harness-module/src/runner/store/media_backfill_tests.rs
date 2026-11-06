use super::*;
use serde_json::json;

fn version(store: &Store, reference: &str) -> u64 {
    store
        .read(reference, |tx| tx.session::<Value>())
        .unwrap()
        .unwrap()["history_version"]
        .as_u64()
        .unwrap()
}

fn queued(store: &Store) -> Vec<String> {
    store
        .db
        .with_read(|c| {
            c.prepare("SELECT session_ref FROM harness_runner_media_backfill ORDER BY session_ref")?
                .query_map([], |r| r.get(0))?
                .collect()
        })
        .unwrap()
}

/// A store last served under display rules 3 puts exactly its live OpenCode 2 sessions on
/// the backfill's list at the next start, raising none of them yet: which of them hold
/// a tool-result image stored without a media record is known only once their messages
/// are read back. The next start finds the rules applied and queues nothing again, and
/// the pass is recorded finished once the list is empty, and only then.
#[test]
fn a_start_queues_each_live_opencode2_session_once_and_raises_none() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    let sessions = [
        ("oc2", crate::opencode2::HARNESS, false),
        ("oc2-gone", crate::opencode2::HARNESS, true),
        ("pi", "pi", false),
        ("oc1", "opencode", false),
    ];
    for (reference, harness, expired) in sessions {
        store
            .write(reference, |tx| {
                tx.put_session(
                    &json!({"lineage": format!("lin_{reference}"), "harness": harness,
                        "expired_at": if expired { json!(9) } else { Value::Null }}),
                    1,
                )
            })
            .unwrap();
    }
    store
        .db
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=3;
                 UPDATE harness_runner_media_backfill_totals SET finished=0;",
            )
        })
        .unwrap();
    let before: Vec<u64> = sessions.iter().map(|s| version(&store, s.0)).collect();
    assert_eq!(store.raise_history_for_display_rules(2).unwrap(), 0);
    assert_eq!(
        queued(&store),
        ["oc2"],
        "only a live OpenCode 2 session is checked"
    );
    let after: Vec<u64> = sessions.iter().map(|s| version(&store, s.0)).collect();
    assert_eq!(
        after, before,
        "the start raised a session it hasn't checked"
    );
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Pending);

    // A second start: the rules are applied, so nothing is queued again.
    store
        .write("oc2", |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_media_backfill WHERE session_ref=?1",
                [tx.session_ref],
            )
        })
        .unwrap();
    assert_eq!(store.raise_history_for_display_rules(3).unwrap(), 0);
    assert!(
        queued(&store).is_empty(),
        "a second start queued the session again"
    );
    assert_eq!(
        store.settle_media_backfill().unwrap(),
        Settled::Finished(Fixed::default())
    );
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Done);
}

/// A store with no OpenCode 2 session records the pass finished at the start itself.
#[test]
fn a_store_without_opencode2_sessions_has_nothing_to_check() {
    let dir = tempfile::tempdir().unwrap();
    let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let store = Store::open(db).unwrap();
    store
        .db
        .with_conn(|c| c.execute("UPDATE harness_runner_display_rules SET applied=3", []))
        .unwrap();
    store.raise_history_for_display_rules(2).unwrap();
    assert_eq!(store.settle_media_backfill().unwrap(), Settled::Done);
}
