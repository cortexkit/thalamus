//! Case 8's sequences: the store S = [a, b, c] (oldest first) against host histories H.

use crate::runner::restored::reconcile;
use crate::runner::restored::Reconciled;
use crate::runner::restored::Standing;

/// Reconcile `host` (oldest first) against `store` (oldest first), reading the host two ids
/// a page, newest first.
fn run(store: &[&str], host: &[&str]) -> Reconciled {
    let newest_first: Vec<String> = host.iter().rev().map(|id| (*id).to_owned()).collect();
    let stored: Vec<String> = store.iter().map(|id| (*id).to_owned()).collect();
    let page = |cursor: Option<String>| {
        let start: usize = cursor.map_or(0, |at| at.parse().unwrap());
        let ids: Vec<String> = newest_first.iter().skip(start).take(2).cloned().collect();
        let end = start + ids.len();
        let next = (end < newest_first.len()).then(|| end.to_string());
        async move { Ok::<_, ()>((ids, next)) }
    };
    futures_util::FutureExt::now_or_never(reconcile(
        store.last().copied(),
        |id| Ok(stored.iter().any(|each| each == id)),
        page,
    ))
    .unwrap()
    .unwrap()
}

const S: &[&str] = &["a", "b", "c"];

#[test]
fn the_same_history_is_in_sync() {
    assert_eq!(
        run(S, &["a", "b", "c"]),
        Reconciled {
            standing: Standing::InSync,
            read: 1,
            unstored: vec![],
            boundary: Some("c".into()),
        }
    );
    assert_eq!(
        run(&[], &[]),
        Reconciled {
            standing: Standing::InSync,
            read: 0,
            unstored: vec![],
            boundary: None,
        }
    );
}

/// A host whose history holds the store's newest further back is ahead, whatever lies
/// before that id: the read stops there.
#[test]
fn a_host_with_newer_messages_is_ahead_and_read_only_back_to_the_stores_newest() {
    assert_eq!(
        run(S, &["a", "b", "c", "d"]),
        Reconciled {
            standing: Standing::Ahead(vec!["d".into()]),
            read: 2,
            unstored: vec!["d".into()],
            boundary: Some("c".into()),
        }
    );
    assert_eq!(
        run(S, &["a", "x", "c", "d"]),
        Reconciled {
            standing: Standing::Ahead(vec!["d".into()]),
            read: 2,
            unstored: vec!["d".into()],
            boundary: Some("c".into()),
        }
    );
    let long: Vec<String> = (0..1000).map(|n| format!("old{n}")).collect();
    let mut host: Vec<&str> = long.iter().map(String::as_str).collect();
    host.extend(["a", "b", "c", "d", "e"]);
    assert_eq!(
        run(S, &host),
        Reconciled {
            standing: Standing::Ahead(vec!["d".into(), "e".into()]),
            read: 3,
            unstored: vec!["d".into(), "e".into()],
            boundary: Some("c".into()),
        },
        "the read went past the store's newest message"
    );
}

/// A host whose newest message is an older one the store holds is behind: an undo after
/// the store's copy was taken.
#[test]
fn a_host_lacking_the_stores_newest_messages_is_behind() {
    assert_eq!(
        run(S, &["a", "b"]),
        Reconciled {
            standing: Standing::Behind,
            read: 1,
            unstored: vec![],
            boundary: Some("b".into()),
        }
    );
}

/// A host that reached a message the store holds only through others it doesn't, or whose
/// history holds none of the store's, is on another line. The messages it holds after the
/// last one the store holds are the ones the store lacks.
#[test]
fn a_host_on_another_line_is_diverged() {
    assert_eq!(
        run(S, &["a", "b", "x"]),
        Reconciled {
            standing: Standing::Diverged,
            read: 2,
            unstored: vec!["x".into()],
            boundary: Some("b".into()),
        }
    );
    assert_eq!(
        run(S, &["x", "y"]),
        Reconciled {
            standing: Standing::Diverged,
            read: 2,
            unstored: vec!["x".into(), "y".into()],
            boundary: None,
        }
    );
}

/// With no stored message, the host's whole history is ahead.
#[test]
fn a_store_with_no_message_takes_the_hosts_whole_history_as_ahead() {
    assert_eq!(
        run(&[], &["a", "b"]),
        Reconciled {
            standing: Standing::Ahead(vec!["a".into(), "b".into()]),
            read: 2,
            unstored: vec!["a".into(), "b".into()],
            boundary: None,
        }
    );
}

#[path = "tests/held.rs"]
mod held;
