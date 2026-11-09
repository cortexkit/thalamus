//! Sessions of a restored store on a host its holder kept across the restart (design §6,
//! case 8): the open leaves each listed and waiting, and its recovery checks it against the
//! host's history before anything else acts on it. In sync, ahead or behind, it keeps its
//! history line; only a divergence moves it to a new one.

use crate::high_water::runner_state::{settle_lost_sessions, OWNER};
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::send;
use crate::runner::Binding;
use serde_json::json;

/// The owner's binding on OpenCode 2 session `id`.
fn binding(id: &str) -> Binding {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(crate::opencode2::HARNESS, id);
    binding
}

/// The stand-in fixture, its host one a holder keeps.
fn held_fixture() -> Fixture {
    let f = fixture();
    f.host.held.store(true, std::sync::atomic::Ordering::SeqCst);
    f
}

/// A session on the fixture's host with one answered turn stored: its runner key and its
/// native id.
async fn answered(f: &Fixture, binding: &Binding) -> (String, String) {
    f.call(binding, "session.send", send("first turn", "first"))
        .await
        .unwrap();
    let key = binding.session_ref().unwrap();
    let native = f.runner.session(&key).unwrap().unwrap().host.unwrap().id.0;
    f.host.answer(&native, "done");
    f.observe(&key).await;
    assert!(
        f.runner.newest_stored_mid(&key).unwrap().is_some(),
        "the turn wasn't stored"
    );
    (key, native)
}

/// List `keys` as sessions a restored store left to repair, as the open that finds the
/// restore records them (`high_water_affected`).
fn list_restored(f: &Fixture, keys: &[&str]) {
    for key in keys {
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO high_water_affected (owner, subject, generation) VALUES (?1, ?2, 1)",
                    rusqlite::params![OWNER, key],
                )
                .map(drop)
            })
            .unwrap();
    }
}

/// A new instance on the same store, host and ledger, through its open's restore step
/// (`wire::restore_runner_sessions`), before its recovery runs.
fn reopen(f: &mut Fixture) {
    f.restart();
    settle_lost_sessions(
        &f.store,
        &crate::high_water::test_handle(&f.store),
        &mut crate::high_water::Transition(&f.runner),
    )
    .unwrap();
}

/// The sessions the store still lists as waiting for their repair.
fn listed(f: &Fixture) -> Vec<String> {
    crate::high_water::test_handle(&f.store)
        .affected(OWNER)
        .unwrap()
        .into_iter()
        .map(|affected| affected.subject)
        .collect()
}

/// The session's history line and whether it is flagged as recovering from a restore.
fn line(f: &Fixture, key: &str) -> (String, bool) {
    let session = f.runner.session(key).unwrap().unwrap();
    (session.lineage, session.restore_recovery)
}

/// A session whose held host holds exactly what the store holds keeps its history line:
/// the open leaves it alone, and its recovery reads only the first page of the host's
/// history and settles it. Nothing flags it as recovering, so it can park again.
#[tokio::test]
async fn a_held_session_in_sync_with_its_host_keeps_its_history_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    // A second turn, so the host's history is longer than the one page the check reads.
    f.call(&owner(), "session.send", send("second turn", "second"))
        .await
        .unwrap();
    f.host.answer(&native, "done again");
    f.observe(&key).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    reopen(&mut f);
    assert_eq!(
        line(&f, &key),
        before,
        "the open moved a held session before its host was read"
    );
    assert!(f.runner.restore_waits(&key));
    assert_eq!(
        listed(&f),
        vec![key.clone()],
        "the open settled it unchecked"
    );

    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "an in-sync session got a new history line"
    );
    assert!(!f.runner.restore_waits(&key));
    assert!(
        listed(&f).is_empty(),
        "the repaired session is still listed"
    );
    assert_eq!(
        f.host
            .history_ids_listed
            .load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the check read the host's history past its first page"
    );
}

/// A host that stored more after the store's copy was taken is ahead: the session keeps
/// its line, and the check reads the host only back to the store's newest message.
#[tokio::test]
async fn a_held_session_whose_host_is_ahead_keeps_its_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host.answer(&native, "stored after the copy");
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "a session that is ahead got a new line"
    );
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
}

/// A host whose newest message is an older one the store holds (an undo after the copy) is
/// behind: the session keeps its line.
#[tokio::test]
async fn a_held_session_whose_host_is_behind_keeps_its_line() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows
        .pop();
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert_eq!(
        line(&f, &key),
        before,
        "a session that is behind got a new line"
    );
    assert!(listed(&f).is_empty());
}

/// A host on another line than the store moves the session to a new history line, and
/// the held session's recovery then clears its restore flag, so it can park again.
#[tokio::test]
async fn a_diverged_held_session_gets_a_new_line_and_its_recovery_clears_the_restore_flag() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    f.host
        .sessions
        .lock()
        .unwrap()
        .get_mut(&native)
        .unwrap()
        .rows
        .last_mut()
        .unwrap()["id"] = json!("m-diverged");
    list_restored(&f, &[&key]);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    let (lineage, restoring) = line(&f, &key);
    assert_ne!(lineage, before.0, "a diverged session kept its line");
    assert!(
        !restoring,
        "the held session's recovery left its restore flag set"
    );
    assert!(listed(&f).is_empty());
}

/// A held host whose history can't be read leaves its session waiting, named on health,
/// and still listed, so a start that ends meanwhile finds it again. The next start that
/// can read the history repairs it.
#[tokio::test]
async fn an_unreadable_history_keeps_the_session_waiting_across_a_restart() {
    let mut f = held_fixture();
    let (key, native) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    f.host
        .history_unreadable
        .lock()
        .unwrap()
        .insert(native.clone());
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(f.runner.restore_waits(&key));
    let reason = f.runner.restore_unreadable_reason().unwrap_or_default();
    assert!(reason.contains(&key), "health doesn't name it: {reason:?}");
    let status = f.runner.recovery_status().to_string();
    assert!(
        status.contains(&key) && status.contains("restore_history_unreadable"),
        "its recovery isn't pending: {status}"
    );
    assert_eq!(
        listed(&f),
        vec![key.clone()],
        "an unrepaired session was settled"
    );
    assert_eq!(line(&f, &key), before);

    // The instance ends before it could read the history; the next one can.
    f.host.history_unreadable.lock().unwrap().clear();
    reopen(&mut f);
    assert!(
        f.runner.restore_waits(&key),
        "the next start lost the session"
    );
    f.runner.recover().await.unwrap();
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
    assert_eq!(line(&f, &key), before);
}

/// Sessions are repaired one by one: one whose host can't be read waits while another is
/// repaired and served.
#[tokio::test]
async fn one_session_waits_while_another_is_repaired() {
    let mut f = held_fixture();
    let (waiting, native) = answered(&f, &binding("s1")).await;
    let (served, _) = answered(&f, &binding("s2")).await;
    list_restored(&f, &[&waiting, &served]);
    f.host.history_unreadable.lock().unwrap().insert(native);
    reopen(&mut f);
    f.runner.recover().await.unwrap();
    assert!(f.runner.restore_waits(&waiting));
    assert!(
        !f.runner.restore_waits(&served),
        "one unreadable host gated the other session"
    );
    assert_eq!(listed(&f), [waiting]);
}

/// A session on a host no holder keeps moves to a new history line at the open, as every
/// session of a restored store did before.
#[tokio::test]
async fn a_session_on_a_host_no_holder_keeps_moves_at_the_open() {
    let mut f = fixture();
    let (key, _) = answered(&f, &owner()).await;
    let before = line(&f, &key);
    list_restored(&f, &[&key]);
    reopen(&mut f);
    let (lineage, restoring) = line(&f, &key);
    assert_ne!(lineage, before.0);
    assert!(restoring);
    assert!(!f.runner.restore_waits(&key));
    assert!(listed(&f).is_empty());
}
