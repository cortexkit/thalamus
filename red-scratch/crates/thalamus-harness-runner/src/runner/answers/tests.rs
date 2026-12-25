//! A plugin request answered once per request id: a repeat gets the kept answer while the
//! store's restore epoch and the session's plan generation are unchanged, and is computed
//! again after a plan change or a restore.
use crate::runner::stand_in::{fixture, owner};
use crate::runner::tests::{send, worker_plan};
use crate::runner::Runner;
use crate::RunnerAssembly;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

const ROUTE: &str = "/pi/step";

/// A runner with no host over the store at `path`, opened as a start opens it: the ledger
/// first, with the store's high-water check, then the runner on that check's handle.
fn runner_at(
    path: &std::path::Path,
) -> (Arc<Runner>, std::sync::Weak<cortexkit_store::SqliteStore>) {
    let (store, ledger) = crate::tests::open(path);
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let weak = Arc::downgrade(&store);
    let runner = Runner::with_hosts(store, high_water, ledger, BTreeMap::new(), None).unwrap();
    (runner, weak)
}

/// Answer request `id` on `runner` with a handler that counts its runs in `runs` and
/// answers the count.
async fn answer(runner: &Runner, session: &str, id: &str, runs: &AtomicU32) -> Value {
    runner
        .answer_once(session, ROUTE, id, || async {
            let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
            Ok::<_, &'static str>(json!({ "run": run }))
        })
        .await
        .unwrap()
}

/// Only the newest eight answers of a session's route are kept: a repeat of an older
/// request runs its route again.
#[tokio::test]
async fn only_the_newest_eight_answers_of_a_route_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _) = runner_at(&dir.path().join("store.db"));
    let runs = AtomicU32::new(0);
    let kept = 8;
    for id in 0..=kept {
        answer(&runner, "s", &format!("id-{id}"), &runs).await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), kept + 1);
    // The newest and the oldest still kept are answered from the store.
    answer(&runner, "s", &format!("id-{kept}"), &runs).await;
    answer(&runner, "s", "id-1", &runs).await;
    assert_eq!(runs.load(Ordering::SeqCst), kept + 1);
    // The first one was dropped, so its repeat runs the route.
    assert_eq!(
        answer(&runner, "s", "id-0", &runs).await,
        json!({"run": kept + 2})
    );
}

#[tokio::test]
async fn a_repeated_request_id_gets_the_kept_answer_and_the_route_runs_once() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _) = runner_at(&dir.path().join("store.db"));
    let runs = AtomicU32::new(0);
    assert_eq!(
        answer(&runner, "s", "first", &runs).await,
        json!({"run": 1})
    );
    assert_eq!(
        answer(&runner, "s", "first", &runs).await,
        json!({"run": 1})
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    // Another request id, or the same id in another session, runs the route.
    assert_eq!(
        answer(&runner, "s", "second", &runs).await,
        json!({"run": 2})
    );
    assert_eq!(
        answer(&runner, "t", "first", &runs).await,
        json!({"run": 3})
    );
}

#[tokio::test]
async fn a_duplicate_in_flight_waits_for_the_first_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _) = runner_at(&dir.path().join("store.db"));
    let runs = Arc::new(AtomicU32::new(0));
    let ask = |runner: Arc<Runner>, runs: Arc<AtomicU32>| async move {
        runner
            .answer_once("s", ROUTE, "once", || async {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                let run = runs.fetch_add(1, Ordering::SeqCst) + 1;
                Ok::<_, &'static str>(json!({ "run": run }))
            })
            .await
            .unwrap()
    };
    let (first, second) = tokio::join!(
        ask(runner.clone(), runs.clone()),
        ask(runner.clone(), runs.clone())
    );
    assert_eq!((first, second), (json!({"run": 1}), json!({"run": 1})));
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_refused_request_is_not_kept_and_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let (runner, _) = runner_at(&dir.path().join("store.db"));
    let refused = runner
        .answer_once("s", ROUTE, "id", || async {
            Err::<Value, _>("shim_unavailable")
        })
        .await;
    assert_eq!(refused, Err("shim_unavailable"));
    let runs = AtomicU32::new(0);
    assert_eq!(answer(&runner, "s", "id", &runs).await, json!({"run": 1}));
}

/// The session's plan generation changes (here its plan identity is replaced, as a plan
/// change accepts a new one): a repeat of a request id answered under the old plan is
/// computed again, so its answer is the new plan's.
#[tokio::test]
async fn after_a_plan_change_the_same_request_id_is_computed_again() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    let reference = owner().session_ref().unwrap();
    assert!(f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .plan_identity
        .is_some());
    let runs = AtomicU32::new(0);
    assert_eq!(
        answer(&f.runner, &reference, "id", &runs).await,
        json!({"run": 1})
    );
    assert_eq!(
        answer(&f.runner, &reference, "id", &runs).await,
        json!({"run": 1})
    );
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx
                .session::<crate::runner::SessionRecord>()?
                .expect("the session's record");
            session.plan_identity = Some("another plan".into());
            tx.put_session(&session, 0)
        })
        .unwrap();
    assert_eq!(
        answer(&f.runner, &reference, "id", &runs).await,
        json!({"run": 2})
    );
    assert_eq!(
        answer(&f.runner, &reference, "id", &runs).await,
        json!({"run": 2})
    );
}

/// An answer kept before a restore is never replayed after it. The module's next start
/// over a restored store finds its high-water sidecar describing a store it no longer has
/// (here the sidecar is lost, one of the cases the check scrubs for), takes a new restore
/// epoch, and the same request id is computed again.
#[tokio::test]
async fn after_a_restore_a_kept_answer_is_never_replayed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    let runs = AtomicU32::new(0);
    let (runner, store) = runner_at(&path);
    let before = runner.store.epoch();
    assert_eq!(answer(&runner, "s", "id", &runs).await, json!({"run": 1}));
    drop(runner);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while store.strong_count() > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the first start still holds the store"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    std::fs::remove_file(thalamus_high_water::sidecar_path(&path)).unwrap();
    let (runner, _) = runner_at(&path);
    assert_ne!(
        runner.store.epoch(),
        before,
        "the start after the restore kept the epoch"
    );
    assert_eq!(answer(&runner, "s", "id", &runs).await, json!({"run": 2}));
    assert_eq!(answer(&runner, "s", "id", &runs).await, json!({"run": 2}));
}
