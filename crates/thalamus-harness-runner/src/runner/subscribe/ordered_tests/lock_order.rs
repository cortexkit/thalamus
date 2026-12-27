//! Forced interleavings of display writes with other store writes. A guard taken inside
//! a store write (the display lock, the session-event publisher's queue) must be
//! released before anything can take the store's writer again, or two threads wait on
//! each other for good. Each test stops threads at named points (`store::pause`) to
//! build the interleaving deterministically, then waits a bounded time for released
//! threads to finish: only a deadlock runs out that time.
use super::*;
use crate::runner::block_order::WindowBlocks;
use crate::runner::store::pause::{self, Point};
use crate::session_events::{Publisher, Unreported};
use std::sync::mpsc;
use std::time::Duration;

/// How long a released thread may take before the test calls it stuck. A thread that
/// can finish does so in well under a second.
const STUCK: Duration = Duration::from_secs(30);

/// One thread stopped at a pause point: the test hears when it got there and lets it go.
struct Gate {
    reached: mpsc::Receiver<()>,
    go: mpsc::Sender<()>,
}

impl Gate {
    fn wait(&self, what: &str) {
        self.reached
            .recv_timeout(STUCK)
            .unwrap_or_else(|_| panic!("{what} never reached its pause point"));
    }

    fn release(&self) {
        self.go.send(()).unwrap();
    }
}

/// A gate, and the hook to arm with [`pause::on`] on the thread it stops.
fn gate() -> (Gate, impl FnOnce() + Send + 'static) {
    let (reached_tx, reached) = mpsc::channel();
    let (go, go_rx) = mpsc::channel::<()>();
    let hook = move || {
        reached_tx.send(()).unwrap();
        let _ = go_rx.recv();
    };
    (Gate { reached, go }, hook)
}

fn live_run(f: &stand_in::Fixture, reference: &str) -> String {
    f.runner
        .store
        .snapshot(reference, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .pop()
                .expect("the prompt has a run")
                .run_id)
        })
        .unwrap()
}

/// A stored reply of `run` for the window write to seal: still waiting for its display
/// end, so the seal stays pending, but sealed under the display lock all the same.
fn window_seal(run: &str) -> Vec<(String, Option<String>, WindowBlocks)> {
    vec![(
        REPLY.to_owned(),
        Some(run.to_owned()),
        WindowBlocks {
            parts: Vec::new(),
            error: None,
        },
    )]
}

/// Thread A stores a window with block order on and stops right after its commit,
/// holding the display lock it took inside the transaction; its write logged a run start,
/// so it has a turn notice to queue. Thread B, live intake, then takes the store's writer
/// and stops just before it locks the display. Released, A must finish without the store
/// (B holds it) and let B have the display lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_window_write_and_live_intake_never_wait_on_each_other() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    activate_run(&f, &reference);
    let run = live_run(&f, &reference);
    let publisher = Publisher::open(f.store.clone(), &Unreported).unwrap();
    f.runner.set_step_publisher(publisher.clone());

    // B: live intake, stopped once before its control write and once inside it.
    let (b_before_write, b_before_write_hook) = gate();
    let (b_holds_store, b_holds_store_hook) = gate();
    let (b_done_tx, b_done) = mpsc::channel();
    let (runner, session, runtime) = (
        f.runner.clone(),
        reference.clone(),
        tokio::runtime::Handle::current(),
    );
    std::thread::spawn(move || {
        pause::on(Point::IngestBeforeWrite, b_before_write_hook);
        pause::on(Point::IngestBeforeDisplayLock, b_holds_store_hook);
        let batch = EventBatch {
            batch: vec![control(json!({"type":"message_started", "mid":"m_intake"}))],
            gap: false,
        };
        let _ = b_done_tx.send(runtime.block_on(runner.ingest_events(&session, batch)));
    });
    // B has taken its display orders, so it next needs the display lock inside its write.
    b_before_write.wait("live intake");

    // A: the sealed window write, stopped after its commit.
    let (a_committed, a_committed_hook) = gate();
    let (a_done_tx, a_done) = mpsc::channel();
    let (runner, session) = (f.runner.clone(), reference.clone());
    std::thread::spawn(move || {
        pause::on(Point::WriteCommitted, a_committed_hook);
        let written = runner.write_sealed_window(
            &session,
            crate::runner::host::OPENCODE2,
            Some(1),
            WindowRows::Live,
            |tx| {
                tx.event(json!({"event":"run_started", "run_id":run}));
                Ok(((), window_seal(&run)))
            },
        );
        let _ = a_done_tx.send(written.map_err(|error| error.to_string()));
    });
    a_committed.wait("the sealed window write");
    b_before_write.release();
    b_holds_store.wait("live intake's store write");
    a_committed.release();
    b_holds_store.release();

    a_done
        .recv_timeout(STUCK)
        .expect("deadlock: the sealed window write never finished")
        .unwrap();
    b_done
        .recv_timeout(STUCK)
        .expect("deadlock: live intake never finished")
        .unwrap();
    // The write did have a notice to queue after its commit, the step that used to store
    // its body and so take the store's writer again.
    let queued = tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(1))
        .await
        .expect("the run start's notice was not queued");
    assert!(
        queued
            .iter()
            .any(|notice| notice.event_name == "turn_started"),
        "{queued:?}"
    );
}

/// A sealed window write that ends a run whose status shows a wait: once the run's end
/// commits, the wait is cleared and readers are told through the display. That must not
/// happen while the same thread still holds the display lock the write took.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sealed_window_write_that_ends_a_waiting_run_finishes() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let reference = owner.session_ref().unwrap();
    enable_block_order(&f);
    activate_run(&f, &reference);
    let run = live_run(&f, &reference);
    // The reply's first block was announced, so the window write seals it.
    ingest(
        &f,
        &owner,
        vec![block_started(BlockMessage::Mid(REPLY), 0, "text", None)],
    )
    .await;
    f.runner.host_retry_scheduled(
        &reference,
        crate::runner::host_retry::RetryScheduled {
            when: crate::runner::host_retry::RetryTime::After(60_000),
            attempt: 1,
            reason: cortexkit_role_llm_runner::run::RunReason::ProviderRetry,
            status: None,
        },
    );
    assert!(
        f.runner.run_wait(&reference, &run).1.is_some(),
        "the run must show a wait for its end to clear"
    );

    let (done_tx, done) = mpsc::channel();
    let (runner, session, ended) = (f.runner.clone(), reference.clone(), run.clone());
    std::thread::spawn(move || {
        let written = runner.write_sealed_window(
            &session,
            crate::runner::host::OPENCODE2,
            Some(1),
            WindowRows::Live,
            |tx| {
                let mut record = tx
                    .run_state::<RunRecord>(&ended)?
                    .expect("the run's record");
                record.state = "completed".into();
                tx.put_run_state(&ended, &record)?;
                tx.event(json!({"event":"run_ended", "run_id":ended, "state":"completed"}));
                Ok(((), window_seal(&ended)))
            },
        );
        let _ = done_tx.send(written.map_err(|error| error.to_string()));
    });
    done.recv_timeout(STUCK)
        .expect("deadlock: the write that ended a waiting run never finished")
        .unwrap();
    assert!(
        f.runner.run_wait(&reference, &run).1.is_none(),
        "the run's end clears its wait"
    );
    assert!(
        f.runner.live_events.lock().unwrap()[&reference]
            .ordered
            .waiting_for_storage(REPLY),
        "the window write sealed the announced reply"
    );
}

/// The keys of the notices whose bodies wait unpublished in the store, in the order the
/// publisher reads them back.
fn stored_unpublished(f: &stand_in::Fixture) -> Vec<String> {
    f.store
        .with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT event_key FROM harness_event_body WHERE published_at IS NULL \
                 ORDER BY rowid",
            )?;
            let keys = statement
                .query_map([], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(keys)
        })
        .unwrap()
}

/// Two writes for different sessions commit back to back, the first stopped right after
/// its commit while the second runs. The memory queue holds the first write's notices
/// ahead of the second's, as the store does, so the two orders never disagree.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_that_commit_back_to_back_queue_their_notices_in_commit_order() {
    let (f, owner) = ready(crate::runner::host::OPENCODE2).await;
    let first = owner.session_ref().unwrap();
    let mut other = stand_in::owner();
    other.identity = subc_protocol::BindIdentity::new(crate::runner::host::OPENCODE2, "s2");
    f.call(
        &other,
        "session.send",
        json!({"prompt":"hello", "send_id":"block-test-2",
        "model":{"provider":"anthropic","model":"claude-opus-5"}}),
    )
    .await
    .unwrap();
    let second = other.session_ref().unwrap();
    f.handover_finished(&second).await;
    f.observe(&second).await;
    let publisher = Publisher::open(f.store.clone(), &Unreported).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    let start = |reference: &str| {
        let run = live_run(&f, reference);
        let store = f.runner.store.clone();
        let reference = reference.to_owned();
        move || {
            store
                .write(&reference, |tx| {
                    tx.event(json!({"event":"run_started", "run_id":run}));
                    Ok(())
                })
                .map_err(|error| error.to_string())
        }
    };

    let (committed, committed_hook) = gate();
    let (first_done_tx, first_done) = mpsc::channel();
    let write_first = start(&first);
    std::thread::spawn(move || {
        pause::on(Point::WriteCommitted, committed_hook);
        let _ = first_done_tx.send(write_first());
    });
    committed.wait("the first write");
    // The first write's notice is stored, and so far alone.
    let first_key = match stored_unpublished(&f).as_slice() {
        [key] => key.clone(),
        keys => panic!("one notice expected, stored: {keys:?}"),
    };
    let (second_done_tx, second_done) = mpsc::channel();
    let write_second = start(&second);
    std::thread::spawn(move || {
        let _ = second_done_tx.send(write_second());
    });
    committed.release();
    first_done.recv_timeout(STUCK).unwrap().unwrap();
    second_done.recv_timeout(STUCK).unwrap().unwrap();

    let queued: Vec<_> =
        tokio::time::timeout(Duration::from_secs(5), publisher.pending_for_test(2))
            .await
            .expect("both writes' notices were queued")
            .into_iter()
            .map(|notice| (notice.session_ref, notice.event_key))
            .collect();
    assert_eq!(queued.len(), 2, "{queued:?}");
    assert_ne!(queued[0].0, queued[1].0, "{queued:?}");
    assert_eq!(queued[0].1, first_key, "{queued:?}");
    assert_eq!(
        stored_unpublished(&f),
        queued
            .iter()
            .map(|(_, key)| key.clone())
            .collect::<Vec<_>>(),
        "the store and the memory queue disagree on the order"
    );
}
