//! Admission follows this session's host, not the runner's recovery work queue.
use super::*;
use crate::runner::host::{HeldClassification, Host};
use crate::runner::stand_in::StandInHost;
use crate::RunnerAssembly;
use serde_json::json;
use serde_json::Value;
use std::future::Future;
use tokio::sync::oneshot;

fn pause_state(host: &StandInHost) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (started, entered) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *host.pause_next_state.lock().unwrap() = Some((started, resumed));
    (entered, resume)
}

async fn active(f: &Fixture) {
    f.call(&owner(), "session.send", send("first", "before-recovery"))
        .await
        .unwrap();
    f.observe(&owner().session_ref().unwrap()).await;
}

async fn answered(f: &Fixture) {
    active(f).await;
    f.host.answer(&f.host.only(), "answered");
    f.observe(&owner().session_ref().unwrap()).await;
}

type SendRequest =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, Refusal>> + Send>>;

fn send_task(f: &Fixture, id: &str) -> SendRequest {
    let runner = f.runner.clone();
    let binding = owner();
    let wire = json!({"method":"session.send", "params":send("after recovery", id)}).to_string();
    Box::pin(async move { runner.dispatch(&binding, wire.as_bytes()).await })
}

async fn waiting_not_refused(_f: &Fixture, task: &mut SendRequest) {
    // Poll the actual request, not a competing receiver on the worker's wake-up.
    // Admission before the recovery wait is synchronous; recovery is held below.
    std::future::poll_fn(|cx| match task.as_mut().poll(cx) {
        std::task::Poll::Pending => std::task::Poll::Ready(()),
        std::task::Poll::Ready(result) => {
            panic!("an attached host's send did not wait for its pending recovery: {result:?}")
        }
    })
    .await;
}

async fn completes(f: &Fixture, task: SendRequest) {
    let text = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .expect("attached send stayed blocked after its own recovery")
        .unwrap();
    let sent: Value = serde_json::from_str(&text).unwrap();
    assert!(sent["run_id"].is_string(), "{sent}");
    f.host.answer(&f.host.only(), "after recovery answered");
    f.observe(&owner().session_ref().unwrap()).await;
    if run_state(f, &sent["run_id"]) != "completed" {
        f.host.answer(&f.host.only(), "queued turn answered");
        f.observe(&owner().session_ref().unwrap()).await;
    }
    assert_eq!(run_state(f, &sent["run_id"]), "completed");
}

#[tokio::test]
async fn attached_host_pending_recovery_waits_then_completes_the_send() {
    let mut f = held_fixture();
    active(&f).await;
    f.restart();
    assert_eq!(
        f.host.held_classification("any"),
        HeldClassification::Attached
    );
    let (entered, resume) = pause_state(&f.host);
    let recovery = tokio::spawn(f.runner.background_recovery());
    tokio::time::timeout(std::time::Duration::from_secs(2), entered)
        .await
        .expect("active session recovery never reached its host state read")
        .unwrap();
    assert!(f
        .runner
        .recovery_ready(&owner().session_ref().unwrap())
        .is_err());
    for method in ["send.status", "session.send_status"] {
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            f.call(&owner(), method, json!({"send_id":"before-recovery"})),
        )
        .await
        .expect("stored receipt waited for the attached host's recovery")
        .unwrap();
    }
    let mut task = send_task(&f, "after-own-recovery");
    waiting_not_refused(&f, &mut task).await;
    resume.send(()).unwrap();
    recovery.await.unwrap();
    completes(&f, task).await;
}

#[tokio::test]
async fn unresolved_host_refuses_a_new_send_without_store_or_host_writes() {
    for classification in [
        HeldClassification::Unknown,
        HeldClassification::NotClassified,
    ] {
        let f = held_fixture();
        answered(&f).await;
        *f.host.held_classification.lock().unwrap() = classification;
        // No global scan or pending recovery masks the per-host classification.
        assert!(f
            .runner
            .recovery_ready(&owner().session_ref().unwrap())
            .is_ok());
        let bytes = || {
            ["store.db", "store.db-wal"].map(|name| std::fs::read(f._dir.path().join(name)).ok())
        };
        let before = bytes();
        let observations = f
            .host
            .observations
            .load(std::sync::atomic::Ordering::SeqCst);
        let refusal = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            f.call(
                &owner(),
                "session.send",
                send("must not land", "unresolved-new-send"),
            ),
        )
        .await
        .expect("unresolved send waited on the host")
        .unwrap_err();
        assert_eq!(refusal.code, "transient");
        assert_eq!(refusal.detail.unwrap()["reason"], "recovering");
        assert_eq!(bytes(), before, "a refused send changed SQLite bytes");
        assert_eq!(
            f.host
                .observations
                .load(std::sync::atomic::Ordering::SeqCst),
            observations
        );
        assert!(!f.host.session(|s| s.busy));
    }
}

#[tokio::test]
async fn an_attached_host_sends_while_another_hosts_classification_and_recovery_are_held() {
    for classification in [
        HeldClassification::Unknown,
        HeldClassification::NotClassified,
    ] {
        let mut f = held_fixture();
        active(&f).await;
        let other = StandInHost::new(f.ledger.clone(), Some(f.provider.clone()));
        other.held.store(true, std::sync::atomic::Ordering::SeqCst);
        // The two stand-ins are distinct native hosts, registered under separate harnesses.
        let clock = f.clock.clone();
        let runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            std::collections::BTreeMap::from([
                (
                    crate::runner::host::OPENCODE2.into(),
                    f.host.clone() as std::sync::Arc<dyn Host>,
                ),
                (
                    crate::runner::host::PI.into(),
                    other.clone() as std::sync::Arc<dyn Host>,
                ),
            ]),
            Some(std::sync::Arc::new(
                crate::runner::test_fakes::ProviderHandle(f.provider.clone()),
            )),
            std::sync::Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        crate::runner::test_providers::attach_to_runner(
            &runner,
            &f.store,
            &std::sync::Arc::new(crate::runner::test_providers::Mc::default()),
        );
        f.host.serve(&runner);
        other.serve(&runner);
        f.runner = runner;
        let mut binding = owner();
        binding.identity = subc_protocol::BindIdentity::new(crate::runner::host::PI, "other-head");
        f.call(
            &binding,
            "session.send",
            send("other host's turn", "other-first"),
        )
        .await
        .unwrap();
        f.handover_finished(&binding.session_ref().unwrap()).await;
        *other.held_classification.lock().unwrap() = classification;
        let (our_entered, our_resume) = pause_state(&f.host);
        let (other_entered, other_resume) = pause_state(&other);
        let recovery = tokio::spawn(f.runner.background_recovery());
        tokio::time::timeout(std::time::Duration::from_secs(2), our_entered)
            .await
            .expect("attached host recovery never entered")
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), other_entered)
            .await
            .expect("other host recovery never entered")
            .unwrap();
        let mut task = send_task(&f, "attached-independent-send");
        waiting_not_refused(&f, &mut task).await;
        our_resume.send(()).unwrap();
        completes(&f, task).await;
        assert_eq!(other.held_classification("any"), classification);
        assert!(
            !recovery.is_finished(),
            "the other host's recovery was not held"
        );
        other_resume.send(()).unwrap();
        recovery.await.unwrap();
    }
}

#[tokio::test]
async fn pi_startup_seeds_only_session_rows_and_classifies_before_bind() {
    let f = held_fixture();
    answered(&f).await;
    let original = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    let host = crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap();
    let files = [
        f._dir.path().join("first-unopened.jsonl"),
        f._dir.path().join("second-unopened.jsonl"),
    ];
    for (index, file) in files.iter().enumerate() {
        let mut record = original.clone();
        record.harness = crate::runner::host::PI.into();
        record.key = format!("pi-key-{index}");
        record.content = Some(store::harness_content::ContentLocator::Pi {
            file: file.clone(),
            session: format!("pi-native-{index}"),
        });
        f.runner
            .store
            .write(&format!("pi-seed-{index}"), |tx| {
                tx.put_session(&record, f.runner.now())
            })
            .unwrap();
        host.recovering_pi_identity(&format!("hash-{index}"), file.clone(), None);
    }
    let bytes =
        || ["store.db", "store.db-wal"].map(|name| std::fs::read(f._dir.path().join(name)).ok());
    let before = bytes();
    assert_eq!(f.runner.seed_pi_session_files(&host).unwrap(), 2);
    assert!(
        bytes() == before,
        "the startup association seed wrote SQLite"
    );
    assert_eq!(
        host.held_classification("pi-key-0"),
        HeldClassification::NotClassified
    );
    host.pi_adoption_unknown("hash-0");
    assert_eq!(
        host.held_classification("pi-key-0"),
        HeldClassification::Unknown
    );
    assert_eq!(
        host.held_classification("pi-key-1"),
        HeldClassification::NotClassified
    );
    host.pi_file_adoption_unknown(&files[1]);
    assert_eq!(
        host.held_classification("pi-key-1"),
        HeldClassification::Unknown
    );
    assert!(
        files.iter().all(|file| !file.exists()),
        "the seed opened or created a journal"
    );
}

/// Two native stand-ins let one attached host recover independently of four queued
/// sessions on another host. No real socket or process participates in this rig.
async fn queued_recovery_hosts() -> (Fixture, std::sync::Arc<StandInHost>, Vec<String>, String) {
    let mut f = held_fixture();
    active(&f).await;
    let other = StandInHost::new(f.ledger.clone(), Some(f.provider.clone()));
    other.held.store(true, std::sync::atomic::Ordering::SeqCst);
    let clock = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        std::collections::BTreeMap::from([
            (
                crate::runner::host::OPENCODE2.into(),
                f.host.clone() as std::sync::Arc<dyn Host>,
            ),
            (
                crate::runner::host::PI.into(),
                other.clone() as std::sync::Arc<dyn Host>,
            ),
        ]),
        Some(std::sync::Arc::new(
            crate::runner::test_fakes::ProviderHandle(f.provider.clone()),
        )),
        std::sync::Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst)),
    )
    .unwrap();
    crate::runner::test_providers::attach_to_runner(
        &runner,
        &f.store,
        &std::sync::Arc::new(crate::runner::test_providers::Mc::default()),
    );
    f.host.serve(&runner);
    other.serve(&runner);
    f.runner = runner;
    let mut queued = Vec::new();
    for n in 0..4 {
        let mut binding = owner();
        binding.identity =
            subc_protocol::BindIdentity::new(crate::runner::host::PI, format!("queued-{n}"));
        f.call(
            &binding,
            "session.send",
            send("queued host", &format!("queued-{n}")),
        )
        .await
        .unwrap();
        let reference = binding.session_ref().unwrap();
        f.observe(&reference).await;
        f.runner.declare_outbox(&reference, true);
        queued.push(reference);
    }
    let healthy = owner().session_ref().unwrap();
    (f, other, queued, healthy)
}

async fn prioritize_queues(runner: &std::sync::Arc<Runner>, queued: &[String]) {
    runner.expect_recovery();
    for reference in queued {
        let waiting = runner.wait_for_recovery(
            reference,
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
        );
        tokio::pin!(waiting);
        std::future::poll_fn(|cx| match waiting.as_mut().poll(cx) {
            std::task::Poll::Pending => std::task::Poll::Ready(()),
            std::task::Poll::Ready(result) => panic!("recovery has not started yet: {result:?}"),
        })
        .await;
    }
}

#[tokio::test]
async fn four_missing_report_queues_take_no_recovery_slots() {
    let (f, _other, queued, healthy) = queued_recovery_hosts().await;
    prioritize_queues(&f.runner, &queued).await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    let result = f
        .runner
        .wait_for_recovery(
            &healthy,
            tokio::time::Instant::now() + std::time::Duration::from_secs(2),
        )
        .await;
    // Release all prerequisites even when the assertion will fail, so no job survives
    // the test and the failure names the healthy session rather than a test timeout.
    for reference in &queued {
        f.runner
            .drain_outbox(reference, &[], |_| async { Ok(()) })
            .await;
    }
    recovery.await.unwrap();
    assert!(
        result.is_ok(),
        "healthy recovery waited behind four missing queues: {result:?}"
    );
}

#[tokio::test]
async fn four_unknown_hosts_do_not_wait_for_queues_and_an_attached_host_recovers_at_once() {
    let (f, other, queued, healthy) = queued_recovery_hosts().await;
    *other.held_classification.lock().unwrap() = HeldClassification::Unknown;
    prioritize_queues(&f.runner, &queued).await;
    let recovery = tokio::spawn(f.runner.background_recovery());
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), recovery).await;
    assert!(
        result.is_ok(),
        "unknown hosts waited for queues that cannot reach this instance"
    );
    result.unwrap().unwrap();
    assert!(f.runner.recovery_ready(&healthy).is_ok());
    assert_eq!(
        other.launches.lock().unwrap().len(),
        8,
        "each of the four unknown sessions must have been attempted"
    );
    for reference in &queued {
        assert!(f
            .runner
            .outbox_recovery_deadline(reference, crate::runner::outbox::DRAIN_BOUND)
            .await
            .is_none());
    }
}

#[tokio::test]
async fn a_queue_wait_that_timed_out_is_not_started_again() {
    let (f, _other, queued, _) = queued_recovery_hosts().await;
    let reference = &queued[0];
    f.runner
        .await_outbox(reference, std::time::Duration::from_millis(20))
        .await;
    assert!(
        f.runner.awaits_outbox(reference),
        "the endpoint still requires its queue"
    );
    assert!(
        f.runner
            .outbox_recovery_deadline(reference, crate::runner::outbox::DRAIN_BOUND)
            .await
            .is_none(),
        "a recovery retry restarted the queue wait budget"
    );
}

/// "Recovering" would have the caller ask again for ever: a host whose program was removed
/// comes back only with an install.
#[tokio::test]
async fn an_unresolved_host_without_its_program_names_the_missing_program() {
    use std::sync::atomic::Ordering::SeqCst;
    let f = held_fixture();
    answered(&f).await;
    *f.host.held_classification.lock().unwrap() = HeldClassification::NotClassified;
    f.host.not_installed.store(true, SeqCst);
    for (method, params) in [
        ("session.send", send("still there?", "after-removal")),
        ("harness.host_start", json!({"send_id": "start"})),
    ] {
        let refusal = f.call(&owner(), method, params).await.unwrap_err();
        assert_eq!(
            refusal.code, "harness_not_installed",
            "{method}: {refusal:?}"
        );
    }
    f.host.not_installed.store(false, SeqCst);
    let params = send("still there?", "after-removal");
    let refusal = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(refusal.code, "transient", "{refusal:?}");
}

/// The person has the program, and removed only what was set up for it. Nothing brings the
/// host back by itself then, so the next message has to.
#[tokio::test]
async fn a_send_starts_an_unresolved_host_that_only_waits_to_be_needed() {
    use std::sync::atomic::Ordering::SeqCst;
    let f = held_fixture();
    answered(&f).await;
    *f.host.held_classification.lock().unwrap() = HeldClassification::NotClassified;
    *f.host.program.lock().unwrap() = Some(None);
    f.host.program_waits.store(true, SeqCst);
    // Other work doesn't start it, and is told why it can't be done.
    let refusal = f
        .call(&owner(), "harness.host_start", json!({"send_id": "start"}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_not_installed", "{refusal:?}");
    assert_eq!(f.host.program_needed.load(SeqCst), 0);

    let params = send("still there?", "after-removal");
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    assert!(!reply["run_id"].is_null(), "{reply}");
    assert_eq!(f.host.program_needed.load(SeqCst), 1);
}

/// A refusal that has the caller ask again says what is being waited for.
#[tokio::test]
async fn a_refusal_names_what_keeps_the_program_from_starting() {
    let f = held_fixture();
    answered(&f).await;
    *f.host.held_classification.lock().unwrap() = HeldClassification::NotClassified;
    *f.host.program.lock().unwrap() = Some(None);
    *f.host.setup_trouble.lock().unwrap() = Some("The download failed.".into());
    let params = send("still there?", "no-network");
    let refusal = f.call(&owner(), "session.send", params).await.unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), refusal.message.as_str()),
        ("transient", "The download failed.")
    );
}
