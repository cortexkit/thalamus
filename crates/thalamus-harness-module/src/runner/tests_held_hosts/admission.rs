//! Admission follows this session's host, not the runner's recovery work queue.
use super::*;
use crate::runner::host::{HeldClassification, Host};
use crate::runner::stand_in::StandInHost;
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
                    crate::opencode2::HARNESS.into(),
                    f.host.clone() as std::sync::Arc<dyn Host>,
                ),
                (
                    crate::pi_head::HARNESS.into(),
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
        binding.identity = subc_protocol::BindIdentity::new(crate::pi_head::HARNESS, "other-head");
        f.call(
            &binding,
            "session.send",
            send("other host's turn", "other-first"),
        )
        .await
        .unwrap();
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
        record.harness = crate::pi_head::HARNESS.into();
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
