use super::*;
use crate::pi_hosted::rpc::tests::FakePi;
use rusqlite::OptionalExtension;
use std::sync::atomic::{AtomicUsize, Ordering};
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryOrigin},
    ledger::DeliveryCaller,
};

const KEY: &str = "pi-head-host-key";
const REFERENCE: &str = "pi-runner-session-ref";
const LAUNCH: &str = "launch-token";
const SESSION_FILE: &str = "/pi/sessions/head.jsonl";

struct Fixture {
    dir: tempfile::TempDir,
    ledger: SharedLedger,
    host: PiHeadHost,
    session: SessionId,
    /// The stand-in Pi the session is bound to.
    pi: FakePi,
}
fn model() -> Model {
    Model {
        model: OpenModel {
            provider: "test".into(),
            id: "reported".into(),
        },
        context_window: 1000,
        max_output_tokens: Some(200),
    }
}
/// A session attached from a Pi the module started, bound to a stand-in for that Pi's
/// RPC pipe, once the stand-in has answered `get_state` (idle).
async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = PiHeadHost::new(ledger.clone()).unwrap();
    let session = SessionId("hosted-pi".into());
    host.attach(KEY, REFERENCE, session.clone(), model())
        .unwrap();
    let pi = FakePi::start();
    let _attach = host.host_pi(LAUNCH, PathBuf::from(SESSION_FILE), pi.rpc.clone());
    host.bind_launch(LAUNCH, KEY, &session, "/project").unwrap();
    pi.until_busy(Some(false)).await;
    Fixture {
        dir,
        ledger,
        host,
        session,
        pi,
    }
}
fn request(session: &SessionId, id: &str) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: session.clone(),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::Person,
        text: format!("exact text for {id}\0\n"),
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}
/// A delivery that starts a run under `provider`/`model`, at `variant`.
fn starting(session: &SessionId, id: &str, model: &str, variant: Option<&str>) -> DeliveryRequest {
    DeliveryRequest {
        class: DeliveryClass::Queue,
        model: Some(RunModel {
            provider: "test".into(),
            model: model.into(),
            variant: variant.map(str::to_owned),
        }),
        ..request(session, id)
    }
}
fn pushes(host: &PiHeadHost, session: &SessionId) -> Vec<Push> {
    serde_json::from_value(
        host.watch_snapshot(KEY, session)
            .unwrap()
            .fields
            .get("pushes")
            .cloned()
            .unwrap_or(json!([])),
    )
    .unwrap()
}
fn receipt(f: &Fixture, id: &str) -> Receipt {
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(id.into()))
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_push_is_durable_before_it_is_offered() {
    let f = fixture().await;
    let mut changes = f.host.watch_changes(KEY, &f.session).unwrap();
    let path = f.dir.path().join("store.db");
    let offers = Arc::new(AtomicUsize::new(0));
    let seen = offers.clone();
    *f.host.offer_observer.lock().unwrap() = Some(Arc::new(move |key| {
        // An independent connection cannot see an uncommitted writer's snapshot.
        let reader = rusqlite::Connection::open(&path).unwrap();
        let raw: Option<String> = reader
            .query_row(
                "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                [key],
                |row| row.get(0),
            )
            .optional()
            .unwrap();
        let count = raw
            .map(|raw| {
                serde_json::from_str::<Value>(&raw).unwrap()["pushes"]
                    .as_array()
                    .unwrap()
                    .len()
            })
            .unwrap_or(0);
        assert_eq!(
            count,
            seen.fetch_add(1, Ordering::SeqCst) + 1,
            "push offered before durable commit"
        );
    }));
    f.host
        .deliver(KEY, request(&f.session, "delivery-one"))
        .await
        .unwrap();
    assert!(changes.has_changed().unwrap());
    changes.borrow_and_update();
    f.host
        .deliver(KEY, request(&f.session, "delivery-two"))
        .await
        .unwrap();
    assert!(changes.has_changed().unwrap());
    assert_eq!(offers.load(Ordering::SeqCst), 2);
    assert_eq!(
        pushes(&f.host, &f.session)[0],
        Push::Deliver {
            id: DeliveryId("delivery-one".into()),
            request: Box::new(request(&f.session, "delivery-one"))
        }
    );
}

#[tokio::test]
async fn reconnect_reoffers_each_unconfirmed_push_exactly_once() {
    let f = fixture().await;
    f.host
        .store
        .write(REFERENCE, |tx| {
            tx.put_transport(&json!({"render_tags":true,"limits":{"max_steps":3}}))?;
            Ok(())
        })
        .unwrap();
    f.host
        .prepare_ids(KEY, request(&f.session, "a"))
        .await
        .unwrap();
    f.host.deliver(KEY, request(&f.session, "a")).await.unwrap();
    f.host.deliver(KEY, request(&f.session, "b")).await.unwrap();
    f.host.deliver(KEY, request(&f.session, "c")).await.unwrap();
    let before = f.host.watch_snapshot(KEY, &f.session).unwrap();
    f.host.deliver(KEY, request(&f.session, "a")).await.unwrap();
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().seq,
        before.seq
    );
    assert_eq!(pushes(&f.host, &f.session).len(), 3);
    f.host.confirm_push(KEY, &f.session, "a").unwrap();
    let expected = pushes(&f.host, &f.session);
    assert_eq!(expected.len(), 2);
    drop(f.host);
    let host = PiHeadHost::new(f.ledger.clone()).unwrap();
    host.attach(KEY, REFERENCE, f.session.clone(), model())
        .unwrap();
    assert_eq!(pushes(&host, &f.session), expected);
    assert_eq!(pushes(&host, &f.session), expected);
    let snapshot = host.watch_snapshot(KEY, &f.session).unwrap();
    assert_eq!(snapshot.fields["limits"], json!({"max_steps":3}));
    host.deliver(KEY, request(&f.session, "a")).await.unwrap();
    assert_eq!(pushes(&host, &f.session), expected);
    for push in expected {
        host.confirm_push(KEY, &f.session, push.id()).unwrap();
    }
    assert!(pushes(&host, &f.session).is_empty());
}

/// A stop an older build left in the row for the extension is dropped: the Pi it was for
/// has stopped since, and a claim of it doesn't hand anything to Pi.
#[tokio::test]
async fn a_stop_push_left_by_an_older_build_is_dropped() {
    let f = fixture().await;
    f.host
        .store
        .write(REFERENCE, |tx| {
            tx.put_transport(
                &json!({"pushes": [{"kind": "interrupt", "id": "pi-interrupt:old"}]}),
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        f.host
            .confirm_push(KEY, &f.session, "pi-interrupt:old")
            .unwrap(),
        Claim::Withdrawn
    );
    f.host
        .deliver(KEY, request(&f.session, "new"))
        .await
        .unwrap();
    assert_eq!(
        pushes(&f.host, &f.session),
        vec![Push::Deliver {
            id: DeliveryId("new".into()),
            request: Box::new(request(&f.session, "new"))
        }]
    );
}

#[tokio::test]
async fn confirmation_commits_receipt_and_push_before_notifying_once() {
    let f = fixture().await;
    let request = request(&f.session, "confirmed");
    assert_eq!(
        f.host.deliver(KEY, request.clone()).await.unwrap().state,
        ReceiptState::Accepted
    );
    let path = f.dir.path().join("store.db");
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    f.ledger
        .lock()
        .unwrap()
        .on_receipt_change(Arc::new(move |change| {
            let reader = rusqlite::Connection::open(&path).unwrap();
            let receipt: String = reader
                .query_row(
                    "SELECT receipt FROM harness_delivery WHERE id='confirmed'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Receipt>(&receipt).unwrap().state,
                ReceiptState::HandedToHost
            );
            let state: String = reader
                .query_row(
                    "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                    [REFERENCE],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(&state).unwrap()["pushes"],
                json!([])
            );
            assert_eq!(change.from, ReceiptState::Accepted);
            assert_eq!(change.receipt.state, ReceiptState::HandedToHost);
            seen.fetch_add(1, Ordering::SeqCst);
        }));
    f.host.confirm_push(KEY, &f.session, "confirmed").unwrap();
    f.host.confirm_push(KEY, &f.session, "confirmed").unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.ledger
            .lock()
            .unwrap()
            .record(&request.delivery_id)
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::HandedToHost
    );
}

#[tokio::test]
async fn a_claim_reports_who_won_and_a_landing_binds_the_pi_entry() {
    let f = fixture().await;
    f.host
        .deliver(KEY, request(&f.session, "won"))
        .await
        .unwrap();
    f.host
        .deliver(KEY, request(&f.session, "expired"))
        .await
        .unwrap();
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "won").unwrap(),
        Claim::Handed
    );
    // Repeating a claim that won answers the same, and changes nothing.
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "won").unwrap(),
        Claim::Handed
    );
    // A push whose hold expired is still in the row, but must not reach Pi.
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId("expired".into()),
            ReceiptState::NotSent {
                reason: thalamus_harness::ledger::NotSentReason::RecheckUnavailable,
            },
            crate::now(),
        )
        .unwrap();
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "expired").unwrap(),
        Claim::Withdrawn
    );
    assert!(pushes(&f.host, &f.session).is_empty());

    f.host.land_push(KEY, &f.session, "won", "entry-7").unwrap();
    let landed = f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("won".into()))
        .unwrap()
        .unwrap();
    assert!(matches!(landed.state, ReceiptState::Landed { .. }));
    assert_eq!(
        landed.host_metadata.as_ref().unwrap().message_id.0,
        "entry-7"
    );
    assert_eq!(landed.host_metadata.unwrap().encoding, PI_ENTRY_ENCODING);
    // The same landing again is a no-op; a different entry is refused.
    f.host.land_push(KEY, &f.session, "won", "entry-7").unwrap();
    assert!(f.host.land_push(KEY, &f.session, "won", "entry-8").is_err());
    // An unclaimed or withdrawn delivery can't land.
    assert!(f
        .host
        .land_push(KEY, &f.session, "expired", "entry-9")
        .is_err());
}

#[tokio::test]
async fn rolled_back_confirmation_changes_neither_receipt_nor_push() {
    let f = fixture().await;
    let request = request(&f.session, "rollback");
    f.host.deliver(KEY, request.clone()).await.unwrap();
    let before = f.host.watch_snapshot(KEY, &f.session).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    f.ledger
        .lock()
        .unwrap()
        .on_receipt_change(Arc::new(move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        }));
    f.host.db.with_conn_fenced(|tx| tx.execute_batch("CREATE TRIGGER reject_confirmation BEFORE UPDATE ON harness_runner_window_transport BEGIN SELECT RAISE(ABORT,'injected transport failure'); END")).unwrap();
    assert!(f.host.confirm_push(KEY, &f.session, "rollback").is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        f.ledger
            .lock()
            .unwrap()
            .record(&request.delivery_id)
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::Accepted
    );
    let after = f.host.watch_snapshot(KEY, &f.session).unwrap();
    assert_eq!(after.seq, before.seq);
    assert_eq!(after.fields, before.fields);
}

/// A runner launch never starts a Pi: a relaunch resumes the session's attached Pi, and
/// without one it is refused for good, so restart recovery parks the session instead of
/// retrying a launch that can't happen while every operation on it waits.
#[tokio::test]
async fn launch_resumes_an_attached_pi_and_refuses_a_detached_one() {
    let f = fixture().await;
    let launch = Launch {
        session_ref: KEY.into(),
        project_root: f.dir.path().to_string_lossy().into_owned(),
        model: None,
        variant: None,
        bootstrap: Default::default(),
        selections: Default::default(),
        scope: None,
        native_id: None,
        open_id: uuid::Uuid::new_v4(),
        no_tools: false,
        submit: None,
        agent: None,
    };
    let resumed = f.host.launch(KEY, &launch, None).await.unwrap();
    assert_eq!(resumed.session.id, f.session);
    assert!(resumed.registrations.is_empty());
    let refusal = f
        .host
        .launch("runner:detached:1", &launch, None)
        .await
        .unwrap_err();
    assert_eq!(refusal["ok"], false);
    assert_eq!(refusal["error"], "resume_unsupported");
}

#[tokio::test]
async fn stop_and_delete_detach_without_writing_the_pi_session_file() {
    let f = fixture().await;
    let file = f.dir.path().join("pi-session.jsonl");
    let original = b"{\"type\":\"session\",\"id\":\"person-started-pi\"}\nunfinished\0";
    std::fs::write(&file, original).unwrap();
    f.host
        .deliver(KEY, request(&f.session, "retained"))
        .await
        .unwrap();
    let before = pushes(&f.host, &f.session);
    f.host.stop(KEY, &f.session).await.unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), original);
    assert_eq!(
        f.host.state(KEY, &f.session).await,
        Err(ReadError::SessionGone)
    );
    assert_eq!(
        f.host.deliver(KEY, request(&f.session, "detached")).await,
        Err(DeliverError::SessionGone)
    );
    f.host
        .attach(KEY, REFERENCE, f.session.clone(), model())
        .unwrap();
    assert_eq!(pushes(&f.host, &f.session), before);
    assert!(f.host.delete(KEY, &f.session).await);
    assert_eq!(std::fs::read(&file).unwrap(), original);
    assert_eq!(
        f.host.interrupt(KEY, &f.session).await,
        Err(InterruptError::SessionGone)
    );
    f.host.stop(KEY, &f.session).await.unwrap();
    assert!(f.host.delete(KEY, &f.session).await);
}

#[tokio::test]
async fn state_comes_from_pis_rpc_pipe_and_limits_from_the_attach_or_pi() {
    let f = fixture().await;
    let heard = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = heard.clone();
    f.host.set_state_listener(Arc::new(move |reference: &str| {
        log.lock().unwrap().push(reference.to_owned());
    }));
    // Bound again, so the pipe tells the new listener.
    f.host
        .bind_launch(LAUNCH, KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap(),
        (HostState::Idle, None)
    );
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Busy
    );
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Idle
    );
    assert_eq!(*heard.lock().unwrap(), [REFERENCE, REFERENCE]);
    // Another session's state is never read through this one.
    assert_eq!(
        f.host.state(KEY, &SessionId("other".into())).await,
        Err(ReadError::SessionGone)
    );

    // The attach's model's limits are the extension's; another model's are Pi's.
    assert_eq!(
        f.host
            .model_limits(KEY, &f.session, &model().model)
            .await
            .unwrap(),
        Some((1000, Some(200)))
    );
    let listed = OpenModel {
        provider: "test".into(),
        id: "other-model".into(),
    };
    assert_eq!(
        f.host.model_limits(KEY, &f.session, &listed).await.unwrap(),
        Some((4000, Some(300)))
    );
    let unlisted = OpenModel {
        provider: "test".into(),
        id: "not-listed".into(),
    };
    assert_eq!(
        f.host
            .model_limits(KEY, &f.session, &unlisted)
            .await
            .unwrap(),
        None
    );

    // Once its Pi is gone, the session's state is unknown until a Pi attaches again.
    f.host.release_pi(LAUNCH);
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Unknown
    );
    assert_eq!(heard.lock().unwrap().len(), 3);
    assert_eq!(
        f.host.interrupt(KEY, &f.session).await,
        Err(InterruptError::TransportUnavailable)
    );
}

/// A stop clears Pi's queue, then aborts the turn, and answers once Pi is idle. Of the
/// deliveries handed to Pi, one Pi stored stays handed (it lands with the next model
/// step that carries it); one Pi never stored was still queued, and is recorded as not
/// delivered.
#[tokio::test]
async fn a_stop_clears_pis_queue_aborts_and_records_what_pi_never_stored() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    for id in ["stored", "queued"] {
        f.host.deliver(KEY, request(&f.session, id)).await.unwrap();
    }
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "stored").unwrap(),
        Claim::Handed
    );
    f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": "stored"}}));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while f.pi.rpc.stored() != 1 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "queued").unwrap(),
        Claim::Handed
    );
    f.host.interrupt(KEY, &f.session).await.unwrap();
    assert_eq!(f.pi.kinds(), ["get_state", "clear_queue", "abort"]);
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Idle
    );
    assert_eq!(receipt(&f, "stored").state, ReceiptState::HandedToHost);
    assert_eq!(
        receipt(&f, "queued").state,
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    // The extension, which holds it as handed and not yet stored, learns it was cleared.
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["queued"])
    );
    // The stored one lands as usual; a second stop finds nothing left to clear.
    f.host
        .land_push(KEY, &f.session, "stored", "entry-1")
        .unwrap();
    f.host.interrupt(KEY, &f.session).await.unwrap();
    assert!(matches!(
        receipt(&f, "stored").state,
        ReceiptState::Landed { .. }
    ));
}

/// Pi answers `abort` only once the turn it stops has settled, and that answer can come
/// well after Pi is idle again. A delivery handed to the idle Pi in between was never in
/// the queue the stop cleared, and Pi runs it: the stop leaves it handed, so it lands
/// when Pi stores it. One handed before the stop and never stored is still recorded as
/// cleared.
#[tokio::test]
async fn a_late_abort_answer_leaves_a_delivery_handed_after_the_stop_began() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "queued"))
        .await
        .unwrap();
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "queued").unwrap(),
        Claim::Handed
    );
    f.pi.state.lock().unwrap().hold = Some("abort");
    let stop = f.host.interrupt(KEY, &f.session);
    let meanwhile = async {
        // Pi settles at once, but its answer to `abort` is held back.
        f.pi.until_busy(Some(false)).await;
        f.host
            .deliver(KEY, request(&f.session, "next"))
            .await
            .unwrap();
        assert_eq!(
            f.host.confirm_push(KEY, &f.session, "next").unwrap(),
            Claim::Handed
        );
        f.pi.release_held().await;
    };
    let (stopped, ()) = tokio::join!(stop, meanwhile);
    stopped.unwrap();
    assert_eq!(f.pi.kinds(), ["get_state", "clear_queue", "abort"]);
    assert_eq!(
        receipt(&f, "queued").state,
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    assert_eq!(receipt(&f, "next").state, ReceiptState::HandedToHost);
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["queued"])
    );
    // Pi runs it, and it lands as any other delivery does.
    f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": "next"}}));
    f.host
        .land_push(KEY, &f.session, "next", "entry-next")
        .unwrap();
    assert!(matches!(
        receipt(&f, "next").state,
        ReceiptState::Landed { .. }
    ));
}

/// A delivery handed to Pi after the stop began but before Pi answered the clear may
/// have been in the queue Pi cleared. When Pi never stores it, it is recorded as
/// cleared like any other, so the extension, which hands Pi nothing more while one waits
/// to be stored, is told and goes on.
#[tokio::test]
async fn a_delivery_handed_before_pi_answers_the_clear_can_be_cleared() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "racing"))
        .await
        .unwrap();
    f.pi.state.lock().unwrap().hold = Some("clear_queue");
    let stop = f.host.interrupt(KEY, &f.session);
    let meanwhile = async {
        // The clear is on its way to Pi, which hasn't answered it yet.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !f.pi.kinds().iter().any(|kind| kind == "clear_queue") {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            f.host.confirm_push(KEY, &f.session, "racing").unwrap(),
            Claim::Handed
        );
        f.pi.release_held().await;
    };
    let (stopped, ()) = tokio::join!(stop, meanwhile);
    stopped.unwrap();
    assert_eq!(f.pi.kinds(), ["get_state", "clear_queue", "abort"]);
    assert_eq!(
        receipt(&f, "racing").state,
        ReceiptState::NotSent {
            reason: NotSentReason::WithdrawnByInterrupt
        }
    );
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["racing"])
    );
}

/// A run-starting delivery has Pi run its run's model before it goes out: `set_model`
/// for another model, `set_thinking_level` for a variant, `set_model` again to bring
/// back Pi's own level after a run that named one, and nothing when Pi runs it already.
#[tokio::test]
async fn a_runs_model_is_switched_to_before_its_delivery_goes_out() {
    let f = fixture().await;
    let commands = |from: usize| -> Vec<Value> {
        f.pi.commands.lock().unwrap()[from..]
            .iter()
            .filter(|command| command["type"] != "get_available_models")
            .map(|command| {
                let mut command = command.clone();
                command.as_object_mut().unwrap().remove("id");
                command
            })
            .collect()
    };
    let steps = [
        (
            "other",
            "other-model",
            None,
            vec![json!({"type": "set_model", "provider": "test", "modelId": "other-model"})],
        ),
        (
            "high",
            "pi-model",
            Some("high"),
            vec![
                json!({"type": "set_model", "provider": "test", "modelId": "pi-model"}),
                json!({"type": "set_thinking_level", "level": "high"}),
            ],
        ),
        ("same", "pi-model", Some("high"), vec![]),
        (
            "default",
            "pi-model",
            None,
            vec![json!({"type": "set_model", "provider": "test", "modelId": "pi-model"})],
        ),
    ];
    for (id, model, variant, expected) in steps {
        let from = f.pi.commands.lock().unwrap().len();
        let delivered = f
            .host
            .deliver(KEY, starting(&f.session, id, model, variant))
            .await
            .unwrap();
        assert_eq!(delivered.state, ReceiptState::Accepted);
        assert_eq!(commands(from), expected, "{id}");
        assert_eq!(pushes(&f.host, &f.session).len(), 1, "{id} didn't go out");
        // The extension claims it, and Pi stores it, before the next one may switch.
        f.host.confirm_push(KEY, &f.session, id).unwrap();
        f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": id}}));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while f.host.attached.lock().unwrap()[KEY]
            .handed
            .values()
            .any(|at| *at == f.pi.rpc.stored())
        {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

/// While Pi runs a turn, a delivery whose run needs another model waits in the ledger
/// (the runner offers it again once Pi is idle), and the delivery after it waits behind
/// it, so runs start in the order they were sent.
#[tokio::test]
async fn a_switch_waits_for_an_idle_pi_and_later_runs_wait_behind_it() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let first = starting(&f.session, "first", "other-model", None);
    let second = starting(&f.session, "second", "pi-model", None);
    assert_eq!(
        f.host.deliver(KEY, first.clone()).await.unwrap().state,
        ReceiptState::Accepted
    );
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert!(pushes(&f.host, &f.session).is_empty());
    assert_eq!(f.pi.kinds(), ["get_state"]);
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    // Offered again in send order, as the runner does once the host is idle.
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert!(pushes(&f.host, &f.session).is_empty());
    f.host.deliver(KEY, first).await.unwrap();
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert_eq!(
        pushes(&f.host, &f.session)
            .iter()
            .map(|push| push.id().to_owned())
            .collect::<Vec<_>>(),
        ["first"],
        "the second switched while the first waited for the extension"
    );
    assert_eq!(f.pi.kinds(), ["get_state", "set_model"]);
}

/// Pi refusing a run's model ends that run with Pi's error before any model call: the
/// delivery never reaches Pi, and its receipt names the refusal the runner asks for.
/// A variant that isn't one of Pi's thinking levels is refused before Pi is asked.
#[tokio::test]
async fn a_model_pi_refuses_ends_the_run_with_pis_error() {
    let f = fixture().await;
    let refused = f
        .host
        .deliver(KEY, starting(&f.session, "missing", "no-such-model", None))
        .await
        .unwrap();
    assert_eq!(refused.state, ReceiptState::HandedToHost);
    let metadata = refused.host_metadata.unwrap();
    assert_eq!(metadata.encoding, PI_REFUSED_ENCODING);
    assert!(pushes(&f.host, &f.session).is_empty());
    let error = f
        .host
        .refused_delivery(KEY, &f.session, &metadata.message_id.0, 0)
        .await
        .unwrap();
    assert_eq!(
        error,
        json!({"name": "set_model_failed", "data": {"message": "Model not found: test/no-such-model"}})
    );
    assert_eq!(
        f.host
            .refused_delivery(KEY, &f.session, "pi-model-refused:other", 0)
            .await,
        None
    );

    let loud = f
        .host
        .deliver(KEY, starting(&f.session, "loud", "pi-model", Some("loud")))
        .await
        .unwrap();
    assert_eq!(loud.state, ReceiptState::HandedToHost);
    let error = f
        .host
        .refused_delivery(
            KEY,
            &f.session,
            &loud.host_metadata.unwrap().message_id.0,
            0,
        )
        .await
        .unwrap();
    assert!(
        error["data"]["message"]
            .as_str()
            .unwrap()
            .starts_with("loud isn't one of Pi's thinking levels"),
        "{error}"
    );
    assert_eq!(f.pi.kinds(), ["get_state", "set_model"]);
    // The refused ones hold nothing up.
    f.host
        .deliver(KEY, starting(&f.session, "next", "pi-model", None))
        .await
        .unwrap();
    assert_eq!(pushes(&f.host, &f.session).len(), 1);
}

/// A model can be chosen for a session in a folder where an attached head's Pi lists it.
/// A folder where no Pi has attached since the module started has no list, so a check
/// there can't be answered yet: it is never "unsupported".
#[tokio::test]
async fn a_model_route_comes_from_the_models_pi_lists_in_the_sessions_folder() {
    let f = fixture().await;
    let named = |id: &str| OpenModel {
        provider: "test".into(),
        id: id.into(),
    };
    assert_eq!(
        f.host.model_route(&named("other-model"), "/project").await,
        Ok(Some("openai-completions".into()))
    );
    assert_eq!(
        f.host
            .model_route(&named("no-such-model"), "/project")
            .await,
        Ok(None)
    );
    assert_eq!(
        f.host
            .model_route(&named("other-model"), "/elsewhere")
            .await,
        Err(crate::runner::host::ModelsUnknown)
    );
    // While the head's Pi starts again, its last list answers.
    f.host.release_pi(LAUNCH);
    assert_eq!(
        f.host.model_route(&named("other-model"), "/project").await,
        Ok(Some("openai-completions".into()))
    );
    assert_eq!(
        f.host
            .model_route(&named("no-such-model"), "/project")
            .await,
        Ok(None)
    );
}

/// An attach must name the launch token of a Pi the module started, on that Pi's own
/// session file. A refusal reaches the Pi's supervisor, as does a bind.
#[tokio::test]
async fn an_attach_is_tied_to_the_pi_started_with_its_launch_token() {
    let f = fixture().await;
    let pi = FakePi::start();
    let mut attach = f.host.host_pi(
        "second",
        PathBuf::from("/pi/sessions/second.jsonl"),
        pi.rpc.clone(),
    );
    assert_eq!(*attach.borrow(), AttachState::Waiting);
    assert_eq!(
        f.host.check_launch("unknown", "/pi/sessions/second.jsonl"),
        Err("pi_head_not_hosted")
    );
    assert_eq!(
        f.host.check_launch("second", SESSION_FILE),
        Err("pi_head_session_mismatch")
    );
    assert_eq!(
        f.host.check_launch("second", "/pi/sessions/second.jsonl"),
        Ok(())
    );
    f.host.refuse_launch("second", "fetch_unavailable");
    assert!(attach.has_changed().unwrap());
    assert_eq!(
        *attach.borrow_and_update(),
        AttachState::Refused("fetch_unavailable".into())
    );
    // An extension that names no token is refused by its session file.
    let mut first = f.host.host_pi(
        "third",
        PathBuf::from("/pi/sessions/third.jsonl"),
        pi.rpc.clone(),
    );
    f.host
        .refuse_unnamed_launch("/pi/sessions/third.jsonl", "pi_head_not_hosted");
    assert_eq!(
        *first.borrow_and_update(),
        AttachState::Refused("pi_head_not_hosted".into())
    );
    let second = SessionId("second".into());
    f.host
        .attach("second-key", "second-reference", second.clone(), model())
        .unwrap();
    f.host
        .bind_launch("second", "second-key", &second, "/project")
        .unwrap();
    assert_eq!(*attach.borrow_and_update(), AttachState::Attached);
    pi.until_busy(Some(false)).await;
    assert_eq!(pi.kinds(), ["get_state"]);
    assert!(f
        .host
        .bind_launch("gone", "second-key", &second, "/project")
        .is_err());
}

#[tokio::test]
async fn opencode_watch_bytes_are_unchanged_and_cannot_receive_pi_pushes() {
    let f = fixture().await;
    let key = "opencode-session";
    let original = json!({"render_tags":true,"limits":{"max_steps":7},"pending_steers":[]});
    f.host
        .store
        .write(key, |tx| {
            tx.put_transport(&original)?;
            Ok(())
        })
        .unwrap();
    f.host.db.with_conn_fenced(|tx| { tx.execute("INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,0)", rusqlite::params![key, json!({"harness":"opencode"}).to_string()])?; Ok(()) }).unwrap();
    let before: String = f
        .host
        .db
        .with_conn(|conn| {
            conn.query_row(
                "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                [key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(f.host.attach(key, key, f.session.clone(), model()).is_err());
    assert_eq!(
        f.host.deliver(key, request(&f.session, "not-pi")).await,
        Err(DeliverError::SessionGone)
    );
    assert_eq!(
        f.host.interrupt(key, &f.session).await,
        Err(InterruptError::SessionGone)
    );
    let after: String = f
        .host
        .db
        .with_conn(|conn| {
            conn.query_row(
                "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                [key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(serde_json::from_str::<Value>(&after).unwrap(), original);
    assert!(!after.contains("pushes"));
}
