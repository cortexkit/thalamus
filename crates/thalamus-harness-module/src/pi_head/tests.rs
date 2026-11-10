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
    host: Arc<PiHeadHost>,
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
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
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

impl PiHeadHost {
    /// The RPC pipe of the Pi session `key` is bound to, for tests that drive Pi past
    /// the module, as the extension does when it aborts a turn.
    pub(crate) fn rpc_of(&self, key: &str) -> Option<Arc<PiRpc>> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .and_then(Attached::rpc)
    }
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

/// Two offers of one delivery, a send's own and the runner's once Pi is idle, can both
/// read its receipt as accepted and decide to push it. When the extension claims the
/// first offer's push before the second offer writes, that write must not put the
/// claimed delivery back in the row: an extension starting again (after a restart or a
/// move) would hand Pi the message a second time. The second write is the push
/// `deliver` makes after it read the receipt, here made after the claim committed.
#[tokio::test]
async fn a_push_decided_before_its_claim_never_returns_to_the_row() {
    let f = fixture().await;
    let raced = request(&f.session, "raced");
    let push = || Push::Deliver {
        id: raced.delivery_id.clone(),
        request: Box::new(raced.clone()),
    };
    f.host.deliver(KEY, raced.clone()).await.unwrap();
    // The second offer reads the receipt now, as accepted.
    assert_eq!(receipt(&f, "raced").state, ReceiptState::Accepted);
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "raced").unwrap(),
        Claim::Handed
    );
    f.host.enqueue(REFERENCE, push()).unwrap();
    assert!(
        pushes(&f.host, &f.session).is_empty(),
        "a claimed delivery went back in the row"
    );
    // Nor once Pi stored it.
    f.host
        .land_push(KEY, &f.session, "raced", "entry-1")
        .unwrap();
    f.host.enqueue(REFERENCE, push()).unwrap();
    assert!(pushes(&f.host, &f.session).is_empty());
}

/// A push still in the row for a delivery that already landed, as an older build could
/// leave one, is withdrawn when the extension claims it: Pi stored the message already
/// and must not get it again. The push leaves the row and the receipt stays landed.
#[tokio::test]
async fn a_claim_of_a_landed_delivery_is_withdrawn_and_leaves_the_row() {
    let f = fixture().await;
    let stale = request(&f.session, "stale");
    f.host.deliver(KEY, stale.clone()).await.unwrap();
    let row = f.host.watch_snapshot(KEY, &f.session).unwrap().fields;
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "stale").unwrap(),
        Claim::Handed
    );
    f.host
        .land_push(KEY, &f.session, "stale", "entry-1")
        .unwrap();
    // The row as it was before the claim, push and all.
    f.host
        .store
        .write(REFERENCE, |tx| {
            tx.put_transport(&Value::Object(row))?;
            Ok(())
        })
        .unwrap();
    assert_eq!(pushes(&f.host, &f.session).len(), 1);
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "stale").unwrap(),
        Claim::Withdrawn
    );
    assert!(pushes(&f.host, &f.session).is_empty());
    assert!(matches!(
        receipt(&f, "stale").state,
        ReceiptState::Landed { .. }
    ));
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
        host_text_rules: None,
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
        // The extension hands an idle Pi a run-starting delivery, never a steer.
        f.host
            .deliver(
                KEY,
                DeliveryRequest {
                    class: DeliveryClass::Queue,
                    ..request(&f.session, "next")
                },
            )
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

/// Waits until `id`'s receipt is `state`.
async fn until_receipt(f: &Fixture, id: &str, state: ReceiptState) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while receipt(f, id).state != state {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{id} is {:?}, not {state:?}",
            receipt(f, id).state
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

const WITHDRAWN: ReceiptState = ReceiptState::NotSent {
    reason: NotSentReason::WithdrawnByInterrupt,
};

/// Pi keeps a queued steer through an abort it didn't get from the module, such as the
/// extension aborting a turn whose model step it refused: the steer would run only with
/// some later run, and the extension hands Pi nothing more while it waits for the steer
/// to be stored. Once Pi settles aborted, its queue is cleared and the steer recorded as
/// not delivered, so the extension is told and goes on.
#[tokio::test]
async fn an_aborted_turn_clears_a_steer_pi_kept_queued() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let steer = request(&f.session, "steer");
    f.host.deliver(KEY, steer.clone()).await.unwrap();
    assert_eq!(
        f.host.confirm_push(KEY, &f.session, "steer").unwrap(),
        Claim::Handed
    );
    // The extension hands it to Pi, which queues it for the running turn.
    f.pi.state.lock().unwrap().queued.push(steer.text.clone());
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    until_receipt(&f, "steer", WITHDRAWN).await;
    assert_eq!(f.pi.kinds(), ["get_state", "clear_queue"]);
    assert!(f.pi.state.lock().unwrap().queued.is_empty());
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["steer"])
    );
    // A turn that ends as usual leaves Pi's queue alone.
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(f.pi.kinds(), ["get_state", "clear_queue"]);
}

/// After an aborted turn only what Pi can still hold queued is cleared: a template send,
/// which Pi queues as its own message and never lists, when Pi never stored it; a user
/// steer only when Pi lists it among the messages the clear removed (one Pi hasn't queued
/// yet starts a run of its own); and nothing handed once the abort was seen, which went
/// to an idle Pi.
#[tokio::test]
async fn an_aborted_turn_clears_only_what_pi_can_still_hold_queued() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let template = DeliveryRequest {
        template: Some("note".into()),
        ..request(&f.session, "template")
    };
    for delivery in [request(&f.session, "unlisted"), template] {
        f.host.deliver(KEY, delivery).await.unwrap();
    }
    for id in ["unlisted", "template"] {
        f.host.confirm_push(KEY, &f.session, id).unwrap();
    }
    f.host
        .deliver(KEY, request(&f.session, "late"))
        .await
        .unwrap();
    f.pi.state.lock().unwrap().hold = Some("clear_queue");
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !f.pi.kinds().iter().any(|kind| kind == "clear_queue") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no clear followed the abort"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    // Handed once the abort was seen, while the clear is on its way.
    f.host.confirm_push(KEY, &f.session, "late").unwrap();
    f.pi.release_held().await;
    until_receipt(&f, "template", WITHDRAWN).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(receipt(&f, "unlisted").state, ReceiptState::HandedToHost);
    assert_eq!(receipt(&f, "late").state, ReceiptState::HandedToHost);
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["template"])
    );
}

/// A steer the extension hands Pi after Pi answered a stop's clear, while the turn is
/// still stopping, waits in Pi's queue through the abort: the stop clears it once Pi has
/// settled.
#[tokio::test]
async fn a_steer_queued_while_a_stop_aborts_the_turn_is_cleared_after_it() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let steer = request(&f.session, "late");
    f.host.deliver(KEY, steer.clone()).await.unwrap();
    {
        let mut state = f.pi.state.lock().unwrap();
        // Pi takes its time to end the turn: it settles only when the test says so.
        state.streaming = false;
        state.hold = Some("abort");
    }
    let stop = f.host.interrupt(KEY, &f.session);
    let meanwhile = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !f.pi.kinds().iter().any(|kind| kind == "abort") {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            f.host.confirm_push(KEY, &f.session, "late").unwrap(),
            Claim::Handed
        );
        f.pi.state.lock().unwrap().queued.push(steer.text.clone());
        f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
        f.pi.release_held().await;
    };
    let (stopped, ()) = tokio::join!(stop, meanwhile);
    stopped.unwrap();
    until_receipt(&f, "late", WITHDRAWN).await;
    assert_eq!(
        f.pi.kinds(),
        ["get_state", "clear_queue", "abort", "clear_queue"]
    );
    assert_eq!(
        f.host.watch_snapshot(KEY, &f.session).unwrap().fields[CLEARED],
        json!(["late"])
    );
}

/// A delivery handed to a Pi that exits or is stopped before it lands can't be judged
/// by the Pi started next, which never heard of it, and no landing for it can come: its
/// outcome is unknown, so it no longer holds back the session's message starts. The same
/// holds when another Pi binds the session before the first was released.
#[tokio::test]
async fn a_delivery_handed_to_a_pi_that_goes_away_has_an_unknown_outcome() {
    let f = fixture().await;
    f.host
        .deliver(KEY, request(&f.session, "gone"))
        .await
        .unwrap();
    f.host.confirm_push(KEY, &f.session, "gone").unwrap();
    f.host.release_pi(LAUNCH);
    assert_eq!(receipt(&f, "gone").state, ReceiptState::OutcomeUnknown);

    let _first = f
        .host
        .host_pi("first", PathBuf::from(SESSION_FILE), f.pi.rpc.clone());
    f.host
        .bind_launch("first", KEY, &f.session, "/project")
        .unwrap();
    f.host
        .deliver(KEY, request(&f.session, "replaced"))
        .await
        .unwrap();
    f.host.confirm_push(KEY, &f.session, "replaced").unwrap();
    let second = FakePi::start();
    let _second = f
        .host
        .host_pi("second", PathBuf::from(SESSION_FILE), second.rpc.clone());
    f.host
        .bind_launch("second", KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(receipt(&f, "replaced").state, ReceiptState::OutcomeUnknown);
}

/// A run-starting delivery has Pi run its run's model before it goes out: `set_model`
/// for another model, `set_thinking_level` for a variant (then `get_state`, which says
/// the level Pi runs), and for a run with no variant the level a fresh session would
/// start the model at (`set_thinking_level` to Pi's own default, then `set_model`, which
/// applies the level Pi's settings give the model; a switch to another model comes
/// first, so the level is clamped to that model) unless Pi is known to run it already;
/// nothing when Pi runs all of it already.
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
    let set_model = |id: &str| json!({"type": "set_model", "provider": "test", "modelId": id});
    let level = |level: &str| json!({"type": "set_thinking_level", "level": level});
    let steps = [
        (
            "other",
            "other-model",
            None,
            vec![
                set_model("other-model"),
                level("medium"),
                set_model("other-model"),
            ],
        ),
        ("again", "other-model", None, vec![]),
        (
            "high",
            "pi-model",
            Some("high"),
            vec![
                set_model("pi-model"),
                level("high"),
                json!({"type": "get_state"}),
            ],
        ),
        ("same", "pi-model", Some("high"), vec![]),
        (
            "default",
            "pi-model",
            None,
            vec![level("medium"), set_model("pi-model")],
        ),
    ];
    for (stored, (id, model, variant, expected)) in steps.into_iter().enumerate() {
        let from = f.pi.commands.lock().unwrap().len();
        let delivered = f
            .host
            .deliver(KEY, starting(&f.session, id, model, variant))
            .await
            .unwrap();
        assert_eq!(delivered.state, ReceiptState::Accepted);
        assert_eq!(commands(from), expected, "{id}");
        assert_eq!(pushes(&f.host, &f.session).len(), 1, "{id} didn't go out");
        assert_eq!(
            f.pi.state.lock().unwrap().level,
            variant.unwrap_or("medium"),
            "{id}"
        );
        // The extension claims it, and Pi stores it, before the next one may switch.
        f.host.confirm_push(KEY, &f.session, id).unwrap();
        f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": id}}));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while f.pi.rpc.stored() <= stored as u64 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

/// Pi starts again at the thinking level its session last ran at, which may be an
/// earlier run's variant, and `set_model` keeps the level Pi runs unless Pi's settings
/// name one. So after each start the first run with no variant brings back the level a
/// fresh session would start the model at: the settings' level when they name one, else
/// Pi's own default.
#[tokio::test]
async fn after_pi_starts_a_run_with_no_variant_runs_at_the_level_a_fresh_session_would() {
    for (settings, expected) in [(None, "medium"), (Some("low"), "low")] {
        let f = fixture().await;
        {
            let mut state = f.pi.state.lock().unwrap();
            state.level = "high".into();
            state.settings_level = settings.map(str::to_owned);
        }
        f.host
            .deliver(KEY, starting(&f.session, "plain", "pi-model", None))
            .await
            .unwrap();
        assert_eq!(pushes(&f.host, &f.session).len(), 1);
        assert_eq!(f.pi.state.lock().unwrap().level, expected, "{settings:?}");
    }
}

/// Pi takes any of its thinking levels and quietly runs the nearest one the model
/// supports (`off` on a model without reasoning). A run whose variant Pi would not run
/// is refused before its delivery reaches Pi, naming both levels, as a level Pi doesn't
/// know is.
#[tokio::test]
async fn a_variant_pi_would_run_at_another_level_is_refused() {
    let f = fixture().await;
    let mut plain = crate::pi_hosted::rpc::tests::model("test", "plain-model");
    plain["reasoning"] = json!(false);
    f.pi.state.lock().unwrap().models.push(plain);
    let refused = f
        .host
        .deliver(
            KEY,
            starting(&f.session, "clamped", "plain-model", Some("high")),
        )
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
    let message = error["data"]["message"].as_str().unwrap();
    assert!(
        message.contains("high") && message.contains("off"),
        "{error}"
    );
    // The run after it, with no variant, goes out.
    f.host
        .deliver(KEY, starting(&f.session, "next", "plain-model", None))
        .await
        .unwrap();
    assert_eq!(pushes(&f.host, &f.session).len(), 1);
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
    assert_eq!(
        f.pi.kinds(),
        ["get_state", "set_model", "set_thinking_level", "set_model"]
    );
}

/// A steer left in the row after its run ended (its receipt no longer accepted) doesn't
/// hold up a later run's model switch. The extension never claims a steer while Pi is
/// idle, so a switch that waited for the row to empty waited for good.
#[tokio::test]
async fn a_steer_whose_run_ended_does_not_hold_a_later_switch() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "late-steer"))
        .await
        .unwrap();
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    // The run the steer was for ended, so the runner took it back.
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId("late-steer".into()),
            ReceiptState::NotSent {
                reason: NotSentReason::RecheckUnavailable,
            },
            crate::now(),
        )
        .unwrap();
    let next = starting(&f.session, "next", "other-model", None);
    f.host.deliver(KEY, next).await.unwrap();
    assert!(
        pushes(&f.host, &f.session)
            .iter()
            .any(|push| push.id() == "next"),
        "the next run's delivery went out after its switch"
    );
    assert!(
        f.pi.kinds().contains(&"set_model".to_owned()),
        "{:?}",
        f.pi.kinds()
    );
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

/// The value of the constant `name` as `source` writes it (`const NAME = 10_000;`, or a
/// Rust constant with its type).
fn source_constant(source: &str, name: &str) -> u64 {
    let line = source
        .lines()
        .find(|line| line.contains(&format!("const {name}")))
        .unwrap_or_else(|| panic!("{name} not found"));
    line.split('=')
        .nth(1)
        .unwrap()
        .trim()
        .trim_end_matches(';')
        .replace('_', "")
        .parse()
        .unwrap()
}

/// A typed message waits on the session's `pre_user` hooks, and the module lets one hook
/// take up to its per-hook cap. An extension that gave up sooner would refuse text a hook
/// was still allowed to transform, so its deadline must exceed that cap with room for the
/// module's own work.
#[test]
fn the_extension_waits_longer_for_pre_user_hooks_than_one_hook_may_take() {
    let cap = source_constant(
        include_str!("../runner/step_transform.rs"),
        "ENGINE_HOOK_CAP_MS",
    );
    let deadline = source_constant(
        include_str!("../../../../pi-extension/thalamus/head/input.ts"),
        "PRE_USER_DEADLINE_MS",
    );
    let room = 5_000;
    assert!(
        deadline >= cap + room,
        "Pi's pre-user deadline {deadline} ms leaves no room past the module's {cap} ms hook cap"
    );
}
