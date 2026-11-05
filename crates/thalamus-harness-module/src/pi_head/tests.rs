use super::*;
use rusqlite::OptionalExtension;
use std::sync::atomic::{AtomicUsize, Ordering};
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryOrigin},
    ledger::DeliveryCaller,
};

const KEY: &str = "pi-head-host-key";
const REFERENCE: &str = "pi-runner-session-ref";

struct Fixture {
    dir: tempfile::TempDir,
    ledger: SharedLedger,
    host: PiHeadHost,
    session: SessionId,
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
fn fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = PiHeadHost::new(ledger.clone()).unwrap();
    let session = SessionId("person-started-pi".into());
    host.attach(KEY, REFERENCE, session.clone(), model())
        .unwrap();
    Fixture {
        dir,
        ledger,
        host,
        session,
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

#[tokio::test]
async fn a_push_is_durable_before_it_is_offered() {
    let f = fixture();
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
    f.host.interrupt(KEY, &f.session).await.unwrap();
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
    let f = fixture();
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
    f.host.interrupt(KEY, &f.session).await.unwrap();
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

#[tokio::test]
async fn confirmation_commits_receipt_and_push_before_notifying_once() {
    let f = fixture();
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
    let f = fixture();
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
    let f = fixture();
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

/// The module never starts a Pi: a relaunch resumes the session's attached Pi, and
/// without one it is refused for good, so restart recovery parks the session instead of
/// retrying a launch that can't happen while every operation on it waits.
#[tokio::test]
async fn launch_resumes_an_attached_pi_and_refuses_a_detached_one() {
    let f = fixture();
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
    let f = fixture();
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
async fn state_and_limits_come_only_from_extension_reports() {
    let f = fixture();
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap(),
        (HostState::Unknown, None)
    );
    assert_eq!(
        f.host
            .model_limits(KEY, &f.session, &model().model)
            .await
            .unwrap(),
        Some((1000, Some(200)))
    );
    let other = OpenModel {
        provider: "test".into(),
        id: "not-reported".into(),
    };
    assert_eq!(
        f.host.model_limits(KEY, &f.session, &other).await.unwrap(),
        None
    );
    assert!(f.host.context_ceiling(KEY, &f.session).await.is_none());
    let usage = Usage {
        input: 500,
        output: 20,
        cache_read: Some(300),
        cache_write: None,
    };
    f.host
        .report_state(
            KEY,
            &f.session,
            HostState::Busy,
            Some(usage.clone()),
            Some(999),
        )
        .unwrap();
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap(),
        (HostState::Busy, Some(usage))
    );
    assert!(f.host.context_ceiling(KEY, &f.session).await.is_none());
    f.host
        .report_state(KEY, &f.session, HostState::Idle, None, Some(1000))
        .unwrap();
    assert_eq!(
        serde_json::to_value(f.host.context_ceiling(KEY, &f.session).await.unwrap()).unwrap(),
        serde_json::to_value(ContextCeilingDetail::new(1000, 1000, "over_window")).unwrap()
    );
    let wrong_session = SessionId("other".into());
    assert_eq!(
        f.host
            .report_state(KEY, &wrong_session, HostState::Ended, None, None),
        Err(ReadError::SessionGone)
    );
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Idle
    );
}

#[tokio::test]
async fn opencode_watch_bytes_are_unchanged_and_cannot_receive_pi_pushes() {
    let f = fixture();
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
