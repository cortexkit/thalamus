use super::*;
use crate::runner::{
    stand_in::{fixture, owner, Fixture},
    tests::send as send_params,
    Delivered, NotDelivered,
};
use crate::session_events::{Bus, Notice};
use serde_json::Value;
use std::sync::Mutex;
use thalamus_harness::{
    contract::{DeliveryId, LandedVia, MessageId},
    ledger::{LandedEvidence, Timestamp},
};

struct Seed {
    f: Fixture,
    session: String,
    send: SendRecord,
    run: RunRecord,
    request: thalamus_harness::ledger::DeliveryRequest,
}

async fn seed(sender: &str, wire: &str, state: &str, legacy: bool) -> Seed {
    let f = fixture();
    let session = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        send_params("Synthetic source prompt", "source"),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    let (mut send, mut run): (SendRecord, RunRecord) = f
        .runner
        .store
        .read(&session, |tx| {
            let send: SendRecord = tx
                .send(&json!(["prefrontal-core", "source"]).to_string())?
                .unwrap();
            Ok((send.clone(), tx.run(&send.run_id)?.unwrap()))
        })
        .unwrap();
    let mut request = f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(send.delivery_id.clone()))
        .unwrap()
        .unwrap()
        .request;
    send.send_id = if legacy {
        wire.to_owned()
    } else {
        json!([sender, wire]).to_string()
    };
    send.sender = Some(sender.into());
    send.run_id = format!("synthetic-{sender}-{wire}");
    send.delivery_id = format!("synthetic-delivery-{sender}-{wire}");
    send.delivered = None;
    send.first = false;
    send.not_delivered = None;
    send.ordered = None;
    run.run_id = send.run_id.clone();
    run.send_id = send.send_id.clone();
    run.state = state.into();
    run.ended_at = None;
    request.delivery_id = DeliveryId(send.delivery_id.clone());
    f.runner
        .store
        .write(&session, |tx| {
            tx.put_send(&send.send_id, &send)?;
            tx.put_run(&run.run_id, &run)
        })
        .unwrap();
    Seed {
        f,
        session,
        send,
        run,
        request,
    }
}

fn pending(f: &Fixture) -> Vec<Notice> {
    f.store.with_read(|c| {
        let mut statement = c.prepare("SELECT event_name,event_id,body FROM harness_fact_outbox WHERE published=0 ORDER BY seq")?;
        let rows = statement.query_map([], |r| Ok(Notice::fact(&r.get::<_,String>(0)?,r.get(1)?,r.get(2)?)))?.collect();
        rows
    }).unwrap()
}

#[derive(Default)]
struct Capture(Mutex<Vec<Notice>>);

#[async_trait::async_trait]
impl Bus for Capture {
    async fn publish(&self, notice: &Notice) -> Result<(), &'static str> {
        self.0.lock().unwrap().push(notice.clone());
        Ok(())
    }
}

async fn flush(f: &Fixture, bus: &Capture) {
    for (_, kind) in READERS {
        crate::fact_events::Publisher::open(f.store.clone(), kind)
            .unwrap()
            .flush_batch(bus)
            .await;
    }
}

#[tokio::test]
async fn send_state_life_publishes_pending_active_finished_in_commit_order() {
    let mut s = seed("occipital", "life", "pending", false).await;
    for state in ["active", "completed"] {
        s.run.state = state.into();
        s.f.runner
            .store
            .write(&s.session, |tx| tx.put_run(&s.run.run_id, &s.run))
            .unwrap();
    }
    let bus = Capture::default();
    flush(&s.f, &bus).await;
    let notices = bus.0.lock().unwrap();
    assert_eq!(notices.len(), 3);
    for (index, state) in ["pending", "active", "finished"].into_iter().enumerate() {
        let notice = &notices[index];
        let seq = index + 1;
        assert_eq!(
            notice.subject("acct1").unwrap(),
            "ck.acct1.event.thalamus-harness.send_state.v1.occipital"
        );
        assert_eq!(
            notice.headers()["Nats-Msg-Id"],
            format!("{}:life:{seq}", s.session)
        );
        assert_eq!(
            serde_json::from_str::<Value>(&notice.body).unwrap(),
            json!({"v":1,"session_ref":s.session,"send_id":"life","seq":seq,"state":state})
        );
    }
}

#[tokio::test]
async fn send_state_sender_without_reader_never_queues() {
    let mut s = seed("unknown-reader", "quiet", "pending", false).await;
    s.run.state = "completed".into();
    s.f.runner
        .store
        .write(&s.session, |tx| tx.put_run(&s.run.run_id, &s.run))
        .unwrap();
    let bus = Capture::default();
    flush(&s.f, &bus).await;
    assert!(bus.0.lock().unwrap().is_empty());
    assert!(pending(&s.f).is_empty());
    let count: u64 =
        s.f.store
            .with_read(|c| {
                c.query_row(
                    "SELECT count(*) FROM harness_send_notice_position",
                    [],
                    |r| r.get(0),
                )
            })
            .unwrap();
    assert_eq!(count, 0);
}

#[tokio::test]
async fn send_state_store_rollback_discards_notice_and_sequence() {
    let mut s = seed("aft", "rollback", "pending", false).await;
    s.f.store.with_conn(|c|c.execute_batch("CREATE TRIGGER reject_event BEFORE INSERT ON harness_runner_event BEGIN SELECT RAISE(ABORT,'injected event failure'); END;")).unwrap();
    s.send.state = SendState::Superseded;
    let result = s.f.runner.store.write(&s.session, |tx| {
        tx.put_send(&s.send.send_id, &s.send)?;
        tx.event(json!({"event":"rejected"}));
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(pending(&s.f).len(), 1);
    s.f.store
        .with_conn(|c| c.execute_batch("DROP TRIGGER reject_event"))
        .unwrap();
    s.f.runner
        .store
        .write(&s.session, |tx| tx.put_send(&s.send.send_id, &s.send))
        .unwrap();
    let rows = pending(&s.f);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&rows[1].body).unwrap()["seq"],
        2
    );
    assert_eq!(
        serde_json::from_str::<Value>(&rows[1].body).unwrap()["state"],
        "superseded"
    );
}

#[tokio::test]
async fn send_state_receipt_only_change_wakes_active_send_and_rollback_is_silent() {
    let s = seed("aft", "receipt", "active", false).await;
    s.f.ledger
        .lock()
        .unwrap()
        .accept(s.request.clone(), Timestamp(1))
        .unwrap();
    let before =
        s.f.runner
            .recorded_reply(&s.session, &s.send.send_id)
            .unwrap();
    let result: Result<(), _> = s.f.store.with_conn_fenced(|tx| {
        let notification =
            s.f.ledger
                .lock()
                .unwrap()
                .transition_in_transaction(
                    tx,
                    &s.request.delivery_id,
                    ReceiptState::HandedToHost,
                    Timestamp(2),
                )
                .unwrap();
        drop(notification);
        assert_eq!(
            tx.query_row("SELECT count(*) FROM harness_fact_outbox", [], |r| r
                .get::<_, u64>(0))?,
            2
        );
        Err(rusqlite::Error::InvalidQuery)
    });
    assert!(result.is_err());
    assert_eq!(pending(&s.f).len(), 1);
    assert_eq!(
        s.f.ledger
            .lock()
            .unwrap()
            .record(&s.request.delivery_id)
            .unwrap()
            .unwrap()
            .state,
        ReceiptState::Accepted
    );
    s.f.ledger
        .lock()
        .unwrap()
        .transition(
            &s.request.delivery_id,
            ReceiptState::HandedToHost,
            Timestamp(3),
        )
        .unwrap();
    let after =
        s.f.runner
            .recorded_reply(&s.session, &s.send.send_id)
            .unwrap();
    assert_eq!(
        before, after,
        "a raw receipt wakeup must not change delivery timing"
    );
    let rows = pending(&s.f);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&rows[1].body).unwrap(),
        json!({"v":1,"session_ref":s.session,"send_id":"receipt","seq":2,"state":"active"})
    );
    s.f.ledger
        .lock()
        .unwrap()
        .transition(
            &s.request.delivery_id,
            ReceiptState::OutcomeUnknown,
            Timestamp(4),
        )
        .unwrap();
    s.f.ledger
        .lock()
        .unwrap()
        .transition(
            &s.request.delivery_id,
            ReceiptState::Landed {
                via: LandedVia::Native,
                evidence: LandedEvidence::HostHistory {
                    message_id: MessageId("landed-message".into()),
                },
            },
            Timestamp(5),
        )
        .unwrap();
    let rows = pending(&s.f);
    assert_eq!(rows.len(), 4);
    for (index, row) in rows.iter().enumerate() {
        let body: Value = serde_json::from_str(&row.body).unwrap();
        assert_eq!(body["state"], "active");
        assert_eq!(body["seq"], index + 1);
    }
}

#[tokio::test]
async fn send_state_republish_after_restart_keeps_the_same_message_id() {
    let mut s = seed("occipital", "restart", "pending", false).await;
    let bus = Capture::default();
    // Simulate an acknowledgement lost after the broker accepted the body.
    s.f.store.with_conn(|c|c.execute_batch("CREATE TRIGGER lose_ack BEFORE UPDATE OF published ON harness_fact_outbox BEGIN SELECT RAISE(ABORT,'lost acknowledgement'); END;")).unwrap();
    flush(&s.f, &bus).await;
    assert_eq!(bus.0.lock().unwrap().len(), 1);
    s.f.store
        .with_conn(|c| c.execute_batch("DROP TRIGGER lose_ack"))
        .unwrap();
    s.f.restart();
    flush(&s.f, &bus).await;
    let rows = bus.0.lock().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], rows[1]);
    assert_eq!(
        rows[1].headers()["Nats-Msg-Id"],
        format!("{}:restart:1", s.session)
    );
    drop(rows);
    s.run.state = "active".into();
    s.f.runner
        .store
        .write(&s.session, |tx| tx.put_run(&s.run.run_id, &s.run))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&pending(&s.f)[0].body).unwrap()["seq"],
        2
    );
}

#[tokio::test]
async fn send_state_retirement_erases_positions_and_late_receipts_cannot_recreate_them() {
    let mut s = seed("aft", "retired", "active", false).await;
    s.f.ledger
        .lock()
        .unwrap()
        .accept(s.request.clone(), Timestamp(1))
        .unwrap();
    s.f.ledger
        .lock()
        .unwrap()
        .transition(
            &s.request.delivery_id,
            ReceiptState::HandedToHost,
            Timestamp(2),
        )
        .unwrap();
    let before = pending(&s.f);
    let mut session = s.f.runner.session(&s.session).unwrap().unwrap();
    s.f.runner
        .retire(&s.session, &mut session, s.f.runner.now())
        .unwrap();
    assert_eq!(
        s.f.store
            .with_read(|c| c.query_row(
                "SELECT count(*) FROM harness_send_notice_position WHERE session_ref=?1",
                [&s.session],
                |r| r.get::<_, u64>(0)
            ))
            .unwrap(),
        0
    );
    assert!(
        s.f.runner
            .store
            .read(&s.session, |tx| tx.send::<SendRecord>(&s.send.send_id))
            .unwrap()
            .is_some(),
        "retirement keeps the scrubbed send identity"
    );
    s.f.restart();
    s.f.ledger
        .lock()
        .unwrap()
        .transition(
            &s.request.delivery_id,
            ReceiptState::OutcomeUnknown,
            Timestamp(3),
        )
        .unwrap();
    assert_eq!(
        pending(&s.f),
        before,
        "a late receipt cannot enqueue a duplicate sequence"
    );
    assert_eq!(
        s.f.store
            .with_read(|c| c.query_row(
                "SELECT count(*) FROM harness_send_notice_position WHERE session_ref=?1",
                [&s.session],
                |r| r.get::<_, u64>(0)
            ))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn send_state_terminal_changes_and_legacy_plain_id_are_notices() {
    let mut s = seed("aft", "plain-legacy", "active", true).await;
    for state in [
        SendState::Expired,
        SendState::Superseded,
        SendState::Retracted,
    ] {
        s.send.state = state;
        s.f.runner
            .store
            .write(&s.session, |tx| tx.put_send(&s.send.send_id, &s.send))
            .unwrap();
    }
    let rows = pending(&s.f);
    assert_eq!(rows.len(), 4);
    for (i, state) in ["active", "expired", "superseded", "retracted"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            serde_json::from_str::<Value>(&rows[i].body).unwrap()["state"],
            state
        );
        assert_eq!(
            rows[i].headers()["Nats-Msg-Id"],
            format!("{}:plain-legacy:{}", s.session, i + 1)
        );
    }
    let refusal =
        s.f.runner
            .recorded_reply(&s.session, &s.send.send_id)
            .unwrap_err();
    assert_eq!(
        refusal.code,
        cortexkit_role_llm_runner::errors::SEND_RETRACTED
    );
    s.f.runner
        .store
        .write(&s.session, |tx| tx.put_send(&s.send.send_id, &s.send))
        .unwrap();
    assert_eq!(
        pending(&s.f).len(),
        4,
        "identical writes must not advance seq"
    );
}

#[tokio::test]
async fn send_state_delivery_reconciliation_and_not_delivered_are_recorded() {
    let mut s = seed("occipital", "delivered", "active", false).await;
    s.send.delivered = Some(Delivered::new("head"));
    s.f.runner
        .store
        .write(&s.session, |tx| tx.put_send(&s.send.send_id, &s.send))
        .unwrap();
    let rows = pending(&s.f);
    assert_eq!(rows.len(), 2);
    assert_eq!(
        serde_json::from_str::<Value>(&rows[1].body).unwrap()["state"],
        "active"
    );
    let reply =
        s.f.runner
            .recorded_reply(&s.session, &s.send.send_id)
            .unwrap();
    assert_eq!(reply["delivered"]["as"], "head");
    let delivered = rows[1].clone();

    let mut n = seed("aft", "not-delivered", "pending", false).await;
    n.send.not_delivered = Some(NotDelivered {
        reason: "host_unavailable".into(),
    });
    n.send.delivered = Some(Delivered::new("not_sent"));
    n.f.runner
        .store
        .write(&n.session, |tx| tx.put_send(&n.send.send_id, &n.send))
        .unwrap();
    let not_delivered = pending(&n.f)[1].clone();
    assert_eq!(
        serde_json::from_str::<Value>(&not_delivered.body).unwrap()["state"],
        "not_delivered"
    );

    let mut r = seed("occipital", "retracted", "pending", false).await;
    r.send.state = SendState::Retracted;
    r.f.runner
        .store
        .write(&r.session, |tx| tx.put_send(&r.send.send_id, &r.send))
        .unwrap();
    let retracted = pending(&r.f)[1].clone();
    assert_eq!(
        serde_json::from_str::<Value>(&retracted.body).unwrap()["state"],
        "retracted"
    );
    pin_samples(&[
        ("occipital-delivered.json", delivered),
        ("aft-not-delivered.json", not_delivered),
        ("occipital-retracted.json", retracted),
    ]);
}

fn pin_samples(samples: &[(&str, Notice)]) {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let published = root.join("crates/thalamus-harness-module/test-vectors/send-state-v1");
    let recording = std::env::var_os("THALAMUS_RECORD_DIR").map(|dir| root.join(dir));
    if let Some(dir) = &recording {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut sums = String::new();
    for (name, notice) in samples {
        let text = &notice.body;
        if let Some(dir) = &recording {
            std::fs::write(dir.join(name), text).unwrap();
        } else {
            assert_eq!(
                std::fs::read(published.join(name)).unwrap(),
                text.as_bytes()
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    if let Some(dir) = &recording {
        let commit =
            std::env::var("THALAMUS_RECORD_COMMIT").expect("recordings name their source commit");
        let readme = format!("# Send-state bus notices, version 1\n\nRecorded from commit `{commit}` by\n`send_state_delivery_reconciliation_and_not_delivered_are_recorded`.\nThe test commits send/run changes through the runner store, then records the raw\nJSON bodies from the durable fact outbox. No wrapper or trailing newline is added.\n\nReaders: Occipital (`m_occipital`) and AFT (`m_aft_sendstate`). Subjects are\n`ck.{{account}}.event.thalamus-harness.send_state.v1.{{sender}}`; the sender is\nthe filename prefix. Each sample has seq 2 after its initial notice. The delivered\nsend still has an active run: delivery is a receipt, not a state. A retracted\nsend has a notice-only state: send_status refuses to return its status with\n`send_retracted`. Nats-Msg-Id is `{{session_ref}}:{{send_id}}:{{seq}}`, using the\ncaller's wire send id.\n\nRe-record into a new sample version with `THALAMUS_RECORD_DIR` and\n`THALAMUS_RECORD_COMMIT` set when running the named test. SHA256SUMS covers\nthe three JSON bodies and this README.\n");
        std::fs::write(dir.join("README.md"), readme).unwrap();
    }
    let readme = std::fs::read(recording.as_ref().unwrap_or(&published).join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    if let Some(dir) = recording {
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}
