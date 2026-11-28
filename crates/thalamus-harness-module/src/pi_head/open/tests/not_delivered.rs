//! Pi's checked pre-write close and subject-bound holder zero-write proof reach the
//! runner's one extra handover, without turning an unanswered write into a retry.
use super::*;
use thalamus_harness::ledger::{not_forwarded_causes, ReceiptState};

const TEXT: &str = "proven-unsent prompt";

async fn prepare(f: &Fixture) {
    open_on_journal(f, "pi-one").await;
    f.pi.until_busy(Some(false)).await;
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &runner(f),
        &head_binding("pi-one", "prefrontal-core"),
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();
}

async fn restart_fake_pi(f: &mut Fixture) {
    let host = host(f);
    let record = runner(f).session(&reference("pi-one")).unwrap().unwrap();
    let old = host.attached.lock().unwrap()[&record.key]
        .rpc
        .as_ref()
        .unwrap()
        .0
        .clone();
    // A real supervisor releases the stopped child before starting its successor.
    host.release_pi_hashed(&old);
    f.pi = crate::pi_hosted::rpc::tests::FakePi::start();
    prepare(f).await;
}

async fn status(f: &Fixture) -> Value {
    call_as(
        &runner(f),
        &head_binding("pi-one", "prefrontal-core"),
        "session.send_status",
        json!({"send_id": "zero-write"}),
    )
    .await
    .unwrap()
}

fn received(f: &Fixture) -> usize {
    f.pi.commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| command["type"] == "prompt" && command["message"] == TEXT)
        .count()
}

async fn proof_count(f: &Fixture, count: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let receipts = receipts_with(f, TEXT);
        if receipts
            .iter()
            .filter(|r| matches!(r.state, ReceiptState::NotSent { .. }))
            .count()
            == count
        {
            assert!(
                receipts.iter().all(|r| r
                    .not_forwarded
                    .as_ref()
                    .is_some_and(|proof| proof.cause == not_forwarded_causes::NOTHING_WRITTEN)),
                "{receipts:?}"
            );
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected {count} proven zero-write receipts, got {receipts:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn zero_write(closed_before_build: bool, twice: bool) {
    let mut f = fixture();
    prepare(&f).await;
    let gate = host(&f).hold_handoffs_for_test();
    if !closed_before_build {
        f.pi.not_written
            .store(if twice { 2 } else { 1 }, Ordering::SeqCst);
    }
    call_as(
        &runner(&f),
        &head_binding("pi-one", "prefrontal-core"),
        "session.send",
        json!({"send_id": "zero-write", "prompt": TEXT}),
    )
    .await
    .unwrap();
    // The send is answered once it is saved; wait for its hand-over to reach the held
    // delivery before the connection to Pi closes.
    runner(&f)
        .handover_finished_for_test(&reference("pi-one"))
        .await;
    if closed_before_build {
        f.pi.rpc.close_calls_for_test();
    }
    gate.close();
    proof_count(&f, 1).await;
    assert_eq!(received(&f), 0);
    if closed_before_build && !twice {
        restart_fake_pi(&mut f).await;
    }
    runner(&f).host_reported(&reference("pi-one")).await;
    // The first proof keeps the send pending and gives it a new delivery id.
    assert_ne!(status(&f).await["state"], "not_delivered");
    runner(&f).host_reported(&reference("pi-one")).await;
    let expected = if twice {
        proof_count(&f, 2).await;
        runner(&f).host_reported(&reference("pi-one")).await;
        let answer = status(&f).await;
        assert_eq!(answer["state"], "not_delivered", "{answer}");
        assert_eq!(answer["reason"], "handover_failed", "{answer}");
        let result = call_as(
            &runner(&f),
            &head_binding("pi-one", "prefrontal-core"),
            "run.result",
            json!({"run_id": answer["run_id"]}),
        )
        .await
        .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["class"], "handover_failed", "{result}");
        assert_eq!(result["error"]["cause"], "nothing_written", "{result}");
        0
    } else {
        given_to_pi(&f, 1).await;
        store_entries(
            &f,
            &reference("pi-one"),
            &[pi_user("landed-user", 10, TEXT), pi_reply("done", 20)],
        )
        .await;
        runner(&f).host_reported(&reference("pi-one")).await;
        assert_eq!(status(&f).await["delivered"]["as"], "turn");
        1
    };
    let answer = status(&f).await;
    let receipts = receipts_with(&f, TEXT);
    assert_eq!(receipts.len(), 2, "only one extra handover: {receipts:?}");
    assert_ne!(
        receipts[0].request.delivery_id,
        receipts[1].request.delivery_id
    );
    for _ in 0..2 {
        runner(&f).host_reported(&reference("pi-one")).await;
    }
    assert_eq!(received(&f), expected, "after later passes");
    let mut total = received(&f);
    f = reopened(f).await;
    prepare(&f).await;
    runner(&f).recover().await.unwrap();
    runner(&f).host_reported(&reference("pi-one")).await;
    total += received(&f);
    assert_eq!(total, expected, "after a module restart");
    restart_fake_pi(&mut f).await;
    for _ in 0..2 {
        runner(&f).host_reported(&reference("pi-one")).await;
    }
    total += received(&f);
    assert_eq!(total, expected, "after a host restart");
    assert_eq!(status(&f).await, answer);
}

#[tokio::test]
async fn p07_a_closed_rpc_is_handed_over_once_more_and_lands_once() {
    zero_write(true, false).await;
}

#[tokio::test]
async fn p07_two_checked_closed_rpcs_read_not_delivered_and_never_reach_pi() {
    zero_write(true, true).await;
}

#[tokio::test]
async fn p08_a_holders_zero_write_is_handed_over_once_more_and_lands_once() {
    zero_write(false, false).await;
}

#[tokio::test]
async fn p08_two_holder_zero_writes_read_not_delivered_and_never_reach_pi() {
    zero_write(false, true).await;
}
