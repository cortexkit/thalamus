use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_extension_abort_does_not_end_its_process() {
    let rig = rig().await;
    let auth = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js");
    std::fs::write(
        auth,
        r#"export default function (pi) {
  pi.on("message_start", (event, ctx) => {
    if (event.message.role === "user" && JSON.stringify(event.message).includes("LOCAL_ABORT")) {
      ctx.abort();
    }
  });
}"#,
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let pid = running_pid(&rig.data).unwrap();
    let first = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"abort","prompt":"LOCAL_ABORT"}),
    )
    .await;
    let end = ended(&runner, &core, &first["run_id"], 30).await;
    assert_eq!(end["state"], "interrupted", "{end}");
    assert_eq!(end["reason"], "host_interrupted", "{end}");

    let next = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"next","prompt":"AFTER_LOCAL_STOP"}),
    )
    .await;
    rig.requested("AFTER_LOCAL_STOP").await;
    assert_eq!(
        ended(&runner, &core, &next["run_id"], 30).await["state"],
        "completed"
    );
    assert_eq!(running_pid(&rig.data), Some(pid));
    hosted.shutdown().await;
}

pub(super) async fn delivered_turn(
    _rig: &Rig,
    runner: &crate::runner::Runner,
    core: &crate::runner::Binding,
    id: &str,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let status =
            open_tests::call_as(runner, core, "session.send_status", json!({"send_id":id}))
                .await
                .unwrap();
        if status["delivered"]["as"] == "turn" {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "held steer did not start its own run: {status}"
        );
        open_tests::call_as(runner, core, "session.head", json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_two_untaken_steers_at_stop_start_one_ordered_run() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"ending","prompt":"ENDING_TURN STALL_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    for (id, text) in [("one", "FIRST_HELD_STEER"), ("two", "SECOND_HELD_STEER")] {
        open_tests::call_as(
            &runner,
            &core,
            "session.send",
            json!({"send_id":id,"prompt":text,"delivery":"steer"}),
        )
        .await
        .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        while pi_state(&rig, &runner).await["pendingMessageCount"]
            != if id == "one" { 1 } else { 2 }
        {
            assert!(Instant::now() < deadline, "Pi did not queue {id}");
            open_tests::call_as(&runner, &core, "session.head", json!({}))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    open_tests::call_as(
        &runner,
        &core,
        "run.cancel",
        json!({"run_id":turn["run_id"]}),
    )
    .await
    .unwrap();
    let stopped = ended(&runner, &core, &turn["run_id"], 30).await;
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    let first = delivered_turn(&rig, &runner, &core, "one").await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let second = loop {
        let status = open_tests::call_as(
            &runner,
            &core,
            "session.send_status",
            json!({"send_id":"two"}),
        )
        .await
        .unwrap();
        if status["delivered"]["as"] == "step" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "second steer did not join: {status}"
        );
        open_tests::call_as(&runner, &core, "session.head", json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(first["run_id"], second["run_id"]);
    assert_ne!(first["run_id"], turn["run_id"]);
    assert_eq!(
        ended(&runner, &core, &first["run_id"], 30).await["state"],
        "completed"
    );
    let journal = std::fs::read_to_string(&rig.session_file).unwrap();
    assert!(journal.find("FIRST_HELD_STEER").unwrap() < journal.find("SECOND_HELD_STEER").unwrap());
    let records = host.runs_for_test(&core.session_ref().unwrap());
    let old = records
        .iter()
        .find(|run| json!(run.run_id) == turn["run_id"])
        .unwrap();
    assert!(old.steers.is_empty(), "{records:?}");
    assert!(matches!(
        receipt_holding(&rig, &host, "SECOND_HELD_STEER")
            .unwrap()
            .state,
        thalamus_harness::ledger::ReceiptState::Landed { .. }
    ));
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_a_taken_steer_stays_with_the_ending_run() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"ending","prompt":"ENDING_TURN HOLD_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"taken","prompt":"TAKEN_STEER","delivery":"steer"}),
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while pi_state(&rig, &runner).await["pendingMessageCount"] != 1 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    open_tests::release_held_reply(rig.mock.1);
    assert_eq!(
        ended(&runner, &core, &turn["run_id"], 30).await["state"],
        "completed"
    );
    let status = open_tests::call_as(
        &runner,
        &core,
        "session.send_status",
        json!({"send_id":"taken"}),
    )
    .await
    .unwrap();
    assert_eq!(status["run_id"], turn["run_id"], "{status}");
    assert_eq!(status["delivered"]["as"], "step", "{status}");
    let records = open_tests::host(&rig.f).runs_for_test(&core.session_ref().unwrap());
    assert_eq!(records.len(), 1, "{records:?}");
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_a_queued_send_still_waits_for_the_ending_run() {
    let rig = rig().await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"ending","prompt":"ENDING_TURN HOLD_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"queued","prompt":"QUEUED_NEXT_TURN","delivery":"queue"}),
    )
    .await
    .unwrap();
    assert!(rig.models_asked_for("QUEUED_NEXT_TURN").is_empty());
    assert!(receipt_holding(&rig, &host, "QUEUED_NEXT_TURN")
        .is_none_or(|receipt| receipt.state == thalamus_harness::ledger::ReceiptState::Accepted));
    open_tests::release_held_reply(rig.mock.1);
    assert_eq!(
        ended(&runner, &core, &turn["run_id"], 30).await["state"],
        "completed"
    );
    let next = delivered_turn(&rig, &runner, &core, "queued").await;
    assert_ne!(next["run_id"], turn["run_id"]);
    assert_eq!(
        ended(&runner, &core, &next["run_id"], 30).await["state"],
        "completed"
    );
    hosted.shutdown().await;
}

/// Hold the RPC handoff until Pi reports its settled boundary, so the steer misses
/// the ending turn without depending on the speed of either process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_head_a_turn_end_steer_starts_its_own_run_without_another_send() {
    use thalamus_harness::ledger::ReceiptState;
    let rig = rig().await;
    let hosted = rig.start().await;
    let (runner, host) = (open_tests::runner(&rig.f), open_tests::host(&rig.f));
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "ending", "prompt": "ENDING_TURN HOLD_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    let gate = host.hold_handoffs_for_test();
    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "late-steer", "prompt": "KEPT_STEER_TEXT", "delivery": "steer"}),
    )
    .await
    .unwrap();
    until("the steer handoff to be held", 20, &rig.stderr, || {
        receipt_holding(&rig, &host, "KEPT_STEER_TEXT")
            .is_some_and(|receipt| receipt.state == ReceiptState::HandedToHost)
    })
    .await;
    open_tests::release_held_reply(rig.mock.1);
    let ended_turn = ended(&runner, &core, &turn["run_id"], 30).await;
    assert_eq!(ended_turn["state"], "completed", "{ended_turn}");
    until("Pi to settle", 20, &rig.stderr, || {
        rig.pipe(&runner).busy() == Some(false)
    })
    .await;
    gate.close();

    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        let status = open_tests::call_as(
            &runner,
            &core,
            "session.send_status",
            json!({"send_id": "late-steer"}),
        )
        .await
        .unwrap();
        if status["delivered"]["as"] == "turn" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "held steer did not start its own run without another send: {status}"
        );
        open_tests::call_as(&runner, &core, "session.head", json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_ne!(status["run_id"], turn["run_id"], "{status}");
    let completed = ended(&runner, &core, &status["run_id"], 30).await;
    assert_eq!(completed["state"], "completed", "{completed}");
    assert_eq!(rig.models_asked_for("KEPT_STEER_TEXT").len(), 1);
    assert_eq!(pi_state(&rig, &runner).await["pendingMessageCount"], 0);
    hosted.shutdown().await;
}
