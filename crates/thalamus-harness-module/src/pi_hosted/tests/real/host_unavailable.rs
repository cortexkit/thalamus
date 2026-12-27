use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_host_unavailable_retires_before_reattach_and_never_hands_over() {
    let mut rig = rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    rig.adopt(&runner, false).await;
    let core = rig.core();
    let reference = core.session_ref().unwrap();
    runner.intake_ended_for_test(&reference).await;
    runner.hold_host_handover_for_test(&reference);
    let pending = open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"unavailable", "prompt":"NEVER_HAND_AFTER_REATTACH"}),
    )
    .await
    .unwrap();
    assert_eq!(pending["state"], "pending");
    let id = json!(["prefrontal-core", "unavailable"]).to_string();
    drop(runner);
    // Pi stays alive under its holder, but the new module has no attached extension
    // until its listener and supervisor return. The send was never offered to Pi.
    rig.go_away(hosted).await;
    let host = open_tests::host(&rig.f);
    crate::pi_hosted::recovering(&rig.data, &host);
    let runner = open_tests::runner(&rig.f);
    runner.recover().await.unwrap();
    runner.age_host_wait_for_test(&reference, &id, 300_000);
    runner.sweep().await;
    let ended = open_tests::call_as(
        &runner,
        &core,
        "session.send_status",
        json!({"send_id":"unavailable"}),
    )
    .await
    .unwrap();
    assert_eq!(ended["state"], "not_delivered", "{ended}");
    assert_eq!(ended["reason"], "host_unavailable");
    // Pi's default delivery list chooses whether to join or start a turn when its
    // host is ready. Until then the send has no run result to read.
    if let Some(run_id) = ended.get("run_id") {
        let result = open_tests::call_as(&runner, &core, "run.result", json!({"run_id":run_id}))
            .await
            .unwrap();
        assert_eq!(result["error"]["class"], "host_unavailable");
    }
    let hosted = rig.come_back().await;
    until(
        "the head to reattach after the send was retired",
        60,
        &rig.stderr,
        || open_tests::attached(&rig.f, &rig.session),
    )
    .await;
    runner.sweep().await;
    assert_eq!(
        open_tests::call_as(
            &runner,
            &core,
            "session.send_status",
            json!({"send_id":"unavailable"})
        )
        .await
        .unwrap(),
        ended
    );
    assert!(!std::fs::read_to_string(&rig.session_file)
        .unwrap()
        .contains("NEVER_HAND_AFTER_REATTACH"));
    assert!(open_tests::captures(rig.mock.1)
        .iter()
        .all(|request| !request.to_string().contains("NEVER_HAND_AFTER_REATTACH")));
    hosted.shutdown().await;
}
