use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_pi_stopped_usage_keeps_anthropic_message_start_counts() {
    // The sample exercises this checkout's extension against the pinned Pi.
    // The fixture uses a placeholder commit ID to name the staged extension.
    let rig = rig_with_commit("000000000".into()).await;
    let mut models = probe_models(rig.mock.1);
    models["providers"]["probe"]["api"] = json!("anthropic-messages");
    std::fs::write(
        agent_folder(&rig.data, "demo").join("models.json"),
        models.to_string(),
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let publisher = crate::session_events::Publisher::open(
        open_tests::sqlite(&rig.f),
        &crate::health::Health::default(),
    )
    .unwrap();
    runner.set_step_publisher(publisher.clone());
    let payer = crate::payer::Payer::open_declaring(&rig.data, None, ["pi"].into()).unwrap();
    runner.enable_payer(payer.clone()).unwrap();
    rig.adopt(&runner, false).await;
    let mut live = runner
        .subscribe(&core, &json!({"live_ids":true}))
        .await
        .unwrap();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"stop","prompt":"HOLD_ANTHROPIC_REPLY"}),
    )
    .await;
    let run = &turn["run_id"];
    tokio::time::timeout(Duration::from_secs(20), async {
        while !runner
            .next_events(&mut live)
            .await
            .unwrap()
            .iter()
            .any(|frame| frame["event"]["type"] == "text_delta")
        {}
    })
    .await
    .expect("the held Anthropic reply did not stream text");
    // The test uses Pi's native Anthropic transport and supplies a payer identity
    // explicitly, without adding any provider counters to the report.
    assert!(runner.take_billing_report(
        &rig.reference(),
        &json!({"kind":"billing","attempt_id":"pi-cut",
        "request_kind":"primary","provider":"probe","model":"probe","credential_id":"example",
        "outcome":"cut","status":200,"provider_response_id":"msg_probe"})
    ));
    assert_eq!(
        open_tests::call_as(&runner, &core, "run.cancel", json!({"run_id": run}))
            .await
            .unwrap(),
        "ack"
    );
    open_tests::release_held_reply(rig.mock.1);
    let status = ended(&runner, &core, run, 20).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    assert_eq!(status["usage"]["stopped_steps"], 1, "{status}");
    let hint: Value = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(hint) = publisher
                .pending_for_test(0)
                .await
                .into_iter()
                .filter(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
                .map(|notice| serde_json::from_str::<Value>(&notice.body).unwrap())
                .find(|hint| &hint["run_id"] == run)
            {
                break hint;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the stopped Pi step did not publish its hint");
    assert_eq!(hint["input_tokens"], 11, "{hint}");
    assert_eq!(hint["output_tokens"], 3, "{hint}");
    assert_eq!(hint["estimated"], json!(["output_tokens"]), "{hint}");
    assert_eq!(hint["terminal_status"], "cancelled", "{hint}");
    let row = crate::runner::stopped_usage_samples::payer_row(&payer, "pi-cut", "main").await;
    let payer_usage: Value = serde_json::from_str(row["usage_json"].as_str().unwrap()).unwrap();
    assert_eq!(payer_usage["usage"]["input_tokens"], hint["input_tokens"]);
    println!(
        "STOPPED_USAGE_SAMPLE pi {}",
        json!({"step_finished":hint,
        "payer_row":row,"run_usage":status["usage"]})
    );
    hosted.shutdown().await;
}
