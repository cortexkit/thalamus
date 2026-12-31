use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.12.0 in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_hosted_pi_content_refusal_keeps_the_biology_subject() {
    use crate::claude_code::gateway::tests::{provider, Reply};

    let upstream = provider().await;
    let explanation = "Claude refused this request (stop_reason: refusal, category: bio).";
    let events = [
        json!({"type":"message_start","message":{"id":"msg_refused","type":"message",
            "role":"assistant","model":"probe","content":[],"stop_reason":null,"stop_sequence":null,
            "usage":{"input_tokens":10,"output_tokens":0}}}),
        json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_sequence":null,
            "stop_details":{"type":"refusal","category":"bio","explanation":explanation}},
            "usage":{"output_tokens":1}}),
        json!({"type":"message_stop"}),
    ];
    upstream.replies.lock().unwrap().push_back(Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream".into())],
        body: events
            .iter()
            .map(|event| {
                format!(
                    "event: {}\ndata: {event}\n\n",
                    event["type"].as_str().unwrap()
                )
            })
            .collect::<String>()
            .into_bytes(),
    });
    let rig = rig_with_commit("012345678".into()).await;
    let mut models = probe_models(rig.mock.1);
    models["providers"]["probe"]["api"] = json!("anthropic-messages");
    models["providers"]["probe"]["baseUrl"] = json!(format!("http://{}/v1", upstream.authority));
    std::fs::write(
        agent_folder(&rig.data, "demo").join("models.json"),
        models.to_string(),
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"content-refusal", "prompt":"Observe a provider refusal."
        }),
    )
    .await;
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    crate::tests::record_refusal("pi", &runner, &core, &status).await;
    let error = &status["error"];
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(error["class"], "permanent", "{status}");
    assert_eq!(error["provider_code"], "content_filter", "{status}");
    assert_eq!(error["message"], explanation, "{status}");
    let cause = &error["detail"]["causes"][0];
    assert_eq!(cause["code"], "content_refused", "{status}");
    assert_eq!(cause["values"]["about"], "biology", "{status}");
    assert_eq!(upstream.received.lock().unwrap().len(), 1);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Pi 1.12.0 in PI_BIN, Node and python3; loopback stand-in model"]
async fn real_pi_turn_ended_run_references_match_session_read() {
    use crate::runner::turn_reference_samples as samples;

    let rig = rig_with_commit("012345678".into()).await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let publisher = crate::session_events::Publisher::open(
        open_tests::sqlite(&rig.f),
        &crate::health::Health::default(),
    )
    .unwrap();
    runner.set_step_publisher(publisher.clone());
    rig.adopt(&runner, false).await;
    for (number, prompt) in [(1, "HOLD_TURN Say hello."), (2, "HOLD_TURN Say goodbye.")] {
        let mut live = runner
            .subscribe(&core, &json!({"live_ids":true}))
            .await
            .unwrap();
        let turn = open_tests::went_out(
            &runner,
            &core,
            &json!({"send_id":format!("turn-{number}"),"prompt":prompt}),
        )
        .await;
        let run = &turn["run_id"];
        let live_id = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                for frame in runner.next_events(&mut live).await.unwrap() {
                    let event = &frame["event"];
                    if event["type"] == "text_delta" && event["live_id"].is_string() {
                        assert!(event.get("mid").is_none(), "{event}");
                        return event["live_id"].clone();
                    }
                }
            }
        })
        .await
        .expect("the reply did not stream under a live id");
        open_tests::release_held_reply(rig.mock.1);
        let status = open_tests::run_end(&runner, &core, run).await;
        assert_eq!(status["state"], "completed", "{status}");
        let page = open_tests::call_as(
            &runner,
            &core,
            "session.read",
            json!({"from_ordinal":1,"limit":40}),
        )
        .await
        .unwrap();
        let (notice, queued) = samples::turn_end(&publisher, &core, run).await;
        let reply = samples::assert_references(&notice, &queued, &core, run, &page);
        assert_eq!(
            reply["mid"], reply["message"]["id"],
            "Pi journal id: {reply}"
        );
        assert_ne!(
            reply["mid"], live_id,
            "the streaming id is not a journal id"
        );
        if number == 2 {
            samples::record("pi-turn-ended.json", &notice);
        }
    }
    hosted.shutdown().await;
}

const REFUSED_INPUT: &str = "EXTENSION_REFUSED_INPUT";
const REFUSED_REPLAY: &str = "EXTENSION_REFUSED_REPLAY";
const REFUSAL_DETAIL: &str = "a Pi extension took the input without starting a turn";

fn refuse_input(rig: &Rig) {
    let extension = rig
        .home
        .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js");
    std::fs::write(
        extension,
        format!(
            r#"export default function (pi) {{
  pi.on("input", (event, ctx) => {{
    if (event.text !== {prompt} &&
        !(event.text === {replay} && event.streamingBehavior !== "steer")) return;
    ctx.ui.notify("A test extension refused the input.", "error");
    return {{ action: "handled" }};
  }});
}}"#,
            prompt = json!(REFUSED_INPUT),
            replay = json!(REFUSED_REPLAY),
        ),
    )
    .unwrap();
}

async fn refused_send(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    params: Value,
) -> Value {
    let send_id = params["send_id"].clone();
    open_tests::call_as(runner, owner, "session.send", params)
        .await
        .unwrap();
    wait_for_refused_send(runner, owner, send_id).await
}

async fn wait_for_refused_send(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    send_id: Value,
) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = open_tests::call_as(
            runner,
            owner,
            "session.send_status",
            json!({"send_id":send_id}),
        )
        .await
        .unwrap();
        assert!(status.get("delivered").is_none(), "{status}");
        if status["state"] == "not_delivered" {
            assert_eq!(status["reason"], "host_refused", "{status}");
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "the refused send never ended: {status}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_refusal_result(
    runner: &crate::runner::Runner,
    owner: &crate::runner::Binding,
    status: &Value,
) {
    assert!(status["run_id"].is_string(), "{status}");
    let result = open_tests::call_as(
        runner,
        owner,
        "run.result",
        json!({"run_id": status["run_id"]}),
    )
    .await
    .unwrap();
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_refused", "{result}");
    assert_eq!(result["error"]["message"], REFUSAL_DETAIL, "{result}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_handled_input_ends_a_listed_head_send() {
    let rig = rig_with_commit("012345678".into()).await;
    refuse_input(&rig);
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let baseline = open_tests::captures(rig.mock.1).len();
    let status = refused_send(
        &runner,
        &core,
        json!({"send_id":"refused-head-prompt", "prompt":REFUSED_INPUT}),
    )
    .await;
    assert_refusal_result(&runner, &core, &status).await;
    assert_eq!(open_tests::captures(rig.mock.1).len(), baseline);
    assert!(!std::fs::read_to_string(&rig.session_file)
        .unwrap()
        .contains(REFUSED_INPUT));
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_handled_input_ends_an_on_demand_worker_send() {
    let rig = rig_with_commit("012345678".into()).await;
    refuse_input(&rig);
    let (hosted, owner) = on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let baseline = open_tests::captures(rig.mock.1).len();
    let status = refused_send(
        &runner,
        &owner,
        json!({"send_id":"refused-worker-prompt", "prompt":REFUSED_INPUT,
            "plan":open_tests::head_plan(false, false, false),
            "model":{"provider":"probe","model":"probe"}}),
    )
    .await;
    assert_refusal_result(&runner, &owner, &status).await;
    assert_eq!(open_tests::captures(rig.mock.1).len(), baseline);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN), Node and python3"]
async fn real_hosted_pi_handled_input_refuses_a_steer_and_a_steer_replayed_after_stop() {
    let rig = rig_with_commit("012345678".into()).await;
    refuse_input(&rig);
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"stalled", "prompt":"ENDING_TURN STALL_TURN"}),
    )
    .await;
    rig.requested("ENDING_TURN").await;
    let refused = refused_send(
        &runner,
        &core,
        json!({"send_id":"refused-steer", "prompt":REFUSED_INPUT, "delivery":"steer"}),
    )
    .await;
    assert_eq!(refused["run_id"], turn["run_id"], "{refused}");
    let active = open_tests::call_as(
        &runner,
        &core,
        "run.status",
        json!({"run_id":turn["run_id"]}),
    )
    .await
    .unwrap();
    assert_eq!(active["state"], "active", "{active}");

    open_tests::call_as(
        &runner,
        &core,
        "session.send",
        json!({"send_id":"refused-replay", "prompt":REFUSED_REPLAY, "delivery":"steer"}),
    )
    .await
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while pi_state(&rig, &runner).await["pendingMessageCount"] != 1 {
        assert!(
            Instant::now() < deadline,
            "Pi did not queue the steer for replay"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    open_tests::call_as(
        &runner,
        &core,
        "run.cancel",
        json!({"run_id":turn["run_id"]}),
    )
    .await
    .unwrap();
    let replay = wait_for_refused_send(&runner, &core, json!("refused-replay")).await;
    assert_ne!(replay["run_id"], turn["run_id"], "{replay}");
    assert_refusal_result(&runner, &core, &replay).await;
    assert!(rig.models_asked_for(REFUSED_INPUT).is_empty());
    assert!(rig.models_asked_for(REFUSED_REPLAY).is_empty());
    hosted.shutdown().await;
}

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
