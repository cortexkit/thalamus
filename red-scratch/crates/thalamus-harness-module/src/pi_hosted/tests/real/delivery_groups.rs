//! Real Pi coverage of the runner's delivery, owner relay and reader surface.
use super::*;

const RECORD_DIR: &str = "THALAMUS_PI_DELIVERY_SAMPLES";

fn record(name: &str, body: &Value) {
    if let Some(dir) = std::env::var_os(RECORD_DIR) {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("{name}.json")),
            format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
        )
        .unwrap();
    }
}

async fn call(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
) -> Value {
    open_tests::call_as(runner, binding, method, params)
        .await
        .unwrap_or_else(|refusal| panic!("{method}: {refusal:?}"))
}

async fn refusal(
    runner: &crate::runner::Runner,
    binding: &crate::runner::Binding,
    method: &str,
    params: Value,
    code: &str,
) -> Value {
    let refused = open_tests::call_as(runner, binding, method, params)
        .await
        .expect_err(method);
    assert_eq!(refused.code, code, "{method}: {refused:?}");
    json!({"code": refused.code, "message": refused.message, "detail": refused.detail})
}

// Use a private staging folder name: the rig links the extension from the checkout
// under test, including when the sources are in a scratch copy without a git index.
async fn delivery_rig() -> Rig {
    #[cfg(not(feature = "test-support"))]
    panic!("run with --features test-support");
    #[cfg(feature = "test-support")]
    rig_with_commit("012345678".into()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_retract_withdraws_only_the_pending_submission() {
    let rig = delivery_rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let first = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id":"current", "prompt":"RETRACT_CURRENT HOLD_TURN"}),
    )
    .await;
    rig.requested("RETRACT_CURRENT").await;
    let send = json!({"send_id":"withdraw", "prompt":"PI_RETRACTED_WORDS"});
    let pending = call(&runner, &core, "session.send", send.clone()).await;
    let kept = call(
        &runner,
        &core,
        "session.send",
        json!({
            "send_id":"keep", "prompt":"PI_KEPT_WORDS"
        }),
    )
    .await;
    for reply in [&pending, &kept] {
        assert_eq!(reply["state"], "pending", "{reply}");
        assert!(reply["submission_id"].is_string(), "{reply}");
    }
    assert_ne!(pending["submission_id"], kept["submission_id"]);
    let retract = json!({"submission_id": pending["submission_id"]});
    let withdrawn = call(&runner, &core, "session.retract", retract.clone()).await;
    assert_eq!(withdrawn, "retracted");
    let again = call(&runner, &core, "session.retract", retract).await;
    assert_eq!(again, "not_pending");
    let retry = refusal(&runner, &core, "session.send", send, "send_retracted").await;
    open_tests::release_held_reply(rig.mock.1);
    assert_eq!(
        open_tests::run_end(&runner, &core, &first["run_id"]).await["state"],
        "completed"
    );
    let delivered = super::turn_end::delivered_turn(&rig, &runner, &core, "keep").await;
    let started = call(
        &runner,
        &core,
        "session.retract",
        json!({"submission_id":kept["submission_id"]}),
    )
    .await;
    assert_eq!(started, "already_started");
    assert_eq!(
        open_tests::run_end(&runner, &core, &delivered["run_id"]).await["state"],
        "completed"
    );
    assert!(delivered.get("submission_id").is_none(), "{delivered}");
    let page = call(&runner, &core, "session.read", json!({})).await;
    assert!(page.to_string().contains("PI_KEPT_WORDS"), "{page}");
    assert!(!page.to_string().contains("PI_RETRACTED_WORDS"), "{page}");
    assert!(open_tests::captures(rig.mock.1)
        .iter()
        .all(|capture| !capture.to_string().contains("PI_RETRACTED_WORDS")));
    record(
        "retract",
        &json!({"pending_send":pending, "retracted":withdrawn,
        "not_pending":again, "already_started":started, "send_retracted":retry,
        "kept_send_status":delivered}),
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_user_command_replies_are_private_to_the_owner_relay() {
    let rig = delivery_rig().await;
    let provider = open_tests::provider(&rig.f);
    provider.commands.lock().unwrap().insert(
        "aft".into(),
        json!([{
            "name":"probe-status", "description":"Show private status", "argument_hint":"words"
        }]),
    );
    provider.command_replies.lock().unwrap().insert(
        "probe-status".into(),
        json!({
            "state":"done", "text":"PI_PRIVATE_COMMAND_REPLY"
        }),
    );
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let baseline = call(&runner, &core, "session.baseline", json!({})).await;
    assert_eq!(
        baseline["baseline"]["user_commands"],
        json!([{
            "provider":"aft", "name":"probe-status", "description":"Show private status", "argument_hint":"words"
        }])
    );
    let input = "  PI_PRIVATE_COMMAND_INPUT\n ";
    let invoke =
        json!({"command":"probe-status", "input":input, "invocation_id":"private-command"});
    let reply = call(&runner, &core, "session.user_command", invoke.clone()).await;
    assert_eq!(
        reply["reply"],
        json!({"state":"done", "text":"PI_PRIVATE_COMMAND_REPLY"})
    );
    assert_eq!(
        call(&runner, &core, "session.user_command", invoke.clone()).await,
        reply
    );
    let status_request = json!({"call_key":reply["call_key"]});
    let status = call(
        &runner,
        &core,
        "session.user_command_status",
        status_request.clone(),
    )
    .await;
    assert_eq!(
        status,
        json!({"state":"done", "text":"PI_PRIVATE_COMMAND_REPLY", "progress":[]})
    );
    let stranger = open_tests::head_binding(&rig.session, "stranger");
    refusal(
        &runner,
        &stranger,
        "session.user_command",
        invoke,
        "scope_owner_mismatch",
    )
    .await;
    refusal(
        &runner,
        &stranger,
        "session.user_command_status",
        status_request,
        "scope_owner_mismatch",
    )
    .await;
    let invocations: Vec<_> = provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, body)| body["name"] == "user_command.invoke")
        .cloned()
        .collect();
    assert_eq!(invocations.len(), 1, "{invocations:?}");
    assert_eq!(invocations[0].0, "aft");
    assert_eq!(invocations[0].1["arguments"]["input"], input);
    assert_eq!(invocations[0].1["call_key"], reply["call_key"]);

    // Read the transcript and make another request after the command: its text and
    // private reply must be absent from all three surfaces, including Pi's journal.
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"after-command", "prompt":"ORDINARY_AFTER_COMMAND"
        }),
    )
    .await;
    assert_eq!(
        open_tests::run_end(&runner, &core, &turn["run_id"]).await["state"],
        "completed"
    );
    let page = call(&runner, &core, "session.read", json!({})).await;
    let requests = open_tests::captures(rig.mock.1);
    let later = requests
        .iter()
        .find(|request| request.to_string().contains("ORDINARY_AFTER_COMMAND"))
        .unwrap();
    for (surface, text) in [
        ("read", page.to_string()),
        ("request", later.to_string()),
        (
            "journal",
            std::fs::read_to_string(&rig.session_file).unwrap(),
        ),
    ] {
        for private in [
            "PI_PRIVATE_COMMAND_INPUT",
            "PI_PRIVATE_COMMAND_REPLY",
            "probe-status",
        ] {
            assert!(
                !text.contains(private),
                "{surface} included {private}: {text}"
            );
        }
    }
    record(
        "user-commands",
        &json!({"baseline":baseline, "invocation_reply":reply, "status":status}),
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_stream_resumes_strictly_after_a_read_head() {
    let rig = delivery_rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let before = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"before-cursor", "prompt":"BEFORE_CURSOR"
        }),
    )
    .await;
    assert_eq!(
        open_tests::run_end(&runner, &core, &before["run_id"]).await["state"],
        "completed"
    );
    let page = call(&runner, &core, "session.read", json!({})).await;
    assert!(page.to_string().contains("BEFORE_CURSOR"), "{page}");
    assert!(page["head"].is_object(), "{page}");
    let from = json!({"from":page["head"]});
    let mut continuous = runner.subscribe(&core, &from).await.unwrap();
    let after = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"after-cursor", "prompt":"AFTER_CURSOR SLOW_TURN"
        }),
    )
    .await;
    assert_eq!(
        open_tests::run_end(&runner, &core, &after["run_id"]).await["state"],
        "completed"
    );
    let latest = call(&runner, &core, "session.read", json!({})).await;
    let mut replay = runner.subscribe(&core, &from).await.unwrap();
    let controls = |frames: Vec<Value>| -> Vec<Value> {
        frames
            .into_iter()
            .filter(|frame| frame["kind"] == "control")
            .collect()
    };
    let without_stream_sequence = |frames: &[Value]| -> Vec<Value> {
        frames
            .iter()
            .cloned()
            .map(|mut frame| {
                // Live-only display frames advance the connection's sequence but never replay.
                frame.as_object_mut().unwrap().remove("seq");
                frame
            })
            .collect()
    };
    let replayed = controls(runner.poll_later(&mut replay).await.unwrap());
    assert_eq!(
        without_stream_sequence(&replayed),
        without_stream_sequence(&controls(runner.poll_later(&mut continuous).await.unwrap()))
    );
    assert!(runner.poll_later(&mut replay).await.unwrap().is_empty());
    let before_mids: std::collections::BTreeSet<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["mid"].as_str().unwrap())
        .collect();
    let new_mids: Vec<_> = latest["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["mid"].as_str().unwrap())
        .filter(|mid| !before_mids.contains(mid))
        .collect();
    assert_eq!(new_mids.len(), 2, "{latest}");
    let events: Vec<_> = replayed.iter().map(|frame| &frame["event"]).collect();
    for kind in ["message_started", "message_finished"] {
        let seen: std::collections::BTreeSet<_> = events
            .iter()
            .filter(|event| event["type"] == kind)
            .map(|event| event["mid"].as_str().unwrap())
            .collect();
        assert_eq!(
            seen,
            new_mids.iter().copied().collect(),
            "{kind}: {events:?}"
        );
        assert_eq!(
            events.iter().filter(|event| event["type"] == kind).count(),
            new_mids.len()
        );
    }
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "run_finished" && event["run_id"] == after["run_id"])
            .count(),
        1,
        "{events:?}"
    );
    let mut cursors = std::collections::BTreeSet::new();
    for frame in &replayed {
        assert!(
            frame["cursor"].is_object() && frame["cursor"] != page["head"],
            "{frame}"
        );
        assert!(
            cursors.insert(frame["cursor"].to_string()),
            "duplicate: {frame}"
        );
    }
    record(
        "streaming",
        &json!({"page":page, "resume":from, "control_frames":replayed,
        "page_after":latest}),
    );
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_retention_expires_a_worker_and_does_not_expire_a_listed_head() {
    let rig = delivery_rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let head_refusal = refusal(&runner, &core, "session.send", json!({
        "send_id":"head-retention", "prompt":"DO_NOT_RETAIN_A_HEAD_FOR_ONE_SECOND", "retention":1
    }), "invalid_params").await;
    assert_eq!(head_refusal["detail"]["field"], "retention");
    hosted.shutdown().await;

    let rig = delivery_rig().await;
    let (hosted, owner) = super::on_demand::start_sessions(&rig);
    let runner = open_tests::runner(&rig.f);
    let describe = call(&runner, &owner, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    assert!(checked.declares("retention"), "{describe}");
    let staged = call(
        &runner,
        &owner,
        "session.send",
        json!({
            "send_id":"short-retention", "prompt":"WORKER_EXPIRES_AFTER_THIS_TURN", "retention":1,
            "plan":open_tests::head_plan(false, false, false),
            "model":{"provider":"probe", "model":"probe"}
        }),
    )
    .await;
    let landed = super::turn_end::delivered_turn(&rig, &runner, &owner, "short-retention").await;
    assert_eq!(
        open_tests::run_end(&runner, &owner, &landed["run_id"]).await["state"],
        "completed"
    );
    let reference = owner.session_ref().unwrap();
    let finished = runner.session(&reference).unwrap().unwrap();
    assert_eq!(finished.retention, Some(1));
    assert!(finished.expired_at.is_none());
    let deadline = Instant::now() + Duration::from_secs(20);
    let expired_at = loop {
        runner.sweep().await;
        if let Some(at) = runner.session(&reference).unwrap().unwrap().expired_at {
            break at;
        }
        assert!(Instant::now() < deadline, "the idle worker did not expire");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(expired_at, finished.last_activity + 1_000);
    let mut expired = serde_json::Map::new();
    for (method, params) in [
        ("session.read", json!({})),
        ("session.head", json!({})),
        ("run.result", json!({"run_id":landed["run_id"]})),
        ("run.status", json!({"run_id":landed["run_id"]})),
        (
            "session.retract",
            json!({"submission_id":staged["submission_id"]}),
        ),
    ] {
        let answer = refusal(&runner, &owner, method, params, "expired").await;
        assert_eq!(answer["detail"], json!({"expired_at_ms":expired_at}));
        expired.insert(method.to_owned(), answer);
    }
    record(
        "retention",
        &json!({"head_retention_refusal":head_refusal,
        "worker_send_reply":staged, "expired":expired}),
    );
    record("role-describe", &describe);
    hosted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_interrupt_waits_for_a_running_tool_and_starts_its_own_turn() {
    let rig = delivery_rig().await;
    open_tests::name_senders(&rig.f);
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({
            "content": [{"type":"text", "text":"WAITED_TOOL_RESULT"}]
        }),
    );
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());

    // Pi 1.6.0 prepares the whole parallel batch before any tool executes. Pause
    // the second execute at the extension's HTTP boundary, after preparation, so
    // only the first reaches the runner before the interrupt is recorded.
    std::fs::write(
        rig.home
            .join("auth/node_modules/@cortexkit/pi-anthropic-auth/index.js"),
        r#"
import { existsSync, writeFileSync } from "node:fs";
import { setTimeout } from "node:timers/promises";
export default function () {
  const fetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (String(url).endsWith("/pi/tools/execute")
        && JSON.parse(init.body).call_id === "call_batch_second") {
      const probe = process.env.HOSTED_TEST_PROBE;
      const end = Date.now() + 20_000;
      while (!existsSync(`${probe}.allow-second`) && Date.now() < end) await setTimeout(10);
      const reply = await fetch(url, init);
      writeFileSync(`${probe}.second-answer`, await reply.clone().text());
      return reply;
    }
    return fetch(url, init);
  };
}
"#,
    )
    .unwrap();
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    let phone = open_tests::head_binding(&rig.session, "stopper");
    rig.adopt(&runner, true).await;
    let grant = call(&runner, &phone, "session.head", json!({})).await;
    assert_eq!(grant["sender"]["interrupt"], true, "{grant}");
    let first = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"before-interrupt", "prompt":"BEFORE_INTERRUPT_TOOL ABORT_TOOL_BATCH"
        }),
    )
    .await;
    let started_keys = || -> Vec<Value> {
        provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body["tool_call_id"].clone())
            .collect()
    };
    until("first provider call", 20, &rig.stderr, || {
        !started_keys().is_empty()
    })
    .await;
    assert_eq!(started_keys(), [json!("call_batch_first")]);
    let pipe = rig.pipe(&runner);
    let aborts = pipe.aborts();
    let successor =
        json!({"send_id":"interrupt", "prompt":"AFTER_INTERRUPT_TOOL", "delivery":"interrupt"});
    let sending = tokio::spawn({
        let runner = runner.clone();
        let phone = phone.clone();
        let successor = successor.clone();
        async move { open_tests::call_as(&runner, &phone, "session.send", successor).await }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    let pending = loop {
        let reply = open_tests::call_as(
            &runner,
            &phone,
            "session.send_status",
            json!({"send_id":"interrupt"}),
        )
        .await;
        match reply {
            Ok(reply) if reply["state"] == "pending" => break reply,
            Err(refusal) if refusal.code == "unknown_send" => {}
            other => panic!("expected an interrupt waiting for the tool: {other:?}"),
        }
        assert!(
            Instant::now() < deadline,
            "the interrupt was not durably pending"
        );
        if sending.is_finished() {
            panic!(
                "the interrupt did not wait for the tool: {:?}",
                sending.await.unwrap()
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let retract = call(
        &runner,
        &core,
        "session.retract",
        json!({
            "submission_id":pending["submission_id"]
        }),
    )
    .await;
    assert_eq!(retract, "already_started");
    std::fs::write(rig.probe.with_extension("allow-second"), "").unwrap();
    let second_answer = rig.probe.with_extension("second-answer");
    stored(&second_answer, "call_not_run", &rig.stderr).await;
    assert_eq!(
        pipe.aborts(),
        aborts,
        "Pi was aborted before the running tool returned"
    );
    assert_eq!(started_keys(), [json!("call_batch_first")]);
    assert_eq!(
        call(
            &runner,
            &core,
            "run.status",
            json!({"run_id":first["run_id"]})
        )
        .await["state"],
        "active"
    );
    assert!(rig.models_asked_for("AFTER_INTERRUPT_TOOL").is_empty());
    gate.add_permits(1);
    let send_reply = sending.await.unwrap().unwrap();
    let stopped = open_tests::run_end(&runner, &core, &first["run_id"]).await;
    let result = call(
        &runner,
        &core,
        "run.result",
        json!({"run_id":first["run_id"]}),
    )
    .await;
    for reply in [&stopped, &result] {
        assert_eq!(reply["state"], "cancelled", "{reply}");
        assert!(reply.get("reason").is_none(), "{reply}");
    }
    let landed = super::turn_end::delivered_turn(&rig, &runner, &phone, "interrupt").await;
    assert_ne!(landed["run_id"], first["run_id"]);
    let completed = open_tests::run_end(&runner, &core, &landed["run_id"]).await;
    assert_eq!(completed["state"], "completed", "{completed}");
    assert_eq!(started_keys(), [json!("call_batch_first")]);
    assert_eq!(rig.models_asked_for("AFTER_INTERRUPT_TOOL").len(), 1);
    let leaked: Vec<_> = open_tests::captures(rig.mock.1)
        .into_iter()
        .filter(|capture| {
            let request = capture["body"].to_string();
            request.contains("WAITED_TOOL_RESULT") && !request.contains("AFTER_INTERRUPT_TOOL")
        })
        .collect();
    assert!(
        leaked.is_empty(),
        "a model request escaped the interrupt fence: {leaked:?}"
    );
    record(
        "interrupt",
        &json!({"sender_head":grant, "pending_send_status":pending, "retract_while_waiting":retract,
        "send_reply":send_reply, "stopped_run_status":stopped, "stopped_run_result":result,
        "successor_send_status":landed, "successor_run_status":completed}),
    );
    hosted.shutdown().await;
}

/// Pin the order of an already handed steer and an interrupting message when a model
/// stream ends before its next request can take the steer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_interrupt_reconciles_a_waiting_steer() {
    let rig = delivery_rig().await;
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, false).await;
    let first = open_tests::went_out(
        &runner,
        &core,
        &json!({
            "send_id":"before-steer", "prompt":"WAITING_STEER_FIRST STALL_TURN"
        }),
    )
    .await;
    rig.requested("WAITING_STEER_FIRST").await;
    call(
        &runner,
        &core,
        "session.send",
        json!({
            "send_id":"waiting", "prompt":"WAITING_STEER_TEXT", "delivery":"steer"
        }),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while pi_state(&rig, &runner).await["pendingMessageCount"] != 1 {
        assert!(
            Instant::now() < deadline,
            "Pi never accepted its queued steer"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let next = call(
        &runner,
        &core,
        "session.send",
        json!({
            "send_id":"interrupt", "prompt":"WAITING_STEER_INTERRUPT", "delivery":"interrupt"
        }),
    )
    .await;
    let stopped = open_tests::run_end(&runner, &core, &first["run_id"]).await;
    assert_eq!(stopped["state"], "cancelled", "{stopped}");
    assert!(stopped.get("reason").is_none(), "{stopped}");
    assert_eq!(stopped["final_step_finish_reason"], "aborted", "{stopped}");
    let next_status = super::turn_end::delivered_turn(&rig, &runner, &core, "interrupt").await;
    assert_eq!(
        open_tests::run_end(&runner, &core, &next_status["run_id"]).await["state"],
        "completed"
    );
    let steer = call(
        &runner,
        &core,
        "session.send_status",
        json!({"send_id":"waiting"}),
    )
    .await;
    let requests = open_tests::captures(rig.mock.1);
    let prompt_order: Vec<_> = requests
        .iter()
        .map(|capture| {
            let text = capture["body"]["messages"].to_string();
            [
                text.contains("WAITING_STEER_TEXT"),
                text.contains("WAITING_STEER_INTERRUPT"),
            ]
        })
        .collect();
    assert_eq!(
        prompt_order
            .into_iter()
            .filter(|flags| flags[0] || flags[1])
            .collect::<Vec<_>>(),
        [[true, false], [true, true]],
        "the waiting steer must reach the model before the interrupt"
    );
    assert_eq!(steer["state"], "finished", "{steer}");
    assert_eq!(
        steer["delivered"],
        json!({"as":"turn", "ref":steer["run_id"]})
    );
    assert_eq!(
        next_status["delivered"],
        json!({"as":"turn", "ref":next_status["run_id"]})
    );
    assert_ne!(steer["run_id"], first["run_id"]);
    assert_ne!(steer["run_id"], next_status["run_id"]);
    assert_ne!(next_status["run_id"], first["run_id"]);
    record(
        "interrupt-with-steer",
        &json!({"send_reply":next, "stopped_run_status":stopped,
        "steer_send_status":steer, "interrupt_send_status":next_status}),
    );
    hosted.shutdown().await;
}
