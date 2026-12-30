//! Real Pi coverage of the runner's delivery, owner relay and reader surface.
use super::*;
use crate::runner::store::tool_call_records::CallState;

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

/// A turn whose reply made two parallel calls. The first runs at its provider, which never
/// answers it. The second was prepared by Pi, and its request is held on its way to the
/// module until [`Self::release_second`].
struct RunningBatch {
    rig: Rig,
    hosted: Hosted,
    runner: std::sync::Arc<crate::runner::Runner>,
    core: crate::runner::Binding,
    provider: std::sync::Arc<crate::runner::test_fakes::FakeProvider>,
    /// The run of the turn, as its send was answered.
    first: Value,
}

const BATCH_PROMPT: &str = "RUNNING_BATCH ABORT_TOOL_BATCH";

impl RunningBatch {
    async fn start() -> Self {
        let rig = delivery_rig().await;
        open_tests::name_senders(&rig.f);
        let provider = open_tests::provider(&rig.f);
        provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type":"text", "text":"TOOL_RAN_TO_ITS_END"}]}),
        );
        *provider.tool_gate.lock().unwrap() =
            Some(std::sync::Arc::new(tokio::sync::Semaphore::new(0)));

        // Pi prepares the whole parallel batch before any tool executes. Pause the
        // second execute at the extension's HTTP boundary, after preparation, so only
        // the first reaches the module before the turn is stopped.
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
      const end = Date.now() + 60_000;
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
        rig.adopt(&runner, true).await;
        let first = open_tests::went_out(
            &runner,
            &core,
            &json!({"send_id":"batch", "prompt":BATCH_PROMPT}),
        )
        .await;
        let batch = Self {
            rig,
            hosted,
            runner,
            core,
            provider,
            first,
        };
        until("first provider call", 20, &batch.rig.stderr, || {
            !batch.sent_calls().is_empty()
        })
        .await;
        assert_eq!(batch.sent_calls(), [json!("call_batch_first")]);
        batch
    }

    /// The ids of the calls that reached their provider, in order.
    fn sent_calls(&self) -> Vec<Value> {
        self.provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body["tool_call_id"].clone())
            .collect()
    }

    fn call_key(&self, call: &str) -> String {
        let journal = std::fs::read_to_string(&self.rig.session_file).unwrap();
        let mid = journal
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|row| {
                row["message"]["role"] == "assistant" && row["message"].to_string().contains(call)
            })
            .expect("Pi stores a reply before it runs its calls")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        format!("{}/{mid}/{call}", self.rig.session)
    }

    /// The running call is taken back while its provider still holds it and while the
    /// second call is still on its way.
    async fn first_is_taken_back(&self) {
        let key = self.call_key("call_batch_first");
        let record = || {
            self.runner
                .tool_call_record(&self.rig.reference(), &key)
                .unwrap()
                .unwrap()
        };
        until(
            "the running call to be taken back",
            10,
            &self.rig.stderr,
            || record().state != CallState::Dispatched,
        )
        .await;
        // Pi may have stored the call's result by now; the record then keeps no outcome.
        // `stopped_run` reads how the call ended either way.
        let record = record();
        if record.state != CallState::Tombstone {
            assert_eq!(record.outcome, Some(json!({"outcome":"cancelled"})));
        }
        assert!(!self.rig.probe.with_extension("second-answer").exists());
    }

    /// Let the second call's request go on to the module, which refuses it.
    async fn release_second(&self) {
        std::fs::write(self.rig.probe.with_extension("allow-second"), "").unwrap();
        let file = self.rig.probe.with_extension("second-answer");
        let answer = || std::fs::read_to_string(&file).unwrap_or_default();
        until(
            "the second call to be refused or sent",
            20,
            &self.rig.stderr,
            || answer().contains('}') || self.sent_calls().len() > 1,
        )
        .await;
        assert_eq!(self.sent_calls(), [json!("call_batch_first")]);
        assert!(answer().contains("call_not_run"), "{}", answer());
    }

    /// The stopped run's status and result, once it ended. It ends once, without a reason,
    /// and neither of its calls reached a provider after the stop.
    async fn stopped_run(&self) -> (Value, Value) {
        let run_id = &self.first["run_id"];
        let status = open_tests::run_end(&self.runner, &self.core, run_id).await;
        let result = call(
            &self.runner,
            &self.core,
            "run.result",
            json!({"run_id":run_id}),
        )
        .await;
        for reply in [&status, &result] {
            assert_eq!(reply["state"], "cancelled", "{reply}");
            assert!(reply.get("reason").is_none(), "{reply}");
        }
        let calls = call(
            &self.runner,
            &self.core,
            "run.tool_calls",
            json!({"run_id":run_id}),
        )
        .await;
        let outcomes: Vec<_> = calls["calls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| (call["tool_call_id"].clone(), call["outcome"].clone()))
            .collect();
        assert_eq!(
            outcomes,
            [
                (json!("call_batch_first"), json!("failed")),
                (json!("call_batch_second"), json!("failed")),
            ],
            "{calls}"
        );
        // Only the first was ever sent to a provider.
        assert_eq!(calls["calls"][0]["dispatched_to"], "aft", "{calls}");
        assert!(calls["calls"][1].get("dispatched_to").is_none(), "{calls}");
        assert_eq!(self.sent_calls(), [json!("call_batch_first")]);
        (status, result)
    }

    /// How many `kind` events of run `run_id` the session's subscribers are told.
    async fn run_events(&self, kind: &str, run_id: &Value) -> usize {
        let from = json!({"from":cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start});
        let mut events = self.runner.subscribe(&self.core, &from).await.unwrap();
        self.runner
            .poll_later(&mut events)
            .await
            .unwrap()
            .iter()
            .filter(|frame| frame["event"]["type"] == kind && &frame["event"]["run_id"] == run_id)
            .count()
    }

    /// The model requests that hold `text`, and those of them that don't hold `other`.
    fn requests_with(&self, text: &str, other: &str) -> (usize, usize) {
        let bodies: Vec<_> = open_tests::captures(self.rig.mock.1)
            .iter()
            .map(|capture| capture["body"]["messages"].to_string())
            .filter(|messages| messages.contains(text))
            .collect();
        let without = bodies.iter().filter(|body| !body.contains(other)).count();
        (bodies.len(), without)
    }
}

/// An interrupting message takes back the call that runs, without waiting for its tool.
/// The other call of the reply, which hadn't reached the module, is never sent. The message
/// starts one run of its own, and the stopped turn makes no further model request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_interrupt_takes_back_a_running_batch_and_starts_its_own_turn() {
    const NEXT: &str = "AFTER_INTERRUPT_TOOL";
    let batch = RunningBatch::start().await;
    let (runner, core) = (&batch.runner, &batch.core);
    let phone = open_tests::head_binding(&batch.rig.session, "stopper");
    let grant = call(runner, &phone, "session.head", json!({})).await;
    assert_eq!(grant["sender"]["interrupt"], true, "{grant}");
    let sending = tokio::spawn({
        let (runner, phone) = (runner.clone(), phone.clone());
        let successor = json!({"send_id":"interrupt", "prompt":NEXT, "delivery":"interrupt"});
        async move { open_tests::call_as(&runner, &phone, "session.send", successor).await }
    });
    batch.first_is_taken_back().await;

    // Pi's turn isn't over while the second call is on its way, so the message waits.
    let pending = call(
        runner,
        &phone,
        "session.send_status",
        json!({"send_id":"interrupt"}),
    )
    .await;
    assert_eq!(pending["state"], "pending", "{pending}");
    let retract = call(
        runner,
        core,
        "session.retract",
        json!({"submission_id":pending["submission_id"]}),
    )
    .await;
    assert_eq!(retract, "already_started");
    assert!(batch.rig.models_asked_for(NEXT).is_empty());

    batch.release_second().await;
    let send_reply = sending.await.unwrap().unwrap();
    let (stopped, result) = batch.stopped_run().await;
    let landed = super::turn_end::delivered_turn(&batch.rig, runner, &phone, "interrupt").await;
    assert_ne!(landed["run_id"], batch.first["run_id"]);
    let completed = open_tests::run_end(runner, core, &landed["run_id"]).await;
    assert_eq!(completed["state"], "completed", "{completed}");
    assert_eq!(
        batch
            .run_events("run_finished", &batch.first["run_id"])
            .await,
        1
    );
    assert_eq!(batch.run_events("run_started", &landed["run_id"]).await, 1);
    let journal = std::fs::read_to_string(&batch.rig.session_file).unwrap();
    assert_eq!(journal.matches(NEXT).count(), 1, "{journal}");
    assert_eq!(batch.requests_with(NEXT, NEXT).0, 1);
    // The stopped turn's only request is the one whose reply made the calls.
    assert_eq!(batch.requests_with(BATCH_PROMPT, NEXT).1, 1);
    record(
        "interrupt",
        &json!({"sender_head":grant, "pending_send_status":pending, "retract_while_waiting":retract,
        "send_reply":send_reply, "stopped_run_status":stopped, "stopped_run_result":result,
        "successor_send_status":landed, "successor_run_status":completed}),
    );
    batch.hosted.shutdown().await;
}

/// A stop takes the running call back and never sends the other call of the reply, as an
/// interrupting message does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_stop_takes_back_a_running_batch() {
    let batch = RunningBatch::start().await;
    let stopping = tokio::spawn({
        let (runner, core) = (batch.runner.clone(), batch.core.clone());
        let run = json!({"run_id":batch.first["run_id"]});
        async move { open_tests::call_as(&runner, &core, "run.cancel", run).await }
    });
    batch.first_is_taken_back().await;
    batch.release_second().await;
    assert_eq!(stopping.await.unwrap().unwrap(), "ack");
    batch.stopped_run().await;
    assert_eq!(
        batch
            .run_events("run_finished", &batch.first["run_id"])
            .await,
        1
    );
    batch.hosted.shutdown().await;
}

/// A message that joins a running turn has the same place live and in the stored chat: after the
/// result of the tool that ran when it came, and before the turn's last answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs --features test-support, the pinned Pi in PI_BIN, Node and python3"]
async fn real_pi_shows_a_joining_message_in_one_place_live_and_stored() {
    const JOINING: &str = "JOINED_WHILE_THE_TOOL_RAN";
    let rig = delivery_rig().await;
    open_tests::name_senders(&rig.f);
    let provider = open_tests::provider(&rig.f);
    provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "TOOL_RAN"}]}),
    );
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    *provider.tool_gate.lock().unwrap() = Some(gate.clone());
    let hosted = rig.start().await;
    let runner = open_tests::runner(&rig.f);
    let core = rig.core();
    rig.adopt(&runner, true).await;
    let head = call(&runner, &core, "session.read", json!({})).await["head"].clone();
    let options = json!({"from": head, "live_ids": true});
    let mut live = runner.subscribe(&core, &options).await.unwrap();
    let turn = open_tests::went_out(
        &runner,
        &core,
        &json!({"send_id": "turn", "prompt": "TOOL_TURN with a message on the way"}),
    )
    .await;
    until("the tool call to start", 60, &rig.stderr, || {
        let requests = provider.requests.lock().unwrap();
        requests
            .iter()
            .any(|(module, body)| module == "aft" && body["name"] == "bash")
    })
    .await;
    let mut frames = runner.poll_later(&mut live).await.unwrap();
    let before_the_message = frames.len();
    let sent = call(
        &runner,
        &core,
        "session.send",
        json!({"send_id": "joining", "prompt": JOINING, "delivery": "steer"}),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while pi_state(&rig, &runner).await["pendingMessageCount"] != 1 {
        assert!(Instant::now() < deadline, "Pi never took the message");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    gate.add_permits(1);
    let status = open_tests::run_end(&runner, &core, &turn["run_id"]).await;
    assert_eq!(status["state"], "completed", "{status}");
    tokio::time::timeout(Duration::from_secs(20), async {
        while !frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
        {
            frames.extend(runner.next_events(&mut live).await.unwrap());
        }
    })
    .await
    .expect("the turn's end reaches the reader");

    let page = json!({"from_ordinal": 1, "limit": 20});
    let read = call(&runner, &core, "session.read", page.clone()).await;
    let mut display = page;
    display["form"] = json!("display");
    let history = call(&runner, &core, "session.history", display).await;
    let stored: Vec<Value> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["mid"].clone())
        .collect();
    let finished: Vec<Value> = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "message_finished")
        .map(|frame| frame["event"]["mid"].clone())
        .collect();
    assert_eq!(
        finished,
        stored[stored.len() - finished.len()..],
        "live and stored order differ: {frames:#?}"
    );
    let at = |text: &str| {
        let messages = read["messages"].as_array().unwrap().iter();
        let found = messages
            .enumerate()
            .find(|(_, message)| message["message"].to_string().contains(text));
        found.unwrap_or_else(|| panic!("no {text}: {read}")).0
    };
    assert_eq!(at(JOINING), at("TOOL_RAN") + 1, "{read}");
    assert_eq!(at(JOINING) + 2, stored.len(), "{read}");
    let receipt = json!({"send_id": "joining"});
    let receipt = call(&runner, &core, "session.send_status", receipt).await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    record(
        "joining-message",
        &json!({"subscribe": options, "frames_before_the_message": before_the_message,
            "send_reply": sent, "frames": frames, "send_status": receipt,
            "read": read, "history_display": history}),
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
