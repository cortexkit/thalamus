//! Messages sent while the agent works, against the real agent: they reach the model after
//! the running tool call, in the same run.
use super::super::steers::Gate;
use super::plain_feed::{self, body, request, Route};
use super::*;
use crate::antigravity::steps;
use crate::runner::move_hosts::AntigravityStep;
use crate::runner::Binding;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use subc_protocol::{FrameType, Principal};
use tokio::sync::Semaphore;

pub(super) const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";
pub(super) const FIRST: &str = "Please also count the words.";
pub(super) const SECOND: &str = "And say when you are done.";
const READER: &str = "occipital";
const README: &str =
    include_str!("../../../../test-vectors/thalamus-antigravity-steer-v1/README.md");

/// Hold the plan's `echo` calls until permits are added.
pub(super) fn hold_tools(rig: &Rig) -> Arc<Semaphore> {
    let gate = Arc::new(Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(gate.clone());
    gate
}

/// Wait until the agent has called `echo` `calls` times.
pub(super) async fn called(rig: &Rig, calls: usize) {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let seen = rig
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, request)| request["name"] == "echo")
                .count();
            if seen >= calls {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the agent never called echo");
}

pub(super) async fn steer(module: &Module, binding: &Binding, id: &str, text: &str) -> Value {
    steer_as(module, binding, id, text, json!("steer")).await
}

/// Send a steer and wait until the host has it. The send can be answered before that, and a tool
/// released right after the answer could finish first.
async fn steer_as(
    module: &Module,
    binding: &Binding,
    id: &str,
    text: &str,
    delivery: Value,
) -> Value {
    let sent = module
        .call(
            binding,
            "session.send",
            json!({"send_id": id, "prompt": text, "delivery": delivery}),
        )
        .await;
    let session = session_of(module, binding);
    tokio::time::timeout(Duration::from_secs(10), async {
        while !session
            .turn
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|turn| turn.steers.keeps(text))
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the host never got the steer");
    sent
}

pub(super) async fn receipt(module: &Module, binding: &Binding, id: &str) -> Value {
    module
        .call(binding, "session.send_status", json!({"send_id": id}))
        .await
}

async fn withdraw(module: &Module, binding: &Binding, id: &str) -> Value {
    module
        .call(
            binding,
            "session.retract",
            json!({"submission_id": json!(["prefrontal-core", id]).to_string()}),
        )
        .await
}

/// Wait until the send `id` was delivered and is finished; answers its receipt. A steer its run
/// ended without reads `finished` too, until it starts a run of its own.
pub(super) async fn finished(module: &Module, binding: &Binding, id: &str) -> Value {
    let mut last = Value::Null;
    let waited = tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            last = receipt(module, binding, id).await;
            if last["state"] == "finished" && last.get("delivered").is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{id} never finished: {last}");
    last
}

/// Each item of a request's contents by what it is: a person's words, the agent's notice
/// after a resume, a reply with or without calls, or tool results with their outputs.
pub(super) fn items(request: &Value) -> Vec<String> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            let parts = item["parts"].as_array().unwrap();
            let text = unnumbered(parts[0]["text"].as_str().unwrap_or_default());
            if let Some(words) = text.strip_prefix("<USER_REQUEST>\n") {
                return format!("user: {}", words.split("\n</USER_REQUEST>").next().unwrap());
            }
            let outputs: Vec<_> = parts
                .iter()
                .filter_map(|part| part["functionResponse"]["response"]["output"].as_str())
                .map(unnumbered)
                .collect();
            match item["role"].as_str().unwrap() {
                "user" if !outputs.is_empty() => format!("results: {}", outputs.join(", ")),
                "user" if text.contains("<SYSTEM_MESSAGE>") => "notice".into(),
                "model" if parts.iter().any(|part| part.get("functionCall").is_some()) => {
                    "call".into()
                }
                "model" => format!("reply: {text}"),
                _ => format!("other: {text}"),
            }
        })
        .collect()
}

/// A text without the number a compaction view puts in front of it.
fn unnumbered(text: &str) -> &str {
    text.strip_prefix('§')
        .and_then(|rest| rest.split_once("§ "))
        .map_or(text, |(_, words)| words)
}

pub(super) fn session_of(module: &Module, binding: &Binding) -> Arc<Session> {
    module
        .host
        .open_session(&binding.session_ref().unwrap())
        .unwrap()
}

/// The billing rows of the model steps of `run`.
fn billed(module: &Module, run: &Value) -> i64 {
    module
        .runner
        .payer()
        .unwrap()
        .store()
        .with_read(|db| {
            db.query_row(
                "SELECT count(*) FROM payer_record WHERE harness=?1 AND run_id=?2 AND request_kind='main'",
                [HARNESS, run.as_str().unwrap()],
                |row| row.get(0),
            )
        })
        .unwrap()
}

/// One message during a tool call: the call finishes, the next model request carries its
/// whole result and then the message, and the request the agent would have sent without it
/// never leaves the gateway. Readers see one run. Records the published sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_steer_joins_the_run_after_its_tool_call() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let mut reader = owner.clone();
    reader.principal = Some(Principal::Reserved {
        module_id: READER.into(),
    });
    let mut route = Route::bind(module.runner.clone(), &reader).await;
    let describe_request = request("role.describe", json!({}));
    let describe = route
        .answer(2, &describe_request, FrameType::Response)
        .await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe["result"]).unwrap();
    assert!(checked.declares("steer") && !checked.declares("call_yield"));
    assert_eq!(
        describe["result"]["delivery_order_modes"],
        json!(["steer", "idle_start"])
    );
    let subscribe_request = request("session.subscribe", json!({}));
    route.request(3, &subscribe_request).await;
    plain_feed::listening(&module, &reader.session_ref().unwrap()).await;

    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let run = module
        .start_run_planned(&owner, "start", PROMPT, planned)
        .await;
    called(&rig, 1).await;
    let sent = steer(&module, &owner, "steer", FIRST).await;
    assert_eq!(sent["run_id"], run, "{sent}");
    assert_eq!(sent["state"], "active", "{sent}");
    assert!(sent.get("delivered").is_none(), "{sent}");
    // Nothing happens before the tool answers.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(planners_from(&rig, 0).len(), 1);
    assert!(receipt(&module, &owner, "steer")
        .await
        .get("delivered")
        .is_none());
    tools.add_permits(1);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    // The model was asked twice: without holding the request after the tool call it would
    // have been asked three times.
    let planners = planners_from(&rig, 0);
    let seen: Vec<_> = planners.iter().map(items).collect();
    assert_eq!(
        seen,
        [
            vec![format!("user: {PROMPT}")],
            vec![
                format!("user: {PROMPT}"),
                "call".into(),
                "results: ECHO_RECOVERED".into(),
                format!("user: {FIRST}"),
            ],
        ]
    );
    assert_eq!(
        planners[0]["contents"][0], planners[1]["contents"][0],
        "the request's start moved"
    );
    assert_eq!(billed(&module, &run), 2);
    {
        // The running call was left alone.
        let requests = rig.provider.requests.lock().unwrap();
        let names: Vec<_> = requests
            .iter()
            .filter_map(|(_, request)| request["name"].as_str())
            .filter(|name| {
                *name == "echo" || (name.starts_with("tool.") && *name != "tool.catalog")
            })
            .collect();
        assert_eq!(names, ["echo"]);
    }
    let session = session_of(&module, &owner);
    let turn = session.turn.lock().unwrap().clone().unwrap();
    let usage = turn.usage().expect("the turn reported no usage");
    // The stand-in reports 23 prompt tokens, 3 of them cached, and 5 answered per step.
    assert_eq!(
        (usage.input, usage.output, usage.cache_read),
        (40, 10, Some(6))
    );
    let steps = session.journal.page(-1).unwrap();
    let steered = steps
        .iter()
        .find(|(_, row)| row["parts"][0]["text"] == FIRST)
        .map(|(idx, _)| history::mid(*idx))
        .expect("the message has no stored step");
    drop((turn, session));
    let landed = finished(&module, &owner, "steer").await;
    assert_eq!(landed["run_id"], run, "{landed}");
    assert_eq!(landed["delivered"], json!({"as":"step","ref":steered}));

    let mut frames = Vec::new();
    while let Ok(frame) = tokio::time::timeout(Duration::from_millis(500), route.receive()).await {
        frames.push(body(frame, 3, FrameType::StreamData));
    }
    let of = |kind: &str| {
        frames
            .iter()
            .filter(|frame| frame["event"]["type"] == kind)
            .count()
    };
    assert_eq!(of("display_gap"), 0, "{frames:#?}");
    for kind in [
        "run_started",
        "tool_started",
        "tool_finished",
        "run_finished",
    ] {
        assert_eq!(of(kind), 1, "{kind}: {frames:#?}");
    }
    let history_request = request("session.history", json!({"form":"display"}));
    let shown = route.answer(4, &history_request, FrameType::Response).await;
    let rows = shown["result"]["messages"].as_array().unwrap();
    let message = rows.iter().find(|row| row["mid"] == steered).unwrap();
    assert_eq!(message["row"]["role"], "user", "{message}");
    assert_eq!(message["row"]["text"], FIRST, "{message}");
    route.close().await;
    module.stop().await;

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_STEER") {
        plain_feed::write_samples(
            Path::new(&dir),
            README,
            &[
                ("role-describe", &describe_request, describe),
                (
                    "session-send-steer",
                    &request(
                        "session.send",
                        json!({"send_id":"steer","prompt":FIRST,"delivery":"steer"}),
                    ),
                    json!({ "result": sent }),
                ),
                (
                    "session-subscribe",
                    &subscribe_request,
                    Value::Array(frames),
                ),
                (
                    "session-send-status",
                    &request("session.send_status", json!({"send_id":"steer"})),
                    json!({ "result": landed }),
                ),
                ("session-history-display", &history_request, shown),
            ],
        );
    }
}

/// Two messages, one of them sent with a delivery list, and a third withdrawn while the tool
/// still runs: each of the two is a message of its own, in
/// order, and nothing goes to the model between them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_two_steers_go_in_order_before_one_model_request() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    steer(&module, &binding, "first", FIRST).await;
    let sent = std::time::Instant::now();
    let listed = steer_as(
        &module,
        &binding,
        "second",
        SECOND,
        json!(["steer", "idle_start"]),
    )
    .await;
    assert_eq!(listed["state"], "pending", "{listed}");
    // The send doesn't wait for a step that comes only after the tool call.
    assert!(sent.elapsed() < Duration::from_millis(1500));
    steer(&module, &binding, "third", "Never mind.").await;
    assert_eq!(withdraw(&module, &binding, "third").await, "retracted");
    tools.add_permits(1);
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 2, "{planners:?}");
    assert_eq!(
        items(&planners[1])[2..],
        [
            "results: ECHO_RECOVERED".to_owned(),
            format!("user: {FIRST}"),
            format!("user: {SECOND}"),
        ]
    );
    assert_eq!(billed(&module, &run), 2);
    for id in ["first", "second"] {
        let landed = finished(&module, &binding, id).await;
        assert_eq!(landed["run_id"], run, "{landed}");
        assert_eq!(landed["delivered"]["as"], "step", "{landed}");
    }
    module.stop().await;
}

/// A steer whose own turn calls a tool, and one more during that call: the run goes on
/// through all of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_steer_can_be_steered_again() {
    const AGAIN: &str = "ANTIGRAVITY_READER_SAMPLE again";
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    steer(&module, &binding, "first", AGAIN).await;
    // A permit isn't used up, so the second call gets a gate of its own.
    let again = hold_tools(&rig);
    tools.add_permits(1);
    called(&rig, 2).await;
    steer(&module, &binding, "second", SECOND).await;
    again.add_permits(1);
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 3, "{planners:?}");
    assert_eq!(
        items(&planners[2]),
        [
            &format!("user: {PROMPT}"),
            "call",
            "results: ECHO_RECOVERED",
            &format!("user: {AGAIN}"),
            "call",
            "results: ECHO_RECOVERED",
            &format!("user: {SECOND}"),
        ]
    );
    assert_eq!(billed(&module, &run), 3);
    module.stop().await;
}

/// Messages that come while the model writes its last answer find no point to go in: the
/// run ends with that answer, the first message starts a run of its own and the other one
/// joins it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_steers_during_the_last_answer_start_the_next_run() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let run = module
        .start_run(&binding, "start", "ANTIGRAVITY_HOLD")
        .await;
    rig.held().await;
    wait_active(&module, &binding, &run).await;
    let sent = steer(&module, &binding, "first", PROMPT).await;
    assert_eq!(sent["run_id"], run, "{sent}");
    steer(&module, &binding, "second", SECOND).await;
    std::fs::write(rig.out.join("release"), "go").unwrap();
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let first = finished(&module, &binding, "first").await;
    let next = first["run_id"].clone();
    assert_ne!(next, run, "{first}");
    assert_eq!(first["delivered"], json!({"as":"turn","ref":next}));
    let second = finished(&module, &binding, "second").await;
    assert_eq!(second["run_id"], next, "{second}");
    assert_eq!(second["delivered"]["as"], "step", "{second}");
    let status = settle(&module.runner, &binding, &next, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 3, "{planners:?}");
    assert_eq!(
        items(&planners[2])[2..],
        [
            format!("user: {PROMPT}"),
            "call".into(),
            "results: ECHO_RECOVERED".into(),
            format!("user: {SECOND}"),
        ]
    );
    module.stop().await;
}

pub(super) async fn wait_active(module: &Module, binding: &Binding, run: &Value) {
    let reference = binding.session_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !module
            .runner
            .admitted_run(&reference)
            .unwrap()
            .is_some_and(|found| found.state == "active" && *run == json!(found.run_id))
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the run never became active");
}

/// A stop between the agent's cancelled turn and the steer's prompt ends the run there. The
/// steer was never given to the agent, so it goes to a run of its own, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_stop_between_cancel_and_prompt_ends_the_run() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let gate = Arc::new(Gate::default());
    *module.host.steer_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding();
    let run = module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    steer(&module, &binding, "steer", FIRST).await;
    tools.add_permits(1);
    reached(&gate).await;
    assert_eq!(
        module
            .call(&binding, "run.cancel", json!({"run_id":run}))
            .await,
        "ack"
    );
    gate.go.notify_one();
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let own = finished(&module, &binding, "steer").await;
    assert_ne!(own["run_id"], run, "{own}");
    let status = settle(&module.runner, &binding, &own["run_id"], 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 2, "{planners:?}");
    assert_eq!(
        items(&planners[1])[2..],
        [
            "results: ECHO_RECOVERED".to_owned(),
            format!("user: {FIRST}"),
            "notice".into(),
        ]
    );
    module.stop().await;
}

/// A steer left by a stopped run whose agent can't be started again is tried twice, like
/// any prompt, and then reads `not_delivered` instead of being offered for ever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_left_steer_no_agent_takes_reads_not_delivered() {
    let mut rig = Rig::new();
    let agent = rig.root.join("agent");
    std::os::unix::fs::symlink(&rig.config.executable, &agent).unwrap();
    rig.config.executable = agent.clone();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let gate = Arc::new(Gate::default());
    *module.host.steer_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding();
    let run = module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    steer(&module, &binding, "steer", FIRST).await;
    tools.add_permits(1);
    reached(&gate).await;
    std::fs::remove_file(agent).unwrap();
    module
        .call(&binding, "run.cancel", json!({"run_id":run}))
        .await;
    gate.go.notify_one();
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "cancelled", "{status}");
    let mut last = Value::Null;
    tokio::time::timeout(Duration::from_secs(45), async {
        while last["state"] != "not_delivered" {
            tokio::time::sleep(Duration::from_millis(50)).await;
            last = receipt(&module, &binding, "steer").await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the steer was offered on and on: {last}"));
    let status = settle(&module.runner, &binding, &last["run_id"], 45).await;
    assert_eq!(status["state"], "error", "{status}");
    module.stop().await;
}

pub(super) async fn reached(gate: &Gate) {
    tokio::time::timeout(Duration::from_secs(30), gate.reached.notified())
        .await
        .expect("the agent's turn was never ended for a message");
}

/// The module stops between the agent's cancelled turn and a steer's prompt, twice over:
/// the first steer is already among the agent's stored steps though its receipt doesn't
/// say so, the second was never written. After the restart the run goes on: the first steer
/// isn't sent again, and the second goes in at the next point. There is none here, because
/// the model answers the first one without a tool call, so it starts a run of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_restart_between_cancel_and_prompt_sends_no_steer_twice() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let gate = Arc::new(Gate::default());
    gate.hides_steps.store(true, Ordering::SeqCst);
    *module.host.steer_gate.lock().unwrap() = Some(gate.clone());
    let binding = rig.binding();
    let run = module.start_run(&binding, "start", PROMPT).await;
    called(&rig, 1).await;
    steer(&module, &binding, "first", FIRST).await;
    steer(&module, &binding, "second", SECOND).await;
    tools.add_permits(1);
    reached(&gate).await;
    gate.go.notify_one();
    reached(&gate).await;
    let session = session_of(&module, &binding);
    assert!(
        session
            .journal
            .page(-1)
            .unwrap()
            .iter()
            .any(|(_, row)| row["parts"][0]["text"] == FIRST),
        "the agent never stored the first steer"
    );
    drop(session);
    for id in ["first", "second"] {
        let open = receipt(&module, &binding, id).await;
        assert!(open.get("delivered").is_none(), "{open}");
    }
    // The agent has it, whatever its receipt says.
    assert_eq!(
        withdraw(&module, &binding, "first").await,
        "already_started"
    );
    assert_eq!(planners_from(&rig, 0).len(), 1);
    module.runner.shutdown().await.unwrap();
    module.stop().await;

    let module = rig.start().await;
    module.runner.background_recovery().await;
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let second = finished(&module, &binding, "second").await;
    assert_ne!(second["run_id"], run, "{second}");
    assert_eq!(second["delivered"]["as"], "turn", "{second}");
    let first = finished(&module, &binding, "first").await;
    assert_eq!(first["run_id"], run, "{first}");
    assert_eq!(first["delivered"]["as"], "step", "{first}");
    let status = settle(&module.runner, &binding, &second["run_id"], 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 3, "{planners:?}");
    let resumed = [
        &format!("user: {PROMPT}"),
        "call",
        "results: ECHO_RECOVERED",
        &format!("user: {FIRST}"),
    ];
    assert_eq!(items(&planners[1]), resumed);
    let next = items(&planners[2]);
    assert_eq!(next[..4], resumed);
    assert_eq!(
        next[4..],
        [
            "reply: Stand-in final response.".to_owned(),
            format!("user: {SECOND}"),
        ]
    );
    module.stop().await;
}

/// How many stored steps make the agent empty its oldest ones, and their size.
const FILLED: i64 = 3300;
const FILLED_BYTES: usize = 8192;

/// A steer in a long chat that runs under a Magic Context view and whose oldest steps the
/// agent has emptied: the request still starts with the one before it, byte for byte.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_steer_under_a_view_with_emptied_steps() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let start = async || {
        let module = rig.start().await;
        crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
        module
    };
    let binding = rig.binding();
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let module = start().await;
    let seed = module
        .start_run_planned(&binding, "seed", "List two labels.", managed.clone())
        .await;
    let ended = settle(&module.runner, &binding, &seed, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let session = session_of(&module, &binding);
    let file = history::path(&process::home(&session.folder), session.native);
    let decoder = module.host.decoder().await.unwrap().1.clone();
    drop(session);
    module.stop().await;
    let last = fill(&file, &decoder);

    // The first turn after the restart makes the agent write its checkpoint and empty its
    // oldest steps. The view has cut them, all but the newest few.
    let module = start().await;
    module.runner.background_recovery().await;
    module
        .runner
        .catch_up(&binding.session_ref().unwrap())
        .await;
    let view = View::seal(
        1,
        vec![Edit::new(
            1,
            EditOp::Cut {
                through: history::mid(last - 4),
            },
        )],
    );
    let answer = module
        .call(
            &provider(&binding),
            "session.apply_view",
            json!({ "view": view }),
        )
        .await;
    assert_eq!(answer["answer"], "accepted", "{answer}");
    let run = module
        .start_run_planned(
            &binding,
            "labels",
            "Please list the labels.",
            managed.clone(),
        )
        .await;
    let ended = settle(&module.runner, &binding, &run, 90).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let emptied: i64 =
        rusqlite::Connection::open_with_flags(&file, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row("SELECT sum(status=5) FROM steps", [], |row| row.get(0))
            .unwrap();
    assert!(emptied > 50, "the agent emptied only {emptied} steps");

    let tools = hold_tools(&rig);
    let from = rig.requests().len();
    let run = module
        .start_run_planned(&binding, "tools", PROMPT, managed.clone())
        .await;
    called(&rig, 1).await;
    steer(&module, &binding, "first", FIRST).await;
    steer(&module, &binding, "second", SECOND).await;
    tools.add_permits(1);
    let status = settle(&module.runner, &binding, &run, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, from);
    assert_eq!(planners.len(), 2, "{planners:?}");
    let (before, after) = (
        planners[0]["contents"].as_array().unwrap(),
        planners[1]["contents"].as_array().unwrap(),
    );
    assert_eq!(after[..before.len()], before[..], "the cached start moved");
    assert_eq!(
        items(&planners[1])[before.len()..],
        [
            "call".to_owned(),
            "results: ECHO_RECOVERED".into(),
            format!("user: {FIRST}"),
            format!("user: {SECOND}"),
        ]
    );
    module.stop().await;
}

/// Add a long history to the agent's step store; answers its newest step.
pub(super) fn fill(file: &Path, decoder: &descriptor::Decoder) -> i64 {
    let mut agent = rusqlite::Connection::open(file).unwrap();
    let tx = agent.transaction().unwrap();
    let first: i64 = tx
        .query_row("SELECT max(idx)+1 FROM steps", [], |row| row.get(0))
        .unwrap();
    for n in 0..FILLED {
        let mut text = format!("{n:08} {}", "sample words ".repeat(FILLED_BYTES / 13));
        text.truncate(FILLED_BYTES);
        let at_ms = 1_700_000_000_000 + n as u64 * 1000;
        let step = if n % 2 == 0 {
            AntigravityStep::Prompt {
                text,
                media: Vec::new(),
                at_ms,
            }
        } else {
            AntigravityStep::Model {
                text,
                calls: Vec::new(),
                at_ms,
            }
        };
        let row = steps::encode(decoder, &step).unwrap();
        tx.execute(
            "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, step_payload)
             VALUES (?1, ?2, ?3, 0, ?4, ?5)",
            rusqlite::params![
                first + n,
                row.kind as i64,
                row.status as i64,
                row.metadata,
                row.payload
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();
    first + FILLED - 1
}
