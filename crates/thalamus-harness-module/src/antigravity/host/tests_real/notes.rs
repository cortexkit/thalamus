//! Notes that go to the model with a tool's result, and calls handed back early, against the
//! real agent.
use super::plain_feed::{self, body, request, Route};
use super::restart::{How, Life};
use super::steers::{
    as_module, called, finished, hold_tools, items, receipt, row_of, session_of, with_reminder,
    FIRST, PROMPT, READER, REMINDER,
};
use super::*;
use crate::runner::request_rides::RequestCarrier;
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests_call_yield::{
    asked_to_hand_back, bash_call_key, finish, waiting_bash, with_urgent_owner, yielding,
};
use crate::runner::tests_held_calls::{self, Ends};
use crate::runner::tests_ride_receipt::named_message;
use crate::runner::Binding;
use subc_protocol::FrameType;

const README: &str = include_str!("../../../../test-vectors/antigravity-notices-v1/README.md");
/// Every kind of byte an agent might change on the way to its store.
const ODD_NOTE: &str =
    "  A note\twith §7§ ünïcode 👍,\r\n\r\nCRLF, \u{1b}[0m and spaces at its end  \n\n";

/// The outputs of the plan's tools in `request`, oldest first.
fn outputs(request: &Value) -> Vec<String> {
    request["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|item| item["parts"].as_array().unwrap())
        .filter_map(|part| part["functionResponse"]["response"]["output"].as_str())
        .map(str::to_owned)
        .collect()
}

/// How often `text` is in the contents of `request`.
fn times(request: &Value, text: &str) -> usize {
    fn count(value: &Value, text: &str) -> usize {
        match value {
            Value::String(held) => held.matches(text).count(),
            Value::Array(items) => items.iter().map(|item| count(item, text)).sum(),
            Value::Object(fields) => fields.values().map(|item| count(item, text)).sum(),
            _ => 0,
        }
    }
    count(&request["contents"], text)
}

/// [`plan`] with `aft` as a sender.
fn noting_plan() -> Value {
    let mut plan = plan();
    plan["senders"] =
        json!([{"module": READER, "idle_start": true}, {"module": "aft", "idle_start": true}]);
    plan
}

/// Wait until the send `id` says how it was delivered.
async fn delivered(module: &Module, binding: &Binding, id: &str) -> Value {
    let mut last = Value::Null;
    let waited = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            last = receipt(module, binding, id).await;
            if last["delivered"].is_object() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "{id} was never delivered: {last}");
    last
}

async fn read_with_facts(module: &Module, binding: &Binding) -> Value {
    module
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
        )
        .await
}

/// The reads name the note beside the result that carried it, and show the tool's own words.
fn check_note(read: &Value, shown: &Value, notice: &Value) {
    let mid = "step-2";
    let row = row_of(read, "messages", mid);
    assert_eq!(row["notices"], json!([notice]), "{row}");
    assert_eq!(
        row["message"]["parts"][0]["functionResponse"]["response"],
        json!({"output": "ECHO_RECOVERED"}),
        "{row}"
    );
    let shown = row_of(shown, "messages", mid);
    assert_eq!(shown["row"]["notices"], json!([notice]), "{shown}");
    assert_eq!(
        shown["row"]["parts"][0]["content"], "ECHO_RECOVERED",
        "{shown}"
    );
}

/// The agent stores a call's result as a step of its own after the reply that made the call,
/// and the receipt of a send that went out with the result names that step.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_rides_receipt_names_the_message_that_holds_the_result() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let service = as_module(&owner, "aft");
    let run = module
        .start_run_planned(&owner, "start", PROMPT, noting_plan())
        .await;
    called(&rig, 1).await;
    let send = json!({"send_id": "ride-1", "prompt": "A note.", "delivery": ["tool_result"]});
    let sent = module.call(&service, "session.send", send).await;
    assert_eq!(sent["state"], "pending", "{sent}");
    tools.add_permits(1);
    let ended = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let status = delivered(&module, &service, "ride-1").await;
    let page = read_with_facts(&module, &owner).await;
    let message = named_message(&status, &page, "ride-1", "ECHO_RECOVERED");
    assert_eq!(message["kind"], "tool", "{message}");
    module.stop().await;
}

/// A reminder of the compaction provider's waits for the running tool call, goes to the model
/// with its result, and is there once in every later request, also after a restart. Every
/// reader is told of it beside the result. Records the published sample.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_note_rides_a_plan_tools_result() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let mc = Arc::new(Mc::default());
    let module = rig.start().await;
    attach_to_runner(&module.runner, &rig.store, &mc);
    let owner = rig.binding();
    let reader = as_module(&owner, READER);
    let service = as_module(&owner, "magic-context");
    let mut route = Route::bind(module.runner.clone(), &reader).await;
    let describe_request = request("role.describe", json!({}));
    let describe = route
        .answer(2, &describe_request, FrameType::Response)
        .await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe["result"]).unwrap();
    for group in ["notices", "call_yield", "notice_yield"] {
        assert!(checked.declares(group), "{group}");
    }
    assert_eq!(
        describe["result"]["delivery_order_modes"],
        json!(["tool_result", "steer", "idle_start"])
    );
    let subscribe_request = request("session.subscribe", json!({}));
    route.request(3, &subscribe_request).await;
    plain_feed::listening(&module, &reader.session_ref().unwrap()).await;

    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let mut send = with_reminder(&mut planned);
    send["delivery"] = json!(["tool_result", "steer", "idle_start"]);
    planned["senders"][1]["idle_start"] = json!(true);
    let run = module
        .start_run_planned(&owner, "start", PROMPT, planned)
        .await;
    called(&rig, 1).await;
    let sent = module.call(&service, "session.send", send.clone()).await;
    assert_eq!(sent["state"], "pending", "{sent}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waiting = receipt(&module, &service, "reminder").await;
    assert_eq!(waiting["state"], "pending", "{waiting}");
    assert!(waiting.get("delivered").is_none(), "{waiting}");
    assert_eq!(planners_from(&rig, 0).len(), 1);
    tools.add_permits(1);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let planners = planners_from(&rig, 0);
    assert_eq!(planners.len(), 2);
    assert_eq!(
        items(&planners[1]),
        [
            format!("user: {PROMPT}"),
            "call".into(),
            format!("results: ECHO_RECOVERED\n\n{REMINDER}"),
        ]
    );
    let stored = session_of(&module, &owner)
        .journal
        .point(2)
        .unwrap()
        .unwrap();
    assert_eq!(
        crate::neutral::antigravity::result_text(&stored),
        Some(format!("ECHO_RECOVERED\n\n{REMINDER}").as_str())
    );
    let landed = delivered(&module, &service, "reminder").await;
    assert_eq!(landed["delivered"]["as"], "step", "{landed}");
    assert_eq!(landed["run_id"], run, "{landed}");
    let call_key = landed["delivered"]["call_key"].clone();
    let notice = json!({"part": 0, "call_key": call_key, "send_id": "reminder",
        "sender": "magic-context", "text": REMINDER, "delivered_as": "tool_result"});

    let mut frames = Vec::new();
    while let Ok(frame) = tokio::time::timeout(Duration::from_millis(500), route.receive()).await {
        frames.push(body(frame, 3, FrameType::StreamData));
    }
    let of = |kind: &str| -> Vec<&Value> {
        frames
            .iter()
            .map(|frame| &frame["event"])
            .filter(|event| event["type"] == kind)
            .collect()
    };
    let told = of("notice_delivered");
    assert_eq!(told.len(), 1, "{frames:#?}");
    assert_eq!(
        (&told[0]["mid"], &told[0]["part"], &told[0]["call_key"]),
        (&json!("step-2"), &json!(0), &call_key),
        "{told:?}"
    );
    assert_eq!(told[0]["text"], REMINDER);
    let finishes = of("tool_finished");
    assert_eq!(finishes[0]["call_key"], call_key, "{finishes:?}");
    assert_eq!(
        finishes[0]["output_bytes"],
        "ECHO_RECOVERED".len(),
        "{finishes:?}"
    );

    let read_request = request(
        "session.read",
        json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true}),
    );
    let read = route.answer(5, &read_request, FrameType::Response).await;
    let history_request = request("session.history", json!({"form": "display"}));
    let shown = route.answer(4, &history_request, FrameType::Response).await;
    check_note(&read["result"], &shown["result"], &notice);
    for method in ["session.read", "session.history"] {
        // No plain read shows the note as the tool's words.
        let plain = module.call(&owner, method, json!({"limit": 100})).await;
        assert!(!plain["messages"].to_string().contains(REMINDER), "{plain}");
    }
    let entries_request = request(
        "session.entries",
        json!({"select": {"by": "after"}, "detail": "full"}),
    );
    let read_entries = |module: &Module| {
        let (runner, binding) = (module.runner.clone(), provider(&owner));
        let body = entries_request.to_string();
        async move {
            let answer = Box::pin(runner.dispatch(&binding, body.as_bytes())).await;
            serde_json::from_str::<Value>(&answer.unwrap()).unwrap()
        }
    };
    let entries = read_entries(&module).await;
    let call = row_of(&entries, "entries", "step-1");
    let part = call["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|part| part["kind"] == "tool")
        .unwrap_or_else(|| panic!("{call}"));
    assert_eq!(part["output"], "ECHO_RECOVERED", "{part}");
    assert_eq!(part["delivered"][0]["sender"], "magic-context", "{part}");
    assert_eq!(part["delivered"][0]["text"], REMINDER, "{part}");
    route.close().await;
    module.stop().await;

    // The agent and the module start again: the note repeats by itself, at the same place.
    let module = rig.start().await;
    attach_to_runner(&module.runner, &rig.store, &mc);
    module.runner.background_recovery().await;
    let next = module
        .start_run_with(
            &owner,
            json!({"send_id": "next", "prompt": "And one more thing.",
                "model": {"provider": "google", "model": AGENT_MODEL}}),
        )
        .await;
    let status = settle(&module.runner, &owner, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let later = planners_from(&rig, 0).pop().unwrap();
    assert_eq!(times(&later, REMINDER), 1, "{later}");
    assert_eq!(
        outputs(&later),
        outputs(&planners[1]),
        "a sent byte changed"
    );
    let again = read_with_facts(&module, &reader).await;
    assert_eq!(
        again["history_version"], read["result"]["history_version"],
        "{again}"
    );
    assert_eq!(
        row_of(&again, "messages", "step-2"),
        row_of(&read["result"], "messages", "step-2")
    );
    let entries_again = read_entries(&module).await;
    assert_eq!(row_of(&entries_again, "entries", "step-1"), call);
    module.stop().await;

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_NOTICES") {
        let status_request = request("session.send_status", json!({"send_id": "reminder"}));
        plain_feed::write_samples(
            Path::new(&dir),
            README,
            &[
                ("role-describe", &describe_request, describe),
                (
                    "session-send-note",
                    &request("session.send", send),
                    json!({ "result": sent }),
                ),
                (
                    "session-send-status-waiting",
                    &status_request,
                    json!({ "result": waiting }),
                ),
                (
                    "session-send-status-delivered",
                    &status_request,
                    json!({ "result": landed }),
                ),
                (
                    "session-subscribe",
                    &subscribe_request,
                    Value::Array(frames),
                ),
                ("session-read", &read_request, read),
                ("session-history-display", &history_request, shown),
                (
                    "session-entries",
                    &entries_request,
                    json!({ "result": entries }),
                ),
            ],
        );
    }
}

/// A note too long for the room the agent leaves in a result goes the next way its sender
/// listed, into the same model request. A shorter one of the same round rides, and a person's
/// message is a message of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_note_without_room_and_a_persons_words_are_messages() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let (person, service) = (as_module(&owner, READER), as_module(&owner, "aft"));
    let run = module
        .start_run_planned(&owner, "start", PROMPT, noting_plan())
        .await;
    called(&rig, 1).await;
    let long = "long words ".repeat(1_000);
    for (binding, id, text, delivery) in [
        (&person, "person", FIRST, json!("steer")),
        (
            &service,
            "long",
            long.as_str(),
            json!(["tool_result", "steer"]),
        ),
        (&service, "short", ODD_NOTE, json!(["tool_result", "steer"])),
    ] {
        let send = json!({"send_id": id, "prompt": text, "delivery": delivery});
        module.call(binding, "session.send", send).await;
    }
    tools.add_permits(1);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(
        items(&planners[1]),
        [
            format!("user: {PROMPT}"),
            "call".into(),
            format!("results: ECHO_RECOVERED\n\n{ODD_NOTE}"),
            format!("user: {FIRST}"),
            format!("user: {long}"),
        ]
    );
    assert_eq!(planners.len(), 2, "the note's request went out twice");
    for (binding, id, in_result) in [
        (&person, "person", false),
        (&service, "long", false),
        (&service, "short", true),
    ] {
        let landed = delivered(&module, binding, id).await;
        assert_eq!(landed["run_id"], run, "{landed}");
        assert_eq!(
            landed["delivered"]["call_key"].is_string(),
            in_result,
            "{landed}"
        );
    }
    let read = read_with_facts(&module, &owner).await;
    let row = row_of(&read, "messages", "step-2");
    assert_eq!(row["notices"][0]["text"], ODD_NOTE, "{row}");
    module.stop().await;
}

/// The module and the agent end right after the note's result was stored, or before the answer
/// that carries the note got to the agent. Either way the model reads it once.
#[test]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
fn real_antigravity_crash_neither_loses_nor_repeats_a_note() {
    for stored in [true, false] {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(crash_around_a_note(stored));
    }
}

async fn crash_around_a_note(stored: bool) {
    const NOTE: &str = "A note around a crash.";
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let binding = rig.binding();
    let service = as_module(&binding, "aft");
    let life = Life::start(&rig, None).await;
    let prompt = if stored {
        "ANTIGRAVITY_READER_SAMPLE ANTIGRAVITY_SILENT_AFTER_TOOL"
    } else {
        PROMPT
    };
    let run = life
        .module
        .start_run_planned(&binding, "start", prompt, noting_plan())
        .await;
    called(&rig, 1).await;
    let send = json!({"send_id": "note", "prompt": NOTE,
        "delivery": ["tool_result", "steer", "idle_start"]});
    life.module.call(&service, "session.send", send).await;
    if stored {
        tools.add_permits(1);
        rig.held().await;
    } else {
        // As the tool server does when the tool has answered, but the answer goes nowhere.
        let session = session_of(&life.module, &binding);
        let reply = session.journal.point(1).unwrap().unwrap();
        let step = session.journal.point(2).unwrap().unwrap();
        let id = step["toolCallId"].as_str().unwrap();
        let parts = reply["parts"].as_array().unwrap();
        let part = parts
            .iter()
            .position(|part| part["functionCall"]["id"] == id)
            .unwrap();
        let carrier = RequestCarrier {
            mid: "step-1".into(),
            part: part as u32,
            call_key: format!("step-1/{id}"),
            result: ("step-2".into(), 0),
        };
        let answer = json!({"content": [{"type": "text", "text": "lost"}]});
        let answered = life
            .module
            .host
            .add_notes(&session.reference, &carrier, answer)
            .await;
        assert_eq!(
            answered["content"][0]["text"],
            format!("lost\n\n{NOTE}"),
            "{answered}"
        );
        let given = receipt(&life.module, &service, "note").await;
        assert_eq!(given["state"], "pending", "{given}");
        assert!(given.get("delivered").is_none(), "{given}");
        let withdrawn = life
            .module
            .call(
                &service,
                "session.retract",
                json!({"submission_id": given["submission_id"]}),
            )
            .await;
        assert_eq!(withdrawn, "already_started");
    }
    let life = life.cut(&rig, &binding, How::Crash, None).await;
    tools.add_permits(10);
    std::fs::write(rig.out.join("release"), "go").unwrap();
    let status = settle(&life.module.runner, &binding, &run, 60).await;
    // A cut during a tool call ends the run, as the call may have run.
    let ended = if stored { "completed" } else { "interrupted" };
    assert_eq!(status["state"], ended, "{status}");
    let landed = finished(&life.module, &service, "note").await;
    if stored {
        assert_eq!(landed["run_id"], run, "{landed}");
        assert!(landed["delivered"]["call_key"].is_string(), "{landed}");
    }
    let next = life
        .module
        .start_run_with(
            &binding,
            json!({"send_id": "next", "prompt": "And one more thing.",
                "model": {"provider": "google", "model": AGENT_MODEL}}),
        )
        .await;
    let status = settle(&life.module.runner, &binding, &next, 60).await;
    assert_eq!(status["state"], "completed", "{status}");
    let requests = planners_from(&rig, 0);
    let last = requests.last().unwrap();
    assert_eq!(times(last, NOTE), 1, "stored {stored}: {last}");
    life.stop().await;
}

/// The plan of a chat whose `bash` calls `aft` hands back.
fn yielding_plan(urgent: bool) -> Value {
    let mut plan: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/fetch-plan-v1/broca-worker.json"
    ))
    .unwrap();
    for list in ["tool_items", "system_text_items"] {
        plan[list].as_array_mut().unwrap().retain(|item| {
            ["prefrontal-core", "aft"].contains(&item["provider"].as_str().unwrap())
        });
    }
    plan["composition"]["providers"] = json!([
        {"provider": "aft", "tools": [{"name": "bash", "capabilities": ["aft:bash/v1"]}]},
        {"provider": "prefrontal-core",
            "tools": [{"name": "echo", "capabilities": ["prefrontal-core:knowhow.read/v1"]}]},
    ]);
    let plan = yielding(plan);
    if urgent {
        with_urgent_owner(plan, "prefrontal-core")
    } else {
        plan
    }
}

/// A call its provider hands back, for a person's message or an urgent one, answers early with
/// its interim result, and the message goes to the model with it. The real result rides a later
/// tool result as a notice of the provider.
async fn hands_back(urgent: bool) -> Vec<(String, Value, Value)> {
    let rig = Rig::new();
    rig.provider
        .modules
        .lock()
        .unwrap()
        .insert("aft".to_owned());
    let gate = waiting_bash(&rig.provider);
    rig.provider.tool_schemas.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}),
    );
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run_planned(
            &owner,
            "start",
            "ANTIGRAVITY_WAITING_TOOL: Please run it.",
            yielding_plan(urgent),
        )
        .await;
    let key = bash_call_key(&rig.provider).await;
    let (sender, reason) = if urgent {
        (owner.clone(), "urgent_notice")
    } else {
        (as_module(&owner, "app"), "person_message")
    };
    let mut send = json!({"send_id": "message", "prompt": FIRST, "delivery": ["steer"]});
    if urgent {
        send["yield"] = json!(true);
        send["notice"] = json!(true);
    }
    let sent = module.call(&sender, "session.send", send.clone()).await;
    asked_to_hand_back(&rig.provider, &key, reason, 5).await;
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let planners = planners_from(&rig, 0);
    assert_eq!(
        items(&planners[1])[2..],
        [
            "results: HANDED_BACK_INTERIM".to_owned(),
            format!("user: {FIRST}")
        ]
    );
    assert!(!planners[1].to_string().contains("BASH_FINISHED"));
    let interim = read_with_facts(&module, &owner).await;

    // The work goes on without the call, and ends while another tool runs.
    let next = module
        .start_run_with(
            &owner,
            json!({"send_id": "next", "prompt": PROMPT,
                "model": {"provider": "google", "model": AGENT_MODEL}}),
        )
        .await;
    called(&rig, 1).await;
    finish(&rig.provider, &key, "LATE_WORK_DONE");
    let late = as_module(&owner, "aft");
    let late_id = format!("call_yield:{key}");
    tokio::time::timeout(Duration::from_secs(20), async {
        // Until the runner has it, no send of that id is known.
        let asked = json!({"method": "session.send_status", "params": {"send_id": late_id}});
        while Box::pin(module.runner.dispatch(&late, asked.to_string().as_bytes()))
            .await
            .is_err()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the late result never came");
    gate.add_permits(10);
    let status = settle(&module.runner, &owner, &next, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let last = planners_from(&rig, 0).pop().unwrap();
    let echoed = outputs(&last).pop().unwrap();
    assert!(
        echoed.starts_with("ECHO_RECOVERED\n\n")
            && echoed.contains("LATE_WORK_DONE")
            && echoed.contains(&key),
        "{echoed}"
    );
    let landed = delivered(&module, &late, &late_id).await;
    assert_eq!(landed["run_id"], next, "{landed}");
    let read = read_with_facts(&module, &owner).await;
    let notices: Vec<&Value> = read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["notices"].as_array())
        .flatten()
        .collect();
    assert_eq!(notices.len(), 1, "{read}");
    assert_eq!(notices[0]["sender"], "aft", "{read}");
    assert_eq!(notices[0]["send_id"], late_id, "{read}");
    module.stop().await;
    let read_request = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    vec![
        (
            "handed-back-session-send".into(),
            request("session.send", send),
            sent,
        ),
        (
            "handed-back-session-read-interim".into(),
            request("session.read", read_request.clone()),
            interim,
        ),
        (
            "handed-back-late-send-status".into(),
            request("session.send_status", json!({"send_id": late_id})),
            landed,
        ),
        (
            "handed-back-session-read-late".into(),
            request("session.read", read_request),
            read,
        ),
    ]
}

async fn held_call(ends: Ends) {
    let rig = Rig::new();
    tests_held_calls::hold_bash(&rig.provider);
    rig.provider.tool_schemas.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}),
    );
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run_planned(
            &owner,
            "start",
            "ANTIGRAVITY_WAITING_TOOL: Please run it.",
            yielding_plan(ends == Ends::Urgent),
        )
        .await;
    let key =
        tests_held_calls::until_held(&rig.provider, run.as_str().unwrap(), |method, params| {
            module.call(&owner, method, params)
        })
        .await;
    if let Some((sender, send)) = ends.message("prefrontal-core") {
        module
            .call(&as_module(&owner, sender), "session.send", send)
            .await;
    }
    tests_held_calls::answer(&rig.provider, &key, ends);
    let status = settle(&module.runner, &owner, &run, 45).await;
    let requests: Vec<String> = planners_from(&rig, 0)
        .iter()
        .map(|request| request.to_string())
        .collect();
    tests_held_calls::check_continued(&rig.provider, &key, &status, &requests, ends);
    module.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_held_call_waits_for_its_late_answer() {
    held_call(Ends::Answer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_message_lets_a_held_call_go() {
    held_call(Ends::Person).await;
    held_call(Ends::Urgent).await;
}

/// Records the second half of the published sample, beside the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_call_yield_hands_back_a_waiting_call_for_a_persons_steer() {
    let pairs = hands_back(false).await;
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_HAND_BACK") {
        let samples: Vec<_> = pairs
            .iter()
            .map(|(stem, request, reply)| (stem.as_str(), request, json!({"result": reply})))
            .collect();
        plain_feed::write_samples(Path::new(&dir), README, &samples);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_notice_yield_hands_back_a_waiting_call_for_an_urgent_notice() {
    hands_back(true).await;
}
