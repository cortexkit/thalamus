//! The words of a turn as a reader follows them: after their run's start, none missing, and
//! the same once they are stored. The same for the model's thinking.
use super::super::plain_feed::{body, listening, request, write_samples, Route};
use super::*;
use crate::runner::thinking;
use subc_protocol::FrameType;
use tokio::time::timeout;

const README: &str = include_str!("../../../../../test-vectors/antigravity-thinking-v1/README.md");
const READER: &str = "occipital";
const THINKING_PROMPT: &str = "ANTIGRAVITY_THINKING_TOOL: Please echo the third text.";
const THOUGHT: &str = "The person wants an echo. One call is enough.";

fn text_of(value: &Value) -> &str {
    value.as_str().unwrap()
}

/// Check a feed that was followed from before the first of `runs` to after the last, against
/// the chat read then: its entries (`read`), which name their runs, and its display `rows`.
fn check_feed(frames: &[Value], read: &[Value], rows: &[Value], runs: &[Value]) {
    let place = |kind: &str, run: &Value| {
        let mut found = frames
            .iter()
            .enumerate()
            .filter(|(_, f)| f["event"]["type"] == kind && f["event"]["run_id"] == *run)
            .map(|(at, _)| at);
        let first = found
            .next()
            .unwrap_or_else(|| panic!("no {kind} of {run}: {frames:#?}"));
        assert_eq!(found.next(), None, "a second {kind} of {run}");
        first
    };
    let bounds: Vec<_> = runs
        .iter()
        .map(|run| (run, place("run_started", run), place("run_finished", run)))
        .collect();
    let entry = |mid: &Value| {
        read.iter()
            .find(|entry| entry["mid"] == *mid)
            .unwrap_or_else(|| panic!("no stored entry for {mid}"))
    };
    for (at, frame) in frames.iter().enumerate() {
        assert_eq!(frame["seq"], at + 1, "{frame}");
        let event = &frame["event"];
        let kind = event["type"].as_str().unwrap_or_default();
        assert!(!matches!(kind, "display_gap" | "display_reset"), "{frame}");
        if event["mid"].is_null() {
            continue;
        }
        let run = &entry(&event["mid"])["run"]["run_id"];
        let (_, started, finished) = bounds
            .iter()
            .find(|(known, ..)| *known == run)
            .unwrap_or_else(|| panic!("{frame} is of no run"));
        assert!(
            *started < at && at < *finished,
            "outside its run, {started} to {finished}: {at} {frame}"
        );
    }
    // Every stored text and thinking was shown live under its own part, and nothing else was.
    let mut parts = 0;
    for row in rows.iter().filter(|row| row["row"]["role"] == "assistant") {
        for part in row["row"]["parts"].as_array().unwrap() {
            let kind = match text_of(&part["type"]) {
                "text" => "text_delta",
                "reasoning" => "reasoning_delta",
                _ => continue,
            };
            let live: String = frames
                .iter()
                .map(|frame| &frame["event"])
                .filter(|event| {
                    event["type"] == kind
                        && event["mid"] == row["mid"]
                        && event["part"] == part["part"]
                })
                .map(|event| text_of(&event["delta"]))
                .collect();
            // The agent starts a reply that follows a tool call with two line breaks live,
            // and stores it without them.
            assert_eq!(live.trim_start_matches('\n'), part["text"], "{row}");
            parts += 1;
        }
    }
    let shown: std::collections::BTreeSet<_> = frames
        .iter()
        .map(|frame| &frame["event"])
        .filter(|event| event["delta"].is_string())
        .map(|event| {
            let name = |member: &str| text_of(&event[member]).to_owned();
            (name("mid"), name("part"))
        })
        .collect();
    assert_eq!(shown.len(), parts, "{shown:?}");
}

/// What a reader that subscribes before the first prompt gets over two turns.
async fn two_turns(
    rig: &Rig,
    module: &Module,
    owner: &Binding,
    mut planned: Value,
) -> (Vec<Value>, Vec<Value>, Route) {
    let mut reader = owner.clone();
    reader.principal = Some(Principal::Reserved {
        module_id: READER.into(),
    });
    let mut route = Route::bind(module.runner.clone(), &reader).await;
    route
        .request(4, &request("session.subscribe", json!({})))
        .await;
    listening(module, &reader.session_ref().unwrap()).await;
    planned["readers"] = json!([READER]);
    let mut frames = Vec::new();
    let mut runs = Vec::new();
    for (id, prompt) in [("first", PROMPT), ("second", THINKING_PROMPT)] {
        let run = module
            .start_run_planned(owner, id, prompt, planned.clone())
            .await;
        timeout(Duration::from_secs(45), async {
            loop {
                let frame = body(route.receive().await, 4, FrameType::StreamData);
                let ended =
                    frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == run;
                frames.push(frame);
                if ended {
                    break;
                }
            }
        })
        .await
        .expect("the feed never reported the run's end");
        let status = settle(&module.runner, owner, &run, 45).await;
        assert_eq!(status["state"], "completed", "{status}");
        runs.push(run);
    }
    while let Ok(frame) = timeout(Duration::from_millis(500), route.receive()).await {
        frames.push(body(frame, 4, FrameType::StreamData));
    }
    assert_eq!(echo_calls(rig), 2);
    (frames, runs, route)
}

/// A reader follows two turns over one subscription and then reads the chat, as published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_records_two_turns_for_a_reader() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let (frames, runs, mut route) = two_turns(&rig, &module, &owner, plan()).await;
    let compact_request = request("session.read", json!({"include_display_facts": true}));
    let compact = route.answer(5, &compact_request, FrameType::Response).await;
    let display_request = request("session.history", json!({"form": "display"}));
    let display = route.answer(6, &display_request, FrameType::Response).await;
    let describe_request = request("role.describe", json!({}));
    let describe = route
        .answer(7, &describe_request, FrameType::Response)
        .await;
    route.close().await;
    module.stop().await;

    let rows = display["result"]["messages"].as_array().unwrap();
    let read = compact["result"]["messages"].as_array().unwrap();
    check_feed(&frames, read, rows, &runs);
    let mids = |rows: &[Value]| {
        rows.iter()
            .map(|row| row["mid"].clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(mids(read), mids(rows));
    let thinks = [&json!(frames), &compact, &display]
        .iter()
        .all(|body| body.to_string().contains("One call is enough."));
    assert!(thinks, "each of the three answers shows the thinking");

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_WORDS") {
        write_samples(
            Path::new(&dir),
            README,
            &[
                ("role-describe", &describe_request, describe),
                (
                    "session-subscribe-two-turns",
                    &request("session.subscribe", json!({})),
                    Value::Array(frames),
                ),
                ("session-read-facts", &compact_request, compact),
                ("session-history-display", &display_request, display),
            ],
        );
    }
}

/// With the thinking served, a reader gets it live and stored as the same part, beside the
/// message on a read that asks for facts. The message itself, the compaction provider's
/// entries with their numbers and the requests to the model stay as they are without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_thinking_is_saved_as_it_was_shown() {
    let rig = Rig::new();
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    let module = rig.start().await;
    crate::runner::test_providers::attach_to_runner(&module.runner, &rig.store, &mc);
    let owner = rig.binding();
    let serve = |on| module.runner.serve_thinking_for_test(on);
    let mut managed = plan();
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let (frames, runs, route) = two_turns(&rig, &module, &owner, managed).await;
    route.close().await;

    let all = json!({"from_ordinal": 1, "limit": 100});
    let read = async |method: &str, member: &str, value: Value| {
        let mut params = all.clone();
        if !member.is_empty() {
            params[member] = value;
        }
        module.call(&owner, method, params).await["messages"]
            .as_array()
            .unwrap()
            .clone()
    };
    let display = read("session.history", "form", json!("display")).await;
    let facts = read("session.read", "include_display_facts", json!(true)).await;
    check_feed(&frames, &facts, &display, &runs);
    let thought = json!({"type": "reasoning", "part": thinking::PART, "text": THOUGHT});
    let reply = display
        .iter()
        .find(|row| row["row"]["parts"][0] == thought)
        .unwrap_or_else(|| panic!("no row starts with the thinking: {display:#?}"));
    let parts = reply["row"]["parts"].as_array().unwrap();
    let named: Vec<_> = parts.iter().map(|part| text_of(&part["part"])).collect();
    assert_eq!(named, [thinking::PART, "0", "1"], "{reply}");
    assert_eq!(reply["row"]["text"], "I will echo the third text.");
    for row in &facts {
        let expected = if row["mid"] == reply["mid"] {
            json!([{"part": thinking::PART, "before": 0, "text": THOUGHT}])
        } else {
            Value::Null
        };
        assert_eq!(row[thinking::FIELD], expected, "{row}");
    }

    let same = async || {
        let entries = module
            .call(
                &provider(&owner),
                "session.entries",
                json!({"select": {"by": "after"}, "detail": "full"}),
            )
            .await;
        assert!(entries.to_string().contains("I will echo the third text."));
        (
            read("session.read", "", Value::Null).await,
            read("session.history", "", Value::Null).await,
            read("session.read", "media", json!("descriptors")).await,
            entries,
        )
    };
    let on = same().await;
    serve(false);
    let off = same().await;
    assert_eq!(
        on, off,
        "only what asks for the thinking may change with it"
    );
    assert!(!json!([off.0, off.1, off.2, off.3])
        .to_string()
        .contains("One call is enough."));
    let quiet = [
        read("session.history", "form", json!("display")).await,
        read("session.read", "include_display_facts", json!(true)).await,
    ];
    assert!(!json!(quiet).to_string().contains("One call is enough."));

    // The chat's owner may quote the reply to a model by its number, so that answer has no
    // thinking either.
    serve(true);
    let run = go_on(&module, &owner, "third", PROMPT).await;
    settle(&module.runner, &owner, &run, 45).await;
    let shown = numbers::number(
        planners_from(&rig, 0).last().unwrap(),
        "I will echo the third text.",
    );
    let key = numbers::call_key(&module, &owner, &run).await;
    let cited = module
        .call(
            &owner,
            "session.read",
            json!({"tag": shown, "call_key": key}),
        )
        .await;
    assert_eq!(cited["entry"]["mid"], reply["mid"], "{cited}");
    assert!(
        !cited.to_string().contains("One call is enough."),
        "{cited}"
    );

    // The model gets the thinking back only as the agent itself marks it, never as words.
    for planner in planners_from(&rig, 0) {
        for item in planner["contents"].as_array().unwrap() {
            for part in item["parts"].as_array().unwrap() {
                assert!(
                    part["thought"] == true || !part.to_string().contains("One call is enough."),
                    "{part}"
                );
            }
        }
    }
    module.stop().await;
}

/// The runner learns of a turn's prompt only after the agent has stored its first reply,
/// which calls a tool without a word. The call is still announced after its run's start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_a_call_stored_before_the_runs_start_is_announced_after_it() {
    let rig = Rig::new();
    let tools = hold_tools(&rig);
    let module = rig.start().await;
    let owner = rig.binding();
    let gate = Arc::new(Gate::default());
    gate.hides_start.store(true, Ordering::SeqCst);
    *module.host.steer_gate.lock().unwrap() = Some(gate.clone());
    let run = module
        .start_run(&owner, "late", "ANTIGRAVITY_ROUNDS please")
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    called(&rig, 1).await;
    gate.hides_start.store(false, Ordering::SeqCst);
    tools.add_permits(3);
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let mut frames = Vec::new();
    until("the run's end in the feed", async || {
        frames.extend(module.runner.poll_later(&mut subscription).await.unwrap());
        frames
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
            .then_some(())
    })
    .await;
    let all = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    let read = module.call(&owner, "session.read", all).await;
    let display = module
        .call(&owner, "session.history", json!({"form": "display"}))
        .await;
    let rows = |page: &Value| page["messages"].as_array().unwrap().clone();
    check_feed(&frames, &rows(&read), &rows(&display), &[run]);
    let calls = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "tool_started");
    assert_eq!(calls.count(), 3, "{frames:#?}");
    module.stop().await;
}

/// The words of a turn whose prompt never shows among the stored steps belong to no started
/// run. A reader gets none of them, and the run still ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_words_of_a_run_that_never_starts_are_dropped() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let gate = Arc::new(Gate::default());
    gate.hides_start.store(true, Ordering::SeqCst);
    *module.host.steer_gate.lock().unwrap() = Some(gate);
    let run = module
        .start_run(&owner, "unseen", "ANTIGRAVITY_HOLD please")
        .await;
    let mut subscription = module
        .runner
        .subscribe(&owner, &json!({"from": "start"}))
        .await
        .unwrap();
    rig.held().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    module
        .call(&owner, "run.cancel", json!({"run_id": run}))
        .await;
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_ne!(status["state"], "completed", "{status}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut frames = Vec::new();
    loop {
        let page = module.runner.poll_later(&mut subscription).await.unwrap();
        if page.is_empty() {
            break;
        }
        frames.extend(page);
    }
    for kind in ["text_delta", "message_started", "run_started"] {
        assert!(
            !frames.iter().any(|frame| frame["event"]["type"] == kind),
            "{kind}: {frames:#?}"
        );
    }
    module.stop().await;
}
