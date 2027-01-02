//! A person stops an answer of the real Claude Code, at each point of it: neither the model
//! nor the chat gets the unfinished part or Claude Code's sentence about the stop.
use super::live::{answer, answer_events, streamed, Watch};
use super::*;

/// Where the stand-in model holds its answer (server-sent events sent so far), and whether the
/// chat keeps the answer: only one whose call ran is kept.
const POINTS: [(&str, usize, bool); 5] = [
    ("started", 1, false),
    ("thinking", 4, false),
    ("text", 8, false),
    ("arguments", 11, false),
    ("ran", 12, true),
];

/// The texts of a request's messages with their roles, one string per message.
fn said(body: &Value) -> Vec<String> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| {
            let content = match &message["content"] {
                Value::String(text) => text.clone(),
                Value::Array(blocks) => blocks
                    .iter()
                    .map(|block| match block["type"].as_str() {
                        Some("text") => block["text"].as_str().unwrap(),
                        Some(other) => other,
                        None => "?",
                    })
                    .collect::<Vec<_>>()
                    .join("|"),
                other => panic!("no content: {other}"),
            };
            format!("{}: {content}", message["role"].as_str().unwrap())
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_leaves_a_stopped_answer_out_of_the_chat() {
    stop_at_each_point("real-claude-code-stopped-reply", false).await;
}

/// The person comes back later: the chat's program has ended meanwhile. The new one begins by
/// writing an answer of its own behind the stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_leaves_a_stopped_answer_out_when_its_program_has_ended() {
    stop_at_each_point("real-claude-code-stopped-then-ended", true).await;
}

/// Stop an answer at each of [`POINTS`] and go on with the chat, `later` in a new program.
async fn stop_at_each_point(name: &str, later: bool) {
    let mut rig = Rig::start(name).await;
    let mut routed = rig.route_through_gateway().await;
    let mut failures = Vec::new();
    for (point, after, kept) in POINTS {
        let binding = rig.binding(&format!("cc-stopped-{point}"));
        routed.answer([answer(&format!("msg_{point}_1"), "Before the stop.", None)]);
        let first = rig
            .turn(
                &binding,
                json!({"prompt": "first question", "send_id": format!("{point}-1"),
                "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(first["state"], "completed", "{first}");
        let mut live = Watch::live(&rig, &binding).await;
        let [hold] = routed.upstream.hold_next_stream([after]);
        routed.answer([streamed(&answer_events(
            &format!("msg_{point}_stopped"),
            "The unfinished words.",
            Some(&format!("toolu_{point}")),
        ))]);
        let run = rig
            .start_run(
                &binding,
                json!({"prompt": "second question", "send_id": format!("{point}-2"), "model": model()}),
            )
            .await;
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        let cancelled = rig
            .call(&binding, "run.cancel", json!({"run_id": run}))
            .await;
        assert_eq!(cancelled, "ack");
        let status = settle(&rig.runner, &binding, &run, 60).await;
        hold.notify_one();
        // Who watched is told to drop the words right before the run's end, and hears nothing
        // of the answer after it.
        live.until_ended(&rig, &json!(run)).await;
        let events = live.events();
        let of_answer = |event: &Value| event["mid"] == format!("msg_{point}_stopped");
        let ended = events
            .iter()
            .position(|event| event["type"] == "run_finished")
            .unwrap();
        let words = events
            .iter()
            .any(|event| event["type"] == "text_delta" && of_answer(event));
        let resets = |events: &[Value]| {
            let resets = events
                .iter()
                .filter(|event| event["type"] == "display_reset");
            resets.count()
        };
        // An answer whose call ran is stored, and replaces its words.
        let withdrawn = usize::from(!kept && after >= 4);
        if words != (after >= 8)
            || resets(events) != withdrawn
            || resets(&events[ended - 1..=ended]) != withdrawn
            || events[ended..].iter().any(of_answer)
        {
            failures.push(format!("{point}: a live reader hears {events:#?}"));
        }
        let usage = &status["usage"];
        if status["state"] != "cancelled"
            || (&usage["steps"], &usage["stopped_steps"]) != (&json!(0), &json!(1))
        {
            failures.push(format!("{point}: the stopped run says {status}"));
        }
        // What the provider had sent is billed, so it is counted, also when Claude Code wrote
        // nothing of it.
        if usage["output_tokens"].is_u64() != (point != "started") {
            failures.push(format!("{point}: the stopped run's words count as {usage}"));
        }
        // The second time in a chat of a new process, with the file read from its start.
        for (n, prompt) in [(3, "third question"), (4, "fourth question")] {
            if (n == 3 && later) || (n == 4 && point == "text") {
                rig.restart().await;
                routed = rig.route_through_gateway().await;
            }
            routed.answer([answer(
                &format!("msg_{point}_{n}"),
                &format!("Answer {n}."),
                None,
            )]);
            let next = rig
                .turn(
                    &binding,
                    json!({"prompt": prompt, "send_id": format!("{point}-{n}"), "model": model()}),
                )
                .await;
            assert_eq!(next["state"], "completed", "{point}: {next}");
            let request = routed
                .upstream
                .received
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .body
                .clone();
            let body: Value = serde_json::from_slice(&request).unwrap();
            let mut expected = vec![
                "user: first question",
                "assistant: thinking|Before the stop.",
                "user: second question",
            ];
            if kept {
                expected.extend([
                    "assistant: thinking|The unfinished words.|tool_use",
                    "user: tool_result",
                ]);
            }
            if later {
                expected.push("assistant: No response requested.");
            }
            expected.push("user: third question");
            if n == 4 {
                expected.extend(["assistant: thinking|Answer 3.", "user: fourth question"]);
            }
            let said: Vec<String> = said(&body)
                .into_iter()
                .filter(|message| !message.starts_with("system"))
                .collect();
            if said != expected {
                failures.push(format!("{point}: request {n} says {said:#?}"));
            }
        }
        let read = rig
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal": 0, "limit": 50, "include_display_facts": true}),
            )
            .await;
        let text = read.to_string();
        if text.contains("interrupted by user") || (!kept && text.contains("unfinished")) {
            failures.push(format!("{point}: the chat reads {read}"));
        }
        let messages = read["messages"].as_array().map_or(0, Vec::len);
        // The seven that were said, Claude Code's own note of the effort, an answer that stayed
        // with its call's result, and the answer a new program wrote.
        if messages != if kept { 10 } else { 8 } + usize::from(later) {
            failures.push(format!(
                "{point}: the chat holds {messages} messages: {read}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// Who watches a stop, or reads the chat after it, sees it end with the person's question:
/// Claude Code has written its own sentence about the stop into its file by then, and nobody
/// has sent a message since. `THALAMUS_STOPPED_REPLY_SAMPLES` names a folder to record the
/// frames and pages in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_shows_nothing_of_its_own_right_after_a_stop() {
    use crate::tests::say_live;
    let rig = Rig::start("real-claude-code-stop-watched").await;
    let routed = rig.route_through_gateway().await;
    let words = answer_events("msg_text_stopped", "The unfinished words.", None);
    let said = |events: &mut Vec<Value>| {
        let json = |part: &str| {
            json!({"type": "content_block_delta", "index": 0,
                "delta": {"type": "input_json_delta", "partial_json": part}})
        };
        events.truncate(1);
        events.extend([
            json!({"type": "content_block_start", "index": 0, "content_block":
                {"type": "tool_use", "id": "toolu_say", "name": "say", "input": {}}}),
            json("{\"text\": \"The unfinished "),
            json("words"),
            // Never sent: the stream is held in front of it.
            json(" of a longer sentence"),
        ]);
    };
    let mut say = answer_events("msg_say_stopped", "", None);
    said(&mut say);
    let mut failures = Vec::new();
    for (point, plan, after, answer) in [
        ("text", plan(), 8, words),
        ("say", say_live::plan(&rig.provider), 4, say),
    ] {
        let binding = rig.binding(&format!("cc-watched-{point}"));
        routed.answer([super::live::answer(
            &format!("msg_{point}_1"),
            "Before the stop.",
            None,
        )]);
        let first = json!({"prompt": "first question", "send_id": format!("{point}-1"),
            "model": model(), "plan": plan});
        let first = rig.turn(&binding, first).await;
        assert_eq!(first["state"], "completed", "{first}");
        let asked = json!({"block_order": true});
        let mut subscription = rig.runner.subscribe(&binding, &asked).await.unwrap();
        let mut frames = Vec::new();
        let [hold] = routed.upstream.hold_next_stream([after]);
        routed.answer([streamed(&answer)]);
        let second = json!({"prompt": "second question", "send_id": format!("{point}-2"),
            "model": model()});
        let run = rig.start_run(&binding, second).await;
        let mut stopped = false;
        for tick in 0..280 {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            match rig.runner.poll_later(&mut subscription).await {
                Ok(new) => frames.extend(new),
                // Told by the `display_gap` before it to read the chat again.
                Err(_) => {
                    subscription = rig.runner.subscribe(&binding, &asked).await.unwrap();
                }
            }
            if tick == 80 {
                let stop = rig.call(&binding, "run.cancel", json!({"run_id": run}));
                stopped = stop.await == "ack";
            }
        }
        hold.notify_one();
        assert!(stopped, "the run was over before the stop");
        let kinds: Vec<&str> = frames
            .iter()
            .filter_map(|frame| frame["event"]["type"].as_str())
            .filter(|kind| *kind != "display_gap")
            .collect();
        if !kinds.ends_with(&["display_reset", "run_finished"]) {
            failures.push(format!("{point}: a live reader hears {frames:#?}"));
        }
        let page = json!({"from_ordinal": 0, "limit": 50, "include_display_facts": true});
        let read = rig.call(&binding, "session.read", page).await;
        let display = rig
            .call(&binding, "session.history", json!({"form": "display"}))
            .await;
        for (name, page) in [("read", &read), ("history-display", &display)] {
            let text = page.to_string();
            if text.contains("interrupted by user") || text.contains("unfinished") {
                failures.push(format!("{point}: {name} shows {page:#}"));
            }
        }
        crate::runner::stopped_usage_samples::record_stopped_reply(
            &format!("claude-code-{point}"),
            &rig.root,
            &[
                ("live-frames", &json!(frames)),
                ("read", &read),
                ("history-display", &display),
            ],
        );
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}
