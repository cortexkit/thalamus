use super::*;
use crate::claude_code::gateway::tests::Reply;
use std::time::Duration;

const MID: &str = "msg_stream_input";
const CALL: &str = "toolu_stream_input";
const CHUNKS: [&str; 3] = [r#"{"text":"synthetic "#, "tool ", r#"input"}"#];

fn tool_input_reply() -> Reply {
    let mut events = vec![
        json!({"type": "message_start", "message": {"id": MID, "type": "message",
            "role": "assistant", "model": "claude-haiku-5-5", "content": [],
            "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}}),
        json!({"type": "content_block_start", "index": 0,
            "content_block": {"type": "tool_use", "id": CALL, "name": "echo", "input": {}}}),
    ];
    events.extend(CHUNKS.map(|chunk| {
        json!({"type": "content_block_delta", "index": 0,
            "delta": {"type": "input_json_delta", "partial_json": chunk}})
    }));
    events.extend([
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use",
            "stop_sequence": null}, "usage": {"output_tokens": 5}}),
        json!({"type": "message_stop"}),
    ]);
    let mut reply = text_reply("");
    reply.body = events
        .iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect::<String>()
        .into_bytes();
    reply
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_records_tool_input_delta() {
    let rig = Rig::start("real-claude-code-tool-input").await;
    let routed = rig.route_through_gateway().await;
    let binding = rig.binding("cc-tool-input");
    routed.answer([text_reply("Ready.")]);
    let ready = rig
        .turn(
            &binding,
            json!({"prompt": "Get ready.", "send_id": "ready", "model": model(), "plan": plan()}),
        )
        .await;
    assert_eq!(ready["state"], "completed", "{ready}");
    let runner = &rig.runner;
    let options = json!({});
    let mut live = runner.subscribe(&binding, &options).await.unwrap();
    // The message and block starts precede the input. Hold after each of the first two
    // chunks so Claude Code's host cannot coalesce them before the subscriber sees them.
    let [send_second, send_third] = routed.upstream.hold_next_stream([3, 4]);
    routed.answer([tool_input_reply(), text_reply("Echo completed.")]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "Call echo.", "send_id": "sample-tool-input", "model": model()}),
        )
        .await;

    let is_input = |frame: &Value| frame["event"]["type"] == "tool_input_delta";
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), async {
        for expected in 1..=2 {
            while seen.iter().filter(|frame| is_input(frame)).count() < expected {
                seen.extend(runner.next_events(&mut live).await.unwrap());
            }
            if expected == 1 {
                send_second.notify_one();
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the held tool input did not stream: {seen:#?}"));
    let first = &seen.iter().find(|frame| is_input(frame)).unwrap()["event"];
    assert_eq!(first["tool_name"], "echo", "{first}");
    assert_eq!(first["tool_call_id"], CALL, "{first}");
    assert_eq!(first["mid"], MID, "{first}");
    assert!(first.get("live_id").is_none(), "{first}");

    let mut attached = runner.subscribe(&binding, &options).await.unwrap();
    let attach: Vec<_> = runner
        .poll_later(&mut attached)
        .await
        .unwrap()
        .into_iter()
        .filter(|frame| frame["kind"] == "display")
        .collect();
    assert_eq!(attach.len(), 2, "{attach:#?}");
    assert_eq!(attach[0]["event"], json!({"type": "display_reset"}));
    let mut whole = first.clone();
    whole["delta"] = json!(CHUNKS[..2].concat());
    assert_eq!(attach[1]["event"], whole);
    send_third.notify_one();

    tokio::time::timeout(Duration::from_secs(20), async {
        while !seen
            .iter()
            .any(|frame| frame["event"]["type"] == "run_finished")
        {
            seen.extend(runner.next_events(&mut live).await.unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the live subscription did not finish: {seen:#?}"));
    let status = rig
        .call(&binding, "run.status", json!({"run_id": run}))
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(!seen
        .iter()
        .any(|frame| frame["event"]["type"] == "display_gap"));

    let live: Vec<_> = seen
        .iter()
        .filter(|frame| {
            is_input(frame) || (frame["kind"] == "control" && frame["event"]["mid"] == MID)
        })
        .collect();
    let kinds: Vec<_> = live
        .iter()
        .map(|frame| frame["event"]["type"].as_str().unwrap())
        .collect();
    assert_eq!(&kinds[..3], ["tool_input_delta"; 3], "{live:#?}");
    assert!(!kinds[3..].contains(&"tool_input_delta"), "{live:#?}");
    for kind in [
        "message_started",
        "message_finished",
        "tool_started",
        "tool_finished",
    ] {
        assert!(kinds[3..].contains(&kind), "{live:#?}");
    }
    let first = &live[0]["event"];
    let mut arguments = String::new();
    for (index, (frame, chunk)) in live.iter().zip(CHUNKS).enumerate() {
        let event = &frame["event"];
        assert_eq!(frame["kind"], "display", "{frame}");
        for key in ["part", "tool_call_id", "mid"] {
            assert_eq!(event[key], first[key], "{event}");
        }
        if index > 0 {
            assert!(event.get("tool_name").is_none(), "{event}");
        }
        assert_eq!(event["delta"], chunk, "{event}");
        arguments.push_str(event["delta"].as_str().unwrap());
    }
    let started = &live[kinds
        .iter()
        .position(|kind| *kind == "tool_started")
        .unwrap()]["event"];
    assert_eq!(started["tool_call_id"], CALL, "{started}");
    assert_eq!(arguments, started["arguments"], "{started}");

    if let Some(dir) = std::env::var_os("THALAMUS_TOOL_INPUT_DELTA_SAMPLES") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sample = json!({"live": live, "attach": attach});
        let json = serde_json::to_string_pretty(&sample).unwrap();
        std::fs::write(dir.join("claude-code.json"), json + "\n").unwrap();
    }
    rig.host.shutdown().await;
}
