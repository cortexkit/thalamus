//! The blocks of a reply in the order the model wrote them (llm-runner `block_order`), against
//! the real agent: live, for a reader that joins late, and as the stored reply says.
use super::plain_feed::{self, body, request, write_samples, Route};
use super::steers::{as_module, READER};
use super::*;
use crate::runner::thinking;
use std::collections::BTreeMap;
use subc_protocol::FrameType;
use tokio::time::timeout;

const README: &str =
    include_str!("../../../../test-vectors/thalamus-antigravity-ordered-feed-v1/README.md");
const PROMPTS: [(&str, &str); 3] = [
    (
        "words",
        "ANTIGRAVITY_STREAMED_TOOL: Please echo the streamed text.",
    ),
    (
        "thinks",
        "ANTIGRAVITY_THINKING_TOOL: Please echo the third text.",
    ),
    (
        "goes-on",
        "ANTIGRAVITY_PIECES_CALL: Please echo the pieces.",
    ),
];

/// A block as a reader has drawn it.
#[derive(Debug, Default)]
struct Drawn {
    kind: String,
    part: Option<String>,
    call: Option<String>,
    words: String,
}

type Replies = BTreeMap<String, BTreeMap<u64, Drawn>>;

/// Follow `frames` as an ordered reader does, and check each rule that a feed must keep.
fn draw(frames: &[Value]) -> Replies {
    let mut replies = Replies::new();
    let mut finished = Vec::new();
    for frame in frames {
        let event = &frame["event"];
        let kind = event["type"].as_str().unwrap_or_default();
        assert_ne!(kind, "display_gap", "{frame}");
        if kind == "display_reset" {
            replies.retain(|mid, _| finished.contains(mid));
            continue;
        }
        let Some(mid) = event["mid"].as_str() else {
            continue;
        };
        let order = event["order"].as_u64();
        if matches!(kind, "block_started" | "text_delta" | "reasoning_delta") {
            assert!(
                !finished.iter().any(|own| own == mid),
                "after its end: {frame}"
            );
        }
        match kind {
            "block_started" => {
                let blocks = replies.entry(mid.to_owned()).or_default();
                let order = order.expect("a block has a place");
                assert_eq!(order, blocks.len() as u64, "a place was left out: {frame}");
                let text = |member: &str| event[member].as_str().map(str::to_owned);
                let block = Drawn {
                    kind: text("kind").unwrap(),
                    call: text("tool_call_id"),
                    ..Drawn::default()
                };
                blocks.insert(order, block);
            }
            "text_delta" | "reasoning_delta" => {
                let block = replies
                    .get_mut(mid)
                    .and_then(|blocks| blocks.get_mut(&order?))
                    .unwrap_or_else(|| panic!("words of a block nobody announced: {frame}"));
                assert_eq!(kind, format!("{}_delta", block.kind), "{frame}");
                let part = event["part"].as_str().unwrap().to_owned();
                assert_eq!(*block.part.get_or_insert(part.clone()), part, "{frame}");
                block.words.push_str(event["delta"].as_str().unwrap());
            }
            "tool_started" => {
                let block = replies.get(mid).and_then(|blocks| blocks.get(&order?));
                let block = block.unwrap_or_else(|| panic!("a call of no block: {frame}"));
                assert_eq!(block.kind, "tool_call", "{frame}");
                assert_eq!(block.call.as_deref(), event["tool_call_id"].as_str());
            }
            "message_finished" => finished.push(mid.to_owned()),
            _ => {}
        }
    }
    for mid in replies.keys() {
        assert!(finished.contains(mid), "{mid} was never finished");
    }
    replies
}

/// Check the stored chat, its entries (`read`) and its display `rows`, against what a reader
/// has drawn. Answers how many replies had a place for thinking.
fn check_stored(replies: &Replies, read: &[Value], rows: &[Value]) -> usize {
    let mut thought = 0;
    let mut seen = 0;
    for row in rows.iter().filter(|row| row["row"]["role"] == "assistant") {
        let mid = row["mid"].as_str().unwrap();
        let entry = read.iter().find(|entry| entry["mid"] == mid).unwrap();
        let blocks = replies
            .get(mid)
            .unwrap_or_else(|| panic!("{mid} was never announced"));
        let place = |part: &Value| -> Option<u64> {
            let orders = entry["part_orders"].as_array();
            let orders = orders.unwrap_or_else(|| panic!("no orders: {entry}"));
            let own = orders.iter().find(|order| order["part"] == *part)?;
            own["order"].as_u64()
        };
        let mut last = None;
        for part in row["row"]["parts"].as_array().unwrap() {
            // A reader finds the thinking by its part. No stored part has its place.
            let at = match part["part"] == thinking::PART {
                true => {
                    assert_eq!(place(&part["part"]), None, "{entry}");
                    thought += 1;
                    let own = blocks
                        .iter()
                        .find(|(_, block)| block.part.as_deref() == Some(thinking::PART));
                    *own.unwrap().0
                }
                false => place(&part["part"]).unwrap_or_else(|| panic!("no place: {part}")),
            };
            assert!(
                last < Some(at),
                "{row} is stored in another order: {blocks:?}"
            );
            last = Some(at);
            let block = &blocks[&at];
            assert_eq!(part["type"], block.kind.as_str(), "{row}");
            if part["type"] == "tool_call" {
                assert_eq!(part["tool_call_id"].as_str(), block.call.as_deref());
            } else {
                // The agent starts a reply after a tool call with two line breaks live, and
                // stores it without them.
                assert_eq!(part["text"], block.words.trim(), "{row}");
            }
        }
        seen += 1;
    }
    assert_eq!(seen, replies.len());
    thought
}

/// The frames of `kind`, `control` or `display`, without what only an ordered reader gets.
fn without_order(frames: &[Value], kind: &str) -> Vec<Value> {
    frames
        .iter()
        .filter(|frame| frame["kind"] == kind && frame["event"]["type"] != "block_started")
        .map(|frame| {
            let mut frame = frame.clone();
            frame.as_object_mut().unwrap().remove("seq");
            // The runner's own notes about a send carry no event.
            if let Some(event) = frame.get_mut("event").and_then(Value::as_object_mut) {
                event.remove("order");
            }
            frame
        })
        .collect()
}

async fn follow(route: &mut Route, corr: u64, frames: &mut Vec<Value>, run: &Value) {
    timeout(Duration::from_secs(45), async {
        loop {
            let frame = body(route.receive().await, corr, FrameType::StreamData);
            let ended =
                frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == *run;
            frames.push(frame);
            if ended {
                break;
            }
        }
    })
    .await
    .expect("the feed never reported the run's end");
}

/// Two readers follow three turns, one with the order of the blocks and one without. The first
/// can draw each block once, where the stored reply has it. The second gets what it always got.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_ordered_feed_keeps_the_models_order() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let reader = as_module(&owner, READER);
    let session = reader.session_ref().unwrap();
    let mut plain = Route::bind(module.runner.clone(), &reader).await;
    let mut ordered = Route::bind(module.runner.clone(), &reader).await;
    let describe_request = request("role.describe", json!({}));
    let describe = plain
        .answer(2, &describe_request, FrameType::Response)
        .await;
    let plain_request = request("session.subscribe", json!({}));
    plain.request(3, &plain_request).await;
    plain_feed::listening(&module, &session).await;
    let ordered_request = request("session.subscribe", json!({"block_order": true}));
    ordered.request(4, &ordered_request).await;
    let listens = || {
        let states = module.runner.live_events.lock().unwrap();
        states[&session].ordered_subscribers() == 1
    };
    timeout(Duration::from_secs(5), async {
        while !listens() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the ordered subscription did not open");

    let mut planned = plan();
    planned["readers"] = json!([READER]);
    let (mut plain_frames, mut ordered_frames) = (Vec::new(), Vec::new());
    for (id, prompt) in PROMPTS {
        let run = module
            .start_run_planned(&owner, id, prompt, planned.clone())
            .await;
        follow(&mut ordered, 4, &mut ordered_frames, &run).await;
        follow(&mut plain, 3, &mut plain_frames, &run).await;
        let status = settle(&module.runner, &owner, &run, 45).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let quiet = Duration::from_millis(500);
    while let Ok(frame) = timeout(quiet, ordered.receive()).await {
        ordered_frames.push(body(frame, 4, FrameType::StreamData));
    }
    while let Ok(frame) = timeout(quiet, plain.receive()).await {
        plain_frames.push(body(frame, 3, FrameType::StreamData));
    }
    ordered.close().await;
    let read_request = request("session.read", json!({"include_display_facts": true}));
    let display_request = request("session.history", json!({"form": "display"}));
    let mut reads = Route::bind(module.runner.clone(), &reader).await;
    let read = reads.answer(5, &read_request, FrameType::Response).await;
    let display = reads.answer(6, &display_request, FrameType::Response).await;
    reads.close().await;
    plain.close().await;

    for (at, frame) in ordered_frames.iter().enumerate() {
        assert_eq!(frame["seq"], at + 1, "{frame}");
    }
    let replies = draw(&ordered_frames);
    let entries = read["result"]["messages"].as_array().unwrap();
    let rows = display["result"]["messages"].as_array().unwrap();
    let thought = check_stored(&replies, entries, rows);
    assert_eq!(thought, 2, "{replies:#?}");
    let kinds = |mid: &str| -> Vec<&str> {
        let blocks = replies[mid].values();
        blocks.map(|block| block.kind.as_str()).collect()
    };
    let first = |prompt: usize| {
        let mut asked = rows.iter().filter(|row| row["row"]["role"] == "user");
        let text = PROMPTS[prompt].1;
        let ordinal = asked.find(|row| row["row"]["text"] == text).unwrap()["ordinal"]
            .as_u64()
            .unwrap();
        let reply = rows.iter().find(|row| row["ordinal"] == ordinal + 1);
        reply.unwrap()["mid"].as_str().unwrap()
    };
    assert_eq!(kinds(first(0)), ["text", "tool_call"]);
    assert_eq!(kinds(first(1)), ["reasoning", "text", "tool_call"]);
    assert_eq!(kinds(first(2)), ["reasoning", "text", "tool_call"]);
    assert_eq!(module.runner.block_order_mismatches(), 0);
    assert_eq!(module.runner.block_order_display_end_timeouts(), 0);

    assert!(!json!(plain_frames).to_string().contains("block_started"));
    for kind in ["control", "display"] {
        assert_eq!(
            without_order(&plain_frames, kind),
            without_order(&ordered_frames, kind)
        );
    }
    let has_order = |frame: &Value| frame["event"].get("order").is_some();
    assert!(!plain_frames.iter().any(has_order));
    module.stop().await;

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_ORDERED_FEED") {
        write_samples(
            Path::new(&dir),
            README,
            &[
                ("role-describe", &describe_request, describe),
                ("ordered-subscribe", &ordered_request, json!(ordered_frames)),
                ("plain-subscribe", &plain_request, json!(plain_frames)),
                ("session-read-facts", &read_request, read),
                ("session-history-display", &display_request, display),
            ],
        );
    }
}

async fn poll_until(
    module: &Module,
    feed: &mut crate::runner::subscribe::Subscription,
    frames: &mut Vec<Value>,
    what: &str,
    done: impl Fn(&Value) -> bool,
) {
    timeout(Duration::from_secs(45), async {
        loop {
            let page = module.runner.poll_later(feed).await.unwrap();
            let found = page.iter().any(&done);
            frames.extend(page);
            if found {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the feed never had {what}: {frames:#?}"));
}

/// A reader that joins while the reply is being written gets its blocks and their words in
/// order, and then goes on as one that was there from the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_ordered_feed_takes_a_reader_in_the_middle_of_a_reply() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run(
            &owner,
            "held",
            "ANTIGRAVITY_HOLD_THOUGHT ANTIGRAVITY_HOLD please",
        )
        .await;
    rig.held().await;
    let words = |frame: &Value| frame["event"]["delta"] == "Held partial response.";
    let ask = json!({"block_order": true});
    let mut early = module.runner.subscribe(&owner, &ask).await.unwrap();
    let mut before = Vec::new();
    poll_until(&module, &mut early, &mut before, "the first words", words).await;
    let mut late = module.runner.subscribe(&owner, &ask).await.unwrap();
    let mut frames = Vec::new();
    poll_until(&module, &mut late, &mut frames, "the snapshot", words).await;
    let snapshot: Vec<_> = frames
        .iter()
        .filter(|frame| frame["kind"] == "display")
        .map(|frame| {
            let event = &frame["event"];
            (event["type"].as_str().unwrap(), event["order"].as_u64())
        })
        .collect();
    assert_eq!(
        snapshot,
        [
            ("display_reset", None),
            ("block_started", Some(0)),
            ("block_started", Some(1)),
            ("reasoning_delta", Some(0)),
            ("text_delta", Some(1)),
        ]
    );
    std::fs::write(rig.out.join("release"), "").unwrap();
    let ended = |frame: &Value| frame["event"]["type"] == "run_finished";
    poll_until(&module, &mut late, &mut frames, "the run's end", ended).await;
    settle(&module.runner, &owner, &run, 45).await;
    let all = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    let read = module.call(&owner, "session.read", all).await;
    let display = module
        .call(&owner, "session.history", json!({"form": "display"}))
        .await;
    let rows = |page: &Value| page["messages"].as_array().unwrap().clone();
    assert_eq!(
        check_stored(&draw(&frames), &rows(&read), &rows(&display)),
        1
    );
    module.stop().await;
}

/// The agent throws a reply away and asks again. A reader drops its blocks and draws those of
/// the next reply from the first place on, and nothing waits for the lost one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_ordered_feed_drops_a_reply_the_agent_threw_away() {
    let rig = Rig::new();
    let module = rig.start().await;
    let owner = rig.binding();
    let run = module
        .start_run(&owner, "again", "ANTIGRAVITY_THROWN_AWAY please")
        .await;
    let ask = json!({"block_order": true, "from": "start"});
    let mut feed = module.runner.subscribe(&owner, &ask).await.unwrap();
    let mut frames = Vec::new();
    let ended = |frame: &Value| frame["event"]["type"] == "run_finished";
    poll_until(&module, &mut feed, &mut frames, "the run's end", ended).await;
    let status = settle(&module.runner, &owner, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let resets = frames
        .iter()
        .filter(|frame| frame["event"]["type"] == "display_reset");
    assert_eq!(resets.count(), 1, "{frames:#?}");
    let all = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
    let read = module.call(&owner, "session.read", all).await;
    let display = module
        .call(&owner, "session.history", json!({"form": "display"}))
        .await;
    let rows = |page: &Value| page["messages"].as_array().unwrap().clone();
    check_stored(&draw(&frames), &rows(&read), &rows(&display));
    module.stop().await;
}
