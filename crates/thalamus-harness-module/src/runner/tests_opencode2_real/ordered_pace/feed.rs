//! A slow stand-in model reply, followed by a plain and an ordered subscriber of the same
//! chat at once, and by a second ordered one that joins in the middle. Shared by the
//! OpenCode 2, Pi and Claude Code tests, so the three hosts are held to the same rules.

use crate::claude_code::gateway::tests::{Provider, Reply};
use crate::runner::{Binding, Runner};
use crate::tests::say_live;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How far apart the model sends its pieces. OpenCode 2 collects text for 100 ms, so
/// pieces closer together than that would reach the runner joined.
const PACE: Duration = Duration::from_millis(160);
/// How many pieces the model writes each text or reasoning block in.
const PIECES: usize = 20;
/// How much later than the plain subscriber an ordered one may get a piece.
const LATE: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Block {
    Reasoning,
    Text,
    Call,
}
use Block::{Call, Reasoning, Text};

/// One turn: the blocks of each reply the model gives in it.
pub(crate) struct Case {
    pub(crate) name: &'static str,
    pub(crate) replies: &'static [&'static [Block]],
}

pub(crate) const REASONING_THEN_TEXT: Case = Case {
    name: "reasoning_then_text",
    replies: &[&[Reasoning, Text]],
};
pub(crate) const REASONING_CALL_THEN_TEXT: Case = Case {
    name: "reasoning_call_then_text",
    replies: &[&[Reasoning, Call], &[Text]],
};
pub(crate) const CASES: [Case; 5] = [
    REASONING_THEN_TEXT,
    Case {
        name: "text_only",
        replies: &[&[Text]],
    },
    REASONING_CALL_THEN_TEXT,
    Case {
        name: "text_before_call",
        replies: &[&[Text, Call], &[Text]],
    },
    Case {
        name: "text_around_call",
        replies: &[&[Text, Call, Text], &[Text]],
    },
];

/// The pieces of text the model writes block `block` of reply `reply` in.
fn pieces(reply: usize, block: usize) -> impl Iterator<Item = String> {
    (0..PIECES).map(move |n| {
        let end = if n + 1 == PIECES { "." } else { " " };
        format!("{}{end}", marker(reply, block, n))
    })
}

fn marker(reply: usize, block: usize, piece: usize) -> String {
    format!("r{reply}b{block}w{piece:02}")
}

impl Case {
    /// The case's replies in Anthropic's stream format.
    pub(crate) fn anthropic(&self) -> Vec<Reply> {
        let replies = self.replies.iter().enumerate();
        replies
            .map(|(reply, blocks)| {
                let mut events = vec![json!({"type": "message_start", "message": {
                    "id": format!("msg_{}_{reply}", self.name), "type": "message",
                    "role": "assistant", "model": "claude-haiku-5-5", "content": [],
                    "stop_reason": null, "usage": {"input_tokens": 10, "output_tokens": 1}}})];
                for (index, block) in blocks.iter().enumerate() {
                    let start = match block {
                        Reasoning => json!({"type": "thinking", "thinking": ""}),
                        Text => json!({"type": "text", "text": ""}),
                        Call => json!({"type": "tool_use", "name": "say", "input": {},
                            "id": format!("toolu_{}_{reply}_{index}", self.name)}),
                    };
                    events.push(json!({"type": "content_block_start", "index": index,
                        "content_block": start}));
                    let mut deltas: Vec<Value> = match block {
                        Reasoning => pieces(reply, index)
                            .map(|text| json!({"type": "thinking_delta", "thinking": text}))
                            .collect(),
                        Text => pieces(reply, index)
                            .map(|text| json!({"type": "text_delta", "text": text}))
                            .collect(),
                        Call => {
                            let input = say_live::input().to_string();
                            let (first, second) = input.split_at(input.len() / 2);
                            [first, second]
                                .map(|part| json!({"type": "input_json_delta", "partial_json": part}))
                                .into()
                        }
                    };
                    if *block == Reasoning {
                        deltas.push(json!({"type": "signature_delta", "signature": "test-signature"}));
                    }
                    events.extend(deltas.into_iter().map(|delta| {
                        json!({"type": "content_block_delta", "index": index, "delta": delta})
                    }));
                    events.push(json!({"type": "content_block_stop", "index": index}));
                }
                let stop = if blocks.contains(&Call) { "tool_use" } else { "end_turn" };
                events.push(json!({"type": "message_delta", "usage": {"output_tokens": 5},
                    "delta": {"stop_reason": stop, "stop_sequence": null}}));
                events.push(json!({"type": "message_stop"}));
                event_stream(events.iter().map(|event| {
                    format!("event: {}\ndata: {event}\n\n", event["type"].as_str().unwrap())
                }))
            })
            .collect()
    }

    /// The case's replies in OpenAI's chat completions format, which has no blocks: it
    /// can't say that text after a tool call is a second text.
    pub(crate) fn chat_completions(&self) -> Vec<Reply> {
        let replies = self.replies.iter().enumerate();
        replies
            .map(|(reply, blocks)| {
                let mut deltas = Vec::new();
                for (index, block) in blocks.iter().enumerate() {
                    match block {
                        Reasoning => deltas.extend(
                            pieces(reply, index).map(|text| json!({"reasoning_content": text})),
                        ),
                        Text => {
                            deltas.extend(pieces(reply, index).map(|text| json!({"content": text})))
                        }
                        Call => deltas.push(json!({"tool_calls": [{"index": 0, "type": "function",
                            "id": format!("call_{}_{reply}", self.name),
                            "function": {"name": "say",
                                "arguments": say_live::input().to_string()}}]})),
                    }
                }
                let chunk = |delta: Value, finish: Value| {
                    let chunk = json!({"id": "chatcmpl-pace", "object": "chat.completion.chunk",
                        "created": 1, "model": "probe",
                        "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]});
                    format!("data: {chunk}\n\n")
                };
                let finish = if blocks.contains(&Call) {
                    "tool_calls"
                } else {
                    "stop"
                };
                let mut events: Vec<String> = deltas
                    .into_iter()
                    .map(|delta| chunk(delta, Value::Null))
                    .collect();
                events.push(chunk(json!({}), json!(finish)));
                events.push("data: [DONE]\n\n".into());
                event_stream(events)
            })
            .collect()
    }

    /// The text of the last block, from the piece a late subscriber joins at.
    fn join_at(&self) -> String {
        let reply = self.replies.len() - 1;
        let block = self.replies[reply].len() - 1;
        marker(reply, block, PIECES / 2)
    }

    /// What reply `reply` holds once it is stored, block by block.
    fn written(&self, reply: usize) -> Vec<(String, String)> {
        let blocks = self.replies[reply].iter().enumerate();
        blocks
            .map(|(index, block)| match block {
                Reasoning => ("reasoning".into(), pieces(reply, index).collect()),
                Text => ("text".into(), pieces(reply, index).collect()),
                Call => ("tool_call".into(), String::new()),
            })
            .collect()
    }
}

fn event_stream(events: impl IntoIterator<Item = String>) -> Reply {
    Reply {
        status: 200,
        headers: vec![("content-type", "text/event-stream".to_owned())],
        body: events.into_iter().collect::<String>().into_bytes(),
    }
}

type Frames = Vec<(Instant, Value)>;

/// One open subscription, and when each of its frames arrived.
struct Feed {
    opened: Instant,
    seen: Arc<Mutex<Frames>>,
    task: tokio::task::JoinHandle<()>,
}

impl Feed {
    async fn open(chat: &Chat<'_>, block_order: bool) -> Self {
        let mut params = json!({});
        if chat.live_ids {
            params["live_ids"] = json!(true);
        }
        if block_order {
            params["block_order"] = json!(true);
        }
        let runner = chat.runner.clone();
        let mut subscription = runner.subscribe(chat.reader, &params).await.unwrap();
        let opened = Instant::now();
        let seen: Arc<Mutex<Frames>> = Arc::default();
        let into = seen.clone();
        let task = tokio::spawn(async move {
            loop {
                let frames = runner.next_events(&mut subscription).await;
                let at = Instant::now();
                let (frames, ended) = match frames {
                    Ok(frames) => (frames, false),
                    Err(error) => (vec![json!({"feed_ended": error.to_string()})], true),
                };
                let mut seen = into.lock().unwrap();
                seen.extend(frames.into_iter().map(|frame| (at, frame)));
                if ended {
                    return;
                }
            }
        });
        Self { opened, seen, task }
    }

    fn frames(&self) -> Frames {
        self.seen.lock().unwrap().clone()
    }

    async fn until(&self, what: &str, done: impl Fn(&Frames) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(120);
        while !done(&self.seen.lock().unwrap()) {
            assert!(
                Instant::now() < deadline,
                "{what} never came: {:#?}",
                self.frames()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn until_run_finished(&self) {
        self.until("the run's end", |frames| {
            frames
                .iter()
                .any(|(_, frame)| frame["event"]["type"] == "run_finished")
        })
        .await;
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// One block as a subscriber was shown it: after each piece, when it came and how long
/// the block's text was then.
#[derive(Default)]
struct ShownBlock {
    kind: String,
    text: String,
    pieces: Vec<(Instant, usize)>,
}

/// The blocks of each reply a subscriber was shown, by message id and position.
type Shown = BTreeMap<String, BTreeMap<u64, ShownBlock>>;

/// Follow `frames` as a client does. An ordered client places words by `order`, and only
/// in a block that was announced; a plain one by `part`. What breaks that is added to
/// `problems`.
fn shown(
    frames: &Frames,
    ordered: bool,
    names: &HashMap<String, String>,
    problems: &mut Vec<String>,
) -> Shown {
    let mut shown = Shown::new();
    let mut finished = BTreeSet::new();
    for (at, frame) in frames {
        let event = &frame["event"];
        let kind = event["type"].as_str().unwrap_or_default();
        if kind == "display_gap" || frame.get("feed_ended").is_some() {
            problems.push(format!("the subscription lost its place: {frame}"));
        }
        if kind == "display_reset" {
            shown.retain(|mid, _| finished.contains(mid));
            continue;
        }
        let Some(id) = event["mid"].as_str().or(event["live_id"].as_str()) else {
            continue;
        };
        let id = names.get(id).map_or(id, String::as_str).to_owned();
        let words = match kind {
            "message_finished" => {
                finished.insert(id);
                continue;
            }
            "block_started" => {
                let blocks = shown.entry(id).or_default();
                let order = event["order"].as_u64().unwrap();
                if blocks
                    .last_key_value()
                    .is_some_and(|(last, _)| *last >= order)
                {
                    problems.push(format!("a block's position doesn't rise: {event}"));
                }
                blocks.entry(order).or_default().kind = event["kind"].as_str().unwrap().into();
                continue;
            }
            "text_delta" => "text",
            "reasoning_delta" => "reasoning",
            "tool_input_delta" => "tool_call",
            _ => continue,
        };
        let blocks = shown.entry(id).or_default();
        let position = if ordered {
            event["order"].as_u64().unwrap()
        } else {
            event["part"].as_str().unwrap().parse().unwrap()
        };
        if ordered
            && blocks
                .get(&position)
                .is_none_or(|block| block.kind != words)
        {
            problems.push(format!("words came before their block's start: {event}"));
        }
        let block = blocks.entry(position).or_default();
        block.kind = words.into();
        block.text.push_str(event["delta"].as_str().unwrap());
        block.pieces.push((*at, block.text.len()));
    }
    shown
}

/// How much later than `plain` the subscriber that saw `other` had each piece. A piece
/// from before that subscriber opened counts from its opening.
fn delays(
    plain: &BTreeMap<u64, ShownBlock>,
    other: Option<&BTreeMap<u64, ShownBlock>>,
    opened: Instant,
    problems: &mut Vec<String>,
) -> Vec<Duration> {
    let mut delays = Vec::new();
    for (position, block) in plain {
        let pieces = other
            .and_then(|blocks| blocks.get(position))
            .map_or(&[][..], |block| &block.pieces);
        for (at, length) in &block.pieces {
            match pieces.iter().find(|(_, shown)| shown >= length) {
                Some((late, _)) => {
                    delays.push(late.saturating_duration_since((*at).max(opened)));
                }
                None => problems.push(format!(
                    "a piece of block {position} never came: {:?}",
                    block.text.get(..*length)
                )),
            }
        }
    }
    delays
}

/// The chat a case runs in.
pub(crate) struct Chat<'a> {
    pub(crate) host: &'static str,
    pub(crate) runner: &'a Arc<Runner>,
    pub(crate) reader: &'a Binding,
    pub(crate) model: &'a Provider,
    /// Whether the host's words stream under a `live_id` until the reply is stored.
    pub(crate) live_ids: bool,
    /// Whether the host moves a reply's tool calls behind all of its text when it keeps
    /// the reply, as Claude Code does: its next model request already has them there.
    pub(crate) calls_last: bool,
}

impl Chat<'_> {
    /// Run `turn`, which the model answers with `replies` (`case` in the host's format),
    /// and answer every rule that didn't hold. Prints a line per ordered subscriber with
    /// how many pieces the plain one got, and the median and largest delay after it.
    pub(crate) async fn follow(
        &self,
        case: &Case,
        replies: Vec<Reply>,
        turn: impl std::future::Future<Output = Value>,
    ) -> Vec<String> {
        let mut problems = Vec::new();
        let asked = self.model.received.lock().unwrap().len();
        let mismatches = self.runner.block_order_mismatches();
        self.model.replies.lock().unwrap().extend(replies);
        *self.model.pace.lock().unwrap() = Some(PACE);
        let plain = Feed::open(self, false).await;
        let ordered = Feed::open(self, true).await;
        let join = async {
            let marker = case.join_at();
            plain
                .until("the middle of the last block", |frames| {
                    frames.iter().any(|(_, frame)| {
                        let delta = frame["event"]["delta"].as_str();
                        delta.is_some_and(|delta| delta.contains(&marker))
                    })
                })
                .await;
            Feed::open(self, true).await
        };
        let (status, joined) = tokio::join!(Box::pin(turn), join);
        assert_eq!(status["state"], "completed", "{}: {status}", case.name);
        for feed in [&plain, &ordered, &joined] {
            feed.until_run_finished().await;
        }
        assert_eq!(
            self.model.received.lock().unwrap().len() - asked,
            case.replies.len(),
            "{}: the model was asked for something else too",
            case.name
        );

        let frames = plain.frames();
        let names = frames
            .iter()
            .filter_map(|(_, frame)| {
                let event = &frame["event"];
                Some((
                    event["live_id"].as_str()?.to_owned(),
                    event["mid"].as_str()?.to_owned(),
                ))
            })
            .collect();
        let plain_shown = shown(&frames, false, &names, &mut problems);
        let ordered_shown = shown(&ordered.frames(), true, &names, &mut problems);
        let joined_shown = shown(&joined.frames(), true, &names, &mut problems);
        let mut mids: Vec<&String> = plain_shown.keys().collect();
        mids.sort_by_key(|mid| plain_shown[*mid].values().next().unwrap().pieces[0].0);
        assert_eq!(mids.len(), case.replies.len(), "{}: {frames:#?}", case.name);
        let history = self
            .call("session.history", json!({"form": "display", "limit": 100}))
            .await;
        let facts = json!({"from_ordinal": 1, "limit": 100, "include_display_facts": true});
        let read = self.call("session.read", facts).await;
        let mut moved = 0;

        let mut delays_ordered = Vec::new();
        for (reply, &mid) in mids.iter().enumerate() {
            let blocks = &plain_shown[mid];
            delays_ordered.extend(delays(
                blocks,
                ordered_shown.get(mid),
                ordered.opened,
                &mut problems,
            ));
            let empty = BTreeMap::new();
            let got = ordered_shown.get(mid).unwrap_or(&empty);
            let entries = read["messages"].as_array().unwrap();
            let entry = entries.iter().find(|entry| entry["mid"] == *mid).unwrap();
            moved += u64::from(self.check_stored(
                case,
                reply,
                stored(&history, mid),
                &entry["part_orders"],
                got,
                &mut problems,
            ));
            // The stream has to be slow for the delays to mean anything, and the first
            // piece has to come while most of it is still to come.
            let words = case.replies[reply].iter().filter(|block| **block != Call);
            let most = PIECES * words.count() * 3 / 4;
            let came = blocks.values().filter(|block| block.kind != "tool_call");
            if came.map(|block| block.pieces.len()).sum::<usize>() < most {
                problems.push(format!("reply {reply} didn't come piece by piece"));
            }
            let times = |shown: &BTreeMap<u64, ShownBlock>| -> Vec<Instant> {
                let pieces = shown.values().flat_map(|block| &block.pieces);
                pieces.map(|(at, _)| *at).collect()
            };
            let end = times(blocks).into_iter().max().unwrap();
            let ahead = times(got)
                .into_iter()
                .min()
                .map_or(Duration::ZERO, |first| end.saturating_duration_since(first));
            if ahead < PACE * most as u32 {
                problems.push(format!(
                    "reply {reply} started only {} ms before its last piece",
                    ahead.as_millis()
                ));
            }
        }
        let last = mids[mids.len() - 1];
        let delays_joined = delays(
            &plain_shown[last],
            joined_shown.get(last),
            joined.opened,
            &mut problems,
        );
        for (who, mut delays) in [("ordered", delays_ordered), ("joined", delays_joined)] {
            delays.sort();
            let ms = |delay: Option<&Duration>| delay.map_or(0.0, |d| d.as_secs_f64() * 1000.0);
            println!(
                "ORDERED_PACE {} {} {who} pieces={} median_ms={:.1} largest_ms={:.1}",
                self.host,
                case.name,
                delays.len(),
                ms(delays.get(delays.len() / 2)),
                ms(delays.last()),
            );
            let late = delays.iter().filter(|delay| **delay > LATE).count();
            if late > 0 {
                problems.push(format!(
                    "{who}: {late} of {} pieces came more than {LATE:?} after the plain ones, the last {:.0} ms",
                    delays.len(),
                    ms(delays.last())
                ));
            }
        }
        if self.runner.block_order_mismatches() - mismatches != moved {
            problems.push("a stored reply didn't match its announced blocks".into());
        }
        problems
            .into_iter()
            .map(|problem| format!("{} {}: {problem}", self.host, case.name))
            .collect()
    }

    /// Check that `reply` was shown as the model wrote it, and stored with the same blocks
    /// and the positions they were shown at. A reply whose call the host moved can't be
    /// stored with those positions, which must rise, so it has to be stored with none.
    /// Answers whether this is such a reply.
    fn check_stored(
        &self,
        case: &Case,
        reply: usize,
        stored: Vec<(String, String)>,
        orders: &Value,
        shown: &BTreeMap<u64, ShownBlock>,
        problems: &mut Vec<String>,
    ) -> bool {
        let written = case.written(reply);
        // A tool call's arguments stream as the model wrote them, and are stored parsed.
        let blocks: Vec<(String, String)> = shown
            .values()
            .map(|block| match block.kind.as_str() {
                "tool_call" => (block.kind.clone(), String::new()),
                _ => (block.kind.clone(), block.text.clone()),
            })
            .collect();
        if blocks != written {
            problems.push(format!("reply {reply} was shown as {blocks:?}"));
        }
        let mut kept = written.clone();
        if self.calls_last {
            kept.sort_by_key(|(kind, _)| kind == "tool_call");
        }
        let moved = kept != written;
        if stored != kept {
            problems.push(format!("reply {reply} is stored as {stored:?}"));
        }
        let orders = orders.as_array().map_or(Vec::new(), |orders| {
            let orders = orders.iter().map(|part| part["order"].as_u64().unwrap());
            orders.collect::<Vec<_>>()
        });
        let positions = shown.keys().copied().filter(|_| !moved);
        if orders != positions.collect::<Vec<_>>() {
            problems.push(format!("reply {reply} is stored at positions {orders:?}"));
        }
        moved
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        let body = json!({"method": method, "params": params}).to_string();
        let page = self
            .runner
            .dispatch(self.reader, body.as_bytes())
            .await
            .unwrap_or_else(|refusal| panic!("{method} refused: {refusal:?}"));
        serde_json::from_str(&page).unwrap()
    }
}

/// The blocks of stored message `mid`: each one's kind and, but for a call, its text.
fn stored(history: &Value, mid: &str) -> Vec<(String, String)> {
    let rows = history["messages"].as_array().unwrap();
    rows.iter()
        .filter(|row| row["mid"] == mid)
        .flat_map(|row| row["row"]["parts"].as_array().unwrap())
        .filter_map(|part| match part["type"].as_str()? {
            "tool_call" => Some(("tool_call".into(), String::new())),
            kind @ ("text" | "reasoning") => {
                Some((kind.into(), part["text"].as_str().unwrap().into()))
            }
            _ => None,
        })
        .collect()
}
