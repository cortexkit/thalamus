use super::Rig;
use crate::claude_code::gateway::tests::{self as stand_in, Provider, Reply};
use crate::runner::{Binding, Runner};
use crate::tests::say_live;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const TEXT: [&str; 6] = ["A finch", " sang", " on", " the", " gate", " today."];
const REASONING: [&str; 4] = ["Think", " of", " a", " bird."];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Case {
    OpenCodeText,
    OpenCodeReasoning,
    PiOptIn,
    PiDefault,
}

pub(crate) fn prompt() -> Value {
    json!({"prompt": "Write a short sentence about a bird.", "send_id": "live-join-bird"})
}

async fn record_opencode(case: Case) {
    let model = stand_in::provider().await;
    let base = format!("http://{}/v1", model.authority);
    let rig = Rig::start_configured(
        "oc2-live-join",
        None,
        Default::default(),
        true,
        None,
        (None, None),
        |_, providers| providers["provider"]["claude"]["options"]["baseURL"] = json!(base),
    )
    .await;
    let binding = rig.binding("ses_live_join_bird");
    let mut send = prompt();
    send["model"] = json!({"provider": "claude", "model": "claude-sonnet-4-5"});
    send["plan"] = say_live::plan(&rig.provider);
    let sample = case
        .record(
            &rig.runner,
            &binding,
            &model,
            None,
            rig.turn(&binding, send),
        )
        .await;
    rig.shutdown().await;
    case.check(&sample);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_records_live_join_during_text() {
    record_opencode(Case::OpenCodeText).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_records_live_join_during_reasoning() {
    record_opencode(Case::OpenCodeReasoning).await;
}

impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::OpenCodeText => "opencode2-text",
            Self::OpenCodeReasoning => "opencode2-reasoning",
            Self::PiOptIn => "pi-live-ids",
            Self::PiDefault => "pi-default",
        }
    }

    fn harness(self) -> &'static str {
        match self {
            Self::OpenCodeText | Self::OpenCodeReasoning => "opencode2",
            Self::PiOptIn | Self::PiDefault => "pi",
        }
    }

    fn blocks(self) -> impl Iterator<Item = (&'static str, &'static [&'static str])> {
        (self == Self::OpenCodeReasoning)
            .then_some(("reasoning", REASONING.as_slice()))
            .into_iter()
            .chain(std::iter::once(("text", TEXT.as_slice())))
    }

    fn join_after(self) -> usize {
        if self == Self::OpenCodeReasoning {
            2
        } else {
            3
        }
    }

    /// Pause after each piece, so OpenCode cannot merge adjacent pieces before reporting them.
    fn answer(self, model: &Provider) -> Vec<Arc<tokio::sync::Notify>> {
        let mut events = vec![json!({"type":"message_start", "message": {
            "id":"msg_live_join_bird", "type":"message", "role":"assistant",
            "model":"claude-sonnet-4-5", "content":[], "stop_reason":null,
            "usage":{"input_tokens":10,"output_tokens":1}}})];
        let mut pauses = Vec::new();
        for (index, (kind, pieces)) in self.blocks().enumerate() {
            let reasoning = kind == "reasoning";
            let block = if reasoning {
                json!({"type":"thinking", "thinking":""})
            } else {
                json!({"type":"text", "text":""})
            };
            events
                .push(json!({"type":"content_block_start", "index":index, "content_block":block}));
            for piece in pieces {
                let delta = if reasoning {
                    json!({"type":"thinking_delta", "thinking":piece})
                } else {
                    json!({"type":"text_delta", "text":piece})
                };
                events.push(json!({"type":"content_block_delta", "index":index, "delta":delta}));
                pauses.push(events.len());
            }
            if reasoning {
                events.push(json!({"type":"content_block_delta", "index":index,
                    "delta":{"type":"signature_delta", "signature":"test-signature"}}));
            }
            events.push(json!({"type":"content_block_stop", "index":index}));
        }
        events.push(json!({"type":"message_delta", "usage":{"output_tokens":5},
            "delta":{"stop_reason":"end_turn", "stop_sequence":null}}));
        events.push(json!({"type":"message_stop"}));
        model.replies.lock().unwrap().push_back(Reply {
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
        // Text uses six holds; reasoning followed by text uses ten.
        match <[_; 6]>::try_from(pauses) {
            Ok(pauses) => model.hold_next_stream(pauses).into(),
            Err(pauses) => model
                .hold_next_stream(<[_; 10]>::try_from(pauses).unwrap())
                .into(),
        }
    }

    pub(crate) async fn record(
        self,
        runner: &Arc<Runner>,
        reader: &Binding,
        model: &Provider,
        journal: Option<&Path>,
        turn: impl Future<Output = Value>,
    ) -> Sample {
        // Pi's rig starts by importing an earlier turn. Record the page for the new
        // turn, not the seed turn's system prompt with the rig's working paths.
        let from = if journal.is_some() {
            read_page(runner, reader, 1).await["messages"]
                .as_array()
                .unwrap()
                .last()
                .map_or(1, |entry| entry["ordinal"].as_u64().unwrap() + 1)
        } else {
            1
        };
        let mut options = json!({"from":"live"});
        if self == Self::PiOptIn {
            options["live_ids"] = json!(true);
        }
        let mut from_start = Feed::open(runner, reader, &options, false).await;
        // A subscriber without live IDs cannot give the signal to release a Pi piece.
        let mut observer = if self == Self::PiDefault {
            Some(
                Feed::open(
                    runner,
                    reader,
                    &json!({"from":"live", "live_ids":true}),
                    false,
                )
                .await,
            )
        } else {
            None
        };
        let releases = self.answer(model);
        let follow = async {
            let mut joined = None;
            let pieces = self
                .blocks()
                .flat_map(|(kind, pieces)| pieces.iter().map(move |piece| (kind, *piece)));
            for (index, ((kind, piece), release)) in pieces.zip(releases).enumerate() {
                let delta_type = format!("{kind}_delta");
                observer
                    .as_mut()
                    .unwrap_or(&mut from_start)
                    .until(piece, |frame| {
                        frame["event"]["type"] == delta_type && frame["event"]["delta"] == piece
                    })
                    .await;
                if index + 1 == self.join_after() {
                    if let Some(journal) = journal {
                        assert!(
                            !std::fs::read_to_string(journal).unwrap().contains(TEXT[0]),
                            "Pi had already journaled the reply before the join"
                        );
                    }
                    joined = Some(Feed::open(runner, reader, &options, true).await);
                }
                release.notify_one();
            }
            joined.expect("opened the joining subscription")
        };
        let (status, mut joined) = tokio::join!(turn, follow);
        assert_eq!(status["state"], "completed", "{status}");
        assert_eq!(model.received.lock().unwrap().len(), 1, "one model request");

        let read = read_page(runner, reader, from).await;
        let reply = assistant(&read);
        let stored = |frame: &Value| {
            frame["runner_event"] == "message"
                && frame["event"]["type"] == "message_finished"
                && frame["mid"] == reply["mid"]
                && frame["ordinal"] == reply["ordinal"]
        };
        tokio::join!(
            joined.until("the stored reply", stored),
            from_start.until("the stored reply", stored),
        );
        // Save before asserting the text: a missing prefix is what the recording must show.
        let sample = Sample {
            frames: std::mem::take(&mut joined.seen),
            from_start_frames: std::mem::take(&mut from_start.seen),
            read,
        };
        sample.write(self);
        sample
    }

    pub(crate) fn check(self, sample: &Sample) {
        let reply = assistant(&sample.read);
        let content = match self.harness() {
            "pi" => &reply["message"]["message"]["content"],
            _ => &reply["message"]["content"],
        };
        let stored: Blocks = content
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(index, block)| {
                let kind = block["type"].as_str().unwrap();
                (
                    index as u64,
                    (kind.to_owned(), block["text"].as_str().unwrap().to_owned()),
                )
            })
            .collect();
        let expected: Blocks = self
            .blocks()
            .enumerate()
            .map(|(index, (kind, pieces))| (index as u64, (kind.to_owned(), pieces.concat())))
            .collect();
        let joined = shown(&sample.frames, &reply["mid"]);
        let from_start = shown(&sample.from_start_frames, &reply["mid"]);
        assert_eq!(
            stored, expected,
            "stored reply differs from what the model wrote"
        );
        if self == Self::PiDefault {
            // A plain Pi feed can get its text all at once once it has a durable mid.
            for (blocks, frames) in [
                (&joined, &sample.frames),
                (&from_start, &sample.from_start_frames),
            ] {
                assert!(
                    frames
                        .iter()
                        .all(|frame| frame["event"].get("live_id").is_none()),
                    "temporary reply id without opting in"
                );
                assert!(
                    blocks.is_empty() || *blocks == stored,
                    "incomplete stored catch-up: {blocks:?}"
                );
            }
        } else {
            assert_eq!(
                from_start, stored,
                "from-start subscriber did not see the stored reply"
            );
            assert_eq!(
                joined, from_start,
                "joining subscriber did not see the whole reply"
            );
        }
    }
}

async fn read_page(runner: &Runner, reader: &Binding, from: u64) -> Value {
    let request = json!({"method":"session.read", "params":{
        "from_ordinal":from, "include_display_facts":true}})
    .to_string();
    let page = runner
        .dispatch(reader, request.as_bytes())
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"));
    serde_json::from_str(&page).unwrap()
}

fn assistant(read: &Value) -> &Value {
    read["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|entry| entry["role"] == "assistant")
        .unwrap_or_else(|| panic!("no assistant reply on the read page: {read}"))
}

type Blocks = BTreeMap<u64, (String, String)>;

fn shown(frames: &[Value], mid: &Value) -> Blocks {
    let mut blocks = Blocks::new();
    let mut live_id = None;
    for frame in frames {
        let event = &frame["event"];
        let kind = match event["type"].as_str() {
            Some("display_gap") => panic!("subscriber lost frames: {frame}"),
            Some("display_reset") => {
                blocks.clear();
                live_id = None;
                continue;
            }
            Some("text_delta") => "text",
            Some("reasoning_delta") => "reasoning",
            _ => continue,
        };
        if let Some(id) = event["live_id"].as_str() {
            assert_eq!(
                id,
                *live_id.get_or_insert(id),
                "multiple live replies: {frame}"
            );
        } else {
            assert_eq!(&event["mid"], mid, "delta for a different reply: {frame}");
        }
        let part = event["part"].as_str().unwrap().parse().unwrap();
        let block = blocks
            .entry(part)
            .or_insert_with(|| (kind.to_owned(), String::new()));
        assert_eq!(block.0, kind, "one block changed type: {frame}");
        block.1.push_str(event["delta"].as_str().unwrap());
    }
    blocks
}

struct Feed {
    seen: Vec<Value>,
    frames: mpsc::UnboundedReceiver<Value>,
    task: tokio::task::JoinHandle<()>,
}

impl Feed {
    async fn open(
        runner: &Arc<Runner>,
        reader: &Binding,
        options: &Value,
        drain_attach: bool,
    ) -> Self {
        let mut subscription = runner.subscribe(reader, options).await.unwrap();
        let mut seen = Vec::new();
        if drain_attach {
            // Deliver the attach snapshot while the provider is still holding the next
            // piece. A missing snapshot must not prevent the rest of the recording.
            loop {
                let ready = runner.poll_later(&mut subscription).await.unwrap();
                if ready.is_empty() {
                    break;
                }
                seen.extend(ready);
            }
        }
        let runner = runner.clone();
        let (send, frames) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                for frame in runner.next_events(&mut subscription).await.unwrap() {
                    if send.send(frame).is_err() {
                        return;
                    }
                }
            }
        });
        Self { seen, frames, task }
    }

    async fn until(&mut self, what: &str, reached: impl Fn(&Value) -> bool) {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let frame = self.frames.recv().await.expect("subscription ended");
                let hit = reached(&frame);
                self.seen.push(frame);
                if hit {
                    return;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("did not receive {what:?}: {:#?}", self.seen));
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct Sample {
    frames: Vec<Value>,
    from_start_frames: Vec<Value>,
    read: Value,
}

impl Sample {
    fn write(&self, case: Case) {
        let Some(dir) = std::env::var_os("THALAMUS_LIVE_JOIN_SAMPLES") else {
            return;
        };
        let dir = Path::new(&dir);
        std::fs::create_dir_all(dir).unwrap();
        // The wire uses compact JSON for STREAM_DATA. Keep each complete body intact
        // on its own line so the bytes between the braces match that encoding.
        let bodies = |frames: &[Value]| {
            frames
                .iter()
                .map(|frame| format!("    {frame}"))
                .collect::<Vec<_>>()
                .join(",\n")
        };
        let content = format!(
            "{{\n  \"case\": {},\n  \"harness\": {},\n  \"frames\": [\n{}\n  ],\n  \"from_start_frames\": [\n{}\n  ],\n  \"read\": {}\n}}\n",
            json!(case.name()), json!(case.harness()), bodies(&self.frames),
            bodies(&self.from_start_frames), self.read,
        );
        std::fs::write(dir.join(format!("{}.json", case.name())), content).unwrap();
    }
}
