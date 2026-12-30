use super::*;
use crate::claude_code::gateway::{render::render, AdmittedRun, LaunchSecret};
use crate::claude_code::journal::Journal;
use crate::neutral::plan::{host_plan, HostPlan};
use async_trait::async_trait;
use cortexkit_role_compaction::part::{
    Opaque, OutputFormat, Part, PartBody, Seal, ToolPart, ToolStatus,
};
use cortexkit_role_compaction::read::{Entry, Role};
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;

/// A stand-in for the module's side of the gateway: the session's history, by message
/// hash, the messages a marker put back, and the step's plan.
#[derive(Default)]
struct Host {
    known: Mutex<HashMap<String, KnownMessage>>,
    /// Messages the history learns of only once this much time has passed since the
    /// stand-in was made, by hash.
    late: Mutex<HashMap<String, Duration>>,
    made: Mutex<Option<Instant>>,
    /// The marker the runner asked for, and the messages it puts back.
    marker: Mutex<Option<(WrittenMarker, Vec<Vec<u8>>)>>,
    /// The messages the marker puts back from the first step on, when a view with another cut
    /// applies at it.
    marker_after_step: Mutex<Option<Vec<Vec<u8>>>>,
    /// The step's answer; `None` answers no compaction provider.
    step: Mutex<Option<Result<HostPlan, String>>>,
    /// The render epoch the step answers its plan under; 1 when unset.
    epoch: Mutex<Option<u32>>,
    /// Every render failure the gateway reported: the view version, entry and part.
    failed: Mutex<Vec<(u64, String, String)>>,
    /// The plan the step answers once a render failure is reported, as the runner's
    /// fallback serves it; none leaves the view as it is.
    after_failure: Mutex<Option<HostPlan>>,
    /// Every step the gateway refused itself: its code and why.
    refused: Mutex<Vec<(String, String)>>,
    /// How many times the history was asked.
    asked: Mutex<usize>,
    /// The messages that hold several of the chat's, each with their numbers of blocks.
    pieces: Mutex<HashMap<String, Vec<usize>>>,
    /// The hashes of the messages the host proves hold Claude Code's resume merge.
    resume_merged: Mutex<Vec<String>>,
}

impl Host {
    fn knows(&self, raw: &[u8], message: KnownMessage) {
        self.known.lock().unwrap().insert(hash(raw), message);
    }
}

fn hash(raw: &[u8]) -> String {
    message_hash(&serde_json::from_slice::<Value>(raw).unwrap())
}

#[async_trait]
impl GatewaySessions for Host {
    fn session(&self, _claude_session_id: &str) -> Option<HostedSession> {
        None
    }

    fn admitted_run(&self, _: &str) -> Result<Option<AdmittedRun>, &'static str> {
        Ok(Some(AdmittedRun::default()))
    }

    async fn account_for(
        &self,
        _session_ref: &str,
        _provider: &str,
        _model: &str,
        _hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        crate::routing::Admission::NoRouter
    }

    async fn main_account_for(
        &self,
        session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: u64,
    ) -> crate::routing::Admission {
        self.account_for(session_ref, provider, model, hold_wait_max_s)
            .await
    }

    async fn spend_gate(
        &self,
        _session_ref: &str,
        _run_id: &str,
        _messages_digest: &str,
        _credential_id: Option<&str>,
    ) -> crate::claude_code::spend_gate::Answer {
        crate::claude_code::spend_gate::Answer::Forward { step_token: None }
    }

    fn spend_paused(&self, _session_ref: &str) {}

    async fn route_account(&self, _session_ref: &str, _request: Value) -> Value {
        Value::Null
    }

    async fn known_messages(
        &self,
        _session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<KnownMessage>>, String> {
        *self.asked.lock().unwrap() += 1;
        let made = *self.made.lock().unwrap().get_or_insert_with(Instant::now);
        let known = self.known.lock().unwrap();
        let late = self.late.lock().unwrap();
        Ok(hashes
            .iter()
            .map(|hash| {
                let ready = late.get(hash).is_none_or(|after| made.elapsed() >= *after);
                known.get(hash).filter(|_| ready).cloned()
            })
            .collect())
    }

    async fn moved_pieces(
        &self,
        _session_ref: &str,
        hashes: &[String],
    ) -> Result<Vec<Option<Vec<usize>>>, String> {
        let pieces = self.pieces.lock().unwrap();
        Ok(hashes
            .iter()
            .map(|hash| pieces.get(hash).cloned())
            .collect())
    }

    async fn marker_messages(
        &self,
        _session_ref: &str,
        marker: &WrittenMarker,
    ) -> Result<Vec<Vec<u8>>, String> {
        match &*self.marker.lock().unwrap() {
            Some((asked, messages)) if asked == marker => Ok(messages.clone()),
            _ => Err(format!("the runner never asked for marker {}", marker.id)),
        }
    }

    async fn compaction_step(
        &self,
        _session_ref: &str,
        _at_ms: u64,
        _thinking: crate::runner::ThinkingMode,
        _account: Option<&str>,
    ) -> Result<Option<super::super::StepAnswer>, String> {
        if let Some(messages) = self.marker_after_step.lock().unwrap().take() {
            self.marker.lock().unwrap().as_mut().unwrap().1 = messages;
        }
        let epoch = self.epoch.lock().unwrap().unwrap_or(1);
        self.step.lock().unwrap().clone().transpose().map(|plan| {
            plan.map(|plan| super::super::StepAnswer {
                plan,
                render_epoch: epoch,
                view_version: Some(1),
                history: None,
                cache_expired: false,
            })
        })
    }

    async fn render_failed(
        &self,
        _session_ref: &str,
        view_version: u64,
        mid: &str,
        part: &str,
    ) -> bool {
        self.failed
            .lock()
            .unwrap()
            .push((view_version, mid.to_owned(), part.to_owned()));
        match self.after_failure.lock().unwrap().take() {
            Some(plan) => {
                *self.step.lock().unwrap() = Some(Ok(plan));
                true
            }
            None => false,
        }
    }

    async fn compaction_refused(&self, _session_ref: &str, code: &str, why: &str) {
        self.refused
            .lock()
            .unwrap()
            .push((code.to_owned(), why.to_owned()));
    }

    async fn resume_merge(&self, _session_ref: &str, hash: &str, _last: bool) -> bool {
        self.resume_merged
            .lock()
            .unwrap()
            .iter()
            .any(|merged| merged == hash)
    }
}

fn hosted() -> HostedSession {
    HostedSession {
        session_ref: "ses_ref_1".to_owned(),
        launch_secret: LaunchSecret::generate(),
        image_notes: None,
        continuations_out: false,
        resume_continuations_out: false,
    }
}

const PLAN_TEXT: &str = "You are the plan runner.";

fn rendering() -> Rendering {
    Rendering {
        plan_text: PLAN_TEXT.to_owned(),
        plan_text_from: "the test",
        claude_version: None,
        system: PLAN_TEXT.to_owned(),
        tools: Vec::new(),
        notes: Vec::new(),
        sends: Vec::new(),
        answers: Vec::new(),
        max_tokens: None,
        generation: None,
        effort_keeps_cache: false,
        media_limits: None,
        cache_ttl: None,
        account: None,
    }
}

/// A main-thread request as Claude Code 2.1.318 writes one, holding `messages`, with the
/// billing header's suffix `suffix`.
fn request(suffix: &str, messages: &[&str]) -> String {
    format!(
        concat!(
            r#"{{"model":"claude-haiku-5-5","messages":[{}],"#,
            r#""system":[{{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.318.{}; cc_entrypoint=sdk-cli;"}},"#,
            r#"{{"type":"text","text":"{}","cache_control":{{"type":"ephemeral"}}}}],"#,
            r#""tools":[{{"name":"mcp__thalamus__echo","description":"Echo the given text back.","input_schema":{{"type":"object"}},"cache_control":{{"type":"ephemeral"}}}}],"#,
            r#""max_tokens":32000}}"#
        ),
        messages.join(","),
        suffix,
        PLAN_TEXT
    )
}

/// The request as the gateway sends it: its messages from the compaction view, then its
/// plan text, as `serve` renders a request of a session that compacts.
async fn sent(host: &Host, body: &str) -> Result<Option<String>, Refused> {
    sent_as(host, &hosted(), body).await
}

/// [`sent`], for the session `session`.
async fn sent_as(
    host: &Host,
    session: &HostedSession,
    body: &str,
) -> Result<Option<String>, Refused> {
    let Some(compacted) = messages(host, session, body.as_bytes(), &rendering()).await? else {
        return Ok(None);
    };
    let top = Rendering {
        notes: Vec::new(),
        sends: Vec::new(),
        ..rendering()
    };
    let rendered = render(&compacted.body, &Value::Null, &top).unwrap();
    let text = String::from_utf8(rendered.body).unwrap();
    super::super::outbound::check(text.as_bytes()).unwrap();
    Ok(Some(text))
}

/// The marker text the runner writes for `id`.
fn marker(id: &str, checkpoint: u64) -> WrittenMarker {
    WrittenMarker {
        id: id.to_owned(),
        checkpoint,
    }
}

/// A block holding `text` as Claude Code writes one, its JSON written out.
fn text_block(text: &str) -> String {
    json!({"type": "text", "text": text}).to_string()
}

/// The first message Claude Code 2.1.318 sends after `/compact <marker>`: the marker and
/// the command's three records merged with the next prompt's blocks `next`.
fn merged(marker: &WrittenMarker, next: &[String]) -> String {
    let text = marker_text(marker);
    let follows = next
        .first()
        .is_some_and(|block| block.contains(r#""type":"text""#));
    let mut blocks = vec![
        text_block(&format!("{text}\n")),
        text_block(&format!("{CAVEAT_RECORD}\n")),
        text_block(&format!("{}\n", command_record(&text))),
        text_block(&format!(
            "{COMPACTED_RECORD}{}",
            if follows { "\n" } else { "" }
        )),
    ];
    blocks.extend(next.iter().cloned());
    format!(r#"{{"role":"user","content":[{}]}}"#, blocks.join(","))
}

/// The marker and its records come out of the first message exactly as Claude Code
/// merges them, the next prompt's blocks left as they were, whatever the prompt starts
/// with; a message that doesn't start with a marker is left alone.
#[test]
fn a_marker_and_its_three_records_come_out_of_the_first_message() {
    let m1 = marker("m1", 4);
    let prompt = r#"{"type":"text","text":"next","cache_control":{"type":"ephemeral"}}"#;
    let taken = taken_marker(merged(&m1, &[prompt.to_owned()]).as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(taken.marker, m1);
    assert_eq!(
        String::from_utf8(taken.rest.unwrap()).unwrap(),
        format!(r#"{{"role":"user","content":[{prompt}]}}"#)
    );
    // A prompt of an image alone: the output record gains no line feed.
    let image =
        r#"{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA"}}"#;
    let taken = taken_marker(merged(&m1, &[image.to_owned()]).as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(
        String::from_utf8(taken.rest.unwrap()).unwrap(),
        format!(r#"{{"role":"user","content":[{image}]}}"#)
    );
    // Nothing after the records.
    let taken = taken_marker(merged(&m1, &[]).as_bytes()).unwrap().unwrap();
    assert_eq!(taken.rest, None);
    for other in [
        r#"{"role":"user","content":"a prompt"}"#,
        r#"{"role":"assistant","content":[{"type":"text","text":"<thalamus-marker id=\"m1\" checkpoint=\"4\"/>\n"}]}"#,
        r#"{"role":"user","content":[{"type":"image","source":{}},{"type":"text","text":"x"}]}"#,
    ] {
        assert_eq!(taken_marker(other.as_bytes()).unwrap(), None, "{other}");
    }
}

/// Anything but the exact shape refuses: a marker the runner doesn't write, one without
/// its line feed, the output record without the space Claude Code writes after
/// `Compacted`, a command naming another marker, a record missing or extra spacing.
#[test]
fn a_marker_in_any_other_shape_refuses() {
    let m1 = marker("m1", 4);
    let good = merged(&m1, &[text_block("next")]);
    let cases = [
        good.replacen(r#"checkpoint=\"4\"/>\n""#, r#"checkpoint=\"04\"/>\n""#, 2),
        good.replacen(r#"checkpoint=\"4\"/>\n""#, r#"checkpoint=\"4\"/>""#, 1),
        good.replace("Compacted </local", "Compacted</local"),
        good.replace(
            r#"<command-args><thalamus-marker id=\"m1\""#,
            r#"<command-args><thalamus-marker id=\"m2\""#,
        ),
        good.replace("\\n            <command-message>", "\\n<command-message>"),
        good.replace(
            &format!("{},", text_block(&format!("{CAVEAT_RECORD}\n"))),
            "",
        ),
        good.replace(
            r#"{"text":"<local-command-caveat>"#,
            r#"{"citations":[],"text":"<local-command-caveat>"#,
        ),
        r#"{"role":"user","content":"<thalamus-marker id=\"m1\" checkpoint=\"4\"/>"}"#.to_owned(),
    ];
    for case in cases {
        assert_ne!(case, good);
        let refused = taken_marker(case.as_bytes()).unwrap_err();
        assert!(
            refused.contains("starts with a compaction marker"),
            "{refused}"
        );
    }
}

/// The parts of `raw` a history that maps Claude Code's messages the way these tests
/// assume numbers: each block by its position, a call by its `tool_use` id, a result and
/// an empty text as no part.
fn parts_of(message: &Value) -> Vec<Option<String>> {
    let blocks = match &message["content"] {
        Value::String(_) => vec![json!({"type": "text", "text": message["content"]})],
        Value::Array(blocks) => blocks.clone(),
        _ => Vec::new(),
    };
    blocks
        .iter()
        .enumerate()
        .map(|(at, block)| match block["type"].as_str() {
            Some("tool_result") => None,
            Some("tool_use") => block["id"].as_str().map(str::to_owned),
            Some("text") if block["text"] == "" => None,
            _ => Some(at.to_string()),
        })
        .collect()
}

/// The contract entries of `messages` (each its entry id and its message as the session's
/// history serves it), mapped as [`parts_of`] numbers them: a call takes the result in
/// the next message as its output, its text items joined by line feeds.
fn entries_of(messages: &[(String, Value)]) -> Vec<Entry> {
    let blocks = |message: &Value| match &message["content"] {
        Value::String(text) => vec![json!({"type": "text", "text": text})],
        Value::Array(blocks) => blocks.clone(),
        _ => Vec::new(),
    };
    let mut entries: Vec<Entry> = messages
        .iter()
        .enumerate()
        .map(|(at, (mid, message))| {
            let role = match message["role"].as_str() {
                Some("assistant") => Role::Assistant,
                Some("system") => Role::System,
                _ => Role::User,
            };
            let next = messages
                .get(at + 1)
                .map(|(_, next)| blocks(next))
                .unwrap_or_default();
            let ids = parts_of(message);
            let parts = blocks(message)
                .iter()
                .zip(ids)
                .filter_map(|(block, id)| {
                    let id = id?;
                    let body = match block["type"].as_str().unwrap_or_default() {
                        "text" => {
                            let text = block["text"].as_str().unwrap_or_default();
                            PartBody::Text {
                                text: if role == Role::Assistant {
                                    crate::neutral::reply_text::Cleaning::EverySign
                                        .clean(text)
                                        .into()
                                } else {
                                    text.into()
                                },
                            }
                        }
                        "thinking" => {
                            let text = block["thinking"].as_str().unwrap_or_default();
                            return Some(
                                Part::new(
                                    id,
                                    PartBody::Reasoning {
                                        text: Some(text.into()),
                                        text_bytes: Some(text.len() as u64),
                                    },
                                )
                                .with_seal(Seal::Signed),
                            );
                        }
                        "tool_use" => {
                            let result = next.iter().find(|result| {
                                result["type"] == "tool_result"
                                    && result["tool_use_id"] == block["id"]
                            });
                            let output = result.map(|result| match &result["content"] {
                                Value::String(text) => text.clone(),
                                Value::Array(items) => items
                                    .iter()
                                    .filter_map(|item| item["text"].as_str())
                                    .collect::<Vec<_>>()
                                    .join("\n"),
                                _ => String::new(),
                            });
                            let status = if result.is_some() {
                                ToolStatus::Completed
                            } else {
                                ToolStatus::Running
                            };
                            let mut tool = ToolPart::new(
                                id.clone(),
                                block["name"].as_str().unwrap_or_default(),
                                block["input"].clone(),
                                status,
                            )
                            .with_output_format(OutputFormat::Text);
                            if let Some(output) = output {
                                tool = tool
                                    .with_output_bytes(output.len() as u64)
                                    .with_output(output);
                            }
                            PartBody::Tool(tool)
                        }
                        other => PartBody::Opaque(Opaque::new(format!("anthropic.{other}"))),
                    };
                    Some(Part::new(id, body))
                })
                .collect();
            Entry::new(at as u64 + 1, mid, role, 1_000 + at as u64, parts)
        })
        .collect();
    crate::neutral::number(0, &mut entries);
    entries
}

fn unbound() -> cortexkit_role_compaction::rules::ProviderRules {
    cortexkit_role_compaction::rules::ProviderRules::new(
        cortexkit_role_compaction::rules::SignedParts::None,
        cortexkit_role_compaction::rules::EditCost::Suffix,
    )
}

/// A view cutting through `through` behind a summary head, with `drops` (message, part).
fn view(through: &str, drops: &[(&str, &str)]) -> View {
    let mut edits = vec![
        Edit::new(
            1,
            EditOp::Cut {
                through: through.into(),
            },
        ),
        Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new("head", Role::User, vec!["what came before".into()]),
            },
        ),
    ];
    edits.extend(drops.iter().map(|(mid, part)| {
        Edit::new(
            1,
            EditOp::Drop {
                mid: (*mid).into(),
                part: Some((*part).into()),
            },
        )
    }));
    View::seal(1, edits)
}

fn plan_of(entries: &[Entry], view: &View) -> HostPlan {
    host_plan(
        entries,
        Some(view),
        crate::neutral::reply_text::PLAN_VERSION,
        None,
        &unbound(),
        None,
    )
    .unwrap()
}

/// The texts the model sees in `body`'s messages, one list per message the view library
/// would render: each text block's text, a result's text (its text items joined by line
/// feeds) counted with the answer holding its call. System messages and messages showing
/// no text are left out, as the library renders no text for them.
fn shown(body: &str) -> Vec<Vec<String>> {
    let value: Value = serde_json::from_str(body).unwrap();
    let mut shown: Vec<(String, Vec<String>)> = Vec::new();
    for message in value["messages"].as_array().unwrap() {
        let role = message["role"].as_str().unwrap().to_owned();
        if role == "system" {
            continue;
        }
        let blocks = match &message["content"] {
            Value::String(text) => vec![json!({"type": "text", "text": text})],
            Value::Array(blocks) => blocks.clone(),
            _ => Vec::new(),
        };
        let mut own = Vec::new();
        for block in &blocks {
            match block["type"].as_str() {
                Some("text") => own.push(block["text"].as_str().unwrap().to_owned()),
                Some("tool_result") => {
                    let text = match &block["content"] {
                        Value::String(text) => text.clone(),
                        Value::Array(items) => items
                            .iter()
                            .filter_map(|item| item["text"].as_str())
                            .collect::<Vec<_>>()
                            .join("\n"),
                        _ => String::new(),
                    };
                    let answer = shown
                        .iter_mut()
                        .rev()
                        .find(|(role, _)| role == "assistant")
                        .expect("a result follows its answer");
                    answer.1.push(text);
                }
                _ => {}
            }
        }
        shown.push((role, own));
    }
    shown
        .into_iter()
        .map(|(_, texts)| texts)
        .filter(|texts| !texts.is_empty())
        .collect()
}

/// What the view library renders for `entries` under `view`: each message's texts.
fn expected(entries: &[Entry], view: &View) -> Vec<Vec<String>> {
    cortexkit_compaction_view::render::apply(entries, view)
        .unwrap()
        .iter()
        .map(|message| {
            message
                .parts
                .iter()
                .filter_map(|part| message.wire_text(part))
                .collect::<Vec<String>>()
        })
        .filter(|texts| !texts.is_empty())
        .collect()
}

const SESSION: &str = include_str!("../../fixtures/session-2.1.318.jsonl");
const WIRE: &str = include_str!("../../fixtures/wire-2.1.318.json");

/// The session file as it stood when Claude Code had sent request `k` of the capture: up
/// to and with that request's journal line.
fn session_at(k: usize) -> String {
    let mut seen = 0;
    let mut out = String::new();
    for line in SESSION.lines() {
        out.push_str(line);
        out.push('\n');
        if line.contains(r#""type":"api-request""#) {
            if seen == k {
                return out;
            }
            seen += 1;
        }
    }
    panic!("the capture holds no request {k}")
}

/// A stand-in whose history is a fresh read of the captured session file as it stood at
/// request `k`, and whose step plans `view` over it. Answers the entries it read.
fn read_at(k: usize, view: &View) -> (Host, Vec<Entry>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("session.jsonl");
    std::fs::write(&path, session_at(k)).unwrap();
    let mut journal = Journal::new(&path);
    journal.refresh().unwrap();
    let refs = journal.entries(false).unwrap();
    let mids: Vec<&str> = refs.iter().map(|entry| entry.mid.as_str()).collect();
    let bodies = journal.bodies(&mids).unwrap();
    let messages: Vec<(String, Value)> = refs
        .iter()
        .map(|entry| (entry.mid.clone(), bodies[&entry.mid].clone()))
        .collect();
    let entries = entries_of(&messages);
    let host = Host::default();
    for (at, (entry, (mid, body))) in refs.iter().zip(&messages).enumerate() {
        let known = KnownMessage {
            mid: mid.clone(),
            ordinal: at as u64 + 1,
            parts: parts_of(body),
        };
        let earlier = host
            .known
            .lock()
            .unwrap()
            .insert(entry.body_hash.clone(), known);
        assert!(earlier.is_none(), "the capture repeats a message");
    }
    *host.step.lock().unwrap() = Some(Ok(plan_of(&entries, view)));
    (host, entries)
}

/// Request `k` of the capture, as Claude Code sent it.
fn captured(k: usize) -> String {
    let wire: Vec<Vec<Value>> = serde_json::from_str(WIRE).unwrap();
    let messages: Vec<String> = wire[k].iter().map(Value::to_string).collect();
    let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
    request("317", &messages)
}

/// The view each captured request is rendered under in [`every_request_shows_what_the_view_library_renders_over_a_fresh_journal_read`]:
/// none before the turn it cuts through has ended, then a cut through that turn's answer,
/// and once the next turn's answer exists, that answer's text dropped.
fn view_at(k: usize) -> View {
    match k {
        0 | 1 => View::seal(1, Vec::new()),
        2 => view("msg_standin_0002", &[]),
        _ => view("msg_standin_0002", &[("msg_standin_0003", "0")]),
    }
}

/// Lockstep: every request of a captured Claude Code session, rendered by the gateway
/// from the step's plan, shows the model exactly what the view library renders for the
/// same plan's view over a fresh read of the session file at that request: the same
/// messages, texts, numbers and results in the same order.
#[tokio::test]
async fn every_request_shows_what_the_view_library_renders_over_a_fresh_journal_read() {
    for k in 0..6 {
        let view = view_at(k);
        let (host, entries) = read_at(k, &view);
        let sent = sent(&host, &captured(k)).await.unwrap().unwrap();
        assert_eq!(shown(&sent), expected(&entries, &view), "request {k}");
    }
}

/// The messages of `body` without any cache marker, each written as the history reads it.
fn unmarked(body: &str) -> Vec<String> {
    let value: Value = serde_json::from_str(body).unwrap();
    let (_, items) = split(body.as_bytes()).unwrap();
    assert_eq!(items.len(), value["messages"].as_array().unwrap().len());
    items
        .into_iter()
        .map(|item| {
            let message = Message::parse(item).unwrap();
            let blocks: Vec<Vec<u8>> = message
                .blocks
                .iter()
                .map(|block| anthropic::without_cache_marker(block).unwrap())
                .collect();
            String::from_utf8(message.with_blocks(&blocks).unwrap()).unwrap()
        })
        .collect()
}

/// The request's bytes up to and with the first cache marker on its messages: the prefix
/// the provider's cache holds at the end of the settled part.
fn settled_prefix(body: &str) -> &str {
    let messages = body.find(r#""messages":["#).unwrap();
    let marker = messages + body[messages..].find(r#""cache_control""#).unwrap();
    let end = marker + body[marker..].find('}').unwrap() + 1;
    &body[..end]
}

/// Lockstep: under one view, each request's messages are the earlier request's, byte for
/// byte, but for the newest one, which Claude Code itself writes again (merged with what
/// follows it, or no longer as the request's last); within one run the bytes up to the
/// settled part's cache marker don't change at all.
#[tokio::test]
async fn under_one_view_each_request_keeps_the_earlier_ones_bytes() {
    let view = view("msg_standin_0002", &[]);
    let mut rendered = Vec::new();
    for k in 2..6 {
        let (host, _) = read_at(k, &view);
        rendered.push(sent(&host, &captured(k)).await.unwrap().unwrap());
    }
    for pair in rendered.windows(2) {
        let (earlier, later) = (unmarked(&pair[0]), unmarked(&pair[1]));
        let kept = earlier.len() - 1;
        assert!(later.len() > kept);
        assert_eq!(earlier[..kept], later[..kept]);
    }
    // Requests 2 and 3 are one run: its prompt, then its tool's result.
    assert_eq!(settled_prefix(&rendered[0]), settled_prefix(&rendered[1]));
    assert!(settled_prefix(&rendered[0]).ends_with(
        r#"{"role":"user","content":[{"type":"text","text":"what came before","cache_control":{"type":"ephemeral"}"#
    ));
}

/// The messages of a short session, as Claude Code sends each when it isn't a request's
/// last: two tool-free turns and a tool turn before them, then the turns after a marker.
mod session {
    pub const P1: &str = r#"{"role":"user","content":"[[script:tt-echo]] call echo please"}"#;
    pub const S: &str = r#"{"role":"system","content":[],"output_config":{"effort":"medium"}}"#;
    pub const A1: &str = r#"{"role":"assistant","content":[{"type":"text","text":"Calling echo."},{"type":"tool_use","id":"toolu_1","name":"mcp__thalamus__echo","input":{"text":"hi"}}]}"#;
    pub const R1: &str = r#"{"role":"user","content":[{"tool_use_id":"toolu_1","type":"tool_result","content":[{"type":"text","text":"echo: hi"}]}]}"#;
    pub const A1B: &str =
        r#"{"role":"assistant","content":[{"type":"text","text":"Echo said hi."}]}"#;
    pub const P2: &str = r#"{"role":"user","content":"[[script:plain]] answer plainly"}"#;
    pub const A2: &str =
        r#"{"role":"assistant","content":[{"type":"text","text":"Plain answer."}]}"#;
    pub const P3: &str =
        r#"{"role":"user","content":"[[script:plain]] first prompt after the marker"}"#;
    pub const A3: &str =
        r#"{"role":"assistant","content":[{"type":"text","text":"Another answer."}]}"#;
    pub const P4: &str = r#"{"role":"user","content":"[[script:plain]] the turn after"}"#;
    pub const ALL: [&str; 10] = [P1, S, A1, R1, A1B, P2, A2, P3, A3, P4];
}

/// A prompt as Claude Code sends it as a request's last message: a text block carrying
/// its cache marker.
fn last(prompt: &str) -> String {
    let value: Value = serde_json::from_str(prompt).unwrap();
    format!(
        r#"{{"role":"user","content":[{{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}]}}"#,
        value["content"]
    )
}

/// A stand-in whose history holds the session's first `count` messages and whose step
/// cuts through the tool turn's answer, the marker `m1` having been written after the
/// second turn.
fn session_host(count: usize) -> Host {
    let host = Host::default();
    let mut messages = Vec::new();
    for (at, raw) in session::ALL[..count].iter().enumerate() {
        let value: Value = serde_json::from_str(raw).unwrap();
        let mid = if value["role"] == "assistant" {
            format!("msg_{at}")
        } else {
            hash(raw.as_bytes())
        };
        host.knows(
            raw.as_bytes(),
            KnownMessage {
                mid: mid.clone(),
                ordinal: at as u64 + 1,
                parts: parts_of(&value),
            },
        );
        let served = crate::claude_code::journal::served_form(&value);
        messages.push((mid, served));
    }
    let entries = entries_of(&messages);
    *host.step.lock().unwrap() = Some(Ok(plan_of(&entries, &view("msg_4", &[]))));
    *host.marker.lock().unwrap() = Some((
        marker("m1", 4),
        vec![
            session::P2.as_bytes().to_vec(),
            session::A2.as_bytes().to_vec(),
        ],
    ));
    host
}

/// Lockstep: the request after a marker is, byte for byte, the request Claude Code would
/// have sent without the marker, rendered from the same plan, apart from the billing
/// header's suffix, which Claude Code changes with its first message; and it holds the
/// request before the marker, apart from that request's newest message.
#[tokio::test]
async fn the_request_after_a_marker_is_the_one_without_it() {
    use session::*;
    let m1 = marker("m1", 4);
    // The second turn's request, the last before the marker.
    let before = request("317", &[P1, S, A1, R1, A1B, &last(P2)]);
    let before = sent(&session_host(6), &before).await.unwrap().unwrap();
    // The third turn: Claude Code's request after the marker, and the one it would have
    // sent without it.
    let host = session_host(8);
    let after = request(
        "e3b",
        &[
            &merged(
                &m1,
                &[text_block_marked(
                    "[[script:plain]] first prompt after the marker",
                )],
            ),
            S,
        ],
    );
    let without = request("317", &[P1, S, A1, R1, A1B, P2, A2, &last(P3)]);
    let after = sent(&host, &after).await.unwrap().unwrap();
    let without = sent(&host, &without).await.unwrap().unwrap();
    assert_eq!(after, without.replace("2.1.318.317", "2.1.318.e3b"));
    assert!(host.refused.lock().unwrap().is_empty());
    let (before, after) = (unmarked(&before), unmarked(&after));
    assert_eq!(after[..before.len() - 1], before[..before.len() - 1]);
    assert_eq!(
        after.len(),
        4,
        "the head, the second turn and the new prompt"
    );
    // The turn after it.
    let host = session_host(10);
    let p3 = serde_json::from_str::<Value>(P3).unwrap();
    let after = request(
        "e3b",
        &[
            &merged(&m1, &[text_block(p3["content"].as_str().unwrap())]),
            S,
            A3,
            &last(P4),
        ],
    );
    let without = request("317", &[P1, S, A1, R1, A1B, P2, A2, P3, A3, &last(P4)]);
    let after = sent(&host, &after).await.unwrap().unwrap();
    let without = sent(&host, &without).await.unwrap().unwrap();
    assert_eq!(after, without.replace("2.1.318.317", "2.1.318.e3b"));
}

/// A view that applies at the step right after a marker can cut earlier than the one the marker
/// was written for. The messages it keeps again are put back for that same request.
#[tokio::test]
async fn a_view_that_cuts_before_the_marker_gets_its_messages_at_the_step_it_applies() {
    use session::*;
    let host = session_host(8);
    let entries: Vec<(String, Value)> = ALL[..8]
        .iter()
        .enumerate()
        .map(|(at, raw)| {
            let value: Value = serde_json::from_str(raw).unwrap();
            let mid = match value["role"].as_str() {
                Some("assistant") => format!("msg_{at}"),
                _ => hash(raw.as_bytes()),
            };
            (mid, crate::claude_code::journal::served_form(&value))
        })
        .collect();
    let plan = plan_of(&entries_of(&entries), &view(&entries[1].0, &[]));
    *host.step.lock().unwrap() = Some(Ok(plan));
    let kept = ALL[2..7].iter().map(|raw| raw.as_bytes().to_vec());
    *host.marker_after_step.lock().unwrap() = Some(kept.collect());
    let after = request(
        "e3b",
        &[
            &merged(
                &marker("m1", 4),
                &[text_block_marked(
                    "[[script:plain]] first prompt after the marker",
                )],
            ),
            S,
        ],
    );
    let without = request("317", &[P1, S, A1, R1, A1B, P2, A2, &last(P3)]);
    let after = sent(&host, &after).await.unwrap().unwrap();
    let without = sent(&host, &without).await.unwrap().unwrap();
    assert_eq!(after, without.replace("2.1.318.317", "2.1.318.e3b"));
    assert!(host.refused.lock().unwrap().is_empty());
}

/// A text block carrying Claude Code's cache marker, as the last block of a request.
fn text_block_marked(text: &str) -> String {
    json!({"type": "text", "text": text, "cache_control": {"type": "ephemeral"}}).to_string()
}

/// A message the session file doesn't hold yet is waited for, at most two seconds: one
/// written in that time is rendered, one still unknown refuses the step with
/// `compaction_unavailable`, which the module is told.
#[tokio::test]
async fn the_newest_messages_are_waited_for_and_an_unknown_one_refuses_the_step() {
    use session::*;
    let body = request("317", &[P1, S, A1, R1, A1B, &last(P2)]);
    let host = session_host(6);
    host.late
        .lock()
        .unwrap()
        .insert(hash(P2.as_bytes()), Duration::from_millis(300));
    let started = Instant::now();
    assert!(sent(&host, &body).await.unwrap().is_some());
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert!(*host.asked.lock().unwrap() > 1);
    assert!(host.refused.lock().unwrap().is_empty());

    let host = session_host(6);
    host.known.lock().unwrap().remove(&hash(P2.as_bytes()));
    let started = Instant::now();
    let refused = sent(&host, &body).await.unwrap_err();
    assert!(started.elapsed() >= NEWEST_WAIT);
    assert_eq!(refused.code, COMPACTION_UNAVAILABLE);
    assert!(
        refused.why.contains("message 6 of the request"),
        "{}",
        refused.why
    );
    assert_eq!(
        *host.refused.lock().unwrap(),
        [(COMPACTION_UNAVAILABLE.to_owned(), refused.why)]
    );
}

/// A request's last message as Claude Code sends it: its last block carrying the cache
/// marker, string content written as one text block.
fn marked_last(raw: &str) -> String {
    let mut value: Value = serde_json::from_str(raw).unwrap();
    if let Some(text) = value["content"].as_str() {
        value["content"] = json!([{"type": "text", "text": text}]);
    }
    let blocks = value["content"].as_array_mut().unwrap();
    blocks.last_mut().unwrap()["cache_control"] = json!({"type": "ephemeral"});
    value.to_string()
}

/// A stand-in whose history holds the session's first `count` messages under a view that
/// edits nothing, so its plan numbers every one of them.
fn plain_host(count: usize) -> Host {
    host_under(count, Vec::new())
}

/// A stand-in like [`plain_host`] whose view makes `edits`.
fn host_under(count: usize, edits: Vec<Edit>) -> Host {
    let host = Host::default();
    let mut messages = Vec::new();
    for (at, raw) in session::ALL[..count].iter().enumerate() {
        let value: Value = serde_json::from_str(raw).unwrap();
        let mid = if value["role"] == "assistant" {
            format!("msg_{at}")
        } else {
            hash(raw.as_bytes())
        };
        host.knows(
            raw.as_bytes(),
            KnownMessage {
                mid: mid.clone(),
                ordinal: at as u64 + 1,
                parts: parts_of(&value),
            },
        );
        messages.push((mid, crate::claude_code::journal::served_form(&value)));
    }
    let entries = entries_of(&messages);
    *host.step.lock().unwrap() = Some(Ok(plan_of(&entries, &View::seal(1, edits))));
    host
}

/// A chat that a harness move wrote can have several of its messages in one that Claude Code
/// sends. Each gets its own number and its own edits, as if Claude Code sent it alone.
#[tokio::test]
async fn messages_that_claude_code_sends_as_one_are_rendered_each_on_its_own() {
    let block = |text: &str| json!({"type":"text","text":text});
    let user = |blocks: Value| json!({"role":"user","content":blocks});
    let answer = |text: &str| json!({"role":"assistant","content":[block(text)]});
    let chat = [
        user(json!([block("The first prompt.")])),
        user(json!([block("The second."), block("With a second text.")])),
        user(json!([block("The third.")])),
        answer("An answer."),
        user(json!([block("The fourth.")])),
    ];
    let host = Host::default();
    let entries: Vec<_> = chat
        .iter()
        .enumerate()
        .map(|(at, message)| {
            let known = KnownMessage {
                mid: format!("entry-{at}"),
                ordinal: at as u64 + 1,
                parts: parts_of(message),
            };
            let mid = known.mid.clone();
            host.knows(message.to_string().as_bytes(), known);
            (mid, message.clone())
        })
        .collect();
    let drops = vec![Edit::new(
        1,
        EditOp::Drop {
            mid: "entry-1".into(),
            part: Some("0".into()),
        },
    )];
    let plan = plan_of(&entries_of(&entries), &View::seal(1, drops));
    *host.step.lock().unwrap() = Some(Ok(plan));
    let text = |message: &Value| message.to_string();
    let one = user(json!([
        block("The first prompt."),
        block("The second."),
        block("With a second text."),
        block("The third.")
    ]));
    host.pieces
        .lock()
        .unwrap()
        .insert(message_hash(&one), vec![1, 2, 1]);
    let newest = marked_last(&text(&chat[4]));
    let together = request("317", &[&text(&one), &text(&chat[3]), &newest]);
    let apart: Vec<_> = chat[..4].iter().map(text).collect();
    let mut apart: Vec<_> = apart.iter().map(String::as_str).collect();
    apart.push(&newest);
    let apart = sent(&host, &request("317", &apart)).await.unwrap().unwrap();
    let together = sent(&host, &together).await.unwrap().unwrap();
    assert_eq!(together, apart);
    let sent: Value = serde_json::from_str(&together).unwrap();
    let shown: Vec<_> = sent["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| match &message["content"] {
            Value::String(text) => text,
            blocks => blocks[0]["text"].as_str().unwrap(),
        })
        .collect();
    assert_eq!(
        shown,
        [
            "\u{a7}1\u{a7} The first prompt.",
            "\u{a7}3\u{a7} With a second text.",
            "\u{a7}4\u{a7} The third.",
            "\u{a7}5\u{a7} An answer.",
            "\u{a7}6\u{a7} The fourth.",
        ]
    );
}

/// The newest messages the session file didn't hold at the first ask are also numbered by
/// counting on, beside the request rendered from the plan's numbers for them, and the two
/// are the same bytes: a tool call's answer and its result, and a prompt after an answer.
/// Nothing the comparison builds is sent.
#[tokio::test]
async fn counting_on_numbers_the_newest_messages_as_the_plan_does() {
    use session::*;
    let recording = crate::opencode2::retry_observation::start().await;
    // A session of its own: other tests here run the gateway on the shared session while
    // this one records, and their counted steps would be recorded too.
    let session = HostedSession {
        session_ref: "ses_ref_counting_on".to_owned(),
        ..hosted()
    };
    for (count, late) in [(4, vec![A1, R1]), (6, vec![P2])] {
        let host = plain_host(count);
        for raw in &late {
            host.late
                .lock()
                .unwrap()
                .insert(hash(raw.as_bytes()), Duration::from_millis(100));
        }
        let mut messages: Vec<String> = session::ALL[..count - 1]
            .iter()
            .map(|raw| (*raw).to_owned())
            .collect();
        messages.push(marked_last(session::ALL[count - 1]));
        let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
        let body = request("317", &messages);
        let rendered = sent_as(&host, &session, &body).await.unwrap().unwrap();
        assert!(rendered.contains("\u{00a7}"), "{rendered}");
        assert!(host.refused.lock().unwrap().is_empty());
    }
    let counted: Vec<Value> = recording
        .rows("ses_ref_counting_on")
        .into_iter()
        .filter(|row| row["kind"] == "step_counted")
        .collect();
    assert_eq!(counted.len(), 2, "{counted:?}");
    assert_eq!(counted[0]["newest"], 2, "{counted:?}");
    assert_eq!(counted[1]["newest"], 1, "{counted:?}");
    for row in &counted {
        assert_eq!(row["outcome"], "same", "{counted:?}");
    }
}

/// When the session file held none of the request's messages at the first ask, as on the
/// first request after the file was read afresh, nothing is counted: counting the whole
/// window would leave out the view's edits to it, and such a request is rendered in full.
#[tokio::test]
async fn a_request_with_no_message_known_at_the_first_ask_is_not_counted() {
    let recording = crate::opencode2::retry_observation::start().await;
    let host = plain_host(4);
    for raw in &session::ALL[..4] {
        host.late
            .lock()
            .unwrap()
            .insert(hash(raw.as_bytes()), Duration::from_millis(100));
    }
    let mut messages: Vec<String> = session::ALL[..3]
        .iter()
        .map(|raw| (*raw).to_owned())
        .collect();
    messages.push(marked_last(session::ALL[3]));
    let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
    // A session of its own: other tests here record their counted steps under the
    // shared session while this one records.
    let session = HostedSession {
        session_ref: "ses_ref_unknown_at_first".to_owned(),
        ..hosted()
    };
    let body = request("317", &messages);
    let compacted = super::messages(&host, &session, body.as_bytes(), &rendering()).await;
    assert!(matches!(compacted, Ok(Some(_))), "the step was refused");
    let counted: Vec<Value> = recording
        .rows("ses_ref_unknown_at_first")
        .into_iter()
        .filter(|row| row["kind"] == "step_counted")
        .collect();
    assert_eq!(counted.len(), 1, "{counted:?}");
    assert_eq!(counted[0]["newest"], 4, "{counted:?}");
    assert_eq!(
        counted[0]["outcome"], "not counted: no message known at the first ask",
        "{counted:?}"
    );
}

/// A view that edits one of the newest messages (here it drops the answer's text) isn't
/// compared: counting appends new messages as they are, so a view edit there makes the
/// request a rebuild, not a difference in the numbers.
#[tokio::test]
async fn a_view_edit_to_a_newest_message_is_not_counted() {
    use session::*;
    let recording = crate::opencode2::retry_observation::start().await;
    let answer: Value = serde_json::from_str(A1).unwrap();
    let text = parts_of(&answer)[0].clone().unwrap();
    let host = host_under(
        4,
        vec![Edit::new(
            1,
            EditOp::Drop {
                mid: "msg_2".into(),
                part: Some(text),
            },
        )],
    );
    for raw in [A1, R1] {
        host.late
            .lock()
            .unwrap()
            .insert(hash(raw.as_bytes()), Duration::from_millis(100));
    }
    let mut messages: Vec<String> = session::ALL[..3]
        .iter()
        .map(|raw| (*raw).to_owned())
        .collect();
    messages.push(marked_last(session::ALL[3]));
    let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
    let session = HostedSession {
        session_ref: "ses_ref_view_edits_newest".to_owned(),
        ..hosted()
    };
    let body = request("317", &messages);
    let compacted = super::messages(&host, &session, body.as_bytes(), &rendering()).await;
    assert!(matches!(compacted, Ok(Some(_))), "the step was refused");
    let counted: Vec<Value> = recording
        .rows("ses_ref_view_edits_newest")
        .into_iter()
        .filter(|row| row["kind"] == "step_counted")
        .collect();
    assert_eq!(counted.len(), 1, "{counted:?}");
    assert_eq!(
        counted[0]["outcome"], "not counted: the view edits a newest message",
        "{counted:?}"
    );
}

/// A view edit the gateway can't render is reported to the runner by its entry and part,
/// and the request is rendered again under the plan the runner answers then (the view
/// without that part's edits). A runner that serves the view as before leaves the step
/// refused, as it always was.
#[tokio::test]
async fn an_edit_the_gateway_cant_render_is_reported_and_the_request_rendered_again() {
    use session::*;
    let answer: Value = serde_json::from_str(A1).unwrap();
    let call = answer["content"]
        .as_array()
        .unwrap()
        .iter()
        .find(|block| block["type"] == "tool_use")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut messages: Vec<String> = session::ALL[..3]
        .iter()
        .map(|raw| (*raw).to_owned())
        .collect();
    messages.push(marked_last(session::ALL[3]));
    let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
    let body = request("317", &messages);
    for retry in [true, false] {
        let host = plain_host(4);
        let plain = host.step.lock().unwrap().clone().unwrap().unwrap();
        // The call's result keeps an attachment it doesn't hold, which no host can render.
        let mut broken = plain.clone();
        for item in &mut broken.items {
            let cortexkit_compaction_view::render::PlanItem::Entry { mid, parts, .. } = item else {
                continue;
            };
            if mid != "msg_2" {
                continue;
            }
            for part in parts.iter_mut().filter(|part| part.id == call) {
                part.replace =
                    vec![
                        serde_json::from_value(json!({"field": "attachments", "value": ["5"]}))
                            .unwrap(),
                    ];
            }
        }
        *host.step.lock().unwrap() = Some(Ok(broken));
        *host.epoch.lock().unwrap() = Some(crate::neutral::views::RENDER_EPOCH_RESULT_EDITS);
        *host.after_failure.lock().unwrap() = retry.then(|| plain.clone());
        let outcome = sent(&host, &body).await;
        assert_eq!(
            *host.failed.lock().unwrap(),
            vec![(1, "msg_2".to_owned(), call.clone())]
        );
        if retry {
            assert!(
                outcome.unwrap().is_some(),
                "the request wasn't rendered again"
            );
            assert!(host.refused.lock().unwrap().is_empty());
        } else {
            assert_eq!(outcome.unwrap_err().code, COMPACTION_UNAVAILABLE);
        }
    }
}

/// The runner's refusal reaches Claude Code with the runner's code, which the runner has
/// already recorded. A session whose plan names no compaction provider has its request
/// rendered as any other, unless the request holds a marker, which nothing else can take
/// out: that refuses the step.
#[tokio::test]
async fn the_runners_answer_decides_the_step() {
    use session::*;
    let body = request("317", &[P1, S, A1, R1, A1B, &last(P2)]);
    let host = session_host(6);
    *host.step.lock().unwrap() = Some(Err("compaction_unavailable".to_owned()));
    let refused = sent(&host, &body).await.unwrap_err();
    assert_eq!(refused.code, "compaction_unavailable");
    assert!(
        host.refused.lock().unwrap().is_empty(),
        "the runner recorded it"
    );

    *host.step.lock().unwrap() = None;
    assert_eq!(sent(&host, &body).await.unwrap(), None);
    let host = session_host(8);
    *host.step.lock().unwrap() = None;
    let marked = request(
        "e3b",
        &[&merged(&marker("m1", 4), &[text_block_marked("x")]), S],
    );
    host.knows(
        format!(r#"{{"role":"user","content":[{}]}}"#, text_block("x")).as_bytes(),
        KnownMessage {
            mid: "x".into(),
            ordinal: 9,
            parts: vec![Some("0".into())],
        },
    );
    let refused = sent(&host, &marked).await.unwrap_err();
    assert_eq!(refused.code, COMPACTION_UNAVAILABLE);
    assert!(
        refused.why.contains("names no compaction provider"),
        "{}",
        refused.why
    );
}

/// A marker the runner didn't ask for, or one in a shape Claude Code doesn't write, refuses
/// the step: the history before it can't be put back.
#[tokio::test]
async fn a_marker_that_cant_be_taken_out_refuses_the_step() {
    use session::*;
    let host = session_host(8);
    let unknown = request(
        "e3b",
        &[&merged(&marker("m9", 4), &[text_block_marked("x")]), S],
    );
    let refused = sent(&host, &unknown).await.unwrap_err();
    assert!(
        refused.why.contains("before marker m9 can't be put back"),
        "{}",
        refused.why
    );
    let odd = request(
        "e3b",
        &[
            &merged(&marker("m1", 4), &[text_block_marked("x")]).replace("Compacted ", "Compacted"),
            S,
        ],
    );
    let refused = sent(&host, &odd).await.unwrap_err();
    assert!(
        refused.why.contains("starts with a compaction marker"),
        "{}",
        refused.why
    );
    assert_eq!(host.refused.lock().unwrap().len(), 2);
}

/// On a session whose host-text rules take Claude Code's image notes out, the notes are out
/// of the messages before the plan is applied, as the session's history reads them, so the
/// parts it names are those of the messages without them. Each message is still found by
/// Claude Code's hash of it as sent, notes and all.
#[tokio::test]
async fn image_notes_are_out_before_the_plan_applies() {
    let folder = "/data/claude-code/sessions/s";
    let note = format!("[Image: source: {folder}/tmp/claude-999/-p/s/images/1.png]");
    let image = r#"{"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}"#;
    let raw = format!(
        r#"{{"role":"user","content":[{{"type":"text","text":"Look."}},{image},{{"type":"text","text":"{note}","cache_control":{{"type":"ephemeral"}}}}]}}"#
    );
    let host = Host::default();
    host.knows(
        raw.as_bytes(),
        KnownMessage {
            mid: "u0".into(),
            ordinal: 1,
            parts: vec![Some("0".into()), Some("1".into())],
        },
    );
    *host.step.lock().unwrap() = Some(Ok(HostPlan {
        items: serde_json::from_value(json!([{"item": "entry", "mid": "u0", "ordinal": 1,
            "parts": [{"id": "0", "tag": 1, "prefix": true}]}]))
        .unwrap(),
        drop: Default::default(),
        through: Some("u0".into()),
        last_tag: 1,
        signs_above: None,
    }));
    let hosted = HostedSession {
        image_notes: Some(crate::claude_code::journal::image_note::Notes::new(
            std::path::Path::new(folder),
        )),
        ..hosted()
    };
    let compacted = messages(
        &host,
        &hosted,
        request("317", &[&raw]).as_bytes(),
        &rendering(),
    )
    .await
    .unwrap()
    .unwrap();
    let (_, items) = split(&compacted.body).unwrap();
    let image_marked = image.replacen("}}", r#"},"cache_control":{"type":"ephemeral"}}"#, 1);
    assert_eq!(
        String::from_utf8(items[0].clone()).unwrap(),
        format!(
            r#"{{"role":"user","content":[{{"type":"text","text":"§1§ Look."}},{image_marked}]}}"#
        )
    );
}

/// After a restart cut a turn, Claude Code resumes it by merging its continuation into the
/// last message. The session file holds that message without the merge, so the request's
/// messages are looked up, and rendered, with the continuation taken out.
#[tokio::test]
async fn a_resumed_turns_merged_continuation_is_out_before_its_message_is_looked_up() {
    let stored = r#"{"role":"user","content":[{"type":"text","text":"Look."}]}"#;
    let resumed = r#"{"role":"user","content":[{"type":"text","text":"Look.\n"},{"type":"text","text":"Continue from where you left off.","cache_control":{"type":"ephemeral"}}]}"#;
    let host = Host::default();
    host.knows(
        stored.as_bytes(),
        KnownMessage {
            mid: "u0".into(),
            ordinal: 1,
            parts: vec![Some("0".into())],
        },
    );
    host.resume_merged
        .lock()
        .unwrap()
        .push(hash(resumed.as_bytes()));
    *host.step.lock().unwrap() = Some(Ok(HostPlan {
        items: serde_json::from_value(json!([{"item": "entry", "mid": "u0", "ordinal": 1,
            "parts": [{"id": "0", "tag": 1, "prefix": true}]}]))
        .unwrap(),
        drop: Default::default(),
        through: Some("u0".into()),
        last_tag: 1,
        signs_above: None,
    }));
    let hosted = HostedSession {
        resume_continuations_out: true,
        ..hosted()
    };
    let compacted = messages(
        &host,
        &hosted,
        request("317", &[resumed]).as_bytes(),
        &rendering(),
    )
    .await
    .unwrap()
    .unwrap();
    let body = String::from_utf8(compacted.body).unwrap();
    assert!(
        !body.contains("Continue from where you left off."),
        "{body}"
    );
    assert!(body.contains("\"§1§ Look.\""), "{body}");
    assert!(host.refused.lock().unwrap().is_empty());
}
