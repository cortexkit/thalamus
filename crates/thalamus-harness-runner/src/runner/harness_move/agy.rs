//! A moved chat as Antigravity steps: one step per prompt, model reply and call result,
//! the way the pinned agent stores its own history. Every step is one entry of the
//! agent's numbering, so the move list numbers the steps in the order they're written.
//!
//! The source rows are read in Anthropic's message form: a Claude Code source's rows
//! already are, and an OpenCode 2 source's rows go through the same mapping a move to
//! Claude Code uses. Reasoning isn't carried: it isn't Google's signed reasoning, and
//! reasoning is never sent to a model as plain text.

use super::{
    mapping::{self, Role, Row, Source},
    result_cuts::SourceCuts,
    sealed_list::Share,
    spool::Spool,
    transcript::{Finished, MoveList, Position, Settled},
};
use crate::neutral::antigravity::StepNames;
use crate::runner::move_hosts::{AntigravityCall, AntigravityMedia, AntigravityStep};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{self, Write};

/// The name the agent gives a plan tool of the module's MCP server.
const PLAN_TOOL_PREFIX: &str = crate::neutral::antigravity::PLAN_TOOL_PREFIX;
/// A move to Claude Code bounds a merged user row by Claude Code's line limit; the steps
/// file has no such limit, so only a runaway merge is refused.
pub(super) const MERGE_LIMIT: usize = 256 * 1024 * 1024;
pub(super) const INTERRUPTED: &str = "The call was interrupted before it returned a result.";

pub struct Steps<W> {
    out: W,
    list: MoveList,
    /// The position before the newest step: the move's cut.
    cut: Option<Position>,
    tail: Option<Tail>,
    /// Calls of the newest model step that no result has answered yet, by call id.
    open: Vec<AntigravityCall>,
    /// The row of that step in the list.
    reply: Option<usize>,
    /// Set for an OpenCode 2 source.
    mapping: Option<mapping::Mapping>,
    /// The newest step written for a numbered source entry. A source entry can become
    /// several steps (one per call result), and only the first names the entry; the
    /// rest are `added` and belong to it. A source row merged into that entry points
    /// here, since Magic Context takes a merge only into a numbered step.
    carrier: Option<u64>,
    /// The names that the new conversation's reader will give the steps.
    names: StepNames,
}

struct Tail {
    source: Option<Source>,
    role: Role,
    has_tools: bool,
    body: Value,
}

impl<W: Write> Steps<W> {
    /// What a move after a border collects for its list.
    pub(super) fn detail(&mut self) -> Option<&mut super::sealed_list::Detail> {
        self.list.detail.as_deref_mut()
    }

    pub fn new(out: W, list: MoveList, opencode_source: bool) -> Self {
        let mapping = opencode_source.then(|| {
            let mapping = mapping::Mapping::new(MERGE_LIMIT);
            if list.detailed() {
                mapping.apart()
            } else {
                mapping
            }
        });
        Self {
            out,
            list,
            cut: None,
            tail: None,
            open: Vec::new(),
            reply: None,
            mapping,
            carrier: None,
            names: StepNames::plain(),
        }
    }

    /// Name the steps by `names` instead of by their number alone.
    pub(super) fn named(mut self, names: StepNames) -> Self {
        self.names = names;
        self
    }

    pub fn push(
        &mut self,
        source: Source,
        body: Option<&Value>,
        rides: crate::runner::request_rides::ResultRides,
        cuts: &SourceCuts,
    ) -> Result<(), String> {
        if let Some(mapping) = self.mapping.as_mut() {
            let Some(body) = body else {
                return self.row(Row::NoEntry {
                    source,
                    merged: false,
                });
            };
            let rows = mapping.push_counted(source, body, rides, cuts, &self.list.messages)?;
            for row in rows {
                self.row(row)?;
            }
            return Ok(());
        }
        self.row(mapping::claude_row(source, body))
    }

    /// Take one row of the pivot that every source is turned into.
    pub(super) fn row(&mut self, row: Row) -> Result<(), String> {
        match row {
            Row::FlushDeferred => self
                .list
                .messages
                .flush_deferred(self.carrier)
                .map_err(|error| error.to_string()),
            Row::NoEntry { source, merged } => {
                let merged_into = if merged {
                    Some(
                        self.carrier
                            .ok_or("the merged source row has no carrying step")?,
                    )
                } else {
                    None
                };
                self.list
                    .missing(source, merged_into)
                    .map_err(|error| error.to_string())
            }
            Row::Entry(entry) => {
                let steps = self.steps(&entry);
                let Some(_) = steps.first() else {
                    return match entry.source {
                        Some(source) => self
                            .list
                            .missing(source, None)
                            .map_err(|error| error.to_string()),
                        None => Ok(()),
                    };
                };
                let mut source = entry.source;
                // The step that names the source entry has its sender and its other marks:
                // with a list that names origins that is the message itself, not a result or
                // an interruption written before it.
                let named = if self.list.detailed() {
                    steps
                        .iter()
                        .position(|(step, _)| !matches!(step, AntigravityStep::Tool { .. }))
                        .unwrap_or(0)
                } else {
                    0
                };
                for (at, (step, shares)) in steps.into_iter().enumerate() {
                    let own = if at == named { source.take() } else { None };
                    self.write(own, step, shares)?;
                }
                Ok(())
            }
        }
    }

    /// The steps `entry` becomes. Results answer the newest model step's calls; any call
    /// left unanswered when other words follow gets an interrupted result first, so each
    /// call the agent loads is answered before the conversation goes on. Beside each step
    /// stands what it took from the source.
    fn steps(&mut self, entry: &mapping::Entry) -> Vec<(AntigravityStep, Vec<Share>)> {
        let at_ms = entry.time_ms;
        let mut steps = Vec::new();
        // What a step took when it holds the blocks `held`, each as the part named beside it.
        let shares = |held: &[(usize, Option<String>)]| -> Vec<Share> {
            let mut ids = vec![None; entry.blocks.len()];
            for (block, id) in held {
                ids[*block].clone_from(id);
            }
            entry
                .from
                .iter()
                .filter(|from| held.iter().any(|(block, _)| from.blocks.contains(block)))
                .map(|from| from.share(&ids))
                .collect()
        };
        match entry.role {
            Role::Assistant => {
                steps.extend(self.interrupt_open(at_ms));
                let mut text = Vec::new();
                let mut calls = Vec::new();
                let mut held = Vec::new();
                for (index, block) in entry.blocks.iter().enumerate() {
                    match block["type"].as_str() {
                        Some("text") => {
                            if let Some(words) = block["text"]
                                .as_str()
                                .filter(|text| !text.trim().is_empty())
                            {
                                held.push((index, Some("0".to_owned())));
                                text.push(words);
                            }
                        }
                        Some("tool_use") => {
                            let (Some(id), Some(name)) =
                                (block["id"].as_str(), block["name"].as_str())
                            else {
                                continue;
                            };
                            let args = Some(&block["input"])
                                .filter(|input| input.is_object())
                                .cloned()
                                .unwrap_or_else(|| json!({}));
                            held.push((index, Some(id.to_owned())));
                            calls.push(AntigravityCall {
                                id: id.to_owned(),
                                name: agent_name(name),
                                args,
                            });
                        }
                        _ => {}
                    }
                }
                if !text.is_empty() || !calls.is_empty() {
                    self.open = calls.clone();
                    if text.len() > 1 {
                        // The agent sends each step as a reply of its own, and Google wants the
                        // roles to alternate. So a reply stays one step and its texts become one
                        // text. None of them may name it: an edit that drops one text would drop
                        // the others too.
                        for (index, id) in &mut held {
                            if entry.blocks[*index]["type"] == "text" {
                                *id = None;
                            }
                        }
                    }
                    let step = AntigravityStep::Model {
                        text: text.join("\n\n"),
                        calls,
                        at_ms,
                    };
                    steps.push((step, shares(&held)));
                }
            }
            Role::User => {
                let mut text = Vec::new();
                let mut media = Vec::new();
                for (index, block) in entry.blocks.iter().enumerate() {
                    match block["type"].as_str() {
                        Some("tool_result") => {
                            let id = block["tool_use_id"].as_str().unwrap_or_default();
                            let (output, error, pictures) = result(block);
                            match self.open.iter().position(|call| call.id == id) {
                                Some(open) => {
                                    self.name_pictures(id, Some(block));
                                    let step = AntigravityStep::Tool {
                                        call: self.open.remove(open),
                                        output,
                                        error,
                                        media: pictures,
                                        at_ms,
                                    };
                                    steps.push((step, shares(&[(index, None)])));
                                }
                                // A result whose call isn't in the moved history stays as
                                // words of the prompt, never as an unmatched response.
                                None => text.push((
                                    index,
                                    format!(
                                        "[Result of an earlier tool call]\n{}",
                                        error.or(output).unwrap_or_default()
                                    ),
                                )),
                            }
                        }
                        Some("text") => text.extend(
                            block["text"]
                                .as_str()
                                .filter(|text| !text.trim().is_empty())
                                .map(|text| (index, text.to_owned())),
                        ),
                        Some("image" | "document") => match inline(block) {
                            Inline::Media(item) => media.push((index, item)),
                            Inline::Text(words) => text.push((index, words)),
                        },
                        _ => {}
                    }
                }
                if !text.is_empty() || !media.is_empty() {
                    steps.extend(self.interrupt_open(at_ms));
                    // With a list that names origins, each further text is a prompt of its own
                    // after the first one, which has the media: every text so keeps its own
                    // number and the edits made to it.
                    let further = if self.list.detailed() && text.len() > 1 {
                        text.split_off(1)
                    } else {
                        Vec::new()
                    };
                    let mut held: Vec<_> = text
                        .iter()
                        .map(|(index, _)| (*index, Some("0".to_owned())))
                        .collect();
                    let words = text
                        .into_iter()
                        .map(|(_, text)| text)
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    let first = usize::from(!words.is_empty());
                    let mut items = Vec::new();
                    for (index, item) in media {
                        held.push((index, Some((first + items.len()).to_string())));
                        items.push(item);
                    }
                    let step = AntigravityStep::Prompt {
                        text: words,
                        media: items,
                        at_ms,
                    };
                    steps.push((step, shares(&held)));
                    for (index, text) in further {
                        let step = AntigravityStep::Prompt {
                            text,
                            media: Vec::new(),
                            at_ms,
                        };
                        steps.push((step, shares(&[(index, Some("0".to_owned()))])));
                    }
                }
            }
        }
        steps
    }

    fn interrupt_open(&mut self, at_ms: u64) -> Vec<(AntigravityStep, Vec<Share>)> {
        std::mem::take(&mut self.open)
            .into_iter()
            .map(|call| {
                self.name_pictures(&call.id, None);
                let step = AntigravityStep::Tool {
                    call,
                    output: None,
                    error: Some(INTERRUPTED.into()),
                    media: Vec::new(),
                    at_ms,
                };
                (step, Vec::new())
            })
            .collect()
    }

    /// The answer `result` to call `id` has come, or never will. A reply's step names the
    /// pictures of its calls' results, and it was written before them: only now is their place
    /// in the agent's result known.
    fn name_pictures(&mut self, id: &str, result: Option<&Value>) {
        let Some((row, detail)) = self.reply.zip(self.list.detail.as_deref_mut()) else {
            return;
        };
        let items = result.and_then(|result| result["content"].as_array());
        let places = items
            .into_iter()
            .flatten()
            .enumerate()
            .filter(|(_, item)| result.is_some_and(|result| picture(result, item).is_some()))
            .enumerate()
            .map(|(place, (at, _))| (at.to_string(), place.to_string()))
            .collect();
        detail.name_pictures(row, id, places);
    }

    fn write(
        &mut self,
        source: Option<Source>,
        step: AntigravityStep,
        shares: Vec<Share>,
    ) -> Result<(), String> {
        let ordinal = self.list.next();
        // The agent numbers its steps from 0, and its new conversation holds only what
        // moves. The runner's numbers are the chat's, which go on after a border.
        let idx = i64::try_from(ordinal - self.list.first).map_err(|error| error.to_string())?;
        let mid = self.names.mid(idx);
        let body = body(&mid, &step);
        let (role, has_tools) = match &step {
            AntigravityStep::Model { calls, .. } => (Role::Assistant, !calls.is_empty()),
            AntigravityStep::Tool { .. } => (Role::User, true),
            AntigravityStep::Prompt { .. } => (Role::User, false),
        };
        serde_json::to_writer(&mut self.out, &step).map_err(|error| error.to_string())?;
        self.out
            .write_all(b"\n")
            .map_err(|error| error.to_string())?;
        let numbered = source
            .as_ref()
            .is_some_and(|source| source.ordinal.is_some());
        self.cut = self
            .list
            .entry(source.as_ref(), mid)
            .map_err(|error| error.to_string())?;
        self.list.row(|| (body.clone(), shares));
        if role == Role::Assistant {
            self.reply = self.list.detail.as_deref().map(|detail| detail.last_row());
        }
        if numbered {
            self.carrier = Some(ordinal);
        }
        self.tail = Some(Tail {
            source,
            role,
            has_tools,
            body,
        });
        Ok(())
    }

    pub fn finish(mut self, numbers: super::Numbers) -> io::Result<Finished> {
        // The mapper holds results and consecutive prompts until another reply
        // starts. At the end of the source there is no next reply to flush them.
        if let Some(mut mapping) = self.mapping.take() {
            for row in mapping.finish() {
                self.row(row).map_err(io::Error::other)?;
            }
        }
        // The chat ends with a turn that was stopped during a call. The agent leaves a call
        // without a result out of its requests, and no later message would give it one.
        let at_ms = self.tail.as_ref().map(|tail| &tail.body["createdAt"]);
        let at_ms = at_ms.and_then(Value::as_u64).unwrap_or_default();
        for (step, shares) in self.interrupt_open(at_ms) {
            self.write(None, step, shares).map_err(io::Error::other)?;
        }
        let checkpoint = self.list.checkpoint(numbers);
        let mut tail_source = None;
        let mut tail_role = None;
        let mut tail_has_tools = false;
        if let Some(tail) = self.tail.take() {
            let newest = self
                .list
                .newest
                .as_mut()
                .expect("a written step is numbered");
            let mapped = crate::neutral::antigravity::entry(
                &tail.body,
                &newest.mid,
                tail.body["createdAt"].as_u64().unwrap_or_default(),
                newest.ordinal,
                &Default::default(),
                &HashMap::new(),
            )
            .map_err(|why| io::Error::other(why.reason))?;
            let mut mapped = [mapped];
            crate::neutral::number(checkpoint, &mut mapped);
            newest.digest = Some(mapped[0].digest.clone());
            tail_has_tools = tail.has_tools;
            tail_role = Some(tail.role);
            tail_source = tail.source;
        }
        // The agent's steps hold no marker of ours: the view alone says what is sent.
        let after_border = self.list.place()?.map(|(placed, _)| {
            self.cut = None;
            Settled {
                marker: None,
                checkpoint: self.list.first_tag(),
                numbers: placed.numbers,
                high: placed.high,
            }
        });
        self.out.flush()?;
        self.list
            .messages
            .finish(self.list.tag_floor, &self.list.newest)?;
        Ok(Finished {
            after_border,
            list: self.list,
            cut: self.cut,
            tail_source,
            tail_role,
            tail_has_tools,
        })
    }

    pub fn spool(&self) -> &Spool {
        &self.list.messages
    }
}

/// The agent's name for a call the source made: a plan tool's plain name gets the
/// agent's prefix for the module's MCP server.
fn agent_name(name: &str) -> String {
    let plain = name.strip_prefix("mcp__thalamus__").unwrap_or(name);
    if plain.starts_with(PLAN_TOOL_PREFIX) {
        plain.to_owned()
    } else {
        format!("{PLAN_TOOL_PREFIX}{plain}")
    }
}

/// The picture that item `item` of a result's content is, when the agent's result can hold it.
/// The agent stores an error as text alone.
fn picture(result: &Value, item: &Value) -> Option<AntigravityMedia> {
    if item["type"] != "image" || result["is_error"] == true {
        return None;
    }
    match inline(item) {
        Inline::Media(media) if media.mime.starts_with("image/") => Some(media),
        _ => None,
    }
}

/// A result block's output, or its error when the call failed, and its pictures.
fn result(block: &Value) -> (Option<String>, Option<String>, Vec<AntigravityMedia>) {
    let mut pictures = Vec::new();
    let words = match &block["content"] {
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|item| match item["type"].as_str() {
                Some("text") => Some(item["text"].as_str().unwrap_or_default().to_owned()),
                _ => match picture(block, item) {
                    Some(picture) => {
                        pictures.push(picture);
                        None
                    }
                    None => Some("[attachment not carried]".to_owned()),
                },
            })
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    };
    if block["is_error"] == true {
        (None, Some(words), pictures)
    } else {
        (Some(words), None, pictures)
    }
}

enum Inline {
    Media(AntigravityMedia),
    Text(String),
}

fn inline(block: &Value) -> Inline {
    let source = &block["source"];
    match (source["type"].as_str(), source["data"].as_str()) {
        (Some("base64"), Some(data)) => Inline::Media(AntigravityMedia {
            mime: source["media_type"]
                .as_str()
                .unwrap_or("application/octet-stream")
                .to_owned(),
            data: data.to_owned(),
        }),
        (Some("text"), Some(text)) => Inline::Text(text.to_owned()),
        _ => Inline::Text("[attachment not carried]".to_owned()),
    }
}

/// The step as the Antigravity history reader serves it: the parts the neutral mapping
/// reads, so the destination's newest entry can be sealed before the agent stores it. Its
/// pictures are references, as on a step that the runner took in.
pub fn body(mid: &str, step: &AntigravityStep) -> Value {
    use crate::runner::step_pictures::{Held, Owner, StepPictures};
    let mut body = bare_body(mid, step);
    let (owner, media) = match step {
        AntigravityStep::Prompt { media, .. } => (Owner::Person, media),
        AntigravityStep::Tool { media, .. } => (Owner::Tool, media),
        AntigravityStep::Model { .. } => return body,
    };
    let held: Vec<Held> = media
        .iter()
        .filter_map(|item| {
            Some(Held {
                mime: item.mime.clone(),
                bytes: crate::runner::descriptor::base64_bytes(&item.data)?,
                line: None,
            })
        })
        .collect();
    if let Some(pictures) = StepPictures::of(&body, owner, &held) {
        pictures.show(&mut body);
    }
    body
}

fn bare_body(mid: &str, step: &AntigravityStep) -> Value {
    match step {
        AntigravityStep::Prompt { text, at_ms, .. } => {
            let mut parts = Vec::new();
            if !text.is_empty() {
                parts.push(json!({"text":text}));
            }
            json!({"id":mid,"role":"user","kind":"prompt","parts":parts,"createdAt":at_ms})
        }
        AntigravityStep::Model { text, calls, at_ms } => {
            let mut parts = Vec::new();
            if !text.is_empty() {
                parts.push(json!({"text":text}));
            }
            for call in calls {
                parts
                    .push(json!({"functionCall":{"id":call.id,"name":call.name,"args":call.args}}));
            }
            json!({"id":mid,"role":"model","kind":"model","parts":parts,"createdAt":at_ms})
        }
        AntigravityStep::Tool {
            call,
            output,
            error,
            media: _,
            at_ms,
        } => {
            let response = match (output, error) {
                (_, Some(error)) => {
                    json!({"error":format!("Encountered error in tool execution: {error}")})
                }
                (output, None) => json!({"output":output.as_deref().unwrap_or_default()}),
            };
            json!({"id":mid,"role":"user","kind":"tool",
                "parts":[{"functionResponse":{"id":call.id,"name":call.name,"response":response}}],
                "createdAt":at_ms})
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn source(mid: &str, ordinal: u64) -> Source {
        Source {
            mid: mid.into(),
            ordinal: Some(ordinal),
        }
    }

    #[test]
    fn consecutive_prompts_after_a_tool_merge_into_the_numbered_step() {
        for at_end in [false, true] {
            let mut out = Vec::new();
            let mut writer = Steps::new(&mut out, MoveList::new(0, Spool::memory()), true);
            let mut inputs = vec![
                json!({"type":"assistant","content":[{"type":"reasoning"},
                    {"type":"tool","id":"c","name":"read","state":{"status":"completed",
                     "input":{},"content":[{"type":"text","text":"result"}]}}]}),
                json!({"type":"user","text":"first"}),
                json!({"type":"user","text":"second"}),
            ];
            if !at_end {
                inputs
                    .push(json!({"type":"assistant","content":[{"type":"text","text":"answer"}]}));
            }
            for (i, input) in inputs.iter().enumerate() {
                writer
                    .push(
                        source(&format!("m{i}"), i as u64 + 1),
                        Some(input),
                        BTreeMap::new(),
                        &SourceCuts::new(),
                    )
                    .unwrap();
            }
            let finished = writer.finish(None).unwrap();
            let rows = serde_json::to_value(&finished.list).unwrap()["messages"].clone();
            assert_eq!(rows[1]["source_entry"], 2, "{rows}");
            assert_eq!(rows[1]["entry"], 2, "{rows}");
            assert_eq!(rows[2]["added"], true, "{rows}");
            assert_eq!(rows[2]["entry"], 3, "{rows}");
            assert_eq!(rows[3]["source_entry"], 3, "{rows}");
            assert_eq!(rows[3]["merged_into"], 2, "{rows}");
            assert!(String::from_utf8(out)
                .unwrap()
                .contains("first\\n\\nsecond"));
        }
    }

    fn claude(role: &str, content: Value, at: u64) -> Value {
        json!({"type":"message","message":{"role":role,"content":content},"time":{"created":at}})
    }

    fn steps(rows: &[(Source, Value)]) -> (Vec<AntigravityStep>, Finished) {
        let mut out = Vec::new();
        let mut writer = Steps::new(&mut out, MoveList::new(0, Spool::memory()), false);
        for (source, row) in rows {
            writer
                .push(
                    source.clone(),
                    Some(row),
                    BTreeMap::new(),
                    &SourceCuts::new(),
                )
                .unwrap();
        }
        let finished = writer.finish(None).unwrap();
        let written = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        (written, finished)
    }

    #[test]
    fn a_claude_code_chat_becomes_one_step_per_prompt_reply_and_result() {
        let (written, finished) = steps(&[
            (
                source("u1", 1),
                claude("user", json!("first question"), 1_000),
            ),
            (
                source("a1", 2),
                claude(
                    "assistant",
                    json!([
                        {"type":"thinking","thinking":"never carried","signature":"anthropic"},
                        {"type":"text","text":"Looking."},
                        {"type":"tool_use","id":"call_1","name":"mcp__thalamus__bash","input":{"cmd":"ls"}},
                    ]),
                    2_000,
                ),
            ),
            (
                source("u2", 3),
                claude(
                    "user",
                    json!([{"type":"tool_result","tool_use_id":"call_1","content":"a b"}]),
                    3_000,
                ),
            ),
            (
                source("a2", 4),
                claude("assistant", json!([{"type":"text","text":"Done."}]), 4_000),
            ),
        ]);
        let call = AntigravityCall {
            id: "call_1".into(),
            name: "mcp_thalamus_bash".into(),
            args: json!({"cmd":"ls"}),
        };
        assert_eq!(
            written,
            vec![
                AntigravityStep::Prompt {
                    text: "first question".into(),
                    media: vec![],
                    at_ms: 1_000
                },
                AntigravityStep::Model {
                    text: "Looking.".into(),
                    calls: vec![call.clone()],
                    at_ms: 2_000
                },
                AntigravityStep::Tool {
                    call,
                    output: Some("a b".into()),
                    error: None,
                    media: vec![],
                    at_ms: 3_000
                },
                AntigravityStep::Model {
                    text: "Done.".into(),
                    calls: vec![],
                    at_ms: 4_000
                },
            ]
        );
        let newest = finished.list.newest.clone().unwrap();
        assert_eq!((newest.mid.as_str(), newest.ordinal), ("step-3", 4));
        assert!(newest.digest.is_some());
        assert_eq!(finished.cut.unwrap().mid, "step-2");
        assert_eq!(finished.tail_source, Some(source("a2", 4)));
        assert_eq!(finished.tail_role, Some(Role::Assistant));
        assert!(!finished.tail_has_tools);
    }

    #[test]
    fn an_unanswered_call_gets_an_interrupted_result_before_the_next_prompt() {
        let (written, _) = steps(&[
            (
                source("a1", 1),
                claude(
                    "assistant",
                    json!([{"type":"tool_use","id":"c","name":"mcp__thalamus__read","input":{}}]),
                    1,
                ),
            ),
            (source("u1", 2), claude("user", json!("stop that"), 2)),
            (source("a2", 3), claude("assistant", json!("ok"), 3)),
        ]);
        assert!(matches!(
            &written[1],
            AntigravityStep::Tool { error: Some(error), output: None, .. } if error == INTERRUPTED
        ));
        assert!(matches!(&written[2], AntigravityStep::Prompt { text, .. } if text == "stop that"));
    }

    #[test]
    fn a_call_that_the_chat_ends_with_gets_an_interrupted_result() {
        let call = |id| json!({"type":"tool_use","id":id,"name":"mcp__thalamus__read","input":{}});
        let (written, finished) = steps(&[
            (source("u1", 1), claude("user", json!("read both"), 1)),
            (
                source("a1", 2),
                claude("assistant", json!([call("c1"), call("c2")]), 2),
            ),
        ]);
        let ended: Vec<_> = written[2..]
            .iter()
            .map(|step| match step {
                AntigravityStep::Tool {
                    call,
                    output: None,
                    error: Some(error),
                    at_ms: 2,
                    ..
                } if error == INTERRUPTED => call.id.as_str(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(ended, ["c1", "c2"]);
        assert!(finished.tail_has_tools);
        assert_eq!(finished.list.newest.unwrap().mid, "step-3");
    }

    /// A source entry holding two call results becomes two steps, and only the first
    /// names the entry. A source row merged into that entry points at that first step,
    /// never at the `added` second one, which Magic Context refuses as a merge target.
    #[test]
    fn a_merged_row_points_at_the_numbered_step_of_its_entry() {
        let mut out = Vec::new();
        let mut writer = Steps::new(&mut out, MoveList::new(0, Spool::memory()), false);
        let entry = |source: Source, role, blocks: Value| {
            Row::Entry(mapping::Entry {
                source: Some(source),
                role,
                blocks: blocks.as_array().unwrap().clone(),
                from: Vec::new(),
                time_ms: 1,
                model: None,
                provider: None,
                cuts: Vec::new(),
            })
        };
        writer
            .row(entry(
                source("a1", 1),
                Role::Assistant,
                json!([
                    {"type":"tool_use","id":"c1","name":"mcp__thalamus__read","input":{}},
                    {"type":"tool_use","id":"c2","name":"mcp__thalamus__read","input":{}},
                ]),
            ))
            .unwrap();
        writer
            .row(entry(
                source("u1", 2),
                Role::User,
                json!([
                    {"type":"tool_result","tool_use_id":"c1","content":"one"},
                    {"type":"tool_result","tool_use_id":"c2","content":"two"},
                ]),
            ))
            .unwrap();
        writer
            .row(Row::NoEntry {
                source: source("u2", 3),
                merged: true,
            })
            .unwrap();
        let finished = writer.finish(None).unwrap();
        let rows = serde_json::to_value(&finished.list).unwrap()["messages"].clone();
        assert_eq!(rows[1]["source_entry"], 2, "{rows}");
        assert_eq!(rows[1]["entry"], 2, "{rows}");
        assert_eq!(rows[2]["added"], true, "{rows}");
        assert_eq!(rows[2]["entry"], 3, "{rows}");
        assert_eq!(rows[3]["source_mid"], "u2", "{rows}");
        assert_eq!(rows[3]["merged_into"], 2, "{rows}");
    }
}
