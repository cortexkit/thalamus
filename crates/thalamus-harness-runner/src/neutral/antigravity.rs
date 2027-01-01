//! Gemini step history as neutral entries. A tool result is a separate step, but
//! its output belongs to the part identified by the original function call.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::LazyLock;

use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, PartBody, Seal, ToolPart, ToolStatus,
};
use cortexkit_role_compaction::read::{Entry, Role};
use serde_json::{json, Value};

use super::{Known, Unreadable};

pub mod next_turn;

/// The prefix before the name of each plan tool, as the Antigravity agent and its model see
/// it. The pinned agent names each tool of an MCP server `mcp_<server>_<tool>`, and the
/// module serves the plan's tools from its own server named `thalamus`. The agent's stored
/// steps, and so the served `gemini-steps` bodies and the model's requests, keep this name.
pub const PLAN_TOOL_PREFIX: &str = "mcp_thalamus_";

/// A provider may supply a long id, slashes, or non-ASCII text. Keep a single
/// bounded segment even then. The leading tilde is reserved for digests.
pub fn call_segment(id: &str) -> std::borrow::Cow<'_, str> {
    use sha2::{Digest, Sha256};
    if !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        id.into()
    } else {
        format!("~{:x}", Sha256::digest(id.as_bytes())).into()
    }
}

/// A step number starts again in every native conversation. Put the durable
/// conversation UUID before it, leaving the message in the penultimate segment
/// for the runner's restore check. The model's own call id is never changed.
pub fn call_key(native: &str, mid: &str, id: &str) -> String {
    format!("g:{native}/{mid}/{}", call_segment(id))
}

pub(crate) fn reply_of_call_key<'a>(key: &'a str, id: &str) -> Option<&'a str> {
    let stem = key
        .strip_suffix(call_segment(id).as_ref())?
        .strip_suffix('/')?;
    stem.rsplit('/').next().filter(|mid| !mid.is_empty())
}

/// How the steps of one conversation of the agent are named as messages of the chat.
///
/// The agent numbers its steps from 0 in every conversation. A chat that leaves Antigravity
/// and comes back goes on in a new conversation, while the messages of the first one stay in
/// the chat's sealed history. Message ids are unique in a chat, so the steps of a conversation
/// that holds only the messages after a border name their conversation too.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StepNames {
    /// Everything before the step's number.
    prefix: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StepIdStyle {
    Plain,
    AfterBorder,
}

/// A kept journal numbers the steps but does not store their runner IDs. Only
/// one naming pattern in this chat is evidence for applying per-message facts.
pub struct StepIdEvidence {
    plain: StepNames,
    prefixed: StepNames,
    found: Option<StepIdStyle>,
    ambiguous: bool,
}

impl StepIdEvidence {
    pub fn new(conversation: uuid::Uuid) -> Self {
        Self {
            plain: StepNames::plain(),
            prefixed: StepNames::after_border(conversation),
            found: None,
            ambiguous: false,
        }
    }

    pub fn observe(&mut self, mid: &str) {
        let style = if self.plain.index(mid).is_some() {
            StepIdStyle::Plain
        } else if self.prefixed.index(mid).is_some() {
            StepIdStyle::AfterBorder
        } else {
            let foreign = mid
                .strip_prefix("step-")
                .and_then(|tail| tail.split_once('-'));
            if foreign.is_some_and(|(prefix, index)| {
                prefix.len() == 8
                    && prefix.bytes().all(|byte| byte.is_ascii_hexdigit())
                    && index
                        .parse::<i64>()
                        .is_ok_and(|idx| idx >= 0 && idx.to_string() == index)
            }) {
                self.ambiguous = true;
            }
            return;
        };
        self.ambiguous |= self.found.is_some_and(|old| old != style);
        self.found = Some(style);
    }

    pub fn names(self, attested: Option<StepIdStyle>) -> Option<StepNames> {
        let style = if self.ambiguous {
            attested
        } else {
            self.found.or(attested)
        }?;
        Some(match style {
            StepIdStyle::Plain => self.plain,
            StepIdStyle::AfterBorder => self.prefixed,
        })
    }
}

#[cfg(test)]
#[test]
fn kept_part_step_ids_need_one_matching_style_or_an_attestation() {
    let conversation = "12345678-2222-4333-8444-555555555555".parse().unwrap();
    let evidence = |ids: &[&str], attested| {
        let mut evidence = StepIdEvidence::new(conversation);
        for id in ids {
            evidence.observe(id);
        }
        evidence.names(attested)
    };
    let plain = StepNames::plain();
    let prefixed = StepNames::after_border(conversation);
    assert_eq!(evidence(&[], None), None);
    assert_eq!(
        evidence(&["step-0", "other-message"], None),
        Some(plain.clone())
    );
    assert_eq!(evidence(&["step-12345678-5"], None), Some(prefixed.clone()));
    assert_eq!(evidence(&["step-0", "step-12345678-5"], None), None);
    assert_eq!(
        evidence(&["step-0", "step-12345678-5"], Some(StepIdStyle::Plain)),
        Some(plain)
    );
    assert_eq!(
        evidence(&["step-00000000-0", "step-12345678-5"], None),
        None
    );
    assert_eq!(
        evidence(&["step-00000000-0"], Some(StepIdStyle::AfterBorder)),
        Some(prefixed)
    );
}

impl StepNames {
    /// `step-<N>`: the names in a chat that began on Antigravity, or moved here whole.
    pub fn plain() -> Self {
        Self {
            prefix: "step-".into(),
        }
    }

    /// `step-<first 8 hex digits of the conversation's id>-<N>`: the names in a chat that moved
    /// here without its closed messages.
    pub fn after_border(conversation: uuid::Uuid) -> Self {
        let id = conversation.simple().to_string();
        Self {
            prefix: format!("step-{}-", &id[..8]),
        }
    }

    /// The message id of step `idx`.
    pub fn mid(&self, idx: i64) -> String {
        format!("{}{idx}", self.prefix)
    }

    /// The step that message `mid` is. `None` when this conversation has no step of that name,
    /// also when `mid` is a step of another conversation of the chat.
    pub fn index(&self, mid: &str) -> Option<i64> {
        let number = mid.strip_prefix(&self.prefix)?;
        let index = number.parse::<i64>().ok()?;
        (index >= 0 && index.to_string() == number).then_some(index)
    }
}

/// The plan's own name for the agent's tool `name` (`echo` for `mcp_thalamus_echo`), or
/// `None` for one of the agent's own tools, which the module's MCP server never serves.
pub fn plan_tool_name(name: &str) -> Option<&str> {
    name.strip_prefix(PLAN_TOOL_PREFIX)
        .filter(|plan| !plan.is_empty())
}

/// The name readers see for the agent's tool `name`: a plan tool's plan name, as every
/// other host names it, and any other tool's name unchanged.
pub fn reader_tool_name(name: &str) -> &str {
    plan_tool_name(name).unwrap_or(name)
}

fn parts(value: &Value) -> impl Iterator<Item = &Value> {
    value["parts"].as_array().into_iter().flatten()
}

/// `stored`, a tool result's text as the agent keeps it, without the notes the module's tool
/// server added to its end, and which of `notes` it holds. `notes` are the texts added, each
/// with the separator before it, in the order they were added. Only the end is looked at, so
/// the same words in the tool's own output are left alone.
pub fn without_notes<'a>(stored: &'a str, notes: &[&str]) -> (&'a str, Vec<usize>) {
    let mut rest = stored;
    let mut held = Vec::new();
    while let Some(at) = (0..notes.len())
        .rev()
        .find(|at| !held.contains(at) && rest.ends_with(notes[*at]))
    {
        rest = &rest[..rest.len() - notes[at].len()];
        held.push(at);
    }
    held.reverse();
    (rest, held)
}

/// The text of the result that tool step `row` holds: what the tool answered, or its error.
pub fn result_text(row: &Value) -> Option<&str> {
    let response = &row["parts"][0]["functionResponse"]["response"];
    response["output"].as_str().or(response["error"].as_str())
}

/// Take `notes` off the end of tool step `row`'s result ([`without_notes`]).
pub(crate) fn strip_notes(row: &mut Value, notes: &[&str]) {
    let Some(text) = result_text(row) else {
        return;
    };
    let (rest, held) = without_notes(text, notes);
    if held.is_empty() {
        return;
    }
    let rest = Value::from(rest);
    let response = &mut row["parts"][0]["functionResponse"]["response"];
    let field = if response["output"].is_string() {
        "output"
    } else {
        "error"
    };
    response[field] = rest;
}

/// The final statuses of a step that ended before its tool answered: the agent's INVALID,
/// CANCELED (the turn was stopped) and INTERRUPTED (`CortexStepStatus`).
const ENDED_UNANSWERED: [u64; 3] = [4, 6, 12];

/// The final statuses of a reply that broke off: those above and ERROR. The agent runs none of
/// its calls, so a call without a tool step of its own never gets one.
const BROKEN_OFF: [u64; 4] = [4, 6, 7, 12];

/// The final statuses of a step whose tool answered: the agent's DONE, and CLEARED, which it
/// gives such a step when it empties it.
const ANSWERED: [u64; 2] = [3, 5];

/// The call that the tool step `row` ran, when its tool finished and answered nothing. The agent
/// stores no text for an empty answer, so the step has no `functionResponse`, as a step that is
/// still running has none.
pub fn answered_nothing(row: &Value) -> Option<&str> {
    let status = row["status"].as_u64()?;
    let answer = parts(row).any(|part| part.get("functionResponse").is_some());
    if row["kind"] != "tool" || !ANSWERED.contains(&status) || answer {
        return None;
    }
    row["toolCallId"].as_str().filter(|id| !id.is_empty())
}

/// What [`results`] has for a call whose tool [`answered_nothing`].
pub(crate) static NOTHING: LazyLock<Value> = LazyLock::new(|| json!({"response":{"output":""}}));

/// The `functionResponse` to each call among `rows`, by the step that made the call and the call's id:
/// null for a call that ended without one, which the agent stores as a tool step without a
/// result, or without any step when the reply that asked for it broke off. The id alone doesn't name a call: a chat moved here may use one again in a later
/// step, as OpenCode 2's models do, and each call then has the response that follows it.
pub(crate) fn results<R: Borrow<Value>>(rows: &[R]) -> HashMap<(&str, &str), &Value> {
    static UNANSWERED: Value = Value::Null;
    let mut callers: HashMap<&str, &str> = HashMap::new();
    let mut results = HashMap::new();
    for row in rows {
        let row = row.borrow();
        let mid = row["id"].as_str().unwrap_or_default();
        let has_status = |ended: &[u64]| {
            let status = row["status"].as_u64();
            status.is_some_and(|status| ended.contains(&status))
        };
        let broken_off = row["kind"] == "model" && has_status(&BROKEN_OFF);
        for part in parts(row) {
            if let Some(id) = part["functionCall"]["id"].as_str() {
                callers.insert(id, mid);
                if broken_off {
                    results.insert((mid, id), &UNANSWERED);
                }
            } else if let Some(response) = part.get("functionResponse") {
                let id = response["id"].as_str().unwrap_or_default();
                if let Some(&caller) = callers.get(id) {
                    results.insert((caller, id), response);
                }
            }
        }
        if let Some(id) = answered_nothing(row) {
            if let Some(&caller) = callers.get(id) {
                results.entry((caller, id)).or_insert(&NOTHING);
            }
        }
        let ended = row["kind"] == "tool" && has_status(&ENDED_UNANSWERED);
        if let Some(id) = row["toolCallId"].as_str().filter(|_| ended) {
            if let Some(&caller) = callers.get(id) {
                results.entry((caller, id)).or_insert(&UNANSWERED);
            }
        }
    }
    results
}

/// The picture that `data` names by reference, as a step with picture rows shows it
/// (`crate::runner::step_pictures`).
fn named_picture(data: &Value) -> Option<FileMedia> {
    if data["type"] != "media_ref" {
        return None;
    }
    let mut media = FileMedia::inline(data["mime"].as_str()?, data["byte_size"].as_u64());
    media.width = data["width"].as_u64();
    media.height = data["height"].as_u64();
    Some(media)
}

pub(super) fn entries<R: Borrow<Value>>(
    rows: &[R],
    first: u64,
    known: &Known,
) -> Result<Vec<Entry>, Unreadable> {
    let results = results(rows);
    rows.iter()
        .enumerate()
        .map(|(index, row)| {
            let row = row.borrow();
            let mid = row["id"].as_str().ok_or_else(|| Unreadable {
                message: format!("#{index}"),
                reason: "step has no id",
            })?;
            entry(
                row,
                mid,
                row["createdAt"].as_u64().unwrap_or_default(),
                first + index as u64,
                known,
                &results,
            )
        })
        .collect()
}

pub(crate) fn entry(
    row: &Value,
    mid: &str,
    written_at: u64,
    ordinal: u64,
    known: &Known,
    results: &HashMap<(&str, &str), &Value>,
) -> Result<Entry, Unreadable> {
    let role = match row["role"].as_str() {
        Some("model") => Role::Assistant,
        Some("user") => Role::User,
        Some("system") => Role::System,
        _ => {
            return Err(Unreadable {
                message: mid.into(),
                reason: "step has an unknown role",
            })
        }
    };
    let parts = parts(row)
        .enumerate()
        .filter_map(|(index, part)| {
            let position = index.to_string();
            let (id, body) =
                if let Some(text) = part["text"].as_str().filter(|text| !text.is_empty()) {
                    let body = if part["thought"] == true {
                        PartBody::Reasoning {
                            text: Some(text.into()),
                            text_bytes: Some(text.len() as u64),
                        }
                    } else {
                        let text = match role {
                            Role::Assistant => next_turn::without_next_turn(text),
                            _ => text,
                        };
                        PartBody::Text { text: text.into() }
                    };
                    (position.as_str(), body)
                } else if let Some(media) = part.get("inlineData").and_then(named_picture) {
                    (position.as_str(), PartBody::File(media))
                } else if let Some(inline) = part.get("inlineData") {
                    let mime = inline["mimeType"].as_str()?;
                    let data = inline["data"].as_str()?;
                    let padding = data.bytes().rev().take_while(|&b| b == b'=').count() as u64;
                    let mut media =
                        FileMedia::inline(mime, (data.len() as u64 / 4 * 3).checked_sub(padding));
                    if known.media_sizes.contains(mid) {
                        super::media::describe(&mut media, Some(data));
                    }
                    (position.as_str(), PartBody::File(media))
                } else {
                    let call = part.get("functionCall")?;
                    let id = call["id"].as_str()?;
                    let name = call["name"].as_str()?;
                    let result = results.get(&(mid, id)).copied();
                    let (status, output) = match result.map(|result| &result["response"]) {
                        None => (ToolStatus::Running, None),
                        Some(response) => match response["output"].as_str() {
                            Some(output) if response["error"].is_null() => {
                                (ToolStatus::Completed, Some(output))
                            }
                            _ => (ToolStatus::Error, response["error"].as_str()),
                        },
                    };
                    let delivered = known
                        .delivered
                        .get(&format!("{mid}/{id}"))
                        .cloned()
                        .unwrap_or_default();
                    // The agent keeps a note as the end of the result that carried it. The
                    // part lists it as delivered, so its output is the tool's own words.
                    let notes: Vec<String> = delivered
                        .iter()
                        .filter_map(|note| note.text.as_deref())
                        .map(|text| format!("\n\n{text}"))
                        .collect();
                    let notes: Vec<&str> = notes.iter().map(String::as_str).collect();
                    let output = output.map(|output| without_notes(output, &notes).0);
                    let mut tool = ToolPart::new(id, name, call["args"].clone(), status)
                        .with_output_format(OutputFormat::Text)
                        .with_delivered(delivered);
                    if let Some(output) = output {
                        tool = tool
                            .with_output_bytes(output.len() as u64)
                            .with_output(output);
                    }
                    let pictures: Vec<Attachment> = result
                        .and_then(|result| result["parts"].as_array())
                        .into_iter()
                        .flatten()
                        .enumerate()
                        .filter_map(|(at, picture)| {
                            let media = named_picture(&picture["inlineData"])?;
                            Some(Attachment::new(at.to_string(), AttachmentItem::File(media)))
                        })
                        .collect();
                    if !pictures.is_empty() {
                        tool = tool.with_attachments(pictures);
                    }
                    (id, PartBody::Tool(tool))
                };
            // A signature seals the model's own words: Gemini checks a signed text as it
            // was sent. A call's signature covers only the call, and its result is a part
            // of the next user turn, so the call's result can still be edited; the
            // gateway's render keeps the call's signature, or puts Google's placeholder in
            // its place when it edits the call.
            let signed = part["thoughtSignature"]
                .as_str()
                .is_some_and(|signature| !signature.is_empty());
            let seal = if signed && !matches!(body, PartBody::Tool(_)) {
                Seal::Signed
            } else {
                Seal::None
            };
            Some(Part::new(id, body).with_seal(seal))
        })
        .collect();
    // The agent stores every prompt alike, so these two facts, which the runner keeps beside
    // the send, are all that tells a module's reminder or another agent's words from the
    // person's own.
    let (notice, speaks_for) = match role {
        Role::User => (
            known.notices.get(mid).cloned(),
            known.speaks_for.get(mid).cloned(),
        ),
        _ => (None, None),
    };
    let mut entry = Entry::new(ordinal, mid, role, known.written_at(mid, written_at), parts);
    if let Some(notice) = notice {
        entry = entry.with_notice(notice);
    }
    entry.speaks_for = speaks_for;
    Ok(entry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn antigravity_steps_are_named_after_their_conversation_only_after_a_border() {
        let plain = StepNames::plain();
        assert_eq!(plain.mid(0), "step-0");
        assert_eq!(plain.mid(12), "step-12");
        assert_eq!(plain.index("step-12"), Some(12));

        let id = "a0d2ad85-1f3b-4c5d-8e9f-001122334455";
        let returned = StepNames::after_border(id.parse().unwrap());
        assert_eq!(returned.mid(0), "step-a0d2ad85-0");
        assert_eq!(returned.mid(12), "step-a0d2ad85-12");
        assert_eq!(returned.index("step-a0d2ad85-12"), Some(12));
    }

    /// A name of another stay must not find the step with the same number here. The first 8
    /// digits of an id can all be decimal ones, which must not read as a step's number.
    #[test]
    fn antigravity_step_of_another_conversation_is_not_in_this_one() {
        let names = |id: &str| StepNames::after_border(id.parse().unwrap());
        let returned = names("a0d2ad85-1f3b-4c5d-8e9f-001122334455");
        let other = names("12345678-1f3b-4c5d-8e9f-001122334455");
        for foreign in [StepNames::plain(), other.clone()] {
            assert_eq!(returned.index(&foreign.mid(12)), None);
            assert_eq!(foreign.index(&returned.mid(12)), None);
        }
        assert_eq!(StepNames::plain().index(&other.mid(12)), None);
    }

    #[test]
    fn antigravity_malformed_step_names_name_no_step() {
        let returned = StepNames::after_border(uuid::Uuid::nil());
        for (names, prefix) in [(StepNames::plain(), "step-"), (returned, "step-00000000-")] {
            for number in [
                "",
                "-1",
                "+1",
                "01",
                "1 ",
                "1x",
                "1-2",
                "99999999999999999999",
            ] {
                assert_eq!(
                    names.index(&format!("{prefix}{number}")),
                    None,
                    "{number:?}"
                );
            }
            for name in ["", "12", "msg_12", "step", "Step-12", " step-12"] {
                assert_eq!(names.index(name), None, "{name:?}");
            }
        }
    }

    #[test]
    fn antigravity_reader_names_strip_only_the_plan_tool_prefix() {
        assert_eq!(plan_tool_name("mcp_thalamus_echo"), Some("echo"));
        assert_eq!(reader_tool_name("mcp_thalamus_echo"), "echo");
        // The agent's own tools, and a bare prefix, keep their names.
        for name in ["manage_task", "mcp_other_echo", "mcp_thalamus_", "echo"] {
            assert_eq!(plan_tool_name(name), None, "{name}");
            assert_eq!(reader_tool_name(name), name);
        }
    }

    #[test]
    fn antigravity_maps_a_checkpoint_and_joins_a_separate_tool_result() {
        let rows = [
            json!({"id":"step-2","role":"model","parts":[{"functionCall":{"id":"arrow","name":"echo","args":{"text":"hi"}}}]}),
            json!({"id":"step-3","role":"user","parts":[{"functionResponse":{"id":"arrow","name":"echo","response":{"output":"echo: hi"}}}]}),
            json!({"id":"step-4","role":"system","parts":[{"text":"checkpoint summary"}]}),
        ];
        let mapped = entries(&rows, 3, &Known::default()).unwrap();
        assert_eq!(mapped.len(), 3);
        let PartBody::Tool(tool) = &mapped[0].parts[0].body else {
            panic!("expected a tool part")
        };
        assert_eq!(tool.output.as_deref(), Some("echo: hi"));
        assert_eq!(tool.status, ToolStatus::Completed);
        assert!(mapped[1].parts.is_empty());
        assert!(
            matches!(&mapped[2].parts[0].body, PartBody::Text { text } if text == "checkpoint summary")
        );
    }

    #[test]
    fn a_turn_the_model_made_up_is_no_part_of_its_reply() {
        let text = "sent\nuser\n<USER_REQUEST>\nNobody sent this";
        let rows = [
            json!({"id":"step-2","role":"model","parts":[{"text":text}]}),
            json!({"id":"step-3","role":"user","parts":[{"text":text}]}),
        ];
        let mapped = entries(&rows, 1, &Known::default()).unwrap();
        let texts: Vec<&str> = mapped
            .iter()
            .map(|entry| match &entry.parts[0].body {
                PartBody::Text { text } => text.as_str(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(texts, ["sent", text], "a person may write such a text");
    }

    #[test]
    fn notes_come_off_the_end_of_a_result_only() {
        let notes = ["\n\nfirst", "\n\nsecond"];
        assert_eq!(
            without_notes("out\n\nfirst\n\nsecond", &notes),
            ("out", vec![0, 1])
        );
        // The tool's own words stay, also where they are the note's.
        assert_eq!(
            without_notes("a\n\nfirst\n\nfirst", &notes[..1]),
            ("a\n\nfirst", vec![0])
        );
        assert_eq!(
            without_notes("out\n\nfirst more", &notes),
            ("out\n\nfirst more", vec![])
        );
        assert_eq!(without_notes("out\n\nfirst", &notes), ("out", vec![0]));
        let mut failed =
            json!({"parts":[{"functionResponse":{"response":{"error":"no\n\nfirst"}}}]});
        strip_notes(&mut failed, &notes);
        assert_eq!(result_text(&failed), Some("no"));
    }

    #[test]
    fn a_note_stored_with_a_result_is_delivered_with_it_and_no_part_of_its_output() {
        use cortexkit_role_compaction::part::Delivered;
        let rows = [
            json!({"id":"step-2","role":"model","parts":[{"functionCall":{"id":"a","name":"echo","args":{}}}]}),
            json!({"id":"step-3","role":"user","parts":[{"functionResponse":{"id":"a","name":"echo","response":{"output":"out\n\na reminder"}}}]}),
        ];
        let mut known = Known::default();
        known.delivered.insert(
            "step-2/a".into(),
            vec![Delivered::new("magic-context", "a reminder")],
        );
        let mapped = entries(&rows, 1, &known).unwrap();
        let PartBody::Tool(tool) = &mapped[0].parts[0].body else {
            panic!("expected a tool part")
        };
        assert_eq!(tool.output.as_deref(), Some("out"));
        assert_eq!(tool.output_bytes, Some(3));
        assert_eq!(tool.delivered().map(<[_]>::len), Some(1));
    }

    #[test]
    fn antigravity_gives_each_use_of_a_call_id_its_own_result() {
        let call = |mid: &str| json!({"id":mid,"role":"model","parts":[{"functionCall":{"id":"again","name":"echo","args":{}}}]});
        let answer = |mid: &str, output: &str| json!({"id":mid,"role":"user","parts":[{"functionResponse":{"id":"again","name":"echo","response":{"output":output}}}]});
        let rows = [
            call("step-0"),
            answer("step-1", "first"),
            call("step-2"),
            answer("step-3", "second"),
            call("step-4"),
        ];
        let mapped = entries(&rows, 1, &Known::default()).unwrap();
        let output = |at: usize| match &mapped[at].parts[0].body {
            PartBody::Tool(tool) => tool.output.as_deref().map(str::to_owned),
            _ => panic!("expected a tool part"),
        };
        assert_eq!(output(0).as_deref(), Some("first"));
        assert_eq!(output(2).as_deref(), Some("second"));
        assert_eq!(
            output(4),
            None,
            "an unanswered call has no earlier call's result"
        );
    }

    #[test]
    fn a_sent_prompt_keeps_who_sent_it_and_whose_words_it_carries() {
        use cortexkit_role_compaction::read::NoticeOrigin;
        let rows = [
            json!({"id":"step-0","role":"user","parts":[{"text":"my own words"}]}),
            json!({"id":"step-1","role":"user","parts":[{"text":"a reminder"}]}),
        ];
        let origin = NoticeOrigin::new("magic-context").with_template("reminder");
        let mut known = Known::default();
        known.notices.insert("step-1".into(), origin.clone());
        known.speaks_for.insert(
            "step-1".into(),
            serde_json::from_value(json!({"agent_id": "agent-a"})).unwrap(),
        );
        let mapped = entries(&rows, 1, &known).unwrap();
        assert!(mapped[0].notice.is_none() && mapped[0].speaks_for.is_none());
        assert_eq!(mapped[1].notice, Some(origin));
        assert!(mapped[1].speaks_for.is_some());
        let plain = entries(&rows, 1, &Known::default()).unwrap();
        assert_eq!(mapped[0].digest, plain[0].digest);
        assert_ne!(mapped[1].digest, plain[1].digest);
        assert_eq!(mapped[1].parts[0].digest, plain[1].parts[0].digest);
    }

    #[test]
    fn antigravity_maps_an_inline_image_and_joins_a_signed_calls_error() {
        let rows = [
            json!({"id":"step-0","role":"user","parts":[{"text":"image"},{"inlineData":{"mimeType":"image/png","data":"AA=="}}]}),
            json!({"id":"step-1","role":"model","parts":[{"functionCall":{"id":"arrow","name":"echo","args":{"text":"hi"}},"thoughtSignature":"/w=="}]}),
            json!({"id":"step-2","role":"user","parts":[{"functionResponse":{"id":"arrow","name":"echo","response":{"error":"denied"}}}]}),
            json!({"id":"step-3","role":"model","parts":[{"text":"I couldn't run echo.","thoughtSignature":"/g=="}]}),
        ];
        let mapped = entries(&rows, 1, &Known::default()).unwrap();
        let file = &mapped[0].parts[1];
        assert_eq!(file.id, "1");
        let PartBody::File(media) = &file.body else {
            panic!("expected a file part")
        };
        assert!(media.is_image());
        assert_eq!(media.size, Some(1));
        let call = &mapped[1].parts[0];
        assert_eq!(call.id, "arrow");
        assert_eq!(
            call.seal,
            Seal::None,
            "a signed call's result can be edited"
        );
        let PartBody::Tool(tool) = &call.body else {
            panic!("expected a tool part")
        };
        assert_eq!(tool.status, ToolStatus::Error);
        assert_eq!(tool.output.as_deref(), Some("denied"));
        assert!(mapped[2].parts.is_empty());
        assert_eq!(mapped[3].parts[0].seal, Seal::Signed);
    }

    /// A running call would hold a cut back, so a call that ended with its stopped turn
    /// must not look like one.
    #[test]
    fn a_call_that_ended_without_a_result_is_an_error_without_output() {
        for (status, expected) in [
            (2, ToolStatus::Running),
            (4, ToolStatus::Error),
            (6, ToolStatus::Error),
            (12, ToolStatus::Error),
        ] {
            let rows = [
                json!({"id":"step-0","kind":"model","role":"model","status":3,"parts":[{"functionCall":{"id":"call","name":"echo","args":{}}}]}),
                json!({"id":"step-1","kind":"tool","role":"user","status":status,"toolCallId":"call","toolName":"echo","parts":[]}),
            ];
            let mapped = entries(&rows, 1, &Known::default()).unwrap();
            let PartBody::Tool(tool) = &mapped[0].parts[0].body else {
                panic!("expected a tool part")
            };
            assert_eq!(
                (&tool.status, tool.output.as_deref()),
                (&expected, None),
                "{status}"
            );
        }
    }

    /// A tool can answer nothing at all. Such a call is over. If it looked like one that still
    /// runs, no summary could ever replace the messages from it on.
    #[test]
    fn a_call_whose_tool_answered_nothing_is_completed_with_an_empty_output() {
        for (status, expected) in [
            (2, (ToolStatus::Running, None)),
            (3, (ToolStatus::Completed, Some(""))),
            (5, (ToolStatus::Completed, Some(""))),
        ] {
            let rows = [
                json!({"id":"step-0","kind":"model","role":"model","status":3,"parts":[
                    {"functionCall":{"id":"first","name":"echo","args":{}}},
                    {"functionCall":{"id":"call","name":"echo","args":{}}}]}),
                json!({"id":"step-1","kind":"tool","role":"user","status":3,"toolCallId":"first","toolName":"echo",
                    "parts":[{"functionResponse":{"id":"first","name":"echo","response":{"output":"yes"}}}]}),
                json!({"id":"step-2","kind":"tool","role":"user","status":status,"toolCallId":"call","toolName":"echo","parts":[]}),
            ];
            let mapped = entries(&rows, 1, &Known::default()).unwrap();
            let told: Vec<_> = mapped[0]
                .parts
                .iter()
                .map(|part| match &part.body {
                    PartBody::Tool(tool) => (tool.status.clone(), tool.output.as_deref()),
                    _ => panic!("expected a tool part"),
                })
                .collect();
            assert_eq!(
                told,
                [(ToolStatus::Completed, Some("yes")), expected],
                "{status}"
            );
        }
    }

    /// A reply that a stop or a restart broke off has no tool step for its last call. Nothing
    /// answers that call any more, so it must not look like a running one either.
    #[test]
    fn a_call_of_a_reply_that_broke_off_is_an_error_without_output() {
        for (status, expected) in [
            (2, ToolStatus::Running),
            (3, ToolStatus::Running),
            (4, ToolStatus::Error),
            (6, ToolStatus::Error),
            (7, ToolStatus::Error),
            (12, ToolStatus::Error),
        ] {
            let rows = [
                json!({"id":"step-0","kind":"model","role":"model","status":status,"parts":[
                    {"functionCall":{"id":"done","name":"echo","args":{}}},
                    {"functionCall":{"id":"call","name":"echo","args":{}}}]}),
                json!({"id":"step-1","kind":"tool","role":"user","status":3,"toolCallId":"done","toolName":"echo",
                    "parts":[{"functionResponse":{"id":"done","name":"echo","response":{"output":"yes"}}}]}),
                json!({"id":"step-2","kind":"prompt","role":"user","status":3,"parts":[{"text":"go on"}]}),
            ];
            let mapped = entries(&rows, 1, &Known::default()).unwrap();
            let told: Vec<_> = mapped[0]
                .parts
                .iter()
                .map(|part| match &part.body {
                    PartBody::Tool(tool) => (tool.status.clone(), tool.output.as_deref()),
                    _ => panic!("expected a tool part"),
                })
                .collect();
            assert_eq!(
                told,
                [(ToolStatus::Completed, Some("yes")), (expected, None)],
                "{status}"
            );
        }
    }
}
