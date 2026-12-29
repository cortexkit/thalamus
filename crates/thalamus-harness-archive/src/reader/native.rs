//! Model Runner's own stored messages, as closed messages.
//!
//! Model Runner serves its sessions from the same records, so what is read here has to say the
//! same as its own `session.entries` and `session.read`: a chat that moves here keeps every
//! digest and every fact. Its library joins a calling message with the one that holds the
//! results. A person's or a harness's mark that only an archive has isn't expected here.

mod blocks;

use std::collections::{HashMap, VecDeque};

use blocks::{numbers, output_of, project_file, usage};
use broca_neutral::NeutralMessage;
use broca_protocol::content::{ContentBlock, EncryptedReasoningFormat, Role as StoredRole};
use broca_session_store::record::{CallFacts, EntryFacts};
use broca_session_store::session::StoredEntry;
use cortexkit_compaction_view::clean::clean_reply_for_plan;
use cortexkit_role_compaction::part::{
    Delivered, Opaque, Part, PartBody, RideForm, Seal, ToolInput, ToolPart, ToolStatus,
};
use cortexkit_role_compaction::read::{entry_digest, Entry, NoticeOrigin, Role};
use cortexkit_role_compaction::view::AppliedView;
use serde_json::{json, Map, Value};

use super::ClosedRow;
use crate::{unsupported, ArchiveError, MODEL_RUNNER};

/// The version of the reply cleaning that Model Runner serves its entries with.
const CLEANED_FOR_PLAN: u32 = 3;

/// The closed row of `stored`. `next` is the message after it, where the part has one.
pub(crate) fn decode(
    stored: &StoredEntry,
    next: Option<&StoredEntry>,
) -> Result<ClosedRow, ArchiveError> {
    let ordinal = stored.ordinal;
    let missing = |what: &str| unsupported(ordinal, format!("the stored message has no {what}"));
    let facts = stored
        .state
        .facts
        .as_deref()
        .ok_or_else(|| missing("facts"))?;
    let written_at = facts.written_at_ms.ok_or_else(|| missing("time"))?;
    let marks = facts.marks.as_deref();
    let marked = |name: &str| marks.and_then(|marks| marks.get(name)) == Some(&Value::Bool(true));
    let speaks_for = marks.and_then(|marks| marks.get("speaks_for")).cloned();
    let speaker = speaks_for
        .clone()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| unsupported(ordinal, "stored speaker mark is invalid"))?;

    let mut entry = Entry::new(
        ordinal,
        &facts.mid,
        match stored.message.role {
            StoredRole::Assistant => Role::Assistant,
            // The results stand on the calling message, so an entry that only holds results has
            // no parts. Its role is the one that `broca_neutral::read_closed` gives it. The
            // digest covers it, and a chat's prompt cache hangs on that: it must never change.
            StoredRole::User | StoredRole::Tool => Role::User,
            StoredRole::System => Role::System,
        },
        written_at,
        parts(stored, facts)?,
    );
    let legacy = facts.notice.as_deref();
    let sender = legacy.map(|notice| notice.sender.as_str());
    let sender = match marks {
        Some(_) => facts.sender.as_deref().or(sender),
        None => sender,
    };
    let agent_words = speaks_for.is_some() && !marked("notice");
    if let Some(sender) = sender.filter(|_| !agent_words) {
        let mut origin = NoticeOrigin::new(sender);
        origin.template = legacy.and_then(|notice| notice.template.clone());
        origin.keep = marked("keep");
        entry.notice = Some(origin);
    }
    entry.speaks_for = speaker.filter(|_| stored.message.role == StoredRole::User);
    entry.completed_at = completed_at(stored, facts);
    entry.usage = facts.usage.map(usage);
    let under = facts.generated_under.as_ref();
    entry.generated_under =
        under.map(|view| AppliedView::new(view.version, view.checksum.as_str()));
    let numbered = numbers(ordinal, &stored.message, facts)?;
    for part in &mut entry.parts {
        let block = part.id.parse::<usize>().expect("an id is a position");
        part.tag = numbered[block];
    }
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);

    let served = match facts.no_display_facts {
        Some(true) => {
            let mut served = Map::new();
            add(&mut served, "written_at", facts.written_at_ms);
            served
        }
        _ => display_facts(stored, facts, next, speaks_for),
    };
    let message = serde_json::to_value(&*stored.message)
        .map_err(|_| unsupported(ordinal, "the stored message is not JSON"))?;
    Ok(ClosedRow {
        closed: NeutralMessage {
            entry,
            left_out: Default::default(),
            tag_base: Some(facts.tag_base),
            facts: served,
            results: Vec::new(),
            results_inline: false,
            result_forms: Vec::new(),
            media: Vec::new(),
            signatures: Vec::new(),
            listed: true,
        },
        message,
    })
}

/// When the model finished the message: known once each of its calls has a result.
fn completed_at(stored: &StoredEntry, facts: &EntryFacts) -> Option<u64> {
    if stored.message.role != StoredRole::Assistant || !facts.native {
        return None;
    }
    let mut results = results(stored);
    let answered = stored.message.content.iter().all(|block| match block {
        ContentBlock::ToolCall(call) => results
            .get_mut(call.tool_call_id.0.as_str())
            .and_then(VecDeque::pop_front)
            .is_some(),
        _ => true,
    });
    facts.written_at_ms.filter(|_| answered)
}

type Results<'a> = HashMap<&'a str, VecDeque<&'a broca_protocol::content::ToolResult>>;

/// The results in the message after `stored`, by call id. A model can use one id twice.
fn results(stored: &StoredEntry) -> Results<'_> {
    let mut results = Results::new();
    for block in stored.next.iter().flat_map(|next| &next.content) {
        if let ContentBlock::ToolResult(result) = block {
            let id = result.tool_call_id.0.as_str();
            results.entry(id).or_default().push_back(result);
        }
    }
    results
}

fn parts(stored: &StoredEntry, facts: &EntryFacts) -> Result<Vec<Part>, ArchiveError> {
    let ordinal = stored.ordinal;
    let mut results = results(stored);
    let mut parts = Vec::new();
    for (block, content) in stored.message.content.iter().enumerate() {
        let (body, seal) = match content {
            ContentBlock::Text { text } | ContentBlock::TextWithState { text, .. } => {
                if text.is_empty() {
                    continue;
                }
                let text = match stored.message.role {
                    StoredRole::Assistant => clean_reply_for_plan(CLEANED_FOR_PLAN, text)
                        .ok_or_else(|| unsupported(ordinal, "a reply can't be cleaned"))?
                        .text
                        .into(),
                    _ => text.as_str().into(),
                };
                (PartBody::Text { text }, Seal::None)
            }
            ContentBlock::Reasoning { text, signature } => (
                PartBody::Reasoning {
                    text: Some(text.as_str().into()),
                    text_bytes: Some(text.len() as u64),
                },
                if signature.is_some() {
                    Seal::Signed
                } else {
                    Seal::None
                },
            ),
            ContentBlock::RedactedReasoning {
                provider_format, ..
            } => (
                PartBody::Reasoning {
                    text: None,
                    text_bytes: None,
                },
                match provider_format {
                    Some(
                        EncryptedReasoningFormat::OpenAiResponses
                        | EncryptedReasoningFormat::OpenAiResponsesChatgpt
                        | EncryptedReasoningFormat::OpenRouter,
                    ) => Seal::Encrypted,
                    _ => Seal::Signed,
                },
            ),
            ContentBlock::ToolCall(call) => {
                let input = ToolInput::from_text(call.input.shared_text())
                    .map_err(|_| unsupported(ordinal, "stored tool input is not JSON"))?;
                let id = call.tool_call_id.0.as_str();
                // A message in a sealed part is over, so a call without a result stays without.
                let mut tool = ToolPart::new(id, &call.tool_name, input, ToolStatus::Error);
                if let Some(result) = results.get_mut(id).and_then(VecDeque::pop_front) {
                    let output = output_of(ordinal, result)?;
                    let attachments = output.attachments();
                    tool.status = output.status;
                    tool.output_format = output.format;
                    tool = tool
                        .with_output_bytes(output.text.len() as u64)
                        .with_output(output.text)
                        .with_attachments(attachments);
                }
                tool.set_delivered(delivered(stored, block));
                let seal = match call.thought_signature {
                    Some(_) => Seal::Signed,
                    None => Seal::None,
                };
                (PartBody::Tool(tool), seal)
            }
            ContentBlock::ToolResult(_) => continue,
            ContentBlock::Media(media) => (PartBody::File(project_file(media)), Seal::None),
            ContentBlock::ProviderFallback { raw, .. } => {
                let mut opaque = Opaque::new("anthropic.fallback");
                if let Some(raw) = raw {
                    opaque = opaque.with_size(raw.len() as u64);
                }
                (PartBody::Opaque(opaque), Seal::None)
            }
            ContentBlock::ProviderItem { data, .. } => {
                let opaque = Opaque::new("openai.persistent_item").with_size(data.len() as u64);
                (PartBody::Opaque(opaque), Seal::None)
            }
        };
        let part = Part::new(block.to_string(), body);
        parts.push(match seal {
            Seal::None => part,
            seal => part.with_seal(seal),
        });
    }
    debug_assert_eq!(facts.ordinal, ordinal);
    Ok(parts)
}

/// The sends that rode on the result of the call in block `block`.
fn delivered(stored: &StoredEntry, block: usize) -> Vec<Delivered> {
    let rides = stored.state.delivered.iter();
    rides
        .filter(|ride| ride.part as usize == block)
        .filter_map(|ride| {
            let notice = ride.notice.as_ref()?;
            let text = ride.text.strip_prefix("\n\n").unwrap_or(&ride.text);
            let mut delivered = Delivered::new(&notice.sender, text);
            if let Some(envelope) = &ride.ride {
                delivered.sender.clone_from(&envelope.sender);
                delivered.send_id = Some(ride.send_id.clone().unwrap_or_default());
                let forms = envelope.forms.iter();
                delivered.forms = Some(
                    forms
                        .filter_map(|form| match form.as_str() {
                            "tool_result" => Some(RideForm::ToolResult),
                            "turn_system" => Some(RideForm::TurnSystem),
                            _ => None,
                        })
                        .collect(),
                );
            }
            delivered.template.clone_from(&notice.template);
            Some(delivered)
        })
        .collect()
}

/// What `session.read` serves beside the message.
fn display_facts(
    stored: &StoredEntry,
    facts: &EntryFacts,
    next: Option<&StoredEntry>,
    speaks_for: Option<Value>,
) -> Map<String, Value> {
    let role = stored.message.role;
    let mut served = Map::new();
    let blocks = 0..stored.message.content.len();
    served.insert(
        "part_keys".into(),
        blocks.map(|at| Value::String(at.to_string())).collect(),
    );
    add(&mut served, "written_at", facts.written_at_ms);
    add(&mut served, "created_at", facts.created_at_ms);
    add(&mut served, "completed_at", completed_at(stored, facts));
    let run_of = |entry: &StoredEntry| entry.state.facts.as_ref()?.run_id.clone();
    if let Some(run) = facts.run_id.as_deref() {
        let mut attributed = json!({"run_id": run, "episode": run});
        // A run's messages stand together, so its last one is the one the next doesn't share.
        // The part's last message has no next one here: `final` stays out, and whoever knows
        // the chat's next message adds it ([`super::ClosedRow::set_next_run`]).
        if let Some(next) = next {
            attributed["final"] = json!(run_of(next).as_deref() != Some(run));
        }
        served.insert("run".into(), attributed);
    }
    if let Some(mode) = facts.delivery_mode.as_deref() {
        served.insert("delivered_as".into(), json!({"mode": mode}));
    }
    if let Some(sender) = facts.sender.as_deref() {
        served.insert("sender".into(), json!(sender));
        add(&mut served, "send_id", facts.send_id.as_deref());
    }
    if role == StoredRole::User {
        let id = facts.client_message_id.as_deref();
        add(&mut served, "client_message_id", id);
    }
    add(&mut served, "speaks_for", speaks_for);
    for mark in ["notice", "keep"] {
        let marks = facts.marks.as_deref();
        if marks.and_then(|marks| marks.get(mark)) == Some(&Value::Bool(true)) {
            served.insert(mark.into(), Value::Bool(true));
        }
    }
    if !facts.reasoning_summaries.is_empty() {
        let summaries = json!(facts.reasoning_summaries);
        served.insert("reasoning_summaries".into(), summaries);
    }
    if role == StoredRole::Assistant {
        let stamp = facts.rich_ui.as_deref().filter(|_| facts.run_id.is_some());
        let stamp = stamp
            .map(|stamp| json!({"dialect": stamp.dialect, "catalog_digest": stamp.catalog_digest}));
        add(&mut served, "rich_ui", stamp);
        add(&mut served, "reply_method", facts.reply_method.as_deref());
        add(
            &mut served,
            "turn_end_word",
            facts.reply().turn_end_word.as_ref(),
        );
        let model = broca_neutral::reply_model(&stored.message, facts);
        add(&mut served, "reply_model", model);
    }
    if !facts.notices.is_empty() {
        let notices = facts.notices.iter().map(|notice| {
            let mut shown = Map::from_iter([
                ("part".into(), json!(notice.part)),
                ("call_key".into(), json!(notice.call_key)),
                ("call_carrier".into(), json!(MODEL_RUNNER)),
                ("send_id".into(), json!(notice.send_id)),
                ("sender".into(), json!(notice.sender)),
                ("text".into(), json!(notice.text)),
                ("delivered_as".into(), json!("tool_result")),
            ]);
            add(&mut shown, "speaks_for", notice.speaks_for.as_ref());
            Value::Object(shown)
        });
        served.insert("notices".into(), notices.collect());
    }
    let calls = calls(stored);
    let attributes = calls.iter().map(|(id, call)| {
        let mut item = named(id, *call);
        item.insert("indeterminate".into(), Value::Bool(false));
        let sent_to = call.and_then(|call| call.dispatched_to.as_deref());
        add(&mut item, "dispatched_to", sent_to);
        let route = call.and_then(|call| call.tool_route.as_ref());
        add(&mut item, "tool_route", route.map(|route| route.parse()));
        Value::Object(item)
    });
    served.insert("tool_calls".into(), attributes.collect());
    if !calls.is_empty() {
        let times = calls.iter().map(|(id, call)| {
            let mut item = named(id, *call);
            if let Some(call) = call {
                add(&mut item, "schema_pin", call.schema_pin.as_deref());
                add(&mut item, "started_at", call.dispatched_at_ms);
                add(&mut item, "finished_at", call.finished_at_ms);
                let reason = call.unanswered.map(|reason| reason.as_str());
                add(&mut item, "unanswered", reason);
            }
            Value::Object(item)
        });
        served.insert("tool_times".into(), times.collect());
    }
    served
}

/// The ids and the key of a call. A key without a carrier was made by Model Runner.
fn named(id: &str, call: Option<&CallFacts>) -> Map<String, Value> {
    let carrier = call.and_then(|call| call.carrier.as_deref());
    let mut item = Map::from_iter([
        ("tool_call_id".to_owned(), json!(id)),
        (
            "call_carrier".to_owned(),
            json!(carrier.unwrap_or(MODEL_RUNNER)),
        ),
    ]);
    add(&mut item, "call_key", call.map(|call| &call.call_key));
    item
}

/// The message's calls in order, each with what the turn recorded about it. The records follow
/// the calls, so a repeated id finds each copy's own.
fn calls(stored: &StoredEntry) -> Vec<(&str, Option<&CallFacts>)> {
    let recorded = stored.state.turn.iter().flat_map(|turn| &turn.calls);
    let mut recorded = recorded.peekable();
    let calls = stored
        .message
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolCall(call) => Some(&call.tool_call_id),
            _ => None,
        });
    calls
        .map(|id| {
            let call = recorded.next_if(|call| call.tool_call_id == *id);
            (id.0.as_str(), call)
        })
        .collect()
}

/// Add a member that has a value.
fn add<T: serde::Serialize>(map: &mut Map<String, Value>, name: &str, value: Option<T>) {
    if let Some(value) = value {
        map.insert(name.into(), json!(value));
    }
}
