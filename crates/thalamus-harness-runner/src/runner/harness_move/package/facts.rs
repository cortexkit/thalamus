//! What `session.read` serves beside a message, for the package's entry (the contract's
//! `harness_move.entry_facts`), so that an app shows a moved message as it did before.
//!
//! The facts have the values of a closed row, but name parts as the package does: a word is a
//! part id of the entry, and a number a position in the message that the package's result slots
//! rebuild. A closed row counts otherwise where a harness keeps a result inside its call, as
//! OpenCode 2 does: there the result is a block of its own after the call, in the package it
//! isn't. The archive's own normal form gives the closed row's positions, and
//! [`Places`] leads back from them.

use crate::runner::closed::{message_refusal, name_by_position};
use crate::runner::harness_move::pi::REDACTED;
use crate::runner::{thinking, Refusal};
use cortexkit_role_compaction::part::{PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry as NeutralEntry, Role};
use cortexkit_role_llm_runner::harness_move::EntryFacts;
use cortexkit_role_llm_runner::read::DisplayReasoning;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use thalamus_harness_archive::{normalize, ClosedMessage, NeutralMessage};

/// What the name of a frame's own mark has after the part's position.
const FRAME_EDGE: &str = "#host_frame:";

/// The longest file name a read serves, in bytes.
const FILE_NAME_BYTES: usize = 1024;

/// The message's facts, or `None` for a message that `session.read` doesn't list and for one
/// without any.
pub(super) fn of(source: &ClosedMessage) -> Result<Option<EntryFacts>, Refusal> {
    Ok(told(source)?.map(|told| told.facts))
}

/// A message's facts, and what is needed to give its parts other names.
#[derive(Clone, Debug, Default)]
pub(in crate::runner::harness_move) struct Told {
    pub facts: EntryFacts,
    /// The calls whose arguments arrived incomplete, by call id. A read says so beside the
    /// call's times, and the contract's facts have no member for it.
    pub incomplete_calls: Vec<String>,
    /// What stands at each position that a number in the facts names.
    pub slots: Vec<Slot>,
    /// The part and the call id of each call, in order: the order of the facts about calls.
    pub calls: Vec<(String, String)>,
    /// The message's own parts, in order, and whether each is a text.
    pub parts: Vec<(String, bool)>,
    /// The words of a reply's reasoning, in order.
    pub thoughts: Vec<Thought>,
}

/// One block of a reply's reasoning that shows words.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::runner::harness_move) struct Thought {
    /// The message's part that it is. `None` for one that already stood only beside the message.
    pub part: Option<String>,
    /// How many of [`Told::parts`] come before it.
    pub before: usize,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq)]
pub(in crate::runner::harness_move) enum Slot {
    /// The part with this id.
    Part(String),
    /// The result of a call in an earlier message: that message's number and the call's id.
    Result(u64, String),
}

/// [`of`], for a message that goes to a harness of this runner.
pub(in crate::runner::harness_move) fn told(
    source: &ClosedMessage,
) -> Result<Option<Told>, Refusal> {
    if !source.listed {
        return Ok(None);
    }
    let refuse = |why: &str| message_refusal(source.entry.ordinal, &source.entry.mid, why);
    let wrong = || refuse("the message's facts name a part that it doesn't have");
    let mut light = without_media(source);
    // Keep the stamp out of the sealed conversion; the move package stores it in EntryFacts.
    let word = light
        .facts
        .remove("turn_end_word")
        .and_then(crate::runner::turn_end_stamp::decode)
        .filter(|_| source.entry.role == Role::Assistant);
    let beside = light.facts.remove(thinking::FIELD);
    let thoughts = thoughts(source, beside).ok_or_else(wrong)?;
    // A frame's own marks, the host's words before and after a person's, follow from
    // `host_frames` and name no part. The normal form knows only those beside a frame, so a mark
    // of a whole part waits outside.
    let framed = ["host_frame", "host_frames"]
        .iter()
        .any(|name| light.facts.contains_key(*name));
    let marks = framed.then(|| light.facts.remove("host_parts")).flatten();
    let mut whole: Vec<_> = marks
        .as_ref()
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|mark| {
            !mark["part"]
                .as_str()
                .is_some_and(|part| part.contains(FRAME_EDGE))
        })
        .cloned()
        .collect();
    let incomplete_calls = incomplete(&mut light.facts);
    let mut ends = take_ends(&mut light.facts);
    name_by_position(&mut light);
    let slots = slots(source, &light);
    let named: Vec<String> = light
        .entry
        .parts
        .iter()
        .map(|part| part.id.clone())
        .collect();
    let closed = normalize(light).map_err(|error| refuse(&error.to_string()))?;
    let places = Places::new(&source.entry, named, &closed);
    let mut facts = closed.facts;
    // The entry's own part ids.
    facts.remove("part_keys");
    if framed {
        facts.remove("host_parts");
    }
    for name in ["host_parts", "part_orders"] {
        for mark in items(&mut facts, name) {
            let id = mark["part"].as_str().and_then(|part| places.id(part));
            mark["part"] = json!(id.ok_or_else(wrong)?);
        }
    }
    if framed {
        for mark in &mut whole {
            let own = places
                .parts
                .iter()
                .position(|(name, _)| mark["part"] == **name);
            mark["part"] = json!(source.entry.parts[own.ok_or_else(wrong)?].id);
        }
        facts.insert("host_parts".into(), Value::Array(whole));
    }
    for name in ["host_frames", "notices"] {
        for fact in items(&mut facts, name) {
            let slot = fact["part"].as_u64().and_then(|block| places.slot(block));
            fact["part"] = json!(slot.ok_or_else(wrong)?);
        }
    }
    // The normal form leaves the numbers of these as the harness counts them.
    let attribution = facts.get_mut("attribution").into_iter().collect::<Vec<_>>();
    for fact in attribution {
        fact["part"] = json!(places.own_slot(&fact["part"]).ok_or_else(wrong)?);
    }
    for fact in items(&mut facts, "reasoning_summaries") {
        fact["part"] = json!(places.own_slot(&fact["part"]).ok_or_else(wrong)?);
    }
    let calls = closed
        .entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        });
    for (time, call) in items(&mut facts, "tool_times").iter_mut().zip(calls) {
        if call.provider_executed {
            time["provider_executed"] = json!(true);
        }
        if let Some(at) = ends.iter().position(|(id, _)| *id == call.call_id) {
            put_end(time, call, ends.remove(at).1);
        }
    }
    // Beside another runner's messages a call without a carrier would be taken for theirs.
    for name in ["tool_calls", "tool_times", "notices"] {
        items(&mut facts, name).iter_mut().for_each(name_carrier);
    }
    if let Some(delivered) = facts.get_mut("delivered_as") {
        name_carrier(delivered);
    }
    let names = places.file_names(&source.entry);
    if !names.is_empty() {
        facts.insert("file_names".into(), Value::Array(names));
    }
    facts.retain(|_, value| !value.as_array().is_some_and(Vec::is_empty));
    if facts.is_empty() && thoughts.is_empty() && word.is_none() {
        return Ok(None);
    }
    // The contract's type refuses a member it doesn't know, so none is lost in silence.
    let mut facts: EntryFacts = serde_json::from_value(Value::Object(facts)).map_err(|error| {
        refuse(&format!(
            "the move package can't express the message's facts: {error}"
        ))
    })?;
    facts.turn_end_word = word;
    let calls = source
        .entry
        .parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((part.id.clone(), tool.call_id.clone())),
            _ => None,
        });
    Ok(Some(Told {
        facts,
        incomplete_calls,
        slots,
        calls: calls.collect(),
        parts: source
            .entry
            .parts
            .iter()
            .map(|part| (part.id.clone(), matches!(part.body, PartBody::Text { .. })))
            .collect(),
        thoughts,
    }))
}

/// The words of the reasoning of `source`, a reply: those of its parts, and those that `beside`
/// lists, which stand only beside it. `None` when `beside` isn't such a list.
///
/// A provider can hide a block's words and give a summary instead, which is then a fact. What the
/// harness itself wrote into a reasoning block isn't the model's thinking.
fn thoughts(source: &ClosedMessage, beside: Option<Value>) -> Option<Vec<Thought>> {
    let beside: Vec<DisplayReasoning> = match beside {
        Some(beside) => serde_json::from_value(beside).ok()?,
        None => Vec::new(),
    };
    if source.entry.role != Role::Assistant {
        return Some(Vec::new());
    }
    let listed = |name: &str, part: &str| {
        let items = source.facts.get(name).and_then(Value::as_array);
        let mut items = items.into_iter().flatten();
        let named = |item: &&Value| match &item["part"] {
            Value::String(id) => id == part,
            position => position.as_u64().is_some_and(|at| at.to_string() == part),
        };
        items.find(named)
    };
    let mut beside = beside.into_iter().peekable();
    let mut thoughts = Vec::new();
    for (at, part) in source.entry.parts.iter().enumerate() {
        while let Some(block) = beside.next_if(|block| block.before as usize <= at) {
            thoughts.push(Thought {
                part: None,
                before: at,
                text: block.text,
            });
        }
        let PartBody::Reasoning { text, .. } = &part.body else {
            continue;
        };
        if listed("host_parts", &part.id).is_some() {
            continue;
        }
        let own = text.as_deref().filter(|text| !text.is_empty());
        let summary = || listed("reasoning_summaries", &part.id)?["text"].as_str();
        if let Some(text) = own.or_else(summary).filter(|text| *text != REDACTED) {
            thoughts.push(Thought {
                part: Some(part.id.clone()),
                before: at,
                text: text.to_owned(),
            });
        }
    }
    thoughts.extend(beside.map(|block| Thought {
        part: None,
        before: source.entry.parts.len(),
        text: block.text,
    }));
    Some(thoughts)
}

/// Take the reason of calls that arrived incomplete out of their times, and answer their ids.
fn incomplete(facts: &mut Map<String, Value>) -> Vec<String> {
    let mut calls = Vec::new();
    for time in items(facts, "tool_times") {
        let reason = time.as_object_mut().and_then(|time| time.remove("reason"));
        if reason.is_some_and(|reason| reason == crate::runner::cut_steps::INCOMPLETE) {
            calls.extend(time["tool_call_id"].as_str().map(str::to_owned));
        }
    }
    calls
}

/// Take off how Model Runner recorded the end of each call, with the call's id. It can say more
/// than the call's part: a stopped call ended `cancelled`, and the size of a result counts its
/// pictures. The normal form refuses such a difference, because a sealed file has no place for
/// it, but these messages are still in use.
fn take_ends(facts: &mut Map<String, Value>) -> Vec<(String, Map<String, Value>)> {
    let times = items(facts, "tool_times").iter_mut();
    let ends = times.filter_map(|time| {
        let time = time.as_object_mut()?;
        let id = time.get("tool_call_id")?.as_str()?.to_owned();
        let end: Map<_, _> = ["outcome", "output_bytes"]
            .into_iter()
            .filter_map(|name| Some((name.to_owned(), time.remove(name)?)))
            .collect();
        (!end.is_empty()).then_some((id, end))
    });
    ends.collect()
}

/// Put the end of a call back beside it. Model Runner takes a size, and an outcome that doesn't
/// say the opposite of the call's part; anything else would make it refuse the whole chat.
fn put_end(time: &mut Value, call: &ToolPart, end: Map<String, Value>) {
    let succeeded = call.status == ToolStatus::Completed;
    for (name, value) in end {
        let fits = match name.as_str() {
            "outcome" => value.is_string() && (value == "ok") == succeeded,
            _ => value.is_u64(),
        };
        if fits {
            time[name] = value;
        }
    }
}

/// What stands at each position of the message as the package counts it: the results it stores
/// at their places in `light`, and its own parts, in order, at the others.
fn slots(source: &ClosedMessage, light: &ClosedMessage) -> Vec<Slot> {
    let mut parts = source.entry.parts.iter();
    let mut results = light.results.iter().peekable();
    let mut slots = Vec::with_capacity(parts.len() + results.len());
    loop {
        if let Some(result) = results.next_if(|result| result.index == slots.len()) {
            slots.push(Slot::Result(result.call, result.call_id.clone()));
        } else if let Some(part) = parts.next() {
            slots.push(Slot::Part(part.id.clone()));
        } else {
            return slots;
        }
    }
}

/// The message without the bytes of its files and without what was cut from its results, which
/// the package keeps in its calls. The normal form checks both against the parts, and here only
/// the positions and the facts matter.
///
/// A result's place loses the blocks before it that are neither a part nor a result, such as an
/// empty text: neither the package nor the normal form counts them.
fn without_media(source: &ClosedMessage) -> ClosedMessage {
    let mut entry = source.entry.clone();
    for part in &mut entry.parts {
        match &mut part.body {
            PartBody::File(_) => {
                part.body = PartBody::Text {
                    text: Default::default(),
                }
            }
            PartBody::Tool(tool) => tool.set_attachments(Vec::new()),
            _ => {}
        }
    }
    let mut results = source.results.clone();
    let mut facts = source.facts.clone();
    for (nth, place) in results.iter_mut().enumerate() {
        // A message that stores results of earlier calls makes none, so each of its part ids
        // is the block's position.
        let own = source.entry.parts.iter();
        let before = own.filter(|part| part.id.parse().is_ok_and(|at: usize| at < place.index));
        let slot = nth + before.count();
        for notice in items(&mut facts, "notices") {
            if notice["part"] == json!(place.index) {
                notice["part"] = json!(slot);
            }
        }
        place.index = slot;
    }
    NeutralMessage {
        entry,
        left_out: Default::default(),
        tag_base: source.tag_base,
        facts,
        results,
        results_inline: source.results_inline,
        result_forms: source.result_forms.clone(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: source.listed,
    }
}

fn items<'a>(facts: &'a mut Map<String, Value>, name: &str) -> &'a mut [Value] {
    match facts.get_mut(name) {
        Some(Value::Array(items)) => items,
        _ => &mut [],
    }
}

fn name_carrier(call: &mut Value) {
    if let Some(call) = call.as_object_mut().filter(|c| c.contains_key("call_key")) {
        call.entry("call_carrier")
            .or_insert_with(|| json!(thalamus_harness_support::MODULE_ID));
    }
}

/// Where the blocks of a closed row stand in the package's message.
struct Places<'a> {
    /// The name of each part in the facts that count parts, and its block, in order.
    parts: Vec<(String, u64)>,
    by_block: HashMap<String, &'a str>,
    /// The blocks of results that stand right after their call, which the package doesn't
    /// count.
    inline: Vec<u64>,
}

impl<'a> Places<'a> {
    /// `named` are the parts' names in the facts that count parts.
    fn new(source: &'a NeutralEntry, named: Vec<String>, closed: &NeutralMessage) -> Self {
        let mut parts = Vec::with_capacity(source.parts.len());
        let mut by_block = HashMap::new();
        let mut inline = Vec::new();
        let own = source.parts.iter().zip(named);
        for ((own, name), sealed) in own.zip(&closed.entry.parts) {
            let block = sealed.id.parse().expect("a closed part's id is its block");
            parts.push((name, block));
            by_block.insert(sealed.id.clone(), own.id.as_str());
            if let PartBody::Tool(tool) = &sealed.body {
                if closed.results_inline && tool.output.is_some() {
                    inline.push(block + 1);
                }
            }
        }
        Self {
            parts,
            by_block,
            inline,
        }
    }

    fn id(&self, block: &str) -> Option<&'a str> {
        self.by_block.get(block).copied()
    }

    /// The package's position of `block`. A result inside its call is where the call is.
    fn slot(&self, block: u64) -> Option<u64> {
        let block = block.checked_sub(u64::from(self.inline.contains(&block)))?;
        Some(block - self.inline.iter().filter(|&&result| result < block).count() as u64)
    }

    /// The package's position of the part that the harness counts as `position`: the id of such
    /// a part is that number.
    fn own_slot(&self, position: &Value) -> Option<u64> {
        let id = position.as_u64()?.to_string();
        let (_, block) = self.parts.iter().find(|(own, _)| *own == id)?;
        self.slot(*block)
    }

    fn file_names(&self, source: &NeutralEntry) -> Vec<Value> {
        let named = source.parts.iter().zip(&self.parts);
        named
            .filter_map(|(part, (_, block))| {
                let PartBody::File(file) = &part.body else {
                    return None;
                };
                let name = file.name.as_deref().filter(|name| !name.is_empty())?;
                let mut end = name.len().min(FILE_NAME_BYTES);
                while !name.is_char_boundary(end) {
                    end -= 1;
                }
                Some(json!({"part": self.slot(*block)?, "name": &name[..end]}))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use thalamus_harness_archive::ResultPlace;

    fn message(role: &str, parts: Value, facts: Value) -> ClosedMessage {
        let entry = json!({"ordinal":7,"mid":"m7","role":role,"written_at":1,"digest":"d",
            "parts":parts});
        let message = NeutralMessage {
            entry: serde_json::from_value(entry).unwrap(),
            left_out: Default::default(),
            tag_base: Some(0),
            facts: facts.as_object().unwrap().clone(),
            results: Vec::new(),
            results_inline: false,
            result_forms: Vec::new(),
            media: Vec::new(),
            signatures: Vec::new(),
            listed: true,
        };
        message
    }

    fn call(id: &str, output: Option<&str>) -> Value {
        let mut part = json!({"id":id,"digest":"d","kind":"tool","call_id":format!("call-{id}"),
            "name":"echo","input":"{}","status":"completed"});
        match output {
            Some(output) => part["output"] = json!(output),
            None => part["status"] = json!("running"),
        }
        part
    }

    fn text(id: &str) -> Value {
        json!({"id":id,"digest":"d","kind":"text","text":"words"})
    }

    fn written(message: &ClosedMessage) -> Value {
        serde_json::to_value(of(message).unwrap()).unwrap()
    }

    /// OpenCode 2 keeps a result inside its call. A closed row counts it as a block, the
    /// package doesn't, so every fact after an answered call would name the next part.
    #[test]
    fn facts_name_the_parts_of_a_message_with_results_inside_its_calls() {
        let notice = |part: u64, call: &str| {
            json!({"part":part,"call_key":format!("m7/call-{call}"),"send_id":"s",
                "sender":"module","text":"note","delivered_as":"tool_result"})
        };
        let mut source = message(
            "assistant",
            json!([text("0"), call("1", Some("a")), call("2", None), call("3", Some("b")),
                text("4"), {"id":"5","digest":"d","kind":"file","mime":"image/png",
                    "name":"photo.png","transport":"inline"}]),
            json!({"notices":[notice(1, "1"), notice(3, "3")],
                "reasoning_summaries":[{"part":4,"text":"short"}],
                "part_orders":(0..6).map(|at| json!({"part":at.to_string(),"order":at * 2}))
                    .collect::<Vec<_>>(),
                "part_keys":["0","1","2","3","4","5"]}),
        );
        source.results_inline = true;
        let facts = written(&source);
        let parts = |name: &str| {
            let items = facts[name].as_array().unwrap();
            items
                .iter()
                .map(|item| item["part"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(parts("notices"), [1, 3]);
        assert_eq!(parts("reasoning_summaries"), [4]);
        assert_eq!(facts["file_names"], json!([{"part":5,"name":"photo.png"}]));
        assert_eq!(parts("part_orders"), ["0", "1", "2", "3", "4", "5"]);
        assert_eq!(facts.get("part_keys"), None);
        assert_eq!(facts["tool_calls"].as_array().unwrap().len(), 3);
    }

    /// The other harnesses store a result in a later message. An empty text beside it is a
    /// block of the harness, but no part, so the package doesn't count it.
    #[test]
    fn a_notice_names_the_result_among_the_blocks_that_the_package_has() {
        let mut source = message(
            "user",
            json!([text("3")]),
            json!({"notices":[{"part":2,"call_key":"m6/b","send_id":"s","sender":"module",
                "text":"note","delivered_as":"tool_result"}]}),
        );
        source.results = [(1, "a"), (2, "b")]
            .map(|(index, id)| ResultPlace {
                call: 6,
                call_id: id.into(),
                index,
            })
            .into();
        let facts = written(&source);
        assert_eq!(facts["notices"][0]["part"], 1);
        assert_eq!(facts["notices"][0]["call_carrier"], "thalamus-harness");
    }

    /// The marks of a host's words around a person's follow from the frame and name no part. A
    /// text that the host wrote as a whole keeps its mark, or it would look like the person's.
    #[test]
    fn a_frame_travels_without_its_own_marks_and_other_marks_stay() {
        let frame = json!({"part":0,"code":"claude_code_mid_turn","head_bytes":2,"tail_bytes":1});
        let edges = ["head", "tail"].map(|edge| {
            json!({"part":format!("0#host_frame:{edge}"),"host_code":"claude_code_mid_turn"})
        });
        let whole = json!({"part":"1","host_code":"interrupted"});
        for (marks, kept) in [
            (edges.to_vec(), None),
            (
                [&edges[..], std::slice::from_ref(&whole)].concat(),
                Some(json!([whole])),
            ),
        ] {
            let source = message(
                "user",
                json!([text("0"), text("1")]),
                json!({"host_frame":frame,"host_parts":marks}),
            );
            let facts = written(&source);
            assert_eq!(facts["host_frames"], json!([frame]));
            assert_eq!(facts.get("host_parts").cloned(), kept);
        }
    }

    #[test]
    fn a_fact_that_the_contract_doesnt_know_is_refused_and_an_unlisted_message_has_none() {
        let mut source = message("user", json!([text("0")]), json!({"mood":"good"}));
        let error = of(&source).unwrap_err();
        assert_eq!(error.code, "closed_message_unavailable");
        assert_eq!(error.detail.unwrap()["ordinal"], 7);
        source.facts.clear();
        source.listed = false;
        assert_eq!(of(&source).unwrap(), None);
    }

    /// Model Runner says how each call ended and how large its result was, pictures included.
    /// A message that came from there and is still in use keeps that when the chat moves on.
    #[test]
    fn the_end_of_a_call_that_model_runner_recorded_goes_with_it() {
        let times = |end: Value| {
            let mut time = json!({"tool_call_id":"call-a","started_at":1,"finished_at":2});
            time.as_object_mut()
                .unwrap()
                .extend(end.as_object().unwrap().clone());
            json!({"tool_times":[time]})
        };
        let end = |status: &str, output: Option<&str>, end: Value| {
            let mut part = call("a", output);
            part["status"] = json!(status);
            let facts = written(&message("assistant", json!([part]), times(end)));
            let time = &facts["tool_times"][0];
            (time["outcome"].clone(), time["output_bytes"].clone())
        };
        let with_picture = json!({"outcome":"ok","output_bytes":931});
        assert_eq!(
            end("completed", Some("words"), with_picture),
            (json!("ok"), json!(931))
        );
        let stopped = json!({"outcome":"cancelled","output_bytes":5});
        assert_eq!(
            end("error", Some("words"), stopped),
            (json!("cancelled"), json!(5))
        );
        // Model Runner refuses a chat with an end that says the opposite of the part.
        let opposite = json!({"outcome":"ok","output_bytes":5});
        assert_eq!(
            end("error", Some("words"), opposite),
            (Value::Null, json!(5))
        );
    }
}
