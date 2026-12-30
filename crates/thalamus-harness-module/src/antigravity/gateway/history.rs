//! A planner request's history rendered from the session's compaction view.
//!
//! The agent sends a suffix of its history as Gemini `contents`. A request can append
//! to the previous request or start later in the journal. Its items follow
//! the stored steps in order: a prompt step is one `user` item (the agent wraps its text
//! and adds local time, settings notes and images inside it), a model step is one `model`
//! item holding all its parallel calls, and the tool steps answering one model step are
//! one `user` item with a `functionResponse` per call, in call order. [`pair`] finds the
//! step behind each item from the stored steps; [`render`] renders the view's plan over
//! the items, keeping every part it doesn't edit byte for byte, signatures included.

use std::collections::{HashMap, HashSet};

use cortexkit_compaction_view::render::{PlanItem, PlanPart};
use cortexkit_compaction_view::tags::tag_prefix;
use cortexkit_role_compaction::read::Role;
use serde_json::{json, Map, Value};

use crate::antigravity::history::pictures::Mark;
use crate::neutral::{antigravity::StepNames, plan::HostPlan, views::Lowering};

pub(crate) mod checkpoint;
pub(crate) mod pictures;
pub(crate) mod tail;

/// Google's documented value for a call whose real signature is gone: it takes the place
/// of the first call's signature when a view leaves that call out of a parallel step
/// (Google signs only a step's first call).
const SKIP_SIGNATURE: &str = "skip_thought_signature_validator";

/// A stored step as the history reader serves it: its message id, `kind`, and its parts in
/// the Gemini form the agent sends.
#[derive(Clone, Debug)]
pub struct Step {
    pub idx: i64,
    pub body: Value,
    /// The pictures the step names, which its body doesn't show.
    pub pictures: Vec<Mark>,
}

impl From<super::super::history::Sent> for Step {
    fn from(step: super::super::history::Sent) -> Self {
        Self {
            idx: step.idx,
            body: step.body,
            pictures: step.pictures,
        }
    }
}

impl Step {
    fn mid(&self) -> String {
        self.body["id"].as_str().unwrap_or_default().to_owned()
    }
}

/// What one request item is in the session's history.
#[derive(Clone, Debug, PartialEq)]
pub enum Known {
    /// A prompt or model step. `parts` names, for each part of the item, the id the
    /// neutral mapping gives the stored part it is, or `None` for an empty text.
    Entry {
        idx: i64,
        mid: String,
        parts: Vec<Option<String>>,
        /// The pictures the step names.
        pictures: Vec<Mark>,
    },
    /// The tool steps answering the model item just before it: for each `functionResponse`,
    /// the step's id and the call it answers, and the step's number and the pictures it names.
    /// `last` is the newest of the steps.
    Results {
        last: i64,
        results: Vec<(String, String)>,
        pictures: Vec<(i64, Vec<Mark>)>,
    },
    /// The notice a resumed agent adds to its next request ([`NOTICE_PREFIX`]), or its word
    /// that it threw a reply away ([`ERROR_PREFIX`]). The reader serves the step the agent
    /// stores for it as a step it doesn't model, with no text, so the item takes no step: it
    /// goes to the model as the agent sent it, right after the item it follows.
    Notice,
    /// The agent's leading filler before a clipped model step, already below the cut.
    Padding,
}

/// How the notice starts that the pinned agent (1.5.29) adds as the last item of its first
/// planner request after it resumes a session: "The following is a <SYSTEM_MESSAGE> not
/// actually sent by the user …", saying that its subagents and background tasks stopped
/// when its server restarted. The agent sends the item again in every later request.
pub const NOTICE_PREFIX: &str = "The following is a <SYSTEM_MESSAGE> not actually sent by the user";

/// How the item starts by which the agent tells the model that it threw its reply away: "Error:
/// A response attempt was discarded because …". A person's words can't be mistaken for it,
/// because the agent wraps every prompt.
const ERROR_PREFIX: &str = "Error: ";

/// Whether `item` is the agent's own notice ([`NOTICE_PREFIX`], [`ERROR_PREFIX`]).
fn is_notice(item: &Value) -> bool {
    starts_with(item, NOTICE_PREFIX) || starts_with(item, ERROR_PREFIX)
}

/// Whether `item` is the notice of a resumed agent ([`NOTICE_PREFIX`]).
pub(in crate::antigravity) fn is_resume_notice(item: &Value) -> bool {
    starts_with(item, NOTICE_PREFIX)
}

fn starts_with(item: &Value, prefix: &str) -> bool {
    item["role"] == "user"
        && parts(item)
            .first()
            .and_then(|part| part["text"].as_str())
            .is_some_and(|text| text.starts_with(prefix))
}

/// Whether `item` can't be the stored step because the agent threw that reply away.
fn passes_over(item: &Value, step: &Step) -> bool {
    super::super::history::thrown_away(&step.body)
        && !(item["role"] == "model" && paired_parts(item, "model", step).is_ok())
}

/// Whether the agent threw the reply in `step` away and answered anew in `next`, the step after
/// it. It sends only the new one, and the two can ask for the same tools.
fn tried_again(step: &Step, next: Option<&Step>) -> bool {
    super::super::history::thrown_away(&step.body)
        && next.is_some_and(|next| next.body["kind"] == "model")
}

impl Known {
    /// The newest stored step this item covers.
    fn last_idx(&self) -> Option<i64> {
        match self {
            Known::Entry { idx, .. } => Some(*idx),
            Known::Results { last, .. } => Some(*last),
            Known::Notice | Known::Padding => None,
        }
    }
}

/// A part of a stored step, with the id the neutral mapping (`neutral::antigravity`) gives
/// it: its position for a text or a file, its id for a call.
#[derive(Debug)]
enum Stored<'a> {
    Text { id: String, text: &'a str },
    File { id: String },
    Call { id: String, name: &'a str },
}

fn stored_parts(body: &Value) -> Vec<Stored<'_>> {
    body["parts"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter_map(|(index, part)| {
            if let Some(text) = part["text"].as_str().filter(|text| !text.is_empty()) {
                return Some(Stored::Text {
                    id: index.to_string(),
                    text,
                });
            }
            if part["inlineData"]["mimeType"].is_string() && part["inlineData"]["data"].is_string()
            {
                return Some(Stored::File {
                    id: index.to_string(),
                });
            }
            let call = part.get("functionCall")?;
            Some(Stored::Call {
                id: call["id"].as_str()?.to_owned(),
                name: call["name"].as_str()?,
            })
        })
        .collect()
}

fn parts(item: &Value) -> &[Value] {
    item["parts"].as_array().map_or(&[], Vec::as_slice)
}

pub(crate) fn is_results(item: &Value) -> bool {
    item["role"] == "user"
        && !parts(item).is_empty()
        && parts(item)
            .iter()
            .all(|part| part.get("functionResponse").is_some())
}

/// What [`pair`] found: each item's steps, and the steps it passed over that the agent
/// never sends (a kind other than a prompt, a model reply or a tool result, or a reply it
/// threw away), which a view's plan may still name.
#[derive(Debug, Default)]
pub struct Pairing {
    pub known: Vec<Known>,
    pub unsent: Vec<String>,
}

/// The tool name and id of the call a stored tool step answers. The agent stores no result
/// for a call that ended with its stopped turn, yet answers it in its later requests: such a
/// step names the call itself.
fn answered_call(step: &Step) -> Result<(&Value, &Value), String> {
    let body = &step.body;
    let result = body["parts"]
        .as_array()
        .and_then(|parts| parts.first())
        .and_then(|part| part.get("functionResponse"));
    match result {
        Some(result) => Ok((&result["name"], &result["id"])),
        None if super::super::history::written(body) => {
            Ok((&body["toolName"], &body["toolCallId"]))
        }
        None => Err(format!("tool step {} holds no result", step.idx)),
    }
}

/// Pair request items with stored steps. `steps` are the stored steps after those already
/// paired, oldest first; each call takes them in order. Steps the agent never sends are
/// passed over and listed, and the agent's notice takes none ([`Known::Notice`]). `Ok(None)`
/// when `steps` end before every item is paired: the
/// newest steps aren't stored yet.
pub fn pair(items: &[Value], all: &[Step]) -> Result<Option<Pairing>, String> {
    let sent = |step: &&Step| {
        matches!(
            step.body["kind"].as_str(),
            Some("prompt" | "model" | "tool")
        )
    };
    let mut steps = all.iter().filter(sent).peekable();
    let mut known = Vec::with_capacity(items.len());
    let mut thrown_away = HashSet::new();
    for (at, item) in items.iter().enumerate() {
        loop {
            let mut ahead = steps.clone();
            let Some(step) = ahead.next() else { break };
            if !passes_over(item, step) && !tried_again(step, ahead.next()) {
                break;
            }
            thrown_away.insert(step.idx);
            steps.next();
        }
        if is_results(item) {
            let mut results = Vec::new();
            let mut pictures = Vec::new();
            let mut last = -1;
            for response in parts(item) {
                let Some(step) = steps.next() else {
                    return Ok(None);
                };
                if step.body["kind"] != "tool" {
                    return Err(format!(
                        "item {at} holds tool results, but step {} is a {}",
                        step.idx, step.body["kind"]
                    ));
                }
                let (name, call) = answered_call(step)?;
                if *name != response["functionResponse"]["name"] {
                    return Err(format!(
                        "item {at} answers {}, but step {} answers {name}",
                        response["functionResponse"]["name"], step.idx
                    ));
                }
                let call = call
                    .as_str()
                    .ok_or_else(|| format!("tool step {} names no call", step.idx))?;
                results.push((step.mid(), call.to_owned()));
                pictures.push((step.idx, step.pictures.clone()));
                last = step.idx;
            }
            known.push(Known::Results {
                last,
                results,
                pictures,
            });
            continue;
        }
        let kind = match item["role"].as_str() {
            Some("user") => "prompt",
            Some("model") => "model",
            _ => return Err(format!("item {at} has an unknown role")),
        };
        // The agent's notice takes no step. A person's prompt that happens to start the
        // same way still pairs with its own prompt step, whose stored text holds the
        // same words (the item's text wraps the stored one).
        if kind == "prompt"
            && is_notice(item)
            && !steps.peek().is_some_and(|step| {
                step.body["kind"] == "prompt"
                    && stored_parts(&step.body).iter().any(
                        |part| matches!(part, Stored::Text { text, .. } if text.contains(NOTICE_PREFIX)),
                    )
                    && paired_parts(item, kind, step).is_ok()
            })
        {
            known.push(Known::Notice);
            continue;
        }
        let Some(step) = steps.next() else {
            return Ok(None);
        };
        if step.body["kind"] != kind {
            return Err(format!(
                "item {at} is a {kind}, but step {} is a {}",
                step.idx, step.body["kind"]
            ));
        }
        known.push(Known::Entry {
            idx: step.idx,
            mid: step.mid(),
            parts: paired_parts(item, kind, step)
                .map_err(|why| format!("item {at} and step {}: {why}", step.idx))?,
            pictures: step.pictures.clone(),
        });
    }
    let through = known.iter().rev().find_map(Known::last_idx);
    let unsent = all
        .iter()
        .filter(|step| !sent(step) || thrown_away.contains(&step.idx))
        .filter(|step| through.is_some_and(|through| step.idx < through))
        .map(Step::mid)
        .collect();
    Ok(Some(Pairing { known, unsent }))
}

/// What each of `item`'s parts is in the stored step, by the id the neutral mapping gives
/// that part, in order: each text after the stored texts, each image after the stored
/// files, each call after the stored calls. A prompt's text carries the agent's wrapper,
/// so it must hold the stored text; a reply's text must equal it. A message's pictures follow
/// its text, and the step can hold them outside its body. Pictures sent without words have the
/// wrapper too, which is then no part of the step.
fn paired_parts(item: &Value, kind: &str, step: &Step) -> Result<Vec<Option<String>>, String> {
    let stored = stored_parts(&step.body);
    let first = parts(&step.body)
        .iter()
        .filter(|part| part.get("inlineData").is_none())
        .count();
    let mut named = (first..first + step.pictures.len()).map(|at| at.to_string());
    let mut texts = stored
        .iter()
        .filter(|part| matches!(part, Stored::Text { .. }));
    let mut files = stored
        .iter()
        .filter(|part| matches!(part, Stored::File { .. }));
    let mut calls = stored
        .iter()
        .filter(|part| matches!(part, Stored::Call { .. }));
    let has_pictures = !step.pictures.is_empty()
        || stored
            .iter()
            .any(|part| matches!(part, Stored::File { .. }));
    let has_words = stored
        .iter()
        .any(|part| matches!(part, Stored::Text { .. }));
    let mut wrapper = kind == "prompt" && has_pictures && !has_words;
    let mut paired = Vec::new();
    for part in parts(item) {
        if let Some(text) = part["text"].as_str().filter(|text| !text.is_empty()) {
            if std::mem::take(&mut wrapper) {
                paired.push(None);
                continue;
            }
            let Some(Stored::Text { id, text: stored }) = texts.next() else {
                return Err("the item has more texts than the step".into());
            };
            let matches = if kind == "prompt" {
                super::super::prompt_text::holds(text, stored)
            } else {
                text == *stored
            };
            if !matches {
                return Err("a text differs from the stored one".into());
            }
            paired.push(Some(id.clone()));
        } else if part.get("inlineData").is_some() {
            let id = match files.next() {
                Some(Stored::File { id }) if step.pictures.is_empty() => Some(id.clone()),
                _ => named.next(),
            };
            paired.push(Some(id.ok_or("the item has more images than the step")?));
        } else if let Some(call) = part.get("functionCall") {
            let Some(Stored::Call { id, name }) = calls.next() else {
                return Err("the item has more calls than the step".into());
            };
            if call["name"] != *name {
                return Err(format!("call {id} is {name}, not {}", call["name"]));
            }
            paired.push(Some(id.clone()));
        } else {
            paired.push(None);
        }
    }
    if calls.next().is_some() {
        return Err("the step has a call the item doesn't".into());
    }
    Ok(paired)
}

/// Why the plan can't be rendered over the request, with the view edit it failed on when
/// it failed on one. The runner then serves the view without that part's edits.
#[derive(Debug)]
pub struct Failed {
    pub why: String,
    pub edit: Option<(String, String)>,
}

impl From<String> for Failed {
    fn from(why: String) -> Self {
        Failed { why, edit: None }
    }
}

fn located(why: String, mid: &str, part: &PlanPart) -> Failed {
    let edit = (!part.replace.is_empty()).then(|| (mid.to_owned(), part.id.clone()));
    Failed { why, edit }
}

/// The notes stored at the end of the session's tool results, by the reply and the id of the
/// call they rode (`<reply id>/<call id>`), in the order they were added.
pub type Notes = HashMap<String, Vec<String>>;

enum Mode<'p> {
    AsIs,
    Kept {
        parts: HashMap<&'p str, &'p PlanPart>,
        dropped: HashSet<&'p str>,
    },
}

enum Slot {
    Inserted(Value),
    Item(usize),
}

/// Render `plan` over `items`, the request's `contents`, given what each item is
/// (`known`, by position) and the steps the agent never sends (`unsent`), which the plan
/// may name and the render leaves out. Items newer than the plan covers go as they are,
/// after the plan's own; the results of a kept reply's calls go right after it, and so
/// does the agent's notice ([`Known::Notice`]) after the item it follows. `names` are the
/// names that the chat gives the steps.
#[cfg(test)]
pub fn render(
    items: &[Value],
    known: &[Known],
    unsent: &HashSet<String>,
    plan: &HostPlan,
    epoch: u32,
    notes: &Notes,
    names: &StepNames,
) -> Result<Vec<Value>, Failed> {
    render_with_mids(items, known, unsent, plan, epoch, notes, names, None)
}

#[allow(clippy::too_many_arguments)]
fn render_with_mids(
    items: &[Value],
    known: &[Known],
    unsent: &HashSet<String>,
    plan: &HostPlan,
    epoch: u32,
    notes: &Notes,
    names: &StepNames,
    mut sent_users: Option<&mut Vec<String>>,
) -> Result<Vec<Value>, Failed> {
    if items.len() != known.len() {
        return Err("the request's items and their steps don't pair"
            .to_owned()
            .into());
    }
    let mut by_mid: HashMap<&str, usize> = HashMap::new();
    let mut result_steps = HashSet::new();
    for (at, item) in known.iter().enumerate() {
        match item {
            Known::Entry { mid, .. } => {
                by_mid.insert(mid.as_str(), at);
            }
            Known::Results { results, .. } => {
                result_steps.extend(results.iter().map(|(mid, _)| mid.as_str()));
            }
            Known::Notice | Known::Padding => {}
        }
    }
    // Steps stored after the request's last item belong to the reply it asks for (the
    // agent may store a step as it sends the request): the request carries none of them.
    let last = known.iter().rev().find_map(Known::last_idx);
    let after_request = |mid: &str| {
        names
            .index(mid)
            .is_some_and(|idx| last.is_none_or(|last| idx > last))
    };
    let mut slots = Vec::new();
    let mut modes: HashMap<usize, Mode<'_>> = HashMap::new();
    for item in &plan.items {
        match item {
            PlanItem::Insert {
                role,
                texts,
                images,
                ..
            } => {
                let mut parts: Vec<Value> =
                    texts.iter().map(|text| json!({"text": text})).collect();
                parts.extend(images.iter().map(|image| {
                    json!({"inlineData": {"mimeType": image.media_type, "data": image.data}})
                }));
                if !parts.is_empty() {
                    let role = if matches!(role, Role::Assistant) {
                        "model"
                    } else {
                        "user"
                    };
                    slots.push(Slot::Inserted(json!({"role": role, "parts": parts})));
                }
            }
            PlanItem::Entry { mid, parts, .. } => {
                if result_steps.contains(mid.as_str()) || unsent.contains(mid) || after_request(mid)
                {
                    continue;
                }
                let at = *by_mid.get(mid.as_str()).ok_or_else(|| {
                    format!("the plan keeps entry {mid}, which this request doesn't carry")
                })?;
                let dropped = plan
                    .drop
                    .get(mid)
                    .map(|parts| parts.iter().map(String::as_str).collect())
                    .unwrap_or_default();
                let parts = parts.iter().map(|part| (part.id.as_str(), part)).collect();
                if modes.insert(at, Mode::Kept { parts, dropped }).is_some() {
                    return Err(format!("the plan keeps entry {mid} twice").into());
                }
                slots.push(Slot::Item(at));
            }
        }
    }
    let through = match &plan.through {
        Some(mid) => Some(
            names
                .index(mid)
                .ok_or_else(|| format!("the plan covers {mid}, which is no step"))?,
        ),
        None => None,
    };
    for (at, item) in known.iter().enumerate() {
        let newer = matches!(item, Known::Entry { idx, .. } if through.is_none_or(|through| *idx > through));
        if newer && !modes.contains_key(&at) {
            modes.insert(at, Mode::AsIs);
            slots.push(Slot::Item(at));
        }
    }
    // Each results item goes right after the reply making its calls, when that reply is
    // sent; with the reply left out, its results go too.
    for (at, item) in known.iter().enumerate() {
        if !matches!(item, Known::Results { .. }) {
            continue;
        }
        let owner = at
            .checked_sub(1)
            .filter(|owner| items[*owner]["role"] == "model")
            .ok_or_else(|| format!("the results in item {at} don't follow a reply"))?;
        if let Some(slot) = slots
            .iter()
            .position(|slot| matches!(slot, Slot::Item(sent) if *sent == owner))
        {
            slots.insert(slot + 1, Slot::Item(at));
        }
    }
    // The agent's notice goes as it sent it, right after the item it follows, and is left
    // out with that item (a cut through it, say).
    for (at, item) in known.iter().enumerate() {
        if !matches!(item, Known::Notice) {
            continue;
        }
        let slot = match at.checked_sub(1) {
            None => Some(0),
            Some(before) => slots
                .iter()
                .position(|slot| matches!(slot, Slot::Item(sent) if *sent == before))
                .map(|slot| slot + 1),
        };
        if let Some(slot) = slot {
            slots.insert(slot, Slot::Item(at));
        }
    }

    let lowering = Lowering {
        epoch,
        signs_above: plan.signs_above,
    };
    let mut out: Vec<Value> = Vec::with_capacity(slots.len());
    for slot in slots {
        let rendered = match slot {
            Slot::Inserted(item) => Some(item),
            Slot::Item(at) => match &known[at] {
                Known::Entry { mid, parts, .. } => {
                    let rendered = rendered_entry(&items[at], mid, parts, &modes[&at], lowering)?;
                    if let Some(users) = sent_users.as_deref_mut() {
                        if rendered.as_ref().is_some_and(|item| item["role"] == "user") {
                            users.push(mid.clone());
                        }
                    }
                    rendered
                }
                Known::Results { results, .. } => {
                    let (owner_mid, owner_mode) = match &known[at - 1] {
                        Known::Entry { mid, .. } => (mid.as_str(), &modes[&(at - 1)]),
                        Known::Results { .. } | Known::Notice | Known::Padding => {
                            unreachable!("results follow a reply")
                        }
                    };
                    rendered_results(&items[at], results, owner_mid, owner_mode, notes)?
                }
                Known::Notice => Some(items[at].clone()),
                Known::Padding => None,
            },
        };
        if let Some(item) = rendered {
            out.push(item);
        }
    }
    // A view may drop every call of a reply and keep its text. Its results go too, and the
    // reply stands next to the one after it. Google wants the roles to alternate, so the two
    // go as one reply.
    out.dedup_by(|next, reply| {
        let both = [&*next, &*reply].iter().all(|item| item["role"] == "model");
        if both {
            let more = next["parts"].as_array_mut().map(std::mem::take);
            if let Some(parts) = reply["parts"].as_array_mut() {
                parts.extend(more.into_iter().flatten());
            }
        }
        both
    });
    // A chat moved here from another harness holds calls Google never signed. A step's
    // first call must carry a signature, so such a call carries Google's documented
    // placeholder for calls it didn't generate. The agent's own steps are signed already.
    for item in out.iter_mut().filter(|item| item["role"] == "model") {
        if let Some(call) = item["parts"].as_array_mut().and_then(|parts| {
            parts
                .iter_mut()
                .find(|part| part.get("functionCall").is_some())
        }) {
            if call.get("thoughtSignature").is_none() {
                call["thoughtSignature"] = json!(SKIP_SIGNATURE);
            }
        }
    }
    Ok(out)
}

/// A resumed agent may prepend private thinking to a signed answer. Its journal
/// indexes the answer, not the thinking. Preserve the signed answer unchanged.
pub(super) fn omit_thinking(items: &mut [Value]) {
    for item in items {
        if item["role"] == "model" {
            if let Some(parts) = item["parts"].as_array_mut() {
                parts.retain(|p| {
                    !(p["thought"] == true
                        && p["text"].is_string()
                        && p.get("functionCall").is_none()
                        && p.get("inlineData").is_none())
                });
            }
        }
    }
}

/// A prompt or reply item under its mode; `None` when the plan leaves no part of it.
fn rendered_entry(
    item: &Value,
    mid: &str,
    known: &[Option<String>],
    mode: &Mode<'_>,
    lowering: Lowering,
) -> Result<Option<Value>, Failed> {
    let Mode::Kept { parts, dropped } = mode else {
        return Ok(Some(item.clone()));
    };
    let reply = item["role"] == "model";
    let mut kept = Vec::with_capacity(known.len());
    // Whether a stored part of the message stays, and not just the agent's wrapper.
    let mut stays = known.iter().all(Option::is_none);
    let mut prefixed = HashSet::new();
    let mut first_call_dropped = false;
    let mut calls_seen = 0;
    let mut uploads = Vec::new();
    for (part, id) in parts_of(item).iter().zip(known) {
        let is_call = part.get("functionCall").is_some();
        let first_call = is_call && calls_seen == 0;
        calls_seen += usize::from(is_call);
        let Some(id) = id else {
            kept.push(part.clone());
            continue;
        };
        if dropped.contains(id.as_str()) {
            first_call_dropped |= first_call;
            uploads.extend(pictures::upload(part));
            continue;
        }
        stays = true;
        match parts.get(id.as_str()) {
            None => kept.push(part.clone()),
            Some(plan_part) => kept.push(
                rendered_part(part.clone(), plan_part, reply, lowering, &mut prefixed)
                    .map_err(|why| located(why, mid, plan_part))?,
            ),
        }
    }
    if kept.is_empty() || (!reply && !stays) {
        return Ok(None);
    }
    // Google signs only the first call of a parallel step; with it left out, the first
    // remaining call carries the documented placeholder so the step still has one.
    if first_call_dropped {
        if let Some(call) = kept
            .iter_mut()
            .find(|part| part.get("functionCall").is_some())
        {
            if call.get("thoughtSignature").is_none() {
                call["thoughtSignature"] = json!(SKIP_SIGNATURE);
            }
        }
    }
    let mut item = item.clone();
    item["parts"] = Value::Array(kept);
    for file in uploads {
        pictures::leave_out_upload(&mut item, &file);
    }
    Ok(Some(item))
}

fn parts_of(item: &Value) -> Vec<Value> {
    parts(item).to_vec()
}

/// A text, image or call part with its plan part applied: its replaced text or call
/// argument, then its number in front of its text. A replaced text loses its signature:
/// the text it was signed with is gone. A call whose arguments change keeps a signature
/// only as Google's placeholder, since a step's first call must carry one. A number keeps
/// the signature.
fn rendered_part(
    mut part: Value,
    plan_part: &PlanPart,
    reply: bool,
    lowering: Lowering,
    prefixed: &mut HashSet<String>,
) -> Result<Value, String> {
    for replace in &plan_part.replace {
        let field = replace.field.as_str();
        if field == "text" {
            let text = replace
                .value
                .as_str()
                .ok_or("the plan replaces text with something that isn't text")?;
            if !part["text"].is_string() {
                return Err("the plan replaces the text of a part with none".into());
            }
            part["text"] = json!(text);
            strip_signature(&mut part);
        } else if let Some(name) = field.strip_prefix("input.") {
            let call = part
                .get_mut("functionCall")
                .ok_or("the plan replaces a call argument on a part that is no call")?;
            match call.get_mut("args") {
                Some(Value::Object(args)) => {
                    args.insert(name.to_owned(), replace.value.clone());
                }
                Some(_) => return Err("a call's arguments are not an object".into()),
                None => call["args"] = json!({ name: replace.value }),
            }
            if part.get("thoughtSignature").is_some() {
                part["thoughtSignature"] = json!(SKIP_SIGNATURE);
            }
        } else if !matches!(field, "output" | "attachments" | "delivered") {
            return Err(format!("the plan replaces part field {field}"));
        }
    }
    if let Some(tag) = plan_part.tag.filter(|_| plan_part.prefix) {
        if part["thought"] != true && prefixed.insert(plan_part.id.clone()) {
            if let Some(text) = part["text"].as_str() {
                let text = if reply {
                    crate::neutral::views::numbered_reply(tag, text, lowering)
                } else {
                    format!("{}{text}", tag_prefix(tag))
                };
                part["text"] = json!(text);
            }
        }
    }
    Ok(part)
}

fn strip_signature(part: &mut Value) {
    if let Some(part) = part.as_object_mut() {
        part.remove("thoughtSignature");
    }
}

/// A results item: each result follows its call's part in the reply before it, so it is
/// left out with a call the plan leaves out, and takes the call part's output edit,
/// number and rides.
fn rendered_results(
    item: &Value,
    results: &[(String, String)],
    owner: &str,
    owner_mode: &Mode<'_>,
    notes: &Notes,
) -> Result<Option<Value>, Failed> {
    let Mode::Kept { parts, dropped } = owner_mode else {
        return Ok(Some(item.clone()));
    };
    let mut kept = Vec::with_capacity(results.len());
    for (part, (_, call)) in parts_of(item).into_iter().zip(results) {
        if dropped.contains(call.as_str()) {
            continue;
        }
        match parts.get(call.as_str()) {
            None => kept.push(part),
            Some(plan_part) => kept.push(
                rendered_result(
                    part,
                    plan_part,
                    notes
                        .get(&format!("{owner}/{call}"))
                        .map_or(&[][..], Vec::as_slice),
                )
                .map_err(|why| located(why, owner, plan_part))?,
            ),
        }
    }
    if kept.is_empty() {
        return Ok(None);
    }
    let mut item = item.clone();
    item["parts"] = Value::Array(kept);
    Ok(Some(item))
}

/// A `functionResponse` part with its call part's instruction applied: the replaced
/// output, its number in front, then the sends that rode it, as the llm-runner
/// contract's `rides` helper appends them. A failed call's output is its `error`. The agent's
/// request already ends the output with the sends that rode it (`notes`). They come off first:
/// the plan says which of them this request carries, and after what output and number.
fn rendered_result(
    mut part: Value,
    plan_part: &PlanPart,
    notes: &[String],
) -> Result<Value, String> {
    let response = part["functionResponse"]
        .get_mut("response")
        .and_then(Value::as_object_mut)
        .ok_or("a tool result has no response object")?;
    let key = if response.contains_key("output") || !response.contains_key("error") {
        "output"
    } else {
        "error"
    };
    let mut text = match response.get(key) {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(text)) => text.clone(),
        Some(other) => other.to_string(),
    };
    // A note that landed after `notes` was read is known only from the plan.
    let planned: Vec<String> = plan_part
        .rides
        .iter()
        .filter_map(|ride| ride.delivered.text.as_deref())
        .map(|text| format!("\n\n{text}"))
        .collect();
    let mut known: Vec<&str> = notes.iter().map(String::as_str).collect();
    let mut seen = known.clone();
    for note in &planned {
        match seen.iter().position(|seen| seen == note) {
            Some(at) => drop(seen.remove(at)),
            None => known.push(note),
        }
    }
    let (own, _) = crate::neutral::antigravity::without_notes(&text, &known);
    text.truncate(own.len());
    let mut attachments = None;
    for replace in &plan_part.replace {
        match replace.field.as_str() {
            "output" => {
                text = replace
                    .value
                    .as_str()
                    .ok_or("the plan replaces output with something that isn't text")?
                    .to_owned();
            }
            "attachments" => attachments = Some(&replace.value),
            "delivered" => {}
            field if field.starts_with("input.") => {}
            field => return Err(format!("the plan replaces tool result field {field}")),
        }
    }
    if let Some(tag) = plan_part.tag.filter(|_| plan_part.prefix) {
        let body = if text.is_empty() {
            plan_part.empty_result_label.clone().unwrap_or_default()
        } else {
            text
        };
        text = format!("{}{body}", tag_prefix(tag));
    }
    let rides: Vec<cortexkit_role_llm_runner::rides::Ride> = plan_part
        .rides
        .iter()
        .filter_map(|ride| ride.delivered.text.as_deref())
        .map(|text| cortexkit_role_llm_runner::rides::Ride::new("", "", "", text))
        .collect();
    if !rides.is_empty() {
        text = cortexkit_role_llm_runner::rides::append(&text, &rides);
    }
    let mut kept = Map::new();
    kept.insert(key.to_owned(), json!(text));
    // Any other member of the response (none is known) stays as the agent sent it.
    for (name, value) in response.iter() {
        if name != "output" && name != "error" {
            kept.insert(name.clone(), value.clone());
        }
    }
    *response = kept;
    if let Some(kept) = attachments {
        pictures::keep(&mut part["functionResponse"], kept)?;
    }
    Ok(part)
}

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;

/// The most prompt tokens the agent is told a request used, under a compaction view
/// ([`super::ModelRequest::reported_prompt_cap`]). The agent's own summarizer starts
/// between 200,000 and 300,000 reported tokens on 1.6.1, and between 300,000 and 600,000 on
/// 1.5.29.
pub(crate) const REPORTED_PROMPT_CAP: u64 = 200_000;
/// The prompt tokens the agent is told of when its history has to become shorter: well past
/// where its summarizer starts on either release. Nobody but the agent reads this number;
/// billing and the run's usage have Google's own counts.
pub(super) const REPORTED_TO_COMPACT: u64 = 1_000_000;

/// The code a planner request is refused with when it can't be rendered from the
/// session's compaction view.
pub const COMPACTION_UNAVAILABLE: &str = "COMPACTION_UNAVAILABLE";

/// The code a planner request is refused with when the session's compaction refused the
/// step.
pub const COMPACTION_REFUSED: &str = "COMPACTION_REFUSED";

/// The error a run ends with when a planner request of its turn was refused for its
/// compaction ([`COMPACTION_UNAVAILABLE`] or [`COMPACTION_REFUSED`]). The agent doesn't end
/// a turn whose request was refused, so the gateway ends it with this error. The runner
/// records the refusal against the run as well, and a run with that record ends with the
/// runner's own error for it, which also names the compaction provider.
pub fn run_error() -> cortexkit_role_llm_runner::run::RunError {
    cortexkit_role_llm_runner::run::RunError::new(
        "compaction",
        "the model step was refused: no compaction view it can be rendered from",
        crate::runner::steps::COMPACTION_UNAVAILABLE,
    )
}

/// How long a planner request waits for its newest steps to be stored.
const NEWEST_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// How many sessions' pairings are kept, those that asked last. Another session's next request
/// is paired from the journal again.
const PAIRED_SESSIONS: usize = 64;

/// What a session's previous planner request was paired with: its digest, each item's
/// steps, the steps passed over, and the newest step paired. A request that starts with
/// that request's items pairs only the items after them.
struct Paired {
    kept_at: std::time::Instant,
    digest: [u8; 32],
    cut: Option<i64>,
    known: Vec<Known>,
    unsent: HashSet<String>,
    after: i64,
}

/// Renders each planner request's history from the session's compaction view.
pub struct HistoryRender {
    compaction: std::sync::Arc<dyn super::services::Compaction>,
    paired: std::sync::Mutex<HashMap<String, Paired>>,
    /// The plan tools each session's newest planner request lacked, when it lacked any.
    missing: std::sync::Mutex<HashMap<String, Vec<String>>>,
    /// The agent's tools that were taken out of a request, each told once.
    unknown: std::sync::Mutex<std::collections::BTreeSet<String>>,
}

impl HistoryRender {
    pub fn new(compaction: std::sync::Arc<dyn super::services::Compaction>) -> Self {
        Self {
            compaction,
            paired: std::sync::Mutex::default(),
            missing: std::sync::Mutex::default(),
            unknown: std::sync::Mutex::default(),
        }
    }

    /// What each of `items` is, pairing only what the session's previous request didn't
    /// already hold. The newest steps can be stored a moment after the request goes out,
    /// so pairing waits up to [`NEWEST_WAIT`] for them.
    async fn known(
        &self,
        session: &super::Session,
        items: &[Value],
        cut: Option<i64>,
    ) -> Result<(Vec<Known>, HashSet<String>), String> {
        let held = self
            .paired
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&session.session_ref);
        // A rolling suffix can end in exactly the same text as the previous request.
        // Never reuse its coordinates on the strength of the last item alone.
        let held = held.filter(|held| {
            held.cut == cut
                && items.len() > held.known.len()
                && tail::digest(&items[..held.known.len()]) == held.digest
        });
        let (mut known, mut unsent, after) = match held {
            Some(held) => (held.known, held.unsent, held.after),
            None => (Vec::new(), HashSet::new(), -1),
        };
        let tail = &items[known.len()..];
        let started = tokio::time::Instant::now();
        let mut steps: Vec<Step> = Vec::new();
        let paired = loop {
            if let Some(cut) = cut.filter(|_| known.is_empty()) {
                let rows = self
                    .compaction
                    .tail_steps(session, tail::slots(items))
                    .await?;
                match tail::align(items, &rows, cut) {
                    Ok(Some(pairing)) => break pairing,
                    Err(why) if started.elapsed() >= NEWEST_WAIT => return Err(why),
                    _ if started.elapsed() >= NEWEST_WAIT => {
                        return Err("the agent's history does not match the journal suffix".into())
                    }
                    _ => {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        continue;
                    }
                }
            }
            let from = steps.last().map_or(after, |step| step.idx);
            let page = self.compaction.steps_after(session, from).await?;
            let full = page.len() >= super::super::history::PAGE;
            steps.extend(page);
            if let Some(paired) = pair(tail, &steps)? {
                break paired;
            }
            if full {
                continue;
            }
            if started.elapsed() >= NEWEST_WAIT {
                return Err("the request's newest items have no stored step".to_owned());
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        known.extend(paired.known);
        unsent.extend(paired.unsent);
        let after = known
            .iter()
            .rev()
            .find_map(Known::last_idx)
            .unwrap_or(after);
        if !items.is_empty() {
            let digest = tail::digest(items);
            let mut paired = self.paired.lock().unwrap_or_else(|p| p.into_inner());
            if paired.len() >= PAIRED_SESSIONS {
                let oldest = paired.iter().min_by_key(|(_, kept)| kept.kept_at);
                if let Some(oldest) = oldest.map(|(session, _)| session.clone()) {
                    paired.remove(&oldest);
                }
            }
            paired.insert(
                session.session_ref.clone(),
                Paired {
                    kept_at: std::time::Instant::now(),
                    digest,
                    cut,
                    known: known.clone(),
                    unsent: unsent.clone(),
                    after,
                },
            );
        }
        Ok((known, unsent))
    }

    async fn refuse(&self, session: &super::Session, why: String) -> super::Refusal {
        tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
            "a planner request was refused: it can't be rendered from the session's compaction view");
        self.compaction.refused(session, &why).await;
        super::Refusal::new(hyper::StatusCode::BAD_REQUEST, COMPACTION_UNAVAILABLE, why)
    }

    /// Render the plan in effect's system text into `body` over the text the session
    /// started with ([`super::system`]), or refuse the request unsent when it can't.
    async fn render_system(
        &self,
        body: &mut Value,
        session: &super::Session,
    ) -> Result<(), super::Refusal> {
        let rendered = match self.compaction.plan_texts(session).await {
            Ok(None) => return Ok(()),
            Ok(Some((start, applied))) => super::system::render(body, &start, &applied),
            Err(why) => Err(why),
        };
        let Err(why) = rendered else {
            return Ok(());
        };
        tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
            "a request was refused: its system text can't be rendered from the plan in effect");
        self.compaction.plan_render_failed(session, &why).await;
        Err(super::Refusal::new(
            hyper::StatusCode::BAD_REQUEST,
            super::system::REFUSAL_STATUS,
            why,
        ))
    }
}

impl HistoryRender {
    /// Put the plan tools' descriptions into `body` ([`super::tools`]). A planner request
    /// that lacks one of the tools still goes out, since the turn can go on without it,
    /// and the missing names are logged once.
    async fn describe_tools(
        &self,
        body: &mut Value,
        class: super::RequestClass,
        session: &super::Session,
    ) {
        let listed = self.compaction.listed_tools(session).await;
        let missing = super::tools::describe(body, &listed);
        if class != super::RequestClass::Planner {
            return;
        }
        let mut reported = self.missing.lock().unwrap_or_else(|p| p.into_inner());
        if missing.is_empty() {
            reported.remove(&session.session_ref);
        } else if reported.get(&session.session_ref) != Some(&missing) {
            tracing::warn!(target: "antigravity", session = %session.session_ref, ?missing,
                "Antigravity left plan tools out of its request, so the model can't call them");
            reported.insert(session.session_ref.clone(), missing);
        }
    }
}

fn step_refused(code: &str) -> super::Refusal {
    super::Refusal::new(
        hyper::StatusCode::BAD_REQUEST,
        COMPACTION_REFUSED,
        format!("the session's compaction refused the step ({code})"),
    )
}

const ANSWER_CHECK_TAIL: usize = 16;

fn answer_check_suffix(items: &[Value]) -> &[Value] {
    &items[items.len().saturating_sub(ANSWER_CHECK_TAIL)..]
}

impl HistoryRender {
    /// Put the pictures of a request right that goes out without a view over it
    /// ([`pictures`]). Its last `own` items are the agent's own words and no stored steps.
    async fn show_pictures(
        &self,
        body: &mut Value,
        session: &super::Session,
        own: usize,
    ) -> Result<(), super::Refusal> {
        let Some(items) = body["contents"].as_array_mut() else {
            return Ok(());
        };
        if !pictures::any(items) {
            return Ok(());
        }
        let steps = items.len().saturating_sub(own);
        let items = &mut items[..steps];
        let started = tokio::time::Instant::now();
        let named = loop {
            let found = match self
                .compaction
                .tail_steps(session, tail::slots(items))
                .await
            {
                Ok(steps) => pictures::unplanned(items, &steps),
                Err(why) => Err(why),
            };
            match found {
                Ok(Some(known)) => {
                    break pictures::name(&*self.compaction, session, items, &known).await
                }
                found if started.elapsed() >= NEWEST_WAIT => {
                    break Err(match found {
                        Err(why) => why,
                        _ => "the request's items don't match the stored steps".into(),
                    })
                }
                _ => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        };
        if let Err(why) = named {
            // Without a view the model can go on without the large pictures. The limits below
            // still hold.
            tracing::warn!(target: "antigravity", session = %session.session_ref, reason = %why,
                "a request goes out with its pictures as the agent wrote them");
        }
        let mut rode = true;
        pictures::finish(&*self.compaction, session, body, &mut rode).await?;
        Ok(())
    }

    async fn unplanned_answer_check(
        &self,
        session: &super::Session,
        body: &Value,
    ) -> Option<crate::runner::AnswerCheckRequest> {
        let items = body["contents"].as_array()?;
        if summarized(items) {
            return None;
        }
        let items = answer_check_suffix(items);
        let slots = tail::slots(items);
        if slots > ANSWER_CHECK_TAIL * 2 {
            return None;
        }
        let steps = self.compaction.tail_steps(session, slots).await.ok()?;
        let known = tail::align_newest(items, &steps).ok().flatten()?;
        let last = known.iter().rev().find_map(Known::last_idx)?;
        let mid = steps.iter().find(|step| step.idx == last)?.mid();
        Some(crate::runner::AnswerCheckRequest::Through {
            first: None,
            last: mid,
        })
    }
}

/// Whether the agent sent its own summary in place of its history: after its checkpoint
/// it opens the history with a `<CONTEXT_SUMMARY>` user item.
pub(crate) fn summarized(items: &[Value]) -> bool {
    items.first().is_some_and(|item| {
        parts(item)
            .iter()
            .filter_map(|part| part["text"].as_str())
            .any(|text| text.trim_start().starts_with("<CONTEXT_SUMMARY>"))
    })
}

/// The thinking the request asks for, as the runner's effort rules read it.
fn thinking_mode(body: &Value) -> crate::runner::ThinkingMode {
    let config = &body["generationConfig"]["thinkingConfig"];
    let on = config["includeThoughts"] == true
        || config["thinkingLevel"].is_string()
        || config["thinkingBudget"]
            .as_i64()
            .is_some_and(|budget| budget != 0);
    if on {
        crate::runner::ThinkingMode::On
    } else {
        crate::runner::ThinkingMode::None
    }
}

#[async_trait::async_trait]
impl super::Render for HistoryRender {
    async fn hold_submit_request(&self, session: &super::Session, body: &Value) -> bool {
        self.compaction.hold_submit_request(session, body).await
    }

    async fn hold_for_steer(&self, session: &super::Session, body: &Value) -> bool {
        self.compaction.hold_for_steer(session, body).await
    }

    async fn hold_before_restart(&self, session: &super::Session) {
        self.compaction.hold_before_restart(session).await;
    }

    async fn hold_at_step_limit(&self, session: &super::Session) -> bool {
        self.compaction.hold_at_step_limit(session).await
    }

    async fn output_limit(&self, session: &super::Session) -> Result<Option<u64>, String> {
        self.compaction.output_limit(session).await
    }

    async fn temperature(&self, session: &super::Session) -> Result<Option<f64>, String> {
        self.compaction.temperature(session).await
    }

    async fn left_out(
        &self,
        session: &super::Session,
    ) -> Result<std::collections::BTreeSet<String>, String> {
        self.compaction.left_out(session).await
    }

    async fn forwarding(&self, session: &super::Session) -> Option<u64> {
        self.compaction.forwarding(session).await
    }

    async fn forwarded(&self, session: &super::Session, generation: u64, body: &Value) {
        self.compaction.forwarded(session, generation, body).await;
    }

    async fn render(
        &self,
        mut request: super::ModelRequest,
        class: super::RequestClass,
        session: &super::Session,
    ) -> Result<super::ModelRequest, super::Refusal> {
        // The title generator's request carries its own system text, not the plan's.
        let mut answer_check = false;
        if class != super::RequestClass::Title {
            self.render_system(&mut request.body, session).await?;
            self.describe_tools(&mut request.body, class, session).await;
            let (only, check) = self
                .compaction
                .request_tools(session)
                .await
                .map_err(|why| super::generate::record_unread(session, &why))?;
            answer_check = check;
            match only {
                Some(names) => super::run_limits::keep_only_tools(&mut request.body, &names),
                None => {
                    let mut told = self.unknown.lock().unwrap_or_else(|p| p.into_inner());
                    for tool in super::run_limits::drop_unknown_tools(&mut request.body) {
                        if !told.contains(&tool) {
                            tracing::warn!(target: "antigravity", session = %session.session_ref, %tool,
                                "Antigravity offers a tool of its own that this version doesn't know; the model doesn't get it");
                            told.insert(tool);
                        }
                    }
                }
            }
        }
        if class != super::RequestClass::Planner {
            if class == super::RequestClass::Checkpoint {
                // The agent asks for its summary with the history, and then the request itself.
                self.show_pictures(&mut request.body, session, 1).await?;
            }
            return Ok(request);
        }
        let thinking = thinking_mode(&request.body);
        // Read before the plan, so the plan knows of every note that comes off a result.
        let notes = match self.compaction.notes(session).await {
            Ok(notes) => notes,
            Err(why) => return Err(self.refuse(session, why).await),
        };
        let mut step = match self.compaction.step(session, thinking).await {
            Ok(None) => {
                if answer_check {
                    request.answer_check_users =
                        self.unplanned_answer_check(session, &request.body).await;
                }
                self.show_pictures(&mut request.body, session, 0).await?;
                return Ok(request);
            }
            Ok(Some(step)) => step,
            Err(code) => return Err(step_refused(&code)),
        };
        // A view that cuts at the border names the last closed message. This conversation never
        // had it, so nothing of what the agent sends is cut.
        let cut = step.cut.as_deref().and_then(|cut| step.names.index(cut));
        let mut contents = request.body["contents"].take();
        let Some(items) = contents.as_array_mut() else {
            return Err(self
                .refuse(session, "the planner request has no contents".into())
                .await);
        };
        if summarized(items) {
            if let Err(why) = self
                .compaction
                .restore_checkpoint(session, items, cut)
                .await
            {
                return Err(self.refuse(session, why).await);
            }
        }
        omit_thinking(items);
        let (known, unsent) = match self.known(session, items, cut).await {
            Ok(paired) => paired,
            Err(why) => return Err(self.refuse(session, why).await),
        };
        if pictures::any(items) {
            if let Err(why) = pictures::name(&*self.compaction, session, items, &known).await {
                return Err(self.refuse(session, why).await);
            }
        }
        // A view edit this request can't take is reported to the runner, which then serves
        // the view without that part's edits, and after a second failure without the view.
        let mut round = 0;
        let mut rode = false;
        loop {
            let mut sent_users = Vec::new();
            let rendered = render_with_mids(
                items,
                &known,
                &unsent,
                &step.plan,
                step.render_epoch,
                &notes,
                &step.names,
                answer_check.then_some(&mut sent_users),
            );
            let failed = match rendered {
                Ok(rendered) => {
                    request.body["contents"] = Value::Array(rendered);
                    let checked =
                        pictures::finish(&*self.compaction, session, &mut request.body, &mut rode)
                            .await?;
                    if matches!(checked, pictures::Checked::Send) {
                        if answer_check && !rode {
                            request.answer_check_users =
                                self.compaction.answer_check_users(session, &sent_users);
                        }
                        break;
                    }
                    // The new view may cut further on, but never further back.
                    match self.compaction.step(session, thinking).await {
                        Ok(Some(next))
                            if next.cut.as_deref().and_then(|cut| next.names.index(cut)) >= cut =>
                        {
                            step = next;
                            continue;
                        }
                        Ok(_) => {
                            return Err(self
                                .refuse(
                                    session,
                                    "the view for a request with fewer pictures doesn't fit it"
                                        .into(),
                                )
                                .await)
                        }
                        Err(code) => return Err(step_refused(&code)),
                    }
                }
                Err(failed) => failed,
            };
            let moved = match (&failed.edit, step.view_version) {
                (Some((mid, part)), Some(version)) if round < 2 => {
                    self.compaction
                        .render_failed(session, version, mid, part)
                        .await
                }
                _ => false,
            };
            round += 1;
            if !moved {
                return Err(self.refuse(session, failed.why).await);
            }
            match self.compaction.step(session, thinking).await {
                Ok(Some(next)) if next.cut == step.cut => step = next,
                Ok(Some(_)) => {
                    return Err(self
                        .refuse(
                            session,
                            "the cut changed while rendering the request".into(),
                        )
                        .await)
                }
                Ok(None) => return Err(self
                    .refuse(
                        session,
                        "the session's plan named no compaction provider once its view was dropped"
                            .to_owned(),
                    )
                    .await),
                Err(code) => return Err(step_refused(&code)),
            }
        }
        request.reported_prompt_cap = Some(REPORTED_PROMPT_CAP);
        Ok(request)
    }

    async fn checkpoint_answer(
        &self,
        session: &super::Session,
        body: &Value,
    ) -> Result<super::request::Checkpoint, super::Refusal> {
        use super::request::Checkpoint;
        let managed = match self.compaction.manages(session).await {
            Ok(managed) => managed,
            Err(why) => return Err(self.refuse(session, why).await),
        };
        let steps = match self.compaction.tail_steps(session, 1).await {
            Ok(rows) => rows,
            Err(why) => return Err(self.refuse(session, why).await),
        };
        let marker = match checkpoint::answer(&session.session_ref, body, &steps) {
            Ok(marker) => marker,
            // Without a compaction provider the model answers every request, including one
            // that can't be told from a checkpoint.
            Err(_) if !managed => return Ok(Checkpoint::Forward),
            Err(why) => return Err(self.refuse(session, why).await),
        };
        if let (Some(_), Some(last)) = (&marker, steps.last()) {
            // Once this request is answered, by us or by the model, the agent may empty
            // every step up to the last one. No answer until they are saved.
            if let Err(why) = self.compaction.keep_steps(session, last.idx).await {
                return Err(self.refuse(session, why).await);
            }
        }
        Ok(match marker {
            _ if !managed => Checkpoint::Forward,
            Some(marker) => Checkpoint::Answer(marker),
            None => Checkpoint::Planner,
        })
    }
}
