//! A held host request asks for a view once, then falls back against the request
//! the host actually rebuilt. A fallback note is stored before it is sent so
//! later renders of the same image show the same text.

use std::collections::HashSet;

use cortexkit_role_compaction::media::{
    render_media_note, MediaKind, MediaLimit, MediaNoteReason, MediaOver,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{effort_catalog::MediaFacts, Refusal, RunRecord, Runner, SessionRecord};
use crate::neutral::{self, plan::HostPlan};

mod indexed;
mod notes;
pub(crate) use notes::prune_media_notes;
pub use notes::MediaNote;

pub(crate) const REASON: &str = "media_over_limit";
pub const TOO_LARGE: &str = cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE;

pub fn refused_limit(detail: Option<&str>) -> Result<Option<MediaLimit>, &'static str> {
    match detail {
        None => Ok(None),
        Some("count") => Ok(Some(MediaLimit::Count)),
        Some("long_edge_above") => Ok(Some(MediaLimit::LongEdgeAbove)),
        Some("request_bytes") => Ok(Some(MediaLimit::RequestBytes)),
        _ => Err("invalid_request"),
    }
}

pub(super) fn refusal_detail(report: &Value) -> Result<Option<MediaLimit>, &'static str> {
    refused_limit(
        report
            .get("detail")
            .map(|detail| detail.as_str().ok_or("invalid_request"))
            .transpose()?,
    )
}

/// A pre-forward refusal ends the named run immediately, even before its
/// first request starts it. No provider response is expected for that request.
pub(super) fn end_refused_media_step(
    tx: &mut super::store::Tx<'_>,
    run_id: &str,
    now: u64,
    limit: Option<MediaLimit>,
) -> rusqlite::Result<bool> {
    let Some(mut run) = tx.run_state::<RunRecord>(run_id)? else {
        return Ok(false);
    };
    if !matches!(run.state.as_str(), "active" | "pending") || run.cancel_requested {
        return Ok(false);
    }
    run.state = "error".into();
    run.reason = None;
    let mut error = json!(cortexkit_role_llm_runner::run::RunError::new(
        "permanent",
        "the model request exceeds a media limit",
        cortexkit_role_llm_runner::errors::provider_codes::MEDIA_LIMIT_EXCEEDED,
    ));
    if let Some(limit) = limit {
        error["detail"] = json!({"limit": limit});
    }
    run.error = Some(error);
    run.ended_at = Some(now);
    tx.put_run_state(run_id, &run)?;
    tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
    Ok(true)
}

#[derive(Debug, Deserialize)]
pub(crate) struct Ask {
    #[serde(default)]
    phase: Phase,
    pub media_over: Vec<MediaOver>,
    inventory: Vec<Inventory>,
    request_bytes: u64,
}

#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    #[default]
    First,
    Fallback,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    mid: String,
    part: String,
    wire_bytes: u64,
    #[serde(default)]
    digest: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(tag = "media_outcome", rename_all = "snake_case")]
pub enum Answer {
    View {
        plan: HostPlan,
        render_epoch: u32,
        view_version: u64,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        media_notes: Vec<MediaNote>,
    },
    Nothing,
    Replace {
        media_replacements: Vec<Replacement>,
    },
    Refused {
        refused: &'static str,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Replacement {
    mid: String,
    part: String,
    reason: MediaNoteReason,
    note: String,
    #[serde(skip)]
    digest: String,
    #[serde(skip)]
    view_part: String,
}

impl Ask {
    pub(crate) fn parse(value: &Value) -> Result<Self, &'static str> {
        if value["ask"] != REASON {
            return Err("invalid_media_ask");
        }
        let ask: Self = serde_json::from_value(value.clone()).map_err(|_| "invalid_media_ask")?;
        let mut keys = HashSet::new();
        let mut limits = HashSet::new();
        let total = ask
            .inventory
            .iter()
            .try_fold(0u64, |sum, item| sum.checked_add(item.wire_bytes));
        if total.is_none_or(|total| total > ask.request_bytes)
            || ask.inventory.iter().any(|item| item.mid.is_empty() || item.part.is_empty()
            || item.wire_bytes > ask.request_bytes || !keys.insert((&item.mid, &item.part))
            || item.digest.as_ref().is_some_and(|digest| digest.len() != 64
                || !digest.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())))
            || ask.media_over.iter().any(|over| {
                let name = match over.limit {
                    MediaLimit::Count => "count",
                    MediaLimit::LongEdgeAbove => "long_edge_above",
                    MediaLimit::RequestBytes => "request_bytes",
                    _ => return true,
                };
                !limits.insert(name) || !matches!((over.value, over.actual), (Some(value), Some(actual)) if actual > value)
                    || (over.limit == MediaLimit::RequestBytes && over.actual != Some(ask.request_bytes))
            })
        {
            return Err("invalid_media_ask");
        }
        Ok(ask)
    }

    fn rides(&self) -> bool {
        self.phase == Phase::First && !self.media_over.is_empty()
    }
}

/// Byte facts of an inventory item. The request names only a location and its
/// wire cost; the host's stored bytes determine its note and per-item limits.
#[derive(Debug)]
struct Candidate<'a> {
    item: &'a Inventory,
    ordinal: u64,
    answered: bool,
    mime: String,
    content: Option<Content>,
    view_part: String,
}

#[derive(Debug)]
struct Content {
    size: u64,
    edge: Option<u64>,
    sha: [u8; 32],
}

impl Content {
    fn of(bytes: &[u8]) -> Self {
        Self {
            size: bytes.len() as u64,
            edge: neutral::media::dimensions(bytes).map(|(width, height)| width.max(height)),
            sha: Sha256::digest(bytes).into(),
        }
    }
}

/// A picture type as the catalog names it, which is a MIME type or its last part alone.
fn image_format(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    match name.strip_prefix("image/").unwrap_or(&name) {
        "jpg" => "jpeg".to_owned(),
        format => format.to_owned(),
    }
}

impl Candidate<'_> {
    fn kind(&self) -> MediaKind {
        if self.mime.starts_with("image/") {
            MediaKind::Image
        } else {
            MediaKind::Document
        }
    }

    fn per_item(&self, facts: &MediaFacts) -> Option<MediaNoteReason> {
        if self.kind() != MediaKind::Image {
            return None;
        }
        if let Some(formats) = &facts.image_formats {
            if formats.is_empty() {
                return Some(MediaNoteReason::Modality);
            }
            let mime = image_format(&self.mime);
            if !formats.iter().any(|name| image_format(name) == mime) {
                return Some(MediaNoteReason::Mime);
            }
        }
        self.content.as_ref().and_then(|content| {
            (facts.image_bytes.is_some_and(|max| content.size > max)
                || content
                    .edge
                    .zip(facts.image_long_edge_px)
                    .is_some_and(|(edge, max)| edge > max))
            .then_some(MediaNoteReason::TooLarge)
        })
    }

    fn replacement(&self, reason: MediaNoteReason) -> Option<Replacement> {
        let content = self.content.as_ref()?;
        if self.kind() != MediaKind::Image {
            return None;
        }
        Some(Replacement {
            mid: self.item.mid.clone(),
            part: self.item.part.clone(),
            reason,
            note: render_media_note(&self.mime, content.size, &content.sha, reason),
            digest: content.digest(),
            view_part: self.view_part.clone(),
        })
    }
}

fn candidate<'a>(
    item: &'a Inventory,
    ordinal: u64,
    (mime, content, view_part): (&str, Option<Content>, String),
) -> Option<Candidate<'a>> {
    if item.digest.as_ref().is_some_and(|expected| {
        content
            .as_ref()
            .is_none_or(|found| found.digest() != *expected)
    }) {
        return None;
    }
    Some(Candidate {
        item,
        ordinal,
        answered: false,
        mime: mime.to_owned(),
        content,
        view_part,
    })
}

impl Content {
    fn digest(&self) -> String {
        format!("{:x}", sha2::digest::Output::<Sha256>::from(self.sha))
    }
}

fn replacements(facts: &MediaFacts, ask: &Ask, mut candidates: Vec<Candidate<'_>>) -> Answer {
    // Stable sort is significant: two media items on the same entry keep their
    // request order (including the order of attachments on a single tool result).
    candidates.sort_by_key(|candidate| candidate.ordinal);
    let mut removed = HashSet::new();
    let mut rows = Vec::new();
    let mut request_bytes = ask.request_bytes;
    let update_bytes = |bytes: u64, candidate: &Candidate<'_>, row: &Replacement| {
        // The wire size is the carrier the hook removes. Budget the replacement
        // as a text block; the hook remeasures the provider-specific byte framing.
        let note = json!({"type": "text", "text": row.note}).to_string().len() as u64;
        bytes
            .saturating_sub(candidate.item.wire_bytes)
            .saturating_add(note)
    };
    let refusal = || Answer::Refused { refused: TOO_LARGE };
    for (index, candidate) in candidates.iter().enumerate() {
        if let Some(reason) = candidate.per_item(facts) {
            let Some(row) = candidate.replacement(reason) else {
                // A reference with no readable payload gives us no digest for
                // its note. It is not a candidate for replacement.
                continue;
            };
            request_bytes = update_bytes(request_bytes, candidate, &row);
            removed.insert(index);
            rows.push(row);
        }
    }
    let counted = |candidate: &Candidate<'_>| {
        facts
            .request
            .as_ref()
            .and_then(|rules| rules.count.as_ref())
            .and_then(|count| count.kinds.as_ref())
            .is_none_or(|kinds| kinds.contains(&candidate.kind()))
    };
    let within = |over: &MediaOver, removed: &HashSet<usize>, request_bytes| {
        let rules = facts.request.as_ref();
        let value = over.value.unwrap_or(0);
        let actual = over.actual.unwrap_or(0);
        match over.limit {
            MediaLimit::Count => {
                actual.saturating_sub(
                    removed
                        .iter()
                        .filter(|&&index| counted(&candidates[index]))
                        .count() as u64,
                ) <= value
            }
            MediaLimit::RequestBytes => request_bytes <= value,
            MediaLimit::LongEdgeAbove => {
                let remaining = ask.inventory.len().saturating_sub(removed.len()) as u64;
                // Catalog thresholds count both images and documents, regardless
                // of which kinds the independent image-count rule counts.
                let Some(edges) = rules.and_then(|rules| rules.long_edge_above.as_deref()) else {
                    // The measured edge alone does not say at what item count
                    // its rule stops applying.
                    return false;
                };
                edges
                    .iter()
                    .filter(|edge| remaining > edge.above)
                    .all(|rule| {
                        if rule.px < actual && candidates.len() < ask.inventory.len() {
                            // The host reported media we could not locate in history.
                            return false;
                        }
                        candidates
                            .iter()
                            .enumerate()
                            .filter(|(index, candidate)| {
                                !removed.contains(index) && candidate.kind() == MediaKind::Image
                            })
                            .all(|(_, candidate)| {
                                candidate
                                    .content
                                    .as_ref()
                                    .and_then(|content| content.edge)
                                    .map_or(actual <= rule.px, |edge| edge <= rule.px)
                            })
                    })
            }
            _ => false,
        }
    };
    let holds = |removed: &HashSet<usize>, request_bytes| {
        let mut limits = ask.media_over.iter();
        limits.all(|over| within(over, removed, request_bytes))
    };
    if holds(&removed, request_bytes) {
        if rows.is_empty() {
            return refusal();
        }
        return Answer::Replace {
            media_replacements: rows,
        };
    }
    // A few wide images can be all that keeps a chat with many items from fitting. Without them
    // it fits for good; oldest first, one more item would go with every new one, and the
    // provider's cache of all that follows it each time.
    let only_wide = ask.media_over.iter().all(|over| {
        over.limit == MediaLimit::LongEdgeAbove || within(over, &removed, request_bytes)
    });
    let left = ask.inventory.len().saturating_sub(removed.len()) as u64;
    let wide = only_wide.then(|| wide_images(facts, left, &candidates, &removed));
    if let Some(wide) = wide.flatten() {
        let without: HashSet<usize> = removed.iter().chain(&wide).copied().collect();
        let notes: Option<Vec<_>> = wide
            .iter()
            .map(|&index| candidates[index].replacement(MediaNoteReason::RequestCap))
            .collect();
        if let Some(notes) = notes.filter(|_| holds(&without, request_bytes)) {
            rows.extend(notes);
            return Answer::Replace {
                media_replacements: rows,
            };
        }
    }
    // The oldest go in steps of a quarter of the limit, so that the next items fit without
    // another change. Taking out only what is over would cost the cache at every new one.
    let (mut due_items, mut due_counted, mut due_bytes) = (0, 0, 0);
    for over in &ask.media_over {
        if within(over, &removed, request_bytes) {
            continue;
        }
        let limit = over.value.unwrap_or(0);
        let actual = over.actual.unwrap_or(0);
        match over.limit {
            MediaLimit::Count => {
                let gone = removed.iter().filter(|&&index| counted(&candidates[index]));
                let now = actual.saturating_sub(gone.count() as u64);
                due_counted = in_steps(now, limit);
            }
            MediaLimit::RequestBytes => due_bytes = in_steps(request_bytes, limit),
            MediaLimit::LongEdgeAbove => {
                let rules = facts.request.as_ref();
                let rules = rules.and_then(|rules| rules.long_edge_above.as_deref());
                let broken = rules.unwrap_or_default().iter();
                let broken = broken.filter(|rule| rule.px < actual);
                due_items = broken
                    .map(|rule| in_steps(left, rule.above))
                    .max()
                    .unwrap_or(0);
            }
            _ => {}
        }
    }
    for (index, candidate) in candidates.iter().enumerate() {
        if !candidate.answered || removed.contains(&index) {
            continue;
        }
        if let Some(row) = candidate.replacement(MediaNoteReason::RequestCap) {
            let bytes = update_bytes(request_bytes, candidate, &row);
            due_bytes = due_bytes.saturating_sub(request_bytes.saturating_sub(bytes));
            due_items = due_items.saturating_sub(1);
            due_counted = due_counted.saturating_sub(u64::from(counted(candidate)));
            request_bytes = bytes;
            removed.insert(index);
            rows.push(row);
            let done = due_items == 0 && due_counted == 0 && due_bytes == 0;
            if done && holds(&removed, request_bytes) {
                break;
            }
        }
    }
    // What the model hasn't answered stays, also when that leaves a step incomplete.
    if !rows.is_empty() && holds(&removed, request_bytes) {
        return Answer::Replace {
            media_replacements: rows,
        };
    }
    refusal()
}

/// How much of `now` is over `limit`, rounded up to whole quarters of the limit.
fn in_steps(now: u64, limit: u64) -> u64 {
    let quarter = (limit / 4).max(1);
    now.saturating_sub(limit).div_ceil(quarter) * quarter
}

/// The images that break the request's `long_edge_above` limits while `items` are left in it,
/// when the model answered them all and they are at most a quarter of the items the limit
/// allows. Taking out more would leave a chat full of large screenshots without any picture.
fn wide_images(
    facts: &MediaFacts,
    items: u64,
    candidates: &[Candidate<'_>],
    removed: &HashSet<usize>,
) -> Option<Vec<usize>> {
    let rules = facts.request.as_ref()?.long_edge_above.as_ref()?;
    let mut wide = std::collections::BTreeSet::new();
    for rule in rules.iter().filter(|rule| items > rule.above) {
        let over = |candidate: &Candidate<'_>| {
            let edge = candidate.content.as_ref().and_then(|content| content.edge);
            candidate.kind() == MediaKind::Image && edge.is_some_and(|edge| edge > rule.px)
        };
        let of_rule: Vec<usize> = (0..candidates.len())
            .filter(|index| !removed.contains(index) && over(&candidates[*index]))
            .collect();
        if of_rule.len() as u64 > rule.above / 4 {
            return None;
        }
        wide.extend(of_rule);
    }
    let answered = wide.iter().all(|&index| candidates[index].answered);
    (answered && !wide.is_empty()).then(|| wide.into_iter().collect())
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Default)]
struct MediaHistory {
    positions: std::collections::HashMap<String, u64>,
    rows: std::collections::HashMap<String, Value>,
    newest_reply: Option<u64>,
}

#[cfg(any(test, feature = "test-seams"))]
impl MediaHistory {
    fn candidates<'a>(&self, ask: &'a Ask, harness: &str) -> Vec<Candidate<'a>> {
        ask.inventory
            .iter()
            .filter_map(|item| {
                let ordinal = *self.positions.get(&item.mid)?;
                let row = self.rows.get(&item.mid)?;
                let mut found = candidate(item, ordinal, native_media(harness, row, &item.part)?)?;
                found.answered = self.newest_reply.is_some_and(|reply| reply > ordinal);
                Some(found)
            })
            .collect()
    }
}

pub(super) fn anthropic_bytes(block: &Value) -> Option<Vec<u8>> {
    let source = &block["source"];
    let data = source["data"].as_str()?;
    match source["type"].as_str()? {
        "base64" => neutral::media::decode(data),
        "text" => Some(data.as_bytes().to_vec()),
        _ => None,
    }
}

enum Location<'a> {
    Media(usize),
    Call(&'a str, usize),
}

impl<'a> Location<'a> {
    fn parse(part: &'a str) -> Option<Self> {
        let index = |at: &str| {
            if at.bytes().all(|byte| byte.is_ascii_digit()) {
                at.parse().ok()
            } else {
                None
            }
        };
        if let Some(at) = part.strip_prefix("media:") {
            return Some(Self::Media(index(at)?));
        }
        let (call, at) = part.strip_prefix("call:")?.rsplit_once('/')?;
        (!call.is_empty()).then_some(Self::Call(call, index(at)?))
    }
}

fn opencode_file(row: &Value, at: usize) -> Option<(usize, &Value)> {
    let mut seen = HashSet::new();
    row["files"]
        .as_array()?
        .iter()
        .enumerate()
        .filter(|(_, file)| {
            let Some(mime) = file["mime"].as_str() else {
                return false;
            };
            let image = matches!(
                mime,
                "image/png" | "image/jpeg" | "image/gif" | "image/webp"
            );
            if !image && mime != "application/pdf" {
                return false;
            }
            // The host sends inline images repeated under the same mention only once.
            if image && file["source"]["type"] == "inline" {
                if let Some(mention) = file["mention"]["text"]
                    .as_str()
                    .filter(|text| !text.is_empty())
                {
                    return seen.insert((
                        mime,
                        file["name"].as_str(),
                        file["description"].as_str(),
                        mention,
                        file["data"].as_str(),
                    ));
                }
            }
            true
        })
        .nth(at)
}

fn native_media<'a>(
    harness: &str,
    row: &'a Value,
    part: &str,
) -> Option<(&'a str, Option<Content>, String)> {
    let location = Location::parse(part)?;
    let data =
        |block: &'a Value, field: &str| block[field].as_str().and_then(neutral::media::decode);
    let at = |content: &'a Value, at: usize| content.as_array()?.get(at);
    let (mime, bytes, view_part) = match (harness, location) {
        (crate::runner::host::OPENCODE2, Location::Media(index)) => {
            let (at, file) = opencode_file(row, index)?;
            (
                file["mime"].as_str()?,
                data(file, "data"),
                format!("file:{at}"),
            )
        }
        (crate::runner::host::OPENCODE2, Location::Call(call, index)) => {
            let (tool_at, tool) = row["content"]
                .as_array()?
                .iter()
                .enumerate()
                .find(|(_, item)| item["type"] == "tool" && item["id"] == call)?;
            let file = at(&tool["state"]["content"], index)?;
            if file["type"] == "text" {
                return None;
            }
            let mime = file["mime"]
                .as_str()
                .or_else(|| file["mediaType"].as_str())?;
            let bytes = file["uri"]
                .as_str()
                .filter(|uri| uri.starts_with("data:"))
                .or_else(|| file["data"].as_str())
                .and_then(neutral::media::decode);
            (mime, bytes, tool_at.to_string())
        }
        (crate::runner::host::PI, location) => {
            let (block, view_part) = match location {
                Location::Media(index) => {
                    let (at, block) = row["message"]["content"]
                        .as_array()?
                        .iter()
                        .enumerate()
                        .filter(|(_, item)| item["type"] == "image")
                        .nth(index)?;
                    (block, at.to_string())
                }
                Location::Call(..) => return None,
            };
            if block["type"] != "image" {
                return None;
            }
            (block["mimeType"].as_str()?, data(block, "data"), view_part)
        }
        (crate::runner::host::CLAUDE_CODE, location) => {
            let (block, view_part) = match location {
                Location::Media(index) => {
                    let (at, block) =
                        neutral::media::anthropic_media_blocks(&row["message"]).nth(index)?;
                    (block, at.to_string())
                }
                Location::Call(..) => return None,
            };
            return claude_media(block, view_part);
        }
        (crate::runner::host::ANTIGRAVITY, Location::Media(index)) => {
            let (at, part) = row["parts"]
                .as_array()?
                .iter()
                .enumerate()
                .filter(|(_, part)| part.get("inlineData").is_some())
                .nth(index)?;
            return step_media(&part["inlineData"], at.to_string());
        }
        _ => return None,
    };
    Some((mime, bytes.as_deref().map(Content::of), view_part))
}

/// A picture of an Antigravity step. A step with picture rows gives its facts by reference.
fn step_media(data: &Value, part: String) -> Option<(&str, Option<Content>, String)> {
    if data["type"] != "media_ref" {
        let bytes = data["data"].as_str().and_then(neutral::media::decode);
        return Some((
            data["mimeType"].as_str()?,
            bytes.as_deref().map(Content::of),
            part,
        ));
    }
    let hex = data["sha256"].as_str()?;
    let mut sha = [0; 32];
    for (at, byte) in sha.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(2 * at..2 * at + 2)?, 16).ok()?;
    }
    let content = Content {
        size: data["byte_size"].as_u64()?,
        edge: data["width"].as_u64().max(data["height"].as_u64()),
        sha,
    };
    Some((data["mime"].as_str()?, Some(content), part))
}

fn claude_media(block: &Value, part: String) -> Option<(&str, Option<Content>, String)> {
    if !neutral::media::anthropic_media_block(block) {
        return None;
    }
    let mime = block["source"]["media_type"]
        .as_str()
        .or_else(|| (block["type"] == "document").then_some("application/pdf"))?;
    Some((
        mime,
        anthropic_bytes(block).as_deref().map(Content::of),
        part,
    ))
}

fn native_calls<'a>(harness: &str, row: &'a Value) -> impl Iterator<Item = &'a str> {
    let steps = (harness == crate::runner::host::ANTIGRAVITY)
        .then(|| row["parts"].as_array())
        .flatten();
    let step_calls = steps
        .into_iter()
        .flatten()
        .filter_map(|part| part["functionCall"]["id"].as_str());
    let kind = match harness {
        crate::runner::host::PI => Some("toolCall"),
        crate::runner::host::CLAUDE_CODE => Some("tool_use"),
        _ => None,
    };
    row["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(move |part| {
            let kind = kind?;
            if part["type"] == kind {
                part["id"].as_str()
            } else {
                None
            }
        })
        .chain(step_calls)
}

fn is_finished_reply(harness: &str, row: &Value) -> bool {
    if !row["error"].is_null() {
        return false;
    }
    match harness {
        crate::runner::host::OPENCODE2 => {
            row["type"] == "assistant" && row["time"]["completed"].is_u64()
        }
        crate::runner::host::PI => {
            row["message"]["role"] == "assistant"
                && matches!(
                    row["message"]["stopReason"].as_str(),
                    Some("stop" | "length" | "toolUse")
                )
        }
        crate::runner::host::CLAUDE_CODE => {
            row["role"] == "assistant" && row["message"]["content"].is_array()
        }
        crate::runner::host::ANTIGRAVITY => {
            row["kind"] == "model" && row["status"] == 3 && row["finishedAt"].is_u64()
        }
        _ => false,
    }
}

impl Runner {
    #[cfg(any(test, feature = "test-seams"))]
    pub fn seed_held_media_run(&self, reference: &str) -> String {
        let session = self.session(reference).unwrap().unwrap();
        let id = format!("run_{}", uuid::Uuid::new_v4().simple());
        let run: RunRecord = serde_json::from_value(json!({
            "run_id":id,"lineage":session.lineage,"send_id":"held-media","state":"pending",
        }))
        .unwrap();
        self.store
            .write(reference, |tx| tx.put_run(&id, &run))
            .unwrap();
        id
    }

    pub fn refuse_media_step(
        &self,
        reference: &str,
        run_id: &str,
        limit: Option<MediaLimit>,
    ) -> Result<bool, Refusal> {
        let now = self.now();
        Ok(self.store.write(reference, |tx| {
            end_refused_media_step(tx, run_id, now, limit)
        })?)
    }

    pub fn refuse_media_step_wire(
        &self,
        reference: &str,
        report: &Value,
    ) -> Result<(), &'static str> {
        let run_id = report["run_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or("invalid_request")?;
        self.refuse_media_step(reference, run_id, refusal_detail(report)?)
            .map(|_| ())
            .map_err(|_| "shim_unavailable")
    }

    /// The run an attached hook keys its request reports by. Its request can
    /// reach the hook before host observation promotes it from pending to active.
    pub fn media_request_run_id(&self, reference: &str) -> Option<String> {
        self.store
            .read(reference, |tx| {
                let runs = tx.live_runs::<RunRecord>()?;
                let newest = |state| runs.iter().rev().find(|run| run.state == state);
                Ok(newest("active")
                    .or_else(|| newest("pending"))
                    .map(|run| run.run_id.clone()))
            })
            .ok()
            .flatten()
    }

    /// The picture types that the model of the session's latest request takes, for the provider
    /// of a call that this model made: it can then send a smaller type than PNG. `None` when
    /// the model catalog doesn't name them. On hosts other than Pi it's also `None` after a
    /// module restart, until the next request.
    /// When a later request goes to a model that doesn't take a picture's type, that request
    /// carries a note in its place ([`Candidate::per_item`]).
    pub(crate) fn image_types(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Option<Vec<String>> {
        let facts = self.latest_serving_facts(reference, session)?;
        let named = facts.media.image_formats.as_ref()?;
        Some(
            named
                .iter()
                .map(|name| format!("image/{}", image_format(name)))
                .collect(),
        )
    }

    fn request_media_facts(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<MediaFacts, Refusal> {
        let request = self.request_route(reference, session)?;
        Ok(self
            .request_serving_facts(
                reference,
                session,
                request.run_id.as_deref(),
                request
                    .model
                    .as_ref()
                    .map(|model| (model.provider.as_str(), model.model.as_str())),
            )
            .map(|facts| facts.media.clone())
            .unwrap_or_default())
    }

    /// The serving route's frozen facts, including the limits that only the
    /// hook (not the compaction provider) needs. Unknown fields stay absent.
    pub async fn request_media_limits(&self, reference: &str) -> Option<Value> {
        let session = self.session(reference).ok().flatten()?;
        let facts = self.request_media_facts(reference, &session).ok()?;
        let Value::Object(mut object) = serde_json::to_value(facts).ok()? else {
            return None;
        };
        if let Some(Value::Object(request)) = object.remove("request") {
            object.extend(request);
        }
        (!object.is_empty()).then_some(Value::Object(object))
    }

    pub async fn answer_media_limits_if_full(&self, reference: &str, answer: &mut Value) {
        if answer["held"]["same"] == true && answer["plan"].is_null() {
            return;
        }
        if let Some(media) = self.request_media_limits(reference).await {
            answer["media_limits"] = media;
        }
    }

    pub(crate) async fn answer_media_step(
        &self,
        reference: &str,
        ask: Ask,
        at_ms: Option<u64>,
    ) -> Result<Answer, Refusal> {
        let _activity =
            self.move_activity(reference, crate::agent_data::freeze::Work::Compaction)?;
        let session = self
            .session(reference)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        if ask.rides() {
            let mut reply = self
                .ride_for_media(
                    reference,
                    &session,
                    ask.media_over,
                    Some(at_ms.unwrap_or_else(|| self.now())),
                )
                .await?;
            if let Some(Answer::View { media_notes, .. }) = &mut reply {
                *media_notes = self.media_notes(reference).await;
            }
            return Ok(reply.unwrap_or(Answer::Nothing));
        }
        let facts = self.request_media_facts(reference, &session)?;
        let candidates = self
            .indexed_media_candidates(reference, &session, &ask)
            .await?;
        let answer = replacements(&facts, &ask, candidates);
        if !self.record_media_notes(reference, &session, &answer)? {
            return Ok(Answer::Refused { refused: TOO_LARGE });
        }
        Ok(answer)
    }

    pub async fn answer_media_step_wire(&self, reference: &str, value: &Value) -> Value {
        let answer = match Ask::parse(value) {
            Ok(ask) => {
                self.answer_media_step(reference, ask, value["at_ms"].as_u64())
                    .await
            }
            Err(refused) => return json!(Answer::Refused { refused }),
        };
        match answer {
            Ok(answer) => json!(answer),
            Err(refusal) => {
                tracing::warn!(target: "compaction", session = reference, code = %refusal.code, refusal_message = %refusal.message,
                    "held media request could not be answered");
                json!(Answer::Refused {
                    refused: "shim_unavailable"
                })
            }
        }
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub mod samples;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    fn history() -> MediaHistory {
        let file = json!({"mime":"image/png", "data":PNG, "source":{"type":"inline"}});
        MediaHistory {
            positions: HashMap::from([("first".into(), 1), ("last".into(), 3)]),
            rows: HashMap::from([
                (
                    "first".into(),
                    json!({"id":"first","type":"user","files":[file, file]}),
                ),
                (
                    "last".into(),
                    json!({"id":"last","type":"user","files":[file]}),
                ),
            ]),
            newest_reply: Some(2),
        }
    }

    #[test]
    fn media_fallback_is_stable_and_never_replaces_unanswered_person_media() {
        let history = history();
        let build = |value| {
            Ask::parse(
                &json!({"ask":REASON,"phase":"fallback", "request_bytes":400,
                    "media_over":[{"limit":"count","value":value,"actual":3}],
                    "inventory":[{"mid":"last","part":"media:0","wire_bytes":120},
                                 {"mid":"first","part":"media:1","wire_bytes":120},
                                 {"mid":"first","part":"media:0","wire_bytes":120}]
                }),
            )
            .unwrap()
        };
        let run = |ask: Ask| {
            json!(replacements(
                &MediaFacts::default(),
                &ask,
                history.candidates(&ask, crate::runner::host::OPENCODE2)
            ))
        };
        let first = run(build(1));
        assert_eq!(first, run(build(1)));
        let list = first["media_replacements"].as_array().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0]["mid"], "first");
        assert_eq!(list[0]["part"], "media:1");
        assert_eq!(list[1]["part"], "media:0");
        assert_eq!(list[0]["reason"], "request_cap");
        assert!(list[0]["note"]
            .as_str()
            .unwrap()
            .ends_with("reason=request_cap]"));
        assert_eq!(
            run(build(0)),
            json!({"media_outcome":"refused","refused":"media_too_large"})
        );
    }

    #[test]
    fn claude_media_lookup_counts_url_blocks_and_requires_a_matching_digest() {
        let row = json!({"message":{"content":[
            {"type":"image","source":{"type":"url","url":"https://example.invalid/a"}},
            {"type":"text","text":"not media"},
            {"type":"document","source":{"type":"url","url":"https://example.invalid/b"}},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"b25l"}},
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"dHdv"}},
        ]}});
        assert_eq!(
            neutral::media::anthropic_media_blocks(&row["message"])
                .map(|(at, _)| at)
                .collect::<Vec<_>>(),
            [0, 2, 3, 4]
        );
        let history = MediaHistory {
            positions: HashMap::from([("prompt".into(), 1)]),
            rows: HashMap::from([("prompt".into(), row)]),
            newest_reply: Some(2),
        };
        let ask = |digest: String| {
            Ask::parse(&json!({"ask":REASON,"phase":"fallback",
                "request_bytes":400,"media_over":[{"limit":"count","value":0,"actual":1}],
                "inventory":[{"mid":"prompt","part":"media:2","wire_bytes":120,"digest":digest}]
            }))
            .unwrap()
        };
        let run = |ask: Ask| {
            json!(replacements(
                &MediaFacts::default(),
                &ask,
                history.candidates(&ask, crate::runner::host::CLAUDE_CODE)
            ))
        };
        let correct = run(ask(format!("{:x}", Sha256::digest(b"one"))));
        assert_eq!(correct["media_outcome"], "replace", "{correct}");
        let shifted = run(ask(format!("{:x}", Sha256::digest(b"two"))));
        assert_eq!(shifted["media_outcome"], "refused", "{shifted}");
    }

    #[test]
    fn media_fallback_never_answers_replace_without_a_named_replacement() {
        let ask = Ask::parse(&json!({"ask":REASON,"request_bytes":300,"media_over":[],
            "inventory":[]
        }))
        .unwrap();
        assert_eq!(
            json!(replacements(&MediaFacts::default(), &ask, Vec::new())),
            json!({"media_outcome":"refused","refused":"media_too_large"})
        );
    }

    #[test]
    fn media_item_only_ask_replaces_even_unanswered_media_without_a_ride() {
        let history = history();
        let ask = Ask::parse(&json!({"ask":REASON,"request_bytes":120,"media_over":[],
            "inventory":[{"mid":"last","part":"media:0","wire_bytes":120}]
        }))
        .unwrap();
        assert!(!ask.rides());
        assert!(!history.candidates(&ask, crate::runner::host::OPENCODE2)[0].answered);
        for (facts, reason) in [
            (
                MediaFacts {
                    image_formats: Some(vec!["jpeg".into()]),
                    ..Default::default()
                },
                "mime",
            ),
            (
                MediaFacts {
                    image_formats: Some(Vec::new()),
                    ..Default::default()
                },
                "modality",
            ),
            (
                MediaFacts {
                    image_bytes: Some(40),
                    ..Default::default()
                },
                "too_large",
            ),
        ] {
            let result = json!(replacements(
                &facts,
                &ask,
                history.candidates(&ask, crate::runner::host::OPENCODE2)
            ));
            assert_eq!(result["media_replacements"][0]["reason"], reason);
        }
    }

    /// Claude's rule: above 20 items no side of an image is longer than 3,000 pixels.
    fn claude_facts() -> MediaFacts {
        let rules = json!({"long_edge_above": [{"above": 20, "px": 3000}]});
        MediaFacts {
            request: Some(serde_json::from_value(rules).unwrap()),
            ..Default::default()
        }
    }

    /// The items left out of a chat of images with these longest sides, whose last
    /// `unanswered` the model hasn't seen.
    fn left_out(edges: &[u64], unanswered: usize, more: Value) -> Vec<usize> {
        let mut media_over = more.as_array().unwrap().clone();
        let widest = edges.iter().max().unwrap();
        if *widest > 3000 {
            media_over.push(json!({"limit": "long_edge_above", "value": 3000,
                "actual": widest}));
        }
        let inventory: Vec<Value> = (0..edges.len())
            .map(|at| json!({"mid": at.to_string(), "part": "media:0", "wire_bytes": 1000}))
            .collect();
        let ask = Ask::parse(&json!({"ask": REASON, "phase": "fallback",
            "request_bytes": 200_000, "media_over": media_over, "inventory": inventory}))
        .unwrap();
        let candidates = ask.inventory.iter().zip(edges).enumerate();
        let candidates = candidates.map(|(at, (item, edge))| Candidate {
            item,
            ordinal: at as u64,
            answered: at < edges.len() - unanswered,
            mime: "image/png".into(),
            content: Some(Content {
                size: 75,
                edge: Some(*edge),
                sha: [at as u8; 32],
            }),
            view_part: String::new(),
        });
        match replacements(&claude_facts(), &ask, candidates.collect()) {
            Answer::Replace { media_replacements } => media_replacements
                .iter()
                .map(|row| row.mid.parse().unwrap())
                .collect(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_few_wide_images_go_before_the_oldest_ones() {
        let none = json!([]);
        let mut edges = vec![1000; 22];
        edges[7] = 4096;
        assert_eq!(left_out(&edges, 1, none.clone()), [7]);
        // Five are a quarter of 20, six are more.
        for at in [9, 11, 12, 15] {
            edges[at] = 3001;
        }
        assert_eq!(left_out(&edges, 1, none.clone()), [7, 9, 11, 12, 15]);
        edges[16] = 3001;
        assert_eq!(left_out(&edges, 1, none.clone()), [0, 1, 2, 3, 4]);
        // Another broken limit counts the images whatever their size.
        let mut edges = vec![1000; 22];
        edges[7] = 4096;
        let count = json!([{"limit": "count", "value": 19, "actual": 22}]);
        assert_eq!(left_out(&edges, 1, count), [0, 1, 2, 3, 4]);
    }

    /// The order that costs the least: the model sees the new wide image once, and from then
    /// on it's the one that stays out.
    #[test]
    fn a_new_wide_image_is_seen_once_and_then_goes() {
        let mut edges = vec![1000; 21];
        edges.push(4096);
        assert_eq!(left_out(&edges, 1, json!([])), [0, 1, 2, 3, 4]);
        edges.push(1000);
        assert_eq!(left_out(&edges, 1, json!([])), [21]);
    }

    #[test]
    fn the_oldest_items_go_in_quarters_of_the_limit() {
        let small = |items: u64, limit: &str, value: u64, actual: u64| {
            let more = json!([{"limit": limit, "value": value, "actual": actual}]);
            left_out(&vec![1000; items as usize], 1, more).len()
        };
        for (items, gone) in [(101, 25), (125, 25), (126, 50)] {
            assert_eq!(small(items, "count", 100, items), gone, "{items}");
        }
        // 200,000 bytes are 1,000 too many, a quarter of the limit is 49,750. A step that isn't
        // complete is fine once the newest image, which must stay, is the only one left.
        let note = json!({"type": "text", "text": render_media_note(
            "image/png", 75, &[0; 32], MediaNoteReason::RequestCap)});
        let saved = 1000 - note.to_string().len() as u64;
        let gone = small(101, "request_bytes", 199_000, 200_000) as u64;
        assert_eq!(gone, 49_750_u64.div_ceil(saved));
        assert_eq!(small(3, "request_bytes", 199_000, 200_000), 2);
    }
}
