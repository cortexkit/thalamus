//! A held host request asks for a view once, then falls back against the request
//! the host actually rebuilt. A fallback note is stored before it is sent so
//! later renders of the same image show the same text.

use std::collections::{HashMap, HashSet};

use cortexkit_role_compaction::media::{
    render_media_note, MediaKind, MediaLimit, MediaNoteReason, MediaOver,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{effort_catalog::MediaFacts, Refusal, RunRecord, Runner, SessionRecord};
use crate::neutral::{self, plan::HostPlan};

mod notes;
pub(crate) use notes::prune_media_notes;
pub(crate) use notes::MediaNote;

pub(crate) const REASON: &str = "media_over_limit";
pub(crate) const TOO_LARGE: &str = cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE;

/// Keep media limits off in shipped builds until their request and storage paths
/// are ready. Test-support builds still exercise the full feature.
pub(crate) const ENABLED: bool = cfg!(feature = "test-support");

pub(crate) fn refused_limit(detail: Option<&str>) -> Result<Option<MediaLimit>, &'static str> {
    if !ENABLED {
        return Err("invalid_request");
    }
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
pub(crate) enum Answer {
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
pub(crate) struct Replacement {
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
    mime: &'a str,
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
            let normalize = |name: &str| {
                let name = name.to_ascii_lowercase();
                match name.strip_prefix("image/").unwrap_or(&name) {
                    "jpg" => "jpeg".to_owned(),
                    format => format.to_owned(),
                }
            };
            let mime = normalize(self.mime);
            if !formats.iter().any(|name| normalize(name) == mime) {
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
            note: render_media_note(self.mime, content.size, &content.sha, reason),
            digest: content.digest(),
            view_part: self.view_part.clone(),
        })
    }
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
    let holds = |removed: &HashSet<usize>, request_bytes| {
        let rules = facts.request.as_ref();
        ask.media_over.iter().all(|over| {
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
                    let Some(edges) = rules.and_then(|rules| rules.long_edge_above.as_deref())
                    else {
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
        })
    };
    if holds(&removed, request_bytes) {
        if rows.is_empty() {
            return refusal();
        }
        return Answer::Replace {
            media_replacements: rows,
        };
    }
    for (index, candidate) in candidates.iter().enumerate() {
        if !candidate.answered || removed.contains(&index) {
            continue;
        }
        if let Some(row) = candidate.replacement(MediaNoteReason::RequestCap) {
            request_bytes = update_bytes(request_bytes, candidate, &row);
            removed.insert(index);
            rows.push(row);
            if holds(&removed, request_bytes) {
                return Answer::Replace {
                    media_replacements: rows,
                };
            }
        }
    }
    refusal()
}

#[derive(Default)]
struct MediaHistory {
    positions: HashMap<String, u64>,
    rows: HashMap<String, Value>,
    following: HashMap<String, Vec<String>>,
    newest_reply: Option<u64>,
}

impl MediaHistory {
    fn candidates<'a>(&'a self, ask: &'a Ask, harness: &str) -> Vec<Candidate<'a>> {
        ask.inventory
            .iter()
            .filter_map(|item| {
                let ordinal = *self.positions.get(&item.mid)?;
                let row = self.rows.get(&item.mid)?;
                let (mime, content, view_part) = native_media(harness, row, &item.part, |call| {
                    self.tool_result(harness, &item.mid, call)
                })?;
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
                    answered: self.newest_reply.is_some_and(|reply| reply > ordinal),
                    mime,
                    content,
                    view_part,
                })
            })
            .collect()
    }

    fn tool_result(&self, harness: &str, mid: &str, call: &str) -> Option<&Value> {
        let next = self.following.get(mid)?;
        match harness {
            crate::pi_head::HARNESS => {
                for id in next {
                    let message = &self.rows.get(id)?["message"];
                    match message["role"].as_str()? {
                        "toolResult" if message["toolCallId"] == call => return Some(message),
                        "toolResult" | "system" => continue,
                        _ => break,
                    }
                }
                None
            }
            crate::claude_code::HARNESS => self.rows.get(next.first()?)?["message"]["content"]
                .as_array()?
                .iter()
                .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == call),
            _ => None,
        }
    }
}

fn anthropic_bytes(block: &Value) -> Option<Vec<u8>> {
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
    tool_result: impl FnOnce(&str) -> Option<&'a Value>,
) -> Option<(&'a str, Option<Content>, String)> {
    let location = Location::parse(part)?;
    let data =
        |block: &'a Value, field: &str| block[field].as_str().and_then(neutral::media::decode);
    let at = |content: &'a Value, at: usize| content.as_array()?.get(at);
    let (mime, bytes, view_part) = match (harness, location) {
        (crate::opencode2::HARNESS, Location::Media(index)) => {
            let (at, file) = opencode_file(row, index)?;
            (
                file["mime"].as_str()?,
                data(file, "data"),
                format!("file:{at}"),
            )
        }
        (crate::opencode2::HARNESS, Location::Call(call, index)) => {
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
        (crate::pi_head::HARNESS, location) => {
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
                Location::Call(call, index) => {
                    native_calls(harness, row).find(|id| *id == call)?;
                    (at(&tool_result(call)?["content"], index)?, call.to_owned())
                }
            };
            if block["type"] != "image" {
                return None;
            }
            (block["mimeType"].as_str()?, data(block, "data"), view_part)
        }
        (crate::claude_code::HARNESS, location) => {
            let (block, view_part) = match location {
                Location::Media(index) => {
                    let (at, block) =
                        neutral::media::anthropic_media_blocks(&row["message"]).nth(index)?;
                    (block, at.to_string())
                }
                Location::Call(call, index) => {
                    native_calls(harness, row).find(|id| *id == call)?;
                    (at(&tool_result(call)?["content"], index)?, call.to_owned())
                }
            };
            if !neutral::media::anthropic_media_block(block) {
                return None;
            }
            let mime = block["source"]["media_type"]
                .as_str()
                .or_else(|| (block["type"] == "document").then_some("application/pdf"))?;
            (mime, anthropic_bytes(block), view_part)
        }
        _ => return None,
    };
    Some((mime, bytes.as_deref().map(Content::of), view_part))
}

fn native_calls<'a>(harness: &str, row: &'a Value) -> impl Iterator<Item = &'a str> {
    let kind = match harness {
        crate::pi_head::HARNESS => Some("toolCall"),
        crate::claude_code::HARNESS => Some("tool_use"),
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
}

fn is_finished_reply(harness: &str, row: &Value) -> bool {
    if !row["error"].is_null() {
        return false;
    }
    match harness {
        crate::opencode2::HARNESS => {
            row["type"] == "assistant" && row["time"]["completed"].is_u64()
        }
        crate::pi_head::HARNESS => {
            row["message"]["role"] == "assistant"
                && matches!(
                    row["message"]["stopReason"].as_str(),
                    Some("stop" | "length" | "toolUse")
                )
        }
        crate::claude_code::HARNESS => {
            row["role"] == "assistant" && row["message"]["content"].is_array()
        }
        _ => false,
    }
}

impl Runner {
    #[cfg(all(test, feature = "test-support"))]
    pub(crate) fn seed_held_media_run(&self, reference: &str) -> String {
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

    pub(crate) fn refuse_media_step(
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

    pub(crate) fn refuse_media_step_wire(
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
    pub(crate) fn media_request_run_id(&self, reference: &str) -> Option<String> {
        if !ENABLED {
            return self.active_run_id(reference);
        }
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

    async fn indexed_media_history(
        &self,
        reference: &str,
        session: &SessionRecord,
        ask: &Ask,
    ) -> Result<MediaHistory, Refusal> {
        let mids: HashSet<_> = ask.inventory.iter().map(|item| item.mid.as_str()).collect();
        let indexed = self.store.read(reference, |tx| {
            tx.entry_indexes_by_mid(&session.lineage, &mids.into_iter().collect::<Vec<_>>())
        })?;
        let positions: HashMap<_, _> = indexed
            .into_iter()
            .filter(|entry| entry.origin == "host")
            .map(|entry| (entry.mid, entry.ordinal))
            .collect();
        let mids: Vec<_> = positions.keys().cloned().collect();
        let mut rows = self
            .host_messages_if_present(reference, session, &mids)
            .await;

        let mut wants = HashMap::<&str, HashSet<&str>>::new();
        for item in &ask.inventory {
            if let Some(Location::Call(call, _)) = Location::parse(&item.part) {
                wants.entry(&item.mid).or_default().insert(call);
            }
        }
        let following = self.store.read(reference, |tx| {
            let mut following = HashMap::new();
            for (mid, wanted) in wants {
                let Some(row) = rows.get(mid) else {
                    continue;
                };
                let Some(&ordinal) = positions.get(mid) else {
                    continue;
                };
                let calls: Vec<_> = native_calls(&session.harness, row).collect();
                if !calls.iter().any(|id| wanted.contains(id)) {
                    continue;
                }
                let count = if session.harness == crate::pi_head::HARNESS {
                    calls.len()
                } else {
                    1
                };
                following.insert(
                    mid.to_owned(),
                    tx.media_result_mids(&session.lineage, ordinal, count)?,
                );
            }
            Ok(following)
        })?;
        let result_mids: HashSet<_> = following
            .values()
            .flatten()
            .filter(|mid| !rows.contains_key(*mid))
            .cloned()
            .collect();
        rows.extend(
            self.host_messages_if_present(
                reference,
                session,
                &result_mids.into_iter().collect::<Vec<_>>(),
            )
            .await,
        );

        let newest_reply = if ask.media_over.is_empty() || positions.is_empty() {
            None
        } else {
            self.latest_media_reply(reference, session, &rows).await
        };
        Ok(MediaHistory {
            positions,
            rows,
            following,
            newest_reply,
        })
    }

    async fn latest_media_reply(
        &self,
        reference: &str,
        session: &SessionRecord,
        rows: &HashMap<String, Value>,
    ) -> Option<u64> {
        const PAGE: u32 = 32;
        const PAGES: usize = 4;
        let mut before = u64::MAX;
        for _ in 0..PAGES {
            let page = self
                .store
                .read(reference, |tx| {
                    tx.media_reply_page(&session.lineage, before, PAGE)
                })
                .ok()?;
            before = page.last()?.0;
            for (ordinal, mid, assistant) in page {
                if !assistant {
                    continue;
                }
                let finished = if let Some(row) = rows.get(&mid) {
                    is_finished_reply(&session.harness, row)
                } else {
                    self.host_messages(reference, session, std::slice::from_ref(&mid))
                        .await
                        .ok()?
                        .get(&mid)
                        .is_some_and(|row| is_finished_reply(&session.harness, row))
                };
                if finished {
                    return Some(ordinal);
                }
            }
        }
        // No proof that the model answered any candidate: request-wide limits
        // must never remove media on the strength of an incomplete tail read.
        None
    }

    async fn request_media_facts(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<MediaFacts, Refusal> {
        let (model, _) = self.request_model_and_effort(reference, session)?;
        let Some(model) = model else {
            return Ok(MediaFacts::default());
        };
        Ok(self
            .frozen_serving_facts(reference, session, &model.provider, &model.model)
            .await?
            .map(|facts| facts.media)
            .unwrap_or_default())
    }

    /// The serving route's frozen facts, including the limits that only the
    /// hook (not the compaction provider) needs. Unknown fields stay absent.
    pub(crate) async fn request_media_limits(&self, reference: &str) -> Option<Value> {
        if !ENABLED {
            return None;
        }
        let session = self.session(reference).ok().flatten()?;
        let facts = self.request_media_facts(reference, &session).await.ok()?;
        let Value::Object(mut object) = serde_json::to_value(facts).ok()? else {
            return None;
        };
        if let Some(Value::Object(request)) = object.remove("request") {
            object.extend(request);
        }
        (!object.is_empty()).then_some(Value::Object(object))
    }

    pub(crate) async fn answer_media_limits_if_full(&self, reference: &str, answer: &mut Value) {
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
        let facts = self.request_media_facts(reference, &session).await?;
        let history = self
            .indexed_media_history(reference, &session, &ask)
            .await?;
        let answer = replacements(&facts, &ask, history.candidates(&ask, &session.harness));
        if let Answer::Replace { media_replacements } = &answer {
            if !self.record_media_notes(reference, &session, media_replacements)? {
                return Ok(Answer::Refused { refused: TOO_LARGE });
            }
        }
        Ok(answer)
    }

    pub(crate) async fn answer_media_step_wire(&self, reference: &str, value: &Value) -> Value {
        if !ENABLED {
            return json!({"refused": "invalid_request"});
        }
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

#[cfg(all(test, feature = "test-support"))]
pub(crate) mod samples;

#[cfg(test)]
mod tests {
    use super::*;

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
            ..Default::default()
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
                history.candidates(&ask, crate::opencode2::HARNESS)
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
            ..Default::default()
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
                history.candidates(&ask, crate::claude_code::HARNESS)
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
        assert!(!history.candidates(&ask, crate::opencode2::HARNESS)[0].answered);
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
                history.candidates(&ask, crate::opencode2::HARNESS)
            ));
            assert_eq!(result["media_replacements"][0]["reason"], reason);
        }
    }
}
