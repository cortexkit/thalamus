//! A held host request asks for a view once, then falls back against the request
//! the host actually rebuilt. Nothing about the replacements is persisted.

use std::collections::{HashMap, HashSet};

use cortexkit_role_compaction::media::{
    render_media_note, MediaKind, MediaLimit, MediaNoteReason, MediaOver,
};
use cortexkit_role_compaction::part::{AttachmentItem, PartBody};
use cortexkit_role_compaction::read::{Entry, Role};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{effort_catalog::MediaFacts, Refusal, Runner, SessionRecord};
use crate::neutral::{self, plan::HostPlan};

pub(crate) const REASON: &str = "media_over_limit";
pub(crate) const TOO_LARGE: &str = cortexkit_role_llm_runner::errors::MEDIA_TOO_LARGE;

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
}

#[derive(Debug, Serialize)]
#[serde(tag = "media_outcome", rename_all = "snake_case")]
pub(crate) enum Answer {
    View {
        plan: HostPlan,
        render_epoch: u32,
        view_version: u64,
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
            || item.wire_bytes > ask.request_bytes || !keys.insert((&item.mid, &item.part)))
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
    protected: bool,
    mime: &'a str,
    content: Option<Content>,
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
        Some(Replacement {
            mid: self.item.mid.clone(),
            part: self.item.part.clone(),
            reason,
            note: render_media_note(self.mime, content.size, &content.sha, reason),
        })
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
            if candidate.protected {
                return refusal();
            }
            let Some(row) = candidate.replacement(reason) else {
                return refusal();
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

fn candidates<'a>(
    ask: &'a Ask,
    harness: &str,
    entries: &'a [Entry],
    rows: &[impl std::borrow::Borrow<Value>],
) -> Vec<Candidate<'a>> {
    let by_mid: HashMap<_, _> = entries
        .iter()
        .map(|entry| (entry.mid.as_str(), entry))
        .collect();
    let raw: HashMap<_, _> = rows
        .iter()
        .filter_map(|row| {
            let row: &Value = row.borrow();
            Some((row["id"].as_str()?, row))
        })
        .collect();
    let latest_reply = entries
        .iter()
        .rev()
        .find(|entry| {
            entry.role == Role::Assistant
                && !entry.parts.is_empty()
                && raw.get(entry.mid.as_str()).is_some_and(|row| {
                    row["error"].is_null()
                        && !matches!(
                            row["message"]["stopReason"].as_str(),
                            Some("aborted" | "error")
                        )
                })
        })
        .map_or(0, |entry| entry.ordinal);
    let pi = (harness == crate::pi_head::HARNESS).then(|| neutral::pi::results(rows));
    let claude =
        (harness == crate::claude_code::HARNESS).then(|| neutral::claude_code::results(rows));
    ask.inventory
        .iter()
        .filter_map(|item| {
            let entry = *by_mid.get(item.mid.as_str())?;
            let row = *raw.get(item.mid.as_str())?;
            // Tool attachments use `<tool part id>/<attachment id>`; the trailing
            // component is the zero-based content block position on every host.
            let (part_id, attachment) = item
                .part
                .rsplit_once('/')
                .map_or((item.part.as_str(), None), |(part, attachment)| {
                    (part, Some(attachment))
                });
            let part = entry.parts.iter().find(|p| p.id == part_id && !p.omitted)?;
            let (media, tool) = match (&part.body, attachment) {
                (PartBody::File(file), None) => (file, None),
                (PartBody::Tool(tool), Some(id)) => {
                    let attachment = tool
                        .attachments()
                        .iter()
                        .find(|attachment| attachment.id == id)?;
                    let AttachmentItem::File(file) = &attachment.item else {
                        return None;
                    };
                    (
                        file,
                        Some((tool.call_id.as_str(), id.parse::<usize>().ok()?)),
                    )
                }
                _ => return None,
            };
            let content = match (harness, tool) {
                (crate::opencode2::HARNESS, None) => {
                    let at = part_id.strip_prefix("file:")?.parse::<usize>().ok()?;
                    row["files"][at]["data"]
                        .as_str()
                        .and_then(neutral::media::decode)
                }
                (crate::opencode2::HARNESS, Some((_, at))) => {
                    let tool = part_id.parse::<usize>().ok()?;
                    let block = &row["content"][tool]["state"]["content"][at];
                    block["uri"]
                        .as_str()
                        .filter(|uri| uri.starts_with("data:"))
                        .or_else(|| block["data"].as_str())
                        .and_then(neutral::media::decode)
                }
                (crate::pi_head::HARNESS, None) => row["message"]["content"]
                    [part_id.parse::<usize>().ok()?]["data"]
                    .as_str()
                    .and_then(neutral::media::decode),
                (crate::pi_head::HARNESS, Some((call, at))) => {
                    pi.as_ref()?.get(&(item.mid.as_str(), call))?["content"][at]["data"]
                        .as_str()
                        .and_then(neutral::media::decode)
                }
                (crate::claude_code::HARNESS, None) => {
                    anthropic_bytes(&row["message"]["content"][part_id.parse::<usize>().ok()?])
                }
                (crate::claude_code::HARNESS, Some((call, at))) => anthropic_bytes(
                    &claude
                        .as_ref()?
                        .get(&neutral::claude_code::call_key(&item.mid, call))?["content"][at],
                ),
                _ => None,
            }
            .as_deref()
            .map(Content::of);
            let answered = entry.ordinal < latest_reply;
            Some(Candidate {
                item,
                ordinal: entry.ordinal,
                answered,
                mime: &media.mime,
                content,
                protected: !answered && entry.role == Role::User && entry.notice.is_none(),
            })
        })
        .collect()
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

impl Runner {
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
            let reply = self
                .ride_for_media(
                    reference,
                    &session,
                    ask.media_over,
                    Some(at_ms.unwrap_or_else(|| self.now())),
                )
                .await?;
            return Ok(reply.unwrap_or(Answer::Nothing));
        }
        let facts = self.request_media_facts(reference, &session).await?;
        let rows = self
            .host_rows(reference, &session, None)
            .await?
            .unwrap_or_default();
        let entries = self.map_rows(reference, &session, &rows, None).await?;
        Ok(replacements(
            &facts,
            &ask,
            candidates(&ask, &session.harness, &entries, &rows),
        ))
    }

    pub(crate) async fn answer_media_step_wire(&self, reference: &str, value: &Value) -> Value {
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
                tracing::warn!(target: "compaction", session = reference, code = %refusal.code, message = %refusal.message,
                    "held media request could not be answered");
                json!(Answer::Refused {
                    refused: "shim_unavailable"
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

    fn history() -> (Vec<Value>, Vec<Entry>) {
        let file = json!({"mime":"image/png", "data":PNG, "source":{"type":"inline"}});
        let rows = vec![
            json!({"id":"first","type":"user","time":{"created":1},"files":[file, file]}),
            json!({"id":"reply","type":"assistant","time":{"created":2},"content":[{"type":"text","text":"I saw these."}]}),
            json!({"id":"last","type":"user","time":{"created":3},"files":[file]}),
        ];
        let entries = neutral::opencode2::entries(&rows, 1, &Default::default()).unwrap();
        (rows, entries)
    }

    #[test]
    fn media_fallback_is_stable_and_never_replaces_unanswered_person_media() {
        let (rows, entries) = history();
        let build = |value| {
            Ask::parse(
                &json!({"ask":REASON,"phase":"fallback", "request_bytes":400,
                    "media_over":[{"limit":"count","value":value,"actual":3}],
                    "inventory":[{"mid":"last","part":"file:0","wire_bytes":120},
                                 {"mid":"first","part":"file:1","wire_bytes":120},
                                 {"mid":"first","part":"file:0","wire_bytes":120}]
                }),
            )
            .unwrap()
        };
        let run = |ask: Ask| {
            json!(replacements(
                &MediaFacts::default(),
                &ask,
                candidates(&ask, crate::opencode2::HARNESS, &entries, &rows)
            ))
        };
        let first = run(build(1));
        assert_eq!(first, run(build(1)));
        let list = first["media_replacements"].as_array().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0]["mid"], "first");
        assert_eq!(list[0]["part"], "file:1");
        assert_eq!(list[1]["part"], "file:0");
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
    fn media_item_only_ask_checks_format_modality_and_bytes_without_a_ride() {
        let (rows, entries) = history();
        let ask = Ask::parse(&json!({"ask":REASON,"request_bytes":120,"media_over":[],
            "inventory":[{"mid":"first","part":"file:0","wire_bytes":120}]
        }))
        .unwrap();
        assert!(!ask.rides());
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
                candidates(&ask, crate::opencode2::HARNESS, &entries, &rows)
            ));
            assert_eq!(result["media_replacements"][0]["reason"], reason);
        }
    }
}
