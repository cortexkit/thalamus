//! Admit immutable ingest, then freeze the model-facing bytes once per lineage.
//!
//! Tag numbers are computed, never stored per part: a counted part's number is the
//! session's checkpoint plus its position among the counted parts of the lineage's
//! admitted sources, which the gateway renders in their stored order. Admission
//! freezes each message's model-facing bytes with the numbers computed then; within a
//! lineage sources only ever append, so a later computation gives the same numbers,
//! and every replay re-renders the record to prove it.

use super::Error;
use crate::cc_step_codec::{self, PathStep};
use cortexkit_role_llm_runner::tags::{self, PartKind, TextWriter};
use serde_json::{value::RawValue, Value};
use thalamus_core::mid::cc_step_state::{
    FrozenAnswer, LineageActor, MessageOutcome, SourceMessage, StepFence, StepRecord,
    SubjectOutcome, ViewGeneration,
};
use thalamus_runner_core::computed::{
    self, AnchorSource, Basis, Content, Counted, Numbering, PartRef,
};
use thalamus_runner_core::{part_digest, TagError, TagStore};

pub fn session_string(session: &str, agent: Option<&str>) -> String {
    agent.map_or_else(|| session.to_string(), |agent| format!("{session}/{agent}"))
}

/// The frozen rules a gateway admission record renders tags under.
pub const RULES: &str = tags::RULES_FEATURE;
/// The rules of the per-part ledger earlier builds froze records under.
const LEGACY_RULES: &str = "runner-tags/v1";

/// Whether the request that produced an admitted message rendered tags, which decides
/// whether the model's text in it is cleaned on every exposure.
///
/// The gateway always declares Magic Context as the conversation's compaction
/// provider and every admission renders tags, so a message admitted under these rules
/// was written under tag rendering. A conversation admitted without tag rendering must
/// record a per-request bit instead of relying on this rule: a message with no record
/// frozen under [`RULES`] is refused here rather than guessed.
pub fn gateway_tag_rendered(record: Option<&StepRecord>) -> Result<TextWriter, Error> {
    match record {
        Some(record) if record.fence.declaration_generation == RULES => {
            Ok(TextWriter::TagRenderingRun)
        }
        _ => Err(Error(
            "producing_request_unknown: no tag-rendering admission record".into(),
        )),
    }
}

/// Source admission commits the message alone: no number is stored for any part.
pub fn admit(
    actor: &LineageActor<'_>,
    source: SourceMessage,
    at_ms: i64,
) -> Result<thalamus_core::mid::cc_step_state::Admission, Error> {
    admit_witnessed(actor, source, at_ms, None)
}

/// The managed conversation an admitted message belongs to: its runner session
/// reference and Claude Code's own session id.
pub struct Conversation<'a> {
    pub reference: &'a str,
    pub session_id: &'a str,
}

/// The digest a fork check matches a message by: SHA-256 over its admitted ingest
/// bytes, which carry no cache markers and no ordinal, so the same message matches
/// wherever another session's request places it.
pub fn witness_digest(ingest: &[u8]) -> String {
    format!("{:x}", <sha2::Sha256 as sha2::Digest>::digest(ingest))
}

/// [`admit`] for a message of a managed conversation. A newly admitted model reply is
/// recorded, in the same transaction, as evidence that the conversation holds it, so
/// a new session that later arrives carrying it is recognised as a copy of this one
/// ([`fork_parent`]).
pub fn admit_witnessed(
    actor: &LineageActor<'_>,
    source: SourceMessage,
    at_ms: i64,
    conversation: Option<&Conversation<'_>>,
) -> Result<thalamus_core::mid::cc_step_state::Admission, Error> {
    let witness = match conversation {
        Some(conversation) if role(&source)? == "assistant" => {
            Some((witness_digest(&source.ingest), conversation))
        }
        _ => None,
    };
    actor
        .admit_atomic(source, at_ms, |conn, source, new| {
            // A descriptors read serves this record and never decodes the message again.
            if new {
                crate::runner_read::media::admit(
                    conn,
                    &actor.lineage_id(),
                    source.ordinal,
                    &source.provenance,
                );
            }
            if let Some((digest, conversation)) = &witness {
                conn.execute(
                    "INSERT OR IGNORE INTO cc_async_compaction_fork_witness VALUES (?1,?2,?3)",
                    rusqlite::params![digest, conversation.reference, conversation.session_id],
                )?;
            }
            Ok(())
        })
        .map_err(|e| Error(e.to_string()))
}

/// The managed conversation a new conversation's first request was copied from, when
/// it carries model replies and another Claude Code session's managed conversation,
/// still bound, admitted every one of them byte for byte. `None` when it carries no model reply
/// (a brand-new session never does) or when no single managed conversation holds
/// them all. The answer's inner `Option` is the parent's session reference, absent
/// when more than one conversation holds them all.
///
/// Matching every reply, not the first user message, keeps two sessions that start
/// with the same prompt apart; replies carry the model's own text, tool call ids and
/// signatures, which another session does not repeat.
pub fn fork_parent(
    store: &cortexkit_store::SqliteStore,
    session_id: &str,
    replies: &[String],
) -> Result<Option<Option<String>>, Error> {
    let mut digests: Vec<&String> = replies.iter().collect();
    digests.sort();
    digests.dedup();
    let Some((first, rest)) = digests.split_first() else {
        return Ok(None);
    };
    let candidates = store
        .with_read(|conn| {
            // A witness counts only while its conversation is still bound, so a
            // conversation that is gone is never anyone's parent.
            let mut query = conn.prepare(
                "SELECT w.session_ref FROM cc_async_compaction_fork_witness w \
                 JOIN cc_async_compaction_binding b ON b.session_ref = w.session_ref \
                 WHERE w.digest=?1 AND w.session_id<>?2",
            )?;
            let mut held = |digest: &str| -> rusqlite::Result<std::collections::BTreeSet<String>> {
                query
                    .query_map(rusqlite::params![digest, session_id], |row| row.get(0))?
                    .collect()
            };
            let mut candidates = held(first)?;
            for digest in rest {
                if candidates.is_empty() {
                    break;
                }
                let next = held(digest)?;
                candidates.retain(|reference| next.contains(reference));
            }
            Ok(candidates)
        })
        .map_err(|e| Error(e.to_string()))?;
    Ok(match candidates.len() {
        0 => None,
        1 => Some(candidates.into_iter().next()),
        _ => Some(None),
    })
}

pub struct NativePart {
    pub index: u32,
    pub bytes: String,
    pub value: Value,
}

pub fn parts(source: &SourceMessage) -> Result<Vec<NativePart>, Error> {
    #[derive(serde::Deserialize)]
    struct Message<'a> {
        #[serde(borrow)]
        content: &'a RawValue,
    }
    let message: Message<'_> =
        serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let raw: Vec<&RawValue> = if message.content.get().starts_with('[') {
        serde_json::from_str(message.content.get()).map_err(|e| Error(e.to_string()))?
    } else {
        vec![message.content]
    };
    raw.into_iter()
        .enumerate()
        .map(|(at, raw)| {
            Ok(NativePart {
                index: u32::try_from(at).map_err(|_| Error("too many message parts".into()))?,
                bytes: raw.get().to_string(),
                value: serde_json::from_str(raw.get()).map_err(|e| Error(e.to_string()))?,
            })
        })
        .collect()
}

/// What one Anthropic content block (or a scalar `content` string) holds in the tag
/// contract's terms, for a message of `role`. Tool-result blocks are classified
/// together by the shared tagger, including empty text and non-image media.
pub fn content(role: &str, block: &Value) -> Content {
    let text = |text: &str| {
        if role == "assistant" {
            Content::AssistantText(text.to_owned())
        } else {
            Content::UserText(text.to_owned())
        }
    };
    if let Some(scalar) = block.as_str() {
        return text(scalar);
    }
    match block["type"].as_str() {
        Some("text") => text(block["text"].as_str().unwrap_or_default()),
        Some("tool_use") => Content::Other(PartKind::ToolCall),
        Some("thinking" | "redacted_thinking") => Content::Other(PartKind::Reasoning),
        Some("image" | "document") => Content::Other(PartKind::UserAttachment),
        Some("tool_result") => computed::tool_result(&tool_result_blocks(&block["content"])),
        _ => Content::Other(PartKind::EmptyText),
    }
}

fn tool_result_blocks(content: &Value) -> Vec<tags::ToolResultBlock<'_>> {
    use tags::ToolResultBlock;
    match content {
        Value::String(text) => vec![ToolResultBlock::Text(text)],
        Value::Array(children) => children
            .iter()
            .map(|child| match child["type"].as_str() {
                Some("text") => ToolResultBlock::Text(child["text"].as_str().unwrap_or_default()),
                Some("image") => ToolResultBlock::Image,
                Some("document") => ToolResultBlock::Media,
                // Preserve native indices without making structured values count.
                _ => ToolResultBlock::Text(""),
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn role(source: &SourceMessage) -> Result<String, Error> {
    #[derive(serde::Deserialize)]
    struct Role {
        role: String,
    }
    let role: Role = serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    Ok(role.role)
}

/// Every part of a lineage's sources as numbering sees them, keyed `(mid, content
/// index)`. The gateway renders sources in their stored order, so the rendering
/// position is the storage position.
pub fn stream(sources: &[SourceMessage]) -> Result<Vec<Counted>, Error> {
    let writer = TextWriter::TagRenderingRun;
    let mut stream = Vec::new();
    for source in sources {
        let role = role(source)?;
        for part in parts(source)? {
            let at = stream.len() as u64;
            stream.push(Counted {
                id: PartRef::new(&source.mid, part.index.to_string()),
                digest: part_digest(&part.bytes),
                kind: computed::classify(content(&role, &part.value), writer).kind,
                rendered_at: at,
            });
        }
    }
    Ok(stream)
}

/// The lineage's numbering over `sources`, every admitted source in ordinal order,
/// from the conversation's stored anchor. Before any number can be exposed, the
/// conversation's exposed bound is raised to cover it.
pub fn numbering(
    tags: &TagStore,
    reference: &str,
    lineage: &str,
    sources: &[SourceMessage],
) -> Result<Numbering, Error> {
    let numbering = compute(tags, reference, lineage, sources)?;
    tags.expose(reference, numbering.highest())
        .map_err(|e| Error(e.to_string()))?;
    Ok(numbering)
}

/// [`numbering`] without raising the exposed bound, for an exposure of numbers the
/// bound already covers.
pub fn compute(
    tags: &TagStore,
    reference: &str,
    lineage: &str,
    sources: &[SourceMessage],
) -> Result<Numbering, Error> {
    let anchor = match tags.anchor(reference) {
        Ok(anchor) => anchor,
        Err(TagError::LegacyTagRows { .. }) => {
            return Err(Error(
                "legacy_tag_rows: this conversation holds per-part tags from an earlier build"
                    .into(),
            ))
        }
        Err(error) => return Err(Error(error.to_string())),
    };
    // A Setup checkpoint's cut message may be absent from this lineage (a rewind went
    // past it): the lineage is then numbered from its first message with the same
    // checkpoint. Only a Setup checkpoint stores a cut, and it is resolved against the
    // lineage it arrived on, so a cut never appears later inside one lineage.
    let anchor = match anchor {
        AnchorSource::Stored {
            checkpoint,
            cut: Some(cut),
        } if !sources.iter().any(|source| source.mid == cut) => AnchorSource::Stored {
            checkpoint,
            cut: None,
        },
        anchor => anchor,
    };
    Numbering::compute(Basis::new(reference, lineage, anchor), &stream(sources)?)
        .map_err(|e| Error(e.to_string()))
}

/// The cut of the conversation's stored anchor, which only a Setup checkpoint sets.
pub fn setup_cut(tags: &TagStore, reference: &str) -> Result<Option<String>, Error> {
    match tags.anchor(reference) {
        Ok(AnchorSource::Stored { cut, .. }) => Ok(cut),
        // A conversation with per-part rows from an earlier build is refused by name
        // before anything is numbered; it has no cut to keep.
        Err(TagError::LegacyTagRows { .. }) => Ok(None),
        Err(error) => Err(Error(error.to_string())),
    }
}

/// The ordinal of the numbering's cut message among `sources`, or 0 when it numbers
/// from the first message. Messages before it are summarized history the checkpoint
/// already counts, so they render without a number.
fn cut_ordinal(numbering: &Numbering, sources: &[SourceMessage]) -> Result<u64, Error> {
    match numbering.basis().cut() {
        None => Ok(0),
        Some(cut) => sources
            .iter()
            .find(|source| source.mid == cut)
            .map(|source| source.ordinal)
            .ok_or_else(|| Error("tag cut is not in the lineage".into())),
    }
}

/// Anchor the conversation at the Setup answer's checkpoint, if it carries one and
/// the conversation has no anchor yet. The cut is kept only when it names a message
/// of this lineage; otherwise numbering starts at the lineage's first message with
/// that checkpoint. Called with every Setup answer before any number is frozen.
pub fn honour_setup_checkpoint(
    tags: &TagStore,
    reference: &str,
    checkpoint: Option<&tags::SetupCheckpoint>,
    sources: &[SourceMessage],
) -> Result<(), Error> {
    let Some(checkpoint) = checkpoint else {
        return Ok(());
    };
    let cut = sources
        .iter()
        .any(|source| source.mid == checkpoint.cut)
        .then_some(checkpoint.cut.as_str());
    tags.setup_checkpoint(reference, checkpoint.tag_checkpoint, cut)
        .map(|_| ())
        .map_err(|e| Error(format!("tag_checkpoint: {e}")))
}

pub fn freeze(
    actor: &LineageActor<'_>,
    tags: &TagStore,
    reference: &str,
    source: &SourceMessage,
) -> Result<(), Error> {
    let sources = actor.sources().map_err(|e| Error(e.to_string()))?;
    let numbering = numbering(tags, reference, &actor.lineage_id(), &sources)?;
    let cut = cut_ordinal(&numbering, &sources)?;
    let existing = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .find(|r| r.fence.source_mid == source.mid);
    freeze_record(actor, &numbering, cut, source, existing)
}

/// Freeze every source of the lineage not yet frozen, and prove every frozen one still
/// renders the numbers computed now. `sources` is the lineage's whole admitted history
/// in ordinal order.
pub fn freeze_all(
    actor: &LineageActor<'_>,
    tags: &TagStore,
    reference: &str,
    sources: &[SourceMessage],
) -> Result<(), Error> {
    let numbering = numbering(tags, reference, &actor.lineage_id(), sources)?;
    let cut = cut_ordinal(&numbering, sources)?;
    let mut records: std::collections::HashMap<_, _> = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .map(|r| (r.fence.source_mid.clone(), r))
        .collect();
    for source in sources {
        freeze_record(actor, &numbering, cut, source, records.remove(&source.mid))?;
    }
    Ok(())
}

/// Whether a step record already carries tag numbers but was not frozen by either
/// admission rule set (the earlier synchronous step lane wrote such records). Such a
/// store is refused: admission could otherwise give those parts a second, different
/// set of numbers.
pub fn legacy_sync_tags(actor: &LineageActor<'_>) -> Result<bool, Error> {
    for record in actor.steps().map_err(|e| Error(e.to_string()))? {
        let tagged = record.answer.as_ref().is_some_and(|answer| {
            matches!(&answer.outcome, MessageOutcome::Applied(subjects) if subjects.iter().any(|subject| !subject.tags.is_empty()))
        });
        let admission =
            [RULES, LEGACY_RULES].contains(&record.fence.declaration_generation.as_str());
        if tagged && !admission {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The gateway has never served a production conversation with its earlier per-part
/// tag ledger, so a store that still holds one (per-part tag rows, or records frozen
/// under those rules) is a development store. Such a conversation is refused by name
/// rather than risk changing a number the model saw on the same lineage.
pub fn legacy_tag_rows(
    actor: &LineageActor<'_>,
    tags: &TagStore,
    reference: &str,
) -> Result<bool, Error> {
    if matches!(tags.anchor(reference), Err(TagError::LegacyTagRows { .. })) {
        return Ok(true);
    }
    Ok(actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .iter()
        .any(|record| record.fence.declaration_generation == LEGACY_RULES))
}

fn freeze_record(
    actor: &LineageActor<'_>,
    numbering: &Numbering,
    cut: u64,
    source: &SourceMessage,
    existing: Option<StepRecord>,
) -> Result<(), Error> {
    let in_tail = source.ordinal >= cut;
    if let Some(record) = existing.as_ref().filter(|r| r.answer.is_some()) {
        match record.fence.declaration_generation.as_str() {
            RULES => {
                let expected = render(source, numbering, in_tail)?;
                if record
                    .served
                    .as_ref()
                    .is_none_or(|served| served.bytes.as_bytes() != expected.0.get().as_bytes())
                {
                    return Err(Error("stored admission tag bytes changed".into()));
                }
            }
            LEGACY_RULES => {
                return Err(Error(
                    "legacy_tag_rows: an admission record was frozen under the per-part ledger"
                        .into(),
                ))
            }
            _ => {}
        }
        return Ok(());
    }
    let count = parts(source)?.len();
    if count == 0 {
        return Ok(());
    }
    let (rendered, numbered) = render(source, numbering, in_tail)?;
    let number_of = |index: usize| {
        numbered
            .iter()
            .find(|(part, _)| *part == index)
            .map(|(_, number)| *number)
    };
    let fence = existing.map(|r| r.fence).unwrap_or_else(|| StepFence {
        request_id: format!("{}-tags-{}", actor.lineage_id(), source.ordinal),
        source_mid: source.mid.clone(),
        input_digest: part_digest(std::str::from_utf8(&source.ingest).unwrap_or_default()),
        declaration_generation: RULES.into(),
        view: ViewGeneration {
            compaction_id: "initial".into(),
            version: 0,
        },
        // Every part has a subject; only a counted part's carries its number.
        parts: (0..count).map(|part| part.to_string()).collect(),
    });
    actor
        .begin_step(fence.clone())
        .map_err(|e| Error(e.to_string()))?;
    actor
        .freeze_step_with_served(
            &fence,
            FrozenAnswer {
                wire: Vec::new(),
                outcome: MessageOutcome::Applied(
                    (0..count)
                        .map(|part| SubjectOutcome {
                            part: part.to_string(),
                            operations: b"[]".to_vec(),
                            tags: number_of(part)
                                .and_then(tags::format_tag)
                                .into_iter()
                                .collect(),
                        })
                        .collect(),
                ),
            },
            Some(rendered.get().as_bytes().to_vec()),
        )
        .map_err(|e| Error(e.to_string()))?;
    Ok(())
}

/// A message's model-facing bytes, and each counted part's content index and number.
type Rendered = (Box<RawValue>, Vec<(usize, u64)>);

/// The path to the text a part's number goes in front of: the scalar content, a text
/// block's `text`, or a tool result's scalar content or first non-empty text child.
fn text_path(value: &Value, index: usize) -> Option<Vec<PathStep<'static>>> {
    if value["content"].is_string() {
        return Some(vec![PathStep::Member("content")]);
    }
    let block = &value["content"][index];
    match block["type"].as_str()? {
        "text" => Some(vec![
            PathStep::Member("content"),
            PathStep::Index(index),
            PathStep::Member("text"),
        ]),
        "tool_result" if block["content"].is_string() => Some(vec![
            PathStep::Member("content"),
            PathStep::Index(index),
            PathStep::Member("content"),
        ]),
        "tool_result" => {
            let child = tags::numbered_block_index(&tool_result_blocks(&block["content"]))?;
            Some(vec![
                PathStep::Member("content"),
                PathStep::Index(index),
                PathStep::Member("content"),
                PathStep::Index(child),
                PathStep::Member("text"),
            ])
        }
        _ => None,
    }
}

/// The message's model-facing bytes under `numbering`, and the number of each counted
/// part. The model's text is cleaned of the tag notation it wrote, and every counted
/// text shows `§N§ ` before its text with any leading tag notation stripped
/// (`render_counted_text`). Where that changes nothing but the prefix, the prefix is
/// spliced into the original bytes, keeping their exact JSON spelling; any other
/// change rewrites only that one string. Thinking, signatures and tool-call arguments
/// are never touched. A counted tool result without non-empty text shows the contract's
/// image label when all media are images, or its media label otherwise. The label
/// precedes the existing blocks inside the `tool_result`.
/// A message before the numbering's cut (`in_tail` false) is history the checkpoint
/// already counts: its text is cleaned but shows no number.
fn render(source: &SourceMessage, numbering: &Numbering, in_tail: bool) -> Result<Rendered, Error> {
    let raw: &RawValue =
        serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let value: Value = serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))?;
    let role = value["role"].as_str().unwrap_or_default().to_owned();
    let writer = TextWriter::TagRenderingRun;
    let mut rendered = raw.to_owned();
    let mut splices = Vec::new();
    let mut numbered = Vec::new();
    let mut labels = Vec::new();
    for part in parts(source)? {
        let index = part.index as usize;
        let content = content(&role, &part.value);
        let stored = match &content {
            Content::UserText(text)
            | Content::AssistantText(text)
            | Content::ToolResultText(text) => Some(text.clone()),
            _ => None,
        };
        let classified = computed::classify(content, writer);
        let counted = in_tail && tags::counts(classified.kind);
        let number = counted
            .then(|| numbering.number_of(&source.mid, &index.to_string()))
            .flatten();
        if counted && number.is_none() {
            return Err(Error("tag_numbering_not_ready".into()));
        }
        if let Some(number) = number {
            numbered.push((index, number));
            if classified.kind == PartKind::ToolResultImageOnly {
                labels.push((index, tags::image_label(number)));
            } else if classified.kind == PartKind::ToolResultMediaOnly {
                labels.push((index, tags::media_label(number)));
            }
        }
        let (Some(stored), Some(exposed)) = (stored, classified.exposed) else {
            continue;
        };
        let target = match number {
            Some(number) => tags::render_counted_text(number, &exposed),
            None => exposed.clone(),
        };
        match number {
            Some(number)
                if exposed == stored && tags::strip_leading_tag_notation(&stored) == stored =>
            {
                splices.push((index, number));
            }
            _ if target != stored => {
                let path = text_path(&value, index)
                    .ok_or_else(|| Error("counted part has no text carrier".into()))?;
                rendered = cc_step_codec::edit_text(&rendered, &path, &target)
                    .map_err(|e| Error(e.to_string()))?;
            }
            _ => {}
        }
    }
    rendered = cc_step_codec::splice_admission_tags(&rendered, &splices)
        .map_err(|e| Error(e.to_string()))?;
    for (index, label) in labels {
        rendered = cc_step_codec::splice_image_label(&rendered, index, &label)
            .map_err(|e| Error(e.to_string()))?;
    }
    Ok((rendered, numbered))
}

/// A digest alone is mutable store data, not evidence that a cached payload is
/// unchanged. Replay checks the exact stored bytes and binds them to their MID.
pub fn served(actor: &LineageActor<'_>, source: &SourceMessage) -> Result<Box<RawValue>, Error> {
    let record = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .find(|r| r.fence.source_mid == source.mid);
    served_record(source, record)
}

pub fn served_all(
    actor: &LineageActor<'_>,
    sources: &[SourceMessage],
) -> Result<Vec<Box<RawValue>>, Error> {
    let mut records: std::collections::HashMap<_, _> = actor
        .steps()
        .map_err(|e| Error(e.to_string()))?
        .into_iter()
        .map(|r| (r.fence.source_mid.clone(), r))
        .collect();
    sources
        .iter()
        .map(|source| served_record(source, records.remove(&source.mid)))
        .collect()
}

fn served_record(
    source: &SourceMessage,
    record: Option<thalamus_core::mid::cc_step_state::StepRecord>,
) -> Result<Box<RawValue>, Error> {
    match record.and_then(|r| r.served) {
        Some(served) => {
            if served.digest
                != thalamus_core::mid::cc_step_state::ServedMessage::digest_for(
                    &source.mid,
                    served.bytes.as_bytes(),
                )
            {
                return Err(Error("served message digest mismatch".into()));
            }
            RawValue::from_string(served.bytes).map_err(|e| Error(e.to_string()))
        }
        None if parts(source)?.is_empty() => {
            serde_json::from_slice(&source.ingest).map_err(|e| Error(e.to_string()))
        }
        None => Err(Error("served message missing".into())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};
    use std::sync::Arc;
    use thalamus_core::mid::cc_step_state::{Scope, StepLedger};
    fn store(dir: &std::path::Path) -> Arc<SqliteStore> {
        Arc::new(
            cortexkit_store::open_sqlite(&StorageDescriptor {
                module_id: "tag-freeze-tests".into(),
                storage_namespace: "tag-freeze-tests".into(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.join("store.db").to_string_lossy().into_owned(),
                },
            })
            .unwrap(),
        )
    }
    fn tag_store(db: &Arc<SqliteStore>) -> TagStore {
        TagStore::from_shared(db.clone(), crate::high_water::test_handle(&db.clone())).unwrap()
    }
    fn scope() -> Scope {
        Scope {
            project: "/project".into(),
            conversation_key: "session".into(),
            epoch: 0,
        }
    }
    fn source(n: u64, bytes: &str) -> SourceMessage {
        SourceMessage::native(n, bytes.as_bytes().to_vec(), bytes.as_bytes().to_vec())
    }

    #[test]
    fn admission_tags_preserve_native_bytes_and_replay_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let original = r#"{ "role":"user", "content": [{"type":"text","text":"a\u0020b"},{"type":"text", "text":"second"}] }"#;
        let expected = r#"{ "role":"user", "content": [{"type":"text","text":"§1§ a\u0020b"},{"type":"text", "text":"§2§ second"}] }"#;
        let source = source(0, original);
        {
            let db = store(dir.path());
            let tags = tag_store(&db);
            let ledger = StepLedger::from_shared(db).unwrap();
            ledger
                .with_actor(&scope(), |actor| {
                    actor.admit(source.clone())?;
                    freeze(actor, &tags, "reference", &source).unwrap();
                    assert_eq!(served(actor, &source).unwrap().get(), expected);
                    Ok(())
                })
                .unwrap();
        }
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        ledger
            .with_actor(&scope(), |actor| {
                freeze(actor, &tags, "reference", &source).unwrap();
                assert_eq!(served(actor, &source).unwrap().get(), expected);
                assert_eq!(tags.exposed("reference").unwrap(), 2);
                Ok(())
            })
            .unwrap();
    }

    /// The model's own tag notation is cleaned and its text numbered; thinking and a
    /// tool call's arguments stay byte for byte and carry no number.
    #[test]
    fn reply_tags_are_frozen_and_signed_parts_stay_exact() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(
            0,
            r#"{"role":"assistant","content":[{ "type":"thinking", "thinking":"verbatim §3§", "signature":"sig" },{"type":"text","text":"§999§ reply"},{"type":"tool_use","id":"id","name":"tool","input":{"x":"§9§"}}]}"#,
        );
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let out = served(actor, &source).unwrap();
                assert!(out.get().contains(
                    r#"{ "type":"thinking", "thinking":"verbatim §3§", "signature":"sig" }"#
                ));
                let value: Value = serde_json::from_str(out.get()).unwrap();
                assert_eq!(value["content"][1]["text"], "§1§ reply");
                assert_eq!(value["content"][2]["input"]["x"], "§9§");
                let numbering = compute(
                    &tags,
                    "reference",
                    &actor.lineage_id(),
                    std::slice::from_ref(&source),
                )
                .unwrap();
                assert_eq!(numbering.part_of(1), Some(&PartRef::new(&source.mid, "1")));
                assert!(
                    numbering.part_of(2).is_none(),
                    "thinking and the call count nowhere"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn tool_result_uses_first_text_carrier_and_counts_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(
            0,
            r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"id","content":[{"type":"image","source":{}},{"type":"text","text":"result"},{"type":"text","text":"later"}]}]}"#,
        );
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let value: Value =
                    serde_json::from_str(served(actor, &source).unwrap().get()).unwrap();
                assert_eq!(value["content"][0]["content"][1]["text"], "§1§ result");
                assert_eq!(value["content"][0]["content"][2]["text"], "later");
                assert_eq!(value["content"][0]["tool_use_id"], "id");
                Ok(())
            })
            .unwrap();
        // An image-only result counts once, a result holding no text and no media
        // shows no number.
        assert_eq!(
            content(
                "user",
                &serde_json::json!({"type":"tool_result","tool_use_id":"i","content":[{"type":"image","source":{}}]})
            ),
            Content::ToolResultImageOnly
        );
        assert_eq!(
            computed::classify(
                content(
                    "user",
                    &serde_json::json!({"type":"tool_result","tool_use_id":"i","content":[]})
                ),
                TextWriter::TagRenderingRun
            )
            .kind,
            PartKind::EmptyText
        );
    }

    fn assert_tool_result_blocks(original: Value, expected: Value, counted: bool) {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        let raw = serde_json::json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"call","content":original},
            {"type":"text","text":"after"}
        ]})
        .to_string();
        let source = source(0, &raw);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let rendered: Value =
                    serde_json::from_str(served(actor, &source).unwrap().get()).unwrap();
                assert_eq!(rendered["content"][0]["content"], expected);
                assert_eq!(rendered["content"][0]["tool_use_id"], "call");
                assert_eq!(
                    rendered["content"][1]["text"],
                    if counted {
                        "§2§ after"
                    } else {
                        "§1§ after"
                    }
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn gateway_tool_result_numbers_first_non_empty_text() {
        use serde_json::json;
        assert_tool_result_blocks(
            json!([{"type":"image"},{"type":"text","text":"first"},{"type":"text","text":"later"}]),
            json!([{"type":"image"},{"type":"text","text":"§1§ first"},{"type":"text","text":"later"}]),
            true,
        );
    }

    #[test]
    fn gateway_tool_result_ignores_empty_text_blocks() {
        use serde_json::json;
        for text in ["first", "§99§ first"] {
            assert_tool_result_blocks(
                json!([{"type":"text","text":""},{"type":"text","text":text}]),
                json!([{"type":"text","text":""},{"type":"text","text":"§1§ first"}]),
                true,
            );
            assert_tool_result_blocks(
                json!([{"type":"text","text":""},{"type":"image"},{"type":"text","text":text},{"type":"text","text":""}]),
                json!([{"type":"text","text":""},{"type":"image"},{"type":"text","text":"§1§ first"},{"type":"text","text":""}]),
                true,
            );
        }
    }

    #[test]
    fn gateway_tool_result_images_only_label() {
        use serde_json::json;
        assert_tool_result_blocks(
            json!([{"type":"text","text":""},{"type":"image"}]),
            json!([{"type":"text","text":"§1§ [image]"},{"type":"text","text":""},{"type":"image"}]),
            true,
        );
    }

    #[test]
    fn gateway_tool_result_other_media_label() {
        use serde_json::json;
        for blocks in [
            json!([{"type":"document"}]),
            json!([{"type":"text","text":""},{"type":"image"},{"type":"document"}]),
        ] {
            let mut expected = blocks.as_array().unwrap().clone();
            expected.insert(0, json!({"type":"text","text":"§1§ [media]"}));
            assert_tool_result_blocks(blocks, Value::Array(expected), true);
        }
    }

    #[test]
    fn gateway_tool_result_without_text_or_media_is_uncounted() {
        use serde_json::json;
        for content in [
            json!(""),
            json!([]),
            json!([{"type":"text","text":""}]),
            json!({"structured":42}),
        ] {
            assert_tool_result_blocks(content.clone(), content, false);
        }
    }

    #[test]
    fn gateway_runs_every_published_tool_result_vector() {
        let bytes = cortexkit_role_llm_runner::vectors::FILES
            .iter()
            .find(|(name, _)| *name == "tags.json")
            .unwrap()
            .1;
        let file: Value = serde_json::from_str(bytes).unwrap();
        let cases = file["tool_results"].as_array().unwrap();
        assert!(cases.len() >= 9);
        for case in cases {
            let mut original = case["result"]
                .get("content")
                .cloned()
                .unwrap_or_else(|| case["result"].clone());
            let mut expected = case["rendered_blocks"].clone();
            // The contract's PDF file blocks use Claude Code's document shape.
            for content in [&mut original, &mut expected] {
                if let Some(blocks) = content.as_array_mut() {
                    for block in blocks {
                        if block["type"] == "file" {
                            assert_eq!(block["mime_type"], "application/pdf");
                            block["type"] = Value::String("document".into());
                        }
                    }
                }
            }
            if !original.is_array() {
                expected = original.clone();
            }
            // The published vectors start at checkpoint 40; this fresh store starts at 0.
            if let Some(blocks) = expected.as_array_mut() {
                for block in blocks {
                    if let Some(text) = block["text"]
                        .as_str()
                        .and_then(|text| text.strip_prefix("§41§ "))
                    {
                        block["text"] = Value::String(format!("§1§ {text}"));
                    }
                }
            }
            let numbers = case["numbers"].as_array().unwrap();
            assert_tool_result_blocks(original, expected, numbers[0].is_number());
        }
    }

    /// An image-only tool result renders its number as a text block placed first
    /// inside the `tool_result`, before the image; every byte the message held keeps
    /// its spelling, and the record replays the same bytes after a restart.
    #[test]
    fn gateway_image_label_precedes_image_in_tool_result() {
        let dir = tempfile::tempdir().unwrap();
        let original = r#"{"role":"user","content":[{ "type":"tool_result", "tool_use_id":"t\u0031", "content": [ {"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}} ] },{"type":"text","text":"after"}]}"#;
        let expected = original.replacen(
            "\"content\": [ ",
            "\"content\": [{\"type\":\"text\",\"text\":\"§1§ [image]\"}, ",
            1,
        );
        let expected = expected.replacen("\"text\":\"after\"", "\"text\":\"§2§ after\"", 1);
        let source = source(0, original);
        for _ in 0..2 {
            let db = store(dir.path());
            let tags = tag_store(&db);
            let ledger = StepLedger::from_shared(db).unwrap();
            ledger
                .with_actor(&scope(), |actor| {
                    actor.admit(source.clone())?;
                    freeze(actor, &tags, "reference", &source).unwrap();
                    assert_eq!(served(actor, &source).unwrap().get(), expected);
                    let record = actor.step_record(&source.mid)?.unwrap();
                    let MessageOutcome::Applied(subjects) = record.answer.unwrap().outcome else {
                        panic!("no applied outcome")
                    };
                    assert_eq!(subjects[0].tags, ["§1§"]);
                    Ok(())
                })
                .unwrap();
        }
    }

    #[test]
    fn changed_stored_tag_bytes_are_refused_before_replay() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db.clone()).unwrap();
        let source = source(0, r#"{"role":"user","content":"hello"}"#);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                db.with_conn_fenced(|conn| {
                    conn.execute(
                        "UPDATE cc_step_record SET record_json=replace(record_json,'§1§','§9§')",
                        [],
                    )?;
                    Ok(())
                })
                .unwrap();
                assert!(served(actor, &source).is_err());
                Ok(())
            })
            .unwrap();
    }

    /// Text carrying provider state (citations, here) is the model's text like any
    /// other: it counts, so it shows its number on every provider.
    #[test]
    fn cited_assistant_text_is_numbered_like_plain_text() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        let original = r#"{"role":"assistant","content":[{"type":"text","text":"cited \u0078","citations":[{"type":"char_location","start_char_index":0,"end_char_index":5}]},{"type":"text","text":"plain"}]}"#;
        let source = source(0, original);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let bytes = served(actor, &source).unwrap();
                assert_eq!(
                    bytes.get(),
                    original
                        .replace("\"text\":\"cited", "\"text\":\"§1§ cited")
                        .replace("\"text\":\"plain\"", "\"text\":\"§2§ plain\"")
                );
                Ok(())
            })
            .unwrap();
    }

    /// A conversation is only known to have rendered tags through its admission
    /// record. One admitted without such a record has no producing-request bit, so
    /// cleaning refuses rather than assuming either way.
    #[test]
    fn a_message_without_a_tag_rendering_record_has_no_assumed_writer() {
        assert!(gateway_tag_rendered(None).is_err());
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(0, r#"{"role":"assistant","content":"hi"}"#);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                freeze(actor, &tags, "reference", &source).unwrap();
                let record = actor.step_record(&source.mid)?.unwrap();
                assert_eq!(
                    gateway_tag_rendered(Some(&record)).unwrap(),
                    TextWriter::TagRenderingRun
                );
                let mut other = record.clone();
                other.fence.declaration_generation = "untagged".into();
                assert!(gateway_tag_rendered(Some(&other)).is_err());
                Ok(())
            })
            .unwrap();
    }

    /// A development store holding per-part tag rows from an earlier build is
    /// refused by name, never numbered again.
    #[test]
    fn per_part_tag_rows_from_an_earlier_build_are_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let db = store(dir.path());
        let tags = tag_store(&db);
        db.with_conn_fenced(|tx| {
            tx.execute_batch(
                "INSERT INTO runner_tag_session VALUES ('reference', 1, 2, NULL, NULL);
                 INSERT INTO runner_tag_message VALUES ('reference', 'm0', 1, 'lineage');
                 INSERT INTO runner_tag_part VALUES ('reference', 'm0', 0, 1, 'text', 'd', 'hello');",
            )
        })
        .unwrap();
        let ledger = StepLedger::from_shared(db).unwrap();
        let source = source(0, r#"{"role":"user","content":"hello"}"#);
        ledger
            .with_actor(&scope(), |actor| {
                actor.admit(source.clone())?;
                assert!(legacy_tag_rows(actor, &tags, "reference").unwrap());
                let error = freeze(actor, &tags, "reference", &source).unwrap_err();
                assert!(error.to_string().contains("legacy_tag_rows"), "{error}");
                Ok(())
            })
            .unwrap();
    }
}

#[cfg(test)]
mod replay_integrity_tests {
    use super::*;
    use std::sync::Arc;
    #[tokio::test]
    async fn rehashed_tag_bytes_cannot_replace_a_frozen_admission() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            cortexkit_store::open_sqlite(&cortexkit_store::StorageDescriptor {
                module_id: "tag-integrity".into(),
                storage_namespace: "tag-integrity".into(),
                isolation: cortexkit_store::Isolation::Module,
                backend: cortexkit_store::StorageBackend::Sqlite {
                    path: dir.path().join("store.db").display().to_string(),
                },
            })
            .unwrap(),
        );
        let ledger = Arc::new(
            thalamus_core::mid::cc_step_state::StepLedger::from_shared(db.clone()).unwrap(),
        );
        let tags =
            TagStore::from_shared(db.clone(), crate::high_water::test_handle(&db.clone())).unwrap();
        let scope = thalamus_core::mid::cc_step_state::Scope {
            project: "/tmp".into(),
            conversation_key: "s".into(),
            epoch: 0,
        };
        let held = ledger.hold(scope).await.unwrap();
        let actor = held.actor();
        let source =
            SourceMessage::native(0, br#"{"role":"user","content":"hello"}"#.to_vec(), vec![]);
        actor.admit(source.clone()).unwrap();
        freeze(&actor, &tags, "reference", &source).unwrap();
        let mut record = actor.steps().unwrap().remove(0);
        let served = record.served.as_mut().unwrap();
        served.bytes = served.bytes.replace("§1§", "§9§");
        served.digest = thalamus_core::mid::cc_step_state::ServedMessage::digest_for(
            &source.mid,
            served.bytes.as_bytes(),
        );
        db.with_conn_fenced(|conn| {
            conn.execute(
                "UPDATE cc_step_record SET record_json=?1",
                [serde_json::to_string(&record).unwrap()],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(freeze(&actor, &tags, "reference", &source)
            .unwrap_err()
            .to_string()
            .contains("stored admission tag bytes changed"));
    }
}
