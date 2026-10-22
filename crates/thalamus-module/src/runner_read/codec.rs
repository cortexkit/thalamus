//! Serialize immutable native bytes without changing JSON spelling or signatures.

use super::*;
use crate::cc_step_codec::IngestMessage;
use rusqlite::OptionalExtension;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

fn raw_body(provenance: &[u8]) -> Result<Box<RawValue>, Refusal> {
    let raw: &RawValue = serde_json::from_slice(provenance).map_err(Refusal::unavailable)?;
    // The first-admitted native form, not a later render or a hook's result,
    // is the anthropic-messages profile. The existing codec strips only the
    // cache-marker locations the profile permits, preserving all other bytes.
    let ingest = IngestMessage::from_raw(raw).map_err(Refusal::unavailable)?;
    let message =
        RawValue::from_string(ingest.raw().get().to_owned()).map_err(Refusal::unavailable)?;
    Ok(message)
}

/// The message an inline read serves for `provenance`, as a JSON value: what the
/// message's content digest and descriptor record are computed over.
pub(super) fn inline_value(provenance: &[u8]) -> Result<Value, Refusal> {
    serde_json::from_str(raw_body(provenance)?.get()).map_err(Refusal::unavailable)
}

impl RunnerRead {
    /// The first-admitted native bytes of `ordinal`.
    pub(super) fn provenance(&self, lineage: &str, ordinal: u64) -> Result<Vec<u8>, Refusal> {
        if ordinal > i64::MAX as u64 {
            return Err(Refusal::invalid("ordinal"));
        }
        self.store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT provenance FROM cc_step_source WHERE lineage_id=?1 AND ordinal=?2",
                    rusqlite::params![lineage, ordinal],
                    |row| row.get(0),
                )
                .optional()
            })
            .map_err(Refusal::unavailable)?
            .inspect(|_provenance: &Vec<u8>| {
                #[cfg(test)]
                self.provenance_bytes
                    .fetch_add(_provenance.len(), std::sync::atomic::Ordering::Relaxed);
            })
            .ok_or_else(|| Refusal::new(errors::UNKNOWN_MID))
    }
}

impl MessageSource for cortexkit_store::SqliteStore {
    fn message_body(&self, lineage: &str, ordinal: u64) -> Result<Cow<'_, RawValue>, Refusal> {
        if ordinal > i64::MAX as u64 {
            return Err(Refusal::invalid("ordinal"));
        }
        let provenance: Option<Vec<u8>> = self
            .with_read(|conn| {
                conn.query_row(
                    "SELECT provenance FROM cc_step_source WHERE lineage_id=?1 AND ordinal=?2",
                    rusqlite::params![lineage, ordinal],
                    |row| row.get(0),
                )
                .optional()
            })
            .map_err(Refusal::unavailable)?;
        let provenance = provenance.ok_or_else(|| Refusal::new(errors::UNKNOWN_MID))?;
        raw_body(&provenance).map(Cow::Owned)
    }
}

impl MessageSource for thalamus_core::mid::cc_step_state::SourceMessage {
    fn message_body(&self, _: &str, ordinal: u64) -> Result<Cow<'_, RawValue>, Refusal> {
        if ordinal != self.ordinal {
            return Err(Refusal::new(errors::UNKNOWN_MID));
        }
        raw_body(&self.provenance).map(Cow::Owned)
    }
}

struct LoadedMessage<'a> {
    lineage: &'a str,
    ordinal: u64,
    body: &'a RawValue,
}

impl MessageSource for LoadedMessage<'_> {
    fn message_body(&self, lineage: &str, ordinal: u64) -> Result<Cow<'_, RawValue>, Refusal> {
        if lineage != self.lineage {
            return Err(Refusal::new(errors::LINEAGE_CHANGED));
        }
        if ordinal != self.ordinal {
            return Err(Refusal::new(errors::UNKNOWN_MID));
        }
        Ok(Cow::Borrowed(self.body))
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Message {
    pub ordinal: u64,
    pub mid: String,
    pub message: Box<RawValue>,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub written_at: Option<u64>,
    pub tags: Vec<tags::PartTag>,
    pub tool_calls: Vec<read::ToolCallAttribution>,
    /// Content digests of the inline message and its parts: sent on descriptors reads,
    /// absent on inline ones, which therefore stay exactly as before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub part_digests: Option<Vec<read::descriptors::PartDigest>>,
}

/// The numbers an admission record froze for its message, by content index. Only a
/// record frozen under the computed rules carries numbers a read may expose.
pub(super) fn frozen_numbers(
    record: &thalamus_core::mid::cc_step_state::StepRecord,
) -> Result<BTreeMap<usize, u64>, Refusal> {
    use thalamus_core::mid::cc_step_state::MessageOutcome;
    if record.fence.declaration_generation != crate::async_compaction::admission::RULES {
        return Err(Refusal::new(errors::TRANSIENT));
    }
    let Some(MessageOutcome::Applied(subjects)) = record.answer.as_ref().map(|a| &a.outcome) else {
        return Err(Refusal::new(errors::TRANSIENT));
    };
    subjects
        .iter()
        .filter(|subject| !subject.tags.is_empty())
        .map(|subject| {
            let part = subject.part.parse().map_err(Refusal::unavailable)?;
            let number = subject
                .tags
                .first()
                .and_then(|tag| tags::parse_tag(tag))
                .ok_or_else(|| Refusal::new(errors::TRANSIENT))?;
            Ok((part, number))
        })
        .collect()
}

/// [`exposed_body`] over a decoded message: `None` when nothing changes.
pub(super) fn exposed_value(
    value: &Value,
    writer: tags::TextWriter,
) -> Result<Option<Value>, Refusal> {
    let raw = serde_json::value::to_raw_value(value).map_err(Refusal::unavailable)?;
    exposed_body(&raw, value, writer)?
        .map(|raw| serde_json::from_str(raw.get()).map_err(Refusal::unavailable))
        .transpose()
}

/// The message as every read shows it: the model's text cleaned of the tag notation
/// it wrote, each string rewritten in place so every other byte stays as stored.
fn exposed_body(
    message: &RawValue,
    value: &Value,
    writer: tags::TextWriter,
) -> Result<Option<Box<RawValue>>, Refusal> {
    if value["role"] != "assistant" {
        return Ok(None);
    }
    use crate::cc_step_codec::{edit_text, PathStep};
    let mut edits: Vec<(Vec<PathStep<'static>>, String)> = Vec::new();
    match &value["content"] {
        Value::String(text) => {
            let cleaned = tags::exposed_model_text(writer, text);
            if cleaned != *text {
                edits.push((vec![PathStep::Member("content")], cleaned.into_owned()));
            }
        }
        Value::Array(blocks) => {
            for (index, block) in blocks.iter().enumerate() {
                if block["type"] != "text" {
                    continue;
                }
                let Some(text) = block["text"].as_str() else {
                    continue;
                };
                let cleaned = tags::exposed_model_text(writer, text);
                if cleaned != text {
                    edits.push((
                        vec![
                            PathStep::Member("content"),
                            PathStep::Index(index),
                            PathStep::Member("text"),
                        ],
                        cleaned.into_owned(),
                    ));
                }
            }
        }
        _ => {}
    }
    if edits.is_empty() {
        return Ok(None);
    }
    let mut out = message.to_owned();
    for (path, text) in edits {
        out = edit_text(&out, &path, &text).map_err(Refusal::unavailable)?;
    }
    Ok(Some(out))
}

impl RunnerRead {
    pub(super) fn message(
        &self,
        _session: &str,
        lineage: &str,
        source: store::Source,
    ) -> Result<Message, Refusal> {
        let message = raw_body(&source.provenance)?;
        let loaded = LoadedMessage {
            lineage,
            ordinal: source.ordinal,
            body: &message,
        };
        let value = message_value(&loaded, lineage, source.ordinal)?;
        let (numbered, writer) = self.frozen_tags(lineage, &source.mid, &value)?;
        let message = exposed_body(&message, &value, writer)?.unwrap_or(message);
        Ok(envelope(
            source.ordinal,
            source.mid,
            source.admitted_at_ms,
            &value,
            &numbered,
            message,
        ))
    }

    /// The tags the model was shown for one message in this lineage, as its admission
    /// froze them, and the writer its model text is cleaned for. A message with content
    /// but no record is not admitted completely yet: the read is refused as retryable,
    /// never served unnumbered. Both read modes take their tag rows from here.
    fn frozen_tags(
        &self,
        lineage: &str,
        mid: &str,
        value: &Value,
    ) -> Result<(BTreeMap<usize, String>, tags::TextWriter), Refusal> {
        let empty = value["content"].as_array().is_some_and(Vec::is_empty);
        let record = self.admission_record(lineage, mid)?;
        let numbered = match &record {
            Some(record) => frozen_numbers(record)?
                .into_iter()
                .map(|(index, number)| {
                    tags::format_tag(number)
                        .map(|tag| (index, tag))
                        .ok_or_else(|| Refusal::new(errors::TRANSIENT))
                })
                .collect::<Result<_, _>>()?,
            None if empty => BTreeMap::new(),
            None => return Err(Refusal::new(errors::TRANSIENT)),
        };
        let writer = crate::async_compaction::admission::gateway_tag_rendered(record.as_ref())
            .unwrap_or(tags::TextWriter::UntaggedRun);
        Ok((numbered, writer))
    }

    /// A descriptors-mode read entry, from the message's descriptor record (computed from
    /// the message's provenance and stored first, when the message has none): the
    /// described message with the fixed-budget fallback applied, and the stored content
    /// digests. The only refusal is structure over the budget, naming `ordinal`.
    pub(super) fn described_message(
        &self,
        _session: &str,
        lineage: &str,
        source: store::Source,
    ) -> Result<Message, Refusal> {
        let described = self.described(lineage, source.ordinal)?;
        // The record holds the message as an inline read exposes it, already cleaned.
        let (numbered, _) = self.frozen_tags(lineage, &source.mid, &described.base)?;
        let placeholder = RawValue::from_string("null".into()).map_err(Refusal::unavailable)?;
        let mut entry = envelope(
            source.ordinal,
            source.mid,
            source.admitted_at_ms,
            &described.base,
            &numbered,
            placeholder,
        );
        entry.digest = Some(described.digest.clone());
        entry.part_digests = Some(described.part_digests.clone());
        // Everything in the entry but the message counts against the message's budget.
        let envelope = encode(&entry)?.len() - "null".len();
        let served = described.serve(envelope).map_err(|_| {
            let mut refusal = Refusal::new(errors::REPLY_TOO_LARGE);
            refusal.detail = Some(json!({
                "limit": thalamus_runner_core::media::DESCRIPTOR_MESSAGE_MAX,
                "subject": {"kind": "message", "ordinal": source.ordinal},
            }));
            refusal
        })?;
        entry.message = serde_json::value::to_raw_value(&served).map_err(Refusal::unavailable)?;
        Ok(entry)
    }
}

/// A read entry around `message`, with the envelope members taken from `value` and the
/// message's tag numbers by part (`numbered`). `value` is the inline message, or the
/// described one, which keeps the role, the part count and every `tool_use` id.
fn envelope(
    ordinal: u64,
    mid: String,
    written_at: Option<u64>,
    value: &Value,
    numbered: &BTreeMap<usize, String>,
    message: Box<RawValue>,
) -> Message {
    let count = value["content"].as_array().map_or(1, Vec::len);
    let parts = (0..count)
        .map(|index| {
            let mut part = tags::PartTag::untagged(index.to_string());
            part.tag = numbered.get(&index).cloned();
            part
        })
        .collect();
    let tool_calls = value["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "tool_use")
        .filter_map(|block| block["id"].as_str())
        .map(read::ToolCallAttribution::new)
        .collect();
    Message {
        ordinal,
        mid,
        message,
        role: value["role"].as_str().unwrap_or_default().to_owned(),
        written_at,
        tags: parts,
        tool_calls,
        digest: None,
        part_digests: None,
    }
}
