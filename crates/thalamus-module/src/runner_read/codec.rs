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
}

impl RunnerRead {
    pub(super) fn message(
        &self,
        session: &str,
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
        let rows = self
            .tags
            .message_rows(session, &source.mid)
            .map_err(Refusal::unavailable)?;
        let numbered: BTreeMap<_, _> = rows
            .into_iter()
            .map(|row| (row.part as usize, row.tag.to_string()))
            .collect();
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
        Ok(Message {
            ordinal: source.ordinal,
            mid: source.mid,
            message,
            role: value["role"].as_str().unwrap_or_default().to_owned(),
            written_at: source.admitted_at_ms,
            tags: parts,
            tool_calls,
        })
    }
}
