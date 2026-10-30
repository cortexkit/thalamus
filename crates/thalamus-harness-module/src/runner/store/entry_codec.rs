//! Harness-specific extraction at the ingest boundary. Stored rows, not codecs, serve
//! ordinary reads; the decoded facts travel with each new entry through its writers.
mod opencode;

use crate::compaction::opencode::{MessageFacts, PartShapes};
use crate::runner::{media, usage::EntryFacts, SessionRecord};
use serde_json::Value;
use thalamus_runner_core::media::Described;

pub(crate) type Description =
    Result<(Described, Vec<media::StoredPart>, Vec<media::MediaPart>), String>;

pub(crate) trait EntryCodec: Sync {
    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a>;
    fn describe(&self, value: &Value, tag_rendered: bool) -> Description;
}

pub(crate) struct NativePart<'a> {
    pub wire: usize,
    pub id: &'a str,
    pub digest: String,
}

pub(crate) struct DecodedEntry<'a> {
    pub codec: &'static dyn EntryCodec,
    pub value: &'a Value,
    pub mid: Option<&'a str>,
    pub role: Option<&'a str>,
    pub parent_mid: Option<&'a str>,
    pub origin: &'static str,
    pub semantic_digest: String,
    pub content_digest: String,
    pub delivered_as: Option<String>,
    pub native_parts: Option<Vec<NativePart<'a>>>,
    pub(in crate::runner) run_facts: EntryFacts,
    pub compaction_facts: MessageFacts,
    pub part_shapes: PartShapes,
    pub created: u64,
    pub native: bool,
    pub settled: bool,
}

pub(crate) fn for_profile(profile: &str) -> rusqlite::Result<&'static dyn EntryCodec> {
    match profile {
        crate::compaction::SERIALIZER_PROFILE => Ok(&opencode::OpenCode),
        _ => Err(rusqlite::Error::InvalidParameterName(
            "unsupported_serializer_profile".into(),
        )),
    }
}

pub(crate) fn for_session(session: &SessionRecord) -> rusqlite::Result<&'static dyn EntryCodec> {
    // The compaction item already carries the session's serializer profile. Missing
    // items or profile params keep OpenCode's existing default without a new stored field.
    let profile = session
        .compaction
        .as_ref()
        .and_then(|record| {
            record
                .item
                .params
                .get(crate::compaction::SERIALIZER_PROFILE_PARAM)
        })
        .and_then(Value::as_str)
        .unwrap_or(crate::compaction::SERIALIZER_PROFILE);
    for_profile(profile)
}

#[cfg(test)]
thread_local! {
    static DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn take_decodes() -> usize {
    DECODES.replace(0)
}
