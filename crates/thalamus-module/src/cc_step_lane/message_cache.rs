//! Reuse only pure message-local work. Exact input bytes are the key, not an MID:
//! the same MID can appear with a different wire form, and edits must be revalidated.
//! No lineage, hook answer, cache policy or outbound-validation result is cached.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{value::RawValue, Value};

use crate::cc_step_codec::{CodecError, IngestMessage};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_ENTRIES: usize = 4096;

pub struct ParsedMessage {
    pub value: Value,
    pub content_fp: String,
}

struct ByteCache<T> {
    entries: HashMap<Box<[u8]>, T>,
    bytes: usize,
}

impl<T> Default for ByteCache<T> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
        }
    }
}

impl<T> ByteCache<T> {
    fn insert(&mut self, bytes: &[u8], value: T) {
        if bytes.len() > MAX_BYTES {
            return;
        }
        // Bound both retained wire bytes and entry overhead across all sessions.
        // Eviction changes only the amount of repeated work, never its result.
        if self.bytes + bytes.len() > MAX_BYTES || self.entries.len() >= MAX_ENTRIES {
            self.entries.clear();
            self.bytes = 0;
        }
        self.bytes += bytes.len();
        self.entries.insert(bytes.into(), value);
    }
}

#[derive(Default)]
pub struct MessageCache {
    ingest: ByteCache<IngestMessage>,
    parsed: ByteCache<Arc<ParsedMessage>>,
    finals: ByteCache<IngestMessage>,
}

impl MessageCache {
    pub fn final_message(&mut self, raw: &RawValue) -> Result<IngestMessage, CodecError> {
        if let Some(message) = self.finals.entries.get(raw.get().as_bytes()) {
            return Ok(message.clone());
        }
        let message = IngestMessage::from_final(raw)?;
        self.finals.insert(raw.get().as_bytes(), message.clone());
        Ok(message)
    }
    pub fn ingest(&mut self, raw: &RawValue) -> Result<IngestMessage, CodecError> {
        if let Some(message) = self.ingest.entries.get(raw.get().as_bytes()) {
            return Ok(message.clone());
        }
        let message = IngestMessage::from_raw(raw)?;
        self.ingest.insert(raw.get().as_bytes(), message.clone());
        Ok(message)
    }

    pub fn parse(&mut self, bytes: &[u8]) -> Result<Arc<ParsedMessage>, CodecError> {
        if let Some(message) = self.parsed.entries.get(bytes) {
            return Ok(Arc::clone(message));
        }
        let value: Value = serde_json::from_slice(bytes)?;
        let message = Arc::new(ParsedMessage {
            content_fp: thalamus_core::content_fingerprint(&value),
            value,
        });
        self.parsed.insert(bytes, Arc::clone(&message));
        Ok(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(text: &str) -> Box<RawValue> {
        RawValue::from_string(text.into()).unwrap()
    }

    #[test]
    fn ingest_cache_matches_uncached_and_invalidates_changed_wire() {
        let mut cache = MessageCache::default();
        for text in [
            r#"{"role":"assistant","content":[{"type":"thinking","thinking":"x","signature":"s\u0041"},{"type":"text","text":"ok"}]}"#,
            r#"{"role":"assistant","content":[{"type":"thinking","thinking":"x","signature":"sA"},{"type":"text","text":"ok","cache_control":{"type":"ephemeral"}}]}"#,
            r#"{"role":"user","content":"edited","unknown":1e+2}"#,
            r#"{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"large result"}]}"#,
        ] {
            let raw = raw(text);
            let expected = IngestMessage::from_raw(&raw).unwrap();
            for _ in 0..2 {
                let actual = cache.ingest(&raw).unwrap();
                assert_eq!(actual.raw().get(), expected.raw().get());
                assert_eq!(actual.ingest_digest(), expected.ingest_digest());
                assert_eq!(actual.content_form(), expected.content_form());
            }
        }
        // Invalid changed inputs must not inherit validation from an earlier hit.
        for text in [
            r#"{"role":"user","role":"user","content":"edited","unknown":1e+2}"#,
            r#"{"role":"user","content":7}"#,
        ] {
            let raw = raw(text);
            assert!(IngestMessage::from_raw(&raw).is_err());
            assert!(cache.ingest(&raw).is_err());
        }
    }

    #[test]
    fn parsed_cache_matches_uncached_and_invalidates_changed_bytes() {
        let mut cache = MessageCache::default();
        for bytes in [
            br#"{"role":"user","content":"first"}"#.as_slice(),
            br#"{"role":"user","content":"edited","extra":1e+2}"#,
            br#"{"role":"assistant","content":[{"type":"tool_use","id":"t","name":"changed","input":{}}]}"#,
        ] {
            let expected: Value = serde_json::from_slice(bytes).unwrap();
            let first = cache.parse(bytes).unwrap();
            assert_eq!(first.value, expected);
            assert_eq!(first.content_fp, thalamus_core::content_fingerprint(&expected));
            assert!(Arc::ptr_eq(&first, &cache.parse(bytes).unwrap()));
        }
        assert!(cache.parse(b"not JSON").is_err());
    }

    #[test]
    fn eviction_bounds_wire_bytes_and_entry_count() {
        let mut cache = ByteCache::default();
        for i in 0..MAX_ENTRIES + 1 {
            cache.insert(&i.to_le_bytes(), ());
        }
        assert_eq!(cache.entries.len(), 1);
        let large = vec![0; MAX_BYTES];
        cache.insert(&large, ());
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.bytes, MAX_BYTES);
        cache.insert(&[1], ());
        assert_eq!(cache.bytes, 1);
        cache.insert(&vec![0; MAX_BYTES + 1], ());
        assert_eq!(cache.bytes, 1);
    }
}
