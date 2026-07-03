//! The last-known-good identity hash — the FULL request identity key.
//!
//! The LKG store is keyed on a SHA-256 of the request's transform-relevant
//! fields, canonicalized (sorted keys, compact) so the hash is stable across
//! serde key-ordering. This is the key that makes replay safe: same input ⇒ same
//! hash ⇒ the stored bytes are the correct forward for exactly this request.
//!
//! What goes into the hash: the fields that determine the transform's output —
//! `model`, `messages`, `system`, `tools`, and the compaction-affecting params
//! (`max_tokens`, `context_management`, `thinking`). What is EXCLUDED: everything
//! volatile that does not change the array — the auth token, the retry-count
//! header, timestamps. Two attempts of one turn differ only in those, so they
//! share a hash, which is precisely the window LKG serves.

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::canonical::canonical_json_bytes;

/// The request fields that determine the transform's output, in a fixed order.
/// A field absent from the request is simply omitted (canonicalization is over
/// the present subset).
const TRANSFORM_RELEVANT_FIELDS: &[&str] = &[
    "model",
    "messages",
    "system",
    "tools",
    "max_tokens",
    "context_management",
    "thinking",
];

/// Compute the LKG identity hash (hex SHA-256) for a decoded request body.
///
/// Only the transform-relevant fields are hashed, so volatile per-attempt data
/// carried elsewhere (headers) never affects the key, and any extra body fields
/// that don't influence the transform (e.g. `metadata`, `stream`) are excluded
/// too — the key tracks the compaction-relevant content, nothing else.
pub fn identity_hash(body: &Value) -> String {
    let projected = project_transform_relevant(body);
    let bytes = canonical_json_bytes(&projected);
    let digest = Sha256::digest(&bytes);
    hex(&digest)
}

/// Project a request body down to just its transform-relevant fields, as a JSON
/// object. Missing fields are omitted (not null-filled) so an added field never
/// changes the hash of requests that lack it.
fn project_transform_relevant(body: &Value) -> Value {
    let mut obj = serde_json::Map::new();
    if let Some(map) = body.as_object() {
        for &field in TRANSFORM_RELEVANT_FIELDS {
            if let Some(v) = map.get(field) {
                obj.insert(field.to_string(), v.clone());
            }
        }
    }
    Value::Object(obj)
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn hash_is_stable_across_key_order() {
        let a = json!({
            "model": "claude-haiku-4-5",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 100
        });
        let b = json!({
            "max_tokens": 100,
            "messages": [{"role": "user", "content": "hi"}],
            "model": "claude-haiku-4-5"
        });
        assert_eq!(identity_hash(&a), identity_hash(&b));
    }

    #[test]
    fn volatile_fields_do_not_change_the_hash() {
        // Two attempts of the same turn: identical transform-relevant content,
        // different volatile fields (metadata carries session/timestamps, stream
        // is not transform-relevant). Same hash.
        let attempt1 = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "metadata": {"retry": 0, "ts": 111},
            "stream": true
        });
        let attempt2 = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "metadata": {"retry": 1, "ts": 222},
            "stream": false
        });
        assert_eq!(identity_hash(&attempt1), identity_hash(&attempt2));
    }

    #[test]
    fn different_messages_change_the_hash() {
        let a = json!({"model": "m", "messages": [{"role": "user", "content": "a"}]});
        let b = json!({"model": "m", "messages": [{"role": "user", "content": "b"}]});
        assert_ne!(identity_hash(&a), identity_hash(&b));
    }

    #[test]
    fn different_tools_change_the_hash() {
        let a = json!({"model": "m", "messages": [], "tools": [{"name": "read"}]});
        let b = json!({"model": "m", "messages": [], "tools": [{"name": "write"}]});
        assert_ne!(identity_hash(&a), identity_hash(&b));
    }

    #[test]
    fn hash_is_hex_sha256_length() {
        let h = identity_hash(&json!({"model": "m", "messages": []}));
        assert_eq!(h.len(), 64);
        assert!(h.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn missing_optional_field_matches_absent() {
        // A request without `thinking` hashes the same whether the key is absent
        // or the projection simply omits it (it's always omitted when absent).
        let a = json!({"model": "m", "messages": []});
        let b = json!({"model": "m", "messages": [], "unrelated": 5});
        assert_eq!(identity_hash(&a), identity_hash(&b));
    }
}
