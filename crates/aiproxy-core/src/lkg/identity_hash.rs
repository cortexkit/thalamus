//! The last-known-good identity key — a hash of the FULL request body minus a
//! justified volatile-exclude list.
//!
//! The LKG store replays the WHOLE previously-forwarded body when the transform is
//! down. So the key must answer "is this the same provider request I already have a
//! good forward for?" over the whole body, not a hand-picked subset. It is a
//! SHA-256 over the raw request body projected to a top-level, key-sorted JSON
//! object with only the fields on [`VOLATILE_EXCLUDE_FIELDS`] removed. Each retained
//! value is serialized from `serde_json::value::RawValue`, so numeric tokens and
//! nested JSON bytes stay exactly as they appeared on the wire.
//!
//! Why a BLACKLIST, not a whitelist (ruled — failure asymmetry): a whitelist that
//! MISSES a transform-output-affecting field collides two genuinely-different
//! requests to one key and false-replays the WRONG stored bytes on degrade — silent
//! conversation corruption, the worst failure class for a proxy in this position. A
//! blacklist that misses a volatile field only causes a spurious cache MISS, and the
//! miss path forwards the raw current request and records nothing — safe by design,
//! costing a cache hit, never correctness. So the key includes every body field by
//! default and excludes only fields PROVEN transform-output-invariant.
//!
//! STRICT-RAW on cache markers (ruled): `messages` is hashed verbatim, cache_control
//! INCLUDED. Claude Code relocates its cache_control marker between turns, so the
//! marker moving changes the key — a cache MISS (the cheap mistake), never a wrong
//! replay. No submit-style normalization is applied here: the key must be computable
//! from the raw bytes alone, because LKG has to serve when everything above raw bytes
//! (the decoder, the transform) is broken.

use std::collections::BTreeMap;

use serde_json::value::RawValue;
use sha2::{Digest, Sha256};

/// Body fields removed before hashing. EVERY entry must be transform-OUTPUT-invariant
/// (it cannot change the compacted array the transform would produce), because
/// excluding a field that DOES affect the output would let two different requests
/// share a key. The bar for adding one is a one-line justification below; an
/// unjustified entry is a review flag.
const VOLATILE_EXCLUDE_FIELDS: &[&str] = &[
    // Per-attempt caller identity/telemetry (device/account/session ids). Stable
    // within a session and never part of the conversation the transform compacts;
    // the session scope is already the LKG store's row key, not the hash.
    "metadata",
    // Response-transport flag (SSE vs unary). Selects how bytes come back, never
    // what the transform produces.
    "stream",
];

/// Compute the LKG identity hash (hex SHA-256) for a raw request body: sort only the
/// top-level object keys, remove the volatile-exclude fields, preserve each retained
/// value's raw JSON token bytes, then SHA-256. A non-object body is hashed as raw
/// bytes so defensive callers still get a stable, non-panicking key.
pub fn identity_hash(raw_body: &[u8]) -> String {
    let bytes = project_excluding_volatile(raw_body).unwrap_or_else(|| raw_body.to_vec());
    let digest = Sha256::digest(&bytes);
    hex(&digest)
}

/// The request body with the volatile-exclude fields removed. Parsing into
/// `RawValue` keeps every retained top-level value byte-for-byte as it arrived,
/// including high-precision numeric tokens that `serde_json::Value` would otherwise
/// round through its default number representation.
fn project_excluding_volatile(raw_body: &[u8]) -> Option<Vec<u8>> {
    let mut body: BTreeMap<String, Box<RawValue>> = serde_json::from_slice(raw_body).ok()?;
    for field in VOLATILE_EXCLUDE_FIELDS {
        body.remove(*field);
    }
    serde_json::to_vec(&body).ok()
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
    use serde_json::{json, Value};

    fn bytes(value: Value) -> Vec<u8> {
        serde_json::to_vec(&value).unwrap()
    }

    fn hash_json(value: Value) -> String {
        identity_hash(&bytes(value))
    }

    #[test]
    fn hash_is_stable_across_top_level_key_order() {
        let a = br#"{"model":"claude-haiku-4-5","messages":[{"role":"user","content":"hi"}],"max_tokens":100}"#;
        let b = br#"{"max_tokens":100,"messages":[{"role":"user","content":"hi"}],"model":"claude-haiku-4-5"}"#;
        assert_eq!(identity_hash(a), identity_hash(b));
    }

    #[test]
    fn volatile_fields_do_not_change_the_hash() {
        // Two attempts of the same turn: identical everything except the volatile
        // excludes (metadata carries device/account/session ids; stream is the
        // response-transport flag). Same hash → LKG serves the retry window.
        let attempt1 = bytes(json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "metadata": {"user_id": "a", "retry": 0},
            "stream": true
        }));
        let attempt2 = bytes(json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "metadata": {"user_id": "b", "retry": 1},
            "stream": false
        }));
        assert_eq!(identity_hash(&attempt1), identity_hash(&attempt2));
    }

    #[test]
    fn non_whitelisted_body_field_now_changes_the_hash() {
        // The blacklist fix: a transform-output-affecting field that the old
        // whitelist did NOT list (e.g. `output_config`, which carries a title-gen
        // JSON schema, or `temperature`) must now change the key — otherwise two
        // genuinely-different requests collide and degrade false-replays the wrong
        // bytes. This is the whole point of full-body-minus-blacklist.
        let base = json!({"model": "m", "messages": [{"role": "user", "content": "x"}]});
        let with_output = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "output_config": {"format": {"type": "json_schema"}}
        });
        let with_temp = json!({
            "model": "m",
            "messages": [{"role": "user", "content": "x"}],
            "temperature": 0.5
        });
        assert_ne!(hash_json(base.clone()), hash_json(with_output));
        assert_ne!(hash_json(base), hash_json(with_temp));
    }

    #[test]
    fn cache_control_in_messages_changes_the_hash_strict_raw() {
        // cache_control is hashed exactly as it appears in `messages`, with no
        // normalization. Claude Code moves its cache_control marker to a different
        // message each turn, so hashing it verbatim means the marker moving changes
        // the key — a cache miss that forwards the raw request (cheap), never a
        // replay of bytes that belonged to a different request.
        let unmarked = json!({
            "model": "m",
            "messages": [{"role": "user", "content": [{"type": "text", "text": "x"}]}]
        });
        let marked = json!({
            "model": "m",
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "x", "cache_control": {"type": "ephemeral"}}
            ]}]
        });
        assert_ne!(hash_json(unmarked), hash_json(marked));
    }

    #[test]
    fn different_messages_change_the_hash() {
        let a = json!({"model": "m", "messages": [{"role": "user", "content": "a"}]});
        let b = json!({"model": "m", "messages": [{"role": "user", "content": "b"}]});
        assert_ne!(hash_json(a), hash_json(b));
    }

    #[test]
    fn different_tools_change_the_hash() {
        let a = json!({"model": "m", "messages": [], "tools": [{"name": "read"}]});
        let b = json!({"model": "m", "messages": [], "tools": [{"name": "write"}]});
        assert_ne!(hash_json(a), hash_json(b));
    }

    #[test]
    fn hash_is_hex_sha256_length() {
        let h = hash_json(json!({"model": "m", "messages": []}));
        assert_eq!(h.len(), 64);
        assert!(h.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn unknown_field_is_included_by_default() {
        // The safety property of a blacklist: any field NOT on the volatile-exclude
        // list is included, so an unfamiliar (possibly output-affecting) field always
        // changes the key rather than silently collapsing two requests together.
        let a = json!({"model": "m", "messages": []});
        let b = json!({"model": "m", "messages": [], "unrelated": 5});
        assert_ne!(hash_json(a), hash_json(b));
    }

    #[test]
    fn excluded_field_absent_vs_present_matches() {
        // A volatile-excluded field hashes identically whether present or absent —
        // that is what lets two attempts of one turn (differing only in metadata)
        // share a key.
        let a = json!({"model": "m", "messages": []});
        let b = json!({"model": "m", "messages": [], "metadata": {"user_id": "z"}});
        assert_eq!(hash_json(a), hash_json(b));
    }

    #[test]
    fn numerically_distinct_f64_equal_tokens_hash_differently() {
        let a = br#"{"model":"m","messages":[],"temperature":9007199254740992.0}"#;
        let b = br#"{"model":"m","messages":[],"temperature":9007199254740993.0}"#;
        assert_ne!(identity_hash(a), identity_hash(b));
    }

    #[test]
    fn non_object_body_hashes_without_panic() {
        // Defensive: a non-object body is never a real Anthropic request, but the
        // hash must not panic and must be stable.
        let a = br#""not-an-object""#;
        assert_eq!(identity_hash(a), identity_hash(br#""not-an-object""#));
        assert_eq!(identity_hash(a).len(), 64);
    }
}
