//! The frozen folder-based session reference, shared by agent data and head-backup
//! streams: the algorithm llm-runner exposes as `session_ref_v1` since 0.7.0.
//!
//! Head backups use this value as the Engram stream name and as the key for
//! checking stored move markers. Changing its bytes would orphan existing
//! backups and move markers.
//!
//! It is not a runner session reference. Runner sessions, compaction notices and
//! session events use `cortexkit_role_llm_runner::session_ref`, which since
//! llm-runner 0.7.0 names a session by its runner module, harness and session,
//! without the folder. This value is the llm-runner contract's original
//! folder-based algorithm, kept here as its own code so a change to the contract
//! cannot rename anything stored under it.

/// The first 16 bytes of SHA-256, as 32 lowercase hex characters, over the
/// RFC 8785 (JCS) bytes of `{"harness":…,"project_root":…,"session":…}`.
///
/// The fields are hashed exactly as given: `project_root` is not canonicalised,
/// so a trailing slash or an unresolved symlink names a different session.
pub fn frozen_ref(harness: &str, project_root: &str, native_id: &str) -> String {
    use sha2::{Digest, Sha256};
    // JCS orders members by key, and these three keys are already in that
    // order, so the object is written by hand.
    let mut jcs = String::from("{\"harness\":");
    push_json_string(&mut jcs, harness);
    jcs.push_str(",\"project_root\":");
    push_json_string(&mut jcs, project_root);
    jcs.push_str(",\"session\":");
    push_json_string(&mut jcs, native_id);
    jcs.push('}');
    let digest = Sha256::digest(jcs.as_bytes());
    digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Appends `value` as a JSON string the way JCS (and serde_json) writes it: a
/// quote and a backslash are backslash-escaped; backspace, form feed, newline,
/// carriage return and tab use their short escapes; every other character
/// below U+0020 becomes `\u00xx` in lowercase hex; everything else, DEL and
/// non-ASCII included, is copied unchanged. It is written out here rather than
/// delegated to serde_json so the reference cannot follow a change there.
fn push_json_string(out: &mut String, value: &str) {
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c < '\u{20}' => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}
