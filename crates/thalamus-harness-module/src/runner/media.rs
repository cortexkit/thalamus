//! Where an OpenCode 1 message keeps its payloads, for `media: "descriptors"` reads.
//!
//! An entry is the host's own message row, `{info, parts}`, and its top-level parts are
//! the `parts` array, keyed by position (`"0"`, `"1"`, …) exactly as the read entry's
//! tags name them. The descriptors computed here are stored with the entry when it is
//! stored ([`super::store::Tx::ingest_window`]); a read computes and stores them only
//! for an entry that has none (one stored before records existed, or whose record could
//! not be computed then).
//!
//! Payload locations, in message order:
//!
//! - a `file` part whose `url` is a `data:…;base64,…` URL is byte-backed media: the `url`
//!   value becomes a `media_ref` in place, with no part key of its own (it is nested in
//!   the part, which stays the unit for tags and digests). The part keeps its `id`,
//!   `sessionID`, `messageID`, `type`, `mime`, `filename` and every other member. Any
//!   other URL stays inline.
//! - a `tool` part's `state.input` is the call's arguments (`args_ref`, with the tool's
//!   name); each `state.attachments` entry with a data URL is media the same way as a
//!   `file` part: its `url` becomes a `media_ref` and the attachment keeps its `id` and
//!   every other member. The part's `callID`, `tool`, status and every other identity
//!   stay as they are.
//! - a `reasoning` part's `text` is reasoning data (`reasoning_ref`); its `metadata`,
//!   where OpenCode keeps provider signatures and encrypted content, is kept verbatim.
//! - every other string in the message is text and may become a nested `text_ref`: a
//!   text part's `text`, a tool's `state.output`, `state.error`, and every string under
//!   `state.metadata`, at any depth. That is how one OpenCode tool result carries several
//!   payloads: OpenCode stores a tool's text as the single `state.output` string, and
//!   messages written by older plugins, or moved in from a person's own OpenCode, can
//!   carry a tool's structured result under `state.metadata` (the `aft` member, file
//!   diffs), so each large string there is described separately. Member
//!   names that identify or pair a value ([`thalamus_runner_core::media::STRUCTURAL`]) are never described.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thalamus_runner_core::media::Described;

/// One top-level part as a descriptors read needs it without the inline part: its key,
/// its content digest and, when it counts for a tag number, its kind in the tag
/// contract's terms (`assistant_text`, `tool_result_text`, ...).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StoredPart {
    pub part: String,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag_kind: Option<String>,
}

/// One byte-backed media payload of a message, as the media index records it: where it
/// sits in the stored message (an SQLite JSON path), its type, decoded size and SHA-256.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MediaPart {
    pub path: String,
    pub mime: String,
    pub size: u64,
    pub sha256: String,
}

/// The SQLite JSON path (`$.parts[1].url`) of a JSON pointer (`/parts/1/url`), the form
/// SQLite's `json_tree` names a node by, so rows recorded here and rows backfilled
/// from stored descriptor records name a payload the same way.
pub(crate) fn json_path(pointer: &str) -> String {
    let mut path = String::from("$");
    for token in pointer.split('/').skip(1) {
        let token = token.replace("~1", "/").replace("~0", "~");
        if !token.is_empty() && token.bytes().all(|b| b.is_ascii_digit()) {
            path.push_str(&format!("[{token}]"));
        } else if !token.is_empty()
            && token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            path.push('.');
            path.push_str(&token);
        } else {
            path.push_str(&format!(".\"{}\"", token.replace('"', "\\\"")));
        }
    }
    path
}

/// The descriptors of `message`, its parts' stored facts and its media payloads. `tag_rendered` is
/// whether the run that wrote the message rendered tags: the descriptors are of the
/// message as a read exposes it, with the model's text cleaned where that run rendered
/// tags, and each part's counted kind is the one an inline read decides from the
/// stored bytes. The media payloads are hashed here, once, for the descriptors and the
/// media index alike.
pub(crate) fn describe(
    message: &Value,
    tag_rendered: bool,
) -> Result<(Described, Vec<StoredPart>, Vec<MediaPart>), String> {
    super::store::entry_codec::for_profile(crate::compaction::SERIALIZER_PROFILE)
        .map_err(|error| error.to_string())?
        .describe(message, tag_rendered)
}

#[cfg(test)]
mod tests;

/// Part digests in the contract's own type. The shared descriptor code computes them in
/// an earlier contract crate's type; both serialize as `{part, digest}`.
pub(crate) fn media_digests(
    digests: &[thalamus_runner_core::media::PartDigest],
) -> Vec<cortexkit_role_llm_runner::read::descriptors::PartDigest> {
    digests
        .iter()
        .map(|d| {
            serde_json::from_value(serde_json::json!({"part": d.part, "digest": d.digest}))
                .expect("a part digest is a part key and a sha256 digest")
        })
        .collect()
}
