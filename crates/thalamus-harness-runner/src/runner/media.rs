//! What an entry's descriptor record keeps beside it for `media: "descriptors"` reads:
//! each top-level part's stored facts ([`StoredPart`]) and each byte-backed media payload
//! ([`MediaPart`]). Each host's entry codec decides where its messages keep their parts and
//! payloads (`store::entry_codec`); the records are computed when an entry is stored
//! ([`super::store::Tx::ingest_window`]), and a read computes and stores one only for an
//! entry that has none.
use serde::{Deserialize, Serialize};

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
