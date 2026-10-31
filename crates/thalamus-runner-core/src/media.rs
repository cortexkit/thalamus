//! Descriptor reads (`session.read` and `session.resolve` with `media: "descriptors"`),
//! computed once when a runner takes a message in.
//!
//! A descriptors read serves each message with its large payloads replaced in place by
//! references (`media_ref`, `text_ref`, `args_ref`, `reasoning_ref`), and carries the
//! message's and every top-level part's content digest over the *inline* bytes. Both
//! the digests and the references need the full payload bytes, so they are computed
//! here at intake and stored with the entry. A later read never decodes or hashes a
//! payload again: it starts from [`Described::base`], which already has every media
//! payload and every payload over [`PART_INLINE_MAX`] replaced, and only applies the
//! per-message fallback (smaller payloads described largest first until the message
//! fits [`DESCRIPTOR_MESSAGE_MAX`]) using references that were hashed at intake.
//!
//! Splitting [`descriptors::describe`] into these two calls gives exactly the answer of
//! one call over the inline message: its first pass replaces the same payloads, and its
//! fallback then sees the same sizes and the same payload order.
//!
//! The schema adapters (which JSON locations hold payloads) live with each runner; the
//! helpers below are the pieces both of them use.

use base64::Engine as _;
pub use cortexkit_role_llm_runner::read::descriptors::{
    PartDigest, Payload, Reference, DESCRIPTOR_MESSAGE_MAX, PART_INLINE_MAX,
};
use cortexkit_role_llm_runner::{content_digest::content_digest, read::descriptors};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Room left for a read entry's other members (position, run, tags, tool calls,
/// digests) when deciding at intake whether a message can ever need the fallback pass.
/// A message whose described form is smaller than [`DESCRIPTOR_MESSAGE_MAX`] minus this
/// stores no fallback references. An envelope this large would need tens of thousands
/// of parts; one that still exceeds it is refused `reply_too_large` like any other
/// over-budget structure.
pub const ENVELOPE_RESERVE: usize = 1024 * 1024;

/// What a descriptors read of one message needs, computed from its full bytes once.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Described {
    /// Content digest of the whole message exactly as an inline read serves it.
    pub digest: String,
    /// One digest per top-level part, in message order, over the inline part.
    pub part_digests: Vec<PartDigest>,
    /// The message with every required (media) payload and every payload over
    /// [`PART_INLINE_MAX`] already replaced by its reference.
    pub base: Value,
    /// The payloads still inline in [`Self::base`], with references hashed at intake,
    /// in the adapter's order. A read describes these only when the message would
    /// otherwise exceed its fixed budget.
    pub optional: Vec<Payload>,
    /// The payloads [`Self::base`] has replaced, with their intake references. Kept so
    /// [`Self::stored`] can describe the message without keeping a described copy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forced: Vec<Payload>,
}

impl Described {
    /// Describe `inline`, whose top-level parts are `parts` (key and inline value, in
    /// message order) and whose payload locations are `payloads`. Pointers must not
    /// overlap: no payload may sit inside another.
    pub fn intake(
        inline: &Value,
        parts: &[(String, &Value)],
        payloads: Vec<Payload>,
    ) -> Result<Self, String> {
        let (forced, optional): (Vec<_>, Vec<_>) = payloads.into_iter().partition(|payload| {
            payload.required || payload.reference.byte_size() > PART_INLINE_MAX as u64
        });
        // An unbounded budget makes the helper's fallback pass do nothing, so this is
        // exactly its first pass: the replacements every read makes whatever the budget.
        let base = descriptors::describe(inline, &forced, usize::MAX)?;
        // The fallback can only run when the message is near the fixed budget. Below
        // that, keeping the smaller payloads' references would store a second copy of
        // every short string (a text reference carries up to 4 KiB of head) for a pass
        // that never runs.
        let size = serde_json::to_vec(&base).expect("JSON value encodes").len();
        let optional = if size + ENVELOPE_RESERVE > DESCRIPTOR_MESSAGE_MAX {
            optional
        } else {
            Vec::new()
        };
        Ok(Self {
            digest: content_digest(inline),
            part_digests: parts
                .iter()
                .map(|(key, part)| PartDigest::new(key.clone(), part))
                .collect(),
            base,
            optional,
            forced,
        })
    }

    /// Every payload reference this record needs, as a runner stores it without a copy
    /// of the message: digests, sizes and names only. A text reference's `head` is a
    /// copy of the text's start, so it is left empty and [`Self::rebuild`] cuts it again.
    pub fn stored(&self) -> Vec<Payload> {
        self.forced
            .iter()
            .chain(&self.optional)
            .cloned()
            .map(|mut payload| {
                if let Reference::TextRef { head, .. } = &mut payload.reference {
                    head.clear();
                }
                payload
            })
            .collect()
    }

    /// The record [`Self::intake`] gave for `inline`, rebuilt from the references
    /// [`Self::stored`] kept and the message itself, with no payload hashed again: the
    /// same payloads are replaced, each text reference gets the same head back, and the
    /// fallback references are the same ones. `digest` is the stored message digest.
    pub fn rebuild(digest: String, inline: &Value, stored: Vec<Payload>) -> Result<Self, String> {
        let mut forced = Vec::new();
        let mut optional = Vec::new();
        for mut payload in stored {
            if let Reference::TextRef { head, .. } = &mut payload.reference {
                let text = inline
                    .pointer(&payload.pointer)
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("no text at {}", payload.pointer))?;
                let mut end = text.len().min(descriptors::TEXT_HEAD_MAX);
                while !text.is_char_boundary(end) {
                    end -= 1;
                }
                *head = text[..end].to_owned();
            }
            if payload.required || payload.reference.byte_size() > PART_INLINE_MAX as u64 {
                forced.push(payload);
            } else {
                optional.push(payload);
            }
        }
        let base = descriptors::describe(inline, &forced, usize::MAX)?;
        Ok(Self {
            digest,
            part_digests: Vec::new(),
            base,
            optional,
            forced,
        })
    }

    /// The message a descriptors read serves, given the encoded size of everything else
    /// in its read entry (`envelope`). The budget depends only on this message and the
    /// fixed constants, never on a page cap or the page's other messages. An error is
    /// the one refusal descriptors mode keeps: non-payload structure over the budget.
    pub fn serve(&self, envelope: usize) -> Result<Value, String> {
        descriptors::describe(
            &self.base,
            &self.optional,
            DESCRIPTOR_MESSAGE_MAX.saturating_sub(envelope),
        )
    }

    /// One top-level part as a descriptors read serves it on its own (a
    /// `session.resolve` answer): the part from [`Self::base`] with the fallback applied
    /// to that part alone, within the budget left by the reply's `envelope`.
    pub fn serve_part(&self, pointer: &str, envelope: usize) -> Result<Value, String> {
        let part = self
            .base
            .pointer(pointer)
            .ok_or_else(|| format!("unknown part pointer {pointer}"))?;
        let inner: Vec<Payload> = self
            .optional
            .iter()
            .filter_map(|payload| {
                let rest = payload.pointer.strip_prefix(pointer)?;
                (rest.is_empty() || rest.starts_with('/')).then(|| Payload {
                    pointer: rest.to_owned(),
                    reference: payload.reference.clone(),
                    required: payload.required,
                })
            })
            .collect();
        descriptors::describe(
            part,
            &inner,
            DESCRIPTOR_MESSAGE_MAX.saturating_sub(envelope),
        )
    }
}

/// `base` extended by one JSON Pointer reference token (RFC 6901 escaping).
pub fn pointer(base: &str, token: &str) -> String {
    format!("{base}/{}", token.replace('~', "~0").replace('/', "~1"))
}

/// The decoded bytes and MIME type of a `data:<mime>;base64,<data>` URL. Any other URL
/// is not byte-backed: it stays inline.
pub fn data_url(url: &str) -> Option<(&str, Vec<u8>)> {
    let rest = url.strip_prefix("data:")?;
    let (header, data) = rest.split_once(',')?;
    let mime = header.strip_suffix(";base64")?;
    Some((mime, base64_bytes(data)?))
}

/// Standard base64 (as hosts store media), decoded; `None` when it is not base64.
pub fn base64_bytes(data: &str) -> Option<Vec<u8>> {
    base64::engine::general_purpose::STANDARD.decode(data).ok()
}

/// The descriptor `kind` for a byte-backed payload of `mime`.
pub fn media_kind(mime: &str) -> &'static str {
    if mime.starts_with("image/") {
        "image"
    } else if mime == "application/pdf" {
        "pdf"
    } else if mime.starts_with("audio/") {
        "audio"
    } else {
        "file"
    }
}

/// Width and height read from a PNG or GIF header. Other formats report none: the
/// contract sends dimensions only when they were read from an image header.
pub fn image_dimensions(bytes: &[u8]) -> Option<(u64, u64)> {
    if bytes.len() >= 24 && bytes.starts_with(b"\x89PNG\r\n\x1a\n") && &bytes[12..16] == b"IHDR" {
        let width = u32::from_be_bytes(bytes[16..20].try_into().ok()?);
        let height = u32::from_be_bytes(bytes[20..24].try_into().ok()?);
        return Some((width.into(), height.into()));
    }
    if bytes.len() >= 10 && (bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a")) {
        let width = u16::from_le_bytes([bytes[6], bytes[7]]);
        let height = u16::from_le_bytes([bytes[8], bytes[9]]);
        return Some((width.into(), height.into()));
    }
    None
}

/// A media payload: the whole JSON value at `at` becomes a `media_ref` over `bytes`.
/// `part` is the top-level part key when the value is a top-level part, else `None`.
pub fn media(at: String, part: Option<String>, mime: &str, bytes: &[u8]) -> Payload {
    Payload {
        pointer: at,
        reference: Reference::media(
            part,
            media_kind(mime),
            mime,
            bytes,
            if mime.starts_with("image/") {
                image_dimensions(bytes)
            } else {
                None
            },
        ),
        required: true,
    }
}

/// A text payload at `at`, described when it is large or the message is over budget.
pub fn text(at: String, part: Option<String>, text: &str) -> Payload {
    Payload {
        pointer: at,
        reference: Reference::text(part, text),
        required: false,
    }
}

/// Tool-call arguments at `at`, covering their bytes as stored (compact JSON).
pub fn arguments(at: String, name: &str, arguments: &Value) -> Payload {
    let bytes = serde_json::to_vec(arguments).expect("JSON value encodes");
    Payload {
        pointer: at,
        reference: Reference::arguments(None, name, &bytes),
        required: false,
    }
}

/// Reasoning text at `at`; the block keeps its kind, signature and metadata beside it.
pub fn reasoning(at: String, text: &str) -> Payload {
    Payload {
        pointer: at,
        reference: Reference::reasoning(None, text.as_bytes()),
        required: false,
    }
}

/// Member names that identify, pair or type a value rather than carry its payload.
/// Their strings are never described, so a described message keeps every call id,
/// result id, error flag, signature, type tag and MIME type a consumer pairs or
/// dispatches on, however tight the budget.
pub const STRUCTURAL: &[&str] = &[
    "id",
    "type",
    "role",
    "callID",
    "call_key",
    "tool",
    "tool_use_id",
    "name",
    "is_error",
    "status",
    "signature",
    "mime",
    "mimeType",
    "media_type",
    "url",
    "filename",
    "sessionID",
    "messageID",
    "parentID",
    "providerID",
    "modelID",
    "agent",
    "mode",
];

/// Every string under `value` (at JSON pointer `at`) as a nested text payload, in
/// document order, skipping [`STRUCTURAL`] members and any member `skip` names.
/// Object members are visited in the order the value holds them.
pub fn strings(value: &Value, at: &str, skip: &dyn Fn(&str) -> bool, out: &mut Vec<Payload>) {
    match value {
        Value::String(s) => out.push(text(at.to_owned(), None, s)),
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                strings(item, &pointer(at, &index.to_string()), skip, out);
            }
        }
        Value::Object(map) => {
            for (key, item) in map {
                if STRUCTURAL.contains(&key.as_str()) || skip(key) {
                    continue;
                }
                strings(item, &pointer(at, key), skip, out);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests;
