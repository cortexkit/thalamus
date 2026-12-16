use cortexkit_role_tool_provider::result::legacy_model_visible_bytes;
use serde_json::Value;

/// What the adapters render for a completed provider reply. The format negotiation
/// does not change this selection, and a `result` member is not an envelope.
/// The plugin and extension mirror this precedence in `toolResult` and `piResult`.
pub(crate) enum Content<'a> {
    Text(&'a str),
    Parts(&'a [Value]),
    Json(&'a Value),
}

impl<'a> Content<'a> {
    pub(crate) fn of(reply: &'a Value) -> Self {
        if let Some(text) = reply.as_str().or_else(|| reply["output"].as_str()) {
            Self::Text(text)
        } else if let Some(parts) = reply["content"].as_array() {
            Self::Parts(parts)
        } else {
            Self::Json(reply)
        }
    }

    pub(crate) fn text_bytes(self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Parts(parts) => visible_parts(parts)
                .map(|part| match part {
                    Part::Text(text) => text.len(),
                    Part::Image { .. } => 0,
                })
                .sum(),
            Self::Json(reply) => {
                // The SDK counts canonical JSON, which spells numbers like
                // JSON.stringify. Key order doesn't affect length, but serde_json
                // can spell numbers differently. Bound both encodings without
                // changing what either adapter renders.
                reply
                    .to_string()
                    .len()
                    .max(legacy_model_visible_bytes(reply))
            }
        }
    }
}

pub(crate) enum Part<'a> {
    Text(&'a str),
    Image { data: &'a str, mime: &'a str },
}

pub(crate) fn visible_parts(parts: &[Value]) -> impl Iterator<Item = Part<'_>> {
    parts.iter().filter_map(|part| match part["type"].as_str() {
        Some("text") => part["text"].as_str().map(Part::Text),
        Some("image") => Some(Part::Image {
            data: part["data"].as_str()?,
            mime: part["mimeType"].as_str()?,
        }),
        _ => None,
    })
}
