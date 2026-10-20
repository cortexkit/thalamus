//! Preserve Claude Code messages while planning cache markers on a render copy.
//!
//! System, tools and model settings remain in the gateway's request envelope.
//! Stable message identifiers and source ordinals accompany each message sent to
//! Magic Context; they are never added to the provider's message fields. Raw JSON
//! keeps thinking blocks and their signatures byte-exact across that exchange.

mod raw;

use crate::ck_map::{self, TtlDecision};
#[cfg(test)]
use serde::Deserialize;
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecError(pub String);

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CodecError {}

impl From<serde_json::Error> for CodecError {
    fn from(error: serde_json::Error) -> Self {
        Self(error.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentForm {
    Scalar,
    Blocks,
}

/// True for a model-written text block whose provider-owned fields are bound to
/// its exact text: a signature, a phase, encrypted content, or citations (whose
/// character offsets Anthropic ties to the block as written). Any admission tag
/// would change that text, so such a block is left exactly as the model wrote it
/// and its tag stays metadata only. Admission and the compaction engine's harness
/// both ask this one function, so the two can never disagree about a block.
/// Only Anthropic block fields are listed; an unknown field is not guessed at.
pub(crate) fn carries_provider_state(block: &Value) -> bool {
    block["type"] == "text"
        && ["citations", "signature", "phase", "encrypted_content"]
            .iter()
            .any(|name| block.get(*name).is_some())
}

/// Immutable source message after transport cache directives are stripped.
/// Cache breakpoints added during rendering never enter its bytes or digest.
#[derive(Debug, Clone)]
pub struct IngestMessage {
    message: Box<RawValue>,
    digest: String,
    projection: Arc<OnceLock<Result<broca_ck::CkMessage, CodecError>>>,
    // The lane renders raw bytes and never branches on the form; it is recorded so the
    // codec's conformance tests can prove scalar and block content survive ingest.
    #[cfg_attr(not(test), allow(dead_code))]
    form: ContentForm,
}

impl IngestMessage {
    /// Provider replacements are already in the runner schema. Validate their
    /// shape without normalizing their final JSON bytes a second time.
    pub fn from_final(message: &RawValue) -> Result<Self, CodecError> {
        let mut validated = Self::from_raw(message)?;
        validated.message = message.to_owned();
        validated.digest = format!("{:x}", Sha256::digest(message.get().as_bytes()));
        Ok(validated)
    }

    pub fn from_raw(message: &RawValue) -> Result<Self, CodecError> {
        let message = raw::strip_message(message.get())?;
        let fields = raw::object(&message)?;
        let role: String = serde_json::from_str(raw::field(&fields, "role")?.get())?;
        if !matches!(role.as_str(), "user" | "assistant" | "system") {
            return Err(CodecError("unsupported Anthropic message role".into()));
        }
        let content = raw::field(&fields, "content")?;
        let form = if content.get().starts_with('"') {
            ContentForm::Scalar
        } else if content.get().starts_with('[') {
            ContentForm::Blocks
        } else {
            return Err(CodecError(
                "message content must be a string or array".into(),
            ));
        };
        let digest = format!("{:x}", Sha256::digest(message.as_bytes()));
        Ok(Self {
            message: RawValue::from_string(message)?,
            digest,
            projection: Arc::new(OnceLock::new()),
            form,
        })
    }

    pub fn raw(&self) -> &RawValue {
        &self.message
    }

    pub fn ingest_digest(&self) -> &str {
        &self.digest
    }

    fn cache_projection(&self) -> Result<broca_ck::CkMessage, CodecError> {
        self.projection
            .get_or_init(|| {
                // Only marker planning consumes this projection. Decode the immutable
                // message with the same provider codec, then clone before setting any
                // request-specific synthetic flag or marker policy.
                let body = serde_json::to_vec(&serde_json::json!({"messages": [&self.message]}))?;
                let mut messages = broca_provider::families::anthropic_decode::decode(&body)
                    .map_err(|error| CodecError(error.to_string()))?
                    .messages;
                if messages.len() != 1 {
                    return Err(CodecError(
                        "cache projection changed message coordinates".into(),
                    ));
                }
                Ok(messages.remove(0))
            })
            .clone()
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn content_form(&self) -> ContentForm {
        self.form
    }
}

/// Only the envelope's `messages` enter ingest; role=system reminders inside it
/// are conversation messages and must not be mistaken for the system channel.
#[cfg(test)]
pub fn ingest_request(body: &[u8]) -> Result<Vec<IngestMessage>, CodecError> {
    request_messages(body)?
        .into_iter()
        .map(IngestMessage::from_raw)
        .collect()
}

/// Validate the envelope once and borrow its exact message bytes for ingest and
/// provenance. Duplicate envelope members are still rejected before cache lookup.
pub(crate) fn request_messages(body: &[u8]) -> Result<Vec<&RawValue>, CodecError> {
    let body: &RawValue = serde_json::from_slice(body)?;
    let fields = raw::object(body.get())?;
    let messages: Vec<&RawValue> = serde_json::from_str(raw::field(&fields, "messages")?.get())?;
    Ok(messages)
}

/// One step of a path into a message's JSON, used to edit a single text value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathStep<'a> {
    Member(&'a str),
    Index(usize),
}

/// Rewrite the string at `path` (for example `content` / `2` / `text`) and keep every
/// other byte of the message. Hook operations only ever change text, so this is the
/// replacement edit the step lane makes to an admitted message. Admission tags
/// use a separate splice to retain the target string's original JSON spelling.
pub fn edit_text(
    message: &RawValue,
    path: &[PathStep<'_>],
    text: &str,
) -> Result<Box<RawValue>, CodecError> {
    Ok(RawValue::from_string(raw::replace_string_at(
        message.get(),
        path,
        text,
    )?)?)
}

/// Insert `§N§ ` into an existing text carrier without re-encoding any source bytes.
/// `part_index` is the native content index (0 for scalar content); a tool result
/// targets its scalar content or its first text child, without adding a block.
/// The caller remains responsible for admission policy, including signed thinking.
#[cfg_attr(not(test), allow(dead_code))]
pub fn splice_admission_tag(
    message: &RawValue,
    part_index: usize,
    number: u64,
) -> Result<Box<RawValue>, CodecError> {
    Ok(RawValue::from_string(raw::splice_admission_tag(
        message.get(),
        part_index,
        number,
    )?)?)
}

/// Insert every tag of one message, from the last native carrier to the first so an
/// insertion never shifts a later carrier's offset, retaining the original JSON
/// spelling of every string even when a subject contains several text blocks.
pub fn splice_admission_tags(
    message: &RawValue,
    edits: &[(usize, u64)],
) -> Result<Box<RawValue>, CodecError> {
    let mut edits = edits.to_vec();
    edits.sort_unstable_by_key(|(index, _)| std::cmp::Reverse(*index));
    let mut served = message.to_owned();
    for (index, number) in edits {
        served = splice_admission_tag(&served, index, number)?;
    }
    Ok(served)
}

pub struct CacheRequest<'a> {
    /// Cache directives on system blocks and tool definitions, counted by the
    /// gateway before rendering; they consume the same four-marker provider budget.
    pub envelope_markers: usize,
    pub authored_policy: Option<&'a Value>,
    pub requested_ttl: Option<&'a str>,
    pub extended_ttl_offered: bool,
}

pub struct RenderedMessages {
    pub messages: Vec<Box<RawValue>>,
    pub anchors: Vec<(usize, usize)>,
    pub ttl_decision: TtlDecision,
}

/// Assemble Magic Context's replacement head and the immutable surviving tail.
/// The caller validates the exact cut boundary and retained thinking/tool sequence.
/// On Anthropic models that bind thinking signatures to their prompt prefix,
/// the gateway must still install `thinking.block_binding`'s `drop_block` control
/// and its enabling `anthropic-beta` header. Only the provider may drop a block
/// whose binding no longer matches; byte fidelity alone cannot validate it.
#[cfg(test)]
pub fn render(
    head: &[IngestMessage],
    tail: &[IngestMessage],
    cache: CacheRequest<'_>,
) -> Result<RenderedMessages, CodecError> {
    render_using(head, tail, cache, || {
        head.iter()
            .chain(tail)
            .map(IngestMessage::cache_projection)
            .collect()
    })
}

#[cfg(test)]
fn render_using(
    head: &[IngestMessage],
    tail: &[IngestMessage],
    cache: CacheRequest<'_>,
    project: impl FnOnce() -> Result<Vec<broca_ck::CkMessage>, CodecError>,
) -> Result<RenderedMessages, CodecError> {
    render_projected(head, tail, cache, project, None)
}

/// A view can interleave replacements with kept transcript messages. Only the
/// replacements are synthetic cache anchors; kept messages retain tail policy.
pub fn render_mixed(
    messages: &[IngestMessage],
    synthetic: &[bool],
    cache: CacheRequest<'_>,
) -> Result<RenderedMessages, CodecError> {
    if messages.len() != synthetic.len() {
        return Err(CodecError("synthetic message coordinates differ".into()));
    }
    for (message, synthetic) in messages.iter().zip(synthetic) {
        if *synthetic && raw::has_signed_blocks(message.raw().get())? {
            return Err(CodecError(
                "replacement cannot author signed reasoning".into(),
            ));
        }
    }
    render_projected(
        &[],
        messages,
        cache,
        || {
            messages
                .iter()
                .map(IngestMessage::cache_projection)
                .collect()
        },
        Some(synthetic),
    )
}

fn render_projected(
    head: &[IngestMessage],
    tail: &[IngestMessage],
    cache: CacheRequest<'_>,
    project: impl FnOnce() -> Result<Vec<broca_ck::CkMessage>, CodecError>,
    synthetic: Option<&[bool]>,
) -> Result<RenderedMessages, CodecError> {
    for message in head {
        if raw::has_signed_blocks(message.raw().get())? {
            return Err(CodecError(
                "replacement cannot author signed reasoning".into(),
            ));
        }
    }
    let mut messages: Vec<Box<RawValue>> = head
        .iter()
        .chain(tail)
        .map(|message| message.message.clone())
        .collect();
    let inherited =
        thalamus_core::encoded_messages_cache_control_count(&messages).map_err(CodecError)?;
    let existing = cache
        .envelope_markers
        .checked_add(inherited)
        .ok_or_else(|| CodecError("cache marker count overflow".into()))?;

    // Decode a temporary CK view solely to reuse the existing cache planner.
    // Never encode that view onto the wire: doing so could change thinking block
    // key order, whitespace or unknown members even when their values are unchanged.
    let mut projection = project()?;
    if projection.len() != messages.len() {
        return Err(CodecError(
            "cache projection changed message coordinates".into(),
        ));
    }
    for (index, message) in projection.iter_mut().enumerate() {
        message.meta.synthetic = synthetic.map_or(index < head.len(), |flags| flags[index]);
    }
    let ttl_decision = ck_map::decide_ttl(cache.requested_ttl, cache.extended_ttl_offered);
    let policy = ck_map::marker_policy_for(ttl_decision, cache.authored_policy);
    let anchors = ck_map::apply_cc_cache_markers(&mut projection, existing, policy.as_ref())
        .map_err(|error| CodecError(error.0))?;
    let policy = policy.unwrap_or_else(|| serde_json::json!({"type":"ephemeral"}));
    for &(message, block) in &anchors {
        messages[message] =
            RawValue::from_string(raw::mark_block(messages[message].get(), block, &policy)?)?;
    }
    let final_count = cache
        .envelope_markers
        .checked_add(
            thalamus_core::encoded_messages_cache_control_count(&messages).map_err(CodecError)?,
        )
        .ok_or_else(|| CodecError("cache marker count overflow".into()))?;
    if final_count > 4 {
        return Err(CodecError(
            "render exceeds Anthropic's four-marker limit".into(),
        ));
    }
    Ok(RenderedMessages {
        messages,
        anchors,
        ttl_decision,
    })
}

#[cfg(test)]
pub(crate) mod tests;
