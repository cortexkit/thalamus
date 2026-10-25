//! Provider-only, immutable transcript reads for Claude Code's gateway sessions.

mod codec;
pub(crate) mod media;
mod store;
mod wire;

#[cfg(test)]
mod tests;

use cortexkit_role_llm_runner::{
    baseline, delivery_order as order, describe, errors, ops, read, tags,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::sync::Arc;
use subc_protocol::{BindIdentity, Principal};
use thalamus_core::mid::MidStore;
use thalamus_runner_core::TagStore;

pub(crate) use wire::{bind, handle, unbind, Bindings};

pub(crate) const PROVIDER: &str = "magic-context";
const RUNNER_BIND_HARNESS: &str = "runner";
pub(crate) const DEFAULT_BYTES: u64 = 1024 * 1024;
pub(crate) const MAX_BYTES: u64 = 3 * 1024 * 1024;
const DEFAULT_LIMIT: u64 = 100;
const MAX_LIMIT: u64 = 1000;
const FRAME_LIMIT: usize = cortexkit_role_llm_runner::TRANSPORT_FRAME_LIMIT;
const OPS: &[&str] = &[
    ops::ROLE_DESCRIBE,
    ops::SESSION_BASELINE,
    ops::SESSION_READ,
    ops::SESSION_HEAD,
    ops::SESSION_RESOLVE,
    ops::SESSION_SEND,
    ops::SEND_STATUS,
];

/// A durable store or a page's already-loaded raw message, sharing one body profile.
pub(crate) trait MessageSource {
    fn message_body(&self, lineage: &str, ordinal: u64) -> Result<Cow<'_, RawValue>, Refusal>;
}

/// The read entry's `message` value, also the input to a notice's `content_digest`.
/// Parsing the shared raw body preserves the served bytes while giving both the
/// page metadata and JCS hashing the same JSON values and number interpretation.
pub(crate) fn message_value(
    source: &impl MessageSource,
    lineage: &str,
    ordinal: u64,
) -> Result<Value, Refusal> {
    let body = source.message_body(lineage, ordinal)?;
    serde_json::from_str(body.get()).map_err(Refusal::unavailable)
}

/// The session reference (llm-runner contract §14.1, crate 0.7.0 and later; not the
/// folder-based `session_ref_v1`) of a Claude Code session this gateway
/// runs: the gateway's module id, the `claude-code` harness and the native session
/// spelling shared with Setup, notices and tool bindings. The project folder is not an
/// input, so every spelling of one folder names the same session.
pub(crate) fn session_ref(session_id: &str, agent_id: Option<&str>) -> String {
    let session = agent_id.map_or_else(|| session_id.to_owned(), |id| format!("{session_id}/{id}"));
    cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
        runner: crate::DEFAULT_MODULE_ID,
        harness: crate::cc_step_lane::HARNESS_CLAUDE_CODE,
        session: &session,
    })
}

#[derive(Clone, Debug)]
pub(crate) struct Binding {
    identity: BindIdentity,
    principal: Option<Principal>,
}

impl Binding {
    fn authorize(&self) -> Result<(), Refusal> {
        // Bind identity is caller-controlled; only the daemon's nonce attestation
        // grants access. Check it before decoding requests or looking up sessions.
        if !matches!(&self.principal, Some(Principal::Reserved { module_id }) if module_id == PROVIDER)
        {
            return Err(Refusal::forbidden());
        }
        if self.identity.harness != RUNNER_BIND_HARNESS && self.identity.harness != "claude-code" {
            return Err(Refusal::invalid("harness"));
        }
        Ok(())
    }

    fn coordinates(&self) -> Result<(&str, &str, Option<&str>), Refusal> {
        let root = self
            .identity
            .project_root
            .to_str()
            .ok_or_else(|| Refusal::invalid("project_root"))?;
        let (session, agent) = self
            .identity
            .session
            .split_once('/')
            .map_or((self.identity.session.as_str(), None), |(s, a)| {
                (s, Some(a))
            });
        if session.is_empty() || agent.is_some_and(|id| id.is_empty() || id.contains('/')) {
            return Err(Refusal::invalid("session"));
        }
        Ok((root, session, agent))
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct Refusal {
    code: &'static str,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<Value>,
}

impl Refusal {
    pub(crate) fn new(code: &'static str) -> Self {
        Self {
            code,
            message: code.into(),
            detail: None,
        }
    }
    pub(crate) fn invalid(field: &str) -> Self {
        Self {
            code: errors::INVALID_PARAMS,
            message: format!("invalid parameter {field}"),
            detail: Some(json!({"field": field})),
        }
    }
    fn forbidden() -> Self {
        Self {
            code: errors::SCOPE_OWNER_MISMATCH,
            message: "only the session's compaction provider may use this runner".into(),
            detail: Some(json!({"provider": PROVIDER})),
        }
    }
    pub(crate) fn unsupported(delivery: cortexkit_role_llm_runner::send::Delivery) -> Self {
        Self {
            code: errors::DELIVERY_UNSUPPORTED,
            message: "legacy delivery is not supported".into(),
            detail: Some(cortexkit_role_llm_runner::send::delivery_unsupported_detail(delivery)),
        }
    }
    pub(crate) fn unsupported_list(delivery: &Value) -> Self {
        Self {
            code: errors::DELIVERY_UNSUPPORTED,
            message: "no declared delivery mode in the list".into(),
            detail: Some(json!({"delivery": delivery})),
        }
    }
    pub(crate) fn reuse(field: &str) -> Self {
        Self {
            code: errors::SEND_ID_REUSE,
            message: "send_id already records a different send".into(),
            detail: Some(json!({"field": field})),
        }
    }
    pub(crate) fn unavailable(_: impl std::fmt::Display) -> Self {
        Self::new(errors::TRANSIENT)
    }
}

pub(crate) struct RunnerRead {
    store: Arc<cortexkit_store::SqliteStore>,
    tags: TagStore,
    reminders: crate::reminders::Reminders,
    #[cfg(feature = "replay-harness")]
    replay_reads: std::sync::Mutex<std::collections::HashMap<String, (u64, Option<u64>)>>,
    #[cfg(test)]
    loaded: std::sync::atomic::AtomicUsize,
    /// Provenance bytes a read loaded, for the cost tests.
    #[cfg(test)]
    provenance_bytes: std::sync::atomic::AtomicUsize,
    /// Descriptor records computed at read time, for messages admitted without one.
    #[cfg(test)]
    backfills: std::sync::atomic::AtomicUsize,
}

impl RunnerRead {
    #[cfg(feature = "replay-harness")]
    pub(crate) fn replay_read_status(&self, reference: &str) -> Value {
        let reads = self.replay_reads.lock().unwrap();
        let (count, through) = reads.get(reference).copied().unwrap_or_default();
        json!({"count": count, "through_ordinal": through})
    }

    pub(crate) fn from_mids(
        mids: &MidStore,
        high_water: Arc<thalamus_high_water::HighWater>,
    ) -> Result<Self, String> {
        let store = mids.shared_store();
        thalamus_core::mid::cc_step_state::StepLedger::from_shared(Arc::clone(&store))
            .map_err(|e| e.to_string())?;
        let tags =
            TagStore::from_shared(Arc::clone(&store), high_water).map_err(|e| e.to_string())?;
        media::enable(&store)?;
        Ok(Self {
            reminders: crate::reminders::Reminders::open(store.clone())?,
            store,
            tags,
            #[cfg(feature = "replay-harness")]
            replay_reads: Default::default(),
            #[cfg(test)]
            loaded: Default::default(),
            #[cfg(test)]
            provenance_bytes: Default::default(),
            #[cfg(test)]
            backfills: Default::default(),
        })
    }

    #[cfg(test)]
    pub(crate) fn test_head(&self, project_root: &str, session: &str) -> read::HeadMeta {
        let binding = Binding {
            identity: BindIdentity::new(project_root, RUNNER_BIND_HARNESS, session),
            principal: Some(Principal::Reserved {
                module_id: PROVIDER.into(),
            }),
        };
        serde_json::from_slice(
            &self
                .dispatch(&binding, br#"{"method":"session.head","params":{}}"#)
                .unwrap(),
        )
        .unwrap()
    }

    fn dispatch(&self, binding: &Binding, body: &[u8]) -> Result<Vec<u8>, Refusal> {
        binding.authorize()?;
        let request: Value =
            serde_json::from_slice(body).map_err(|_| Refusal::invalid("method"))?;
        let object = object(&request, &["method", "params"])?;
        let method = object
            .get("method")
            .and_then(Value::as_str)
            .ok_or_else(|| Refusal::invalid("method"))?;
        let empty = json!({});
        let params = object.get("params").unwrap_or(&empty);
        match method {
            ops::ROLE_DESCRIBE => {
                object_params(params, &[])?;
                encode(&describe())
            }
            ops::SESSION_BASELINE => {
                object_params(params, &[])?;
                let snapshot = self.snapshot(binding)?;
                if snapshot.as_ref().is_none_or(|s| s.last.is_none()) {
                    return encode(&baseline::BaselineReply::not_yet());
                }
                let composition = json!({"compaction": {"provider": PROVIDER}});
                let digest = format!("{:x}", Sha256::digest(encode(&composition)?));
                encode(&baseline::BaselineReply::ready(baseline::Baseline::new(
                    vec![],
                    digest,
                    vec![],
                )))
            }
            ops::SESSION_HEAD => {
                object_params(params, &[])?;
                encode(&self.head(binding)?)
            }
            ops::SESSION_READ => {
                let request: read::ReadRequest = decode(
                    params,
                    &[
                        "from_ordinal",
                        "after_mid",
                        "lineage_id",
                        "limit",
                        "max_bytes",
                        "include_originals",
                        "view",
                        "media",
                    ],
                )?;
                self.read(binding, &request)
            }
            ops::SESSION_SEND => {
                object_params(
                    params,
                    &[
                        "send_id",
                        "prompt",
                        "delivery",
                        "template",
                        "dedupe_key",
                        "expires_at_ms",
                    ],
                )?;
                let (_, session, agent) = binding.coordinates()?;
                let reference = session_ref(session, agent);
                let reply = self
                    .reminders
                    .submit(&reference, session, agent, params, |slot| {
                        self.slot_number(binding, slot)
                    })?;
                encode(&reply)
            }
            ops::SEND_STATUS => {
                let request: cortexkit_role_llm_runner::send_status::SendStatusRequest =
                    decode(params, &["send_id"])?;
                let (_, session, agent) = binding.coordinates()?;
                encode(&self.reminders.status(
                    &session_ref(session, agent),
                    session,
                    agent,
                    &request.send_id,
                )?)
            }
            ops::SESSION_RESOLVE => {
                let request: tags::ResolveRequest = decode(params, &["tag", "range", "media"])?;
                encode(&self.resolve(binding, request)?)
            }
            _ => Err(Refusal::invalid("method")),
        }
    }

    /// The number a template slot's `{mid, part}` shows in the current lineage, as
    /// that message's admission record froze it, or `None` when no such part is
    /// numbered. Part keys on this wire are the part's canonical decimal content
    /// index, so any other spelling names no part.
    fn slot_number(&self, binding: &Binding, slot: &order::PartRef) -> Option<u64> {
        let part: u32 = slot.part.parse().ok()?;
        if part.to_string() != slot.part {
            return None;
        }
        let lineage = self.snapshot(binding).ok()??.lineage().to_owned();
        let record = self.admission_record(&lineage, &slot.mid).ok()??;
        codec::frozen_numbers(&record)
            .ok()?
            .get(&(part as usize))
            .copied()
    }

    /// `session.resolve`: the part that shows the number in the current lineage,
    /// with its exposed content. The numbering is computed over the lineage's
    /// admitted sources only: a part is never looked up through an earlier lineage.
    fn resolve(
        &self,
        binding: &Binding,
        request: tags::ResolveRequest,
    ) -> Result<tags::ResolveReply, Refusal> {
        let number = tags::parse_tag(&request.tag).ok_or_else(|| Refusal::invalid("tag"))?;
        let (_, session, agent) = binding.coordinates()?;
        let reference = session_ref(session, agent);
        let (lineage, sources) = self
            .lineage_sources(binding)?
            .ok_or_else(|| Refusal::new(errors::UNKNOWN_TAG))?;
        let numbering =
            crate::async_compaction::admission::compute(&self.tags, &reference, &lineage, &sources)
                .map_err(Refusal::unavailable)?;
        let shown = numbering
            .part_of(number)
            .ok_or_else(|| Refusal::new(errors::UNKNOWN_TAG))?;
        let source = sources
            .iter()
            .find(|source| source.mid == shown.mid)
            .ok_or_else(|| Refusal::new(errors::UNKNOWN_TAG))?;
        let record = self.admission_record(&lineage, &source.mid)?;
        let writer = crate::async_compaction::admission::gateway_tag_rendered(record.as_ref())
            .map_err(Refusal::unavailable)?;
        let index: usize = shown.part.parse().map_err(Refusal::unavailable)?;
        let value: Value = serde_json::from_slice(&source.ingest).map_err(Refusal::unavailable)?;
        let role = value["role"].as_str().unwrap_or_default();
        let block = if value["content"].is_string() {
            &value["content"]
        } else {
            &value["content"][index]
        };
        // The exposed content: the part's text, cleaned when it is the model's, or an
        // image-only tool result's stored content. A range applies to that text.
        let classified = thalamus_runner_core::computed::classify(
            crate::async_compaction::admission::content(role, block),
            writer,
        );
        let text = matches!(
            classified.kind,
            tags::PartKind::UserText | tags::PartKind::AssistantText
        );
        let exposed = classified
            .exposed
            .unwrap_or_else(|| block["content"].to_string());
        let content = tags::slice(&exposed, request.range.as_ref()).map_err(Refusal::invalid)?;
        let mut reply = tags::ResolveReply::new(
            request.tag,
            source.ordinal,
            source.mid.clone(),
            shown.part.clone(),
            content,
        );
        reply.range = request.range;
        if request.media == Some(read::MediaMode::Descriptors) {
            self.describe_resolved(&mut reply, text, source.ordinal, index as u32, binding)?;
        }
        Ok(reply)
    }
}

impl RunnerRead {
    /// A descriptors-mode resolve answer. A non-text part's stored content is its block's
    /// native JSON, so the whole part is answered as a descriptors read describes it: a
    /// `media_ref` for an image, a `tool_result` with its payloads described in place.
    /// Text, and any content a range was applied to, is the exposed string, or a
    /// `text_ref` with the part's key when it is over the inline threshold.
    fn describe_resolved(
        &self,
        reply: &mut tags::ResolveReply,
        text: bool,
        ordinal: u64,
        part: u32,
        binding: &Binding,
    ) -> Result<(), Refusal> {
        use thalamus_runner_core::media::{Reference, PART_INLINE_MAX};
        if !text && reply.range.is_none() {
            let snapshot = self
                .snapshot(binding)?
                .ok_or_else(|| Refusal::new(errors::UNKNOWN_TAG))?;
            let described = self.described(&snapshot.lineage, ordinal)?;
            let pointer = media::part_pointer(&described.base, part);
            let mut sized = reply.clone();
            sized.content = Value::Null;
            let envelope = encode(&sized)?.len() - "null".len();
            reply.content = described.serve_part(&pointer, envelope).map_err(|_| {
                let mut refusal = Refusal::new(errors::REPLY_TOO_LARGE);
                refusal.detail = Some(json!({
                    "limit": thalamus_runner_core::media::DESCRIPTOR_MESSAGE_MAX,
                    "subject": {"kind": "message", "session": binding.identity.session, "ordinal": ordinal},
                }));
                refusal
            })?;
            return Ok(());
        }
        let reference = reply
            .content
            .as_str()
            .filter(|text| text.len() > PART_INLINE_MAX)
            .map(|text| Reference::text(Some(reply.part.clone()), text));
        if let Some(reference) = reference {
            reply.content = serde_json::to_value(reference).map_err(Refusal::unavailable)?;
        }
        Ok(())
    }
}

pub(crate) fn describe() -> describe::RoleDescribe {
    describe::RoleDescribe::new(
        vec![describe::Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            OPS.iter().map(|s| (*s).into()).collect(),
            "alpha",
        )],
        env!("CARGO_PKG_VERSION"),
    )
    // `compaction`: the gateway runs the runner half of compaction-provider itself
    // (Setup, advance notices, views at a step boundary, rides, the ceiling, native
    // markers). It serves no run ops, run status or stream, so it has no run state or
    // ceiling wait to report; its ceiling refusal names window, size and cause.
    // `tag_checkpoint`: a Setup checkpoint anchors the conversation's numbering
    // (`admission::honour_setup_checkpoint`).
    .with_capabilities(vec![
        "transcript_reads".into(),
        "tags".into(),
        "delivery_order".into(),
        "send_status".into(),
        "steer".into(),
        "compaction".into(),
        "tag_checkpoint".into(),
    ])
    .with_delivery_order_modes(vec!["steer".into()])
    .with_session_capabilities_from("baseline")
    .with_max_bytes(DEFAULT_BYTES, MAX_BYTES)
}

fn object<'a>(
    value: &'a Value,
    known: &[&str],
) -> Result<&'a serde_json::Map<String, Value>, Refusal> {
    let object = value
        .as_object()
        .ok_or_else(|| Refusal::invalid("params"))?;
    if let Some(field) = object.keys().find(|key| !known.contains(&key.as_str())) {
        return Err(Refusal::invalid(field));
    }
    Ok(object)
}
fn object_params(value: &Value, known: &[&str]) -> Result<(), Refusal> {
    object(value, known).map(|_| ())
}
fn decode<T: for<'de> Deserialize<'de>>(value: &Value, known: &[&str]) -> Result<T, Refusal> {
    let fields = object(value, known)?;
    // Validate individual members so malformed values name their field, even
    // when serde's primitive-type error does not include a JSON path.
    for (field, member) in fields {
        let valid = match field.as_str() {
            "from_ordinal" | "limit" | "max_bytes" => {
                serde_json::from_value::<Option<u64>>(member.clone()).is_ok()
            }
            "lineage_id" | "after_mid" => {
                serde_json::from_value::<Option<String>>(member.clone()).is_ok()
            }
            "include_originals" => member.is_boolean(),
            "view" => serde_json::from_value::<Option<read::ReadView>>(member.clone()).is_ok(),
            "tag" => member.is_string(),
            "range" => serde_json::from_value::<Option<tags::CharRange>>(member.clone()).is_ok(),
            // Only `inline` and `descriptors`; null and every other value name `media`.
            "media" => matches!(
                serde_json::from_value::<read::MediaMode>(member.clone()),
                Ok(read::MediaMode::Inline | read::MediaMode::Descriptors)
            ),
            _ => false,
        };
        if !valid {
            return Err(Refusal::invalid(field));
        }
    }
    if known.contains(&"tag") && !fields.contains_key("tag") {
        return Err(Refusal::invalid("tag"));
    }
    serde_json::from_value(value.clone()).map_err(|_| Refusal::invalid("params"))
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    serde_json::to_vec(value).map_err(Refusal::unavailable)
}
