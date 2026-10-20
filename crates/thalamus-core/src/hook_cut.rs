//! Replace an old Claude Code transcript prefix with Magic Context's (MC's) view.
//! MC supplies the endpoint; this module only translates its coordinates. Persisting
//! a reply proves issue, not host installation or delivery to the model provider.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_store::{Migration, SqliteStore};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::mid::cc_step_state::{LineageActor, SourceMessage};

#[path = "hook_cut/contract.rs"]
pub mod contract;
#[path = "hook_cut/journal.rs"]
mod journal;
#[cfg(test)]
#[path = "hook_cut_step_tests.rs"]
mod tests;

pub use contract::{Endpoint, FrozenView, Range, StepAnswer, ViewRef};
pub use journal::{CutJournal, CutRecord, InstalledView};

pub const PROTOCOL_VERSION: u64 = 2;
pub const NAMESPACE: &str = "cc_hook_cut_step";
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    // A separate migration namespace keeps hook receipts out of immutable ingest
    // and the legacy message-identity (MID) store.
    statements:
        "CREATE TABLE cc_hook_cut_step (lineage_id TEXT PRIMARY KEY, record_json TEXT NOT NULL);",
}];

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookMessage {
    pub role: String,
    pub text: String,
    pub tool_use_ids: Vec<String>,
    pub tool_result_ids: Vec<String>,
    pub handle: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CutRequest {
    pub protocol_version: u64,
    pub session_id: String,
    pub agent_id: Option<String>,
    pub trigger: String,
    pub messages: Vec<HookMessage>,
}

/// Bytes from the last raw request accepted under the conversation actor, normalized
/// by the native codec. Aligning against MC's render or hook text instead would lose
/// the original signed-block positions needed to prove a safe endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub session_id: String,
    pub agent_id: Option<String>,
    pub lineage_id: String,
    pub messages: Vec<SourceMessage>,
    /// Previously installed synthetic head, excluded from source ingest and ordinals.
    pub prefix: Vec<Vec<u8>>,
    pub profile: String,
    pub profile_generation: String,
    pub provider_generation: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompactionCall {
    pub request_id: String,
    pub lineage_id: String,
    pub frontier: u64,
    pub last_applied_view: Option<ViewRef>,
    /// The role client owns status encoding and correlation to this request/lineage.
    /// Pass its geometry, pending drops, paging cursor and usage unchanged, so the
    /// hook cannot accidentally report different scheduling inputs from a wire turn.
    pub status: Value,
}

/// Transport-independent seam for compaction.step and immutable view
/// retrieval operations. The adapter must bind the same project/conversation as the actor.
#[async_trait]
pub trait CompactionSource: Send + Sync {
    async fn compaction_step(&self, call: &CompactionCall) -> Result<Vec<u8>, String>;
    async fn read_view(&self, _call: &CompactionCall, _view: &ViewRef) -> Result<String, String> {
        Err("immutable view retrieval unavailable".into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostText {
    pub role: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplacementReply {
    pub protocol_version: u64,
    pub receipt: String,
    pub view: ViewRef,
    pub endpoint: Endpoint,
    pub index: usize,
    pub kept_handles: Vec<String>,
    pub messages: Vec<HostText>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CutResponse {
    Replacement { replacement: ReplacementReply },
    Decline { decline: String },
}

impl CutResponse {
    pub fn decline(reason: impl Into<String>) -> Self {
        Self::Decline {
            decline: reason.into(),
        }
    }
}

/// When MC manages this conversation, a native summary would replace source history
/// without the issued hook record needed to retain immutable message identities.
/// Call this before admitting summary bytes as ingest; unmanaged summaries still forward.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SummaryRefusal {
    pub status: u16,
    pub retryable: bool,
    pub code: &'static str,
}

pub fn managed_summary_refusal(managed: bool, is_summary: bool) -> Option<SummaryRefusal> {
    (managed && is_summary).then_some(SummaryRefusal {
        status: 503,
        retryable: true,
        code: "managed_summary_requires_compaction_hook",
    })
}

/// The loopback `POST /thalamus/v1/compaction-cut` handler a transform serves. The
/// implementation resolves the conversation from the request's session and agent,
/// acquires the same lineage actor ordinary wire turns use, and answers with a
/// replacement or a decline; it never chooses a cut itself.
#[async_trait]
pub trait CutEndpoint: Send + Sync {
    async fn cut(&self, request: CutRequest) -> CutResponse;
}

pub struct CompactionCutService {
    pub journal: CutJournal,
    pub source: Arc<dyn CompactionSource>,
    pub timeout: Duration,
}

/// An already-applied asynchronous view's whole-prefix replacement. No provider
/// RPC is performed here: this operation only aligns the host's native history.
pub struct PreparedCut {
    pub request_id: String,
    pub compaction_id: String,
    pub version: u64,
    pub range: Range,
    pub head: String,
}

impl CutJournal {
    pub fn cut_prepared(
        &self,
        actor: &LineageActor<'_>,
        snapshot: &Snapshot,
        request: &CutRequest,
        cut: PreparedCut,
    ) -> CutResponse {
        match issue_prepared(self, actor, snapshot, request, cut) {
            Ok(reply) => CutResponse::Replacement { replacement: reply },
            Err(reason) => CutResponse::decline(reason),
        }
    }
}
fn issue_prepared(
    journal: &CutJournal,
    actor: &LineageActor<'_>,
    snapshot: &Snapshot,
    request: &CutRequest,
    cut: PreparedCut,
) -> Result<ReplacementReply, String> {
    if request.protocol_version != PROTOCOL_VERSION
        || !matches!(request.trigger.as_str(), "auto" | "manual" | "plugin")
    {
        return Err("unsupported protocol or trigger".into());
    }
    if snapshot.lineage_id != actor.lineage_id()
        || snapshot.session_id != request.session_id
        || snapshot.agent_id != request.agent_id
        || cut.request_id.is_empty()
        || cut.version == 0
        || cut.range.from != 0
        || cut.range.to == 0
    {
        return Err("native cut binding or range mismatch".into());
    }
    let sources = actor.sources().map_err(|e| e.to_string())?;
    if snapshot.messages.last().map(|s| s.ordinal) != sources.last().map(|s| s.ordinal) {
        return Err("stale native snapshot frontier".into());
    }
    let mut mids = HashSet::new();
    for source in &snapshot.messages {
        if !mids.insert(&source.mid) || !sources.contains(source) {
            return Err("snapshot lacks immutable source provenance".into());
        }
    }
    if snapshot
        .messages
        .windows(2)
        .any(|p| p[0].ordinal >= p[1].ordinal)
    {
        return Err("snapshot source order changed".into());
    }
    let through = cut.range.to.checked_sub(1).ok_or("empty cut")?;
    if actor
        .service()
        .map_err(|e| e.to_string())?
        .served_through_ordinal
        .is_none_or(|bound| through > bound)
    {
        return Err("native cut exceeds clean served watermark".into());
    }
    let source = sources
        .iter()
        .find(|s| s.ordinal == through)
        .ok_or("unknown native cut ordinal")?;
    let parts = native(&source.ingest)?.parts;
    let endpoint = Endpoint {
        message_id: source.mid.clone(),
        part_index: parts.checked_sub(1).ok_or("empty endpoint message")? as u64,
    };
    let fingerprint =
        digest(&serde_json::to_vec(&(snapshot, &request.messages)).map_err(|e| e.to_string())?);
    let previous = journal.load(actor)?;
    if !snapshot.prefix.is_empty() {
        let installed = previous
            .as_ref()
            .filter(|r| r.applied)
            .ok_or("unproven synthetic prefix")?;
        let prefix = format!(
            "[{}]",
            snapshot
                .prefix
                .iter()
                .map(|bytes| std::str::from_utf8(bytes).map_err(|e| e.to_string()))
                .collect::<Result<Vec<_>, _>>()?
                .join(",")
        );
        if host_text(&prefix)? != installed.reply.messages {
            return Err("synthetic prefix changed".into());
        }
    } else if previous.as_ref().is_some_and(|r| r.applied) {
        return Err("installed synthetic prefix missing".into());
    }
    if let Some(previous) = &previous {
        if !previous.applied {
            if previous.snapshot_digest == fingerprint {
                return Ok(previous.reply.clone());
            }
            return Err("issued native cut not yet reconciled".into());
        }
        if previous.reply.view.version >= cut.version {
            return Err("native cut already installed or stale".into());
        }
    }
    let index = exact_index(snapshot, &request.messages, &endpoint)?;
    let messages = host_text(&cut.head)?;
    let hash = digest(cut.head.as_bytes());
    let view = ViewRef {
        view_id: format!("async:{}:{}:{hash}", cut.compaction_id, cut.version),
        version: cut.version,
        byte_length: cut.head.len() as u64,
        sha256: hash,
    };
    let reply = ReplacementReply {
        protocol_version: PROTOCOL_VERSION,
        receipt: format!(
            "cc-cut-{}",
            digest(
                &serde_json::to_vec(&(&snapshot.lineage_id, &fingerprint, &view))
                    .map_err(|e| e.to_string())?
            )
        ),
        view: view.clone(),
        endpoint,
        index,
        kept_handles: request.messages[index..]
            .iter()
            .map(|m| m.handle.clone())
            .collect(),
        messages,
    };
    let kept_start = index
        .checked_sub(snapshot.prefix.len())
        .ok_or("native prefix index mismatch")?;
    journal.issue(
        actor,
        CutRecord {
            request_id: cut.request_id,
            snapshot_digest: fingerprint,
            reply: reply.clone(),
            wire: cut.head.clone(),
            head: cut.head,
            head_ref: view,
            range: cut.range,
            compaction_id: cut.compaction_id,
            kept: snapshot.messages[kept_start..].to_vec(),
            applied: false,
        },
    )?;
    Ok(reply)
}

impl CompactionCutService {
    /// The caller resolves loopback/session/project/agent binding, obtains the ledger
    /// actor, and loads its last admitted snapshot before entering this method. Keeping
    /// the actor borrowed across the RPC prevents a wire turn racing the issued cut.
    pub async fn cut(
        &self,
        actor: &LineageActor<'_>,
        snapshot: &Snapshot,
        request: &CutRequest,
        call: &CompactionCall,
    ) -> CutResponse {
        match self.try_cut(actor, snapshot, request, call).await {
            Ok(reply) => reply,
            Err(reason) => CutResponse::decline(reason),
        }
    }

    async fn try_cut(
        &self,
        actor: &LineageActor<'_>,
        snapshot: &Snapshot,
        request: &CutRequest,
        call: &CompactionCall,
    ) -> Result<CutResponse, String> {
        if request.protocol_version != PROTOCOL_VERSION
            || !matches!(request.trigger.as_str(), "auto" | "manual" | "plugin")
        {
            return Err("unsupported protocol or trigger".into());
        }
        if snapshot.lineage_id != actor.lineage_id()
            || call.lineage_id != snapshot.lineage_id
            || call.request_id.is_empty()
            || snapshot.session_id != request.session_id
            || snapshot.agent_id != request.agent_id
            || snapshot.messages.last().map(|m| m.ordinal) != Some(call.frontier)
        {
            return Err("conversation or frontier mismatch".into());
        }
        let sources = actor.sources().map_err(|e| e.to_string())?;
        if actor
            .next_ordinal()
            .map_err(|e| e.to_string())?
            .checked_sub(1)
            != Some(call.frontier)
        {
            return Err("stale snapshot frontier".into());
        }
        let mut mids = HashSet::new();
        for message in &snapshot.messages {
            if !mids.insert(&message.mid) || !sources.contains(message) {
                return Err("snapshot lacks immutable source provenance".into());
            }
        }
        if snapshot
            .messages
            .windows(2)
            .any(|m| m[0].ordinal >= m[1].ordinal)
        {
            return Err("snapshot source order changed".into());
        }
        let fingerprint =
            digest(&serde_json::to_vec(&(snapshot, &request.messages)).map_err(|e| e.to_string())?);
        let previous = self.journal.load(actor)?;
        if !snapshot.prefix.is_empty() {
            let installed = previous
                .as_ref()
                .filter(|r| r.applied)
                .ok_or("unproven synthetic prefix")?;
            let prefix = format!(
                "[{}]",
                snapshot
                    .prefix
                    .iter()
                    .map(|b| std::str::from_utf8(b).map_err(|e| e.to_string()))
                    .collect::<Result<Vec<_>, _>>()?
                    .join(",")
            );
            if host_text(&prefix)? != installed.reply.messages {
                return Err("synthetic prefix changed".into());
            }
        } else if previous.as_ref().is_some_and(|r| r.applied) {
            return Err("installed synthetic prefix missing".into());
        }
        if let Some(record) = &previous {
            if !record.applied {
                if record.snapshot_digest == fingerprint {
                    return Ok(CutResponse::Replacement {
                        replacement: record.reply.clone(),
                    });
                }
                return Err("issued view not yet reconciled".into());
            }
            if record.request_id == call.request_id {
                return Err("view already applied".into());
            }
            if call.last_applied_view.as_ref() != Some(&record.reply.view) {
                return Err("last applied view mismatch".into());
            }
        }
        let bytes = tokio::time::timeout(self.timeout, self.source.compaction_step(call))
            .await
            .map_err(|_| "compaction.step timeout".to_string())??;
        let answer = contract::parse_answer(&bytes, &call.request_id)?;
        let StepAnswer::CompactionMessage {
            compaction,
            coverage,
            ..
        } = answer
        else {
            return Ok(CutResponse::decline("no exact replacement"));
        };
        let view = compaction.raw_view.ok_or("missing frozen native view")?;
        contract::validate_view(&view, &compaction.version, &coverage, snapshot)?;
        if previous
            .as_ref()
            .is_some_and(|r| view.view.version <= r.reply.view.version)
            || call
                .last_applied_view
                .as_ref()
                .is_some_and(|v| view.view.version <= v.version)
        {
            return Err("stale replacement version".into());
        }
        let wire = self.resolve(call, &view.view, &view.payload).await?;
        let head_ref = view
            .cut_replacement_ref
            .as_ref()
            .ok_or("missing hook head reference")?;
        let head = if head_ref == &view.view {
            wire.clone()
        } else {
            tokio::time::timeout(self.timeout, self.source.read_view(call, head_ref))
                .await
                .map_err(|_| "head retrieval timeout".to_string())??
        };
        contract::check_bytes(head_ref, head.as_bytes())?;
        let index = exact_index(snapshot, &request.messages, &view.endpoint)?;
        let kept_start = index - snapshot.prefix.len();
        validate_retained(snapshot, &request.messages, index, &view)?;
        let messages = host_text(&head)?;
        let receipt = format!(
            "cc-cut-{}",
            digest(
                &serde_json::to_vec(&(&snapshot.lineage_id, &fingerprint, &view))
                    .map_err(|e| e.to_string())?
            )
        );
        let reply = ReplacementReply {
            protocol_version: PROTOCOL_VERSION,
            receipt,
            view: view.view.clone(),
            endpoint: view.endpoint,
            index,
            kept_handles: request.messages[index..]
                .iter()
                .map(|m| m.handle.clone())
                .collect(),
            messages,
        };
        // Store `wire` (the full provider range view) separately from `head` (the
        // hook's synthetic prefix). Rebuilding either from host text would lose
        // the agreed range and exact signed-block JSON bytes.
        self.journal.issue(
            actor,
            CutRecord {
                request_id: call.request_id.clone(),
                snapshot_digest: fingerprint,
                reply: reply.clone(),
                wire,
                head,
                head_ref: head_ref.clone(),
                range: compaction.range,
                compaction_id: compaction.compaction_id,
                kept: snapshot.messages[kept_start..].to_vec(),
                applied: false,
            },
        )?;
        Ok(CutResponse::Replacement { replacement: reply })
    }

    async fn resolve(
        &self,
        call: &CompactionCall,
        view: &ViewRef,
        payload: &contract::RawPayload,
    ) -> Result<String, String> {
        let bytes = match payload {
            contract::RawPayload::Inline { bytes } => bytes.clone(),
            contract::RawPayload::Reference { view: reference } => {
                if reference != view {
                    return Err("payload reference mismatch".into());
                }
                tokio::time::timeout(self.timeout, self.source.read_view(call, view))
                    .await
                    .map_err(|_| "view retrieval timeout".to_string())??
            }
        };
        contract::check_bytes(view, bytes.as_bytes())?;
        let _: Vec<Value> = serde_json::from_str(&bytes).map_err(|e| e.to_string())?;
        Ok(bytes)
    }
}

fn host_text(head: &str) -> Result<Vec<HostText>, String> {
    let messages: Vec<Value> = serde_json::from_str(head).map_err(|e| e.to_string())?;
    if messages.is_empty() {
        return Err("empty hook replacement".into());
    }
    messages
        .into_iter()
        .map(|m| {
            let obj = m
                .as_object()
                .ok_or("replacement message is not an object")?;
            if obj.len() != 2 {
                return Err("hook cannot represent replacement message metadata".into());
            }
            let role = m["role"].as_str().ok_or("missing role")?;
            if !matches!(role, "user" | "assistant") {
                return Err("unsupported replacement role".into());
            }
            let text = if let Some(text) = m["content"].as_str() {
                text.to_string()
            } else {
                let blocks = m["content"]
                    .as_array()
                    .ok_or("unsupported replacement content")?;
                if blocks.len() != 1
                    || blocks[0].as_object().is_none_or(|b| b.len() != 2)
                    || blocks[0]["type"] != "text"
                {
                    return Err("hook replacement must be plain synthetic text".into());
                }
                blocks[0]["text"]
                    .as_str()
                    .ok_or("missing replacement text")?
                    .to_string()
            };
            Ok(HostText {
                role: role.into(),
                text,
            })
        })
        .collect()
}

#[derive(Debug)]
struct NativeMessage {
    role: String,
    text: String,
    calls: Vec<String>,
    results: Vec<String>,
    parts: usize,
    signed: bool,
}

fn native(bytes: &[u8]) -> Result<NativeMessage, String> {
    let m: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let role = m["role"].as_str().ok_or("missing native role")?.to_string();
    let mut message = NativeMessage {
        role,
        text: String::new(),
        calls: vec![],
        results: vec![],
        parts: 1,
        signed: false,
    };
    if let Some(text) = m["content"].as_str() {
        message.text = text.into();
        return Ok(message);
    }
    let blocks = m["content"].as_array().ok_or("invalid native content")?;
    message.parts = blocks.len();
    for block in blocks {
        match block["type"].as_str() {
            Some("text") => message
                .text
                .push_str(block["text"].as_str().ok_or("invalid text")?),
            Some("tool_use") => message
                .calls
                .push(block["id"].as_str().ok_or("invalid tool call")?.into()),
            Some("tool_result") => message.results.push(
                block["tool_use_id"]
                    .as_str()
                    .ok_or("invalid tool result")?
                    .into(),
            ),
            Some("thinking" | "redacted_thinking") => message.signed = true,
            _ => return Err("unrepresentable native content".into()),
        }
    }
    Ok(message)
}

/// Whole-message-only translation is deliberately strict. A repeated text/tool match,
/// missing engine handle or partial native group is not enough evidence to erase history.
///
/// The hook's transcript may run past the admitted snapshot: at compaction it normally
/// ends with the latest assistant reply (and sometimes that reply's tool results),
/// which no provider request has carried yet. Those trailing entries are kept verbatim
/// as tail with their engine handles. Everything the snapshot holds must align by
/// position, and everything up to the endpoint must align uniquely, because that is
/// what the cut removes. An endpoint the snapshot does not hold declines.
fn exact_index(
    snapshot: &Snapshot,
    hook: &[HookMessage],
    endpoint: &Endpoint,
) -> Result<usize, String> {
    let end = snapshot
        .messages
        .iter()
        .position(|m| m.mid == endpoint.message_id)
        .ok_or("unknown endpoint")?
        + snapshot.prefix.len();
    let natives: Vec<_> = snapshot
        .prefix
        .iter()
        .map(|m| native(m))
        .chain(snapshot.messages.iter().map(|m| native(&m.ingest)))
        .collect::<Result<_, _>>()?;
    if endpoint.part_index.checked_add(1) != Some(natives[end].parts as u64) {
        return Err("partial message endpoint".into());
    }
    if hook.len() < natives.len() {
        return Err("partial hook message group".into());
    }
    let mut handles = HashSet::new();
    if hook
        .iter()
        .any(|h| h.handle.is_empty() || !handles.insert(&h.handle))
    {
        return Err("ambiguous transcript alignment".into());
    }
    for (position, (h, n)) in hook.iter().zip(&natives).enumerate() {
        if !matches_native(h, n)
            || (position <= end
                && natives
                    .iter()
                    .filter(|other| matches_native(h, other))
                    .count()
                    != 1)
        {
            return Err("ambiguous transcript alignment".into());
        }
    }
    let mut open = HashSet::new();
    for n in &natives[..=end] {
        for call in &n.calls {
            if !open.insert(call) {
                return Err("duplicate tool call".into());
            }
        }
        for result in &n.results {
            if !open.remove(result) {
                return Err("unpaired tool result".into());
            }
        }
    }
    if !open.is_empty() {
        return Err("mid tool arc endpoint".into());
    }
    // Thinking and the following tool exchange/text belong to one assistant run. A
    // message edge alone cannot prove that a signed run has finished.
    if (natives[end].signed && natives[end].text.is_empty())
        || (natives[end].role == "user" && !natives[end].results.is_empty())
    {
        return Err("mid signed/tool run endpoint".into());
    }
    let index = end + 1;
    // The retained tail, including entries past the snapshot, must not answer a tool
    // call the cut removes.
    if hook[index..]
        .iter()
        .flat_map(|h| &h.tool_result_ids)
        .any(|id| !hook[index..].iter().any(|h| h.tool_use_ids.contains(id)))
    {
        return Err("retained tail crosses tool arc".into());
    }
    Ok(index)
}

fn matches_native(h: &HookMessage, n: &NativeMessage) -> bool {
    h.role == n.role
        && h.text == n.text
        && h.tool_use_ids == n.calls
        && h.tool_result_ids == n.results
}

fn validate_retained(
    snapshot: &Snapshot,
    hook: &[HookMessage],
    index: usize,
    view: &FrozenView,
) -> Result<(), String> {
    let expected: Vec<_> = snapshot.messages[index - snapshot.prefix.len()..]
        .iter()
        .zip(&hook[index..])
        .map(|(m, h)| {
            let parts = native(&m.ingest)?.parts;
            Ok((0..parts)
                .map(|part_index| contract::RetainedPart {
                    endpoint: Endpoint {
                        message_id: m.mid.clone(),
                        part_index: part_index as u64,
                    },
                    engine_handle: h.handle.clone(),
                })
                .collect::<Vec<_>>())
        })
        .collect::<Result<_, String>>()?;
    if view.retained_tail.as_ref() != Some(&expected.into_iter().flatten().collect()) {
        return Err("retained native part/handle mismatch".into());
    }
    Ok(())
}
