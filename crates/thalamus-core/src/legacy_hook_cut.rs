//! Legacy fold-boundary hook cuts and their durable MID migration chain.
//!
//! These records and APIs remain readable for existing MID stores. The module's
//! Claude Code step lane serves new compaction requests through [`crate::hook_cut`],
//! which installs an exact frozen replacement instead of choosing a fold-boundary cut.
//!
//! Claude Code keeps its own copy of the conversation and compacts it at its own
//! threshold. A Thalamus-owned Claude Code plugin intercepts that compaction with the
//! `session.compact` function hook and asks this gateway where to cut, instead of letting
//! Claude Code summarise. The gateway answers with a position in the hook's message list
//! at or before Magic Context's fold boundary, so nothing is dropped that Magic Context
//! does not already hold in a served compartment. The hook then returns one plain-text
//! boundary message followed by every message from the cut onward, and that array is what
//! Claude Code sends on every later turn.
//!
//! Three things live here:
//!
//! - The durable cut record ([`CutRecord`]), stored under its own migration namespace so a
//!   binary that predates it ignores it instead of refusing the store. A record is
//!   `issued` when the gateway answers a cut and `applied` once a request arrives that
//!   carries the boundary and the expected kept tail. The MID store consults it when it
//!   resolves a pass (see `MidStore::resolve_and_assign_fps_cut_aware`).
//! - The alignment between the gateway's view of the conversation (the last pass's wire
//!   messages, each with its MID ordinal) and the hook's view (Claude Code's transcript
//!   entries), matched by tool_use / tool_result ids and exact text.
//! - The endpoint logic ([`CompactionCutService`]) that ties them to Magic Context's fold
//!   boundary through the transport-neutral [`FoldBoundarySource`] trait.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use cortexkit_store::Migration;
use rusqlite::{params, Connection};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::mid::assign::mid_for_ordinal;
use crate::MidStore;

/// The migration namespace for cut records.
///
/// A namespace of its own rather than a new version of the MID chain: a binary refuses a
/// MID schema newer than it knows, so adding a MID version would make rolling back to the
/// previous binary fail to open the store at all. Unknown namespaces are ignored by older
/// binaries, which then simply never strip a boundary.
pub const HOOK_CUT_NAMESPACE: &str = "hook_cut";

pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        CREATE TABLE hook_cut_record (
            conversation_key        TEXT NOT NULL,
            cut_seq                 INTEGER NOT NULL,
            state                   TEXT NOT NULL,
            boundary_text           TEXT NOT NULL,
            folded_through_ordinal  INTEGER NOT NULL,
            kept_start_index        INTEGER NOT NULL,
            kept_start_ordinal      INTEGER NOT NULL,
            row_version             INTEGER NOT NULL,
            created_at_ms           INTEGER NOT NULL,
            updated_at_ms           INTEGER NOT NULL,
            PRIMARY KEY (conversation_key, cut_seq)
        );
    ",
}];

/// The highest `hook_cut` migration version this build applies.
pub fn highest_migration_version() -> u32 {
    MIGRATIONS.iter().map(|m| m.version).max().unwrap_or(0)
}

/// Where a cut is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutState {
    /// The gateway answered the hook with this cut; no request carrying it has arrived.
    Issued,
    /// A request arrived carrying the boundary and the kept tail, and the pins were
    /// re-based onto the post-cut array.
    Applied,
}

impl CutState {
    fn as_str(self) -> &'static str {
        match self {
            CutState::Issued => "issued",
            CutState::Applied => "applied",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "issued" => Some(CutState::Issued),
            "applied" => Some(CutState::Applied),
            _ => None,
        }
    }
}

/// One cut, as recorded for a conversation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CutRecord {
    /// Increases by one per cut issued for the key; the newest record has the highest.
    pub cut_seq: u64,
    pub state: CutState,
    /// The exact text of the boundary message the gateway told the hook to put first.
    /// These bytes are how a later request is recognised as carrying this cut.
    pub boundary_text: String,
    /// The ordinal of the last message the cut removed. Its MID is sent to Magic Context
    /// as `folded_through` on every pass after the cut.
    pub folded_through_ordinal: u64,
    /// The position in the pinned array (as of the cut) where the kept tail starts.
    pub kept_start_index: usize,
    /// The ordinal pinned at `kept_start_index` when the cut was issued. Checked again at
    /// application, so a pass that rewrote the pins in between cannot be mistaken for the
    /// array the cut was computed against.
    pub kept_start_ordinal: u64,
    /// Magic Context's pass row version that served the boundary the cut was taken from.
    pub row_version: u64,
}

impl CutRecord {
    /// The MID sent to Magic Context as `folded_through`.
    pub fn folded_through_mid(&self) -> String {
        mid_for_ordinal(self.folded_through_ordinal)
    }
}

/// The boundary message text for a cut.
///
/// Plain text, because a hook cannot attach metadata to a message. It names the cut and
/// the last message folded, which also makes every cut's text distinct: the text is the
/// only thing that identifies a request as carrying this particular cut. The model never
/// reads it, since Magic Context's rendered array replaces everything before the kept tail.
pub fn boundary_text(cut_seq: u64, folded_through_mid: &str) -> String {
    format!(
        "[Thalamus compaction cut {cut_seq}] The conversation before this point, through \
         message {folded_through_mid}, is held in Magic Context's history and is not repeated here."
    )
}

pub(crate) fn load_records(conn: &Connection, key: &str) -> rusqlite::Result<Vec<CutRecord>> {
    let mut statement = conn.prepare(
        "SELECT cut_seq, state, boundary_text, folded_through_ordinal, kept_start_index, \
                kept_start_ordinal, row_version \
         FROM hook_cut_record WHERE conversation_key = ?1 ORDER BY cut_seq ASC",
    )?;
    let rows = statement.query_map(params![key], |row| {
        let state: String = row.get(1)?;
        let state = CutState::parse(&state).ok_or_else(|| {
            rusqlite::Error::FromSqlConversionFailure(
                1,
                rusqlite::types::Type::Text,
                Box::new(std::io::Error::other(format!(
                    "unknown cut state {state:?}"
                ))),
            )
        })?;
        Ok(CutRecord {
            cut_seq: row.get::<_, i64>(0)? as u64,
            state,
            boundary_text: row.get(2)?,
            folded_through_ordinal: row.get::<_, i64>(3)? as u64,
            kept_start_index: row.get::<_, i64>(4)? as usize,
            kept_start_ordinal: row.get::<_, i64>(5)? as u64,
            row_version: row.get::<_, i64>(6)? as u64,
        })
    })?;
    rows.collect()
}

/// Record a newly issued cut, replacing any earlier cut that was issued and never applied.
///
/// Applied records stay: until the new cut is applied, requests still carry the previous
/// boundary and must keep having it stripped.
pub(crate) fn insert_issued(
    conn: &Connection,
    key: &str,
    record: &CutRecord,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM hook_cut_record WHERE conversation_key = ?1 AND state = 'issued'",
        params![key],
    )?;
    conn.execute(
        "INSERT INTO hook_cut_record (conversation_key, cut_seq, state, boundary_text, \
            folded_through_ordinal, kept_start_index, kept_start_ordinal, row_version, \
            created_at_ms, updated_at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
        params![
            key,
            record.cut_seq as i64,
            record.state.as_str(),
            record.boundary_text,
            record.folded_through_ordinal as i64,
            record.kept_start_index as i64,
            record.kept_start_ordinal as i64,
            record.row_version as i64,
            now_ms,
        ],
    )?;
    Ok(())
}

/// Mark a cut applied and retire every older record, which no request can carry again.
pub(crate) fn mark_applied(
    conn: &Connection,
    key: &str,
    cut_seq: u64,
    now_ms: i64,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE hook_cut_record SET state = 'applied', updated_at_ms = ?3 \
         WHERE conversation_key = ?1 AND cut_seq = ?2",
        params![key, cut_seq as i64, now_ms],
    )?;
    conn.execute(
        "DELETE FROM hook_cut_record WHERE conversation_key = ?1 AND cut_seq < ?2",
        params![key, cut_seq as i64],
    )?;
    Ok(())
}

/// What a pass's first message means for the cut records of its conversation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LeadingCut {
    /// The first message is not a boundary this key knows: resolve as usual.
    None,
    /// The first message is the boundary of the newest, still-issued cut: try to apply it.
    ApplyIssued(CutRecord),
    /// The first message is the boundary of the cut in force: strip it and continue.
    Applied(CutRecord),
}

/// Classify a pass by its first message's exact text against the key's records.
///
/// A stale `issued` record (one the hook was given but whose array never arrived, for
/// instance because Claude Code discarded the compaction) is harmless: it is consulted
/// only when a request's first message is byte-identical to its boundary text, which only
/// a Claude Code that installed that cut sends. Any other request resolves exactly as if
/// the record did not exist, and the applied cut before it, if any, keeps governing.
pub(crate) fn classify_leading(records: &[CutRecord], leading_text: Option<&str>) -> LeadingCut {
    let Some(text) = leading_text else {
        return LeadingCut::None;
    };
    if let Some(newest) = records.last() {
        if newest.state == CutState::Issued && newest.boundary_text == text {
            return LeadingCut::ApplyIssued(newest.clone());
        }
    }
    match records.iter().rev().find(|r| r.state == CutState::Applied) {
        Some(applied) if applied.boundary_text == text => LeadingCut::Applied(applied.clone()),
        _ => LeadingCut::None,
    }
}

/// The role of a wire message, reduced to what alignment needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlignRole {
    /// A user message, including one that only carries tool results.
    User,
    Assistant,
    /// A system-role message Claude Code injects into the array. The hook's transcript
    /// has no counterpart, so these never align.
    System,
}

/// One wire message of a pass, as the cut endpoint needs to see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireAlign {
    pub ordinal: u64,
    pub role: AlignRole,
    /// Digests of each text block's exact text, and of all text blocks joined, so a
    /// transcript entry whose text is one block, or the whole message, both align.
    pub text_digests: Vec<String>,
    pub tool_use_ids: Vec<String>,
    pub tool_result_ids: Vec<String>,
}

impl WireAlign {
    /// Build an entry from a message's role, its text blocks in order, and its tool ids.
    pub fn new(
        ordinal: u64,
        role: AlignRole,
        texts: &[&str],
        tool_use_ids: Vec<String>,
        tool_result_ids: Vec<String>,
    ) -> Self {
        let mut text_digests: Vec<String> = texts
            .iter()
            .filter(|t| !t.is_empty())
            .map(|t| text_digest(t))
            .collect();
        // Claude Code's transcript joins a message's text blocks; the separator is not
        // specified, so both plausible joins are recorded. With one block these equal the
        // block's own digest and add nothing.
        if texts.len() > 1 {
            text_digests.push(text_digest(&texts.join("\n")));
            text_digests.push(text_digest(&texts.concat()));
        }
        text_digests.sort();
        text_digests.dedup();
        Self {
            ordinal,
            role,
            text_digests,
            tool_use_ids,
            tool_result_ids,
        }
    }
}

/// A short digest of exact text: holding digests instead of text keeps the per-pass
/// record small, and equality of 128-bit prefixes is as good as equality of text here.
pub fn text_digest(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    let mut out = String::with_capacity(32);
    for byte in &digest[..16] {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// The last resolved pass of one conversation key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassAlignment {
    /// The project root the pass carried, used to bind the fold-boundary call the same
    /// way the transform call was bound.
    pub project_root: Option<String>,
    /// The messages sent to Magic Context, in order, with the boundary already removed.
    pub messages: Vec<WireAlign>,
}

/// How many conversation keys keep their last pass in memory.
const MAX_ALIGNMENTS: usize = 512;

/// The last pass of each recently active conversation key, in memory.
///
/// Not durable: after a restart the first compaction finds nothing and declines, Claude
/// Code keeps its whole history, and the next turn records a pass the following
/// compaction can use. The pins are durable, and the cut endpoint checks this record
/// against them before trusting it.
#[derive(Clone, Default)]
pub struct WireAlignments {
    inner: Arc<Mutex<AlignmentMap>>,
}

#[derive(Default)]
struct AlignmentMap {
    tick: u64,
    entries: HashMap<String, (u64, Arc<PassAlignment>)>,
}

impl WireAlignments {
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the key's last pass.
    pub fn record(&self, key: &str, pass: PassAlignment) {
        let Ok(mut map) = self.inner.lock() else {
            return;
        };
        map.tick += 1;
        let tick = map.tick;
        map.entries.insert(key.to_string(), (tick, Arc::new(pass)));
        if map.entries.len() > MAX_ALIGNMENTS {
            if let Some(oldest) = map
                .entries
                .iter()
                .min_by_key(|(_, (tick, _))| *tick)
                .map(|(key, _)| key.clone())
            {
                map.entries.remove(&oldest);
            }
        }
    }

    /// The key's last pass, if one is held.
    pub fn get(&self, key: &str) -> Option<Arc<PassAlignment>> {
        self.inner
            .lock()
            .ok()
            .and_then(|map| map.entries.get(key).map(|(_, pass)| Arc::clone(pass)))
    }
}

/// The hook's request to the cut endpoint.
#[derive(Debug, Clone, Deserialize)]
pub struct CutRequest {
    pub session_id: String,
    #[serde(default)]
    pub agent_id: Option<String>,
    pub trigger: String,
    pub messages: Vec<HookMessage>,
}

/// One transcript entry as the hook derives it from Claude Code's message list.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HookMessage {
    pub role: String,
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub tool_use_ids: Vec<String>,
    #[serde(default)]
    pub tool_result_ids: Vec<String>,
}

/// The endpoint's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CutResponse {
    /// Keep the hook's messages from `index` onward behind a boundary with this text.
    Cut { index: usize, boundary_text: String },
    /// Do not cut; the hook declines the compaction and Claude Code keeps its history.
    Decline(String),
}

impl CutResponse {
    fn decline(reason: impl Into<String>) -> Self {
        CutResponse::Decline(reason.into())
    }

    /// The JSON body the hook reads.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            CutResponse::Cut {
                index,
                boundary_text,
            } => serde_json::json!({ "cut": { "index": index, "boundary_text": boundary_text } }),
            CutResponse::Decline(reason) => serde_json::json!({ "decline": reason }),
        }
    }
}

/// Magic Context's answer to `session.fold_boundary`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FoldBoundary {
    /// Compartments already served cover everything through `served_mid`.
    Served {
        served_mid: String,
        row_version: u64,
    },
    /// The session is known but nothing has been served from compartments yet.
    NothingServed { row_version: u64 },
    /// Magic Context holds no state for this session.
    UnknownSession,
}

/// Read a `session.fold_boundary` response body.
///
/// The three states are disjoint by contract, and a body that breaks that is refused
/// rather than interpreted: a boundary read wrongly is a cut taken in the wrong place.
pub fn parse_fold_boundary(body: &[u8]) -> Result<FoldBoundary, String> {
    #[derive(Deserialize)]
    struct Wire {
        #[serde(default)]
        state: Option<String>,
        #[serde(default)]
        served_mid: Option<String>,
        #[serde(default)]
        row_version: Option<u64>,
        #[serde(default)]
        error: Option<WireError>,
    }
    #[derive(Deserialize)]
    struct WireError {
        #[serde(default)]
        code: String,
        #[serde(default)]
        message: String,
    }
    let wire: Wire = serde_json::from_slice(body)
        .map_err(|e| format!("fold boundary response is not valid JSON: {e}"))?;
    if let Some(error) = wire.error {
        return Err(format!("{}: {}", error.code, error.message));
    }
    let row_version = wire
        .row_version
        .ok_or_else(|| "fold boundary response has no row_version".to_string())?;
    match (wire.state.as_deref(), wire.served_mid) {
        (Some("served"), Some(served_mid)) if !served_mid.is_empty() => Ok(FoldBoundary::Served {
            served_mid,
            row_version,
        }),
        (Some("nothing_served"), None) => Ok(FoldBoundary::NothingServed { row_version }),
        (Some("unknown_session"), None) if row_version == 0 => Ok(FoldBoundary::UnknownSession),
        (state, served_mid) => Err(format!(
            "fold boundary response breaks its contract: state {state:?}, served_mid {served_mid:?}, row_version {row_version}"
        )),
    }
}

/// The request body for `session.fold_boundary`.
pub fn fold_boundary_request(conversation_key: &str) -> serde_json::Value {
    serde_json::json!({ "method": "session.fold_boundary", "session_id": conversation_key })
}

/// Where Magic Context's fold boundary comes from. Implemented by the module over the
/// daemon route the transform uses; this crate stays free of the wire transport.
#[async_trait]
pub trait FoldBoundarySource: Send + Sync {
    /// Ask for the fold boundary of `conversation_key`, the exact session id the
    /// transform request for that conversation carries.
    async fn fold_boundary(
        &self,
        conversation_key: &str,
        project_root: Option<&str>,
    ) -> Result<FoldBoundary, String>;
}

/// A chosen cut: the hook index the kept tail starts at, and the wire index it maps to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CutPlan {
    pub hook_index: usize,
    pub kept_wire_index: usize,
}

fn role_matches(hook_role: &str, wire: AlignRole) -> bool {
    match hook_role {
        "user" => wire == AlignRole::User,
        "assistant" => wire == AlignRole::Assistant,
        _ => false,
    }
}

/// Map each hook message to the wire message it is part of, or `None`.
///
/// Monotonic: several transcript entries can make up one wire message (a thinking entry
/// and a text entry of one assistant turn, for instance), so a match may land on the same
/// wire message as the previous one but never on an earlier one. Tool ids are the strong
/// anchor; text is matched exactly and only against a message of the same role. An entry
/// with neither (a thinking-only assistant entry) stays unmapped.
pub fn align(hook: &[HookMessage], wire: &[WireAlign]) -> Vec<Option<usize>> {
    let mut floor = 0usize;
    let mut mapped = Vec::with_capacity(hook.len());
    for message in hook {
        let found = if !message.tool_use_ids.is_empty() {
            (floor..wire.len()).find(|&w| {
                message
                    .tool_use_ids
                    .iter()
                    .all(|id| wire[w].tool_use_ids.contains(id))
            })
        } else if !message.tool_result_ids.is_empty() {
            (floor..wire.len()).find(|&w| {
                message
                    .tool_result_ids
                    .iter()
                    .all(|id| wire[w].tool_result_ids.contains(id))
            })
        } else if !message.text.is_empty() {
            let digest = text_digest(&message.text);
            (floor..wire.len()).find(|&w| {
                role_matches(&message.role, wire[w].role) && wire[w].text_digests.contains(&digest)
            })
        } else {
            None
        };
        if let Some(w) = found {
            floor = w;
        }
        mapped.push(found);
    }
    mapped
}

/// Choose the latest clean cut whose kept tail contains every unfolded message.
///
/// `served_index` is the wire position of Magic Context's `served_mid`: wire messages at
/// or before it are folded. A cut point is clean when the kept tail starts at an assistant
/// message whose previous entry is a plain user prompt, so no tool call is separated from
/// its result and the boundary is the only user turn before the tail. The cut may land
/// earlier than the boundary, keeping folded messages raw; it never lands later.
pub fn select_cut(
    hook: &[HookMessage],
    wire: &[WireAlign],
    served_index: usize,
) -> Result<CutPlan, String> {
    let mapped = align(hook, wire);
    if mapped.iter().all(Option::is_none) {
        return Err("no hook message aligns with the last pass".to_string());
    }
    for h in (1..hook.len()).rev() {
        let previous = &hook[h - 1];
        if hook[h].role != "assistant"
            || previous.role != "user"
            || !previous.tool_result_ids.is_empty()
        {
            continue;
        }
        // The kept tail's first anchored entry fixes where it starts on the wire. Entries
        // before it must be parts of that same assistant message.
        let Some(first_anchor) = (h..hook.len()).find(|&i| mapped[i].is_some()) else {
            continue;
        };
        if hook[h..first_anchor].iter().any(|m| m.role != "assistant") {
            continue;
        }
        let Some(k) = mapped[first_anchor] else {
            continue;
        };
        if wire[k].role != AlignRole::Assistant || k == 0 {
            continue;
        }
        // Everything removed must already be folded.
        if k - 1 > served_index {
            continue;
        }
        if kept_tail_is_whole(hook, wire, &mapped, h, k) {
            return Ok(CutPlan {
                hook_index: h,
                kept_wire_index: k,
            });
        }
    }
    Err("no clean cut point at or before the fold boundary".to_string())
}

/// Whether the hook tail from `h` and the wire tail from `k` describe the same messages.
///
/// Checked rather than assumed, because a text match can land on the wrong message: every
/// wire message in the tail must be accounted for by a kept entry (system-role messages
/// excepted, the transcript has none), no removed entry may align inside the tail, and
/// every tool result kept must have its call kept too.
fn kept_tail_is_whole(
    hook: &[HookMessage],
    wire: &[WireAlign],
    mapped: &[Option<usize>],
    h: usize,
    k: usize,
) -> bool {
    if mapped[..h].iter().flatten().any(|&w| w >= k) {
        return false;
    }
    let covered: std::collections::HashSet<usize> = mapped[h..].iter().flatten().copied().collect();
    if (k..wire.len()).any(|w| wire[w].role != AlignRole::System && !covered.contains(&w)) {
        return false;
    }
    let wire_calls: std::collections::HashSet<&str> = wire[k..]
        .iter()
        .flat_map(|m| m.tool_use_ids.iter().map(String::as_str))
        .collect();
    if wire[k..]
        .iter()
        .flat_map(|m| m.tool_result_ids.iter())
        .any(|id| !wire_calls.contains(id.as_str()))
    {
        return false;
    }
    let hook_calls: std::collections::HashSet<&str> = hook[h..]
        .iter()
        .flat_map(|m| m.tool_use_ids.iter().map(String::as_str))
        .collect();
    !hook[h..]
        .iter()
        .flat_map(|m| m.tool_result_ids.iter())
        .any(|id| !hook_calls.contains(id.as_str()))
}

/// What the cut endpoint needs to record a cut, checked again inside the store transaction.
#[derive(Debug, Clone)]
pub struct IssueCut {
    /// The pinned ordinals the cut was computed against, in order.
    pub expected_ordinals: Vec<u64>,
    pub kept_start_index: usize,
    pub row_version: u64,
}

/// Serves the loopback cut endpoint: resolves the conversation, asks Magic Context for its
/// fold boundary, chooses the cut, and records it before answering.
pub struct CompactionCutService {
    mids: Arc<MidStore>,
    source: Arc<dyn FoldBoundarySource>,
    alignments: WireAlignments,
}

impl CompactionCutService {
    pub fn new(
        mids: Arc<MidStore>,
        source: Arc<dyn FoldBoundarySource>,
        alignments: WireAlignments,
    ) -> Self {
        Self {
            mids,
            source,
            alignments,
        }
    }

    /// Answer one cut request. Every failure is a decline, which the hook turns into a
    /// skipped compaction: Claude Code then keeps its whole history, which loses nothing.
    pub async fn cut(&self, request: &CutRequest, now_ms: i64) -> CutResponse {
        if !matches!(request.trigger.as_str(), "manual" | "auto" | "plugin") {
            return CutResponse::decline(format!(
                "trigger {:?} is not cut here; cuts are computed when they apply",
                request.trigger
            ));
        }
        let agent_id = request.agent_id.as_deref().filter(|id| !id.is_empty());
        let key = match self
            .mids
            .current_conversation_key(&request.session_id, agent_id)
        {
            Ok(key) => key,
            Err(error) => {
                return CutResponse::decline(format!("conversation key unresolvable: {error}"))
            }
        };
        let Some(pass) = self.alignments.get(&key) else {
            return CutResponse::decline("no pass of this conversation has been seen");
        };
        let pinned: Vec<u64> = match self.mids.pins(&key) {
            Ok(pins) => pins.iter().map(|p| p.ordinal).collect(),
            Err(error) => return CutResponse::decline(format!("pins unreadable: {error}")),
        };
        let seen: Vec<u64> = pass.messages.iter().map(|m| m.ordinal).collect();
        if pinned != seen {
            return CutResponse::decline("the last pass seen no longer matches the pins");
        }
        let (served_mid, row_version) = match self
            .source
            .fold_boundary(&key, pass.project_root.as_deref())
            .await
        {
            Ok(FoldBoundary::Served {
                served_mid,
                row_version,
            }) => (served_mid, row_version),
            Ok(FoldBoundary::NothingServed { .. }) => {
                return CutResponse::decline("nothing_served")
            }
            Ok(FoldBoundary::UnknownSession) => return CutResponse::decline("unknown_session"),
            Err(error) => {
                return CutResponse::decline(format!("fold boundary unavailable: {error}"))
            }
        };
        let Some(served_index) = pass
            .messages
            .iter()
            .position(|m| mid_for_ordinal(m.ordinal) == served_mid)
        else {
            return CutResponse::decline(format!(
                "served_mid {served_mid} is not in the last pass"
            ));
        };
        let plan = match select_cut(&request.messages, &pass.messages, served_index) {
            Ok(plan) => plan,
            Err(reason) => return CutResponse::decline(reason),
        };
        match self.mids.issue_cut(
            &key,
            &IssueCut {
                expected_ordinals: seen,
                kept_start_index: plan.kept_wire_index,
                row_version,
            },
            now_ms,
        ) {
            Ok(Ok(record)) => CutResponse::Cut {
                index: plan.hook_index,
                boundary_text: record.boundary_text,
            },
            Ok(Err(reason)) => CutResponse::Decline(reason),
            Err(error) => CutResponse::decline(format!("cut not recorded: {error}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hook(role: &str, text: &str) -> HookMessage {
        HookMessage {
            role: role.to_string(),
            text: text.to_string(),
            tool_use_ids: Vec::new(),
            tool_result_ids: Vec::new(),
        }
    }

    fn hook_call(id: &str) -> HookMessage {
        HookMessage {
            role: "assistant".to_string(),
            text: String::new(),
            tool_use_ids: vec![id.to_string()],
            tool_result_ids: Vec::new(),
        }
    }

    fn hook_result(id: &str) -> HookMessage {
        HookMessage {
            role: "user".to_string(),
            text: String::new(),
            tool_use_ids: Vec::new(),
            tool_result_ids: vec![id.to_string()],
        }
    }

    fn wire(ordinal: u64, role: AlignRole, text: &str) -> WireAlign {
        WireAlign::new(ordinal, role, &[text], Vec::new(), Vec::new())
    }

    fn wire_call(ordinal: u64, id: &str) -> WireAlign {
        WireAlign::new(
            ordinal,
            AlignRole::Assistant,
            &[],
            vec![id.to_string()],
            Vec::new(),
        )
    }

    fn wire_result(ordinal: u64, id: &str) -> WireAlign {
        WireAlign::new(
            ordinal,
            AlignRole::User,
            &[],
            Vec::new(),
            vec![id.to_string()],
        )
    }

    /// u0 a0 u1 [call t1] [result t1] a1 u2 a2 u3, one wire message per entry.
    fn conversation() -> (Vec<HookMessage>, Vec<WireAlign>) {
        let hook = vec![
            hook("user", "u0"),
            hook("assistant", "a0"),
            hook("user", "u1"),
            hook_call("t1"),
            hook_result("t1"),
            hook("assistant", "a1"),
            hook("user", "u2"),
            hook("assistant", "a2"),
            hook("user", "u3"),
        ];
        let wire = vec![
            wire(10, AlignRole::User, "u0"),
            wire(11, AlignRole::Assistant, "a0"),
            wire(12, AlignRole::User, "u1"),
            wire_call(13, "t1"),
            wire_result(14, "t1"),
            wire(15, AlignRole::Assistant, "a1"),
            wire(16, AlignRole::User, "u2"),
            wire(17, AlignRole::Assistant, "a2"),
            wire(18, AlignRole::User, "u3"),
        ];
        (hook, wire)
    }

    #[test]
    fn the_cut_keeps_everything_after_the_boundary() {
        let (hook, wire) = conversation();
        // Served through u2 (index 6): the latest clean point is a2 (7), removing through u2.
        let plan = select_cut(&hook, &wire, 6).unwrap();
        assert_eq!(
            plan,
            CutPlan {
                hook_index: 7,
                kept_wire_index: 7
            }
        );
    }

    /// Served through the tool call: cutting right after it would separate the call from
    /// its result, so the cut snaps back to the last clean point before the arc.
    #[test]
    fn a_boundary_inside_a_tool_arc_snaps_earlier() {
        let (hook, wire) = conversation();
        let plan = select_cut(&hook, &wire, 3).unwrap();
        assert_eq!(
            plan.hook_index, 3,
            "the kept tail starts at the tool call, whose previous entry is the plain prompt u1"
        );
        assert_eq!(plan.kept_wire_index, 3);
        // Served through the result: the tail after it starts at a1, whose previous entry
        // is a tool result, so again the arc stays whole behind u1.
        let plan = select_cut(&hook, &wire, 4).unwrap();
        assert_eq!(plan.hook_index, 3);
    }

    /// The cut never removes an unfolded message: for every boundary the removed wire
    /// messages are all at or before it.
    #[test]
    fn the_cut_never_keeps_less_than_the_unfolded_tail() {
        let (hook, wire) = conversation();
        for served in 0..wire.len() {
            if let Ok(plan) = select_cut(&hook, &wire, served) {
                assert!(
                    plan.kept_wire_index <= served + 1,
                    "served through {served}, cut removed through {}",
                    plan.kept_wire_index - 1
                );
            }
        }
    }

    #[test]
    fn no_clean_point_declines() {
        let (hook, wire) = conversation();
        // Served through u0 only: the only clean point that removes nothing unfolded is
        // a0, which removes u0. Served before that there is nothing to cut.
        assert_eq!(select_cut(&hook, &wire, 0).unwrap().hook_index, 1);
        let hook = vec![hook_call("t9"), hook_result("t9")];
        let wire = vec![wire_call(1, "t9"), wire_result(2, "t9")];
        assert!(select_cut(&hook, &wire, 1).is_err());
    }

    #[test]
    fn an_unaligned_transcript_declines() {
        let (_, wire) = conversation();
        let hook = vec![hook("user", "other"), hook("assistant", "things")];
        assert!(select_cut(&hook, &wire, 8).is_err());
    }

    /// Thinking-only assistant entries have nothing to align on; they belong to the
    /// assistant wire message after them and are kept with it.
    #[test]
    fn unanchored_assistant_entries_join_the_kept_message() {
        let hook = vec![
            hook("user", "u0"),
            hook("assistant", "a0"),
            hook("user", "u1"),
            hook("assistant", ""),
            hook("assistant", "a1"),
            hook("user", "u2"),
        ];
        let wire = vec![
            wire(1, AlignRole::User, "u0"),
            wire(2, AlignRole::Assistant, "a0"),
            wire(3, AlignRole::User, "u1"),
            wire(4, AlignRole::Assistant, "a1"),
            wire(5, AlignRole::User, "u2"),
        ];
        let plan = select_cut(&hook, &wire, 2).unwrap();
        assert_eq!(plan.hook_index, 3, "the thinking entry leads the kept tail");
        assert_eq!(plan.kept_wire_index, 3);
    }

    #[test]
    fn the_boundary_response_contract_is_enforced() {
        assert_eq!(
            parse_fold_boundary(br#"{"state":"served","served_mid":"ccm-4","row_version":7}"#),
            Ok(FoldBoundary::Served {
                served_mid: "ccm-4".into(),
                row_version: 7
            })
        );
        assert_eq!(
            parse_fold_boundary(br#"{"state":"nothing_served","served_mid":null,"row_version":3}"#),
            Ok(FoldBoundary::NothingServed { row_version: 3 })
        );
        assert_eq!(
            parse_fold_boundary(
                br#"{"state":"unknown_session","served_mid":null,"row_version":0}"#
            ),
            Ok(FoldBoundary::UnknownSession)
        );
        for broken in [
            &br#"{"state":"unknown_session","served_mid":null,"row_version":2}"#[..],
            br#"{"state":"nothing_served","served_mid":"ccm-1","row_version":2}"#,
            br#"{"state":"served","served_mid":null,"row_version":2}"#,
            br#"{"state":"served","served_mid":"ccm-1"}"#,
            br#"{"error":{"code":"store_unavailable","message":"down"}}"#,
        ] {
            assert!(
                parse_fold_boundary(broken).is_err(),
                "{:?}",
                String::from_utf8_lossy(broken)
            );
        }
    }

    mod store_tests {
        use super::super::*;
        use crate::mid::assign::{content_fingerprint, MessageFps};
        use crate::PassFps;
        use cortexkit_store::{Isolation, SqliteStore, StorageBackend, StorageDescriptor};

        fn descriptor(label: &str) -> StorageDescriptor {
            let dir = crate::test_scratch_dir(&format!("hook-cut-{label}"));
            std::fs::create_dir_all(&dir).unwrap();
            StorageDescriptor {
                module_id: "thalamus".to_string(),
                storage_namespace: "thalamus".to_string(),
                isolation: Isolation::Module,
                backend: StorageBackend::Sqlite {
                    path: dir.join("store.db").to_string_lossy().into_owned(),
                },
            }
        }

        fn open(descriptor: &StorageDescriptor) -> (Arc<SqliteStore>, MidStore) {
            let shared = Arc::new(cortexkit_store::open_sqlite(descriptor).unwrap());
            let mids = MidStore::from_shared(Arc::clone(&shared)).unwrap();
            (shared, mids)
        }

        fn fps(texts: &[&str]) -> Vec<MessageFps> {
            texts
                .iter()
                .map(|t| {
                    let content_fp =
                        content_fingerprint(&serde_json::json!({"role": "user", "content": t}));
                    MessageFps {
                        identity_fp: Some(format!("id-{content_fp}")),
                        content_fp,
                    }
                })
                .collect()
        }

        fn resolve(
            mids: &MidStore,
            agent: Option<&str>,
            texts: &[&str],
        ) -> crate::mid::store::ResolvedLineage {
            let current = fps(texts);
            mids.resolve_and_assign_fps_cut_aware(
                "sess",
                agent,
                PassFps {
                    fps: &current,
                    leading_text: texts.first().copied(),
                },
                1_000,
                None,
                None,
            )
            .unwrap()
            .0
        }

        const PRE: &[&str] = &["u0", "a0", "u1", "a1", "u2", "a2", "u3"];

        /// Issue a cut that keeps PRE[3..] (removes u0 a0 u1), against the current pins.
        fn issue(mids: &MidStore, key: &str, kept_start_index: usize) -> Result<CutRecord, String> {
            let expected: Vec<u64> = mids.pins(key).unwrap().iter().map(|p| p.ordinal).collect();
            mids.issue_cut(
                key,
                &IssueCut {
                    expected_ordinals: expected,
                    kept_start_index,
                    row_version: 9,
                },
                2_000,
            )
            .unwrap()
        }

        fn post_cut<'a>(boundary: &'a str, rest: &[&'a str]) -> Vec<&'a str> {
            let mut texts = vec![boundary];
            texts.extend_from_slice(rest);
            texts
        }

        #[test]
        fn a_cut_keeps_kept_mids_and_reports_folded_through_on_every_later_pass() {
            for agent in [None, Some("agent-7")] {
                let (_shared, mids) = open(&descriptor("keep"));
                let before = resolve(&mids, agent, PRE);
                assert_eq!(before.folded_through, None, "no cut, no folded_through");
                let key = before.conversation_key.clone();
                let record = issue(&mids, &key, 3).unwrap();
                assert_eq!(record.folded_through_ordinal, before.assigned[2].ordinal);

                let first = resolve(
                    &mids,
                    agent,
                    &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3", "a3", "u4"]),
                );
                assert!(first.boundary_stripped);
                assert!(!first.switched, "a cut is not a lineage switch");
                assert_eq!(first.epoch, before.epoch, "a cut does not move the epoch");
                assert_eq!(first.conversation_key, key);
                assert_eq!(
                    first.assigned[..4],
                    before.assigned[3..],
                    "kept messages keep their MIDs"
                );
                assert_eq!(first.assigned.len(), 6);
                assert_eq!(first.folded_through, Some(record.folded_through_ordinal));
                assert_eq!(mids.cut_records(&key).unwrap()[0].state, CutState::Applied);

                let later = resolve(
                    &mids,
                    agent,
                    &post_cut(
                        &record.boundary_text,
                        &["a1", "u2", "a2", "u3", "a3", "u4", "a4", "u5"],
                    ),
                );
                assert!(later.boundary_stripped);
                assert_eq!(later.assigned[..6], first.assigned[..]);
                assert_eq!(later.folded_through, Some(record.folded_through_ordinal));
                for pass in [&first, &later] {
                    assert!(
                        pass.assigned
                            .iter()
                            .all(|a| a.ordinal > record.folded_through_ordinal),
                        "every MID sent after the cut is past folded_through"
                    );
                    assert!(pass
                        .assigned
                        .windows(2)
                        .all(|w| w[0].ordinal < w[1].ordinal));
                }
            }
        }

        /// The same passes against two stores, one holding a stale issued cut and one
        /// holding none, must resolve identically when the pass does not match the cut.
        #[test]
        fn a_stale_issued_record_and_a_non_matching_pass_change_nothing() {
            let (_a_store, with_record) = open(&descriptor("stale-a"));
            let (_b_store, control) = open(&descriptor("stale-b"));
            let key = resolve(&with_record, None, PRE).conversation_key;
            resolve(&control, None, PRE);
            let record = issue(&with_record, &key, 3).unwrap();

            // A pass that is not the cut's array: the boundary text leads, but the kept
            // tail is not what the cut described.
            let wrong_tail = post_cut(&record.boundary_text, &["a1", "other", "a2"]);
            // And an ordinary append that never saw the cut at all.
            let append = [PRE, &["a3", "u4"]].concat();
            for texts in [wrong_tail, append] {
                let got = resolve(&with_record, None, &texts);
                let want = resolve(&control, None, &texts);
                assert_eq!(
                    got, want,
                    "the stale record changed resolution of {texts:?}"
                );
                assert!(!got.boundary_stripped);
                assert_eq!(got.folded_through, None);
                assert_eq!(
                    with_record.pins(&got.conversation_key).unwrap(),
                    control.pins(&want.conversation_key).unwrap()
                );
            }
            assert_eq!(
                with_record.cut_records(&key).unwrap()[0].state,
                CutState::Issued,
                "a pass that did not carry the cut leaves it issued"
            );
        }

        #[test]
        fn the_cut_survives_a_store_reopen_and_folded_through_continues() {
            let descriptor = descriptor("reopen");
            let (key, record, kept) = {
                let (_shared, mids) = open(&descriptor);
                let key = resolve(&mids, None, PRE).conversation_key;
                let record = issue(&mids, &key, 3).unwrap();
                let first = resolve(
                    &mids,
                    None,
                    &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3"]),
                );
                (key, record, first.assigned)
            };
            let (_shared, mids) = open(&descriptor);
            let after = resolve(
                &mids,
                None,
                &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3", "a3"]),
            );
            assert_eq!(after.conversation_key, key);
            assert!(after.boundary_stripped);
            assert_eq!(after.folded_through, Some(record.folded_through_ordinal));
            assert_eq!(after.assigned[..4], kept[..]);
        }

        #[test]
        fn a_cut_that_folds_nothing_new_is_declined() {
            let (_shared, mids) = open(&descriptor("progress"));
            let key = resolve(&mids, None, PRE).conversation_key;
            let record = issue(&mids, &key, 3).unwrap();
            resolve(
                &mids,
                None,
                &post_cut(&record.boundary_text, &["a1", "u2", "a2", "u3"]),
            );
            // Pins are now [a1 u2 a2 u3], all past folded_through. Keeping from index 0
            // removes nothing and is refused; keeping from index 2 removes a1 and u2.
            assert!(issue(&mids, &key, 0).is_err());
            let next = issue(&mids, &key, 2).unwrap();
            assert_eq!(next.cut_seq, 2);
            assert!(next.folded_through_ordinal > record.folded_through_ordinal);
        }

        #[test]
        fn a_pass_between_choosing_and_recording_a_cut_declines_it() {
            let (_shared, mids) = open(&descriptor("race"));
            let key = resolve(&mids, None, PRE).conversation_key;
            let stale: Vec<u64> = mids.pins(&key).unwrap().iter().map(|p| p.ordinal).collect();
            resolve(&mids, None, &[PRE, &["a3", "u4"]].concat());
            let answer = mids
                .issue_cut(
                    &key,
                    &IssueCut {
                        expected_ordinals: stale,
                        kept_start_index: 3,
                        row_version: 1,
                    },
                    3_000,
                )
                .unwrap();
            assert!(answer.is_err());
            assert!(mids.cut_records(&key).unwrap().is_empty());
        }

        /// The migration namespaces this build applies and the highest version of each,
        /// read back from the store's own schema table after every store has opened.
        #[test]
        fn the_build_applies_these_migration_chains() {
            let (shared, _mids) = open(&descriptor("chains"));
            crate::DeferredCommandStore::from_shared(Arc::clone(&shared)).unwrap();
            crate::descent_edge::DescentEdgeStore::from_shared(Arc::clone(&shared)).unwrap();
            crate::SteerLedger::from_shared(Arc::clone(&shared)).unwrap();
            crate::mid::cc_step_state::StepLedger::from_shared(Arc::clone(&shared)).unwrap();
            crate::hook_cut::CutJournal::from_shared(Arc::clone(&shared)).unwrap();
            crate::mid::provider_context::ProviderContexts::from_shared(Arc::clone(&shared))
                .unwrap();
            crate::UsageStore::new()
                .attach_persistence(Arc::clone(&shared))
                .unwrap();
            let chains: Vec<(String, u32)> = shared
                .with_conn(|conn| {
                    let mut statement = conn.prepare(
                        "SELECT namespace, MAX(version) FROM cortexkit_schema_version \
                         GROUP BY namespace ORDER BY namespace",
                    )?;
                    let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
                    rows.collect()
                })
                .unwrap();
            for (namespace, version) in &chains {
                println!("migration namespace {namespace}: highest version {version}");
            }
            assert_eq!(
                chains,
                vec![
                    ("cc_hook_cut_step".to_string(), 1),
                    ("cc_step_provider_context".to_string(), 1),
                    (
                        "cc_step_state".to_string(),
                        crate::mid::cc_step_state::MIGRATIONS
                            .iter()
                            .map(|m| m.version)
                            .max()
                            .unwrap()
                    ),
                    ("cc_usage_token_ratio".to_string(), 1),
                    ("deferred_commands".to_string(), chains[4].1),
                    ("descent_edges".to_string(), chains[5].1),
                    (HOOK_CUT_NAMESPACE.to_string(), highest_migration_version()),
                    ("mid".to_string(), 4),
                    (
                        crate::steer_ledger::STEER_NAMESPACE.to_string(),
                        crate::steer_ledger::highest_migration_version(),
                    ),
                ],
                "the MID chain must stay at 4 so an older binary can still open the store"
            );
            // What a deploy is told this build applies must be what it actually applies:
            // the placement check trusts `migration_chains`, not the store.
            let reported: Vec<(String, u32)> = crate::migration_chains()
                .into_iter()
                .map(|(namespace, version)| (namespace.to_string(), version))
                .collect();
            assert_eq!(
                reported, chains,
                "migration_chains() must list exactly the chains a fresh store records"
            );
        }
    }

    mod service_tests {
        use super::super::*;
        use super::{conversation, hook};
        use crate::mid::assign::{content_fingerprint, MessageFps};
        use crate::PassFps;
        use cortexkit_store::{Isolation, StorageBackend, StorageDescriptor};

        struct Fixed(Result<FoldBoundary, String>);

        #[async_trait]
        impl FoldBoundarySource for Fixed {
            async fn fold_boundary(
                &self,
                _conversation_key: &str,
                _project_root: Option<&str>,
            ) -> Result<FoldBoundary, String> {
                self.0.clone()
            }
        }

        /// A store holding one pass of the shared test conversation, its alignment
        /// recorded under the resolved key the way the transform records it.
        fn service(
            label: &str,
            boundary: Result<FoldBoundary, String>,
        ) -> (CompactionCutService, Arc<MidStore>, String) {
            let dir = crate::test_scratch_dir(&format!("hook-cut-service-{label}"));
            std::fs::create_dir_all(&dir).unwrap();
            let shared = Arc::new(
                cortexkit_store::open_sqlite(&StorageDescriptor {
                    module_id: "thalamus".into(),
                    storage_namespace: "thalamus".into(),
                    isolation: Isolation::Module,
                    backend: StorageBackend::Sqlite {
                        path: dir.join("store.db").to_string_lossy().into_owned(),
                    },
                })
                .unwrap(),
            );
            let mids = Arc::new(MidStore::from_shared(shared).unwrap());
            let (hook_messages, _) = conversation();
            let current: Vec<MessageFps> = hook_messages
                .iter()
                .map(|m| MessageFps {
                    content_fp: content_fingerprint(&serde_json::json!({"t": m.text, "c": m.tool_use_ids, "r": m.tool_result_ids})),
                    identity_fp: None,
                })
                .collect();
            let resolved = mids
                .resolve_and_assign_fps_cut_aware(
                    "sess",
                    None,
                    PassFps {
                        fps: &current,
                        leading_text: None,
                    },
                    1,
                    None,
                    None,
                )
                .unwrap()
                .0;
            let (_, mut wire) = conversation();
            for (entry, assigned) in wire.iter_mut().zip(&resolved.assigned) {
                entry.ordinal = assigned.ordinal;
            }
            let alignments = WireAlignments::new();
            alignments.record(
                &resolved.conversation_key,
                PassAlignment {
                    project_root: Some("/w/p".into()),
                    messages: wire,
                },
            );
            let service =
                CompactionCutService::new(Arc::clone(&mids), Arc::new(Fixed(boundary)), alignments);
            (service, mids, resolved.conversation_key)
        }

        fn request(trigger: &str) -> CutRequest {
            CutRequest {
                session_id: "sess".into(),
                agent_id: None,
                trigger: trigger.into(),
                messages: conversation().0,
            }
        }

        #[tokio::test]
        async fn a_served_boundary_is_answered_with_a_recorded_cut() {
            // A fresh conversation mints ordinals from zero, so u2 at index 6 is ccm-6.
            let (service, mids, key) = service(
                "served",
                Ok(FoldBoundary::Served {
                    served_mid: "ccm-6".into(),
                    row_version: 5,
                }),
            );
            assert_eq!(
                mid_for_ordinal(mids.pins(&key).unwrap()[6].ordinal),
                "ccm-6"
            );
            let answer = service.cut(&request("auto"), 10).await;
            let records = mids.cut_records(&key).unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(
                answer,
                CutResponse::Cut {
                    index: 7,
                    boundary_text: records[0].boundary_text.clone()
                }
            );
            assert_eq!(records[0].state, CutState::Issued);
            assert_eq!(records[0].row_version, 5);
            assert_eq!(records[0].kept_start_index, 7);
            assert_eq!(
                records[0].folded_through_ordinal,
                mids.pins(&key).unwrap()[6].ordinal
            );
        }

        #[tokio::test]
        async fn anything_but_a_served_boundary_declines_without_recording() {
            for (label, boundary, trigger) in [
                ("unknown", Ok(FoldBoundary::UnknownSession), "manual"),
                (
                    "nothing",
                    Ok(FoldBoundary::NothingServed { row_version: 2 }),
                    "auto",
                ),
                (
                    "error",
                    Err("store_unavailable: down".to_string()),
                    "plugin",
                ),
                (
                    "not-in-pass",
                    Ok(FoldBoundary::Served {
                        served_mid: "ccm-999".into(),
                        row_version: 2,
                    }),
                    "manual",
                ),
                (
                    "precompute",
                    Ok(FoldBoundary::Served {
                        served_mid: "ccm-0".into(),
                        row_version: 2,
                    }),
                    "precompute",
                ),
            ] {
                let (service, mids, key) = service(label, boundary);
                let answer = service.cut(&request(trigger), 10).await;
                assert!(
                    matches!(answer, CutResponse::Decline(_)),
                    "{label}: {answer:?}"
                );
                assert!(mids.cut_records(&key).unwrap().is_empty(), "{label}");
            }
            // An unknown conversation has no recorded pass to align with.
            let (service, _, _) = service("unseen", Ok(FoldBoundary::UnknownSession));
            let mut unseen = request("manual");
            unseen.session_id = "another".into();
            unseen.messages = vec![hook("user", "x")];
            assert!(matches!(
                service.cut(&unseen, 10).await,
                CutResponse::Decline(_)
            ));
        }
    }

    #[test]
    fn a_stale_issued_record_only_answers_its_own_boundary() {
        let applied = CutRecord {
            cut_seq: 1,
            state: CutState::Applied,
            boundary_text: boundary_text(1, "ccm-3"),
            folded_through_ordinal: 3,
            kept_start_index: 4,
            kept_start_ordinal: 4,
            row_version: 1,
        };
        let issued = CutRecord {
            cut_seq: 2,
            state: CutState::Issued,
            boundary_text: boundary_text(2, "ccm-9"),
            ..applied.clone()
        };
        let records = vec![applied.clone(), issued.clone()];
        assert_eq!(
            classify_leading(&records, Some(&applied.boundary_text)),
            LeadingCut::Applied(applied.clone())
        );
        assert_eq!(
            classify_leading(&records, Some(&issued.boundary_text)),
            LeadingCut::ApplyIssued(issued)
        );
        assert_eq!(classify_leading(&records, Some("hello")), LeadingCut::None);
        assert_eq!(classify_leading(&records, None), LeadingCut::None);
    }
}
