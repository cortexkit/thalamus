//! The `tool_result` delivery mode on OpenCode 1 (contract §9.7).
//!
//! A send whose list puts `tool_result` first while a tool call is running is held
//! until the model step that sends that call's result. At that step the runner decides
//! once which tool part carries the send and the exact bytes appended to its output,
//! records both durably with the send, and only then answers the shim. Every later step
//! replays the same append through the shim's existing view edits, so the request
//! bytes never change. OpenCode's stored tool result is never changed.
//!
//! Where the text lands: OpenCode 1.18.35 renders a completed tool part's
//! `state.output` as the tool result's text (`packages/opencode/src/session/
//! message-v2.ts:302-336`, `toModelMessagesEffect`), after the plugin's
//! `experimental.chat.messages.transform` hook has edited the step's message array
//! (`packages/opencode/src/session/prompt.ts:1255-1262`). The shim applies an
//! `append` edit with `field: "output"` to exactly that string.
//!
//! The delivered send is also a transcript entry of its own: a user entry the runner
//! writes into the session's history right after the host rows that existed at the
//! step, carrying `delivered_as: {mode: "tool_result", call_key}`. Its text part is
//! tagged when it lands (contract §9.6 tags every user text part), and the append
//! carries that tag in front of the text whenever the plan renders tags, so a read
//! of the entry shows exactly what the model received. The host has no message with
//! its id, so view edits that address it (including the engine's own tag prefix,
//! already inside the append) are moved onto the neighbouring host messages or
//! dropped before they reach the shim.
use super::*;
use crate::bridge::shim::{Edit, Field, InsertPosition};
use crate::compaction::opencode::DELIVERED_SEND;
#[cfg(test)]
use cortexkit_role_llm_runner::delivery_order::Boundary;
use cortexkit_role_llm_runner::{
    delivery_order::{EntryDelivery, Mode},
    send::delivered_as,
};
use sha2::Digest;
use std::collections::BTreeSet;

/// What separates a tool's own output from a send appended to it.
pub(super) const SEPARATOR: &str = "\n\n";
/// Views carrying tool-result appends get versions from this bit up, so no such view
/// shares a version with a view of the compaction engine's (which count up from 0).
const APPEND_VERSION_BIT: u64 = 1 << 52;

pub(super) fn proof_id(send: &SendRecord) -> Option<&str> {
    send.ordered
        .as_ref()
        .map(|order| order.proof_id.as_str())
        .filter(|id| !id.is_empty())
}
fn has_proof(send: &SendRecord, id: &str) -> bool {
    proof_id(send) == Some(id)
}
pub(super) fn slot(send: &SendRecord) -> Option<String> {
    let order = send.ordered.as_ref()?;
    let key = json!([
        order.sender,
        order.dedupe_key.as_deref().unwrap_or(&send.send_id)
    ])
    .to_string();
    Some(format!("slot_{:x}", sha2::Sha256::digest(key.as_bytes())))
}

/// How a send went out with a tool result, decided once at the step that sent it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Landing {
    /// The host message holding the tool part.
    pub mid: String,
    /// The tool part's index in that message, as the host stores and sends it.
    pub part: u32,
    /// The call's key: the host part id, unique per call across the session.
    pub call_key: String,
    /// The exact bytes appended to the tool part's output on every request.
    pub rendered: String,
    /// The send's own transcript entry: its id and its stored bytes.
    pub entry_mid: String,
    pub entry: String,
    /// When it was delivered, in milliseconds since the Unix epoch.
    pub at: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg(test)]
struct LandingIntent {
    lineage: String,
    landing: Landing,
    tag_rendered: bool,
    run_id: Option<String>,
}

/// Whether a tool result is about to be sent for the first time, judged from the
/// host's live rows while its turn runs: the newest assistant message holds tool
/// calls and has not finished, or finished asking for their results. A newer
/// assistant message the host created for the next step but has not started writing
/// (no parts yet) means that step's request is still being built, so the results are
/// still due.
pub(super) fn due(rows: &[super::read::Row]) -> bool {
    let mut assistants = rows
        .iter()
        .rev()
        .filter(|r| !r.summary && !r.marker && r.role == "assistant");
    let Some(mut newest) = assistants.next() else {
        return false;
    };
    if !newest.completed && parts(newest).is_empty() {
        match assistants.next() {
            Some(previous) => newest = previous,
            None => return false,
        }
    }
    !newest.tool_calls.is_empty()
        && (!newest.completed || newest.finish.as_deref() == Some("tool-calls"))
}

fn parts(row: &super::read::Row) -> Vec<Value> {
    serde_json::from_str::<Value>(row.raw.get())
        .ok()
        .and_then(|value| value["parts"].as_array().cloned())
        .unwrap_or_default()
}

/// The tool part a step's tool results can carry a send on: in `message`, the newest
/// assistant entry of the history, which finished asking for tool results, its last
/// completed tool part with a text output. `None` when the step sends no fresh tool
/// result.
#[cfg(test)]
pub(super) fn carrier(message: &Value) -> Option<(String, u32, String)> {
    if message["info"]["finish"] != "tool-calls" {
        return None;
    }
    let mid = message["info"]["id"].as_str()?.to_owned();
    let (index, part) =
        message["parts"]
            .as_array()?
            .iter()
            .enumerate()
            .rev()
            .find(|(_, part)| {
                part["type"] == "tool"
                    && part["state"]["status"] == "completed"
                    && part["state"]["output"].is_string()
            })?;
    let call_key = part["id"]
        .as_str()
        .or_else(|| part["callID"].as_str())?
        .to_owned();
    Some((mid, u32::try_from(index).ok()?, call_key))
}

/// The id of a send's own transcript entry. Send ids are unique within a session.
pub(super) fn entry_mid(send_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(send_id.as_bytes());
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("thalamus-send-{hex}")
}

/// The send's own transcript entry: a user message holding its text and ordered
/// files, marked as the runner's (see [`DELIVERED_SEND`]).
pub(super) fn entry(
    send_id: &str,
    native: &str,
    mid: &str,
    call_key: &str,
    text: &str,
    at: u64,
    files: Vec<Value>,
) -> String {
    let delivered = EntryDelivery::new(Mode::ToolResult).with_call_key(call_key);
    let mut info = json!({"id": mid, "sessionID": native, "role": "user", "time": {"created": at}});
    info[DELIVERED_SEND] =
        json!({"send_id": send_id, "mode": delivered.mode, "call_key": delivered.call_key});
    let mut parts = vec![json!({"id": format!("runner:{mid}:text"), "type": "text", "text": text})];
    for (index, mut file) in files.into_iter().enumerate() {
        file["id"] = json!(format!("runner:{mid}:file:{index}"));
        file["messageID"] = json!(mid);
        file["sessionID"] = json!(native);
        parts.push(file);
    }
    json!({"info": info, "parts": parts}).to_string()
}

/// The landings of a lineage's sends, in the order they were delivered.
pub(super) fn landings<'a>(
    sends: &'a [SendRecord],
    lineage: &str,
) -> Vec<(&'a SendRecord, &'a Landing)> {
    let mut found: Vec<_> = sends
        .iter()
        .filter(|s| s.lineage == lineage && s.state == SendState::Accepted)
        .filter_map(|s| Some((s, s.ordered.as_ref()?.tool_result.as_ref()?)))
        .collect();
    // Stable: sends delivered at one step keep the order they were accepted in.
    found.sort_by_key(|(_, landing)| landing.at);
    found
}

/// The edits that replay each delivered send's text and files in the lineage.
pub(super) fn appends(
    sends: &[SendRecord],
    lineage: &str,
    tx: &store::Tx<'_>,
) -> rusqlite::Result<Vec<Edit>> {
    let mut edits = Vec::new();
    for (_, landing) in landings(sends, lineage) {
        let position = tx.native_part_position(lineage, &landing.mid, &landing.call_key)?;
        edits.push(Edit::Append {
            mid: landing.mid.clone(),
            part: position.ok_or(rusqlite::Error::InvalidQuery)?,
            text: landing.rendered.clone(),
            field: Field::Output,
        });
        let mut message: Value =
            serde_json::from_str(&landing.entry).map_err(|_| rusqlite::Error::InvalidQuery)?;
        let files: Vec<_> = message["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|part| part["type"] == "file")
            .cloned()
            .collect();
        if !files.is_empty() {
            // The text already rides the tool output. Insert only the files after
            // that result, using the same durable entry on every later model step.
            message["parts"] = json!(files);
            edits.push(Edit::Insert {
                anchor_mid: landing.mid.clone(),
                position: InsertPosition::After,
                messages: vec![message],
            });
        }
    }
    Ok(edits)
}

/// Moves edits that address the runner's own entries onto the host messages around
/// them: OpenCode's message array never holds those entries. A range bound moves to
/// the nearest host message inside the range, an insertion anchor to the host message
/// beside the same gap, and an edit of a runner entry's parts is dropped (its text
/// reaches the model inside the tool result instead, its tag prefix already in the
/// recorded append).
///
/// Each edit's messages are looked up by id, and their host neighbours through the
/// origin index, so only the entries the edits name are ever visited.
#[cfg(test)]
pub(super) fn remap(
    edits: Vec<Edit>,
    lineage: &str,
    tx: &store::Tx<'_>,
) -> rusqlite::Result<Vec<Edit>> {
    let place = |mid: &str| tx.entry_place(lineage, mid);
    let own = |mid: &str| -> rusqlite::Result<bool> { Ok(place(mid)?.is_some_and(|(_, own)| own)) };
    // An insertion into the gap where the entry at `at` sits: after the nearest host
    // message before it, else before the nearest host message after it.
    let gap = |at: u64| -> rusqlite::Result<Option<(String, InsertPosition)>> {
        if let Some(before) = match at.checked_sub(1) {
            Some(last) => tx.host_entry_in(lineage, 0, last, false)?,
            None => None,
        } {
            return Ok(Some((before, InsertPosition::After)));
        }
        Ok(tx
            .host_entry_in(lineage, at, u64::MAX, true)?
            .map(|after| (after, InsertPosition::Before)))
    };
    let mut out = Vec::with_capacity(edits.len());
    for edit in edits {
        match edit {
            Edit::Insert {
                anchor_mid,
                messages,
                position,
            } => {
                if !own(&anchor_mid)? {
                    out.push(Edit::Insert {
                        anchor_mid,
                        position,
                        messages,
                    });
                } else if let Some((anchor_mid, position)) = match place(&anchor_mid)? {
                    Some((at, _)) => gap(at)?,
                    None => None,
                } {
                    out.push(Edit::Insert {
                        anchor_mid,
                        position,
                        messages,
                    });
                }
            }
            // Ordinals include runner entries, so ranges need no host-id remapping.
            Edit::Prepend { ref mid, .. }
            | Edit::Append { ref mid, .. }
            | Edit::ReplaceText { ref mid, .. }
            | Edit::RemovePart { ref mid, .. }
            | Edit::ReplacePart { ref mid, .. }
                if own(mid)? => {}
            edit => out.push(edit),
        }
    }
    Ok(out)
}

/// A view's version once tool-result appends ride on it: a digest of every edit the
/// shim gets. A different view always gets a different version, so the shim never
/// reuses a stale one; the same edits keep the same version, so a step whose engine
/// version moved without changing what the shim applies (a tag assigned to the
/// runner's own entry, whose edit never reaches the shim) does not resend the view.
pub(super) fn version(edits: &[Edit]) -> u64 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(serde_json::to_vec(edits).expect("edits are JSON"));
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    APPEND_VERSION_BIT | (u64::from_be_bytes(bytes) & (APPEND_VERSION_BIT - 1))
}

impl Runner {
    /// Commit the shim's staging acknowledgements and the exact edits it rendered.
    /// A planned append is not a receipt: only persisted model-input evidence is.
    pub(super) fn window_step_evidence(
        &self,
        tx: &mut store::Tx<'_>,
        session: &SessionRecord,
        steps: &[crate::bridge::shim_v4::Step],
        native_steers: &BTreeMap<String, String>,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let mut sends: Vec<SendRecord> = tx.live_sends()?;
        let mut known: BTreeSet<_> = sends
            .iter()
            .filter_map(|send| proof_id(send).map(str::to_owned))
            .collect();
        for id in steps.iter().flat_map(|step| {
            step.staged
                .iter()
                .chain(&step.steers)
                .chain(&step.withdrawn)
                .chain(&step.passed)
                .chain(step.landings.iter().map(|landing| &landing.id))
        }) {
            if known.insert(id.clone()) {
                if let Some(send) = tx.send_by_proof(id)? {
                    sends.push(send);
                }
            }
        }
        let mut changed = BTreeSet::new();
        let mut landed = false;
        let mut masks = Vec::new();
        let rode: BTreeSet<String> = steps
            .iter()
            .flat_map(|step| {
                step.steers
                    .iter()
                    .chain(step.landings.iter().map(|landing| &landing.id))
            })
            .cloned()
            .collect();
        for step in steps {
            for id in &step.passed {
                if let Some((index, send)) = sends.iter_mut().enumerate().find(|(_, send)| {
                    has_proof(send, id)
                        && send.state == SendState::Accepted
                        && send.delivery.is_empty()
                }) {
                    if let Some(order) = send.ordered.as_mut() {
                        order.tool_result_passed = true;
                        order.staged = false;
                    }
                    changed.insert(index);
                }
            }
            for applied in &step.landings {
                let Some(index) = sends
                    .iter()
                    .position(|s| has_proof(s, &applied.id) && s.lineage == session.lineage)
                else {
                    continue;
                };
                let send_id = sends[index].send_id.clone();
                let carrier = tx.entry_by_mid(&session.lineage, &applied.mid)?;
                let owner = carrier
                    .as_ref()
                    .and_then(|entry| entry.run_id.clone())
                    .unwrap_or_else(|| sends[index].run_id.clone());
                if self.late_landing_proof(
                    tx,
                    &session.launch.session_ref,
                    &sends[index],
                    &owner,
                    now,
                )? {
                    continue;
                }
                if sends[index]
                    .ordered
                    .as_ref()
                    .is_some_and(|o| o.tool_result.is_some())
                {
                    continue;
                }
                let Some(text) = sends[index].prompt.clone() else {
                    continue;
                };
                let prefix = match applied.tag {
                    Some(n) if n > 0 && n < (1 << 53) => format!("§{n}§ "),
                    Some(_) => return Err(rusqlite::Error::InvalidQuery),
                    None => String::new(),
                };
                if slot(&sends[index]).as_deref() != Some(applied.slot.as_str()) {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                let rendered = format!("{SEPARATOR}{prefix}{text}");
                let expected = format!("{:x}", sha2::Sha256::digest(rendered.as_bytes()));
                if applied.rendered_sha256 != expected {
                    let send = &mut sends[index];
                    send.delivered = Some(Delivered::new(delivered_as::UNKNOWN));
                    if let Some(order) = send.ordered.as_mut() {
                        order.proof_error = Some(
                            json!({"reason":"landing_digest_mismatch","expected":expected,"actual":applied.rendered_sha256}),
                        );
                    }
                    changed.insert(index);
                    let (_, mut state) = tx.transport()?;
                    state["refusal"] = json!({"reason":"landing_digest_mismatch","id":applied.id});
                    tx.put_transport(&state)?;
                    tx.event(json!({"event":"delivered","send_id":send_id,"proof_id":applied.id,"as":"unknown","reason":"landing_digest_mismatch","expected_digest":expected,"actual_digest":applied.rendered_sha256}));
                    tracing::warn!(target:"runner",reason="landing_digest_mismatch",send_id=%applied.id,expected_digest=%expected,actual_digest=%applied.rendered_sha256,"landing proof differs from durable rendered bytes");
                    continue;
                }
                let carrier = carrier.ok_or(rusqlite::Error::InvalidQuery)?;
                if let (Some(number), Some(compaction)) = (applied.tag, self.compaction()) {
                    tx.expose_landing_tag(compaction.tags(), number)?;
                }
                let value: Value = serde_json::from_str(&carrier.raw)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                let part = &value["parts"][applied.part as usize];
                if part["type"] != "tool"
                    || part["id"].as_str().or_else(|| part["callID"].as_str())
                        != Some(applied.call_key.as_str())
                {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                let entry_mid = entry_mid(&send_id);
                let native = session
                    .host
                    .as_ref()
                    .map(|h| h.native_id.0.as_str())
                    .unwrap_or("");
                let entry = entry(
                    &send_id,
                    native,
                    &entry_mid,
                    &applied.call_key,
                    &text,
                    now,
                    tx.delivery_files(&sends[index].delivery_id)?,
                );
                let delivered_as = serde_json::to_string(
                    &EntryDelivery::new(Mode::ToolResult).with_call_key(&applied.call_key),
                )
                .expect("delivery JSON");
                let ordinal = tx.append_transcript(
                    session,
                    &[store::transcript::NewEntry {
                        raw: &entry,
                        written_at: now,
                        run_id: Some(&owner),
                        delivered_as: Some(&delivered_as),
                        tag_rendered: false,
                    }],
                )?;
                tx.event(
                    json!({"event":"message","ordinal":ordinal,"mid":entry_mid,"role":"user"}),
                );
                if tx.run_state::<RunRecord>(&owner)?.is_some() {
                    tx.join_run(&owner, &send_id)?;
                }
                tx.bind_mid_owner(&entry_mid, &owner, Some(&delivered_as))?;
                let (_, mut state) = tx.transport()?;
                state["last_user_mid"] = json!(entry_mid);
                state["last_user_run"] = json!(owner);
                tx.put_transport(&state)?;
                for (other, send) in sends.iter_mut().enumerate() {
                    if other != index
                        && slot(send).as_deref() == Some(applied.slot.as_str())
                        && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                    {
                        send.state = SendState::Superseded;
                        if let Some(mid) = native_steers.get(&send.send_id) {
                            masks.push(mid.clone());
                        }
                        changed.insert(other);
                    }
                }
                let send = &mut sends[index];
                send.state = SendState::Accepted;
                send.run_id = owner;
                send.delivery = "tool_result".into();
                send.prompt = None;
                send.delivered =
                    Some(Delivered::new(delivered_as::STEP).with_ref(&applied.call_key));
                if send.ordered.as_ref().is_some_and(|order| !order.staged) {
                    tx.event(
                        json!({"event":"send_staged","send_id":send_id,"proof_id":applied.id}),
                    );
                }
                if let Some(order) = send.ordered.as_mut() {
                    order.staged = true;
                    order.withdraw_requested = false;
                    order.tool_result = Some(Landing {
                        mid: applied.mid.clone(),
                        part: applied.part,
                        call_key: applied.call_key.clone(),
                        rendered,
                        entry_mid,
                        entry,
                        at: now,
                    });
                    order.landed_as = Some(Mode::ToolResult);
                }
                changed.insert(index);
                landed = true;
                tx.event(json!({"event":"delivered","send_id":send_id,"proof_id":applied.id,"as":"step","ref":applied.call_key}));
            }
            for id in &step.staged {
                let Some(index) = sends
                    .iter()
                    .position(|s| has_proof(s, id) && s.state == SendState::Accepted)
                else {
                    continue;
                };
                if sends[index]
                    .ordered
                    .as_ref()
                    .is_some_and(|o| o.staged || o.withdraw_requested)
                {
                    continue;
                }
                let key = slot(&sends[index]);
                if sends.iter().any(|send| {
                    !has_proof(send, id)
                        && proof_id(send).is_some_and(|id| rode.contains(id))
                        && key.is_some()
                        && slot(send) == key
                }) {
                    sends[index].state = SendState::Superseded;
                    changed.insert(index);
                    continue;
                }
                if let Some(order) = sends[index].ordered.as_mut() {
                    order.staged = true;
                }
                changed.insert(index);
                for (other, send) in sends.iter_mut().enumerate() {
                    if other != index
                        && send.state == SendState::Accepted
                        && key.is_some()
                        && slot(send) == key
                        && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                    {
                        send.state = SendState::Superseded;
                        if let Some(mid) = native_steers.get(&send.send_id) {
                            masks.push(mid.clone());
                        }
                        changed.insert(other);
                    }
                }
                tx.event(
                    json!({"event":"send_staged","send_id":sends[index].send_id,"proof_id":id}),
                );
            }
            for id in &step.withdrawn {
                if rode.contains(id) {
                    continue;
                }
                if let Some((index, send)) = sends.iter_mut().enumerate().find(|(_, s)| {
                    has_proof(s, id)
                        && s.state == SendState::Accepted
                        && s.ordered.as_ref().is_some_and(|o| o.withdraw_requested)
                        && !s.delivered.as_ref().is_some_and(|d| d.is_delivered())
                }) {
                    send.state = SendState::Retracted;
                    if let Some(mid) = native_steers.get(&send.send_id) {
                        masks.push(mid.clone());
                    }
                    changed.insert(index);
                    tx.event(
                        json!({"event":"retracted","submission_id":send.send_id,"proof_id":id}),
                    );
                }
            }
            for id in &step.steers {
                let Some(index) = sends
                    .iter()
                    .position(|s| has_proof(s, id) && s.delivery == "steer")
                else {
                    continue;
                };
                if self.late_landing_proof(
                    tx,
                    &session.launch.session_ref,
                    &sends[index],
                    &sends[index].run_id,
                    now,
                )? {
                    continue;
                }
                if sends[index].state != SendState::Accepted
                    || sends[index]
                        .delivered
                        .as_ref()
                        .is_some_and(|d| d.r#as != "pending")
                {
                    continue;
                }
                let Some(mid) = native_steers.get(&sends[index].send_id) else {
                    continue;
                };
                let Some(assignment) = tx.message_assignment(mid)? else {
                    continue;
                };
                if let Some(through) = step
                    .included_through_mid
                    .as_deref()
                    .map(|mid| tx.message_assignment(mid))
                    .transpose()?
                    .flatten()
                {
                    if assignment.ordinal > through.ordinal {
                        continue;
                    }
                }
                let key = slot(&sends[index]);
                for (other, send) in sends.iter_mut().enumerate() {
                    if other != index
                        && key.is_some()
                        && slot(send) == key
                        && send.state == SendState::Accepted
                        && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                    {
                        send.state = SendState::Superseded;
                        if let Some(mid) = native_steers.get(&send.send_id) {
                            masks.push(mid.clone());
                        }
                        changed.insert(other);
                    }
                }
                let send = &mut sends[index];
                send.delivered = Some(Delivered::new(delivered_as::STEP).with_ref(mid));
                if let Some(order) = send.ordered.as_mut() {
                    landed |= order.withdraw_requested;
                    order.withdraw_requested = false;
                }
                changed.insert(index);
                tx.event(
                    json!({"event":"delivered","send_id":send.send_id,"proof_id":id,"as":"step"}),
                );
            }
        }
        if !masks.is_empty() {
            masks.sort();
            masks.dedup();
            let edits: Vec<_> = masks
                .into_iter()
                .map(|mid| store::transcript::CrashEdit {
                    mid,
                    part_key: "*".into(),
                    content_digest: None,
                    native_position: None,
                })
                .collect();
            tx.put_crash_edits(&session.lineage, &edits)?;
            landed = true;
        }
        for index in changed {
            tx.put_send(&sends[index].send_id, &sends[index])?;
        }
        Ok(landed)
    }

    /// The model-step boundary for tool results. Lands every held send this step's
    /// fresh tool result can carry, durably, then adds the text and files of every send the
    /// lineage delivered that way to the engine's view. An `Err` refuses the step: a
    /// view missing an earlier append would change bytes already sent. `None` means
    /// the landing moved the session to a new lineage (a number already shown
    /// changed), so `rendered` is stale and the step must be rendered again.
    #[cfg(test)]
    pub(super) async fn tool_result_step(
        &self,
        session_ref: &str,
        rendered: crate::compaction::service::Rendered,
    ) -> Result<Option<crate::compaction::service::Rendered>, &'static str> {
        let _guard = self.lock(session_ref).await;
        let lineage_before = match self.session(session_ref) {
            Ok(Some(session)) => session.lineage,
            _ => return Err("session_unreadable"),
        };
        let landed = self.land_tool_results(session_ref).map_err(|error| {
            tracing::warn!(target: "runner", reason = "tool_result_unrecorded", error = %error, "model step refused");
            "tool_result_unrecorded"
        })?;
        if landed {
            // The new entry gets its tags and notice like any other. This runs inside a
            // model step, whose own boundary applies any renumbering.
            if let Err(error) = self
                .compaction_observed(session_ref, super::compaction::StepState::MayBeRunning)
                .await
            {
                tracing::warn!(target: "runner", reason = "compaction_observe_failed", error = %error, "tags or notices were not brought up to date");
            }
        }
        let session = match self.session(session_ref) {
            Ok(Some(session)) => session,
            _ => return Err("session_unreadable"),
        };
        if session.lineage != lineage_before {
            return Ok(None);
        }
        let sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.sends())
            .map_err(|_| "sends_unreadable")?;
        let appends = self
            .store
            .snapshot(session_ref, |tx| appends(&sends, &session.lineage, tx))
            .map_err(|_| "native_part_mapping_unreadable")?;
        if appends.is_empty() {
            return Ok(Some(rendered));
        }
        let mut edits = self
            .store
            .snapshot(session_ref, |tx| {
                remap(rendered.edits, &session.lineage, tx)
            })
            .map_err(|_| "transcript_unreadable")?;
        // After the engine's edits, so a tag the engine prepends to the same output
        // stays in front of the tool's text and the send follows it.
        edits.extend(appends);
        Ok(Some(crate::compaction::service::Rendered {
            version: version(&edits),
            edits,
        }))
    }

    /// Whether appending the entries of the sends landed at this step would change a
    /// number a part already shows. A send renders inside the tool result that carried
    /// it, so text the model wrote after that result, in the same step, moves one number
    /// on: the session must then move to a new lineage before anything shows it.
    #[cfg(test)]
    fn landing_renumbers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        landed: &[String],
    ) -> Result<bool, Error> {
        let Some(compaction) = self.compaction() else {
            return Ok(false);
        };
        if !session.render_tags {
            return Ok(false);
        }
        let source = self.compaction_source(session_ref, session)?;
        let mut entries = source.messages(0)?;
        let mut bits = Vec::with_capacity(entries.len());
        for (ordinal, _) in &entries {
            bits.push(source.tag_rendered(*ordinal)?);
        }
        let basis = thalamus_runner_core::computed::Basis::new(
            session_ref,
            &session.lineage,
            compaction.tags().anchor(session_ref)?,
        );
        let before = thalamus_runner_core::computed::Numbering::compute(
            basis.clone(),
            &crate::compaction::opencode::stream(&entries, &bits),
        )?;
        for raw in landed {
            let message: Value = serde_json::from_str(raw)?;
            if !entries
                .iter()
                .any(|(_, m)| m["info"]["id"] == message["info"]["id"])
            {
                entries.push((entries.len() as u64, message));
            }
        }
        bits.resize(entries.len(), false);
        let after = thalamus_runner_core::computed::Numbering::compute(
            basis,
            &crate::compaction::opencode::stream(&entries, &bits),
        )?;
        Ok(before.renumbered_by(&after))
    }

    /// The send's text as the model sees it inside the tool result, decided once when
    /// it lands. When the run renders tags, the send's own entry shows its computed
    /// number in front of the text: the entry renders right after the tool result
    /// carrying it, so it takes the number that follows. A read of the entry then
    /// shows the number the model actually received.
    /// `pending` holds the entries of sends landed earlier in this step, which are not
    /// stored yet. Numbering needs the lineage's whole transcript, so this reads it:
    /// landing a send is rare next to the steps that carry it.
    #[cfg(test)]
    fn shown(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        pending: &[String],
        landing_tag_rendered: bool,
        entry: &str,
        text: &str,
    ) -> Result<String, Error> {
        let Some(compaction) = self.compaction() else {
            return Ok(text.to_owned());
        };
        if !session.render_tags || !landing_tag_rendered {
            return Ok(text.to_owned());
        }
        let value: Value = serde_json::from_str(entry)?;
        let mid = value["info"]["id"].as_str().unwrap_or_default().to_owned();
        let source = self.compaction_source(session_ref, session)?;
        let mut current = source.messages(0)?;
        let mut bits = Vec::with_capacity(current.len());
        for (ordinal, _) in &current {
            bits.push(source.tag_rendered(*ordinal)?);
        }
        for raw in pending.iter().map(String::as_str).chain([entry]) {
            let pending: Value = serde_json::from_str(raw)?;
            if !current
                .iter()
                .any(|(_, m)| m["info"]["id"] == pending["info"]["id"])
            {
                current.push((current.len() as u64, pending));
            }
        }
        bits.resize(current.len(), landing_tag_rendered);
        let numbering = thalamus_runner_core::computed::Numbering::compute(
            thalamus_runner_core::computed::Basis::new(
                session_ref,
                &session.lineage,
                compaction.tags().anchor(session_ref)?,
            ),
            &crate::compaction::opencode::stream(&current, &bits),
        )?;
        compaction.tags().expose(session_ref, numbering.highest())?;
        Ok(match numbering.number_of(&mid, "0") {
            Some(number) => cortexkit_role_llm_runner::tags::render_counted_text(number, text),
            None => text.to_owned(),
        })
    }

    /// Lands the held `tool_result` sends this step's fresh tool result can carry.
    /// Returns whether any landed. Callers hold the session's lock.
    ///
    /// The carrier comes from the lineage's newest assistant entry, the only transcript
    /// body read, and the sends' own entries are appended after the existing ones
    /// without loading them.
    #[cfg(test)]
    pub(super) fn land_tool_results(&self, session_ref: &str) -> Result<bool, Error> {
        let Some(mut session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(false);
        };
        if session.expired_at.is_some() {
            return Ok(false);
        }
        let mut sends: Vec<SendRecord> = self.store.read(session_ref, |tx| tx.sends())?;
        if !sends.iter().any(|send| {
            send.lineage == session.lineage
                && send.state == SendState::Accepted
                && send.delivery.is_empty()
                && send.ordered.is_some()
        }) {
            return Ok(false);
        }
        let newest = self
            .store
            .snapshot(session_ref, |tx| tx.newest_assistant(&session.lineage))?;
        let Some((mid, _wire_part, call_key)) = newest
            .and_then(|entry| serde_json::from_str::<Value>(&entry.raw).ok())
            .and_then(|message| carrier(&message))
        else {
            return Ok(false);
        };
        let part = self
            .store
            .snapshot(session_ref, |tx| {
                tx.native_part_position(&session.lineage, &mid, &call_key)
            })?
            .ok_or("native carrier part identity is unavailable")?;
        let runs: Vec<super::read::RunMeta> =
            self.store.read(session_ref, |tx| tx.run_summaries())?;
        // The run whose step carries the sends: the lineage's newest run in progress.
        let carrying = runs.iter().rev().find(|r| {
            r.lineage == session.lineage && matches!(r.state.as_str(), "active" | "pending")
        });
        let now = self.now();
        let native = session
            .host
            .as_ref()
            .map(|h| h.native_id.0.clone())
            .unwrap_or_default();
        // A model step is being sent, so a run is in progress: steer is possible too,
        // and a list naming it before tool_result was already steered.
        let boundary = Boundary::default()
            .with_tool_result()
            .with_run_in_progress();
        let mut changed = Vec::new();
        // Each landed send's entry id and bytes, call key, delivery time and the delivery
        // event it reports, in landing order.
        let mut landed: Vec<(String, String, String, u64, Value)> = Vec::new();
        // Full records of the runs the sends join, the only run records decoded.
        let mut joined: BTreeMap<String, RunRecord> = BTreeMap::new();
        for (index, send) in sends.iter_mut().enumerate() {
            if send.lineage != session.lineage
                || send.state != SendState::Accepted
                || !send.delivery.is_empty()
            {
                continue;
            }
            let Some(ordered) = send.ordered.as_mut() else {
                continue;
            };
            if ordered.expires_at_ms.is_some_and(|at| now >= at)
                || cortexkit_role_llm_runner::delivery_order::choose(
                    &super::delivery::declared_modes(
                        &ordered.modes,
                        &describe_contract(host::RunLimitSupport::default()),
                    ),
                    &boundary,
                ) != Some(Mode::ToolResult)
            {
                continue;
            }
            let Some(text) = send.prompt.take() else {
                continue;
            };
            let intent = match self.store.read(session_ref, |tx| {
                tx.landing_intent::<LandingIntent>(&send.send_id)
            })? {
                Some(intent) => intent,
                None => {
                    let entry_mid = entry_mid(&send.send_id);
                    let intent = LandingIntent {
                        lineage: session.lineage.clone(),
                        tag_rendered: carrying.is_some_and(|r| r.tag_rendered),
                        run_id: carrying.map(|r| r.run_id.clone()),
                        landing: Landing {
                            mid: mid.clone(),
                            part,
                            call_key: call_key.clone(),
                            rendered: String::new(),
                            entry: entry(
                                &send.send_id,
                                &native,
                                &entry_mid,
                                &call_key,
                                &text,
                                now,
                                self.store.delivery_files(&send.delivery_id)?,
                            ),
                            entry_mid,
                            at: now,
                        },
                    };
                    // A retry must tag and append the same entry, even if the process
                    // died before the tag transaction or the final delivery commit.
                    self.store.write(session_ref, |tx| {
                        tx.put_landing_intent(&send.send_id, &intent)
                    })?;
                    intent
                }
            };
            let entry_mid = intent.landing.entry_mid.clone();
            let entry = intent.landing.entry.clone();
            let at = intent.landing.at;
            let pending: Vec<String> = landed.iter().map(|landed| landed.1.clone()).collect();
            let shown = self.shown(
                session_ref,
                &session,
                &pending,
                intent.tag_rendered,
                &entry,
                &text,
            )?;
            let call_key = intent.landing.call_key.clone();
            ordered.landed_as = Some(Mode::ToolResult);
            ordered.tool_result = Some(Landing {
                rendered: format!("{SEPARATOR}{shown}"),
                ..intent.landing
            });
            send.delivery = Mode::ToolResult.as_str().into();
            let delivered = Delivered::new(delivered_as::STEP).with_ref(&call_key);
            send.delivered = Some(delivered.clone());
            // It joins the run whose step carries it, as a steer does.
            if let Some(run_id) = intent.run_id.as_ref() {
                if !joined.contains_key(run_id) {
                    if let Some(run) = self
                        .store
                        .read(session_ref, |tx| tx.run::<RunRecord>(run_id))?
                    {
                        joined.insert(run_id.clone(), run);
                    }
                }
                if let Some(run) = joined.get_mut(run_id) {
                    send.run_id = run.run_id.clone();
                    run.steers.push(send.send_id.clone());
                }
            }
            landed.push((
                entry_mid,
                entry,
                call_key,
                at,
                json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as, "ref": delivered.r#ref}),
            ));
            changed.push(index);
        }
        if changed.is_empty() {
            return Ok(false);
        }
        session.last_activity = now;
        let delivered_as: Vec<String> = landed
            .iter()
            .map(|(_, _, call_key, _, _)| {
                serde_json::to_string(&EntryDelivery::new(Mode::ToolResult).with_call_key(call_key))
                    .expect("an entry delivery is JSON")
            })
            .collect();
        // Each new entry belongs to the run its send now names, and is tagged by that
        // run's frozen policy.
        let owners: Vec<(String, bool)> = changed
            .iter()
            .map(|index| {
                let run_id = sends[*index].run_id.clone();
                let tag_rendered = runs
                    .iter()
                    .find(|r| r.run_id == run_id)
                    .is_some_and(|r| r.tag_rendered);
                (run_id, tag_rendered)
            })
            .collect();
        // A send that lands inside numbered history would change a number already
        // shown. The session moves to a new lineage first, and the sends land there.
        let pending: Vec<String> = landed.iter().map(|landed| landed.1.clone()).collect();
        if self.landing_renumbers(session_ref, &session, &pending)? {
            let old = session.lineage.clone();
            self.renumber_lineage(session_ref, &mut session)?;
            for send in sends.iter_mut().filter(|send| send.lineage == old) {
                send.lineage = session.lineage.clone();
            }
            for run in joined.values_mut().filter(|run| run.lineage == old) {
                run.lineage = session.lineage.clone();
            }
        }
        // Recorded before the view goes out: the step that sends it replays from here.
        self.store.write(session_ref, |tx| {
            let entries: Vec<super::store::transcript::NewEntry<'_>> = landed
                .iter()
                .zip(&delivered_as)
                .zip(&owners)
                .map(|(((_, entry, _, at, _), delivered_as), (run_id, tag_rendered))| {
                    super::store::transcript::NewEntry {
                        raw: entry,
                        written_at: *at,
                        run_id: Some(run_id),
                        delivered_as: Some(delivered_as),
                        tag_rendered: *tag_rendered,
                    }
                })
                .collect();
            let start = tx.append_transcript(&session, &entries)?;
            tx.put_session(&session, now)?;
            for index in &changed {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
                tx.finish_landing_intent(&sends[*index].send_id)?;
            }
            for run in joined.values() {
                tx.put_run(&run.run_id, run)?;
            }
            for (offset, (mid, _, _, _, delivered)) in landed.iter().enumerate() {
                tx.event(json!({"event": "message", "ordinal": start + offset as u64, "mid": mid, "role": "user"}));
                tx.event(delivered.clone());
            }
            Ok(())
        })?;
        Ok(true)
    }
}
