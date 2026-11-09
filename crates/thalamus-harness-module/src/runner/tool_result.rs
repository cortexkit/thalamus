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
    /// The send's ride forms: its delivery list restricted to `tool_result`,
    /// `turn_system` and `turn_system_cleared`, in list order, as the compaction contract
    /// lists them on the carrying tool part. Recorded only by the runners that render a
    /// ride with the llm-runner contract's shared `rides` helper, so it also tells a ride
    /// landed before them, whose bytes keep their old placement, from one landed since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forms: Option<Vec<cortexkit_role_compaction::part::RideForm>>,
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

/// A landed send as the compaction contract lists it in its carrying tool part's
/// `delivered` list: its sender, its plan template when it has one, and its text, the
/// bytes after the separator that a ride renders after the result. A ride landed with
/// its forms recorded also names its send and its forms; one landed before never gains
/// them, since its entry was already served without them. `None` for a send that
/// isn't an ordered one, which never lands.
pub(super) fn delivered_item(
    send: &SendRecord,
    landing: &Landing,
) -> Option<cortexkit_role_compaction::part::Delivered> {
    let ordered = send.ordered.as_ref()?;
    let text = landing
        .rendered
        .strip_prefix(SEPARATOR)
        .unwrap_or(&landing.rendered);
    let mut item = cortexkit_role_compaction::part::Delivered::new(&ordered.sender, text);
    if let Some(template) = &ordered.template {
        item = item.with_template(template);
    }
    if let Some(forms) = &landing.forms {
        item = item.with_send_id(&send.send_id).with_forms(forms.clone());
    }
    Some(item)
}

/// A send's ride forms: its delivery list restricted to the forms a ride can take
/// (`tool_result`, `turn_system` and `turn_system_cleared`), in list order (llm-runner
/// `tool_result` delivery; compaction's `Delivered.forms`).
pub(super) fn ride_forms(modes: &[Mode]) -> Vec<cortexkit_role_compaction::part::RideForm> {
    use cortexkit_role_compaction::part::RideForm;
    modes
        .iter()
        .filter_map(|mode| match mode {
            Mode::ToolResult => Some(RideForm::ToolResult),
            Mode::TurnSystem => Some(RideForm::TurnSystem),
            Mode::TurnSystemCleared => Some(RideForm::TurnSystemCleared),
            _ => None,
        })
        .collect()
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
                // Only the carrier's run is wanted: its index row holds it, so no body is
                // read from the harness in this write.
                let carrier = tx.entry_index_by_mid(&session.lineage, &applied.mid)?;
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
                        // OpenCode 1's rides go out as the shim's own append edits, not
                        // through a render plan.
                        forms: None,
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
}
