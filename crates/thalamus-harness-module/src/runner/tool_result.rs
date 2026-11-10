//! A send delivered with a tool result (contract §9.7): the record of where it landed
//! ([`Landing`]), the view edits that replay its text for a shim that applies view
//! edits, and the shim's step evidence. Every host now lands such a send itself on the
//! model request that carries the result (`request_rides`); OpenCode 1's plugin, which
//! appended it to the tool part's stored output and proved each append with a step's
//! `landings`, is gone, so no step reports landings any more.
use super::*;
use crate::bridge::shim::{Edit, Field};
use cortexkit_role_llm_runner::{delivery_order::Mode, send::delivered_as};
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
/// session's stored rows while its turn runs: the newest assistant message holds tool
/// calls and has not finished, or finished asking for their results. (OpenCode 1 also
/// stored the next step's assistant message before writing it; no host stores an
/// unfinished message now.)
pub(super) fn due(rows: &[super::read::Row]) -> bool {
    let Some(newest) = rows
        .iter()
        .rev()
        .find(|r| !r.summary && !r.marker && r.role == "assistant")
    else {
        return false;
    };
    !newest.tool_calls.is_empty()
        && (!newest.completed || newest.finish.as_deref() == Some("tool-calls"))
}

/// The id of a send's own transcript entry. Send ids are unique within a session.
pub(super) fn entry_mid(send_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(send_id.as_bytes());
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("thalamus-send-{hex}")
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

/// The edits that replay each delivered send's text in the lineage. Only OpenCode 1's
/// entries held a send's files as `parts`, inserted after the result as a message of
/// their own; no other host's ride entry has them there.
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
            // A step's `landings` were OpenCode 1's plugin's proof that it appended a send
            // to a tool part's output. No host reports them now: Pi's extension sends a
            // step's `included_through_mid` only, and the other hosts send no steps.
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
