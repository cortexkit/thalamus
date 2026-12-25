//! A send delivered with a tool result (contract §9.7): the record of where it landed
//! ([`Landing`]), the view edits that replay its text for a shim that applies view
//! edits, and the sends a model step went out without. Every host lands such a send
//! itself on the model request that carries the result (`request_rides`).
use super::*;
use crate::bridge::shim::{Edit, Field};
use cortexkit_role_llm_runner::delivery_order::Mode;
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

/// How a send went out with a tool result, decided once at the step that sent it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Landing {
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
        && (!newest.completed
            || newest.finish.as_deref() == Some("tool-calls")
            || calls_a_plan_tool(newest))
}

/// Whether an Antigravity reply calls a plan tool. The agent stores no finish reason, and a
/// result of one of its own tools can carry no send, as the module doesn't answer that call.
fn calls_a_plan_tool(reply: &super::read::Row) -> bool {
    use crate::neutral::antigravity::plan_tool_name;
    reply.finish.is_none()
        && serde_json::from_str::<Value>(reply.raw.get()).is_ok_and(|body| {
            super::read::gemini_body(&body)
                && body["parts"].as_array().is_some_and(|parts| {
                    parts.iter().any(|part| {
                        part["functionCall"]["name"]
                            .as_str()
                            .is_some_and(|name| plan_tool_name(name).is_some())
                    })
                })
        })
}

/// The id of a send's own transcript entry. Send ids are unique within a session.
pub fn entry_mid(send_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(send_id.as_bytes());
    let hex: String = digest[..12].iter().map(|b| format!("{b:02x}")).collect();
    format!("thalamus-send-{hex}")
}

/// The landings of a lineage's sends, in the order they were delivered.
pub fn landings<'a>(sends: &'a [SendRecord], lineage: &str) -> Vec<(&'a SendRecord, &'a Landing)> {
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

/// A view's version once tool-result appends ride on it: 52 bits of a digest of the
/// edits sent to the shim. The same edits keep the same version even if the engine's
/// version changed. Different edits ordinarily change the version, but the digest
/// is truncated and can collide.
pub(super) fn version(edits: &[Edit]) -> u64 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(serde_json::to_vec(edits).expect("edits are JSON"));
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    APPEND_VERSION_BIT | (u64::from_be_bytes(bytes) & (APPEND_VERSION_BIT - 1))
}

impl Runner {
    /// Record the tool-result sends a model step went out without (`passed`): each
    /// waits for a later tool result.
    pub(super) fn window_step_evidence(
        &self,
        tx: &mut store::Tx<'_>,
        steps: &[crate::bridge::shim_v4::Step],
    ) -> rusqlite::Result<()> {
        let mut sends: Vec<SendRecord> = tx.live_sends()?;
        let mut known: BTreeSet<_> = sends
            .iter()
            .filter_map(|send| proof_id(send).map(str::to_owned))
            .collect();
        for id in steps.iter().flat_map(|step| &step.passed) {
            if known.insert(id.clone()) {
                if let Some(send) = tx.send_by_proof(id)? {
                    sends.push(send);
                }
            }
        }
        let mut changed = BTreeSet::new();
        for id in steps.iter().flat_map(|step| &step.passed) {
            if let Some((index, send)) = sends.iter_mut().enumerate().find(|(_, send)| {
                has_proof(send, id) && send.state == SendState::Accepted && send.delivery.is_empty()
            }) {
                if let Some(order) = send.ordered.as_mut() {
                    order.tool_result_passed = true;
                    order.staged = false;
                }
                changed.insert(index);
            }
        }
        for index in changed {
            tx.put_send(&sends[index].send_id, &sends[index])?;
        }
        Ok(())
    }
}
