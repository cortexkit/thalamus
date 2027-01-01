//! Neutral tool-call pages backed by the runner's ingested host records.
use super::store::entry_codec::{CallState, EntryCodec, StoredCall};
use super::store::pre_tool::PreTool;
use super::store::tool_call_records::{RecordedDispatch, ToolCallRecord};
use super::*;
use cortexkit_role_llm_runner::tool_calls::{
    outcomes, RunToolCall, ToolCallsPage, ToolCallsRequest,
};

/// How many passes `run.tool_calls` makes while the session changes each time the lock
/// is released for the harness to serve the run's messages, before it refuses the read as
/// transient for the caller to ask again.
const CALL_PASSES: u32 = 6;
const CALL_PAUSE: std::time::Duration = std::time::Duration::from_millis(20);

/// The module a tool call went to: the session's native-tool registration that serves
/// the call's tool name. The module's native-tool lane routes every call of a
/// registered name to that registration's module (`NativeTools::execute`); a name no
/// registration serves is one of the host's own tools, dispatched to no module.
fn dispatched_to(name: &str, registrations: &[Registration]) -> Option<String> {
    registrations
        .iter()
        .find(|r| r.names.iter().any(|n| n == name))
        .map(|r| r.module_id.clone())
}

/// Whether the host handed the call to its tool. A call the model is still writing may
/// still change its input; a running, answered, failed or cut-off call was handed over,
/// except one the runner blocked at the run's step limit, which never reached its tool.
fn dispatched(call: &StoredCall) -> bool {
    matches!(
        call.state,
        CallState::Running | CallState::Completed | CallState::Failed | CallState::CutOff
    )
}

fn call(stored: &StoredCall, outcome: &str, ordinal: u64) -> RunToolCall {
    let mut call = RunToolCall::new(
        stored.tool_call_id.as_str(),
        stored.name.as_str(),
        stored.input.clone(),
        outcome,
        ordinal,
    );
    call.call_key = stored.call_key.clone();
    call
}

/// Match the admission gate's removal sentences against the requested tool. Only trust
/// them without a dispatch, since a dispatched tool may return any text.
fn plan_removal_refusal(name: &str, text: Option<&str>) -> bool {
    text.is_some_and(|text| {
        text == cortexkit_role_llm_runner::plan_notes::tool_removal(name)
            || super::plan_notes::is_moved_removal(name, name, text)
    })
}

/// The calls of a finished message the runner has ingested, at transcript `ordinal`,
/// read through the session's entry codec, which knows where its harness keeps a
/// message's tool calls.
pub(super) fn calls(
    tx: &store::Tx<'_>,
    codec: &dyn EntryCodec,
    message: &Value,
    ordinal: u64,
    registrations: &[Registration],
    names: &model_names::ModelNames,
) -> rusqlite::Result<Vec<RunToolCall>> {
    codec
        .tool_calls(message)
        .iter()
        .enumerate()
        .map(|(position, stored)| {
            let removed = stored.state == CallState::Failed
                && plan_removal_refusal(
                    &stored.name,
                    stored
                        .result
                        .as_ref()
                        .and_then(|error| error["message"].as_str()),
                );
            let refused = if let (true, Some(key)) = (removed, &stored.call_key) {
                tx.call_dispatch(key)?.is_none()
            } else {
                false
            };
            let (outcome, result) = match stored.state {
                CallState::NotExecuted => (outcomes::NOT_EXECUTED, stored.result.as_ref()),
                CallState::Completed => (outcomes::SUCCEEDED, stored.result.as_ref()),
                CallState::Failed if refused => (outcomes::REFUSED, stored.result.as_ref()),
                CallState::Failed => (outcomes::FAILED, stored.result.as_ref()),
                // Cut off with a final message: it may or may not have run, and it will
                // never answer.
                CallState::CutOff => (outcomes::INDETERMINATE, None),
                // The host does not expose a durable dispatch intent. An unfinished
                // native call is unknown, not proof that a provider executed it.
                CallState::Writing | CallState::Running => ("pending", None),
            };
            let mut call = call(stored, outcome, ordinal).with_position(position as u32);
            call.name = names.of_keyed_call(tx, &stored.name, stored.call_key.as_deref())?;
            call.result_bytes =
                result.map(|v| serde_json::to_vec(v).expect("stored result is JSON").len() as u64);
            if result.is_some() {
                call.result_ordinal = Some(ordinal);
            }
            if !refused && dispatched(stored) {
                call.dispatched_to = dispatched_to(&call.name, registrations);
            }
            Ok(call)
        })
        .collect()
}

/// The text of a stored `tool_result` block: its `content` when that is a string, or the
/// text of the one text block its content array holds. `None` for any other content.
pub(super) fn result_text(block: &Value) -> Option<&str> {
    match &block["content"] {
        Value::String(text) => Some(text),
        Value::Array(parts) => match parts.as_slice() {
            [part] if part["type"] == "text" => part["text"].as_str(),
            _ => None,
        },
        _ => None,
    }
}

/// Why a Claude Code call never ran, when the `tool_result` Claude Code stored for it is
/// an error holding one of the fixed texts this module's MCP gate refuses a call with:
/// `not_executed` for a call past the run's step limit, and `denied` for a call of a tool
/// the plan doesn't name or whose `tool_use` id the gate couldn't key. The gate answers
/// with these same constants, so the two can't drift. `None` for any other result, a
/// tool's own error included, which says nothing about whether it ran.
pub fn gate_refusal(block: &Value) -> Option<&'static str> {
    if block["is_error"] != true {
        return None;
    }
    refusal_of(result_text(block)?)
}

/// [`gate_refusal`], for the error text alone.
fn refusal_of(text: &str) -> Option<&'static str> {
    use store::entry_codec::{
        anthropic_formats::{AMBIGUOUS, NOT_FOUND},
        TOOL_NOT_SELECTED,
    };
    if matches!(
        text,
        crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT
            | super::structured::SKIPPED
            | crate::head_tools::NEVER_EXECUTED
    ) {
        return Some(outcomes::NOT_EXECUTED);
    }
    [TOOL_NOT_SELECTED, AMBIGUOUS, NOT_FOUND]
        .contains(&text)
        .then_some(cortexkit_role_llm_runner::live::tool_outcomes::DENIED)
}

/// Why calls of a rebuilt list were refused, by the ordinal of the message and the call's id.
type Refusals = BTreeMap<(u64, String), String>;

/// List `call` as the plan's checks left it: with the arguments it was sent with, or as never
/// sent, with the reason kept in `refusals`. A refused call keeps the arguments the model wrote.
fn apply_checks(call: &mut RunToolCall, checked: &PreTool, refusals: &mut Refusals) {
    use cortexkit_role_llm_runner::errors::tool_result_reasons::PRE_TOOL_DENIED;
    if let Some(args) = &checked.args {
        call.args = args.clone();
    }
    if let Some(why) = &checked.refused {
        let refused = if why == PRE_TOOL_DENIED {
            outcomes::REFUSED
        } else {
            outcomes::NOT_EXECUTED
        };
        // An open call takes its outcome from the host's stored result, as every call does.
        if call.outcome != outcomes::INDETERMINATE && call.outcome != "pending" {
            call.outcome = refused.to_owned();
        }
        call.dispatched_to = None;
        call.tool_route = None;
        refusals.insert((call.ordinal, call.tool_call_id.clone()), why.clone());
    }
}

/// The size of what a call's record holds as its answer, in the record's own encoding:
/// its provider's answer to the call's withdrawal when it was stopped while held, else its
/// outcome.
fn record_bytes(record: &ToolCallRecord) -> Option<u64> {
    record
        .withdrawal
        .as_ref()
        .or(record.outcome.as_ref())
        .map(|answer| answer.to_string().len() as u64)
}

/// What became of a Claude Code call, from the first of these that tells:
/// - its record, while the record holds the call's outcome (`succeeded` when its provider
///   completed it unstopped with a result that doesn't read as failed, else `failed`) or the
///   call is still running or has no known result (`indeterminate`);
/// - otherwise (a tombstoned record, whose outcome Claude Code's own result now carries,
///   or no record: the call never reached the gate, or ran before calls were recorded, or
///   its tombstone was pruned) the `tool_result` Claude Code stored for it: `not_executed`
///   when its permission was refused or the module's gate refused it ([`gate_refusal`]),
///   `failed` for an error, `succeeded` otherwise;
/// - `indeterminate`, no result, when nothing is stored for it.
///
/// A missing record alone never makes a call `not_executed`. A record that was not
/// tombstoned because its outcome differs from the stored result (a call stopped, then
/// settled by a late result) is what this answers, not the stored result the model read.
/// That is why a kept record's own error flag takes priority over the stored result's flag.
pub(super) fn anthropic_outcome(
    record: Option<&ToolCallRecord>,
    stored: Option<&Value>,
    permission: Option<&crate::bridge::shim_v4::PermissionDecisionFacts>,
) -> &'static str {
    use super::store::tool_call_records::CallState as Recorded;
    match record.map(|record| (record, record.state)) {
        Some((record, Recorded::Done)) => {
            if record.reads_as_succeeded() {
                outcomes::SUCCEEDED
            } else {
                outcomes::FAILED
            }
        }
        Some((_, Recorded::Dispatched | Recorded::Held | Recorded::Unknown)) => {
            outcomes::INDETERMINATE
        }
        Some((_, Recorded::Tombstone)) | None => {
            let Some(stored) = stored else {
                return outcomes::INDETERMINATE;
            };
            let refused = permission.is_some_and(|permission| permission.decision != "accept")
                || gate_refusal(stored).is_some();
            if refused {
                outcomes::NOT_EXECUTED
            } else if stored["is_error"] == true {
                outcomes::FAILED
            } else {
                outcomes::SUCCEEDED
            }
        }
    }
}

/// `run.tool_calls` measures the result in its stored encoding, not as display text.
fn anthropic_result_bytes(record: Option<&ToolCallRecord>, stored: Option<&Value>) -> Option<u64> {
    use super::store::tool_call_records::CallState as Recorded;
    match record.map(|record| (record, record.state)) {
        Some((record, Recorded::Done)) => record_bytes(record),
        Some((_, Recorded::Dispatched | Recorded::Held | Recorded::Unknown)) => None,
        Some((_, Recorded::Tombstone)) | None => stored.map(|stored| {
            serde_json::to_vec(&stored["content"])
                .expect("a stored result is JSON")
                .len() as u64
        }),
    }
}

/// The `tool_use` blocks of a stored Anthropic message, in block order.
fn tool_uses(message: &Value) -> impl Iterator<Item = &Value> {
    message["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "tool_use")
}

/// The `tool_result` block for call `id` that a stored Anthropic message holds.
fn result_block<'a>(message: &'a Value, id: &str) -> Option<&'a Value> {
    message["content"]
        .as_array()?
        .iter()
        .find(|block| block["type"] == "tool_result" && block["tool_use_id"] == id)
}

/// The result message of Pi journal entry `entry` when it is the `toolResult` Pi stored
/// for call `id`.
fn pi_result<'a>(entry: &'a Value, id: &str) -> Option<&'a Value> {
    let message = &entry["message"];
    (message["role"] == "toolResult" && message["toolCallId"] == id).then_some(message)
}

/// What became of a Pi call, from what Pi stored for it. `keyed` says whether Pi handed
/// the call to execution: Pi runs every call of a reply that stopped to use tools, and no
/// other reply's (`call_identity::CallKeys::pi`). `result` is the `toolResult` message Pi
/// stored for the call, if any.
/// - A call Pi never handed to execution never ran: `not_executed`, whatever Pi stored.
/// - Otherwise its stored result decides: a pre-dispatch limit refusal or a sibling
///   skipped after `submit_result` is `not_executed`; an execution error is `failed`;
///   a normal result is `succeeded`.
/// - A call handed to execution with no stored result is still out, or its turn ended
///   without one: it may or may not have run, so it is `indeterminate`. The module's own
///   record of the call may already hold its outcome, but until Pi stores the result the
///   call stays open, as an OpenCode 2 call does until its reply is stored.
pub(super) fn pi_outcome(keyed: bool, dispatched: bool, result: Option<&Value>) -> &'static str {
    match result {
        _ if !keyed => outcomes::NOT_EXECUTED,
        Some(result)
            if !dispatched
                && result["isError"] == true
                && match result_text(result) {
                    Some(
                        crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT
                        | crate::head_tools::NEVER_EXECUTED,
                    ) => true,
                    // Pi stores the gate's refusal as a single text block in an error result.
                    Some(super::structured::SKIPPED) => result["content"].is_array(),
                    _ => false,
                } =>
        {
            outcomes::NOT_EXECUTED
        }
        Some(result) if result["isError"] == true => outcomes::FAILED,
        Some(_) => outcomes::SUCCEEDED,
        None => outcomes::INDETERMINATE,
    }
}

/// What Antigravity's agent puts before a tool's error when it answers the model.
const STEP_EXECUTION_ERROR: &str = "Encountered error in tool execution: ";
/// What it answers a call it never sent anywhere, because the call names no tool or its
/// arguments don't fit one.
const STEP_VALIDATION_ERROR: &str = "Encountered error in tool validation: ";
/// How it says that the hook, which keeps the agent's own tools off, refused a call.
const STEP_HOOK_REFUSAL: &str = "tool call denied by pre-tool hook";

/// The answer step `step` of Antigravity's agent holds for call `id`; `Some(None)` for a
/// call that ended without one.
fn step_answer<'a>(step: &'a Value, id: &str) -> Option<Option<&'a Value>> {
    (step["kind"] == "tool" && step["toolCallId"] == id).then(|| {
        step["parts"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|part| part["functionResponse"].get("response"))
    })
}

/// What became of an Antigravity call, by the rules of [`anthropic_outcome`]: what its
/// record says, unless there is none or it is a tombstone; then the answer the agent stored.
fn step_outcome(record: Option<&ToolCallRecord>, answer: Option<&Value>) -> &'static str {
    use super::store::tool_call_records::CallState as Recorded;
    if record.is_some_and(|record| record.state != Recorded::Tombstone) {
        return anthropic_outcome(record, None, None);
    }
    let Some(answer) = answer else {
        return outcomes::INDETERMINATE;
    };
    let Some(error) = answer["error"].as_str() else {
        return outcomes::SUCCEEDED;
    };
    let ran = error.strip_prefix(STEP_EXECUTION_ERROR);
    // Without a record the module never sent the call to a tool.
    let refused = record.is_none()
        && (error.starts_with(STEP_VALIDATION_ERROR)
            || ran.is_some_and(|text| {
                refusal_of(text).is_some() || text.starts_with(STEP_HOOK_REFUSAL)
            }));
    if refused {
        outcomes::NOT_EXECUTED
    } else {
        outcomes::FAILED
    }
}

/// The calls the host reported running for run `run_id` from replies the runner hasn't
/// stored yet, each with the reply holding it, as the runner kept them from the host's
/// tool events (`put_live_call`): their names, arguments, positions and the ordinal each
/// reply will take. They are in the order they are listed in: by that ordinal, then
/// reply, then position. Each is `indeterminate` with no stored result, since the reply
/// that will hold its result isn't stored. A reply that is stored, or whose calls the
/// run's call records already hold, is left out: its calls are listed from there.
fn unstored_live_calls(
    tx: &store::Tx<'_>,
    lineage: &str,
    run_id: &str,
) -> rusqlite::Result<Vec<(String, RunToolCall)>> {
    let mut live = Vec::new();
    for (mid, mut call) in tx.live_calls(run_id)? {
        if tx.records_call_of(run_id, &mid)? || tx.entry_ordinal(lineage, &mid)?.is_some() {
            continue;
        }
        call.outcome = outcomes::INDETERMINATE.into();
        call.result_bytes = None;
        call.result_ordinal = None;
        live.push((mid, call));
    }
    live.sort_by(|(a_mid, a), (b_mid, b)| {
        (a.ordinal, a_mid, a.position).cmp(&(b.ordinal, b_mid, b.position))
    });
    Ok(live)
}

/// One stored entry of a run's window, its body read back.
struct WindowEntry {
    ordinal: u64,
    mid: String,
    role: String,
    /// Whether the run wrote it.
    ours: bool,
    /// `None` when the harness no longer holds it as it was served.
    message: Option<Value>,
}

/// One call a Claude Code run's stored replies hold.
struct StoredUse {
    ordinal: u64,
    position: u32,
    mid: String,
    id: String,
    name: String,
    input: Value,
    /// The stored result and the ordinal of the message holding it.
    stored: Option<(u64, Value)>,
}

impl Runner {
    /// Run `run`'s stored entries, the entries between them and the one after its last
    /// ([`store::Tx::run_entry_window`]), each with its body read back from the harness
    /// with the session's lock, held in `guard`, released ([`Runner::fill_each_unlocked`]).
    /// A reply of the run that can't be read as served may hold calls a list built from
    /// the window would leave out, so the whole read is refused `served_bytes_changed`,
    /// naming it.
    async fn run_window(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Vec<WindowEntry>, Refusal> {
        let (window, read) = self.store.snapshot(session_ref, |tx| {
            let mut window = tx.run_entry_window(&session.lineage, &run.run_id)?;
            let read = tx.body_read(&mut window)?;
            Ok((window, read))
        })?;
        let places: Vec<(u64, String, String, bool)> = window
            .iter()
            .map(|entry| {
                (
                    entry.ordinal,
                    entry.mid.clone(),
                    entry.role.clone(),
                    entry.run_id.as_deref() == Some(run.run_id.as_str()),
                )
            })
            .collect();
        let filled = self
            .fill_each_unlocked(session_ref, guard, window, read)
            .await?
            .map_err(|error| Refusal::from(Box::new(error) as Error))?;
        let mut held = Vec::with_capacity(places.len());
        for ((ordinal, mid, role, ours), entry) in places.into_iter().zip(filled) {
            let message = match entry {
                Some(entry) => Some(
                    serde_json::from_str::<Value>(&entry.raw)
                        .map_err(|_| Refusal::transient("a stored message is not JSON"))?,
                ),
                None if ours && role == "assistant" => {
                    tracing::warn!(target: "runner", session = %session_ref, mid = %mid,
                        "a call's message is gone or changed in the harness's store; refusing its run's calls");
                    return Err(Refusal::new(
                        "served_bytes_changed",
                        "the harness no longer holds the message as served",
                        Some(json!({"mid": mid})),
                    ));
                }
                None => None,
            };
            held.push(WindowEntry {
                ordinal,
                mid,
                role,
                ours,
                message,
            });
        }
        Ok(held)
    }

    /// The schema pin of the tool definition Claude Code call `key` was dispatched under,
    /// for as long as its record is kept, tombstoned or not. A call never dispatched (one
    /// refused before the gate sent it, or that never reached the gate) has none, and
    /// neither has one whose tombstone was pruned: pins are never empty.
    pub(super) fn claude_call_pin(
        &self,
        session_ref: &str,
        key: &str,
    ) -> Result<Option<String>, Refusal> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.tool_call_record(key))?
            .filter(|record| record.refused().is_none())
            .map(|record| record.schema_pin)
            .filter(|pin| !pin.is_empty()))
    }

    /// A Claude Code run's calls, rebuilt at each read from what Claude Code and the
    /// runner hold, never copied: every `tool_use` the run's stored replies hold, once
    /// each, in stored order (message order, then block order), keyed
    /// `<message id>/<tool_use id>`, each with what became of it ([`anthropic_outcome`]),
    /// or, while the run goes on, `indeterminate` until Claude Code has stored its result.
    /// While the run goes on, the calls already sent to their tools from the reply
    /// Claude Code is still writing follow, `indeterminate`, at the ordinal that reply
    /// will take: Claude Code's request journal stores a reply only once the next request
    /// carries it, after its calls ran.
    async fn anthropic_calls(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        refusals: &mut Refusals,
    ) -> Result<Vec<RunToolCall>, Refusal> {
        let held = self.run_window(session_ref, session, run, guard).await?;
        let mut uses = Vec::new();
        for (index, entry) in held.iter().enumerate() {
            if !entry.ours || entry.role != "assistant" {
                continue;
            }
            let Some(message) = &entry.message else {
                continue;
            };
            for (position, block) in tool_uses(message).enumerate() {
                let id = block["id"].as_str().unwrap_or_default().to_owned();
                // The result is in a user message before the next reply.
                let stored = held[index + 1..]
                    .iter()
                    .take_while(|later| later.role != "assistant")
                    .find_map(|later| {
                        let found = result_block(later.message.as_ref()?, &id)?;
                        Some((later.ordinal, found.clone()))
                    });
                uses.push(StoredUse {
                    ordinal: entry.ordinal,
                    position: position as u32,
                    mid: entry.mid.clone(),
                    name: block["name"].as_str().unwrap_or_default().to_owned(),
                    input: block.get("input").cloned().unwrap_or(Value::Null),
                    id,
                    stored,
                });
            }
        }
        let mids: Vec<&str> = {
            let mut mids: Vec<&str> = uses.iter().map(|call| call.mid.as_str()).collect();
            mids.dedup();
            mids
        };
        let running = !run.terminal();
        let (facts, records, open, end) = self.store.snapshot(session_ref, |tx| {
            let facts = if mids.is_empty() {
                std::collections::HashMap::new()
            } else {
                tx.content_reader()?
                    .entry_facts(&mids)
                    .map_err(rusqlite::Error::InvalidParameterName)?
            };
            let records = uses
                .iter()
                .map(|call| tx.tool_call_record(&format!("{}/{}", call.mid, call.id)))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            // The calls out from a reply not stored yet, with that reply as Claude Code's
            // file holds it so far, which names their arguments and order.
            let mut open = Vec::new();
            if running {
                for record in tx.open_tool_call_records()? {
                    let Some((mid, _)) = record.call_key.split_once('/') else {
                        continue;
                    };
                    if tx.entry_ordinal(&session.lineage, mid)?.is_some() {
                        continue;
                    }
                    let reply = tx
                        .content_reader()?
                        .messages(&[mid])
                        .map_err(rusqlite::Error::InvalidParameterName)?
                        .remove(mid);
                    open.push((record, reply));
                }
            }
            let end = tx.entry_catalog(&session.lineage)?.end;
            Ok((facts, records, open, end))
        })?;
        let mut calls = Vec::with_capacity(uses.len() + open.len());
        let names = model_names::ModelNames::for_session(session);
        for (call, record) in uses.iter().zip(&records) {
            let bare = super::output_refs::claude_code_tool_name(&call.name);
            let name = record
                .as_ref()
                .map_or_else(|| names.plan_name(bare), |record| &record.tool);
            let permission = facts
                .get(&call.mid)
                .and_then(|facts| {
                    facts
                        .tool_calls
                        .iter()
                        .find(|facts| facts.call_id == call.id)
                })
                .and_then(|facts| facts.permission_decision.as_ref());
            // While the run goes on, a call whose result Claude Code hasn't stored yet is
            // open, whatever its record says: a finished call names the entry holding its
            // result (`result_ordinal`), and its record ends as soon as its tool answers,
            // before Claude Code's next request stores the result.
            let (outcome, bytes) = if running && call.stored.is_none() {
                (outcomes::INDETERMINATE, None)
            } else {
                let record = record.as_ref();
                let stored = call.stored.as_ref().map(|(_, block)| block);
                let outcome = if record.is_none()
                    && stored.is_some_and(|result| {
                        result["is_error"] == true
                            && plan_removal_refusal(&call.name, result_text(result))
                    }) {
                    outcomes::REFUSED
                } else {
                    anthropic_outcome(record, stored, permission)
                };
                (outcome, anthropic_result_bytes(record, stored))
            };
            let mut listed = RunToolCall::new(
                call.id.as_str(),
                name,
                call.input.clone(),
                outcome,
                call.ordinal,
            )
            .with_position(call.position)
            .with_call_key(format!("{}/{}", call.mid, call.id));
            listed.result_bytes = bytes;
            // A call still out, or that may have run with its result lost, is open: its
            // result, should Claude Code have stored one, isn't the call's.
            if outcome != outcomes::INDETERMINATE {
                listed.result_ordinal = call.stored.as_ref().map(|(ordinal, _)| *ordinal);
            }
            listed.dispatched_to = match record {
                Some(record) => Some(record.provider.clone()),
                // A call from before calls were recorded, or whose tombstone was pruned,
                // ran in the module serving its tool.
                None if matches!(outcome, outcomes::SUCCEEDED | outcomes::FAILED) => {
                    dispatched_to(&call.name, &session.registrations)
                }
                None => None,
            };
            if let Some(checked) = record.as_ref().and_then(|record| record.pre_tool.as_ref()) {
                apply_checks(&mut listed, checked, refusals);
            }
            calls.push(listed);
        }
        let mut out: Vec<(String, u32, RunToolCall)> = Vec::new();
        for (record, reply) in open {
            let Some((mid, id)) = record.call_key.split_once('/') else {
                continue;
            };
            let block = reply.as_ref().and_then(|reply| {
                tool_uses(reply)
                    .enumerate()
                    .find(|(_, block)| block["id"] == id)
                    .map(|(position, block)| (position as u32, block.get("input").cloned()))
            });
            // Arguments come from the reply, or from the record for a call that keeps
            // them; a call with neither can't be listed with its arguments yet.
            let (position, input) = match block {
                Some((position, Some(input))) => (position, input),
                Some((position, None)) => match &record.args {
                    Some(args) => (position, args.clone()),
                    None => continue,
                },
                None => continue,
            };
            let mut listed = RunToolCall::new(
                id,
                record.tool.as_str(),
                input,
                outcomes::INDETERMINATE,
                end,
            )
            .with_position(position)
            .with_call_key(record.call_key.as_str());
            listed.dispatched_to = Some(record.provider.clone());
            if let Some(checked) = &record.pre_tool {
                apply_checks(&mut listed, checked, refusals);
            }
            out.push((mid.to_owned(), position, listed));
        }
        out.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        calls.extend(out.into_iter().map(|(_, _, call)| call));
        Ok(calls)
    }

    /// An Antigravity run's calls, rebuilt at each read from the agent's stored steps and
    /// the module's records: every `functionCall` the run's stored replies hold, once each,
    /// in stored order, with the key `session.read` serves for it and what became of it
    /// ([`step_outcome`]). The agent stores each result as a step of its own after the
    /// reply. While the run goes on, a call without a stored result is `indeterminate`. The
    /// agent stores a reply before it runs the reply's calls, so no call is ever out from a
    /// reply that isn't stored.
    async fn step_calls(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        refusals: &mut Refusals,
    ) -> Result<Vec<RunToolCall>, Refusal> {
        let held = self.run_window(session_ref, session, run, guard).await?;
        let keys = super::call_identity::CallKeys::of(session);
        let running = !run.terminal();
        let names = model_names::ModelNames::for_session(session);
        Ok(self.store.snapshot(session_ref, |tx| {
            let mut calls = Vec::new();
            for (index, entry) in held.iter().enumerate() {
                let Some(message) = entry
                    .message
                    .as_ref()
                    .filter(|_| entry.ours && entry.role == "assistant")
                else {
                    continue;
                };
                let made = message["parts"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|part| part.get("functionCall"));
                for (position, made) in made.enumerate() {
                    let id = made["id"].as_str().unwrap_or_default();
                    let stored_name = made["name"].as_str().unwrap_or_default();
                    let name = crate::neutral::antigravity::reader_tool_name(stored_name);
                    let keyed = keys.step_call(tx, &entry.mid, id)?;
                    let record = keyed.recorded(|key| tx.tool_call_record(key))?;
                    let plan_name = record
                        .as_ref()
                        .map_or_else(|| names.plan_name(name), |record| &record.tool);
                    // Model ids can repeat, so only a step before the next reply counts.
                    let stored = held[index + 1..]
                        .iter()
                        .take_while(|later| later.role != "assistant")
                        .find_map(|later| {
                            let answer = step_answer(later.message.as_ref()?, id)?;
                            Some((later.ordinal, answer))
                        });
                    let answer = stored.and_then(|(_, answer)| answer);
                    let outcome = if running && stored.is_none() {
                        outcomes::INDETERMINATE
                    } else if record.is_none()
                        && answer
                            .and_then(|answer| answer["error"].as_str())
                            .and_then(|error| error.strip_prefix(STEP_EXECUTION_ERROR))
                            .is_some_and(|text| plan_removal_refusal(name, Some(text)))
                    {
                        outcomes::REFUSED
                    } else {
                        step_outcome(record.as_ref(), answer)
                    };
                    let mut call = RunToolCall::new(
                        id,
                        plan_name,
                        made.get("args").cloned().unwrap_or_else(|| json!({})),
                        outcome,
                        entry.ordinal,
                    )
                    .with_position(position as u32);
                    if outcome != outcomes::INDETERMINATE {
                        call.result_bytes = answer
                            .map(|answer| answer.get("output").unwrap_or(&answer["error"]))
                            .map(|text| text.to_string().len() as u64);
                        call.result_ordinal = stored
                            .filter(|(_, answer)| answer.is_some())
                            .map(|(ordinal, _)| ordinal);
                    }
                    call.dispatched_to = match &record {
                        Some(record) => Some(record.provider.clone()),
                        None if crate::neutral::antigravity::plan_tool_name(stored_name)
                            .is_some()
                            && matches!(outcome, outcomes::SUCCEEDED | outcomes::FAILED) =>
                        {
                            dispatched_to(plan_name, &session.registrations)
                        }
                        None => None,
                    };
                    if let Some(checked) = record.as_ref().and_then(|r| r.pre_tool.as_ref()) {
                        apply_checks(&mut call, checked, refusals);
                    }
                    call.call_key = Some(keyed.key);
                    calls.push(call);
                }
            }
            Ok(calls)
        })?)
    }

    /// A Pi run's calls, rebuilt at each read from what Pi's journal and the runner hold,
    /// never copied: Pi keeps a call's result in a `toolResult` entry of its own, stored
    /// after the reply making the call, so the reply alone can't say what became of it.
    ///
    /// Every `toolCall` block of the run's stored replies is listed once, in stored order
    /// (reply order, then block order), at its reply's ordinal and its position among the
    /// reply's calls, with the key `session.read` serves for it, what became of it
    /// ([`pi_outcome`]) and, from the `toolResult` entry Pi stored for it before its next
    /// reply, that result's size and ordinal. A call is dispatched to the module its
    /// dispatch record names, as `session.read` serves it: the module records which tool
    /// provider it sends each call of a tool the session's plan offers, and a call of one
    /// of Pi's own built-in tools went to no provider.
    ///
    /// Pi runs a reply's calls before the runner stores the reply. The calls Pi reported
    /// running from a reply not stored yet follow, `indeterminate`, at the ordinal that
    /// reply will take, as the runner kept them from Pi's tool events.
    async fn pi_calls(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        refusals: &mut Refusals,
    ) -> Result<Vec<RunToolCall>, Refusal> {
        let held = self.run_window(session_ref, session, run, guard).await?;
        let mut stored = Vec::new();
        for (index, entry) in held.iter().enumerate() {
            if !entry.ours || entry.role != "assistant" {
                continue;
            }
            let Some(message) = &entry.message else {
                continue;
            };
            for (position, block) in super::call_identity::pi_calls(message).enumerate() {
                let id = block["id"].as_str().unwrap_or_default();
                // Pi stores a reply's results right after it, before its next reply.
                let result = held[index + 1..]
                    .iter()
                    .take_while(|later| later.role != "assistant")
                    .find_map(|later| {
                        Some((later.ordinal, pi_result(later.message.as_ref()?, id)?))
                    });
                stored.push((entry.ordinal, message, position as u32, block, result));
            }
        }
        let keys = super::call_identity::CallKeys::of(session);
        let names = model_names::ModelNames::for_session(session);
        Ok(self.store.snapshot(session_ref, |tx| {
            let index = super::call_identity::index_of(tx);
            let mut calls = Vec::with_capacity(stored.len());
            for (ordinal, message, position, block, result) in &stored {
                let id = block["id"].as_str().unwrap_or_default();
                let name = block["name"].as_str().unwrap_or_default();
                let keyed = keys.pi(&index, message, id)?;
                let plan_name = names.of_call(name, || {
                    let keyed = keyed.as_ref();
                    let found = keyed.map(|keyed| keyed.recorded(|key| tx.recorded_tool(key)));
                    Ok(found.transpose()?.flatten())
                })?;
                let RecordedDispatch { route, pre_tool } = keyed
                    .as_ref()
                    .map(|keyed| keyed.recorded(|key| tx.recorded_dispatch(key)))
                    .transpose()?
                    .flatten()
                    .unwrap_or_default();
                let dispatched_to = match &keyed {
                    _ if route.is_some() => route.as_ref().map(|(provider, _)| provider.clone()),
                    Some(keyed) => super::call_identity::dispatch_of(tx, keyed, id, true)?
                        .map(|(module, _)| module),
                    None => None,
                };
                let result_message = result.map(|(_, result)| result);
                let outcome = if keyed.is_some()
                    && dispatched_to.is_none()
                    && result_message.is_some_and(|result| {
                        result["isError"] == true && plan_removal_refusal(name, result_text(result))
                    }) {
                    outcomes::REFUSED
                } else {
                    pi_outcome(keyed.is_some(), dispatched_to.is_some(), result_message)
                };
                let mut call = RunToolCall::new(
                    id,
                    plan_name,
                    block.get("arguments").cloned().unwrap_or_else(|| json!({})),
                    outcome,
                    *ordinal,
                )
                .with_position(*position);
                if let Some((at, result)) = result {
                    call.result_bytes = Some(
                        serde_json::to_vec(&result["content"])
                            .expect("a stored result is JSON")
                            .len() as u64,
                    );
                    call.result_ordinal = Some(*at);
                }
                call.dispatched_to = dispatched_to;
                if let Some((_, choice)) = route {
                    call.tool_route = choice.remote().cloned();
                    if let Some(args) = call.args.as_object_mut() {
                        args.remove(&choice.selected.argument);
                    }
                }
                if let Some(checked) = &pre_tool {
                    apply_checks(&mut call, checked, refusals);
                }
                call.call_key = keyed.map(|keyed| keyed.key);
                calls.push(call);
            }
            for (mid, mut call) in unstored_live_calls(tx, &session.lineage, &run.run_id)? {
                call.dispatched_to = None;
                call.call_key = None;
                if !call.tool_call_id.is_empty() {
                    let keyed = keys.pi_named(&index, &mid, &call.tool_call_id)?;
                    call.dispatched_to =
                        super::call_identity::dispatch_of(tx, &keyed, &call.tool_call_id, true)?
                            .map(|(module, _)| module);
                    let RecordedDispatch { route, pre_tool } = keyed
                        .recorded(|key| tx.recorded_dispatch(key))?
                        .unwrap_or_default();
                    if let Some((provider, choice)) = route {
                        call.dispatched_to = Some(provider);
                        call.tool_route = choice.remote().cloned();
                        if let Some(args) = call.args.as_object_mut() {
                            args.remove(&choice.selected.argument);
                        }
                    }
                    if let Some(checked) = &pre_tool {
                        apply_checks(&mut call, checked, refusals);
                    }
                    call.call_key = Some(keyed.key);
                }
                calls.push(call);
            }
            Ok(calls)
        })?)
    }

    /// The stored messages on `lineage` that `mids` name, by id, each read back from the
    /// harness under the same digest check as a read of it: `None` for one the harness no
    /// longer holds, or holds changed. Index rows first, then bodies, all in one read made
    /// with no store connection held. A message is read once however often `mids` names
    /// it (a page can hold several calls of one reply): the body read hands out each
    /// message the harness returns once, so a second request for it would find it gone.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn messages_by_mid(
        &self,
        session_ref: &str,
        lineage: &str,
        mids: &[&str],
    ) -> Result<std::collections::HashMap<String, Option<Value>>, Refusal> {
        self.messages_by_mid_under(session_ref, lineage, mids, None)
            .await
    }

    /// [`Self::messages_by_mid`], for a caller holding the session's lock in `guard` when
    /// it passes one: the lock is released while the harness answers
    /// ([`Runner::fill_each_unlocked`]), and a session that changed meanwhile refuses the
    /// read as stale ([`super::io_phase::stale_refusal`]).
    async fn messages_by_mid_under(
        &self,
        session_ref: &str,
        lineage: &str,
        mids: &[&str],
        guard: Option<&mut Option<super::session_lock::SessionGuard>>,
    ) -> Result<std::collections::HashMap<String, Option<Value>>, Refusal> {
        let mut wanted = mids.to_vec();
        wanted.sort_unstable();
        wanted.dedup();
        if wanted.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let (found, read) = self.store.snapshot(session_ref, |tx| {
            let mut found = tx.entry_indexes_by_mid(lineage, &wanted)?;
            let read = tx.body_read(&mut found)?;
            Ok((found, read))
        })?;
        let ids: Vec<String> = found.iter().map(|entry| entry.mid.clone()).collect();
        let filled = match guard {
            Some(guard) => {
                self.fill_each_unlocked(session_ref, guard, found, read)
                    .await?
            }
            None => store::entries::fill_each_later(found, read).await,
        }
        .map_err(|error| Refusal::from(Box::new(error) as Error))?;
        let mut messages = std::collections::HashMap::new();
        for (mid, entry) in ids.into_iter().zip(filled) {
            let message = entry
                .map(|entry| serde_json::from_str::<Value>(&entry.raw))
                .transpose()
                .map_err(|_| Refusal::transient("a stored message is not JSON"))?;
            messages.insert(mid, message);
        }
        Ok(messages)
    }

    pub(super) async fn tool_calls(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: ToolCallsRequest = decode_strict(params, &["run_id", "after", "limit"])?;
        request.check().map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        let mut guard = Some(self.lock(&session_ref).await);
        self.observe_locked(&session_ref, &mut guard).await;
        self.observed(&session_ref)?;
        let mut passes = 1;
        loop {
            match self
                .tool_calls_page(&session_ref, &request, &mut guard)
                .await
            {
                // The session changed while its lock was released for the harness to serve
                // the run's messages. The page's only write, its cursor, comes after those
                // reads, so the pass wrote nothing: it runs again from the start, under the
                // lock, after a moment, because a harness that stores several messages at once
                // changes the session that often. Past `CALL_PASSES` the stale refusal goes
                // out as it is: transient, so the caller asks again.
                Err(refusal)
                    if super::io_phase::stale_refusal(&refusal) && passes < CALL_PASSES =>
                {
                    drop(guard.take());
                    tokio::time::sleep(CALL_PAUSE * passes).await;
                    guard = Some(self.lock(&session_ref).await);
                    passes += 1;
                }
                page => return page,
            }
        }
    }

    /// One pass of [`Self::tool_calls`] under the session's lock in `guard`, which reads
    /// from the harness release ([`Runner::fill_each_unlocked`]).
    async fn tool_calls_page(
        &self,
        session_ref: &str,
        request: &ToolCallsRequest,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Value, Refusal> {
        let session_ref = session_ref.to_owned();
        let session = self.session(&session_ref)?.ok_or_else(|| {
            Refusal::new(errors::UNKNOWN_RUN, "the session has no such run", None)
        })?;
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(&session_ref, &session))
        {
            return Err(Refusal::expired(at));
        }
        let mut run: RunRecord = self
            .store
            .read(&session_ref, |tx| tx.run_state(&request.run_id))?
            .filter(|r: &RunRecord| r.lineage == session.lineage)
            .ok_or_else(|| {
                Refusal::new(errors::UNKNOWN_RUN, "the run is not in this lineage", None)
            })?;
        if run.calls_lineage_changed {
            return Err(Refusal::new(
                errors::HISTORY_CHANGED,
                "the stored tool-call positions cannot be mapped into the rewritten history",
                None,
            ));
        }
        let apart = self
            .store
            .snapshot(&session_ref, |tx| tx.keeps_calls_apart(&request.run_id))?;
        if !apart {
            run = self
                .store
                .read(&session_ref, |tx| tx.run(&request.run_id))?
                .unwrap_or(run);
        }
        let start = match &request.after {
            None => 0,
            Some(after) => match run.call_cursors.get(after) {
                Some(offset) => *offset,
                None => self
                    .store
                    .snapshot(&session_ref, |tx| tx.call_cursor(&request.run_id, after))?
                    .ok_or_else(|| Refusal::invalid("after"))?,
            },
        };
        let limit = request
            .limit
            .unwrap_or(super::read::DEFAULT_LIMIT)
            .min(super::read::MAX_LIMIT) as usize;
        // A Pi run's calls are rebuilt from what Pi's journal and the runner hold at each
        // read, and a Claude Code or Antigravity run's from what that agent and the runner
        // hold, never kept with the run; only the cursors handed out are kept.
        let mut refusals = Refusals::new();
        let rebuilt = if session.harness == crate::runner::host::PI {
            run.calls = self
                .pi_calls(&session_ref, &session, &run, guard, &mut refusals)
                .await?;
            true
        } else if session.harness == crate::runner::host::CLAUDE_CODE {
            run.calls = self
                .anthropic_calls(&session_ref, &session, &run, guard, &mut refusals)
                .await?;
            true
        } else if session.harness == crate::runner::host::ANTIGRAVITY {
            run.calls = self
                .step_calls(&session_ref, &session, &run, guard, &mut refusals)
                .await?;
            true
        } else {
            false
        };
        // From here on `calls` are the page's calls, `places` say where the recorded ones among
        // them sit, and `total` counts the run's. Of recorded calls only the page's are read:
        // a reader that walks a long run would else read all of it for each page.
        let (mut calls, places, mut total): (Vec<RunToolCall>, Vec<(String, u32)>, usize) =
            if rebuilt || !apart {
                let places = if rebuilt {
                    Vec::new()
                } else {
                    self.store
                        .snapshot(&session_ref, |tx| tx.call_places(&run.run_id))?
                };
                let total = run.calls.len();
                let calls = std::mem::take(&mut run.calls);
                (
                    calls.into_iter().skip(start).take(limit).collect(),
                    places.into_iter().skip(start).take(limit).collect(),
                    total,
                )
            } else {
                self.store
                    .snapshot(&session_ref, |tx| tx.call_page(&run.run_id, start, limit))?
            };
        // A call the host reported running from a reply it hasn't stored yet has no call
        // record until that reply is stored with the call's result, when the record is
        // added after the run's others. Until then it is listed there from what the runner
        // kept of the host's tool event, `indeterminate`, and never written back as a
        // record.
        if !rebuilt {
            let live = self.store.snapshot(&session_ref, |tx| {
                unstored_live_calls(tx, &session.lineage, &run.run_id)
            })?;
            for (mid, mut call) in live {
                let index = total;
                total += 1;
                if !(start..start + limit).contains(&index) {
                    continue;
                }
                call.dispatched_to = dispatched_to(&call.name, &session.registrations);
                let key = format!("{mid}/{}", call.tool_call_id);
                if self
                    .store
                    .snapshot(&session_ref, |tx| tx.recorded_dispatch(&key))?
                    .is_some()
                {
                    call.call_key = Some(key);
                }
                calls.push(call);
            }
        }
        // A call in a numbered message keeps no arguments in its record: they are rebuilt
        // from that message in the harness's store, under the same digest check as a read
        // of it, by the call's position among the message's tool calls, never by the
        // model's call id, which another step may reuse. If any such message is gone or
        // changed, the whole page is refused `served_bytes_changed`, naming the first one
        // in page order: never a partial page, never a call with missing arguments. A
        // record from an older build that has no part id gets it the same way.
        let (cut_calls, routes, checks) = self.store.snapshot(&session_ref, |tx| {
            let mut cut_calls = BTreeMap::new();
            if rebuilt {
                for ((mid, id), cause) in tx.cut_calls_of(&run.run_id, None)? {
                    if let Some(ordinal) = tx.entry_ordinal(&session.lineage, &mid)? {
                        cut_calls.insert((ordinal, id), cause);
                    }
                }
            }
            for (call, (mid, _)) in calls.iter().zip(&places) {
                let Some(cause) = tx.cut_cause_of(mid, &call.tool_call_id)? else {
                    continue;
                };
                if let Some(ordinal) = tx.entry_ordinal(&session.lineage, mid)? {
                    cut_calls.insert((ordinal, call.tool_call_id.clone()), cause);
                }
            }
            let mut routes = BTreeMap::new();
            let mut checks = BTreeMap::new();
            for (index, call) in calls.iter().enumerate() {
                let own = places
                    .get(index)
                    .map(|(mid, _)| format!("{mid}/{}", call.tool_call_id));
                for key in call.call_key.iter().chain(&own) {
                    if let Some(record) = tx.tool_call_record(key)? {
                        let checked = record.pre_tool.is_some();
                        if let Some(checked) = record.pre_tool {
                            checks.insert(index, checked);
                        }
                        if let Some(choice) = record.tool_route {
                            let provider = tx.call_dispatch(key)?.map(|(module, _)| module);
                            routes.insert(index, (provider, choice));
                            break;
                        }
                        if checked {
                            break;
                        }
                    }
                }
            }
            Ok((cut_calls, routes, checks))
        })?;
        let wanted: Vec<&str> = calls
            .iter()
            .zip(&places)
            .filter(|(call, _)| call.args.is_null() || call.call_key.is_none())
            .map(|(_, (mid, _))| mid.as_str())
            .collect();
        let messages = self
            .messages_by_mid_under(&session_ref, &session.lineage, &wanted, Some(guard))
            .await?;
        let codec = store::entry_codec::for_session(&session)
            .map_err(|_| Refusal::transient("the session's harness has no entry codec"))?;
        let mut picked = Vec::new();
        let mut reasons = Vec::new();
        let mut bytes = 0;
        for (index, mut call) in calls.into_iter().enumerate() {
            if call.args.is_null() || call.call_key.is_none() {
                let held = places.get(index).and_then(|(mid, position)| {
                    messages
                        .get(mid)
                        .and_then(Option::as_ref)
                        .and_then(|message| codec.tool_call_at(message, *position as usize))
                });
                match held {
                    Some(held) => {
                        if call.args.is_null() {
                            call.args = held.input;
                        }
                        if call.call_key.is_none() {
                            call.call_key = held.call_key;
                        }
                    }
                    None if call.args.is_null() => {
                        let mid = places.get(index).map(|(mid, _)| mid.clone());
                        tracing::warn!(target: "runner", session = %session_ref, mid = ?mid,
                            "a call's message is gone or changed in the harness's store; refusing its run's calls");
                        return Err(Refusal::new(
                            "served_bytes_changed",
                            "the harness no longer holds the message as served",
                            Some(json!({"mid": mid})),
                        ));
                    }
                    None => {}
                }
            }
            if let Some((provider, choice)) = routes.get(&index) {
                call.dispatched_to.clone_from(provider);
                if provider.is_some() {
                    call.tool_route = choice.remote().cloned();
                    if let Some(args) = call.args.as_object_mut() {
                        args.remove(&choice.selected.argument);
                    }
                }
            }
            if let Some(checked) = checks.get(&index) {
                apply_checks(&mut call, checked, &mut refusals);
            }
            let reason = cut_calls.get(&(call.ordinal, call.tool_call_id.clone()));
            if reason.is_some() {
                call.outcome = outcomes::NOT_EXECUTED.to_owned();
                call.dispatched_to = None;
                call.tool_route = None;
            }
            let reason = reason
                .or_else(|| refusals.get(&(call.ordinal, call.tool_call_id.clone())))
                .filter(|cause| super::cut_steps::tells_reason(cause))
                .cloned();
            let size = serde_json::to_vec(&call).expect("call is JSON").len()
                + reason.as_ref().map_or(0, |reason| reason.len() + 12);
            if !picked.is_empty() && bytes + size > MAX_BYTES_DEFAULT as usize {
                break;
            }
            bytes += size;
            picked.push(call);
            reasons.push(reason);
        }
        // The page is measured as the frame carries it: wrapped in the reply envelope,
        // encoded again, with the frame header. A page over the frame drops its last call
        // until it fits; a single call that still does not fit is refused.
        let (value, next) = loop {
            let end = start + picked.len();
            let next = if end < total {
                let held = run.call_cursors.iter().find(|(_, offset)| **offset == end);
                let given = match held {
                    Some((cursor, _)) => Some(cursor.clone()),
                    None => self
                        .store
                        .snapshot(&session_ref, |tx| tx.call_cursor_at(&run.run_id, end))?,
                };
                let cursor = given.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                Some((cursor, end))
            } else {
                None
            };
            let mut page = ToolCallsPage::new(&run.run_id, picked.clone());
            page.next = next.as_ref().map(|(cursor, _)| cursor.clone());
            let mut value = serde_json::to_value(&page).expect("tool page is JSON");
            for (call, reason) in value["calls"]
                .as_array_mut()
                .expect("calls array")
                .iter_mut()
                .zip(&reasons)
            {
                if let Some(reason) = reason {
                    call["reason"] = json!(reason);
                }
            }
            let framed = crate::runner::runner_reply_body(&value.to_string())
                .expect("tool page is JSON")
                .len() as u64
                + super::read::FRAME_HEADER;
            if framed <= super::read::FRAME_LIMIT {
                break (value, next);
            }
            if picked.len() <= 1 {
                let call = &page.calls[0];
                return Err(Refusal::new(
                    errors::REPLY_TOO_LARGE,
                    "the tool call does not fit one transport frame",
                    Some(
                        json!({"bytes": framed, "limit": super::read::FRAME_LIMIT, "subject": {"kind": "tool_call", "run_id": run.run_id, "tool_call_id": call.tool_call_id, "call_key": call.call_key}}),
                    ),
                ));
            }
            picked.pop();
            reasons.pop();
        };
        if let Some((cursor, end)) = next {
            self.store.write(&session_ref, |tx| {
                tx.put_call_cursor(&run.run_id, &cursor, end)
            })?;
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An OpenCode 2 reply keeps its tool calls as `content` items, not in an OpenCode 1
    /// `parts` list. Its finished reply's calls are the run's, each with its outcome and
    /// its stored result's size, under the key the plugin runs them by. Without them the
    /// run lists no calls, and ingesting the reply records no call result.
    #[tokio::test]
    async fn a_finished_opencode2_replys_tool_items_are_its_runs_calls() {
        let codec = store::entry_codec::for_harness(crate::runner::host::OPENCODE2).unwrap();
        let reply = json!({"id": "msg_a", "type": "assistant", "finish": "tool-calls",
            "time": {"created": 1, "completed": 2}, "content": [
            {"type": "text", "text": "reading"},
            {"type": "tool", "id": "call_1", "name": "bash",
             "state": {"status": "completed", "input": {"command": "true"},
                 "content": [{"type": "text", "text": "ok"}]}},
            {"type": "tool", "id": "call_2", "name": "read",
             "state": {"status": "error", "input": {}, "error": {"message": "missing"}}},
            {"type": "tool", "id": "call_3", "name": "bash",
             "state": {"status": "error", "input": {},
                 "error": {"message": "Tool \"bash\" is no longer available. Do not call it."}}},
        ]});
        let registrations = [Registration {
            module_id: "aft".into(),
            preset: None,
            names: vec!["bash".into()],
            dropped: vec![],
        }];
        let fixture = super::super::stand_in::fixture();
        fixture
            .runner
            .store
            .write("test", |tx| {
                tx.record_call_dispatch("msg_a/call_3", "aft", "test-pin")
            })
            .unwrap();
        let list = |message: &Value, ordinal| {
            fixture
                .runner
                .store
                .read("test", |tx| {
                    calls(
                        tx,
                        codec,
                        message,
                        ordinal,
                        &registrations,
                        &model_names::ModelNames::default(),
                    )
                })
                .unwrap()
        };
        let found = list(&reply, 7);
        let summary: Vec<_> = found
            .iter()
            .map(|call| {
                (
                    call.tool_call_id.as_str(),
                    call.outcome.as_str(),
                    call.position,
                    call.call_key.as_deref(),
                    call.dispatched_to.as_deref(),
                    call.result_ordinal,
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (
                    "call_1",
                    "succeeded",
                    Some(0),
                    Some("msg_a/call_1"),
                    Some("aft"),
                    Some(7)
                ),
                (
                    "call_2",
                    "failed",
                    Some(1),
                    Some("msg_a/call_2"),
                    None,
                    Some(7)
                ),
                (
                    "call_3",
                    "failed",
                    Some(2),
                    Some("msg_a/call_3"),
                    Some("aft"),
                    Some(7)
                ),
            ]
        );
        assert_eq!(
            found[0].result_bytes,
            Some(json!([{"type": "text", "text": "ok"}]).to_string().len() as u64)
        );
        // The reply OpenCode 2 is still writing shows no row to the runner, and a user
        // row holds no calls.
        let user = json!({"id": "msg_u", "type": "user", "text": "hi", "time": {"created": 1}});
        assert!(list(&user, 8).is_empty());
    }

    /// A Pi call's outcome comes from what Pi stored for it: a call Pi never handed to
    /// execution (its reply stopped for another reason than to use tools) never ran, even
    /// when an error result was stored for it; a handed call's stored result says whether
    /// it failed; a handed call with no stored result may or may not have run.
    #[test]
    fn a_pi_calls_outcome_is_what_pi_stored_for_it() {
        let ok = json!({"role": "toolResult", "content": [], "isError": false});
        let error = json!({"role": "toolResult", "content": [], "isError": true});
        assert_eq!(pi_outcome(true, true, Some(&ok)), outcomes::SUCCEEDED);
        assert_eq!(pi_outcome(true, true, Some(&error)), outcomes::FAILED);
        assert_eq!(pi_outcome(true, true, None), outcomes::INDETERMINATE);
        let limited = json!({"isError":true, "content":[{"type":"text", "text":"not_executed_at_step_limit"}]});
        assert_eq!(
            pi_outcome(true, false, Some(&limited)),
            outcomes::NOT_EXECUTED
        );
        assert_eq!(pi_outcome(true, true, Some(&limited)), outcomes::FAILED);
        for result in [None, Some(&ok), Some(&error)] {
            assert_eq!(pi_outcome(false, false, result), outcomes::NOT_EXECUTED);
        }
        let entry = json!({"type": "message", "id": "e2", "message": {"role": "toolResult",
            "toolCallId": "call_1", "content": [], "isError": false}});
        assert!(pi_result(&entry, "call_1").is_some());
        assert!(pi_result(&entry, "call_2").is_none());
    }

    #[test]
    fn pi_journal_reports_a_sibling_skipped_after_submit_as_not_executed() {
        // Pi 1.8.0 journal row for the streamed sibling after submit_result, without timing fields.
        let entry = json!({
            "type": "message",
            "id": "b6ce4c26",
            "parentId": "7c76c539",
            "message": {
                "role": "toolResult",
                "toolCallId": "so-streamed-late",
                "toolName": "conformance_echo",
                "isError": true,
                "details": {},
                "content": [{"type": "text", "text": "skipped_after_submit"}]
            }
        });
        let result = pi_result(&entry, "so-streamed-late").unwrap();
        assert_eq!(
            pi_outcome(true, false, Some(result)),
            outcomes::NOT_EXECUTED
        );
        assert_eq!(pi_outcome(true, true, Some(result)), outcomes::FAILED);

        let mut other = result.clone();
        other["content"][0]["text"] = json!("tool failed: skipped_after_submit");
        assert_eq!(pi_outcome(true, false, Some(&other)), outcomes::FAILED);
        other["content"] = json!("skipped_after_submit");
        assert_eq!(pi_outcome(true, false, Some(&other)), outcomes::FAILED);

        let mut success = result.clone();
        success["isError"] = json!(false);
        assert_eq!(pi_outcome(true, false, Some(&success)), outcomes::SUCCEEDED);
    }

    /// A `read` call `id` of `path` that completed with `text`, as an OpenCode 2 reply
    /// holds it.
    fn opencode2_read(id: &str, path: &str, text: &str) -> Value {
        json!({"type": "tool", "id": id, "name": "read", "state": {"status": "completed",
            "input": {"filePath": path}, "content": [{"type": "text", "text": text}]}})
    }

    /// What a page lists of each call: its id, arguments, outcome, position and ordinal.
    fn listed(page: &Value) -> Vec<Value> {
        page["calls"]
            .as_array()
            .unwrap_or_else(|| panic!("{page}"))
            .iter()
            .map(|call| {
                json!([
                    call["tool_call_id"],
                    call["args"],
                    call["outcome"],
                    call["position"],
                    call["ordinal"]
                ])
            })
            .collect()
    }

    /// Two calls of one stored OpenCode 2 reply, on one page, are listed at their
    /// positions 0 and 1 among that reply's calls, at its ordinal, each with the
    /// arguments the reply holds for it: reasoning and text between them take no
    /// position.
    #[tokio::test]
    async fn a_page_lists_one_replys_sibling_calls_at_their_positions() {
        use crate::runner::stand_in::{fixture, owner};
        let f = fixture();
        let key = owner().session_ref().unwrap();
        let sent = f
            .call(
                &owner(),
                "session.send",
                crate::runner::tests::send("go", "s1"),
            )
            .await
            .unwrap();
        f.handover_finished(&key).await;
        f.host.reply(
            &f.host.only(),
            json!([
                {"type": "reasoning", "text": "thinking"},
                opencode2_read("call_a", "/a", "A"),
                {"type": "text", "text": "between"},
                opencode2_read("call_b", "/b", "B"),
            ]),
        );
        f.observe(&key).await;
        let page = f
            .call(
                &owner(),
                "run.tool_calls",
                json!({"run_id": sent["run_id"]}),
            )
            .await
            .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"));
        let ordinal = &page["calls"][0]["ordinal"];
        assert_eq!(
            listed(&page),
            [
                json!(["call_a", {"filePath": "/a"}, "succeeded", 0, ordinal]),
                json!(["call_b", {"filePath": "/b"}, "succeeded", 1, ordinal]),
            ],
            "{page}"
        );
    }

    /// A page of a run's recorded calls reads the calls it lists and none of the run's
    /// others. The pages together list each call once, in order, with its arguments, and last
    /// a call whose reply isn't stored yet, also when that call has a page of its own.
    #[tokio::test]
    async fn a_page_reads_only_the_recorded_calls_it_lists() {
        use crate::runner::stand_in::{fixture, owner};
        const CALLS: usize = 40;
        let f = fixture();
        let key = owner().session_ref().unwrap();
        let sent = f
            .call(
                &owner(),
                "session.send",
                crate::runner::tests::send("go", "s1"),
            )
            .await
            .unwrap();
        let run = sent["run_id"].as_str().unwrap();
        f.handover_finished(&key).await;
        let made: Vec<Value> = (0..CALLS)
            .map(|n| opencode2_read(&format!("call_{n}"), &format!("/{n}"), "text"))
            .collect();
        f.host.reply(&f.host.only(), json!(made));
        f.observe(&key).await;
        let live = RunToolCall::new(
            "call_live",
            "read",
            json!({"filePath": "/live"}),
            "pending",
            99,
        )
        .with_position(0);
        f.runner
            .store
            .write(&key, |tx| tx.put_live_call(run, "m9999", &live))
            .unwrap();
        let mut expected: Vec<Value> = (0..CALLS)
            .map(|n| json!([format!("call_{n}"), {"filePath": format!("/{n}")}]))
            .collect();
        expected.push(json!(["call_live", {"filePath": "/live"}]));

        // Eight fill the last page of recorded calls, nine leave room on it.
        for limit in [8, 9] {
            let mut pages = Vec::new();
            let mut after = Value::Null;
            loop {
                let mut ask = json!({"run_id": run, "limit": limit});
                if after.is_string() {
                    ask["after"] = after.clone();
                }
                store::records::take_cost();
                let page = f
                    .call(&owner(), "run.tool_calls", ask)
                    .await
                    .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"));
                let read = store::records::take_cost().decoded[2];
                assert!(
                    read < 2 * limit,
                    "a page of {limit} read {read} of {CALLS} calls"
                );
                pages.extend(
                    listed(&page)
                        .into_iter()
                        .map(|call| json!([call[0], call[1]])),
                );
                after = page["next"].clone();
                if after.is_null() {
                    break;
                }
            }
            assert_eq!(pages, expected, "pages of {limit}");
        }
    }

    /// A call OpenCode 2 reports running from a reply it hasn't stored yet is listed after
    /// the run's recorded calls, `indeterminate` with no stored result, at the ordinal its
    /// reply takes, under its key. Once the reply is stored it keeps that place, key and
    /// ordinal, and is `succeeded` with its result's size; it was never written back as a
    /// record of its own, so it is listed once.
    #[tokio::test]
    async fn a_running_opencode2_call_is_listed_until_its_reply_is_stored() {
        use crate::bridge::shim_v4::{EventBatch, WindowIngest};
        use crate::runner::stand_in::{fixture, owner};
        let f = fixture();
        let key = owner().session_ref().unwrap();
        let sent = f
            .call(
                &owner(),
                "session.send",
                crate::runner::tests::send("go", "s1"),
            )
            .await
            .unwrap();
        f.handover_finished(&key).await;
        f.observe(&key).await;
        // The host names its messages `m<n>` in the order it makes them: the reply is next.
        let reply = f.host.session(|session| {
            let newest = session
                .rows
                .iter()
                .filter_map(|row| row["id"].as_str()?.strip_prefix('m')?.parse::<u64>().ok())
                .max()
                .unwrap();
            format!("m{:04}", newest + 1)
        });
        let started = json!({"kind": "control", "event": {"type": "tool_started",
            "mid": reply, "tool_call_id": "call_a", "name": "read",
            "arguments": {"filePath": "/a"}}});
        f.runner
            .events(
                &key,
                EventBatch {
                    batch: vec![started],
                    gap: false,
                },
            )
            .await
            .unwrap();
        let (fixture_ref, run) = (&f, sent["run_id"].clone());
        let ask = || {
            let run = run.clone();
            async move {
                fixture_ref
                    .call(&owner(), "run.tool_calls", json!({"run_id": run}))
                    .await
                    .unwrap_or_else(|refusal| panic!("run.tool_calls refused: {refusal:?}"))
            }
        };
        let running = ask().await;
        let call = &running["calls"][0];
        let ordinal = call["ordinal"].clone();
        assert_eq!(
            listed(&running),
            [json!(["call_a", {"filePath": "/a"}, "indeterminate", 0, ordinal])],
            "{running}"
        );
        assert_eq!(call["call_key"], format!("{reply}/call_a"), "{running}");
        assert!(call.get("result_bytes").is_none(), "{running}");
        assert!(call.get("result_ordinal").is_none(), "{running}");
        // Asked again, it is still listed once: the first answer wrote no record of it.
        assert_eq!(ask().await, running);

        f.host
            .reply(&f.host.only(), json!([opencode2_read("call_a", "/a", "A")]));
        f.observe(&key).await;
        let stored = ask().await;
        assert_eq!(
            listed(&stored),
            [json!(["call_a", {"filePath": "/a"}, "succeeded", 0, ordinal])],
            "{stored}"
        );
        assert_eq!(stored["calls"][0]["call_key"], call["call_key"]);
        assert_eq!(stored["calls"][0]["result_ordinal"], ordinal);
        assert_eq!(
            stored["calls"][0]["result_bytes"],
            json!([{"type": "text", "text": "A"}]).to_string().len()
        );
    }
}
