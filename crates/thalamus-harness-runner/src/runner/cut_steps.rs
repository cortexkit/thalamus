//! A length-stopped model step is not necessarily a final answer. Track only the
//! current step's undecided calls and the consecutive cut-step count of its run.
use super::store::entry_codec::{DecodedEntry, EntryCodec};
use super::{store, Refusal, RunRecord, Runner, SessionRecord};
use cortexkit_role_llm_runner::{
    errors::{provider_codes, tool_result_reasons},
    finish::{normalize, Finish},
    run::RunError,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(super) const INCOMPLETE: &str = tool_result_reasons::ARGUMENTS_INCOMPLETE;
const STATE: &str = "length_step";
const LIMIT: u8 = 3;
const OUTPUT_LIMIT_MESSAGE: &str =
    "Three consecutive model steps reached the output limit with incomplete tool arguments.";

/// Say on a call's end that it was never sent, because of `cause`.
pub(super) fn annotate_finish(event: &mut Value, cause: &str) {
    event["outcome"] = json!(cortexkit_role_llm_runner::live::tool_outcomes::DENIED);
    if tells_reason(cause) {
        event["reason"] = json!(cause);
    }
}

/// Whether readers are told `cause`, why a call was never sent. A call that went with its
/// run's end at the output limit has no reason of its own: the run says it.
pub(super) fn tells_reason(cause: &str) -> bool {
    cause == INCOMPLETE || store::pre_tool::is_reason(cause)
}

#[derive(Default, Deserialize, Serialize)]
struct LengthStep {
    run: String,
    mid: String,
    lineage: String,
    has_tools: bool,
    previous: u8,
    confirmed: bool,
    waiting: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    continuation_refused: bool,
}

impl LengthStep {
    fn from_transport(transport: &Value) -> rusqlite::Result<Option<Self>> {
        transport
            .get(STATE)
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|_| rusqlite::Error::InvalidQuery)
    }

    fn count(&self) -> u8 {
        if self.confirmed {
            (self.previous + 1).min(LIMIT)
        } else {
            0
        }
    }
}

fn length(entry: &DecodedEntry<'_>) -> bool {
    entry.run_facts.step
        && entry.codec.finish_source().is_some_and(|source| {
            normalize(source, entry.run_facts.finish.as_deref(), false)
                .ok()
                .flatten()
                == Some(Finish::Length)
        })
}

/// A host can report a failed call before the runner ingests the separate journal row
/// holding its result. When the host refuses the whole batch after a length stop, the
/// stored assistant reply and the host's error event already identify the refusal.
/// The content reader here reads the local journal, not the host process.
pub(super) fn early_batch_error(
    tx: &store::Tx<'_>,
    codec: &dyn EntryCodec,
    mid: &str,
    id: &str,
    run: Option<&str>,
) -> rusqlite::Result<Option<&'static str>> {
    let entry = tx
        .content_reader()
        .ok()
        .and_then(|reader| reader.messages(&[mid]).ok())
        .and_then(|mut messages| messages.remove(mid));
    let Some(entry) = entry else { return Ok(None) };
    if !length(&codec.decode(&entry)) || !codec.length_calls(&entry).waiting.contains(&id) {
        return Ok(None);
    }
    let (_, transport) = tx.transport_shared()?;
    let previous = transport
        .get(STATE)
        .and_then(|value| serde_json::from_value::<LengthStep>(value.clone()).ok())
        .filter(|step| Some(step.run.as_str()) == run || step.mid == mid)
        .map_or(0, |step| {
            if step.mid == mid {
                step.previous
            } else {
                step.count()
            }
        });
    Ok(Some(if previous >= LIMIT - 1 {
        provider_codes::OUTPUT_LIMIT
    } else {
        INCOMPLETE
    }))
}

/// Keep the length-step decision in the same transaction as the stored message. A
/// result in a separate entry confirms the candidate from that step, never an older
/// call with the same model id. Window ingestion calls this only for newly stored entries.
pub(super) fn record(
    tx: &mut store::Tx<'_>,
    lineage: &str,
    run: &str,
    mid: &str,
    entry: &DecodedEntry<'_>,
) -> rusqlite::Result<()> {
    let codec = entry.codec;
    let facts = &entry.run_facts;
    let message = entry.value;
    let length = length(entry);
    let results = codec.incomplete_results(message);
    if !facts.step && results.is_empty() {
        return Ok(());
    }
    let (_, transport) = tx.transport_shared()?;
    let mut step = LengthStep::from_transport(&transport)?.unwrap_or_default();
    if step.run != run || step.lineage != lineage {
        step = LengthStep::default();
    }
    let mut incomplete = Vec::new();
    if length {
        let calls = codec.length_calls(message);
        step = LengthStep {
            run: run.to_owned(),
            mid: mid.to_owned(),
            lineage: lineage.to_owned(),
            has_tools: calls.has_tools,
            previous: step.count(),
            confirmed: !calls.incomplete.is_empty(),
            waiting: calls.waiting.into_iter().map(str::to_owned).collect(),
            continuation_refused: false,
        };
        incomplete = calls.incomplete;
    } else if facts.step {
        if transport.get(STATE).is_some() {
            let mut transport = std::rc::Rc::unwrap_or_clone(transport);
            transport
                .as_object_mut()
                .expect("transport object")
                .remove(STATE);
            tx.put_transport(&transport)?;
        }
        return Ok(());
    } else {
        for id in results {
            if let Some(at) = step.waiting.iter().position(|candidate| candidate == id) {
                step.waiting.swap_remove(at);
                step.confirmed = true;
                incomplete.push(id);
            }
        }
        if incomplete.is_empty() {
            return Ok(());
        }
    }
    for id in incomplete {
        tx.mark_cut_call(run, &step.mid, id, step.count() >= LIMIT)?;
    }
    let mut transport = std::rc::Rc::unwrap_or_clone(transport);
    transport[STATE] = json!(step);
    tx.put_transport(&transport)?;
    Ok(())
}

/// The calls that a run made again and again, with the same results.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ToolCycle {
    /// How many steps or single calls it takes, one after the other.
    pub rounds: usize,
    pub calls: usize,
    pub repeats: usize,
}

impl ToolCycle {
    fn message(self) -> String {
        let (rounds, calls, repeats) = (self.rounds, self.calls, self.repeats);
        if calls == 1 {
            return format!("The same tool call returned the same result {repeats} times in a row; the next call was not run.");
        }
        // The calls of one step have no order.
        let order = if rounds > 1 {
            ", in the same order"
        } else {
            ""
        };
        format!("The same {calls} tool calls returned the same results {repeats} times in a row{order}; the next call was not run.")
    }
}

fn end(
    tx: &mut store::Tx<'_>,
    run: &str,
    code: &'static str,
    cycle: Option<ToolCycle>,
    now: u64,
) -> rusqlite::Result<bool> {
    let Some(mut record) = tx.run_state::<RunRecord>(run)? else {
        return Ok(false);
    };
    if record.terminal() || record.cancel_requested {
        return Ok(false);
    }
    let cycle_message;
    let message = match (code, cycle) {
        (provider_codes::OUTPUT_LIMIT, _) => OUTPUT_LIMIT_MESSAGE,
        (provider_codes::TOOL_LOOP, Some(cycle)) => {
            cycle_message = cycle.message();
            &cycle_message
        }
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    record.state = "error".into();
    record.reason = None;
    record.error = Some(json!(RunError::new("permanent", message, code)));
    record.ended_at = Some(now);
    tx.put_run_state(run, &record)?;
    tx.event(json!({"event":"run_ended","run_id":run,"state":"error"}));
    Ok(true)
}

/// Whether the newest stored step calls for an output-limit stop or is a truncated
/// final answer. This only reads runner records; it never asks the host.
pub fn decision(tx: &store::Tx<'_>, lineage: &str, run: &str) -> rusqlite::Result<(bool, bool)> {
    let (_, transport) = tx.transport_shared()?;
    let Some(step) = LengthStep::from_transport(&transport)? else {
        return Ok((false, false));
    };
    Ok(if step.run == run && step.lineage == lineage {
        (step.count() >= LIMIT, !step.has_tools)
    } else {
        (false, false)
    })
}

/// A failed OpenCode attempt to continue a cut answer. Match it only against a refusal
/// we recorded for the turn; the host's error alone does not establish that it was ours.
pub(super) fn opencode_refused_continuation(entry: &Value) -> bool {
    entry["type"] == "assistant"
        && entry["content"].as_array().is_some_and(Vec::is_empty)
        && entry["error"]["type"] == "unknown"
        && entry["error"]["message"] == super::run_params::OUTPUT_LIMIT_REACHED
}

pub(super) fn refused_continuation_run(
    tx: &store::Tx<'_>,
    lineage: &str,
) -> rusqlite::Result<Option<String>> {
    let (_, transport) = tx.transport_shared()?;
    Ok(LengthStep::from_transport(&transport)?
        .filter(|step| step.lineage == lineage && step.continuation_refused)
        .map(|step| step.run))
}

/// Verify that the run's stored step is still a cut final answer. Keep an output
/// refusal by that step so late intake can recognize the attempt after the run ends.
pub(super) fn guard_final_answer(
    tx: &mut store::Tx<'_>,
    run: &RunRecord,
    refusal: &str,
) -> rusqlite::Result<bool> {
    let (_, mut transport) = tx.transport()?;
    let Some(mut step) = LengthStep::from_transport(&transport)?
        .filter(|step| step.run == run.run_id && step.lineage == run.lineage && !step.has_tools)
    else {
        return Ok(false);
    };
    if refusal == super::run_params::OUTPUT_LIMIT_REACHED && !step.continuation_refused {
        step.continuation_refused = true;
        transport[STATE] = json!(step);
        tx.put_transport(&transport)?;
    }
    Ok(true)
}

impl Runner {
    /// A host can report that it already ended the turn instead of asking for another
    /// step. The stored three-step decision still owns that run's error.
    pub(super) fn cut_native_error(
        &self,
        session_ref: &str,
        lineage: &str,
        run: &RunRecord,
        error: Option<RunError>,
    ) -> Result<Option<RunError>, super::Error> {
        if run.state != "error" || error.is_none() {
            return Ok(error);
        }
        let limited = self
            .store
            .read(session_ref, |tx| decision(tx, lineage, &run.run_id))?
            .0;
        Ok(if limited {
            Some(RunError::new(
                "permanent",
                OUTPUT_LIMIT_MESSAGE,
                provider_codes::OUTPUT_LIMIT,
            ))
        } else {
            error
        })
    }
    /// Commit the runner's hard stop before the host refuses its next request or tool
    /// call. No host I/O belongs in this transaction.
    pub fn end_guarded_run(
        &self,
        session_ref: &str,
        run: &str,
        code: &'static str,
    ) -> Result<bool, Refusal> {
        let now = self.now();
        Ok(self
            .store
            .write(session_ref, |tx| end(tx, run, code, None, now))?)
    }

    pub(crate) fn end_tool_loop_run(
        &self,
        session_ref: &str,
        run: &str,
        cycle: ToolCycle,
    ) -> Result<bool, Refusal> {
        let now = self.now();
        Ok(self.store.write(session_ref, |tx| {
            end(tx, run, provider_codes::TOOL_LOOP, Some(cycle), now)
        })?)
    }

    /// Keep the stored length-stopped reply as the completed answer before refusing
    /// its continuation. The refusal can make the host report a failed turn.
    pub fn complete_cut_answer(
        &self,
        session_ref: &str,
        run: &str,
        refusal: &str,
    ) -> Result<(), Refusal> {
        let now = self.now();
        Ok(self.store.write(session_ref, |tx| {
            let Some(mut record) = tx.run_state::<RunRecord>(run)? else {
                return Ok(());
            };
            if !(record.state == "completed"
                || (record.state == "active" && !record.cancel_requested))
            {
                return Ok(());
            }
            let Some(mut session) = tx.session::<SessionRecord>()? else {
                return Ok(());
            };
            // Recheck the cut under the write lock: intake may have moved on since
            // the request read its limits.
            if record.lineage != session.lineage || !guard_final_answer(tx, &record, refusal)? {
                return Ok(());
            }
            if record.state == "completed" {
                return Ok(());
            }
            record.state = "completed".into();
            record.reason = None;
            record.error = None;
            record.ended_at = Some(now);
            session.last_activity = session.last_activity.max(now);
            tx.put_session(&session, now)?;
            tx.put_run_state(run, &record)?;
            tx.event(json!({"event":"run_ended","run_id":run,"state":"completed"}));
            Ok(())
        })?)
    }

    pub fn cut_result_seen(&self, session_ref: &str, id: &str) -> Result<bool, Refusal> {
        Ok(self.store.read(session_ref, |tx| {
            let (_, state) = tx.transport_shared()?;
            let Some(mid) = state[STATE]["mid"].as_str() else {
                return Ok(false);
            };
            Ok(tx.cut_cause_of(mid, id)?.is_some())
        })?)
    }
}

#[cfg(test)]
mod cycle_message_tests {
    use super::ToolCycle;

    #[test]
    fn the_message_names_an_order_only_between_steps() {
        let said = |rounds, calls, repeats| {
            let cycle = ToolCycle {
                rounds,
                calls,
                repeats,
            };
            cycle.message()
        };
        assert!(said(1, 1, 19).starts_with("The same tool call returned the same result 19 times"));
        assert!(said(2, 2, 19).contains(
            "2 tool calls returned the same results 19 times in a row, in the same order;"
        ));
        assert!(said(1, 3, 20)
            .contains("3 tool calls returned the same results 20 times in a row; the next"));
    }
}
