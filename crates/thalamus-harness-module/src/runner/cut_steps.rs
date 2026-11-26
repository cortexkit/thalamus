//! A length-stopped model step is not necessarily a final answer. Track only the
//! current step's undecided calls and the consecutive cut-step count of its run.
use super::store::entry_codec::{DecodedEntry, EntryCodec};
use super::{store, Refusal, RunRecord, Runner};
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

pub(super) fn annotate_finish(event: &mut Value, cause: &str) {
    event["outcome"] = json!(cortexkit_role_llm_runner::live::tool_outcomes::DENIED);
    if cause == INCOMPLETE {
        event["reason"] = json!(INCOMPLETE);
    }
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
}

impl LengthStep {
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
    let (_, transport) = tx.transport()?;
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
    let (_, mut transport) = tx.transport()?;
    let mut step = transport
        .get(STATE)
        .map(|value| serde_json::from_value::<LengthStep>(value.clone()))
        .transpose()
        .map_err(|_| rusqlite::Error::InvalidQuery)?
        .unwrap_or_default();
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
        };
        incomplete = calls.incomplete;
    } else if facts.step {
        if transport
            .as_object_mut()
            .expect("transport object")
            .remove(STATE)
            .is_some()
        {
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
    transport[STATE] = json!(step);
    tx.put_transport(&transport)?;
    Ok(())
}

fn end(tx: &mut store::Tx<'_>, run: &str, code: &'static str, now: u64) -> rusqlite::Result<bool> {
    let Some(mut record) = tx.run_state::<RunRecord>(run)? else {
        return Ok(false);
    };
    if record.terminal() || record.cancel_requested {
        return Ok(false);
    }
    let message = match code {
        provider_codes::OUTPUT_LIMIT => OUTPUT_LIMIT_MESSAGE,
        provider_codes::TOOL_LOOP => {
            "The run stopped before repeating the same tool call for the twentieth time."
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
pub(super) fn decision(
    tx: &store::Tx<'_>,
    lineage: &str,
    run: &str,
) -> rusqlite::Result<(bool, bool)> {
    let (_, transport) = tx.transport()?;
    let Some(value) = transport.get(STATE) else {
        return Ok((false, false));
    };
    let step: LengthStep =
        serde_json::from_value(value.clone()).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(if step.run == run && step.lineage == lineage {
        (step.count() >= LIMIT, !step.has_tools)
    } else {
        (false, false)
    })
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
    pub(crate) fn end_guarded_run(
        &self,
        session_ref: &str,
        run: &str,
        code: &'static str,
    ) -> Result<bool, Refusal> {
        let now = self.now();
        Ok(self
            .store
            .write(session_ref, |tx| end(tx, run, code, now))?)
    }

    pub(crate) fn cut_result_seen(&self, session_ref: &str, id: &str) -> Result<bool, Refusal> {
        Ok(self.store.read(session_ref, |tx| {
            let (_, state) = tx.transport()?;
            let Some(mid) = state[STATE]["mid"].as_str() else {
                return Ok(false);
            };
            Ok(tx.cut_cause_of(mid, id)?.is_some())
        })?)
    }
}
