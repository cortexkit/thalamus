//! Linking the tool results a Claude Code pass takes in to the cut counts of the calls
//! they answer (llm-runner §11.3.1), before the pass hands the messages to the runner.
//! Claude Code stores a call's result in a user entry apart from the answer that made the
//! call; only the session file proves which answer's call a result row answers.
use super::super::journal::{EntryRef, Journal, JournalError, StoredResult};
use super::{recorded_result, ClaudeCodeHost, Session};
use crate::runner::{ResultJoin, Runner};
use serde_json::Value;
use std::collections::HashMap;

/// Why the results of a pass couldn't be linked. Either way the pass stops before it
/// hands the messages over, so the link is made when the next pass takes them in.
pub(super) enum JoinError {
    /// The session file couldn't be read.
    Journal(JournalError),
    /// The runner's store couldn't be read or written.
    Store(String),
}

/// The results the new entries `fresh` other than answers hold, each with how it ended
/// and the call the file proves it answers ([`Journal::result_answer`]), at the entry and
/// display part showing it. A `tool_use` id one message holds twice is left out, as is a
/// result the file doesn't tie to exactly one answer.
pub(super) fn result_joins(
    journal: &Journal,
    fresh: &[&EntryRef],
    bodies: &HashMap<String, Value>,
) -> Result<Vec<(StoredResult, ResultJoin)>, JoinError> {
    let codec = crate::runner::store::entry_codec::for_harness(crate::runner::host::CLAUDE_CODE)
        .map_err(|error| JoinError::Store(error.to_string()))?;
    let mut joins = Vec::new();
    for entry in fresh.iter().filter(|entry| entry.role != "assistant") {
        let Some(body) = bodies.get(&entry.mid) else {
            continue;
        };
        let parts = codec.result_parts(body);
        for part in &parts {
            let id = part.tool_call_id;
            if parts
                .iter()
                .filter(|other| other.tool_call_id == id)
                .count()
                != 1
            {
                continue;
            }
            let Some(answer) = journal.result_answer(&entry.body_hash, id) else {
                continue;
            };
            let Some(stored) = journal
                .stored_result(&answer, id)
                .map_err(JoinError::Journal)?
            else {
                continue;
            };
            joins.push((
                stored,
                ResultJoin {
                    call_key: format!("{answer}/{id}"),
                    mid: entry.mid.clone(),
                    part: part.part.clone(),
                },
            ));
        }
    }
    Ok(joins)
}

/// Bind the results `joins` names to their calls' cut counts, for each call whose record
/// would be tombstoned on the stored result (`ClaudeCodeHost::results_stored`): its record
/// has its outcome, no withdrawal answer, wasn't cut off by a stop, and ended as the
/// stored result says. A result Claude Code wrote itself in place of the call's answer
/// gets no counts. One read finds the cut calls among the joins; a pass with none writes
/// nothing. An error is the store's, which the pass retries before handing over.
pub(super) fn bind(
    runner: &Runner,
    reference: &str,
    joins: Vec<(StoredResult, ResultJoin)>,
) -> Result<(), String> {
    let keys: Vec<&str> = joins
        .iter()
        .map(|(_, join)| join.call_key.as_str())
        .collect();
    let records = runner
        .cut_call_records(reference, &keys)
        .map_err(|error| error.to_string())?;
    if records.is_empty() {
        return Ok(());
    }
    let joins: Vec<ResultJoin> = joins
        .into_iter()
        .filter(|(stored, join)| {
            records.iter().any(|record| {
                record.call_key == join.call_key
                    && record.withdrawal.is_none()
                    && !record.stopped_unanswered()
                    && recorded_result(record) == Some(*stored)
            })
        })
        .map(|(_, join)| join)
        .collect();
    runner
        .bind_result_parts(reference, &joins)
        .map_err(|error| error.to_string())
}

impl ClaudeCodeHost {
    /// The runner now holds the messages carrying the results of `session`'s calls among
    /// `results` (`tool_use` ids), so their records need keep only that the calls ran
    /// ([`Runner::tombstone_tool_calls`]). A call whose record's outcome differs from what
    /// its stored result tells keeps its outcome: say Claude Code stopped waiting for the
    /// call and stored an error, and the call then succeeded. The record says what the
    /// call did, and the stored result only what the model was told, so the record stays.
    /// So does the record of a call stopped while its provider held it: it keeps the
    /// provider's answer to the withdrawal, which may be the call's late result, while
    /// Claude Code's stored result only says it stopped waiting. And so does that of a call
    /// a stop cut off before its provider answered, which reads take the stop from.
    pub(super) async fn results_stored(
        &self,
        runner: &Runner,
        session: &Session,
        results: &std::collections::BTreeSet<String>,
    ) {
        if results.is_empty() {
            return;
        }
        let stored: Vec<(String, StoredResult)> = {
            let journal = session.journal.lock().await;
            journal
                .results_among(results)
                .into_iter()
                .filter_map(|(mid, id)| {
                    let stored = journal.stored_result(&mid, &id).ok().flatten()?;
                    Some((format!("{mid}/{id}"), stored))
                })
                .collect()
        };
        let keys: Vec<String> = stored
            .into_iter()
            .filter(|(key, stored)| {
                matches!(runner.tool_call_record(&session.reference, key),
                    Ok(Some(record)) if record.withdrawal.is_none()
                        && !record.stopped_unanswered()
                        && recorded_result(&record) == Some(*stored))
            })
            .map(|(key, _)| key)
            .collect();
        if let Err(error) = runner.tombstone_tool_calls(&session.reference, &keys) {
            tracing::warn!(target: "claude_code", session = %session.reference, %error,
                "stored calls' records were kept whole");
        }
    }
}
