//! The calls that a change of harness brought into this session with the whole chat.
//!
//! One way to change the harness leaves the chat's older messages behind in sealed files and keeps
//! what stands beside the others in [`super::moved_messages`]. The other way, which this is for,
//! writes the whole chat into the new harness's own files. Those have no place for what the runner
//! knows about a call: the key it was given, the runner that gave it, the tool definition it ran
//! under, when it ran. Apps find a call's diff or saved output by the key, so the call must keep
//! it. The runner stores what the session before served for each call, by the reply that makes the
//! calls here, and every read of that reply answers from it.
//!
//! These facts are only read. Everything this session writes or looks up for a call, such as its
//! dispatch or its result, still goes by the key that this session derives itself
//! ([`crate::runner::call_identity::CallKeys`]). So a brought call can't be run or answered again.
//!
//! One row of `harness_runner_imported_display` holds the calls of one reply, in the reply's
//! order. A build from before this kind existed never asks for it.

use super::{params, Tx};
use cortexkit_role_llm_runner::display::ToolCallPart;
use cortexkit_role_llm_runner::read::{ToolCallAttribution, ToolTime};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The kind of these rows in `harness_runner_imported_display`.
pub(crate) const KIND: &str = "calls";

/// One call as the session it came from served it.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct KeptCall {
    pub call: ToolCallAttribution,
    /// `None` when `session.read` listed no time for the call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time: Option<ToolTime>,
    /// Why the call was never sent, which a read gives beside its time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The facts of the call's display entry, where they weren't those of `time`: a harness may
    /// not report a call's start, and then only the display entry had the runner's own record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown: Option<Shown>,
}

/// What a call's display entry says about it besides its key.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct Shown {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_pin: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unanswered: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provider_executed: bool,
}

impl Shown {
    pub fn of_time(time: &ToolTime) -> Self {
        Self {
            schema_pin: time.schema_pin.clone(),
            started_at: time.started_at,
            finished_at: time.finished_at,
            outcome: time.outcome.clone(),
            output_bytes: time.output_bytes,
            unanswered: time.unanswered.clone(),
            provider_executed: time.provider_executed,
        }
    }
}

impl KeptCall {
    /// The facts of the call's display entry.
    pub fn shown(&self) -> Shown {
        let of_time = || self.time.as_ref().map(Shown::of_time);
        self.shown.clone().or_else(of_time).unwrap_or_default()
    }

    /// Put the call's facts on its display entry `part`.
    pub fn show(&self, part: &mut ToolCallPart) {
        let shown = self.shown();
        if let Some(name) = self.time.as_ref().and_then(|time| time.name.as_ref()) {
            part.name.clone_from(name);
        }
        part.call_key.clone_from(&self.call.call_key);
        part.call_carrier.clone_from(&self.call.call_carrier);
        part.schema_pin = shown.schema_pin;
        part.started_at = shown.started_at;
        part.finished_at = shown.finished_at;
        part.outcome = shown.outcome;
        part.output_bytes = shown.output_bytes;
        part.unanswered = shown.unanswered;
        part.provider_executed = shown.provider_executed;
        // The set is stored under the key this session derives, and names the call it is on.
        if let Some(refs) = &mut part.output_refs {
            refs.call_key.clone_from(&self.call.call_key);
            refs.call_carrier.clone_from(&self.call.call_carrier);
        }
    }
}

/// The kept calls of one reply that no call of the reply has taken yet.
#[derive(Debug, Default)]
pub struct KeptCalls(Vec<KeptCall>);

impl KeptCalls {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The facts of the reply's next call with the model's id `id`. A model can give two calls of
    /// one reply the same id: each asks once, in the reply's order.
    pub fn take(&mut self, id: &str) -> Option<KeptCall> {
        let at = self
            .0
            .iter()
            .position(|kept| kept.call.tool_call_id == id)?;
        Some(self.0.remove(at))
    }

    pub fn into_calls(self) -> Vec<KeptCall> {
        self.0
    }
}

/// The rows a write removed, until it ends: the reply's id and the row's facts.
pub(super) type CutCalls = std::cell::RefCell<BTreeMap<String, String>>;

impl Tx<'_> {
    /// The calls kept for reply `mid`, from legacy display records or facts beside the message.
    pub(crate) fn kept_calls(&self, mid: &str) -> rusqlite::Result<KeptCalls> {
        if let Some(legacy) = self.imported_display(KIND, mid)? {
            return Ok(KeptCalls(legacy));
        }
        let Some(beside) = self.moved_beside(mid)? else {
            return Ok(KeptCalls::default());
        };
        let mut times = beside.facts.tool_times;
        Ok(KeptCalls(
            beside
                .facts
                .tool_calls
                .into_iter()
                .map(|call| {
                    let time = times
                        .iter()
                        .position(|time| {
                            time.tool_call_id == call.tool_call_id && time.call_key == call.call_key
                        })
                        .map(|at| times.remove(at));
                    let reason = beside
                        .incomplete_calls
                        .contains(&call.tool_call_id)
                        .then(|| crate::runner::cut_steps::INCOMPLETE.to_owned());
                    KeptCall {
                        call,
                        time,
                        reason,
                        shown: None,
                    }
                })
                .collect(),
        ))
    }

    /// Forget the kept calls of the messages `mids`, which leave the session: some harnesses
    /// number their messages, so a later message can get the id of one that an undo removed. A
    /// later part of this write can store some of them again ([`Self::return_kept_calls`]).
    pub(super) fn cut_kept_calls(&self, mids: &[&str]) -> rusqlite::Result<()> {
        let mut cut = self.cut_calls.borrow_mut();
        let mut delete = self.tx.prepare_cached(
            "DELETE FROM harness_runner_imported_display
             WHERE session_ref=?1 AND kind=?2 AND id=?3 RETURNING facts",
        )?;
        for mid in mids {
            let mut rows = delete.query(params![self.session_ref, KIND, mid])?;
            if let Some(row) = rows.next()? {
                cut.insert((*mid).to_owned(), row.get(0)?);
            }
        }
        Ok(())
    }

    /// Put back the kept calls that this write removed with messages it now stores again.
    pub(super) fn return_kept_calls(&self, mids: &[&str]) -> rusqlite::Result<()> {
        let mut cut = self.cut_calls.borrow_mut();
        if cut.is_empty() {
            return Ok(());
        }
        for mid in mids {
            if let Some(facts) = cut.remove(*mid) {
                self.tx.execute(
                    "INSERT INTO harness_runner_imported_display VALUES (?1,?2,?3,?4)",
                    params![self.session_ref, KIND, mid, facts],
                )?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
