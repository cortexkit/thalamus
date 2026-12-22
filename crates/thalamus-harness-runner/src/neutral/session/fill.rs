//! A step's fill reading: how many prompt tokens the request behind an assistant step put
//! in front of the model that answered it, which is how full the session's window was at
//! that step.
//!
//! A step's usage is what was billed for it, and its prompt size is usually its fill
//! reading as well. Not when the model provider answered the request by running it again
//! on another model (a server-side fallback): the provider bills both runs, so the step's
//! prompt size is the sum of two prompts, up to about twice what the window holds. A host
//! that keeps the answering run's own counts beside such a step gives the step's fill
//! reading from them; a host that keeps only that the step was summed gives it none.
//! Billing keeps the summed usage: only a reader of how full the window is takes the fill
//! reading, and every such reader takes it through [`StepFills::reading`].

use std::collections::HashMap;

use cortexkit_role_compaction::read::Entry;
use serde_json::Value;

/// What one assistant step's host row says about how full the window was, besides its
/// usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fill {
    /// The prompt size in the step's usage is its fill reading.
    Usage,
    /// The step's usage sums more than one run of its request; this is the prompt size of
    /// the run that answered.
    Answered(u64),
    /// The host's row has no usage; this is the prompt size the runner saw the provider
    /// report for the step's request.
    Reported(u64),
    /// The step's usage sums more than one run of its request, and the answering run's
    /// prompt size isn't known: the step has no fill reading.
    Unmeasured,
}

/// The fill of each step of a session whose usage isn't its fill reading ([`Fill`]), by
/// message id. A step not listed reads its usage, so an empty set reads every step's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StepFills(HashMap<String, Option<u64>>);

impl StepFills {
    /// Record step `mid`'s fill.
    pub fn insert(&mut self, mid: &str, fill: Fill) {
        match fill {
            Fill::Usage => {
                self.0.remove(mid);
            }
            Fill::Answered(tokens) | Fill::Reported(tokens) => {
                self.0.insert(mid.to_owned(), Some(tokens));
            }
            Fill::Unmeasured => {
                self.0.insert(mid.to_owned(), None);
            }
        }
    }

    /// `entry`'s fill reading: the answering run's prompt size for a step whose usage
    /// sums several runs, else the prompt size its usage reports. `None` when it has none
    /// (no usage reported, or a summed step whose answering run wasn't kept), so a reader
    /// looking for the newest reading goes on to an older step, as it does past a step
    /// that reported nothing.
    pub fn reading(&self, entry: &Entry) -> Option<u64> {
        match self.0.get(&entry.mid) {
            Some(reading) => *reading,
            None => entry.usage.as_ref()?.prompt_tokens,
        }
    }
}

/// The prompt size of the run that answered a request its model provider ran more than
/// once, read from `iterations`, the provider's list of those runs in order. Each run is
/// `{"type": "message" | "fallback_message", "input_tokens", "cache_read_input_tokens",
/// "cache_creation_input_tokens", ...}`, a missing cache count meaning 0. The run that
/// answered is the last of type `fallback_message`, and its prompt size is its input plus
/// its cache reads and cache writes.
///
/// `None` when no run has that type, when one of its counts isn't a whole number, or when
/// they add up to 0, a count nobody measured.
pub fn answering_prompt(iterations: &Value) -> Option<u64> {
    let run = iterations
        .as_array()?
        .iter()
        .rev()
        .find(|run| run["type"] == "fallback_message")?;
    let cache = |key: &str| match &run[key] {
        Value::Null => Some(0),
        count => count.as_u64(),
    };
    let prompt = run["input_tokens"]
        .as_u64()?
        .checked_add(cache("cache_read_input_tokens")?)?
        .checked_add(cache("cache_creation_input_tokens")?)?;
    (prompt > 0).then_some(prompt)
}

#[cfg(test)]
pub(crate) mod tests;
