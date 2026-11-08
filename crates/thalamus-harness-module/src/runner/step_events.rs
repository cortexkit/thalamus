//! Content-free step hints (`step.finished.v1`, llm-runner contract §14.3): one per
//! finished model step of an OpenCode 2 session or a Pi head, published on
//! `ck.{acct}.live.thalamus-harness.step.finished.v1`.
//!
//! A step's hint is built in the store write that first counts the step under its run
//! (`Tx::count_step_facts`, the once-per-message count `session_usage` keeps), and the
//! publisher queues it only after that write commits (`Store::transact`), so no hint
//! goes out before its step is durable. The publisher stores the hint's body before
//! queueing it, as it does the turn events (`turn_events`), so a bus outage delays a
//! hint rather than losing it.
//!
//! The hint carries what the host's stored row already says about its step: the run, the
//! model, the token counts the provider reported (the counts `run_usage` and
//! `session_usage` sum, less the zeros a host writes for a count it wasn't given), when
//! the step started and finished, and how it ended. A step the host recorded as failed
//! or stopped gets a hint too, as the contract asks; a step the host never finished (no
//! finished row) has no hint, since it isn't a recorded step. Anything the runner
//! doesn't know is left out, never sent as zero.
use super::{usage::EntryFacts, RunRecord, Runner, SessionRecord};
use crate::session_events::{Notice, Publisher};
use cortexkit_role_llm_runner::step_events::{StepEvents, StepFinished, StepRef};
use serde_json::Value;
use std::sync::Arc;
use thalamus_harness::session_events::SessionBinding;

impl Runner {
    pub(crate) fn set_step_publisher(&self, publisher: Arc<Publisher>) {
        *self
            .store
            .step_publisher
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(publisher);
    }
}

/// The publication policy a `role.describe` declaring `step_events` carries: one hint per
/// finished step (a step the host retried inside itself is one step), matched to history
/// by the host's own id for the step's message (`harness_step_ref`).
pub(super) fn policy() -> StepEvents {
    StepEvents::new("per_completed_step", "harness")
}

/// Whether the runner serving `harness` publishes step hints: exactly when its
/// `role.describe` declares `step_events`, so the two can't disagree.
fn publishes(harness: &str) -> bool {
    super::declares_group(
        harness,
        cortexkit_role_llm_runner::capabilities::STEP_EVENTS,
    )
}

/// A step as the store first counts it under its run.
pub(super) struct RecordedStep<'a> {
    /// The history line the step's message is stored in, and its position there: together
    /// the step's durable log position (`log_incarnation`, `seq`).
    pub lineage: &'a str,
    pub ordinal: u64,
    /// The host's id for the step's message, which names the step.
    pub mid: &'a str,
    pub run_id: &'a str,
    /// The message as the host stored it.
    pub row: &'a Value,
    /// What the session's entry codec read from it.
    pub facts: &'a EntryFacts,
}

/// The hint for `step` of `session`, or `None` when the session's runner doesn't declare
/// `step_events`, the message isn't a finished step, or its row lacks a fact the hint
/// requires. `run` is the step's run record, when the store holds it.
pub(super) fn notice(
    session: &SessionRecord,
    run: Option<&RunRecord>,
    step: &RecordedStep<'_>,
) -> Option<Notice> {
    if !step.facts.step || !publishes(&session.harness) {
        return None;
    }
    let cancelled = run.is_some_and(|run| run.cancel_requested);
    let Some(host) = host_step(&session.harness, step.row, step.facts, cancelled) else {
        tracing::warn!(target: "session_events", reason = "step_hint_times_unknown", "step hint unavailable");
        return None;
    };
    // Both are required members. A row that names no model is a host fault, and a
    // made-up name would be read as a real one.
    if step.facts.provider.is_empty() || step.facts.model.is_empty() {
        tracing::warn!(target: "session_events", reason = "step_hint_model_unknown", "step hint unavailable");
        return None;
    }
    let runner = crate::runner_module(&session.harness);
    let session_ref =
        cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
            runner,
            harness: &session.harness,
            session: &session.session,
        });
    let mut hint = StepFinished::new(
        StepRef::new(runner, session_ref, step.lineage, step.ordinal),
        step.run_id,
        step.mid,
        std::num::NonZeroU64::MIN,
        host.terminal_status,
        &session.harness,
        &session.session,
        &step.facts.provider,
        &step.facts.model,
        host.started_at_ms,
        host.finished_at_ms,
    )
    .with_harness_step_ref(step.mid)
    .with_usage(host_counts(&session.harness, step.row, step.facts.usage));
    // The runner's output count includes reasoning (`runner::usage`, llm-runner §6.4).
    if hint.reasoning_tokens.is_some() {
        hint = hint.with_reasoning_included_in_output(true);
    }
    if let Some(finish) = finish_reason(&session.harness, step.facts) {
        hint = hint.with_finish_reason(finish);
    }
    // The routing decision the run was started under, so a reader can tie each step's
    // usage to it. llm-runner's readers-first rule (§14.3) holds this member back until
    // every reader of these hints decodes llm-runner 0.8.7 or later, because the hint's
    // type refuses members it doesn't know, so an older reader would refuse the whole
    // hint. Every reader of this module's hints decodes 0.8.7 or later.
    if let Some(decision) = run.and_then(|run| run.route_decision_id.as_deref()) {
        hint = hint.with_route_decision_id(decision);
    }
    let events_ref = events_session_ref(session).unwrap_or_else(|| hint.session_ref.clone());
    match Notice::step_finished(
        &hint,
        events_ref,
        session.launch.agent.clone(),
        session.launch.scope.clone(),
    ) {
        Ok(notice) => Some(notice),
        Err(_) => {
            tracing::warn!(target: "session_events", reason = "step_hint_invalid", "step hint unavailable");
            None
        }
    }
}

/// When a step started and finished, and how it ended, as its host's row records them.
struct HostStep {
    started_at_ms: u64,
    finished_at_ms: u64,
    terminal_status: &'static str,
}

/// `row`'s step times and ending, read the way its host writes them. A step the host
/// stopped is `cancelled` when a caller asked to cancel its run, `interrupted` otherwise
/// (the person stopped it, say); a step that ended with any other error is `failed`.
fn host_step(harness: &str, row: &Value, facts: &EntryFacts, cancelled: bool) -> Option<HostStep> {
    let stopped = if cancelled {
        "cancelled"
    } else {
        "interrupted"
    };
    let ending = |aborted: bool| match (facts.errored, aborted) {
        (false, _) => "completed",
        (true, true) => stopped,
        (true, false) => "failed",
    };
    match harness {
        // OpenCode 2 stamps an assistant row when its model call starts (`time.created`)
        // and when the step ends (`time.completed`), and marks a step it stopped with
        // `error: {type: "aborted"}`.
        crate::opencode2::HARNESS => Some(HostStep {
            started_at_ms: row["time"]["created"].as_u64()?,
            finished_at_ms: row["time"]["completed"].as_u64()?,
            terminal_status: ending(row["error"]["type"] == "aborted"),
        }),
        // Pi stamps an assistant message as its model call starts (`message.timestamp`, in
        // milliseconds) and writes its journal entry as the message ends (`timestamp`),
        // with the step's ending in `stopReason`.
        crate::pi_head::HARNESS => Some(HostStep {
            started_at_ms: row["message"]["timestamp"].as_u64()?,
            finished_at_ms: super::read::pi_entry_time(row)?,
            terminal_status: ending(row["message"]["stopReason"] == "aborted"),
        }),
        // Claude Code sessions don't declare `step_events` yet, so `notice` never gets
        // here for them. Their hints hook in at this match, reading the step times and
        // ending Claude Code records, once their describe declares the group.
        _ => None,
    }
}

/// The step's counts as its host stored them. On OpenCode 2 that includes zeros: a hint's
/// row is later replaced by the row usage-steps records from the same host record
/// (`harness_step_ref`), which reads every stored count, zeros too. A hint that left a
/// zero out would describe the step differently from the row that replaces it, and a
/// cache verdict computed on the hint (a stored `0` cache read next to a large cache
/// write, say) would differ from the one on the recorded row. A row whose counts are all
/// zero is OpenCode's "nothing reported" (a failed or stopped step stores all zeros), so
/// it carries no counts. OpenCode 2's `usage` drops every zero for run totals
/// (llm-runner §6.4), so these counts are read again from the row.
///
/// Pi's hint still leaves zeros out: Pi starts every reply's usage at zero and writes
/// zero for reasoning its provider didn't count, and Pi hint rows don't yet join a
/// recorded row.
fn host_counts(
    harness: &str,
    row: &Value,
    usage: cortexkit_role_llm_runner::run::StepUsage,
) -> cortexkit_role_llm_runner::run::StepUsage {
    if harness != crate::opencode2::HARNESS {
        let reading = |count: Option<u64>| count.filter(|count| *count > 0);
        let mut kept = cortexkit_role_llm_runner::run::StepUsage::unreported();
        kept.input_tokens = reading(usage.input_tokens);
        kept.cached_input_tokens = reading(usage.cached_input_tokens);
        kept.cache_write_tokens = reading(usage.cache_write_tokens);
        kept.output_tokens = reading(usage.output_tokens);
        kept.reasoning_tokens = reading(usage.reasoning_tokens);
        return kept;
    }
    let tokens = &row["tokens"];
    let count = |value: &Value| {
        value
            .as_f64()
            .filter(|count| count.is_finite() && *count >= 0.0)
            .map(|count| count as u64)
    };
    let input = count(&tokens["input"]);
    let read = count(&tokens["cache"]["read"]);
    let write = count(&tokens["cache"]["write"]);
    let output = count(&tokens["output"]);
    let reasoning = count(&tokens["reasoning"]);
    let mut stored = cortexkit_role_llm_runner::run::StepUsage::unreported();
    if [input, read, write, output, reasoning]
        .iter()
        .all(|count| count.unwrap_or(0) == 0)
    {
        return stored;
    }
    stored.input_tokens = input;
    stored.cached_input_tokens = read;
    stored.cache_write_tokens = write;
    // The runner's output count includes reasoning, which OpenCode stores apart
    // (`runner::usage`).
    stored.output_tokens = match (output, reasoning) {
        (None, None) => None,
        (output, reasoning) => Some(output.unwrap_or(0).saturating_add(reasoning.unwrap_or(0))),
    };
    stored.reasoning_tokens = reasoning;
    stored
}

/// The step's finish reason, normalized as `run.result`'s is (llm-runner §6.6), so no
/// host string reaches the hint as written.
fn finish_reason(harness: &str, facts: &EntryFacts) -> Option<String> {
    let source = super::store::entry_codec::for_harness(harness)
        .ok()?
        .finish_source()?;
    cortexkit_role_llm_runner::finish::normalize(source, facts.finish.as_deref(), false)
        .ok()
        .flatten()
        .map(|finish| finish.as_str().to_owned())
}

/// The reference this module's session events give `session`, the one its turn events
/// carry (`turn_events`): over the host's native session id rather than the caller's.
fn events_session_ref(session: &SessionRecord) -> Option<String> {
    let host = session.host.as_ref()?;
    SessionBinding::new(
        crate::runner_module(&session.harness),
        host.host.harness,
        &host.native_id.0,
        None,
    )
    .map(|binding| binding.session_ref.as_str().to_owned())
}

#[cfg(test)]
#[path = "tests_step_events.rs"]
mod tests;
