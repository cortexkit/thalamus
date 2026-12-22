//! Content-free step hints (`step.finished.v1`, llm-runner contract §14.3): one per
//! finished model step of an OpenCode 2, Pi, Claude Code or Antigravity session, published on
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
//! model, the token counts available in the host row (with all-zero placeholders
//! omitted), when the step started and finished, and how it ended. OpenCode and Pi hints carry cache
//! facts from billing reports matched before the hint was built. Reports that arrive
//! later are not waited for, and the hint is not republished. Claude Code hints use the
//! run's cache policy and the gateway's warming state. A step recorded as failed or
//! stopped gets a hint too, as the contract asks; a step the host never finished (no finished row)
//! has no hint, since it isn't a recorded step. Anything the runner doesn't know is left
//! out, never sent as zero.
pub use super::{usage::EntryFacts, RunRecord, Runner, SessionRecord};
use crate::session_events::{Notice, Publisher};
use cortexkit_role_llm_runner::step_events::{StepEvents, StepFinished, StepRef};
use serde_json::Value;
use std::sync::Arc;

pub mod causes;

/// Whether a step event names the reply it is about (`message_id`, llm-runner 0.8.37).
/// Set this to `false` to roll back while a step-event reader still runs an earlier
/// contract: such a reader refuses a body with a member it doesn't know, and would drop
/// the whole event.
pub const MESSAGE_ID: bool = true;

/// Whether a step event's cache facts carry `chain` (llm-runner 0.10.7). Set this to
/// `false` to roll back while a step-event reader still runs an earlier contract: `cache`
/// is closed to unknown members, so such a reader would drop the whole event.
pub(super) const CACHE_CHAIN: bool = true;

/// Whether Claude Code step events use request ids and billing roots name `owner_session`.
/// Usage steps need both to replace a live hint with the row read from the session file.
/// Set this to `false` for usage-steps readers older than 0.2.7.
pub const STEP_KEY_AND_OWNER_SESSION: bool = true;

/// Unpublished step events and the wire switches as they stood when the store transaction
/// began, so every event in the transaction has the same shape.
pub(super) struct HintQueue {
    pub pending: std::cell::RefCell<Vec<StagedHint>>,
    /// [`MESSAGE_ID`].
    pub message_id: bool,
    /// [`STEP_KEY_AND_OWNER_SESSION`].
    pub claude_code_step_key: bool,
    /// [`CACHE_CHAIN`].
    pub cache_chain: bool,
    pub cache_policy: Arc<super::cache_policy::State>,
    pub causes: Arc<causes::Requests>,
    pub routing: Option<Arc<crate::routing::Relay>>,
}

impl Runner {
    /// Publish this runner's session events through `publisher`. A write stores its
    /// notices' bodies in its own transaction (`Publisher::stage`), so `publisher` must
    /// keep them in this runner's store.
    pub fn set_step_publisher(&self, publisher: Arc<Publisher>) {
        assert!(
            self.store.holds_bodies_of(&publisher),
            "the session events publisher must store its bodies in the runner's store"
        );
        *self
            .store
            .step_publisher
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(publisher);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_step_message_id(&self, on: bool) {
        self.store
            .step_message_id
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_claude_code_step_key(&self, on: bool) {
        self.store
            .claude_code_step_key
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_step_cache_chain(&self, on: bool) {
        self.store
            .step_cache_chain
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The publication policy a `role.describe` declaring `step_events` carries: one hint per
/// finished step (a step the host retried inside itself is one step), matched to history
/// by the key the step's host record is stored under (`harness_step_ref`).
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
pub struct RecordedStep<'a> {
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

impl<'a> RecordedStep<'a> {
    pub(super) fn reply_mid(&self) -> Option<&'a str> {
        // An error placeholder counted as a step isn't the reply placed for the caller.
        // The stored mid is the one session.read serves, not the usage-feed key.
        (self.facts.assistant
            && !self.facts.errored
            && cortexkit_role_llm_runner::step_events::valid_message_id(self.mid))
        .then_some(self.mid)
    }
}

/// A live hint and its missing-cache reason, counted only after the write commits.
pub(super) struct StagedHint {
    pub notice: Notice,
    pub missing_cache: Option<crate::payer::MissingCache>,
}

/// The hint for `step` of `session`, or `None` when the session's runner doesn't declare
/// `step_events`, the message isn't a finished step, or its row lacks a fact the hint
/// requires. `run` is the step's run record, when the store holds it. `cache` is the
/// validated cache report available when this hint was built.
#[cfg(any(test, feature = "test-seams"))]
pub fn notice(
    session: &SessionRecord,
    run: Option<&RunRecord>,
    step: &RecordedStep<'_>,
    cache: Option<cortexkit_role_llm_runner::cache::Report>,
) -> Option<Notice> {
    notice_with_switches(
        session,
        run,
        step,
        cache,
        MESSAGE_ID,
        STEP_KEY_AND_OWNER_SESSION,
        causes::Facts::default(),
    )
}

pub fn notice_with_switches(
    session: &SessionRecord,
    run: Option<&RunRecord>,
    step: &RecordedStep<'_>,
    cache: Option<cortexkit_role_llm_runner::cache::Report>,
    message_id: bool,
    claude_code_step_key: bool,
    causes: causes::Facts,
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
    let harness_step_ref = match step_key(&session.harness, step, claude_code_step_key) {
        Ok(key) => key,
        Err(missing) => {
            tracing::warn!(target: "session_events", reason = "step_hint_ref_unknown", session = %session.session, mid = step.mid, missing, "step hint unavailable");
            return None;
        }
    };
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
    .with_harness_step_ref(harness_step_ref);
    hint.sent_to_last_content_ms = host.sent_to_last_ms;
    hint.first_to_last_content_ms = host.first_to_last_ms;
    if let Some(stopped) = &step.facts.stopped {
        let counts = stopped.counts();
        hint = hint.with_usage(super::usage::stopped::step_counts(&counts));
        hint.cache_write_5m_tokens = counts.cache_write_5m;
        hint.cache_write_1h_tokens = counts.cache_write_1h;
        hint.estimated = stopped.estimated();
        if hint.reasoning_tokens.is_some() {
            hint.reasoning_included_in_output = counts.reasoning_included_in_output;
        }
    } else {
        hint = hint.with_usage(host_counts(&session.harness, step.row, step.facts.usage));
        // The runner's stored output count includes reasoning.
        if hint.reasoning_tokens.is_some() {
            hint = hint.with_reasoning_included_in_output(true);
        }
    }
    if let Some(mid) = step.reply_mid().filter(|_| message_id) {
        hint = hint.with_message_id(mid);
    }
    if let Some(finish) = finish_reason(&session.harness, step.facts) {
        hint = hint.with_finish_reason(finish);
    }
    // The routing decision the run was started under, so a reader can tie each step's
    // usage to it. llm-runner's readers-first rule (§14.3) holds this member back until
    // every reader of these hints decodes llm-runner 0.8.7 or later, because the hint's
    // type refuses members it doesn't know, so an older reader would refuse the whole
    // hint.
    if let Some(decision) = run.and_then(|run| run.route_decision_id.as_deref()) {
        hint = hint.with_route_decision_id(decision);
    }
    hint.cache = cache;
    let events_ref = hint.session_ref.clone();
    causes.apply(&mut hint);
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

/// The key a step event names its host record by. A Claude Code reply that used tokens is
/// keyed by the request id Claude Code wrote beside it, or by the provider's message id
/// when the upstream sent no request id, both through the usage feed's own function, so
/// the live row joins the row the feed records from the session file. A priced stopped
/// reply uses that same key to join its payer row. An Antigravity reply is keyed by its
/// billing row's `attempt_id`. Other steps keep [`harness_step_ref`]'s key.
pub(super) fn step_key(
    harness: &str,
    step: &RecordedStep<'_>,
    claude_code_step_key: bool,
) -> Result<String, &'static str> {
    let usage = step.facts.usage;
    let has_usage = [
        usage.input_tokens,
        usage.cached_input_tokens,
        usage.cache_write_tokens,
        usage.output_tokens,
        usage.reasoning_tokens,
    ]
    .into_iter()
    .flatten()
    .any(|count| count > 0);
    let priced_stop = step
        .facts
        .stopped
        .as_ref()
        .is_some_and(|stopped| stopped.reply_began);
    if claude_code_step_key && harness == crate::runner::host::CLAUDE_CODE {
        // An upstream may send neither id. There is then no host key and no durable
        // provider-attempt identity to use instead; guessing one would create a row
        // the transcript feed cannot replace. Failed and zero-usage steps default to
        // the stored entry's key unless the stopped payer row can join by provider id.
        let id = step
            .facts
            .host_request_id
            .as_deref()
            .or(step.facts.host_message_id.as_deref());
        let host_step_ref = id.and_then(cortexkit_usage_steps::claude_code_step_ref);
        if !step.facts.errored && has_usage {
            return host_step_ref.ok_or("host_step_id");
        }
        if let Some(host_step_ref) = host_step_ref.filter(|_| priced_stop) {
            return Ok(host_step_ref);
        }
    }
    if harness == crate::runner::host::ANTIGRAVITY {
        // The agent's step ids repeat across sessions, and no usage feed reads its
        // journal: the step is recorded by its billing row, which this id names.
        return step.facts.host_request_id.clone().ok_or("attempt_id");
    }
    harness_step_ref(harness, step.row, step.mid)
}

/// The key the usage feed records `row`'s step under, which the hint names its host record
/// by (`harness_step_ref`), so the live row the hint makes and the recorded row join on
/// `(harness, step_ref)`. That join names no session, so the key must be unique across
/// every session of the host.
///
/// An OpenCode 2 message id (`mid`) is. A Pi journal entry id is unique only within its
/// session file, so a Pi step is keyed by `cortexkit_usage_steps::pi_step_ref`, the
/// derivation the recorder shares, over the entry exactly as Pi stored it. `Err` names the
/// stored member the derivation needed and the entry lacks; such a step gets no hint
/// rather than one keyed some other way, which would never join its recorded row.
pub fn harness_step_ref(harness: &str, row: &Value, mid: &str) -> Result<String, &'static str> {
    if harness != crate::runner::host::PI {
        return Ok(mid.to_owned());
    }
    let message = &row["message"];
    let provider = message["provider"]
        .as_str()
        .filter(|provider| !provider.is_empty())
        .ok_or("message.provider")?;
    let usage = &message["usage"];
    let mut entry = cortexkit_usage_steps::PiEntry::new(provider);
    entry.id = row["id"].as_str();
    // The entry's own timestamp (when Pi wrote it), never `message.timestamp`.
    entry.timestamp = row["timestamp"].as_str();
    // Pi's operations, as the recorder classifies them: a compaction, or a cache warm
    // Pi records as a usage entry. Neither is a model step, so a hint never has one;
    // classified anyway so the entry is the one the recorder keys.
    entry.is_operation =
        row["type"] == "compaction" || (row["type"] == "usage" && row["kind"] == "cache_warm");
    entry.is_assistant_message = row["type"] == "message" && message["role"] == "assistant";
    entry.response_id = message["responseId"].as_str();
    entry.model = message["model"].as_str();
    // Counts as stored: an absent count stays absent, distinct from a stored 0.
    entry.input = usage["input"].as_u64();
    entry.output = usage["output"].as_u64();
    entry.cache_read = usage["cacheRead"].as_u64();
    entry.cache_write = usage["cacheWrite"].as_u64();
    entry.reasoning = usage["reasoning"].as_u64();
    cortexkit_usage_steps::pi_step_ref(&entry).ok_or_else(|| {
        // The derivation refuses only an entry with no usable id, or a message with no
        // response id and no model.
        if entry.id.is_some_and(|id| !id.trim().is_empty()) {
            "message.model"
        } else {
            "id"
        }
    })
}

/// When a step started and finished, and how it ended, as its host's row records them.
pub struct HostStep {
    started_at_ms: u64,
    finished_at_ms: u64,
    /// From sending the request to the reply's last content, and from its first content
    /// to its last, where the host's row records them.
    sent_to_last_ms: Option<u64>,
    first_to_last_ms: Option<u64>,
    pub terminal_status: &'static str,
}

/// `row`'s step times and ending, read the way its host writes them. A step the host
/// stopped is `cancelled` when a caller asked to cancel its run, `interrupted` otherwise
/// (the person stopped it, say); a step that ended with any other error is `failed`.
pub fn host_step(
    harness: &str,
    row: &Value,
    facts: &EntryFacts,
    cancelled: bool,
) -> Option<HostStep> {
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
        //
        // `completed` comes after the step's tools have run, so the content times end at
        // `streamed`, when the model's own reply was over. A request the provider refused
        // leaves no row, so `created` belongs to the attempt that answered.
        crate::runner::host::OPENCODE2 => {
            let time = |name: &str| row["time"][name].as_u64();
            let started_at_ms = time("created")?;
            let since = |start: u64| time("streamed")?.checked_sub(start);
            Some(HostStep {
                started_at_ms,
                finished_at_ms: time("completed")?,
                sent_to_last_ms: since(started_at_ms),
                // A hint whose reply began before its request is refused whole.
                first_to_last_ms: time("firstToken")
                    .filter(|&first| first >= started_at_ms)
                    .and_then(since),
                terminal_status: ending(row["error"]["type"] == "aborted"),
            })
        }
        // Pi stamps an assistant message as its model call starts (`message.timestamp`, in
        // milliseconds) and writes its journal entry as the message ends (`timestamp`),
        // with the step's ending in `stopReason`.
        crate::runner::host::PI => Some(HostStep {
            started_at_ms: row["message"]["timestamp"].as_u64()?,
            finished_at_ms: super::read::pi_entry_time(row)?,
            sent_to_last_ms: None,
            first_to_last_ms: None,
            terminal_status: ending(row["message"]["stopReason"] == "aborted"),
        }),
        // Neither host's row says when its request ran: their gateways do.
        crate::runner::host::CLAUDE_CODE | crate::runner::host::ANTIGRAVITY => {
            use crate::bridge::shim_v4::StepEnding;
            let timing = facts.step_timing.as_ref()?;
            Some(HostStep {
                started_at_ms: timing.started_at_ms,
                finished_at_ms: timing.finished_at_ms,
                sent_to_last_ms: None,
                first_to_last_ms: None,
                terminal_status: match timing.ending {
                    StepEnding::Completed => "completed",
                    StepEnding::Failed => "failed",
                    StepEnding::Interrupted => stopped,
                },
            })
        }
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
/// Pi and Claude Code distinguish a reported zero from an absent count. Their entry
/// readers already suppress an all-zero placeholder, so their decoded counts can go to
/// the hint unchanged; an individually stored zero must survive to agree with the billing
/// feed's row.
fn host_counts(
    harness: &str,
    row: &Value,
    usage: cortexkit_role_llm_runner::run::StepUsage,
) -> cortexkit_role_llm_runner::run::StepUsage {
    // The caller already obtained timing from `host_step`, so the harness is one it
    // recognizes.
    if harness != crate::runner::host::OPENCODE2 {
        return usage;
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
    // Claude Code's synthetic error row has a stop_reason of its own, not one the
    // provider reported. A failed or stopped request has no known finish reason.
    if harness == crate::runner::host::CLAUDE_CODE && facts.errored {
        return None;
    }
    let source = super::store::entry_codec::for_harness(harness)
        .ok()?
        .finish_source()?;
    cortexkit_role_llm_runner::finish::normalize(source, facts.finish.as_deref(), false)
        .ok()
        .flatten()
        .map(|finish| finish.as_str().to_owned())
}
