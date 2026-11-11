//! Per-run token usage (`run_usage`, llm-runner contract §6.4), read from the token
//! counts OpenCode 1.18.35 stores on each assistant row.
//!
//! OpenCode writes one assistant row per model step, with `providerID`, `modelID`,
//! `variant` and `tokens: {input, output, reasoning, cache: {read, write}}`
//! (`packages/schema/src/v1/session.ts:453-485`). `Session.getUsage`
//! (`packages/opencode/src/session/session.ts:338-377`) fills those counts:
//!
//! - every count the provider did not report is stored as `0` (`?? 0`), and a failed or
//!   aborted step stores all zeros, so a stored `0` cannot be told from "not reported";
//! - `tokens.input` is the provider's input count minus cache reads and cache writes,
//!   i.e. the uncached input;
//! - `tokens.output` is the provider's output count minus `tokens.reasoning`.
//!
//! The contract's fields map as follows. §6.4 names input, cache-read and cache-write
//! as three separate totals, and §9.3 sums "input tokens + cache-read tokens +
//! cache-write tokens" as distinct counters (the `run_status.usage_*` vectors carry
//! `input_tokens` far below `cached_input_tokens`), so:
//!
//! - `input_tokens` is `tokens.input` (uncached input);
//! - `cached_input_tokens` is `tokens.cache.read`;
//! - `cache_write_tokens` is `tokens.cache.write`;
//! - `output_tokens` is `tokens.output + tokens.reasoning`, the provider's own output
//!   count at face value (§6.4 reports "what its model providers reported"), undoing
//!   OpenCode's subtraction;
//! - `reasoning_tokens` is `tokens.reasoning`.
//!
//! Because a stored `0` may mean "not reported", a count is a reading only when it is
//! above zero: a zero count adds to no total, and a step whose counts are all zero is
//! counted in `unreported_steps`. §6.4 forbids writing a total no step reported as `0`;
//! the cost is that a provider's genuine `0` reads as "not known", which §6.4 allows
//! (an absent total is "not known", a present one a lower bound).
use cortexkit_role_llm_runner::run::StepUsage;
use serde_json::Value;

/// One stored count, if it is a reading (above zero).
fn reading(value: &Value) -> Option<u64> {
    value
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 1.0)
        .map(|v| v as u64)
}

/// What one assistant row's step reported, in the contract's fields. OpenCode 1 keeps
/// the counts in the row's `info`, OpenCode 2 at the row's top level, in the same shape.
pub(crate) fn step(info: &Value) -> StepUsage {
    let tokens = &info["tokens"];
    let reasoning = reading(&tokens["reasoning"]);
    let output = match (reading(&tokens["output"]), reasoning) {
        (None, None) => None,
        (output, reasoning) => Some(output.unwrap_or(0).saturating_add(reasoning.unwrap_or(0))),
    };
    let mut usage = StepUsage::unreported();
    usage.input_tokens = reading(&tokens["input"]);
    usage.cached_input_tokens = reading(&tokens["cache"]["read"]);
    usage.cache_write_tokens = reading(&tokens["cache"]["write"]);
    usage.output_tokens = output;
    usage.reasoning_tokens = reasoning;
    usage
}

/// What one stored entry adds to its run's summary, read from the entry once when it is
/// stored so later status and result reads never parse the transcript again.
#[derive(Clone)]
pub(super) struct EntryFacts {
    /// The id the host recorded for the model request that produced this reply, and the
    /// provider's own id for the reply, when the host's store names them. Neither is
    /// stored with the entry; a step event's key is derived from them at intake.
    pub host_request_id: Option<String>,
    pub host_message_id: Option<String>,
    pub assistant: bool,
    /// The entry records an error (an aborted or failed step). Such an entry is never a
    /// run's answer.
    pub errored: bool,
    pub finish: Option<String>,
    /// A finished model step: see [`is_step`].
    pub step: bool,
    /// A finished, error-free answer, as the step limit counts it.
    pub completed_step: bool,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    pub usage: StepUsage,
    /// Host-reported timing beside a bare message, never stored in its body.
    pub step_timing: Option<crate::bridge::shim_v4::StepTiming>,
}

impl EntryFacts {
    /// The facts of an entry that adds nothing to its run: no answer, no step.
    pub(super) fn none() -> Self {
        Self {
            host_request_id: None,
            host_message_id: None,
            assistant: false,
            errored: false,
            finish: None,
            step: false,
            completed_step: false,
            provider: String::new(),
            model: String::new(),
            variant: None,
            usage: StepUsage::unreported(),
            step_timing: None,
        }
    }
}
