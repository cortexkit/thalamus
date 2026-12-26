//! Per-entry facts for run summaries, and token decoding for OpenCode 2 assistant rows
//! (`run_usage`, llm-runner contract §6.4).
//!
//! OpenCode 2 supplies `tokens: {input, output, reasoning, cache: {read, write}}`
//! at the top level. The runner interprets these counters as follows:
//!
//! - `tokens.input` is treated as uncached input;
//! - `tokens.output` is treated as output excluding `tokens.reasoning`.
//!
//! The contract's fields map as follows. §6.4 names input, cache-read and cache-write
//! as three separate totals, and §9.3 sums "input tokens + cache-read tokens +
//! cache-write tokens" as distinct counters (the `run_status.usage_*` vectors carry
//! `input_tokens` far below `cached_input_tokens`), so:
//!
//! - `input_tokens` is `tokens.input` (uncached input);
//! - `cached_input_tokens` is `tokens.cache.read`;
//! - `cache_write_tokens` is `tokens.cache.write`;
//! - `output_tokens` is `tokens.output + tokens.reasoning`, so output includes reasoning;
//! - `reasoning_tokens` is `tokens.reasoning`.
//!
//! Because a stored `0` may mean "not reported", only finite counts of at least one
//! contribute to usage. A step with no usable counts is
//! counted in `unreported_steps`. §6.4 forbids writing a total no step reported as `0`;
//! the cost is that a provider's genuine `0` reads as "not known", which §6.4 allows
//! (an absent total is "not known", a present one a lower bound).
use cortexkit_role_llm_runner::run::StepUsage;
use serde_json::Value;

pub(crate) mod stopped;

/// One stored count, if it is a reading (above zero).
fn reading(value: &Value) -> Option<u64> {
    value
        .as_f64()
        .filter(|v| v.is_finite() && *v >= 1.0)
        .map(|v| v as u64)
}

/// Decode the top-level counters of an OpenCode 2 assistant row into contract fields.
pub fn step(info: &Value) -> StepUsage {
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
pub struct EntryFacts {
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
    /// The host codec classified this entry as a finished model step.
    pub step: bool,
    /// A finished, error-free answer, as the step limit counts it.
    pub completed_step: bool,
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
    pub usage: StepUsage,
    /// Host-reported timing beside a bare message, never stored in its body.
    pub step_timing: Option<crate::bridge::shim_v4::StepTiming>,
    /// When the step ended, as the message's body says ([`Self::finished_at`]).
    pub(crate) body_finished_at: Option<u64>,
    /// The host kept a first-token marker or provider response id.
    pub(crate) reply_marker: bool,
    /// Cache-write lifetime readings not representable in `StepUsage`.
    pub(crate) cache_write_split: (Option<u64>, Option<u64>),
    /// Counts read directly from the provider stream, not the host's native usage.
    pub(crate) gateway_usage: Option<crate::payer::report::Usage>,
    /// The finalized stopped record, loaded again when a run is reprojected.
    pub(crate) stopped: Option<stopped::Usage>,
}

impl EntryFacts {
    /// When the step this entry records ended, by its host's clock: as the host reported it
    /// beside the message, or as the message says itself.
    pub(super) fn finished_at(&self) -> Option<u64> {
        let reported = self.step_timing.as_ref();
        reported
            .map(|timing| timing.finished_at_ms)
            .or(self.body_finished_at)
    }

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
            body_finished_at: None,
            reply_marker: false,
            cache_write_split: (None, None),
            gateway_usage: None,
            stopped: None,
        }
    }
}
