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
#[cfg(test)]
use super::read::Row;
#[cfg(test)]
use cortexkit_role_llm_runner::run::RunUsage;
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
}

/// The run-summary facts of one message, by the same rules the full-history readers
/// apply to a parsed row (`is_step`, and the step limit's count of completed steps).
pub(super) fn facts(value: &Value) -> EntryFacts {
    let info = &value["info"];
    let assistant = info["role"] == "assistant";
    let completed = info["time"]["completed"].is_number();
    let summary = info["summary"] == true;
    let marker = crate::compaction::opencode::marker(value);
    EntryFacts {
        assistant,
        errored: info.get("error").is_some(),
        finish: info["finish"].as_str().map(str::to_owned),
        step: assistant && completed && !summary && !marker,
        completed_step: assistant && !summary && completed && info.get("error").is_none(),
        provider: info["providerID"].as_str().unwrap_or_default().to_owned(),
        model: info["modelID"].as_str().unwrap_or_default().to_owned(),
        variant: info["variant"].as_str().map(str::to_owned),
        usage: step(info),
    }
}

/// The usage of run `run_id` computed from every row of the history at once. The runner
/// itself keeps this as a stored per-run summary; tests compare the two.
#[cfg(test)]
pub(super) fn run_usage(rows: &[Row], attribution: &[Option<String>], run_id: &str) -> RunUsage {
    let mut usage = RunUsage::new();
    for (row, _) in rows
        .iter()
        .zip(attribution)
        .filter(|(row, run)| run.as_deref() == Some(run_id) && is_step(row))
    {
        let value: Value = serde_json::from_str(row.raw.get()).unwrap_or(Value::Null);
        let info = &value["info"];
        usage.record_step(
            info["providerID"].as_str().unwrap_or_default(),
            info["modelID"].as_str().unwrap_or_default(),
            info["variant"].as_str(),
            step(info),
        );
    }
    usage
}

/// A finished model step: a completed assistant row that is not OpenCode's compaction
/// summary or marker.
#[cfg(test)]
fn is_step(row: &Row) -> bool {
    row.role == "assistant" && row.completed && !row.summary && !row.marker
}
