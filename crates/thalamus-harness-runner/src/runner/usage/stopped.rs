//! Counts for a stopped step, finalized from the stored reply and matched reports.
use super::EntryFacts;
use crate::payer::report::Usage as Reported;
use cortexkit_role_llm_runner::run::{RunUsage, StepUsage};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[cfg(test)]
mod tests;

/// Older step-event decoders reject `estimated`, and older payer readers don't
/// use the stopped-step override. Enable both only after Astrocyte and Striatum
/// pass the `thalamus-stopped-steps-v1` samples. The switch also keeps the spend hold
/// of a run whose last step stopped mid-reply, which only pays off once that step's
/// counters reach the billing row.
const READERS_READY: bool = false;
pub(crate) const EMIT_ESTIMATES: bool =
    READERS_READY || cfg!(any(test, feature = "test-seams", feature = "test-support"));

macro_rules! counters {
    ($apply:ident) => {
        $apply! {
            input => input_tokens,
            cache_read => cached_input_tokens,
            cache_write => cache_write_tokens,
            cache_write_5m => cache_write_5m_tokens,
            cache_write_1h => cache_write_1h_tokens,
            output => output_tokens,
            reasoning => reasoning_tokens,
        }
    };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Source {
    Attempt,
    Gateway,
    Host,
    Estimate,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Usage {
    pub(crate) reply_began: bool,
    counts: Reported,
    sources: Vec<(String, Source)>,
    estimated: Vec<String>,
}

impl Usage {
    fn fill_reported(&mut self, report: &Reported, source: Source) {
        let had_output = self.counts.output.is_some();
        macro_rules! fill {
            ($($field:ident => $name:ident,)*) => { $(
                if self.counts.$field.is_none() && report.$field.is_some() {
                    self.counts.$field = report.$field;
                    self.sources.push((stringify!($name).into(), source));
                }
            )* };
        }
        counters!(fill);
        if !had_output && report.output.is_some() {
            self.counts.reasoning_included_in_output = report.reasoning_included_in_output;
        }
    }

    fn estimate(&mut self, estimates: &Reported) {
        let start = self.sources.len();
        self.fill_reported(estimates, Source::Estimate);
        self.estimated
            .extend(self.sources[start..].iter().map(|(name, _)| name.clone()));
    }

    pub(crate) fn estimated(&self) -> Option<Vec<String>> {
        (EMIT_ESTIMATES && !self.estimated.is_empty()).then(|| self.estimated.clone())
    }

    /// Do not present an estimate as a reported count to an old reader.
    pub(crate) fn visible(&self) -> Reported {
        let mut counts = self.counts.clone();
        if !EMIT_ESTIMATES {
            macro_rules! omit {
                ($($field:ident => $name:ident,)*) => { $(
                    if self.estimated.iter().any(|name| name == stringify!($name)) {
                        counts.$field = None;
                    }
                )* };
            }
            counters!(omit);
            if counts.output.is_none() {
                counts.reasoning_included_in_output = None;
            }
        }
        counts
    }

    pub(crate) fn payer_json(&self) -> String {
        let counts = self.visible();
        let mut usage = serde_json::Map::new();
        let mut object = serde_json::Map::new();
        for (name, value) in [
            ("input_tokens", counts.input),
            ("cached_input_tokens", counts.cache_read),
            ("cache_write_tokens", counts.cache_write),
            ("output_tokens", counts.output),
            ("reasoning_tokens", counts.reasoning),
        ] {
            if let Some(value) = value {
                usage.insert(name.into(), json!(value));
            }
        }
        object.insert("usage".into(), Value::Object(usage));
        for (name, value) in [
            ("cache_write_5m_tokens", counts.cache_write_5m),
            ("cache_write_1h_tokens", counts.cache_write_1h),
        ] {
            if let Some(value) = value {
                object.insert(name.into(), json!(value));
            }
        }
        if let Some(included) = counts.reasoning_included_in_output {
            object.insert("reasoning_included_in_output".into(), json!(included));
        }
        if let Some(estimated) = self.estimated() {
            object.insert("estimated".into(), json!(estimated));
        }
        Value::Object(object).to_string()
    }
}

pub(crate) fn step_counts(counts: &Reported) -> StepUsage {
    let mut usage = StepUsage::unreported();
    usage.input_tokens = counts.input;
    usage.cached_input_tokens = counts.cache_read;
    usage.cache_write_tokens = counts.cache_write;
    usage.output_tokens = counts.output;
    usage.reasoning_tokens = counts.reasoning;
    usage
}

#[derive(Default)]
pub(crate) struct Request {
    /// Input in the previous completed request, including all cache input.
    pub(crate) previous: u64,
    pub(crate) cache_read: bool,
    pub(crate) appended: u64,
}

pub(crate) fn finalize(
    harness: &str,
    row: &Value,
    facts: &EntryFacts,
    attempt: Option<&Reported>,
    request: impl FnOnce() -> rusqlite::Result<Option<Request>>,
) -> rusqlite::Result<Usage> {
    use crate::runner::host::{CLAUDE_CODE, PI};
    // Pi stores Anthropic's provisional message_start output in the same slot as
    // message_delta output. For a stopped reply the journal cannot distinguish them.
    let provisional_pi = harness == PI && row["message"]["api"] == "anthropic-messages";
    // An observed Claude cut without a delta reading can still have the provisional
    // value in its transcript. It isn't a second source for the missing output.
    let provisional_claude = harness == CLAUDE_CODE
        && facts
            .gateway_usage
            .as_ref()
            .is_some_and(|report| report.output.is_none());
    let native = Reported {
        input: facts.usage.input_tokens.filter(|n| *n != 0),
        cache_read: facts.usage.cached_input_tokens.filter(|n| *n != 0),
        cache_write: facts.usage.cache_write_tokens.filter(|n| *n != 0),
        cache_write_5m: facts.cache_write_split.0.filter(|n| *n != 0),
        cache_write_1h: facts.cache_write_split.1.filter(|n| *n != 0),
        output: facts
            .usage
            .output_tokens
            .filter(|n| *n != 0 && !provisional_pi && !provisional_claude),
        reasoning: facts.usage.reasoning_tokens.filter(|n| *n != 0),
        reasoning_included_in_output: Some(true),
    };
    let mut stopped = Usage {
        reply_began: false,
        counts: Reported::default(),
        sources: Vec::new(),
        estimated: Vec::new(),
    };
    if let Some(report) = attempt {
        stopped.fill_reported(report, Source::Attempt);
    }
    if let Some(report) = &facts.gateway_usage {
        stopped.fill_reported(report, Source::Gateway);
    }
    stopped.fill_reported(&native, Source::Host);
    let content = if facts.assistant {
        Content::new(harness, row, true)
    } else {
        Content::default()
    };
    let reported = &stopped.counts;
    stopped.reply_began = facts.reply_marker
        || content.any()
        || [
            reported.input,
            reported.cache_read,
            reported.cache_write,
            reported.cache_write_5m,
            reported.cache_write_1h,
            reported.output,
            reported.reasoning,
        ]
        .into_iter()
        .flatten()
        .any(|count| count != 0);
    if !stopped.reply_began {
        return Ok(stopped);
    }

    let tokenizer = Tokenizer::new(&facts.model);
    let reasoning = content.count(&tokenizer, true).and_then(|count| {
        // The estimated breakdown cannot exceed the provider's inclusive total.
        let output = reported
            .output
            .filter(|_| reported.reasoning_included_in_output != Some(false));
        nonzero(output.map_or(count, |total| count.min(total)))
    });
    let mut estimates = Reported {
        output: content.count(&tokenizer, false),
        reasoning,
        reasoning_included_in_output: Some(true),
        ..Reported::default()
    };
    let request = if reported.input.is_none() || reported.cache_read.is_none() {
        request()?
    } else {
        None
    };
    if let Some(request) = request {
        // A provider's current read/write readings take precedence over the estimated
        // partition of the request. Don't count those tokens again as uncached input.
        let remaining = request
            .previous
            .saturating_add(request.appended)
            .saturating_sub(reported.input.unwrap_or(0))
            .saturating_sub(reported.cache_read.unwrap_or(0))
            .saturating_sub(reported.cache_write_total().unwrap_or(0));
        let input = match (reported.input, request.cache_read) {
            (Some(_), _) => 0,
            (None, true) => remaining.min(request.appended),
            (None, false) => remaining,
        };
        estimates.input = nonzero(input);
        if request.cache_read && reported.cache_read.is_none() {
            estimates.cache_read = nonzero(remaining.saturating_sub(input).min(request.previous));
        }
    }
    stopped.estimate(&estimates);
    if harness == CLAUDE_CODE
        && stopped.counts.output.is_some()
        && stopped.counts.reasoning.is_some()
    {
        stopped
            .counts
            .reasoning_included_in_output
            .get_or_insert(true);
    }
    Ok(stopped)
}

fn nonzero(n: u64) -> Option<u64> {
    (n != 0).then_some(n)
}

pub(crate) struct Tokenizer(Option<cortexkit_tokens::Family>);

impl Tokenizer {
    pub(crate) fn new(model: &str) -> Self {
        let choice = cortexkit_tokens::family_for_model(model);
        Self(choice.exact.then_some(choice.family))
    }

    fn count<'a>(&self, parts: impl Iterator<Item = &'a str> + Clone) -> Option<u64> {
        if let Some(exact) = self.0.and_then(|family| {
            parts.clone().try_fold(0u64, |sum, text| {
                cortexkit_tokens::count(family, text).map(|count| sum.saturating_add(count))
            })
        }) {
            return nonzero(exact);
        }
        nonzero(
            parts
                .map(|text| text.chars().count() as u64)
                .sum::<u64>()
                .div_ceil(4),
        )
    }
}

#[derive(Default)]
pub(crate) struct Content<'a> {
    parts: Vec<(bool, std::borrow::Cow<'a, str>)>,
    tool: bool,
}

impl<'a> Content<'a> {
    pub(crate) fn new(harness: &str, row: &'a Value, reply: bool) -> Self {
        use crate::runner::host::{CLAUDE_CODE, OPENCODE2, PI};
        let mut content = Self::default();
        let parts = match harness {
            OPENCODE2 => &row["content"],
            PI => &row["message"]["content"],
            CLAUDE_CODE => &row["content"],
            _ => return content,
        };
        content.text(parts, false);
        if !reply && harness == OPENCODE2 {
            content.text(&row["text"], false);
        }
        for part in parts.as_array().into_iter().flatten() {
            match (harness, part["type"].as_str()) {
                (_, Some("text")) => content.text(&part["text"], false),
                (OPENCODE2, Some("reasoning")) if part["native"]["redactedData"].is_null() => {
                    content.text(&part["text"], true);
                }
                (PI | CLAUDE_CODE, Some("thinking")) if part["redacted"] != true => {
                    content.text(&part["thinking"], true);
                }
                (OPENCODE2, Some("tool")) => {
                    let state = &part["state"];
                    content.arguments(&state["input"]);
                    if !reply {
                        content.result(&state["content"]);
                        content.text(&state["error"], false);
                        content.text(&state["error"]["message"], false);
                    }
                }
                (PI, Some("toolCall")) => content.arguments(&part["arguments"]),
                (CLAUDE_CODE, Some("tool_use" | "server_tool_use")) => {
                    content.arguments(&part["input"]);
                }
                (CLAUDE_CODE, Some("tool_result")) if !reply => content.result(&part["content"]),
                _ => {}
            }
        }
        content
    }

    fn text(&mut self, value: &'a Value, reasoning: bool) {
        if let Some(text) = value.as_str().filter(|text| !text.is_empty()) {
            self.parts.push((reasoning, text.into()));
        }
    }

    fn arguments(&mut self, value: &'a Value) {
        self.tool = true;
        if value.is_string() {
            self.text(value, false);
        } else if !value.is_null() {
            self.parts.push((false, value.to_string().into()));
        }
    }

    fn result(&mut self, value: &'a Value) {
        self.text(value, false);
        for block in value
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "text")
        {
            self.text(&block["text"], false);
        }
    }

    fn any(&self) -> bool {
        self.tool || !self.parts.is_empty()
    }

    pub(crate) fn count(&self, tokenizer: &Tokenizer, reasoning_only: bool) -> Option<u64> {
        tokenizer.count(self.parts.iter().filter_map(|(reasoning, text)| {
            (!reasoning_only || *reasoning).then_some(text.as_ref())
        }))
    }
}

pub(crate) fn record(totals: &mut RunUsage, facts: &EntryFacts) {
    let Some(stopped) = &facts.stopped else {
        // Keep the tally already recorded by earlier builds when a projection is rebuilt.
        if facts.step {
            totals.record_step(
                &facts.provider,
                &facts.model,
                facts.variant.as_deref(),
                facts.usage,
            );
        }
        return;
    };
    if !stopped.reply_began {
        return;
    }
    let counts = stopped.visible();
    let usage = step_counts(&counts);
    let selection = |entry: &cortexkit_role_llm_runner::usage::ModelUsage| {
        entry.provider == facts.provider
            && entry.model == facts.model
            && entry.variant == facts.variant
    };
    let prior = totals.by_model.iter().find(|entry| selection(entry));
    let split = counts
        .cache_write_5m
        .zip(counts.cache_write_1h)
        .filter(|(five, hour)| {
            five.checked_add(*hour)
                .is_some_and(|sum| Some(sum) == counts.cache_write)
        });
    let add_split = |previous: Option<(u64, u64)>, empty: bool| {
        let (five, hour) = split?;
        let (old_five, old_hour) = if empty { (0, 0) } else { previous? };
        old_five.checked_add(five).zip(old_hour.checked_add(hour))
    };
    let by_model_split = add_split(prior.and_then(|m| m.cache_write_split()), prior.is_none());
    let total_split = add_split(totals.cache_write_split(), totals.by_model.is_empty());
    totals.record_step(
        &facts.provider,
        &facts.model,
        facts.variant.as_deref(),
        usage,
    );
    let entry = totals
        .by_model
        .iter_mut()
        .find(|entry| selection(entry))
        .expect("the recorded selection");
    totals.steps -= 1;
    entry.steps -= 1;
    if !usage.is_reported() {
        totals.unreported_steps -= 1;
        entry.unreported_steps -= 1;
    }
    let increment = |stopped: &mut Option<u32>| {
        *stopped = Some(stopped.unwrap_or(0).saturating_add(1));
    };
    increment(&mut totals.stopped_steps);
    increment(&mut entry.stopped_steps);
    if let Some((five, hour)) = total_split {
        totals.cache_write_5m_tokens = Some(five);
        totals.cache_write_1h_tokens = Some(hour);
    }
    if let Some((five, hour)) = by_model_split {
        entry.cache_write_5m_tokens = Some(five);
        entry.cache_write_1h_tokens = Some(hour);
    }
    if let Some(estimated) = stopped.estimated() {
        for marked in [&mut totals.estimated, &mut entry.estimated] {
            let marked = marked.get_or_insert_with(Vec::new);
            for name in &estimated {
                if !marked.contains(name) {
                    marked.push(name.clone());
                }
            }
        }
    }
}
