//! A tool provider's background-command pushes, as the notices the session's runner sends
//! the model. AFT pushes a `bash_completed`, `bash_long_running` or `bash_pattern_match`
//! frame on a session's tool route when a background command finishes, keeps running, or
//! prints a line a watch asked for (AFT `crates/aft/src/protocol.rs`).
//!
//! Each kind's text is exactly what AFT's own OpenCode plugin showed the model for it
//! (`packages/opencode-plugin/src/bg-notifications.ts`: `formatSystemReminder`,
//! `formatLongRunningReminder`, `formatPatternMatchReminder`, and `formatWatchLineBatch`
//! from `@cortexkit/aft-bridge`), so a model reads the same words whichever host runs it.
//! To produce the same text as that code, the port follows its JavaScript rules exactly:
//! lengths count UTF-16 units, `trim` strips JavaScript's whitespace, numbers print as
//! JavaScript prints them, a missing member reads `undefined`, and quoting is
//! `JSON.stringify`'s.
use serde_json::Value;

/// One notice the session's runner is asked to send, made from the pushes of one batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderNotice {
    /// The send's key: the push kind and what it reports, sorted.
    pub send_id: String,
    pub text: String,
    /// Whether the notice may start a run on an idle session. Only a finished command
    /// does: AFT's `session-notices/v1` promises that only completions start a run. A
    /// command still running and a watched line are information, which rides the next
    /// tool result or steers into a running turn, and otherwise waits for the session's
    /// next run.
    pub wakes: bool,
    /// What the notice reports, one key per push, durably taken with the send.
    pub keys: Vec<String>,
    /// Original validated pushes, so durable filtering can rebuild the same template
    /// with only the pushes not yet reported. Empty for notices not made from pushes.
    pub(crate) pushes: Vec<Value>,
}

impl ProviderNotice {
    pub(crate) fn unsent(&self, sent: impl Fn(&str) -> bool) -> Option<Self> {
        if self.pushes.is_empty() {
            return Some(self.clone());
        }
        let session = self.pushes[0]["session_id"].as_str()?;
        notices(session, &self.pushes, sent).into_iter().next()
    }

    pub(crate) fn completion_ids(&self) -> Vec<&str> {
        self.keys
            .iter()
            .filter_map(|key| key.strip_prefix("bash_completed:"))
            .collect()
    }
}

/// The push kinds that become notices, in the order AFT's plugin listed them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Completed,
    LongRunning,
    PatternMatch,
}

impl Kind {
    const ALL: [Kind; 3] = [Kind::Completed, Kind::LongRunning, Kind::PatternMatch];

    fn of(push: &Value) -> Option<Self> {
        match push["type"].as_str()? {
            "bash_completed" => Some(Self::Completed),
            "bash_long_running" => Some(Self::LongRunning),
            "bash_pattern_match" => Some(Self::PatternMatch),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Completed => "bash_completed",
            Self::LongRunning => "bash_long_running",
            Self::PatternMatch => "bash_pattern_match",
        }
    }

    /// What one push of this kind reports, or `None` for a push missing a member AFT's
    /// plugin required of it (`isBgCompletion`, `isPatternMatchEntry`), which it dropped.
    fn key(self, push: &Value) -> Option<String> {
        let text = |name: &str| push[name].as_str();
        match self {
            Self::Completed => {
                text("status")?;
                text("command")?;
                if !(push["exit_code"].is_number() || push.get("exit_code") == Some(&Value::Null)) {
                    return None;
                }
                Some(text("task_id")?.to_owned())
            }
            Self::LongRunning => {
                text("command")?;
                let elapsed = push["elapsed_ms"].as_f64()?;
                Some(format!("{}@{}", text("task_id")?, js_number(elapsed)))
            }
            Self::PatternMatch => {
                text("match_text")?;
                text("context")?;
                push["once"].as_bool()?;
                let offset = push["match_offset"].as_f64()?;
                Some(format!(
                    "{}/{}@{}",
                    text("task_id")?,
                    text("watch_id")?,
                    js_number(offset)
                ))
            }
        }
    }

    fn render(self, pushes: &[&Value]) -> String {
        match self {
            Self::Completed => completed(pushes),
            Self::LongRunning => long_running(pushes),
            Self::PatternMatch => pattern_matches(pushes),
        }
    }
}

/// The notices one batch of pushes makes for the session the route was bound for: one
/// per kind present, in AFT's order, each listing that kind's pushes in the order they
/// came. A push for another session, a push of another kind, a malformed push and a push
/// `sent` already reported are left out; a push repeated within the batch counts once.
pub(crate) fn notices(
    session: &str,
    pushes: &[Value],
    sent: impl Fn(&str) -> bool,
) -> Vec<ProviderNotice> {
    let mut notices = Vec::new();
    for kind in Kind::ALL {
        let mut keys: Vec<String> = Vec::new();
        let mut reported: Vec<&Value> = Vec::new();
        for push in pushes {
            if Kind::of(push) != Some(kind) || push["session_id"].as_str() != Some(session) {
                continue;
            }
            let Some(key) = kind.key(push).map(|key| format!("{}:{key}", kind.name())) else {
                continue;
            };
            if sent(&key) || keys.contains(&key) {
                continue;
            }
            keys.push(key);
            reported.push(push);
        }
        if reported.is_empty() {
            continue;
        }
        let mut sorted: Vec<&str> = keys
            .iter()
            .map(|key| &key[kind.name().len() + 1..])
            .collect();
        sorted.sort_unstable();
        notices.push(ProviderNotice {
            send_id: format!("{}:{}", kind.name(), sorted.join(",")),
            text: kind.render(&reported),
            wakes: kind == Kind::Completed,
            keys,
            pushes: reported.into_iter().cloned().collect(),
        });
    }
    notices
}

/// `formatSystemReminder`.
fn completed(completions: &[&Value]) -> String {
    let bullets = completions
        .iter()
        .map(|completion| completion_bullet(completion))
        .collect::<Vec<_>>()
        .join("\n");
    // Only point at bash_status when at least one completion is truncated.
    let tail = if completions
        .iter()
        .any(|completion| completion["output_truncated"] == Value::Bool(true))
    {
        "\n\nFor truncated tasks, use bash_status({ taskId: \"...\" }) to retrieve full output."
    } else {
        ""
    };
    format!("<system-reminder>\n[BACKGROUND BASH COMPLETED]\n{bullets}{tail}\n</system-reminder>")
}

/// `formatCompletion`.
fn completion_bullet(completion: &Value) -> String {
    let duration = completion_duration(completion)
        .map(|duration| format!(", {duration}"))
        .unwrap_or_default();
    let header = format!(
        "- task {} ({}{duration})",
        js_str(completion.get("task_id")),
        completion_status(completion)
    );
    let descendants = if truthy(completion.get("live_descendants_summary")) {
        format!("    {}", js_str(completion.get("live_descendants_summary")))
    } else {
        String::new()
    };
    let reason = completion.get("status_reason");
    let capture = if truthy(completion.get("output_incomplete"))
        || (completion["status"] == "failed" && truthy(reason))
    {
        let reason = if truthy(reason) {
            js_str(reason)
        } else {
            "PTY output may be incomplete".to_owned()
        };
        format!("    [{reason}]")
    } else {
        String::new()
    };
    let changed = match completion.get("_bash_changed_files") {
        None | Some(Value::Null) => None,
        Some(files) => files.get("text").filter(|text| truthy(Some(text))),
    }
    .map(|text| js_str(Some(text)))
    .unwrap_or_default();
    [
        header,
        capture,
        output_preview(completion),
        descendants,
        changed,
    ]
    .into_iter()
    .filter(|part| !part.is_empty())
    .collect::<Vec<_>>()
    .join("\n")
}

/// `formatStatus`.
fn completion_status(completion: &Value) -> String {
    match completion["status"].as_str() {
        Some("timed_out" | "timeout") => "timed out".to_owned(),
        Some("killed") => "killed".to_owned(),
        _ if completion.get("exit_code") != Some(&Value::Null) => {
            format!("exit {}", js_str(completion.get("exit_code")))
        }
        _ => js_str(completion.get("status")),
    }
}

/// `formatDuration`: the first of `duration_ms`, `runtime_ms` and `runtime` present,
/// when it is a finite number of at least zero.
fn completion_duration(completion: &Value) -> Option<String> {
    let raw = ["duration_ms", "runtime_ms", "runtime"]
        .iter()
        .find_map(|name| completion.get(*name).filter(|value| !value.is_null()))?
        .as_f64()?;
    if !raw.is_finite() || raw < 0.0 {
        return None;
    }
    Some(duration(raw))
}

/// The duration text both `formatDuration` and `formatDurationMs` print for `ms` once it
/// is known to be finite and at least 1000 or a whole count of milliseconds below that.
fn duration(ms: f64) -> String {
    if ms < 1000.0 {
        return format!("{}ms", js_number(js_round(ms)));
    }
    let total = js_round(ms / 1000.0);
    let minutes = (total / 60.0).floor();
    let seconds = total % 60.0;
    if minutes > 0.0 {
        format!("{}m {}s", js_number(minutes), js_number(seconds))
    } else {
        format!("{}s", js_number(seconds))
    }
}

/// `formatOutputPreview`: the preview with its colour codes and trailing newlines
/// removed, each line indented four spaces, under a `…` line when the output was longer.
fn output_preview(completion: &Value) -> String {
    let raw = strip_ansi(completion["output_preview"].as_str().unwrap_or_default());
    if raw.chars().all(js_whitespace) {
        return String::new();
    }
    let trimmed = raw.trim_end_matches('\n');
    let indented = trimmed
        .split('\n')
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    if truthy(completion.get("output_truncated")) {
        format!("    …\n{indented}")
    } else {
        indented
    }
}

/// `formatLongRunningReminder`.
fn long_running(reminders: &[&Value]) -> String {
    let bullets = reminders
        .iter()
        .map(|reminder| {
            format!(
                "- {} still running after {}: {}",
                js_str(reminder.get("task_id")),
                duration_ms(reminder["elapsed_ms"].as_f64().unwrap_or(f64::NAN)),
                shorten(reminder["command"].as_str().unwrap_or_default(), 120)
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("<system-reminder>\n[BACKGROUND BASH STILL RUNNING]\n{bullets}\nUse bash_status({{ taskId: \"...\" }}) to inspect output or bash_kill({{ taskId: \"...\" }}) to terminate.\n</system-reminder>")
}

/// `formatDurationMs`.
fn duration_ms(ms: f64) -> String {
    if !ms.is_finite() || ms < 1000.0 {
        // `Math.max(0, NaN)` is NaN, where Rust's `max` would answer 0.
        let rounded = js_round(ms);
        let shown = if rounded.is_nan() {
            rounded
        } else {
            rounded.max(0.0)
        };
        return format!("{}ms", js_number(shown));
    }
    duration(ms)
}

/// `shorten`: `value` cut to `limit - 1` UTF-16 units and an ellipsis, when it is
/// longer than `limit` units. A cut through a surrogate pair leaves the replacement
/// character where JavaScript would leave half the pair.
fn shorten(value: &str, limit: usize) -> String {
    let units: Vec<u16> = value.encode_utf16().collect();
    if units.len() <= limit {
        return value.to_owned();
    }
    format!("{}…", String::from_utf16_lossy(&units[..limit - 1]))
}

/// `formatPatternMatchReminder`.
fn pattern_matches(matches: &[&Value]) -> String {
    let bullets = matches
        .iter()
        .map(|found| {
            let task = js_str(found.get("task_id"));
            let batch = found.get("batch").filter(|batch| truthy(Some(batch)));
            let context = match batch {
                Some(batch) => watch_lines(&task, batch),
                None if truthy(found.get("context")) => js_str(found.get("context")),
                None => js_str(found.get("match_text")),
            }
            .replace('\n', "\n      > ");
            if batch.is_some() {
                format!("- task {task} matching lines:\n      > {context}")
            } else if found["reason"] == "task_exit" {
                format!("- task {task} exited:\n      > {context}")
            } else {
                format!(
                    "- task {task} matched {} (offset {}):\n      > {context}",
                    json_stringify(&found["match_text"]),
                    js_str(found.get("match_offset"))
                )
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("<system-reminder>\n[BG BASH NOTIFY]\n{bullets}\n</system-reminder>")
}

/// How many bytes of a line AFT checks for secrets when the batch doesn't say.
const DEFAULT_MASKING_LINE_CAP_BYTES: f64 = 8.0 * 1024.0;

/// `formatWatchLineBatch(task, batch, true)`: the watched lines a batch carries, then
/// how to read the lines it dropped and what a stalled connection lost, in the
/// `bash_status` argument names the model's catalog uses.
fn watch_lines(task: &str, batch: &Value) -> String {
    let limit = match batch.get("masking_limit_bytes") {
        None | Some(Value::Null) => DEFAULT_MASKING_LINE_CAP_BYTES,
        Some(limit) => limit.as_f64().unwrap_or(f64::NAN),
    };
    let mut lines: Vec<String> = batch["lines"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|line| {
            let count = line.get("count");
            let repeated = if greater_than(count, 1.0) {
                format!(" ×{}", js_str(count))
            } else {
                String::new()
            };
            let text = if truthy(line.get("unavailable")) {
                unavailable_lines(count, limit)
            } else {
                js_str(line.get("text"))
            };
            format!(
                "{} byte {}{repeated}: {text}",
                js_str(line.get("stream")),
                js_str(line.get("offset"))
            )
        })
        .collect();
    let dropped = batch.get("dropped_lines");
    let skipped = batch.get("skipped_long_lines");
    let quoted_task = json_stringify(&Value::String(task.to_owned()));
    if greater_than(dropped, 0.0) || greater_than(skipped, 0.0) {
        let cursor = cursor(batch.get("first_dropped_stream"));
        let incomplete = if greater_than(skipped, 0.0) {
            format!(
                " {} lines longer than 64 KiB were skipped, so the scan is incomplete.",
                js_str(skipped)
            )
        } else {
            String::new()
        };
        lines.push(format!(
            "{} matching lines dropped.{incomplete} Read them with bash_status({{ taskId: {quoted_task}, {cursor}Offset: {} }}).",
            js_str(dropped),
            nullish_or_zero(batch.get("first_dropped_offset"))
        ));
    }
    if let Some(gap) = batch.get("retry_gap").filter(|gap| truthy(Some(gap))) {
        if greater_than(gap.get("dropped_notifications"), 0.0) {
            let known = gap.get("known_missing_occurrences");
            let missing = match known.and_then(Value::as_f64) {
                Some(0.0) => "Some matches may be missing.".to_owned(),
                Some(1.0) => "At least 1 match is missing.".to_owned(),
                _ => format!("At least {} matches are missing.", js_str(known)),
            };
            lines.push(format!(
                "Some watch notices were lost: a stalled connection dropped {} of them, and they cannot be recovered. {missing} Read the task output with bash_status({{ taskId: {quoted_task}, {}Offset: {} }}).",
                js_str(gap.get("dropped_notifications")),
                cursor(gap.get("stream")),
                nullish_or_zero(gap.get("first_offset"))
            ));
        }
    }
    lines.join("\n")
}

/// The `bash_status` offset a stream's lines are read back with.
fn cursor(stream: Option<&Value>) -> &'static str {
    if stream.and_then(Value::as_str) == Some("stderr") {
        "stderr"
    } else {
        "output"
    }
}

/// `unavailableMatchText`: the line AFT shows for `count` matching lines too long to be
/// checked for secrets, with `limit` given in whole KiB.
fn unavailable_lines(count: Option<&Value>, limit: f64) -> String {
    let kib = js_number((limit / 1024.0).ceil());
    if count.and_then(Value::as_f64) == Some(1.0) {
        format!("1 matching line over {kib} KiB was not shown; AFT can check lines only up to {kib} KiB for secrets.")
    } else {
        format!(
            "{} matching lines over {kib} KiB were not shown; AFT can check lines only up to {kib} KiB for secrets.",
            js_str(count)
        )
    }
}

/// `value > bound` for a member JavaScript compares as a number: a missing or
/// non-numeric member is never greater.
fn greater_than(value: Option<&Value>, bound: f64) -> bool {
    value.and_then(Value::as_f64).is_some_and(|n| n > bound)
}

/// `value ?? 0` printed.
fn nullish_or_zero(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "0".to_owned(),
        Some(value) => js_str(Some(value)),
    }
}

/// Whether JavaScript counts the member as true: a missing member, `null`, `false`, zero
/// and the empty string don't.
fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(value)) => *value,
        Some(Value::Number(number)) => number.as_f64().is_some_and(|n| n != 0.0 && !n.is_nan()),
        Some(Value::String(text)) => !text.is_empty(),
        Some(Value::Array(_) | Value::Object(_)) => true,
    }
}

/// The member as a JavaScript template string prints it.
fn js_str(value: Option<&Value>) -> String {
    match value {
        None => "undefined".to_owned(),
        Some(Value::Null) => "null".to_owned(),
        Some(Value::Bool(value)) => value.to_string(),
        Some(Value::Number(number)) => match (number.as_i64(), number.as_u64()) {
            (Some(n), _) => n.to_string(),
            (None, Some(n)) => n.to_string(),
            _ => js_number(number.as_f64().unwrap_or(f64::NAN)),
        },
        Some(Value::String(text)) => text.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                item => js_str(Some(item)),
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Value::Object(_)) => "[object Object]".to_owned(),
    }
}

/// `JSON.stringify` of a JSON value read from a push: serde_json escapes a string's
/// quotes, backslashes and control characters as JavaScript does.
fn json_stringify(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_default()
}

/// `Math.round`: halves round up, towards positive infinity.
fn js_round(value: f64) -> f64 {
    (value + 0.5).floor()
}

/// A number as JavaScript prints it (`Number.prototype.toString`): whole numbers below
/// 10^21 without a fraction, others in their shortest form, with an exponent outside
/// 10^-6 to 10^21.
fn js_number(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    if value == 0.0 {
        return "0".to_owned();
    }
    let sign = if value < 0.0 { "-" } else { "" };
    // The shortest digits that read back as the number, and where its point sits.
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits: String = mantissa.chars().filter(char::is_ascii_digit).collect();
    let point = exponent.parse::<i32>().unwrap_or(0) + 1;
    let count = digits.len() as i32;
    let body = if count <= point && point <= 21 {
        format!("{digits}{}", "0".repeat((point - count) as usize))
    } else if 0 < point && point <= 21 {
        format!(
            "{}.{}",
            &digits[..point as usize],
            &digits[point as usize..]
        )
    } else if -6 < point && point <= 0 {
        format!("0.{}{digits}", "0".repeat((-point) as usize))
    } else {
        let exponent = point - 1;
        let sign = if exponent < 0 { "-" } else { "+" };
        let fraction = if count > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        format!("{}{fraction}e{sign}{}", &digits[..1], exponent.abs())
    };
    format!("{sign}{body}")
}

/// Whether JavaScript's `trim` removes `c`: its white space and line terminators.
fn js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\u{9}'..='\u{d}'
            | ' '
            | '\u{a0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200a}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202f}'
            | '\u{205f}'
            | '\u{3000}'
            | '\u{feff}'
    )
}

/// `text` without the colour and cursor codes AFT's plugin removed: an escape, `[`, any
/// digits and semicolons, then one ASCII letter (`/\x1b\[[0-9;]*[a-zA-Z]/g`). An escape
/// that starts no such code stays.
fn strip_ansi(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut kept = String::with_capacity(text.len());
    let mut start = 0;
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == 0x1b && bytes.get(at + 1) == Some(&b'[') {
            let mut end = at + 2;
            while end < bytes.len() && (bytes[end].is_ascii_digit() || bytes[end] == b';') {
                end += 1;
            }
            if end < bytes.len() && bytes[end].is_ascii_alphabetic() {
                kept.push_str(&text[start..at]);
                at = end + 1;
                start = at;
                continue;
            }
        }
        at += 1;
    }
    kept.push_str(&text[start..]);
    kept
}

#[cfg(test)]
#[path = "bash_notices_tests.rs"]
mod tests;
