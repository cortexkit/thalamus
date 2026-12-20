//! Intake of model-facing provider answers. Control replies and already recorded
//! outcomes do not pass through this boundary.

use super::{bounded, Outcome, Route};
use cortexkit_role_llm_runner::tool_result_limit::{self as limit, HostErrorLimit, ResultCut};
use cortexkit_role_tool_provider::result::{self, ResultFormat, ToolResult};
use serde_json::{json, Value};

pub(crate) const CUT_TOOL_RESULTS: bool = false;

/// A host that shortens failed results itself (llm-runner §11.3.1): its own limit, and
/// the text it receives for a provider refusal, which is what that limit measures.
#[derive(Clone, Copy)]
pub struct HostFailedResults {
    pub limit: &'static HostErrorLimit,
    /// The text the host receives for a refused call's outcome.
    pub refusal_text: fn(&Outcome) -> String,
}

/// How the runner's cut applies to one session's calls: whether it is on, and the
/// session host's own limits for text-only results, when declared.
#[derive(Clone, Copy)]
pub struct CutSettings {
    pub(crate) cut: bool,
    pub(crate) failed: Option<HostFailedResults>,
    pub(crate) succeeded: Option<&'static HostErrorLimit>,
}

impl CutSettings {
    /// The shipped switch, with no host limit: for calls whose results reach a model
    /// without passing through a host (forks) and for tests that name no host.
    pub(crate) fn shared() -> Self {
        Self {
            cut: CUT_TOOL_RESULTS,
            failed: None,
            succeeded: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    #[default]
    Legacy,
    V1,
}

impl Format {
    pub(crate) fn at_dispatch(route: &dyn Route, catalog: Option<&ResultFormat>) -> Self {
        Self::negotiated(route.declares_tool_result_v1(), catalog)
    }

    fn negotiated(bind: bool, catalog: Option<&ResultFormat>) -> Self {
        if bind && catalog == Some(&ResultFormat::ToolResultV1) {
            Self::V1
        } else {
            Self::Legacy
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::V1 => "tool-result/v1",
        }
    }

    pub(crate) fn from_stored(value: Option<&str>) -> Self {
        if value == Some("tool-result/v1") {
            Self::V1
        } else {
            Self::Legacy
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Policy {
    pub(crate) cut: bool,
    pub(crate) format: Format,
    pub(crate) failed: Option<HostFailedResults>,
    pub(crate) succeeded: Option<&'static HostErrorLimit>,
}

impl Policy {
    pub(crate) fn current(format: Format) -> Self {
        Self::with(format, CutSettings::shared())
    }

    pub(crate) fn with(format: Format, settings: CutSettings) -> Self {
        Self {
            cut: settings.cut,
            format,
            failed: settings.failed,
            succeeded: settings.succeeded,
        }
    }

    pub(crate) fn validate(self, body: &Value) -> Result<Option<ToolResult>, Outcome> {
        if !self.content_only() {
            return Ok(None);
        }
        let invalid = || {
            Outcome::unknown(
                "invalid_provider_reply",
                json!({"cause":"undecodable_reply"}),
            )
        };
        // Validate the provider's body, not the result after adding the runner's note.
        let decoded = serde_json::from_value(body.clone()).map_err(|_| invalid())?;
        result::validate(&decoded).map_err(|_| invalid())?;
        // The typed validator cannot see unknown members, which still count for transport.
        if serde_json::to_vec(body)
            .expect("a JSON value serializes")
            .len()
            >= result::MAX_RESULT_BYTES
        {
            return Err(invalid());
        }
        Ok(Some(decoded))
    }

    pub(crate) fn content_only(self) -> bool {
        self.cut && self.format == Format::V1
    }

    pub(crate) fn payload(self, body: Value) -> Intake {
        match self.validate(&body) {
            Ok(decoded) => self.validated(body, decoded),
            Err(outcome) => outcome.into(),
        }
    }

    pub(crate) fn validated(self, mut result: Value, decoded: Option<ToolResult>) -> Intake {
        if !self.cut {
            return bounded(Outcome::Completed { result }).into();
        }
        let cut = if let Some(mut typed) = decoded {
            let cut = limit::cut_for_host_limits(
                &mut typed,
                self.failed.map(|host| host.limit),
                self.succeeded,
            );
            if cut.is_some() {
                result["content"] = json!(typed.content);
            }
            // Host adapters give the legacy output string priority over content. A
            // negotiated reply uses content, even if an unknown member was named output.
            if result["output"].is_string() {
                result
                    .as_object_mut()
                    .expect("decoded tool result")
                    .remove("output");
            }
            cut
        } else {
            self.cut_legacy(&mut result)
        };
        Intake {
            outcome: Outcome::Completed { result },
            cut,
        }
    }

    fn cut_legacy(self, result: &mut Value) -> Option<ResultCut> {
        // The cutter returns text, not the original error state. Choose the limit
        // from the original body and keep that state in the stored envelope.
        let host = if result["isError"] == true {
            self.failed.map(|host| host.limit)
        } else {
            self.succeeded
        };
        let (shortened, cut) = match host {
            Some(host) => limit::cut_legacy_for_host(result, host),
            None => limit::cut_legacy(result),
        }?;
        if let Some(envelope) = result.as_object_mut() {
            envelope.insert("content".into(), json!(shortened.content));
            // Adapters prefer a legacy output string to content. Don't let it hide the cut.
            if envelope.get("output").is_some_and(Value::is_string) {
                envelope.remove("output");
            }
        } else {
            *result = json!(shortened);
        }
        Some(cut)
    }

    /// `call` names the call in a warning when a refusal can't be fitted to the host.
    pub(crate) fn failure(
        self,
        mut outcome: Outcome,
        provider_refusal: bool,
        call: &str,
    ) -> Intake {
        if !self.cut {
            return bounded(outcome).into();
        }
        let cut = match (&mut outcome, self.failed) {
            (Outcome::ProviderError { .. }, Some(host)) if provider_refusal => {
                host.cut_refusal(&mut outcome, call)
            }
            (Outcome::ProviderError { message, .. }, None) if provider_refusal => {
                limit::cut_refusal(message)
            }
            _ => None,
        };
        Intake { outcome, cut }
    }
}

impl HostFailedResults {
    /// Cut a refusal's message so the text the host receives for the whole outcome, its
    /// code and detail included, stays within the host's limit.
    fn cut_refusal(self, outcome: &mut Outcome, call: &str) -> Option<ResultCut> {
        let Outcome::ProviderError { message, .. } = outcome else {
            return None;
        };
        let mut cut_message = std::mem::take(message);
        let mut envelope = outcome.clone();
        let render = |text: &str| {
            if let Outcome::ProviderError { message, .. } = &mut envelope {
                text.clone_into(message);
            }
            (self.refusal_text)(&envelope)
        };
        let (cut, fitted) = cut_refusal_for_host_rendered(&mut cut_message, self.limit, render);
        if !fitted {
            tracing::warn!(target: "native_tools", call_key = call,
                "a refusal's message could not be fitted to the host's limit for failed results; it was replaced");
        }
        if let Outcome::ProviderError { message, .. } = outcome {
            *message = cut_message;
        }
        // A text over the host's limit must never reach it. Only an outsized detail can
        // still push the fixed refusal over; the code stays.
        if !fitted && self.limit.unit.measure(&(self.refusal_text)(outcome)) > self.limit.max {
            if let Outcome::ProviderError { detail, .. } = outcome {
                *detail = Value::Null;
            }
        }
        cut
    }
}

/// What replaces a refusal's message when no cut of it fits the host's limit once the
/// host renders it, followed by the cut note on its own line. This is llm-runner
/// §11.3.1's wording; it moves to the crate's constant when the crate publishes one
/// (with `cut_refusal_for_host_rendered`, below).
pub const REFUSAL_TOO_LONG_FOR_HOST: &str = "The tool's error message was too long to show.";

/// Claude Code's limit for failed results made only of text, as the crate measured it,
/// held in a static so a [`Policy`] can refer to it.
static CLAUDE_CODE_TEXT_ERROR_LIMIT: HostErrorLimit = limit::CLAUDE_CODE_TEXT_ERROR_LIMIT;

/// Claude Code's own limit for failed results, with the text its MCP server hands it
/// for a refused call.
pub fn claude_code_failed_results() -> HostFailedResults {
    HostFailedResults {
        limit: &CLAUDE_CODE_TEXT_ERROR_LIMIT,
        refusal_text: claude_code_refusal_text,
    }
}

/// The one text part Claude Code receives for a refused call: the outcome as JSON
/// (`anthropic_formats::outcome_result`).
fn claude_code_refusal_text(outcome: &Outcome) -> String {
    let value = serde_json::to_value(outcome).expect("an outcome is JSON");
    let rendered =
        crate::runner::store::entry_codec::anthropic_formats::outcome_result(&value, None);
    rendered["content"][0]["text"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// How many cuts [`cut_refusal_for_host_rendered`] tries before it gives up on the
/// message and sends [`REFUSAL_TOO_LONG_FOR_HOST`].
pub const REFUSAL_FIT_ATTEMPTS: usize = 4;

/// Cut a refusal's `message` so that `render(message)`, the text the host receives for
/// the whole refusal, measures within `limit` (llm-runner §11.3.1). The host's text
/// escapes or wraps the message, so a message within the limit can still render past
/// it. Each attempt cuts the original message again with
/// `tool_result_limit::cut_refusal_for_host`, so the note always counts what was left
/// out of the original. After an attempt renders over the limit, the next one leaves
/// the message as much room as the kept text's rendered-to-own length ratio allows.
/// When [`REFUSAL_FIT_ATTEMPTS`] cuts all render over the limit, the message becomes
/// [`REFUSAL_TOO_LONG_FOR_HOST`] and the note, counting every line and byte as left
/// out. Answers the cut, if any, and whether a cut of the message itself fitted.
///
/// Local until llm-runner publishes the function under this name and shape; replace it
/// with the crate's then.
pub fn cut_refusal_for_host_rendered(
    message: &mut String,
    limit: &HostErrorLimit,
    mut render: impl FnMut(&str) -> String,
) -> (Option<ResultCut>, bool) {
    let original = std::mem::take(message);
    let mut measure = |text: &str| limit.unit.measure(&render(text));
    // What the host adds around the message, whatever the message holds.
    let envelope = measure("");
    let room = limit.max.saturating_sub(envelope);
    let mut max = room;
    for _ in 0..REFUSAL_FIT_ATTEMPTS {
        let mut attempt = original.clone();
        let host = HostErrorLimit::new(limit.unit, max, limit.joiner.clone());
        let cut = limit::cut_refusal_for_host(&mut attempt, &host);
        let rendered = measure(&attempt);
        if rendered <= limit.max {
            *message = attempt;
            return (cut, true);
        }
        // The kept text and the note that follows it (empty when nothing was cut).
        let kept_bytes = original.len() - cut.map_or(0, |cut| cut.bytes_omitted);
        let (kept, note) = attempt.split_at(kept_bytes);
        let note_rendered = measure(note).saturating_sub(envelope);
        let kept_rendered = rendered.saturating_sub(envelope + note_rendered).max(1);
        let kept_units = limit.unit.measure(kept);
        let fits =
            room.saturating_sub(note_rendered) as u128 * kept_units as u128 / kept_rendered as u128;
        let next = usize::try_from(fits).unwrap_or(usize::MAX) + limit.unit.measure(note);
        // Always leave less room than the attempt that didn't fit.
        max = next.min(max.saturating_sub(1));
    }
    let all = ResultCut::new(result::text_lines(&original), original.len());
    *message = format!("{REFUSAL_TOO_LONG_FOR_HOST}\n{}", limit::cut_note(&all));
    (Some(all), false)
}

pub struct Intake {
    pub(crate) outcome: Outcome,
    pub(crate) cut: Option<ResultCut>,
}

impl From<Outcome> for Intake {
    fn from(outcome: Outcome) -> Self {
        Self { outcome, cut: None }
    }
}

/// A terminal provider report, with the payload distinguished from any status
/// text the runner supplied in its place.
pub enum TerminalReply {
    Payload(Value),
    Status(Outcome),
}

impl TerminalReply {
    pub(crate) fn into_outcome(self) -> Outcome {
        match self {
            Self::Payload(result) => Outcome::Completed { result },
            Self::Status(outcome) => outcome,
        }
    }

    pub(crate) fn intake(self, policy: Policy) -> Intake {
        match self {
            Self::Payload(result) => policy.payload(result),
            Self::Status(outcome) if !policy.cut => bounded(outcome).into(),
            Self::Status(outcome) => outcome.into(),
        }
    }
}

#[cfg(test)]
mod tests;
