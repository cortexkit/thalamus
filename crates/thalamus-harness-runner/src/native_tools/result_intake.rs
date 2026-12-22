//! Intake of model-facing provider answers. Control replies and already recorded
//! outcomes do not pass through this boundary.

use super::{bounded, tool_result, Outcome, Route};
use cortexkit_role_llm_runner::tool_result_limit::{self as limit, HostErrorLimit, ResultCut};
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};
use cortexkit_role_tool_provider::result::{
    self, ContentPart, ImageContent, ResultFormat, ToolResult,
};
use serde_json::{json, Value};
use std::cell::RefCell;

pub(crate) const CUT_TOOL_RESULTS: bool = true;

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
    /// Bytes of a host's own limit held back for text the runner adds after the cut.
    pub(crate) reserve: usize,
}

impl CutSettings {
    /// The shipped switch, with no host limit: for calls whose results reach a model
    /// without passing through a host (forks) and for tests that name no host.
    pub(crate) fn shared() -> Self {
        Self {
            cut: CUT_TOOL_RESULTS,
            failed: None,
            succeeded: None,
            reserve: 0,
        }
    }

    /// The settings for a call sent to another computer. Its answer gets a line naming
    /// that computer after the cut, and the host's limit counts that line too.
    pub(crate) fn for_route(self, route: Option<&ToolRoute>) -> Self {
        let Some(route) = route else { return self };
        let line = json!(ToolRoutes::ran_on_text(&route.value)).to_string();
        // The JSON quotes cover the separator before the line. In a refusal the line is
        // escaped, and no host unit counts more than one per byte.
        Self {
            reserve: line.len(),
            ..self
        }
    }

    /// Whether the host passes `outcome` on without shortening it, as far as its own
    /// limits are known.
    pub(crate) fn host_passes(&self, outcome: &Value) -> bool {
        let fits = |limit: &HostErrorLimit, texts: &[&str]| {
            let units: usize = texts.iter().map(|text| limit.unit.measure(text)).sum();
            units + texts.len().saturating_sub(1) * limit.unit.measure(&limit.joiner) <= limit.max
        };
        if outcome["outcome"] != "completed" {
            let Some(host) = self.failed else { return true };
            return serde_json::from_value(outcome.clone())
                .is_ok_and(|outcome| fits(host.limit, &[&(host.refusal_text)(&outcome)]));
        }
        let mut shown = outcome.clone();
        tool_result::project_outcome(&mut shown);
        let reply = &shown["result"];
        let limit = if reply["isError"] == true {
            self.failed.map(|host| host.limit)
        } else {
            self.succeeded
        };
        let Some(limit) = limit else { return true };
        if let Some(text) = reply.as_str().or_else(|| reply["output"].as_str()) {
            return fits(limit, &[text]);
        }
        // The host's limit is known only for results made only of text.
        let texts: Option<Vec<&str>> = reply["content"]
            .as_array()
            .map(|parts| parts.iter().map(|part| part["text"].as_str()).collect())
            .unwrap_or_default();
        texts.is_none_or(|texts| fits(limit, &texts))
    }
}

/// `limit` with `reserve` units held back.
fn holding_back(limit: &HostErrorLimit, reserve: usize) -> HostErrorLimit {
    HostErrorLimit::new(
        limit.unit,
        limit.max.saturating_sub(reserve),
        limit.joiner.clone(),
    )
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
    pub(crate) reserve: usize,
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
            reserve: settings.reserve,
        }
    }

    fn failed_limit(self) -> Option<HostErrorLimit> {
        self.failed
            .map(|host| holding_back(host.limit, self.reserve))
    }

    fn succeeded_limit(self) -> Option<HostErrorLimit> {
        self.succeeded
            .map(|limit| holding_back(limit, self.reserve))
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
        // Only a legacy response can supply an output string instead of content.
        if self.format == Format::V1 && result["output"].is_string() {
            result.as_object_mut().unwrap().remove("output");
        }
        if !self.cut {
            return self.completed(bounded(Outcome::Completed { result }), None);
        }
        let cut = if let Some(mut typed) = decoded {
            let cut = limit::cut_for_host_limits(
                &mut typed,
                self.failed_limit().as_ref(),
                self.succeeded_limit().as_ref(),
            );
            if cut.is_some() {
                result["content"] = json!(typed.content);
            }
            cut
        } else {
            self.cut_legacy(&mut result)
        };
        self.completed(Outcome::Completed { result }, cut)
    }

    fn completed(self, outcome: Outcome, cut: Option<ResultCut>) -> Intake {
        let negotiated = self.format == Format::V1
            && matches!(&outcome, Outcome::Completed { result } if tool_result::needs_format(result));
        Intake {
            outcome,
            cut,
            negotiated,
        }
    }

    fn cut_legacy(self, result: &mut Value) -> Option<ResultCut> {
        // The cutter returns text, not the original error state. Choose the limit
        // from the original body and keep that state in the stored envelope.
        let host = if tool_result::failed(result) {
            self.failed_limit()
        } else {
            self.succeeded_limit()
        };
        let (content, cut) = match (tool_result::legacy_output(result), &host) {
            (Some(output), Some(host)) => limit::cut_legacy_for_host(output, host),
            (Some(output), None) => limit::cut_legacy(output),
            (None, host) if result.is_object() => limit::cut_legacy_envelope(result, host.as_ref()),
            (None, Some(host)) => limit::cut_legacy_for_host(result, host),
            (None, None) => limit::cut_legacy(result),
        }
        .map(|(shortened, cut)| (json!(shortened.content), cut))
        .or_else(|| cut_beside_unmeasured_images(result))?;
        if let Some(envelope) = result.as_object_mut() {
            envelope.insert("content".into(), content);
            // Adapters prefer a legacy output string to content. Don't let it hide the cut.
            if envelope.get("output").is_some_and(Value::is_string) {
                envelope.remove("output");
            }
        } else {
            *result = json!({"content":content});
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
                host.cut_refusal(&holding_back(host.limit, self.reserve), &mut outcome, call)
            }
            (Outcome::ProviderError { message, .. }, None) if provider_refusal => {
                limit::cut_refusal(message)
            }
            _ => None,
        };
        Intake {
            cut,
            ..outcome.into()
        }
    }
}

/// Cut a legacy reply whose images give no pixel size. The shared cut takes only images
/// with one, so it is lent a size while the text around the images is cut, and the
/// provider's own image parts are then put back. An image counts nothing toward the
/// limits, whatever its size.
fn cut_beside_unmeasured_images(result: &Value) -> Option<(Value, ResultCut)> {
    if !result.is_object()
        || tool_result::legacy_output(result).is_some()
        || limit::project_legacy_envelope(result)
            != limit::LegacyModelProjection::AdapterMediaRequired
    {
        return None;
    }
    let parts = result["content"].as_array()?;
    let mut images = parts.iter().filter(|part| part["type"] == "image");
    let mut reply = ToolResult::new(
        parts
            .iter()
            .map(|part| match part["text"].as_str() {
                Some(text) if part["type"] == "text" => ContentPart::text(text),
                _ => ContentPart::image(ImageContent::new("image/png", "", 1, 1)),
            })
            .collect(),
    );
    let cut = limit::cut(&mut reply)?;
    let content = reply
        .content
        .iter()
        .map(|part| match part {
            ContentPart::Image(_) => images.next().cloned().unwrap_or_default(),
            part => json!(part),
        })
        .collect();
    Some((content, cut))
}

impl HostFailedResults {
    /// Cut a refusal's message so the text the host receives for the whole outcome, its
    /// code and detail included, stays within the host's limit.
    fn cut_refusal(
        self,
        host: &HostErrorLimit,
        outcome: &mut Outcome,
        call: &str,
    ) -> Option<ResultCut> {
        let Outcome::ProviderError {
            code,
            message,
            detail,
        } = outcome
        else {
            return None;
        };
        // Reuse the envelope so measuring each candidate doesn't also clone the detail.
        let envelope = RefCell::new(Outcome::ProviderError {
            code: code.clone(),
            message: String::new(),
            detail: detail.clone(),
        });
        let render = |text: &str| {
            let mut envelope = envelope.borrow_mut();
            if let Outcome::ProviderError { message, .. } = &mut *envelope {
                text.clone_into(message);
            }
            (self.refusal_text)(&envelope)
        };
        let (cut, final_rendering_fits) =
            limit::cut_refusal_for_host_rendered_checked(message, host, render);
        if !final_rendering_fits {
            tracing::warn!(target: "native_tools", call_key = call,
                "a refusal's message could not be fitted to the host's limit for failed results; it was replaced");
            *detail = Value::Null;
        }
        cut
    }
}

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

pub struct Intake {
    pub(crate) outcome: Outcome,
    pub(crate) cut: Option<ResultCut>,
    /// The completed reply can be read only as `tool-result/v1`
    /// ([`tool_result::needs_format`]).
    pub(crate) negotiated: bool,
}

impl From<Outcome> for Intake {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            cut: None,
            negotiated: false,
        }
    }
}

impl Intake {
    /// The outcome as the call's record keeps it: the provider's whole reply, with its
    /// format when the reply can't be read without it.
    pub(crate) fn recorded(&self) -> Value {
        let mut recorded = serde_json::to_value(&self.outcome).expect("an outcome is JSON");
        if self.negotiated {
            recorded[tool_result::FORMAT] = json!(Format::V1.as_str());
        }
        recorded
    }

    /// The outcome with a completed reply reduced to the model's part.
    pub(crate) fn for_model(self) -> Outcome {
        let mut recorded = self.recorded();
        match self.outcome {
            Outcome::Completed { .. } => {
                tool_result::project_outcome(&mut recorded);
                Outcome::Completed {
                    result: recorded["result"].take(),
                }
            }
            outcome => outcome,
        }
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
