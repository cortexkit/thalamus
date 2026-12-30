//! Intake of model-facing provider answers. Control replies and already recorded
//! outcomes do not pass through this boundary.
//!
//! A provider's answer comes in as a [`ProviderReply`], a [`ToolFailure`] or a
//! [`TerminalReply`]. None of them gives its text away: the store, the events and the hosts
//! take an [`Intake`], and the only way from one to the other asks the result's `post_tool`
//! hooks first and then cuts what they left ([`UncutResult::settle`],
//! [`ToolFailure::settle`], [`TerminalReply::settle`]). So a new path that forgets either
//! step does not compile.
//!
//! When the session may have saved outputs, a cut result is cut a second time with a note
//! that names the file with its whole text ([`Saving`]). The first cut stands whenever that
//! doesn't work out.

use super::saved_outputs::{Save, Saving};
use super::{bounded, bounded_as, tool_result, Outcome, Route};
use crate::runner::post_tool::{ResultHooks, ResultKind, Verdict};
use crate::runner::store::post_tool::PostTool;
use cortexkit_role_llm_runner::errors::tool_result_reasons::POST_TOOL_UNAVAILABLE;
use cortexkit_role_llm_runner::tool_result_limit::{self as limit, HostErrorLimit, ResultCut};
use cortexkit_role_llm_runner::tool_routes::{ToolRoute, ToolRoutes};
use cortexkit_role_tool_provider::catalog::CatalogTool;
use cortexkit_role_tool_provider::result::{
    self, ContentPart, ImageContent, ResultFormat, ToolResult,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::cell::RefCell;
use subc_protocol::BindIdentity;

pub(crate) mod hooked;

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
#[derive(Clone)]
pub struct CutSettings {
    pub(crate) cut: bool,
    pub(crate) failed: Option<HostFailedResults>,
    pub(crate) succeeded: Option<&'static HostErrorLimit>,
    /// Bytes of a host's own limit held back for text the runner adds after the cut.
    pub(crate) reserve: usize,
    /// Where the whole text of a cut result goes, when the session may have saved outputs.
    pub(crate) saving: Option<Saving>,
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
            saving: None,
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

    /// The settings for a call sent on a route bound to `bind`.
    pub(crate) fn on_route(&self, bind: &BindIdentity) -> Self {
        let saving = self.saving.clone().map(|saving| saving.on_route(bind));
        Self {
            saving,
            ..self.clone()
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

#[derive(Clone)]
pub(crate) struct Policy {
    pub(crate) cut: bool,
    pub(crate) format: Format,
    pub(crate) failed: Option<HostFailedResults>,
    pub(crate) succeeded: Option<&'static HostErrorLimit>,
    pub(crate) reserve: usize,
    pub(crate) saving: Option<Saving>,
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
            saving: settings.saving,
        }
    }

    fn failed_limit(&self) -> Option<HostErrorLimit> {
        self.failed
            .map(|host| holding_back(host.limit, self.reserve))
    }

    fn succeeded_limit(&self) -> Option<HostErrorLimit> {
        self.succeeded
            .map(|limit| holding_back(limit, self.reserve))
    }

    /// The cut of a result the runner made itself, such as the error of a call that a
    /// `pre_tool` hook refused. No tool's output is in it, so no `post_tool` hook sees it.
    pub(crate) fn runner_made(&self, result: Value) -> Intake {
        self.payload(result)
    }

    fn validate(&self, body: &Value) -> Result<Option<ToolResult>, Outcome> {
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

    fn content_only(&self) -> bool {
        self.cut && self.format == Format::V1
    }

    fn payload(&self, body: Value) -> Intake {
        match self.validate(&body) {
            Ok(decoded) => self.validated(body, decoded),
            Err(outcome) => outcome.into(),
        }
    }

    /// [`Self::validated`] for a tool's result, whose whole text is saved when it is cut and
    /// the session may have it.
    async fn validated_saving(&self, body: Value, decoded: Option<ToolResult>) -> Intake {
        let mut whole = None;
        let short = self.cut_validated(body, decoded, self.saving.is_some().then_some(&mut whole));
        let Some((saving, whole)) = self.saving.clone().zip(whole) else {
            return short;
        };
        let policy = self.clone();
        let named = saving.finish(move |save| {
            let decoded = policy.validate(&whole).ok()?;
            let reply = hooked::HookedReply::of_result(&whole, decoded.as_ref())?;
            policy.finish_named(reply, whole, save)
        });
        match named.await {
            Some((result, cut)) => self
                .completed(Outcome::Completed { result }, cut)
                .in_place_of(&short),
            None => short,
        }
    }

    /// `reply`, which came as `body`, cut with a note that names the file from `save`.
    fn finish_named(
        &self,
        reply: hooked::HookedReply,
        body: Value,
        save: Save<'_>,
    ) -> Option<(Value, Option<ResultCut>)> {
        let (failed, succeeded) = (self.failed_limit(), self.succeeded_limit());
        reply.finish_named(body, failed.as_ref(), succeeded.as_ref(), save)
    }

    fn validated(&self, result: Value, decoded: Option<ToolResult>) -> Intake {
        self.cut_validated(result, decoded, None)
    }

    /// Cut `result`. A cut leaves the result as it was before in `whole`, when it is given.
    fn cut_validated(
        &self,
        mut result: Value,
        decoded: Option<ToolResult>,
        whole: Option<&mut Option<Value>>,
    ) -> Intake {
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
                if let Some(whole) = whole {
                    *whole = Some(result.clone());
                }
                result["content"] = json!(typed.content);
            }
            cut
        } else {
            self.cut_legacy(&mut result, whole)
        };
        self.completed(Outcome::Completed { result }, cut)
    }

    fn completed(&self, outcome: Outcome, cut: Option<ResultCut>) -> Intake {
        let negotiated = self.format == Format::V1
            && matches!(&outcome, Outcome::Completed { result } if tool_result::needs_format(result));
        Intake {
            outcome,
            cut,
            negotiated,
            hooked: None,
            unnamed: None,
            display: None,
        }
    }

    fn cut_legacy(
        &self,
        result: &mut Value,
        whole: Option<&mut Option<Value>>,
    ) -> Option<ResultCut> {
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
        if let Some(whole) = whole {
            *whole = Some(result.clone());
        }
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
    fn failure(&self, mut outcome: Outcome, provider_refusal: bool, call: &str) -> Intake {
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

    /// [`Self::failure`] for a refusal of the tool's own provider, whose message is saved like
    /// a result.
    async fn refused(&self, outcome: Outcome, call: &str) -> Intake {
        let message = match &outcome {
            Outcome::ProviderError { message, .. } if self.saving.is_some() => {
                Some(message.clone())
            }
            _ => None,
        };
        let short = self.failure(outcome, true, call);
        match message.filter(|_| short.cut.is_some()) {
            Some(message) => {
                let reply = hooked::HookedReply::of_message(message);
                self.refused_named(reply, short).await
            }
            None => short,
        }
    }

    /// The refusal `short`, which was cut from `reply`, with a note that names the file with
    /// its whole message, when it can be saved.
    async fn refused_named(&self, reply: hooked::HookedReply, short: Intake) -> Intake {
        let (Some(saving), Outcome::ProviderError { code, detail, .. }) =
            (self.saving.clone(), &short.outcome)
        else {
            return short;
        };
        let host = self.failed.zip(self.failed_limit());
        // `detail` is what the first cut left of it.
        let (code, detail) = (code.clone(), detail.clone());
        let named = saving.finish(move |save| reply.finish_refusal_named(code, detail, host, save));
        let Some((outcome, cut)) = named.await else {
            return short;
        };
        let named = Intake {
            cut,
            ..outcome.into()
        };
        named.in_place_of(&short)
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
    /// What the result's `post_tool` hooks did, for the call's record. Never any text.
    pub(crate) hooked: Option<PostTool>,
    /// The digest of [`Self::recorded`] without the name of a file, when the note names one.
    /// Each call has a file of its own, so only this tells that two calls gave the same result.
    unnamed: Option<[u8; 32]>,
    /// Only the live personal Pi reply may carry this. It is not part of the outcome.
    pub(crate) display: Option<Value>,
}

/// The digest that tells whether two calls were answered the same.
pub(crate) fn answer_digest(recorded: &Value) -> [u8; 32] {
    Sha256::digest(serde_json::to_vec(recorded).expect("a tool answer is JSON")).into()
}

impl From<Outcome> for Intake {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            cut: None,
            negotiated: false,
            hooked: None,
            unnamed: None,
            display: None,
        }
    }
}

impl Intake {
    /// This intake, whose note names a file, instead of `short`, whose note doesn't.
    fn in_place_of(self, short: &Self) -> Self {
        Self {
            unnamed: Some(answer_digest(&short.recorded())),
            ..self
        }
    }

    /// What to compare instead of [`Self::recorded`] to tell whether two calls gave the same
    /// result, when the answer names a file.
    pub(crate) fn unnamed_digest(&self) -> Option<[u8; 32]> {
        self.unnamed
    }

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

/// A provider's reply to a call, as it came in. Its text is read only through
/// [`Self::read`].
pub struct ProviderReply {
    body: Value,
    display: Option<Value>,
}

const DISPLAY_KEY: &str = "cortexkit/harness-display";
/// The members of a display value that a person's app takes, each with the most bytes it may
/// have: what its tool row shows, and the result as data for a script of the model.
const DETAILS: (&str, usize) = ("details", 256 * 1024);
const STRUCTURED: (&str, usize) = ("structured", 1024 * 1024);

/// Take the reserved display member before validating, cutting or saving the result.
fn take_display(body: &mut Value) -> Option<Value> {
    fn remove(result: &mut Value) -> Option<Value> {
        let meta = result.get_mut("_meta")?.as_object_mut()?;
        let display = meta.remove(DISPLAY_KEY)?;
        if meta.is_empty() {
            result.as_object_mut()?.remove("_meta");
        }
        Some(display)
    }
    let direct = remove(body);
    // A legacy relay can wrap the whole reply. In a content reply, `result` beside
    // `content` is provider data, not another envelope.
    if body.get("content").is_none() && body.get("output").is_none() {
        return body.get_mut("result").and_then(remove).or(direct);
    }
    direct
}

/// The known members of `display` that are well formed and within their limit.
fn display_parts(mut display: Value) -> Option<Value> {
    let mut parts = serde_json::Map::new();
    for (name, limit) in [DETAILS, STRUCTURED] {
        let Some(part) = display.get_mut(name).map(Value::take) else {
            continue;
        };
        let well_formed = if name == DETAILS.0 {
            part.is_object()
        } else {
            !part.is_null()
        };
        if well_formed && serde_json::to_vec(&part).is_ok_and(|bytes| bytes.len() <= limit) {
            parts.insert(name.into(), part);
        } else {
            tracing::debug!(target: "native_tools", member = name, "ignored malformed or oversized tool display data");
        }
    }
    (!parts.is_empty()).then_some(Value::Object(parts))
}

impl ProviderReply {
    pub fn new(body: Value) -> Self {
        Self::from_route(body, false)
    }

    pub(super) fn from_route(mut body: Value, accepts_display: bool) -> Self {
        let display = take_display(&mut body);
        Self {
            body,
            display: display.filter(|_| accepts_display).and_then(display_parts),
        }
    }

    /// The reply taken out of the `result` a relay may have wrapped it in, for a fork's call
    /// while a test has the cut turned off.
    pub(crate) fn unwrapped(mut self, policy: &Policy) -> Self {
        if !policy.cut {
            if let Some(result) = self.body.get_mut("result") {
                return Self::new(result.take());
            }
        }
        self
    }

    /// The reply to a request to let a held call go. It says what becomes of the call and
    /// holds nothing of a tool's output, so no hook is asked about it.
    pub(super) fn yield_answer(
        self,
    ) -> Option<cortexkit_role_tool_provider::call_yield::YieldAnswer> {
        super::call_yield::read_answer(self.body)
    }

    /// The reply as a result still to be hooked and cut, or the outcome of a call whose
    /// provider answered something that isn't a result.
    pub(crate) fn read(self, policy: Policy) -> Result<UncutResult, Outcome> {
        let decoded = policy.validate(&self.body)?;
        Ok(UncutResult {
            body: self.body,
            decoded,
            policy,
            display: self.display,
        })
    }
}

/// A tool's result before its `post_tool` hooks and before the cut. It has no way to be
/// written or shown: [`Self::settle`] is the only way on.
pub(crate) struct UncutResult {
    body: Value,
    decoded: Option<ToolResult>,
    policy: Policy,
    display: Option<Value>,
}

impl UncutResult {
    /// Why the provider holds the call, when this reply says that it does.
    pub(crate) fn held_reason(&self, tool: &CatalogTool) -> Option<&str> {
        if self.policy.cut {
            let held = self.decoded.as_ref()?.held()?;
            return Some(&held.reason);
        }
        super::held_reason(tool, self.inner())
    }

    /// Whether this reply holds the call of a tool that answers in `tool-result/v1` or not.
    pub(crate) fn holds(&self, tool_result_v1: bool) -> bool {
        let held = self.decoded.as_ref().and_then(|reply| reply.held());
        held.is_some()
            || (!self.policy.cut && tool_result_v1 && self.body["held"]["reason"].is_string())
    }

    /// Whether this is the held reply of a provider that handed the call back.
    pub(crate) fn yielded(&self) -> bool {
        super::call_yield::is_yielded_reply(if self.policy.cut {
            &self.body
        } else {
            self.inner()
        })
    }

    /// The body, taken out of the `result` a relay may have wrapped it in.
    fn inner(&self) -> &Value {
        self.body.get("result").unwrap_or(&self.body)
    }

    /// A yielded reply as the call's result ([`super::call_yield::interim`]).
    pub(crate) fn into_interim(self) -> Self {
        Self {
            body: super::call_yield::interim(self.body, self.policy.content_only()),
            ..self
        }
    }

    /// Ask the result's hooks, then cut what they left.
    pub(crate) async fn settle(self, hooks: &ResultHooks, kind: ResultKind) -> Intake {
        let Self {
            mut body,
            mut decoded,
            mut policy,
            display,
        } = self;
        let with_display = |mut intake: Intake| {
            if matches!(intake.outcome, Outcome::Completed { .. }) {
                intake.display = display;
            }
            intake
        };
        if !hooks.any() {
            return with_display(policy.validated_saving(body, decoded).await);
        }
        if !policy.cut {
            // Only a test turns the cut off. A hooked result is cut anyway: there is one way
            // to put hooked text back together, and it cuts.
            policy.cut = true;
            if let Some(inner) = body.get_mut("result").map(Value::take) {
                body = inner;
            }
            decoded = match policy.validate(&body) {
                Ok(decoded) => decoded,
                Err(outcome) => return outcome.into(),
            };
        }
        if policy.format == Format::V1 && body["output"].is_string() {
            body.as_object_mut().unwrap().remove("output");
        }
        // A result with neither text nor data gives a hook nothing to see or change.
        let Some(mut reply) = hooked::HookedReply::of_result(&body, decoded.as_ref()) else {
            return with_display(policy.validated_saving(body, decoded).await);
        };
        let failed = match &decoded {
            Some(typed) => typed.is_error == Some(true),
            None => tool_result::failed(&body),
        };
        let (verdict, record) = hooks.ask(&mut reply, failed, kind).await;
        let mut intake = match verdict {
            Verdict::Withheld(text) => {
                // Its own reason, so that readers of the record don't have to parse the text.
                policy.completed(
                    Outcome::Completed {
                        result: json!({
                            "content": [{"type": "text", "text": text}],
                            "isError": true,
                            "errorCode": POST_TOOL_UNAVAILABLE,
                        }),
                    },
                    None,
                )
            }
            Verdict::Answered if !reply.changed() => {
                with_display(policy.validated_saving(body, decoded).await)
            }
            Verdict::Answered if !reply.has_text() => {
                // Only the data went through the hooks. What the model gets is made from the
                // reply as for any other result without text.
                let (body, _) = reply.finish(body, None, None);
                if let Some(typed) = &mut decoded {
                    typed.structured_content = body["structuredContent"].as_object().cloned();
                }
                policy.validated_saving(body, decoded).await
            }
            Verdict::Answered => {
                let (failed, succeeded) = (policy.failed_limit(), policy.succeeded_limit());
                let again = policy
                    .saving
                    .clone()
                    .map(|saving| (saving, reply.clone(), body.clone()));
                let (result, cut) = reply.finish(body, failed.as_ref(), succeeded.as_ref());
                let short = policy.completed(Outcome::Completed { result }, cut);
                match again.filter(|_| cut.is_some()) {
                    Some((saving, reply, body)) => {
                        let cutter = policy.clone();
                        let named =
                            saving.finish(move |save| cutter.finish_named(reply, body, save));
                        match named.await {
                            Some((result, cut)) => policy
                                .completed(Outcome::Completed { result }, cut)
                                .in_place_of(&short),
                            None => short,
                        }
                    }
                    None => short,
                }
            }
        };
        intake.hooked = record;
        intake
    }
}

/// A request for a tool call that brought no reply. A provider's refusal carries the
/// provider's own text, so it passes the hooks as a result does.
pub struct ToolFailure {
    outcome: Outcome,
    provider_refusal: bool,
    /// The route was closed before the request was written to it, so the provider can't have
    /// got the call. Set only on proof: a request lost after it was written may have run.
    pub unsent: bool,
}

impl From<Outcome> for ToolFailure {
    fn from(outcome: Outcome) -> Self {
        Self {
            outcome,
            provider_refusal: false,
            unsent: false,
        }
    }
}

impl ToolFailure {
    /// The provider itself refused the call with `outcome`.
    pub fn refused(outcome: Outcome) -> Self {
        Self {
            provider_refusal: true,
            ..outcome.into()
        }
    }

    pub fn unsent(self, unsent: bool) -> Self {
        Self { unsent, ..self }
    }

    /// Why the provider didn't get the request, when that is certain. `None` when it may have
    /// got it, or refused it itself.
    pub(super) fn never_sent(self) -> Option<Outcome> {
        let this_side =
            matches!(self.outcome, Outcome::ProviderError { .. }) && !self.provider_refusal;
        (self.unsent || this_side).then_some(self.outcome)
    }

    pub(crate) fn provider_refusal(&self) -> bool {
        self.provider_refusal
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn outcome_for_test(&self) -> &Outcome {
        &self.outcome
    }

    /// The refusal's code, of the provider or of the transport.
    pub(crate) fn code(&self) -> Option<&str> {
        match &self.outcome {
            Outcome::ProviderError { code, .. } => Some(code),
            _ => None,
        }
    }

    /// What became of the call when nobody can say what: never a provider's text.
    pub(crate) fn unknown(&self) -> Option<&Outcome> {
        matches!(self.outcome, Outcome::OutcomeUnknown { .. }).then_some(&self.outcome)
    }

    /// Read the outcome as one that the federation link between computers gave.
    pub(super) fn across_federation(self, pure: bool) -> Self {
        Self {
            outcome: super::tool_routes::federation_outcome(self.outcome, pure),
            ..self
        }
    }

    /// Whether the refusal is the tool provider's own and not one of the link that should
    /// have carried the call to it: those hold no tool's text.
    fn tools_own(&self) -> bool {
        self.provider_refusal
            && self
                .code()
                .is_some_and(|code| !code.starts_with("fed_") && code != "module_reloading")
    }

    /// Ask the hooks about a provider's refusal, then cut its message. `call` names the call
    /// in a warning.
    pub(crate) async fn settle(self, policy: Policy, hooks: &ResultHooks, call: &str) -> Intake {
        if !self.tools_own() {
            return policy.failure(self.outcome, self.provider_refusal, call);
        }
        if !hooks.any() {
            return policy.refused(self.outcome, call).await;
        }
        let Outcome::ProviderError {
            code,
            message,
            detail,
        } = self.outcome
        else {
            return policy.failure(self.outcome, self.provider_refusal, call);
        };
        let policy = Policy {
            cut: true,
            ..policy
        };
        let mut reply = hooked::HookedReply::of_message(message.clone());
        let (verdict, record) = hooks.ask(&mut reply, true, ResultKind::Refusal).await;
        let refusal = |code, message, detail| Outcome::ProviderError {
            code,
            message,
            detail,
        };
        let mut intake = match verdict {
            Verdict::Withheld(text) => {
                refusal(POST_TOOL_UNAVAILABLE.to_owned(), text, Value::Null).into()
            }
            Verdict::Answered if !reply.changed() => {
                policy.refused(refusal(code, message, detail), call).await
            }
            Verdict::Answered => {
                let host = policy.failed.zip(policy.failed_limit());
                let again = policy.saving.is_some().then(|| reply.clone());
                let (outcome, cut) = reply.finish_refusal(&code, detail, host, call);
                let short = Intake {
                    cut,
                    ..outcome.into()
                };
                match again.filter(|_| cut.is_some()) {
                    Some(reply) => policy.refused_named(reply, short).await,
                    None => short,
                }
            }
        };
        intake.hooked = record;
        intake
    }
}

/// A terminal provider report, with the payload distinguished from any status
/// text the runner supplied in its place.
pub struct TerminalReply(Terminal);

enum Terminal {
    Payload(Value),
    Status(Outcome),
}

impl TerminalReply {
    pub(super) fn is_late_scope_mismatch(&self) -> bool {
        matches!(&self.0, Terminal::Status(Outcome::OutcomeUnknown { code, .. })
            if code == super::LATE_SCOPE_MISMATCH)
    }

    pub(crate) fn payload(mut result: Value) -> Self {
        take_display(&mut result);
        Self(Terminal::Payload(result))
    }

    pub(crate) fn status(outcome: Outcome) -> Self {
        Self(Terminal::Status(outcome))
    }

    /// Ask the hooks about the provider's payload, then cut it.
    pub(crate) async fn settle(
        self,
        policy: Policy,
        hooks: &ResultHooks,
        kind: ResultKind,
    ) -> Intake {
        match self.0 {
            Terminal::Payload(result) => match ProviderReply::new(result).read(policy.clone()) {
                Ok(result) => result.settle(hooks, kind).await,
                Err(outcome) => outcome.into(),
            },
            Terminal::Status(outcome) if !policy.cut => bounded(outcome).into(),
            Terminal::Status(outcome) => outcome.into(),
        }
    }

    /// The late result as the text of a notice, and whether the call failed.
    pub(super) async fn into_notice(self, policy: Policy, hooks: &ResultHooks) -> (bool, String) {
        if policy.cut || hooks.any() {
            let intake = self.settle(policy, hooks, ResultKind::Result).await;
            return super::call_yield::notice_content(&intake.for_model(), true);
        }
        let outcome = match self.0 {
            Terminal::Payload(result) => Outcome::Completed { result },
            Terminal::Status(outcome) => outcome,
        };
        let outcome = bounded_as(outcome, tool_result::notice_text_bytes);
        super::call_yield::notice_content(&outcome, false)
    }

    /// The cut alone, for tests of the cut.
    #[cfg(test)]
    fn without_hooks(self, policy: Policy) -> Intake {
        match self.0 {
            Terminal::Payload(result) => policy.payload(result),
            Terminal::Status(outcome) if !policy.cut => bounded(outcome).into(),
            Terminal::Status(outcome) => outcome.into(),
        }
    }

    /// The reply as the provider sent it, for tests of the feed itself.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn raw_for_test(self) -> Outcome {
        match self.0 {
            Terminal::Payload(result) => Outcome::Completed { result },
            Terminal::Status(outcome) => outcome,
        }
    }
}

#[cfg(test)]
mod tests;
