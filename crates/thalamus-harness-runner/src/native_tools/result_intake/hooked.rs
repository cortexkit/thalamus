//! A tool result while its `post_tool` hooks change it, and what may be stored of it after
//! them (llm-runner §11.3.1).
//!
//! The contract's [`HookedResult`] holds the text and the structured data, bounds what a hook
//! is sent, and makes the final cut. This module puts a provider's reply into one, whatever
//! form the reply came in, and puts the finished result back into the reply.
use super::{HostErrorLimit, HostFailedResults, Outcome, Save};
use crate::tool_result;
use cortexkit_role_llm_runner::tool_result_limit::{
    self as limit, AddedTextTooLong, FinishedResult, HookBlocks, HookedResult, ResultCut,
};
use cortexkit_role_step_transform_provider::answer::{apply_to_result, AnswerProblem, Operation};
use cortexkit_role_tool_provider::result::{ContentPart, ImageContent, ToolResult};
use serde_json::{json, Map, Value};

const DATA: &str = "structuredContent";
/// The members a reply keeps after a hook replaced text in it. The same text can stand in any
/// other member, where no hook has seen it.
const KEPT_WHEN_REPLACED: &[&str] = &["isError", "errorCode", "held"];
/// Of `held`, what says the state of the call.
const KEPT_OF_HELD: &[&str] = &["reason", "yielded"];
/// Of a picture, everything but words about it.
const KEPT_OF_PICTURE: &[&str] = &["type", "mimeType", "data", "width", "height", "id"];
/// The members a reply keeps after a hook changed only its data. An older provider can repeat
/// the data in a member of its own.
const KEPT_WHEN_DATA_CHANGED: &[&str] = &[
    "isError",
    "errorCode",
    "held",
    "error",
    "output",
    "content",
    DATA,
];

/// A reply on its way through its hooks.
#[derive(Clone)]
pub(crate) struct HookedReply {
    held: HookedResult,
    /// The reply's pictures as they came. [`HookedResult`] holds a stand-in for each, since an
    /// older reply's picture gives no size. A cut keeps all of them, in their order.
    pictures: Vec<Value>,
    has_text: bool,
    changed: bool,
}

impl HookedReply {
    /// The parts of a completed reply that a hook can be asked about, or `None` when it has
    /// neither text nor data. `decoded` is the reply when it was negotiated as
    /// `tool-result/v1`; any other is read by the rules for older replies, as the cut and the
    /// hosts read it.
    pub(crate) fn of_result(body: &Value, decoded: Option<&ToolResult>) -> Option<Self> {
        let mut pictures = Vec::new();
        let result = match decoded {
            Some(typed) => {
                let raw = body["content"].as_array().into_iter().flatten();
                pictures.extend(raw.filter(|part| part["type"] == "image").cloned());
                typed.clone()
            }
            None => {
                let mut result = ToolResult::new(older_parts(body, &mut pictures));
                result.is_error = tool_result::failed(body).then_some(true);
                result.structured_content = body[DATA].as_object().cloned();
                result
            }
        };
        let is_text = |part: &ContentPart| matches!(part, ContentPart::Text { .. });
        let has_text = result.content.iter().any(is_text);
        if !has_text {
            result.structured_content.as_ref()?;
        }
        Some(Self {
            held: HookedResult::new(result),
            pictures,
            has_text,
            changed: false,
        })
    }

    pub(super) fn of_message(message: String) -> Self {
        Self {
            held: HookedResult::refusal(message),
            pictures: Vec::new(),
            has_text: true,
            changed: false,
        }
    }

    /// What the next hook is sent: the text, and the data when `reads_data`. `None` when the
    /// reply has nothing for this hook. An error says that earlier hooks added too much for
    /// this one to be asked.
    pub(crate) fn request(
        &mut self,
        reads_data: bool,
    ) -> Result<Option<HookBlocks>, AddedTextTooLong> {
        if !self.has_text && !reads_data {
            return Ok(None);
        }
        let sent = if reads_data {
            self.held.request_with_data()?
        } else {
            self.held.blocks_for_hook()?
        };
        self.changed |= sent.cut.is_some() || sent.structured_omitted;
        let anything = self.has_text || sent.structured.is_some() || sent.structured_omitted;
        Ok(anything.then_some(sent))
    }

    /// Apply a checked answer of the hook that got the last [`Self::request`].
    pub(crate) fn apply(&mut self, operations: &[Operation]) -> Result<(), AnswerProblem> {
        apply_to_result(&mut self.held, operations)?;
        self.changed |= operations.iter().any(|operation| match operation {
            Operation::Prepend { text, .. } | Operation::Append { text, .. } => !text.is_empty(),
            Operation::ReplaceStructured { .. } => true,
            _ => false,
        });
        Ok(())
    }

    /// Whether anything may be different from what the provider answered.
    pub(super) fn changed(&self) -> bool {
        self.changed || self.held.replaced()
    }

    /// Whether the reply has any text. One without has data that a hook may ask for.
    pub(super) fn has_text(&self) -> bool {
        self.has_text
    }

    /// Cut the text to the shared limits, and to a host's own when the result is all text, and
    /// put it back into `body`, the reply it came from, with what may be kept beside it.
    pub(crate) fn finish(
        self,
        body: Value,
        failed: Option<&HostErrorLimit>,
        succeeded: Option<&HostErrorLimit>,
    ) -> (Value, Option<ResultCut>) {
        let finished = self.held.finish_for_host(failed, succeeded);
        if !finished.fits_host {
            tracing::warn!(target: "native_tools",
                "what a result's hooks added is over the host's own limit by itself; the host will shorten it");
        }
        put_back(body, finished, self.pictures, self.has_text)
    }

    /// [`Self::finish`] with a note that names the file from `save`. `None` when the note
    /// can't name one: not all of the text may be saved, `save` has no file, or the host's
    /// limit has no room for the name.
    pub(super) fn finish_named(
        self,
        body: Value,
        failed: Option<&HostErrorLimit>,
        succeeded: Option<&HostErrorLimit>,
        save: Save<'_>,
    ) -> Option<(Value, Option<ResultCut>)> {
        let finished = self.held.finish_for_host_saving(failed, succeeded, save);
        finished.saved.as_ref()?;
        Some(put_back(body, finished, self.pictures, self.has_text))
    }

    /// The refusal `code` with this text as its message, cut to the shared limits and to what
    /// `host` may be handed for the whole outcome. When that has no room for `detail`, the
    /// refusal goes without it.
    pub(super) fn finish_refusal(
        self,
        code: &str,
        detail: Value,
        host: Option<(HostFailedResults, HostErrorLimit)>,
        call: &str,
    ) -> (Outcome, Option<ResultCut>) {
        // The detail can repeat the message a hook replaced.
        let detail = if self.held.replaced() {
            Value::Null
        } else {
            detail
        };
        let refusal = |message: &str, detail: &Value| Outcome::ProviderError {
            code: code.to_owned(),
            message: message.to_owned(),
            detail: detail.clone(),
        };
        let Some((host, max)) = host else {
            let finished = self.held.finish();
            let cut = finished.cut;
            return (refusal(&finished.into_message(), &detail), cut);
        };
        let finish = |held: HookedResult, detail: &Value| {
            held.finish_refusal_rendered(&max, |text| (host.refusal_text)(&refusal(text, detail)))
        };
        let (mut detail, mut finished) = (detail, None);
        if !detail.is_null() {
            finished = Some(finish(self.held.clone(), &detail)).filter(|done| done.fits_host);
        }
        let finished = finished.unwrap_or_else(|| {
            detail = Value::Null;
            finish(self.held, &detail)
        });
        if !finished.fits_host {
            tracing::warn!(target: "native_tools", call_key = call,
                "a refusal with what its hooks added could not be fitted to the host's limit for failed results; the host will shorten it");
        }
        let cut = finished.cut;
        (refusal(&finished.into_message(), &detail), cut)
    }

    /// The refusal that [`Self::finish_refusal`] gave, whose detail is `detail`, with a note
    /// that names the file from `save`, or `None` as in [`Self::finish_named`].
    pub(super) fn finish_refusal_named(
        self,
        code: String,
        detail: Value,
        host: Option<(HostFailedResults, HostErrorLimit)>,
        save: Save<'_>,
    ) -> Option<(Outcome, Option<ResultCut>)> {
        let refusal = |message: &str| Outcome::ProviderError {
            code: code.clone(),
            message: message.to_owned(),
            detail: detail.clone(),
        };
        let finished = match host {
            None => self.held.finish_saving(save),
            Some((host, max)) => {
                let render = |text: &str| (host.refusal_text)(&refusal(text));
                self.held.finish_refusal_rendered_saving(&max, render, save)
            }
        };
        finished.saved.as_ref()?;
        let cut = finished.cut;
        Some((refusal(&finished.into_message()), cut))
    }
}

/// `finished` put into `body`, the reply that it came from, with what may be kept beside it.
fn put_back(
    body: Value,
    finished: FinishedResult,
    pictures: Vec<Value>,
    has_text: bool,
) -> (Value, Option<ResultCut>) {
    let cut = finished.cut;
    let was_failed = tool_result::failed(&body);
    let mut members = kept_members(body, &finished, was_failed);
    // Hosts prefer an older reply's `output` string to its content.
    if has_text {
        if members.get("output").is_some_and(Value::is_string) {
            members.remove("output");
        }
        let mut pictures = pictures.into_iter();
        let content = finished.result.content.into_iter().map(|part| match part {
            ContentPart::Image(_) => {
                let picture = pictures.next().unwrap_or_default();
                if finished.replaced {
                    only(picture, KEPT_OF_PICTURE)
                } else {
                    picture
                }
            }
            part => json!(part),
        });
        members.insert("content".into(), content.collect());
    }
    (Value::Object(members), cut)
}

/// The parts of an older provider's reply that a model gets, with each picture's own part in
/// `pictures`. Empty when it gets none.
fn older_parts(body: &Value, pictures: &mut Vec<Value>) -> Vec<ContentPart> {
    if let Some(output) = tool_result::legacy_output(body).and_then(Value::as_str) {
        return vec![ContentPart::text(output)];
    }
    let projected = if body.is_object() {
        limit::project_legacy_envelope(body)
    } else {
        limit::project_legacy(body)
    };
    match projected {
        limit::LegacyModelProjection::Parts(parts) => {
            let images = parts
                .iter()
                .filter(|part| matches!(part, ContentPart::Image(_)));
            pictures.extend(images.map(|part| json!(part)));
            parts
        }
        limit::LegacyModelProjection::AdapterMediaRequired => {
            let raw = body["content"].as_array().into_iter().flatten();
            raw.map(|raw| match raw["text"].as_str() {
                Some(text) if raw["type"] == "text" => ContentPart::text(text),
                _ => {
                    pictures.push(raw.clone());
                    ContentPart::image(ImageContent::new("image/png", "", 1, 1))
                }
            })
            .collect()
        }
        _ => Vec::new(),
    }
}

/// The members of `body` that may be kept beside the finished text.
fn kept_members(body: Value, finished: &FinishedResult, failed: bool) -> Map<String, Value> {
    let mut members = match body {
        Value::Object(members) => members,
        _ => Map::new(),
    };
    if finished.replaced {
        members.retain(|name, _| KEPT_WHEN_REPLACED.contains(&name.as_str()));
        if let Some(held) = members.get_mut("held") {
            *held = only(held.take(), KEPT_OF_HELD);
        }
        if failed {
            // An older reply can say so with an `error` object, which holds text.
            members.insert("isError".into(), json!(true));
        }
    }
    if finished.data_changed {
        members.retain(|name, _| KEPT_WHEN_DATA_CHANGED.contains(&name.as_str()));
    }
    if finished.replaced || finished.data_changed {
        members.remove(DATA);
        if let Some(data) = &finished.result.structured_content {
            members.insert(DATA.into(), json!(data));
        }
    }
    members
}

fn only(value: Value, names: &[&str]) -> Value {
    match value {
        Value::Object(mut members) => {
            members.retain(|name, _| names.contains(&name.as_str()));
            Value::Object(members)
        }
        other => other,
    }
}

#[cfg(test)]
mod tests;
