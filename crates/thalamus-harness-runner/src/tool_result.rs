use cortexkit_role_llm_runner::tool_result_limit::{
    project_legacy_envelope, LegacyModelProjection,
};
use cortexkit_role_tool_provider::result::{
    legacy_envelope_model_content, legacy_model_visible_bytes, ToolResult, NO_MODEL_FACING_CONTENT,
};
use serde_json::{json, Value};

/// The answer a host gets: only the parts of the reply that are meant for the model. The
/// caller keeps the complete reply, which a program reads and which a callback after a
/// restart is matched against.
pub(crate) fn for_host(mut answer: Value) -> Value {
    if let Some(outcome) = answer.get_mut("result") {
        project_outcome(outcome);
    }
    answer
}

/// Beside a completed `result` in a recorded outcome: the reply was negotiated as
/// `tool-result/v1` and reads differently as a legacy reply ([`needs_format`]).
pub(crate) const FORMAT: &str = "result_format";

/// A provider can say why it refused in a form that an app puts into the person's language
/// (`detail.causes`). The model has the code and the message, so those facts stay out of its
/// text. A detail that held nothing else reads as the absent one that it was before.
pub(crate) fn drop_causes(outcome: &mut Value) {
    fn drop_from(detail: &mut Value) {
        let Some(members) = detail.as_object_mut() else {
            return;
        };
        if members.remove("causes").is_some() && members.is_empty() {
            *detail = Value::Null;
        }
    }
    if let Some(detail) = outcome.get_mut("detail") {
        drop_from(detail);
        // An unknown outcome on another computer keeps the refusal's own detail in its detail.
        if let Some(refused) = detail.get_mut("detail") {
            drop_from(refused);
        }
    }
}

/// Reduce an outcome to the model's part, in place: a completed one to its part of the reply.
pub(crate) fn project_outcome(outcome: &mut Value) {
    if outcome["outcome"] != "completed" {
        drop_causes(outcome);
        return;
    }
    let negotiated = outcome
        .as_object_mut()
        .and_then(|outcome| outcome.remove(FORMAT))
        .is_some();
    if let Some(payload) = outcome.get_mut("result").filter(|reply| reply.is_object()) {
        *payload = negotiated
            .then(|| negotiated_envelope(payload))
            .flatten()
            .unwrap_or_else(|| envelope(payload));
    }
}

/// The model's part of a `tool-result/v1` reply. A part of a type this runner doesn't
/// know stays in place: hosts leave it out, and a notice names its type.
fn negotiated_envelope(payload: &Value) -> Option<Value> {
    let typed: ToolResult = serde_json::from_value(payload.clone()).ok()?;
    let mut reply = json!({"content":typed.content});
    if typed.is_error == Some(true) {
        reply["isError"] = json!(true);
    }
    Some(reply)
}

/// Whether a `tool-result/v1` reply must be recorded with its format, because the legacy
/// rules would read it differently. They refuse a whole reply for one part of an unknown
/// type, which `tool-result/v1` allows.
pub(crate) fn needs_format(payload: &Value) -> bool {
    negotiated_envelope(payload).is_some_and(|reply| reply != envelope(payload))
}

/// Whether a recorded outcome reaches the model as a failed result: its provider reported
/// a failure, or the reply had nothing for the model and the fixed error took its place.
pub(crate) fn reads_as_failed(outcome: &Value) -> bool {
    if outcome["outcome"] != "completed" {
        return true;
    }
    let payload = &outcome["result"];
    if !payload.is_object() {
        return false;
    }
    if outcome.get(FORMAT).is_some() {
        return payload["isError"] == true;
    }
    failed(payload) || envelope(payload)["isError"] == true
}

/// The model's part of one reply envelope. A reply without usable `content` becomes a
/// fixed error: its other members, such as `structuredContent`, are never shown instead.
pub(crate) fn envelope(payload: &Value) -> Value {
    let mut reply = if let Some(output) = legacy_output(payload) {
        json!({"output":output})
    } else {
        match project_legacy_envelope(payload) {
            LegacyModelProjection::Parts(parts) => json!({"content":parts}),
            LegacyModelProjection::AdapterMediaRequired => {
                let parts: Vec<Value> = visible_parts(
                    payload["content"]
                        .as_array()
                        .expect("validated legacy media"),
                )
                .map(|part| match part {
                    Part::Text(text) => json!({"type":"text","text":text}),
                    Part::Image { mime, data } => {
                        json!({"type":"image","mimeType":mime,"data":data})
                    }
                })
                .collect();
                json!({"content":parts})
            }
            _ => {
                return json!({"isError":true,"content":[{"type":"text","text":NO_MODEL_FACING_CONTENT}]})
            }
        }
    };
    if failed(payload) {
        reply["isError"] = json!(true);
    }
    reply
}

/// Whether a provider's envelope reports a failed call.
pub(crate) fn failed(payload: &Value) -> bool {
    payload["isError"] == true || payload["error"].is_object()
}

/// The text of an older provider that answers in an `output` string, which wins over
/// `content`. It is never used to stand in for `content` that is missing or malformed.
pub(crate) fn legacy_output(payload: &Value) -> Option<&Value> {
    payload.get("output").filter(|output| output.is_string())
}

/// The size of the text a model gets from a provider's reply, whatever else it carries.
pub(crate) fn provider_bytes(body: &Value) -> usize {
    if !body.is_object() {
        return Content::of(body).text_bytes();
    }
    if let Some(text) = body["output"].as_str() {
        return text.len();
    }
    legacy_envelope_model_content(body).bytes()
}

/// What the adapters render for a completed provider reply. The format negotiation
/// does not change this selection, and a `result` member is not an envelope.
/// The plugin and extension mirror this precedence in `toolResult` and `piResult`.
pub(crate) enum Content<'a> {
    Text(&'a str),
    Parts(&'a [Value]),
    Json(&'a Value),
}

impl<'a> Content<'a> {
    pub(crate) fn of(reply: &'a Value) -> Self {
        if let Some(text) = reply.as_str().or_else(|| reply["output"].as_str()) {
            Self::Text(text)
        } else if let Some(parts) = reply["content"].as_array() {
            Self::Parts(parts)
        } else {
            Self::Json(reply)
        }
    }

    pub(crate) fn text_bytes(self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Parts(parts) => visible_parts(parts)
                .map(|part| match part {
                    Part::Text(text) => text.len(),
                    Part::Image { .. } => 0,
                })
                .sum(),
            Self::Json(reply) => {
                // The SDK counts canonical JSON, which spells numbers like
                // JSON.stringify. Key order doesn't affect length, but serde_json
                // can spell numbers differently. Bound both encodings without
                // changing what either adapter renders.
                reply
                    .to_string()
                    .len()
                    .max(legacy_model_visible_bytes(reply))
            }
        }
    }
}

pub(crate) enum Part<'a> {
    Text(&'a str),
    Image { data: &'a str, mime: &'a str },
}

pub(crate) fn visible_parts(parts: &[Value]) -> impl Iterator<Item = Part<'_>> {
    parts.iter().filter_map(|part| match part["type"].as_str() {
        Some("text") => part["text"].as_str().map(Part::Text),
        Some("image") => Some(Part::Image {
            data: part["data"].as_str()?,
            mime: part["mimeType"].as_str()?,
        }),
        _ => None,
    })
}

pub(crate) fn notice_text_bytes(reply: &Value) -> usize {
    // The notice adds separators, omission labels, or JSON escaping that the
    // tool adapters need not render. Count the notice's own result text.
    render_notice_result(reply).1.len()
}

/// A notice uses the `result` field when present, otherwise the whole reply. It joins
/// text parts with newlines, names other parts by type, and shows bodies without
/// content lists as JSON.
pub(crate) fn render_notice_result(reply: &Value) -> (bool, String) {
    render_notice_body(reply.get("result").unwrap_or(reply))
}

/// A bare provider result whose `result` member is data, not a relay envelope.
pub(crate) fn render_notice_body(body: &Value) -> (bool, String) {
    let filtered;
    let body = if body.is_object() {
        filtered = envelope(body);
        if let Some(text) = filtered["output"].as_str() {
            return (filtered["isError"] == true, text.to_owned());
        }
        &filtered
    } else {
        body
    };
    let text = match body["content"].as_array() {
        Some(parts) => parts
            .iter()
            .map(|part| match part["text"].as_str() {
                Some(text) if part["type"] == "text" => text.to_owned(),
                _ => format!(
                    "[{} content omitted]",
                    part["type"].as_str().unwrap_or("unknown")
                ),
            })
            .collect::<Vec<_>>()
            .join("\n"),
        None => body.to_string(),
    };
    (body["isError"] == true, text)
}

#[cfg(test)]
#[test]
fn a_refused_call_reads_the_same_to_the_model_with_and_without_causes() {
    let causes = json!([{"code": "example.away", "group": "connection", "started": "no"}]);
    let refused = |detail: Value| {
        json!({"outcome": "provider_error", "code": "fed_peer_away",
        "message": "away", "detail": detail})
    };
    let unknown = |detail: Value| {
        json!({"outcome": "outcome_unknown", "code": "fed_partition",
        "detail": {"message": "lost", "detail": detail}})
    };
    for case in [refused as fn(Value) -> Value, unknown] {
        for detail in [Value::Null, json!({"field": "step"})] {
            let plain = case(detail.clone());
            let mut detail = if detail.is_null() { json!({}) } else { detail };
            detail["causes"] = causes.clone();
            let with_causes = case(detail);
            let served = for_host(json!({"result": with_causes.clone()}));
            assert_eq!(served["result"], plain);
            let text = |outcome: &Value| {
                crate::runner::store::entry_codec::anthropic_formats::outcome_result(outcome, None)
            };
            assert_eq!(text(&with_causes), text(&plain));
        }
    }
}
