use super::{DecodedEntry, EntryCodec, NativePart, ToolCallRef};
use crate::neutral::antigravity::answered_nothing;
use crate::neutral::reply_text::Cleaning;
use crate::runner::descriptor::{self, Described};
use crate::runner::media::StoredPart;
use crate::runner::usage::EntryFacts;
use cortexkit_role_llm_runner::content_digest::content_digest;
use cortexkit_role_llm_runner::display;
use serde_json::{json, Value};

pub(super) struct Gemini;

fn parts(value: &Value) -> impl Iterator<Item = &Value> {
    value["parts"].as_array().into_iter().flatten()
}

fn calls(value: &Value) -> impl Iterator<Item = &Value> {
    parts(value).filter_map(|part| part.get("functionCall"))
}

/// The texts of a model step that a reader sees, before they are cleaned.
pub(crate) fn answers(value: &Value) -> impl Iterator<Item = &str> {
    let parts = value["parts"]
        .as_array()
        .filter(|_| value["role"] == "model");
    parts
        .into_iter()
        .flatten()
        .filter(|part| part["thought"] != true)
        .filter_map(|part| part["text"].as_str())
        .map(crate::neutral::antigravity::next_turn::without_next_turn)
}

/// A reader sees the visible answer without echoed message numbers and without a turn that
/// the model made up after it. Run this only on a verified copy, never on the native step
/// used to replay a checkpoint.
pub(crate) fn clean_answer(value: &mut Value, cleaning: Cleaning) -> bool {
    if value["role"] != "model" {
        return false;
    }
    let mut changed = false;
    for part in value
        .get_mut("parts")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if part["thought"] == true {
            continue;
        }
        if let Some(Value::String(text)) = part.get_mut("text") {
            let answer = crate::neutral::antigravity::next_turn::without_next_turn(text);
            let clean = cleaning.clean(answer);
            if clean != *text {
                *text = clean;
                changed = true;
            }
        }
    }
    changed
}

use crate::neutral::antigravity::reader_tool_name;

/// Rename each plan tool call in `row`, a projection of a `gemini-steps` body, by the
/// plan's name. Only reader projections are renamed: the stored and served bodies, and the
/// calls the planner receives on replay, keep the name the agent's model used.
pub(crate) fn name_plan_tools(row: &mut display::DisplayRow) {
    for call in row.tool_calls_mut() {
        call.name = reader_tool_name(&call.name).to_owned();
    }
}

pub(crate) fn display_row(
    value: &Value,
    limits: Option<&display::Limits>,
) -> Result<display::DisplayRow, display::ProjectionError> {
    let mut row = match answered_nothing(value) {
        // Without a result, readers would show the call as running for good.
        Some(call) => {
            let mut answered = value.clone();
            answered["parts"] = json!([{"functionResponse":{
                "id":call, "name":value["toolName"], "response":{"output":""}}}]);
            display::gemini_steps(&answered, limits)?
        }
        None => display::gemini_steps(value, limits)?,
    };
    name_plan_tools(&mut row);
    Ok(row)
}

fn tool_ref(value: &Value, call: &Value) -> Option<ToolCallRef> {
    Some(ToolCallRef {
        name: reader_tool_name(call["name"].as_str()?).to_owned(),
        input: call.get("args")?.clone(),
        call_key: Some(format!(
            "{}/{}",
            value["id"].as_str()?,
            call["id"].as_str()?
        )),
    })
}

impl EntryCodec for Gemini {
    fn profile(&self) -> &'static str {
        crate::compaction::GEMINI_SERIALIZER_PROFILE
    }

    fn decode<'a>(&self, value: &'a Value) -> DecodedEntry<'a> {
        let role = match value["role"].as_str() {
            Some("model") => Some("assistant"),
            role => role,
        };
        let mid = value["id"].as_str();
        let assistant = role == Some("assistant");
        let completed = assistant && value["status"] == 3 && value["finishedAt"].is_u64();
        let digest = content_digest(value);
        DecodedEntry {
            codec: &Gemini,
            value,
            mid,
            role,
            parent_mid: None,
            origin: "host",
            semantic_digest: digest.clone(),
            content_digest: digest,
            delivered_as: None,
            native_parts: Some(
                parts(value)
                    .enumerate()
                    .map(|(wire, part)| NativePart {
                        wire,
                        id: wire.to_string(),
                        digest: content_digest(part),
                    })
                    .collect(),
            ),
            run_facts: EntryFacts {
                host_message_id: mid.map(str::to_owned),
                assistant,
                errored: assistant && !completed,
                step: completed,
                completed_step: completed,
                body_finished_at: value["finishedAt"].as_u64(),
                ..EntryFacts::none()
            },
            created: value["createdAt"].as_u64().unwrap_or_default(),
            finished_at: value["finishedAt"].as_u64(),
            native: true,
            turn: value["kind"] == "prompt",
            pictures: None,
        }
    }

    fn exposed(&self, value: &Value, _tag_rendered: bool) -> Value {
        value.clone()
    }

    fn describe(&self, value: &Value, _tag_rendered: bool) -> super::Description {
        let parts: Vec<_> = parts(value)
            .enumerate()
            .map(|(index, part)| (index.to_string(), part))
            .collect();
        let mut payloads = Vec::new();
        descriptor::strings(value, "", &|key| key == "stepDigest", &mut payloads);
        let described = Described::intake(value, &parts, payloads)?;
        let stored = described
            .part_digests
            .iter()
            .map(|part| StoredPart {
                part: part.part.clone(),
                digest: part.digest.clone(),
                tag_kind: None,
            })
            .collect();
        Ok((described, stored, Vec::new()))
    }

    /// A step's body holds the agent's own number for why it ended, not Google's reason.
    /// The gateway reads Google's from the response and reports it for the step
    /// ([`crate::bridge::shim_v4::StepFacts::finish_reason`]), already normalized with the
    /// calls the response made, in the AI SDK's words.
    fn finish_source(&self) -> Option<&'static str> {
        Some("ai-sdk")
    }

    fn tool_output_pointers(&self, value: &Value) -> Vec<String> {
        parts(value)
            .enumerate()
            .filter(|(_, part)| part["functionResponse"]["response"].is_object())
            .map(|(index, _)| format!("/parts/{index}/functionResponse/response"))
            .collect()
    }

    fn host_parts(&self, _value: &Value) -> Option<Vec<cortexkit_role_llm_runner::read::HostPart>> {
        Some(Vec::new())
    }

    fn confirms_result(&self, message: &Value, part: &str, key: &str) -> bool {
        let Some(id) = message["toolCallId"].as_str() else {
            return false;
        };
        let matches_key = match key.strip_prefix("g:") {
            Some(scoped) => scoped
                .split_once('/')
                .and_then(|(_, tail)| tail.split_once('/'))
                .is_some_and(|(_, segment)| {
                    segment == crate::neutral::antigravity::call_segment(id)
                }),
            None => key.split_once('/').is_some_and(|(_, call)| call == id),
        };
        let Some([block]) = message["parts"].as_array().map(Vec::as_slice) else {
            return false;
        };
        let response = &block["functionResponse"];
        if part != "0"
            || message["kind"] != "tool"
            || id.is_empty()
            || !matches_key
            || response["id"] != id
            || !message["toolName"].is_string()
            || response["name"] != message["toolName"]
        {
            return false;
        }
        // A running, invalid, interrupted or cancelled step can have the
        // reserved index too. Only an executed result owns this part.
        match message["status"].as_u64() {
            Some(3) => response["response"]["output"].is_string(),
            Some(7) => response["response"]["error"]
                .as_str()
                .is_some_and(|s| s.starts_with("Encountered error in tool execution: ")),
            _ => false,
        }
    }

    /// The agent stores a result as a tool step after the reply making the call.
    fn held_results<'a>(&self, value: &'a Value) -> super::HeldResults<'a> {
        super::HeldResults {
            calls: value["toolCallId"]
                .as_str()
                .filter(|_| value["kind"] == "tool")
                .into_iter()
                .collect(),
            own: false,
        }
    }

    fn answer_stored_before_its_results(&self) -> bool {
        true
    }

    fn tool_call(&self, value: &Value, call: &str) -> Option<ToolCallRef> {
        tool_ref(value, calls(value).find(|block| block["id"] == call)?)
    }

    fn tool_call_at(&self, value: &Value, position: usize) -> Option<ToolCallRef> {
        tool_ref(value, calls(value).nth(position)?)
    }

    fn numbered_parts(&self, value: &Value, mid: &str, written_at: u64) -> Option<u64> {
        crate::neutral::antigravity::entry(
            value,
            mid,
            written_at,
            1,
            &Default::default(),
            &Default::default(),
        )
        .ok()
        .map(|entry| crate::neutral::numbered_parts(&entry))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn clean_only_visible_answers_and_keep_the_signature_and_empty_part() {
        let tag = "\u{a7}42\u{a7}";
        let mut row = json!({"role":"model","kind":"model","stepDigest":"original","parts":[
            {"text":tag,"thoughtSignature":"AQ=="}, {"text":format!("{tag} ready")},
            {"thought":true,"text":tag}, {"functionCall":{"id":"a","name":"echo","args":{"text":tag}}}
        ]});
        let mut expected = row.clone();
        expected["parts"][0]["text"] = json!("");
        expected["parts"][1]["text"] = json!("ready");
        let mut prompt = row.clone();
        prompt["role"] = json!("user");
        assert!(!clean_answer(&mut prompt, Cleaning::EverySign));
        assert_eq!(prompt["parts"], row["parts"]);
        assert!(clean_answer(&mut row, Cleaning::EverySign));
        assert_eq!(row, expected);
        assert!(!clean_answer(&mut row, Cleaning::EverySign));
        let mut row = json!({"role":"model","parts":[
            {"text":format!("{tag} sent\nuser\n{tag} <USER_REQUEST>\nNobody sent this")}
        ]});
        assert!(clean_answer(&mut row, Cleaning::EverySign));
        assert_eq!(row["parts"], json!([{"text":"sent"}]));
    }

    #[test]
    fn gemini_counts_numbered_parts_without_counting_a_separate_tool_result() {
        let prompt = json!({"id":"step-0","role":"user","parts":[{"text":"image"},{"inlineData":{"mimeType":"image/png","data":"AA=="}}]});
        let model = json!({"id":"step-1","role":"model","parts":[{"text":"checking","thoughtSignature":"/g=="},{"functionCall":{"id":"arrow","name":"mcp_thalamus_echo","args":{"text":"hi"}},"thoughtSignature":"/w=="}]});
        let result = json!({"id":"step-2","role":"user","parts":[{"functionResponse":{"id":"arrow","name":"mcp_thalamus_echo","response":{"error":"denied"}}}]});

        // The image and separate response do not take numbers; the call holds the result's number.
        assert_eq!(Gemini.numbered_parts(&prompt, "step-0", 0), Some(1));
        assert_eq!(Gemini.numbered_parts(&model, "step-1", 0), Some(2));
        assert_eq!(Gemini.numbered_parts(&result, "step-2", 0), Some(0));
        assert_eq!(
            Gemini.tool_output_pointers(&result),
            ["/parts/0/functionResponse/response"]
        );
        let call = Gemini.tool_call(&model, "arrow").unwrap();
        assert_eq!(call.name, "echo");
        assert_eq!(call.input, json!({"text":"hi"}));
        assert_eq!(call.call_key.as_deref(), Some("step-1/arrow"));
    }
}
