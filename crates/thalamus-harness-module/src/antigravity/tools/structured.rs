use super::{history, Journal, SubmitOrder, MCP_PREFIX, SUBMIT_RESULT_TOOL};
use crate::runner::{
    store::entry_codec::{CallState, StoredCall},
    structured::{JournalSubmit, SubmitStep, SKIPPED},
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn parts(row: &Value) -> impl Iterator<Item = &Value> {
    row["parts"].as_array().into_iter().flatten()
}

pub(super) fn calls(row: &Value) -> impl Iterator<Item = &Value> {
    parts(row).filter_map(|part| part.get("functionCall"))
}

/// The place of the call `id` among the parts of the reply `model`.
pub(super) fn place(model: &Value, id: &str) -> Option<u32> {
    let at = parts(model).position(|part| part["functionCall"]["id"] == id)?;
    u32::try_from(at).ok()
}

fn is_submit(name: &Value) -> bool {
    name.as_str().and_then(|name| name.strip_prefix(MCP_PREFIX)) == Some(SUBMIT_RESULT_TOOL)
}

fn input(call: &Value) -> Option<Value> {
    let mut args = call["args"].as_object()?.clone();
    if call["name"].as_str()?.starts_with(MCP_PREFIX) {
        args.remove("toolSummary");
    }
    Some(Value::Object(args))
}

pub(super) fn order(model: &Value, id: &str) -> Option<SubmitOrder> {
    let mut after = false;
    for call in calls(model) {
        let submit = is_submit(&call["name"]);
        if call["id"] == id {
            return Some(match (after, submit) {
                (true, _) => SubmitOrder::After,
                (false, true) => SubmitOrder::Counted,
                (false, false) => SubmitOrder::Before,
            });
        }
        after |= submit;
    }
    None
}

/// A follow-up planner request carries the result most recently returned by the tool server.
/// Gemini omits native call IDs in the request, so the caller also checks the live lane's submit.
pub(in crate::antigravity) fn carries_submit_result(request: &Value) -> bool {
    let Some(contents) = request["contents"].as_array() else {
        return false;
    };
    let [.., model, results] = contents.as_slice() else {
        return false;
    };
    model["role"] == "model"
        && results["role"] == "user"
        && calls(model).any(|call| is_submit(&call["name"]))
        && parts(results).any(|part| is_submit(&part["functionResponse"]["name"]))
}

/// The result rows follow the model row, one row per tool. Only the last result of a
/// complete group can end the run. The same evidence is available when a session resumes.
pub(in crate::antigravity) fn stored_submit(
    journal: &Journal,
    native: uuid::Uuid,
    idx: i64,
    body: &Value,
) -> Result<Option<SubmitStep>, String> {
    let Some((id, answer)) = response(body) else {
        return Ok(None);
    };
    let mut results = HashMap::from([(id.to_owned(), answer.clone())]);
    let mut before = idx;
    loop {
        let rows = journal.before(before, -1)?;
        if rows.is_empty() {
            return Ok(None);
        }
        for (at, row) in rows {
            before = at;
            match row["kind"].as_str() {
                Some("prompt") => return Ok(None),
                Some("model") => {
                    return Ok(finished_group(&native.to_string(), &row, id, &results))
                }
                Some("tool") => {
                    let Some((call, answer)) = response(&row) else {
                        return Ok(None);
                    };
                    if results.insert(call.to_owned(), answer.clone()).is_some() {
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }
    }
}

fn response(row: &Value) -> Option<(&str, &Value)> {
    if row["kind"] != "tool" || !matches!(row["status"].as_u64(), Some(3 | 4)) {
        return None;
    }
    let response = parts(row).next()?.get("functionResponse")?;
    Some((response["id"].as_str()?, response))
}

/// A pre-MCP validation failure is not an executed submit. The model can retry it;
/// at turn end the runner uses the last journal refusal if no submit was accepted.
pub(in crate::antigravity) fn refused_submits(
    journal: &Journal,
    start: i64,
) -> Result<Vec<JournalSubmit>, String> {
    let mut attempts = Vec::new();
    let mut pending = None;
    let mut after = start;
    loop {
        let rows = journal.page(after)?;
        if rows.is_empty() {
            return Ok(attempts);
        }
        for (idx, row) in rows {
            after = idx;
            match row["kind"].as_str() {
                Some("prompt") => return Ok(attempts),
                Some("model") => {
                    pending = calls(&row)
                        .enumerate()
                        .find(|(_, call)| is_submit(&call["name"]))
                        .and_then(|(position, call)| {
                            Some((
                                call["id"].as_str()?.to_owned(),
                                JournalSubmit {
                                    mid: history::mid(idx),
                                    position,
                                    input: input(call)?,
                                    skipped: Vec::new(),
                                    tool_error: None,
                                    omit_abort: None,
                                },
                            ))
                        });
                }
                Some("tool") => {
                    let Some((id, answer)) = response(&row) else {
                        continue;
                    };
                    if pending.as_ref().is_none_or(|(call_id, _)| call_id != id)
                        || !is_submit(&answer["name"])
                    {
                        continue;
                    }
                    let Some((_, mut attempt)) = pending.take() else {
                        continue;
                    };
                    if let Some(error) = answer["response"]["error"].as_str().filter(|error| {
                        error
                            .starts_with("Encountered error in tool validation: invalid arguments:")
                    }) {
                        attempt.tool_error = Some(error.into());
                        attempts.push(attempt);
                    }
                }
                _ => {}
            }
        }
    }
}

fn finished_group(
    native: &str,
    model: &Value,
    tip: &str,
    results: &HashMap<String, Value>,
) -> Option<SubmitStep> {
    if model["status"] != 3 || !model["finishedAt"].is_u64() {
        return None;
    }
    let mid = model["id"].as_str()?;
    let mut counted = false;
    let mut includes_tip = false;
    let calls = calls(model)
        .map(|call| {
            let id = call["id"].as_str()?;
            includes_tip |= id == tip;
            let native_name = call["name"].as_str()?;
            let name = native_name.strip_prefix(MCP_PREFIX).unwrap_or(native_name);
            let answer = results.get(id)?;
            if answer["name"] != native_name {
                return None;
            }
            let response = &answer["response"];
            let input = input(call)?;
            let (state, result) = if response["output"] == SKIPPED
                || response["error"].as_str().is_some_and(|error| {
                    error == SKIPPED
                        || error.strip_prefix("Encountered error in tool execution: ")
                            == Some(SKIPPED)
                }) {
                (CallState::NotExecuted, json!({"message":SKIPPED}))
            } else if response["error"].is_string() {
                (CallState::Failed, response.clone())
            } else if response["output"].is_string() {
                (CallState::Completed, response.clone())
            } else {
                return None;
            };
            if !counted && is_submit(&call["name"]) {
                if state != CallState::Completed {
                    return None;
                }
                counted = true;
            }
            Some(StoredCall {
                tool_call_id: id.into(),
                name: name.into(),
                input,
                state,
                result: Some(result),
                call_key: Some(super::call_key(native, mid, id)),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    (counted && includes_tip && calls.len() == results.len()).then(|| SubmitStep {
        mid: mid.into(),
        calls,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn antigravity_submit_uses_the_first_call_and_waits_for_its_siblings() {
        let model = json!({"id":"step-2","status":3,"finishedAt":1,"parts":[
            {"functionCall":{"id":"a","name":"mcp_thalamus_echo","args":{"text":"hi"}}},
            {"functionCall":{"id":"b","name":"mcp_thalamus_submit_result","args":{"n":42,"toolSummary":"Submit"}}},
            {"functionCall":{"id":"c","name":"mcp_thalamus_submit_result","args":{"n":99}}}
        ]});
        assert_eq!(order(&model, "a"), Some(SubmitOrder::Before));
        assert_eq!(order(&model, "b"), Some(SubmitOrder::Counted));
        assert_eq!(order(&model, "c"), Some(SubmitOrder::After));

        let mut results = HashMap::from([
            (
                "a".into(),
                json!({"name":"mcp_thalamus_echo","response":{"output":"hi"}}),
            ),
            (
                "b".into(),
                json!({"name":"mcp_thalamus_submit_result","response":{"output":"accepted"}}),
            ),
        ]);
        assert!(finished_group("native", &model, "b", &results).is_none());
        results.insert("c".into(), json!({"name":"mcp_thalamus_submit_result","response":{"error":"Encountered error in tool execution: skipped_after_submit"}}));
        let step = finished_group("native", &model, "c", &results).unwrap();
        assert_eq!(step.mid, "step-2");
        assert_eq!(step.calls[1].input, json!({"n":42}));
        assert_eq!(step.calls[1].call_key.as_deref(), Some("g:native/step-2/b"));
        assert_eq!(step.calls[2].state, CallState::NotExecuted);
        assert_eq!(
            step.calls[2].result,
            Some(json!({"message":"skipped_after_submit"}))
        );

        results.get_mut("b").unwrap()["response"] = json!({"error":"tool could not run"});
        assert!(finished_group("native", &model, "c", &results).is_none());
    }
}
