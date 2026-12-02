//! Pi writes the assistant reply before starting any of the reply's tools.
use crate::runner::store::harness_content::ContentLocator;
use crate::runner::structured::JournalSubmit;
use cortexkit_role_llm_runner::structured_output::{SkippedSibling, SUBMIT_RESULT_TOOL};
use serde_json::Value;
use thalamus_harness_pi::content::{Found, Journal};

pub(crate) fn tool_position(
    mid: &str,
    call: &str,
    row: &Value,
) -> Option<crate::runner::host::ToolPosition> {
    use crate::runner::{
        call_identity::pi_calls,
        host::{ModelToolCall, ToolPosition},
    };

    if row["message"]["role"] != "assistant" {
        return None;
    }
    ToolPosition::find(
        mid,
        call,
        pi_calls(row)
            .map(|block| ModelToolCall {
                id: block["id"].as_str().unwrap_or_default().to_owned(),
                name: block["name"].as_str().unwrap_or_default().to_owned(),
                arguments: block["arguments"].clone(),
                refused: false,
            })
            .collect(),
    )
}

#[test]
fn pi_provider_step_includes_only_eligible_siblings() {
    use crate::native_tools::step::tests::{arguments, assert_sibling_step, CALLS};
    use serde_json::json;

    let mid = "284ba0cb";
    let mut content = vec![json!({"type":"text","text":"Checking"})];
    content.extend(CALLS.iter().map(
        |(id, name)| json!({"type":"toolCall","id":id,"name":name,"arguments":arguments(id)}),
    ));
    let entry = json!({"id":mid,"type":"message","message":{"role":"assistant","content":content}});
    assert_sibling_step(tool_position(mid, "later", &entry).unwrap());
}

pub(super) fn key<'a>(session: &str, value: &'a Value) -> Option<(&'a str, &'a str)> {
    let key = value["call_key"].as_str()?;
    let (native, rest) = key.split_once('/')?;
    let (mid, id) = rest.split_once('/')?;
    (native == session && !mid.is_empty() && !id.is_empty() && value["call_id"] == id)
        .then_some((key, mid))
}

fn calls(entry: &Value) -> impl Iterator<Item = (usize, &Value)> {
    entry["message"]["content"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, block)| block["type"] == "toolCall")
}

fn boundary(entry: &Value) -> Option<(usize, &Value)> {
    calls(entry).find(|(_, call)| call["name"] == SUBMIT_RESULT_TOOL)
}

/// The counted submit on the reply [`order`] already matched to the requested call.
pub(super) fn submit_arguments<'a>(path: &'a [Found], mid: &str) -> Option<&'a Value> {
    let reply = path.iter().find(|row| row.entry["id"] == mid)?;
    boundary(&reply.entry)?.1.get("arguments")
}

pub(crate) fn empty_abort(entry: &Value) -> bool {
    let message = &entry["message"];
    message["role"] == "assistant"
        && message["stopReason"] == "aborted"
        && message["content"].as_array().is_some_and(Vec::is_empty)
}

pub(super) enum Order<'a> {
    Before,
    Counted(usize, &'a Value),
    After,
}

/// The active path must contain exactly one matching reply and that reply must
/// name the call exactly once. Never fall back to the model's reusable call id.
pub(super) fn order<'a>(path: &'a [Found], mid: &str, id: &str, tool: &str) -> Option<Order<'a>> {
    let mut rows = path.iter().filter(|row| row.entry["id"] == mid);
    let row = rows.next()?;
    if rows.next().is_some() || row.entry["message"]["role"] != "assistant" {
        return None;
    }
    let mut matching = calls(&row.entry).filter(|(_, call)| call["id"] == id);
    let (position, call) = matching.next()?;
    if matching.next().is_some() || call["name"] != tool {
        return None;
    }
    Some(match boundary(&row.entry) {
        Some((boundary, _)) if position > boundary => Order::After,
        Some((boundary, _)) if position == boundary => Order::Counted(position, &call["arguments"]),
        _ => Order::Before,
    })
}

pub(super) async fn attempts(
    content: Option<&ContentLocator>,
    start: &str,
) -> Result<Vec<JournalSubmit>, crate::Error> {
    let Some(ContentLocator::Pi { file, session }) = content else {
        return Ok(Vec::new());
    };
    let (file, session, start) = (file.clone(), session.clone(), start.to_owned());
    let path =
        tokio::task::spawn_blocking(move || Journal::new(&file, &session).path_after(Some(&start)))
            .await??;
    Ok(scan(path.as_deref().unwrap_or_default()))
}

fn scan(path: &[Found]) -> Vec<JournalSubmit> {
    let rows: Vec<_> = path
        .iter()
        .map(|row| &row.entry)
        .filter(|entry| {
            matches!(
                entry["type"].as_str(),
                Some("message" | "custom_message" | "branch_summary")
            )
        })
        .collect();
    let mut attempts = Vec::new();
    for (i, entry) in rows.iter().enumerate() {
        if entry["message"]["role"] != "assistant" {
            continue;
        }
        let Some(mid) = entry["id"].as_str() else {
            continue;
        };
        let Some((position, submit)) = boundary(entry) else {
            continue;
        };
        let mut following = rows[i + 1..].iter().copied().peekable();
        let mut tool_error = None;
        let mut saw_submit_result = false;
        let mut only_siblings = true;
        let mut skipped_before = std::collections::BTreeSet::new();
        while following
            .peek()
            .is_some_and(|row| row["message"]["role"] == "toolResult")
        {
            let result = following.next().expect("peeked");
            let message = &result["message"];
            if !calls(entry).any(|(_, call)| call["id"] == message["toolCallId"]) {
                only_siblings = false;
            }
            if message["toolCallId"] == submit["id"] {
                saw_submit_result = true;
                if message["isError"] == true {
                    let text = message["content"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|block| block["type"] == "text")
                        .filter_map(|block| block["text"].as_str())
                        .collect::<Vec<_>>()
                        .join("\n");
                    tool_error = (!text.is_empty()).then_some(text);
                }
            } else if message["isError"] == true
                && message["content"]
                    == serde_json::json!([
                        {"type":"text", "text":"skipped_after_submit"}
                    ])
            {
                // A capped step can refuse even a call emitted before a valid submit.
                if let Some(id) = message["toolCallId"].as_str() {
                    skipped_before.insert(id);
                }
            }
        }
        let omit_abort = following
            .next()
            .filter(|row| saw_submit_result && only_siblings && empty_abort(row))
            .and_then(|row| row["id"].as_str())
            .map(str::to_owned);
        let skipped = calls(entry)
            .filter(|(at, call)| {
                *at > position
                    || call["id"]
                        .as_str()
                        .is_some_and(|id| skipped_before.contains(id))
            })
            .filter_map(|(_, call)| {
                Some(SkippedSibling::new(
                    call["id"].as_str()?,
                    call["name"].as_str()?,
                ))
            })
            .collect();
        attempts.push(JournalSubmit {
            mid: mid.to_owned(),
            position,
            input: submit["arguments"].clone(),
            skipped,
            tool_error,
            omit_abort,
        });
    }
    attempts
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn reply(mid: &str, ids: &[(&str, &str)]) -> Found {
        let calls: Vec<_> = ids
            .iter()
            .map(|(id, name)| json!({"type":"toolCall","id":id,"name":name,"arguments":{}}))
            .collect();
        Found {
            entry: json!({"type":"message","id":mid,"message":{"role":"assistant","content": calls}}),
            last_edit: None,
        }
    }

    #[test]
    fn pi_submit_order_refuses_a_duplicate_row_or_call_position() {
        let entries = [reply(
            "row",
            &[("reused", "bash"), ("reused", "submit_result")],
        )];
        assert!(order(&entries, "row", "reused", "bash").is_none());
        let entries = [
            reply("row", &[("one", "bash")]),
            reply("row", &[("other", "submit_result")]),
        ];
        assert!(order(&entries, "row", "one", "bash").is_none());
        let entries = [reply(
            "row",
            &[
                ("before", "bash"),
                ("boundary", "submit_result"),
                ("after", "submit_result"),
            ],
        )];
        assert!(matches!(
            order(&entries, "row", "before", "bash"),
            Some(Order::Before)
        ));
        assert!(matches!(
            order(&entries, "row", "boundary", "submit_result"),
            Some(Order::Counted(1, _))
        ));
        assert!(matches!(
            order(&entries, "row", "after", "submit_result"),
            Some(Order::After)
        ));
    }
}
