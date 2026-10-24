//! Source-derived projections (fixtures are not live captures).
//! OpenCode v1.18.35, 53d1eabb61e21162157817bf677da0a4ad3332e3:
//! packages/schema/src/v1/session.ts:102-116,240-325,453-485.
//! OpenCode v2.0.26, 9b4ec5714d481559990db0a816d5dec19541a814:
//! packages/schema/src/session-message.ts:125-236,283-293 and token-usage.ts:5-14.
use serde_json::Value;
use thalamus_harness::{read_surface::*, TurnOutcome};

pub(crate) fn usage(value: &Value) -> Option<Usage> {
    Some(Usage {
        input: value["input"].as_u64()?,
        // OpenCode stores reasoning separately from output; the read surface reports
        // total provider output, including those reasoning tokens exactly once.
        output: value["output"]
            .as_u64()?
            .saturating_add(value["reasoning"].as_u64().unwrap_or(0)),
        cache_read: value["cache"]["read"].as_u64(),
        cache_write: value["cache"]["write"].as_u64(),
    })
}
fn content_text(parts: &[Value]) -> String {
    parts
        .iter()
        .filter(|p| p["type"] == "text")
        .filter_map(|p| p["text"].as_str())
        .collect()
}
fn tool_status(state: &Value) -> Result<ToolStatus, ReadError> {
    match state["status"].as_str() {
        Some("pending" | "running" | "streaming") => Ok(ToolStatus::Pending),
        Some("completed") => Ok(ToolStatus::Completed),
        Some("error") => Ok(ToolStatus::Error),
        _ => Err(ReadError::TransportUnavailable),
    }
}
pub(crate) fn project(rows: &[Value], v2: bool) -> Result<Vec<(String, Entry)>, ReadError> {
    let mut entries = Vec::new();
    for row in rows {
        let info = if v2 { row } else { &row["info"] };
        let id = info["id"].as_str().ok_or(ReadError::TransportUnavailable)?;
        let role = if v2 { &info["type"] } else { &info["role"] };
        if v2 && (role == "user" || role == "synthetic" || role == "system") {
            push_text(
                &mut entries,
                id,
                Entry {
                    role: if role == "user" {
                        Role::Person
                    } else {
                        Role::Notice
                    },
                    text: info["text"]
                        .as_str()
                        .ok_or(ReadError::TransportUnavailable)?
                        .into(),
                    tool: None,
                    usage: None,
                },
            );
            continue;
        }
        if role != "assistant" && role != "user" {
            continue;
        }
        let parts = row[if v2 { "content" } else { "parts" }]
            .as_array()
            .ok_or(ReadError::TransportUnavailable)?;
        let mut pending_usage = if role == "assistant" {
            usage(&info["tokens"])
        } else {
            None
        };
        if !v2 && role == "assistant" {
            let step_entries: Vec<_> = parts
                .iter()
                .filter(|p| p["type"] == "step-finish")
                .filter_map(|p| usage(&p["tokens"]))
                .map(|u| Entry {
                    role: Role::Assistant,
                    text: String::new(),
                    tool: None,
                    usage: Some(u),
                })
                .collect();
            if !step_entries.is_empty() {
                pending_usage = total_usage(step_entries.iter());
            }
        }
        if role == "assistant" && !parts.iter().any(|p| p["type"] == "text") {
            push_text(
                &mut entries,
                id,
                Entry {
                    role: Role::Assistant,
                    text: String::new(),
                    tool: None,
                    usage: pending_usage.take(),
                },
            );
        }
        for (index, part) in parts.iter().enumerate() {
            let part_id = format!("{id}:{index}");
            if part["type"] == "text" {
                push_text(
                    &mut entries,
                    &part_id,
                    Entry {
                        role: if role == "assistant" {
                            Role::Assistant
                        } else if part["synthetic"] == true {
                            Role::Notice
                        } else {
                            Role::Person
                        },
                        text: part["text"]
                            .as_str()
                            .ok_or(ReadError::TransportUnavailable)?
                            .into(),
                        tool: None,
                        usage: pending_usage.take(),
                    },
                );
            } else if part["type"] == "tool" {
                let state = &part["state"];
                let status = tool_status(state)?;
                let text = if v2 {
                    if let Some(content) = state["content"].as_array() {
                        content_text(content)
                    } else {
                        state["error"]["message"]
                            .as_str()
                            .unwrap_or_default()
                            .into()
                    }
                } else {
                    state["output"]
                        .as_str()
                        .or_else(|| state["error"].as_str())
                        .unwrap_or_default()
                        .into()
                };
                let arguments = state[RAW_INPUT]
                    .as_str()
                    .ok_or(ReadError::TransportUnavailable)?;
                let tool = Tool::new(
                    part[if v2 { "name" } else { "tool" }]
                        .as_str()
                        .ok_or(ReadError::TransportUnavailable)?
                        .into(),
                    status,
                    arguments,
                );
                push_text(
                    &mut entries,
                    &part_id,
                    Entry {
                        role: Role::Tool,
                        text,
                        tool: Some(tool),
                        usage: None,
                    },
                );
            }
        }
    }
    Ok(entries)
}

pub(crate) fn finished(rows: &[Value], v2: bool) -> (Option<LastTurn>, Option<String>) {
    if v2 {
        let Some(end) = rows.iter().rposition(|r| r["type"] == "idle") else {
            return (None, None);
        };
        let start = rows[..end]
            .iter()
            .rposition(|r| r["type"] == "idle")
            .map_or(0, |i| i + 1);
        let turn = rows[end]["time"]["created"]
            .as_u64()
            .map(|ended_at_ms| LastTurn {
                outcome: match rows[end]["outcome"].as_str() {
                    Some("succeeded") => TurnOutcome::Succeeded,
                    Some("interrupted") => TurnOutcome::Interrupted,
                    _ => TurnOutcome::Failed,
                },
                ended_at_ms,
            });
        let result = rows[start..end]
            .iter()
            .rev()
            .find(|r| r["type"] == "assistant" && r["time"]["completed"].is_number())
            .and_then(|r| r["content"].as_array())
            .map(|p| content_text(p));
        (turn, result)
    } else {
        let terminal = rows.iter().rev().find(|r| {
            r["info"]["role"] == "assistant"
                && r["info"]["summary"] != true
                && r["info"]["time"]["completed"].is_number()
                && (r["info"]["finish"] == "stop" || r["info"].get("error").is_some())
        });
        let Some(row) = terminal else {
            return (None, None);
        };
        let info = &row["info"];
        let outcome = if let Some(error) = info.get("error") {
            if error["name"] == "MessageAbortedError" {
                TurnOutcome::Interrupted
            } else {
                TurnOutcome::Failed
            }
        } else {
            TurnOutcome::Succeeded
        };
        (
            info["time"]["completed"]
                .as_u64()
                .map(|ended_at_ms| LastTurn {
                    outcome,
                    ended_at_ms,
                }),
            row["parts"].as_array().map(|parts| content_text(parts)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Minimal source-shaped fixtures; the source/revision and each field are cited above.
    const V1: &str = r#"[
      {"info":{"id":"u","role":"user"},"parts":[{"type":"text","text":"hi"}]},
      {"info":{"id":"a","role":"assistant","finish":"stop","time":{"created":1,"completed":2}},"parts":[{"type":"text","text":"done\n"},{"type":"step-finish","tokens":{"input":7,"output":3,"cache":{"read":0,"write":1}}},{"type":"tool","tool":"bash","state":{"status":"completed","input":{ "z":1, "a":2 },"output":"ok"}}]},
      {"info":{"id":"summary","role":"assistant","summary":true,"finish":"stop","time":{"created":2,"completed":3}},"parts":[{"type":"text","text":"internal compacted summary"}]},
      {"info":{"id":"partial","role":"assistant","time":{"created":3}},"parts":[{"type":"text","text":"streaming"}]}
    ]"#;
    const V2: &str = r#"[
      {"id":"u","type":"user","text":"hi","time":{"created":1}},
      {"id":"a","type":"assistant","time":{"created":2,"completed":3},"tokens":{"input":7,"output":3,"cache":{"read":0,"write":1}},"content":[{"type":"text","text":"done\n"},{"type":"tool","id":"c","name":"bash","state":{"status":"completed","input":{ "z":1, "a":2 },"content":[{"type":"text","text":"ok"}]}}]},
      {"id":"end","type":"idle","time":{"created":4},"outcome":"succeeded"},
      {"id":"partial","type":"assistant","time":{"created":5},"content":[{"type":"text","text":"streaming"}]}
    ]"#;
    #[test]
    fn opencode1_projects_host_parts_and_step_usage() {
        check(V1, false);
    }
    #[test]
    fn opencode2_projects_host_content_and_usage() {
        check(V2, true);
    }
    fn check(raw: &str, v2: bool) {
        let value = decode_host_history(raw.as_bytes()).unwrap();
        let rows = value.as_array().unwrap();
        let entries = project(rows, v2).unwrap();
        assert_eq!(entries[1].1.text, "done\n");
        assert_eq!(entries[1].1.usage.as_ref().unwrap().input, 7);
        assert_eq!(entries[1].1.usage.as_ref().unwrap().cache_read, Some(0));
        assert_eq!(
            entries[2].1.tool.as_ref().unwrap().arguments,
            "{ \"z\":1, \"a\":2 }"
        );
        assert_eq!(
            entries[2].1.tool.as_ref().unwrap().arguments_source,
            "host_history"
        );
        assert_eq!(entries[2].1.text, "ok");
        assert!(entries.last().unwrap().1.usage.is_none());
    }
    #[test]
    fn output_includes_reasoning_once_on_each_history_surface() {
        // Without step-finish parts, usage comes from the assistant's own tokens.
        for (raw, v2) in [(V1, false), (V2, true)] {
            for (reasoning, expected) in [(None, 9), (Some(4), 13)] {
                let mut rows = decode_host_history(raw.as_bytes())
                    .unwrap()
                    .as_array()
                    .unwrap()
                    .clone();
                let mut tokens = serde_json::json!({"input": 7, "output": 9});
                if let Some(reasoning) = reasoning {
                    tokens["reasoning"] = serde_json::json!(reasoning);
                }
                if v2 {
                    rows[1]["tokens"] = tokens;
                } else {
                    rows[1]["info"]["tokens"] = tokens;
                    rows[1]["parts"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|part| part["type"] != "step-finish");
                }
                let entries = project(&rows, v2).unwrap();
                assert_eq!(
                    total_usage(entries.iter().map(|(_, entry)| entry))
                        .unwrap()
                        .output,
                    expected
                );
            }
        }

        // Step parts supersede the assistant aggregate and each contributes once.
        let mut rows = decode_host_history(V1.as_bytes())
            .unwrap()
            .as_array()
            .unwrap()
            .clone();
        rows[1]["info"]["tokens"] = serde_json::json!({"input": 14, "output": 7, "reasoning": 6});
        rows[1]["parts"].as_array_mut().unwrap().extend([
            serde_json::json!({"type": "step-finish", "tokens": {"input": 2, "output": 1, "reasoning": 2}}),
            serde_json::json!({"type": "step-finish", "tokens": {"input": 5, "output": 3, "reasoning": 4}}),
        ]);
        let entries = project(&rows, false).unwrap();
        assert_eq!(
            total_usage(entries.iter().map(|(_, entry)| entry))
                .unwrap()
                .output,
            13
        );
    }
    #[test]
    fn streaming_partial_is_not_result_text() {
        for (raw, v2) in [(V1, false), (V2, true)] {
            let rows = decode_host_history(raw.as_bytes()).unwrap();
            assert_eq!(
                finished(rows.as_array().unwrap(), v2).0.unwrap().outcome,
                TurnOutcome::Succeeded
            );
            assert_eq!(
                finished(rows.as_array().unwrap(), v2).1.as_deref(),
                Some("done\n")
            );
            let partial = rows.as_array().unwrap().last().unwrap().clone();
            assert_eq!(finished(&[partial], v2), (None, None));
        }
    }
}
