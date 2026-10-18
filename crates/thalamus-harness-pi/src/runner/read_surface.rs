//! Pi 1.3.0 journal projection, not the model-visible context rebuilt by Pi.
//! Shapes: pi-coding-agent 1.3.0 dist/core/session-manager.d.ts (SessionEntry),
//! pi-ai 1.3.0 dist/types.d.ts (AssistantMessage, ToolCall, ToolResultMessage, Usage).
use super::*;
use thalamus_harness::read_surface::{self as surface, *};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct Finished {
    pub start: Option<String>,
    pub end: Option<String>,
    pub turn: LastTurn,
}

fn active_entries(data: &Value) -> Result<Vec<&Value>, ReadError> {
    let entries = data["entries"]
        .as_array()
        .ok_or(ReadError::TransportUnavailable)?;
    let by_id: BTreeMap<_, _> = entries
        .iter()
        .filter_map(|e| e["id"].as_str().map(|id| (id, e)))
        .collect();
    let mut seen = BTreeSet::new();
    let mut at = data["leafId"].as_str();
    let mut active = Vec::new();
    while let Some(id) = at {
        if !seen.insert(id) {
            return Err(ReadError::TransportUnavailable);
        }
        let entry = by_id.get(id).ok_or(ReadError::TransportUnavailable)?;
        active.push(*entry);
        at = entry["parentId"].as_str();
    }
    active.reverse();
    Ok(active)
}
fn text(content: &Value) -> String {
    match content {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter(|p| p["type"] == "text")
            .filter_map(|p| p["text"].as_str())
            .collect(),
        _ => String::new(),
    }
}
fn usage(message: &Value) -> Option<Usage> {
    let u = message.get("usage")?;
    Some(Usage {
        input: u["input"].as_u64()?,
        output: u["output"].as_u64()?,
        cache_read: u["cacheRead"].as_u64(),
        cache_write: u["cacheWrite"].as_u64(),
    })
}
fn project(data: &Value) -> Result<Vec<(String, Entry)>, ReadError> {
    let entries = active_entries(data)?;
    let mut calls = BTreeMap::new();
    let mut rows = Vec::new();
    for entry in entries {
        let id = entry["id"]
            .as_str()
            .ok_or(ReadError::TransportUnavailable)?;
        let message = &entry["message"];
        let role = match (entry["type"].as_str(), message["role"].as_str()) {
            (Some("custom_message"), _) => Role::Notice,
            (Some("message"), Some("user")) => Role::Person,
            (Some("message"), Some("assistant")) => Role::Assistant,
            (Some("message"), Some("toolResult")) => Role::Tool,
            _ => continue,
        };
        if role == Role::Tool {
            let call = calls
                .get(message["toolCallId"].as_str().unwrap_or_default())
                .cloned()
                .ok_or(ReadError::TransportUnavailable)?;
            let mut tool: Tool = call;
            tool.status = if message["isError"] == true {
                ToolStatus::Error
            } else {
                ToolStatus::Completed
            };
            push_text(
                &mut rows,
                id,
                Entry {
                    role,
                    text: text(&message["content"]),
                    tool: Some(tool),
                    usage: None,
                },
            );
            continue;
        }
        let content = if role == Role::Notice {
            &entry["content"]
        } else {
            &message["content"]
        };
        push_text(
            &mut rows,
            id,
            Entry {
                usage: (role == Role::Assistant).then(|| usage(message)).flatten(),
                role: role.clone(),
                text: text(content),
                tool: None,
            },
        );
        if role == Role::Assistant {
            if let Some(parts) = content.as_array() {
                for (index, call) in parts
                    .iter()
                    .enumerate()
                    .filter(|(_, p)| p["type"] == "toolCall")
                {
                    let tool = Tool::new(
                        call["name"]
                            .as_str()
                            .ok_or(ReadError::TransportUnavailable)?
                            .into(),
                        ToolStatus::Pending,
                        call[RAW_ARGUMENTS]
                            .as_str()
                            .ok_or(ReadError::TransportUnavailable)?,
                    );
                    calls.insert(
                        call["id"]
                            .as_str()
                            .ok_or(ReadError::TransportUnavailable)?
                            .to_owned(),
                        tool.clone(),
                    );
                    push_text(
                        &mut rows,
                        &format!("{id}:call:{index}"),
                        Entry {
                            role: Role::Tool,
                            text: String::new(),
                            tool: Some(tool),
                            usage: None,
                        },
                    );
                }
            }
        }
    }
    Ok(rows)
}
fn result_text(data: &Value, finished: Option<&Finished>) -> Result<Option<String>, ReadError> {
    let Some(finished) = finished else {
        return Ok(None);
    };
    let entries = active_entries(data)?;
    let start = match &finished.start {
        Some(id) => entries.iter().position(|e| e["id"] == *id).map(|i| i + 1),
        None => Some(0),
    };
    let end = finished
        .end
        .as_ref()
        .and_then(|id| entries.iter().position(|e| e["id"] == *id));
    let (Some(start), Some(end)) = (start, end) else {
        return Ok(None);
    };
    if start > end {
        return Ok(None);
    }
    Ok(entries[start..=end]
        .iter()
        .rev()
        .find(|e| e["message"]["role"] == "assistant")
        .map(|e| text(&e["message"]["content"])))
}
impl Runner {
    async fn history_data(&self, state: &Session) -> Result<Value, ReadError> {
        if state.gone {
            return Err(ReadError::SessionGone);
        }
        let reply = self
            .call(state, &Command::GetEntries { since: None })
            .await
            .map_err(|_| ReadError::TransportUnavailable)?;
        if !reply.success {
            return Err(ReadError::TransportUnavailable);
        }
        Ok(reply.data)
    }
    pub(super) async fn public_read(
        &self,
        handle: &SessionHandle,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<Page, ReadError> {
        let state = self
            .locked(handle)
            .await
            .map_err(|_| ReadError::NotAdmitted)?;
        let data = self.history_data(&state).await?;
        surface::page(&handle.native_id.0, &project(&data)?, cursor, limit)
    }
    pub(super) async fn public_status(&self, handle: &SessionHandle) -> Result<Status, ReadError> {
        let state = self
            .locked(handle)
            .await
            .map_err(|_| ReadError::NotAdmitted)?;
        let data = self.history_data(&state).await?;
        let rows = project(&data)?;
        Ok(Status {
            state: if state.closed {
                State::Closed
            } else if state.checkpoint.turn_open {
                State::Busy
            } else {
                State::Idle
            },
            ended_reason: None,
            last_turn: state.checkpoint.finished.as_ref().map(|f| f.turn.clone()),
            usage_total: total_usage(rows.iter().map(|(_, e)| e)),
            todos: None,
            result_text: result_text(&data, state.checkpoint.finished.as_ref())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Source-shaped journal, not a live capture. Field provenance is in the module header.
    const HISTORY: &str = r#"{"leafId":"partial","entries":[
      {"id":"u","parentId":null,"type":"message","message":{"role":"user","content":"hi"}},
      {"id":"a","parentId":"u","type":"message","message":{"role":"assistant","content":[{"type":"text","text":"checking"},{"type":"toolCall","id":"c","name":"bash","arguments":{ "z":1, "a":2 }}],"usage":{"input":11,"output":2,"cacheRead":0}}},
      {"id":"t","parentId":"a","type":"message","message":{"role":"toolResult","toolCallId":"c","toolName":"bash","content":[{"type":"text","text":"ok\n"}],"isError":false}},
      {"id":"f","parentId":"t","type":"message","message":{"role":"assistant","content":[{"type":"text","text":"done"}],"stopReason":"stop"}},
      {"id":"partial","parentId":"f","type":"message","message":{"role":"assistant","content":[{"type":"text","text":"streaming"}]}}
    ]}"#;
    #[test]
    fn journal_projects_assistant_tools_and_optional_usage() {
        let data = decode_host_history(HISTORY.as_bytes()).unwrap();
        let rows = project(&data).unwrap();
        assert_eq!(rows[1].1.text, "checking");
        assert_eq!(rows[1].1.usage.as_ref().unwrap().cache_read, Some(0));
        assert_eq!(
            rows[2].1.tool.as_ref().unwrap().arguments,
            "{ \"z\":1, \"a\":2 }"
        );
        assert_eq!(rows[3].1.text, "ok\n");
        assert_eq!(
            rows[3].1.tool.as_ref().unwrap().status,
            ToolStatus::Completed
        );
        assert!(rows[4].1.usage.is_none());
    }
    #[test]
    fn streaming_partial_is_never_finished_result() {
        let data = decode_host_history(HISTORY.as_bytes()).unwrap();
        let finished = Finished {
            start: Some("u".into()),
            end: Some("f".into()),
            turn: LastTurn {
                outcome: TurnOutcome::Succeeded,
                ended_at_ms: 42,
            },
        };
        assert_eq!(
            result_text(&data, Some(&finished)).unwrap(),
            Some("done".into())
        );
        assert_eq!(result_text(&data, None).unwrap(), None);
    }
}
