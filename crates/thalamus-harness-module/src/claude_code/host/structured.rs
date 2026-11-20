use super::*;
use crate::runner::{
    store::entry_codec::{CallState, StoredCall},
    structured::{SubmitOrder, SubmitStep, SKIPPED},
};
use cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;

#[derive(Debug, Default)]
pub(super) struct StreamOrder {
    pub(super) active: bool,
    replies: HashMap<String, Vec<(String, bool)>>,
    accepted: Option<(String, String)>,
    interrupt_sent: bool,
}

impl StreamOrder {
    pub(super) fn saw_block(&mut self, message: &str, call: &str, name: &str) {
        if self.active {
            self.replies.entry(message.to_owned()).or_default().push((
                call.to_owned(),
                crate::claude_code::tool_names::model_name(name).unwrap_or(name)
                    == SUBMIT_RESULT_TOOL,
            ));
        }
    }

    fn order_of(&self, message: &str, call: &str) -> Option<SubmitOrder> {
        let calls = self.replies.get(message)?;
        let position = calls.iter().position(|(id, _)| id == call)?;
        Some(match calls.iter().position(|(_, submit)| *submit) {
            Some(submit) if position == submit => SubmitOrder::Counted,
            Some(submit) if position > submit => SubmitOrder::After,
            _ => SubmitOrder::Before,
        })
    }
}

impl SessionKeys {
    pub(super) fn order_of(&self, key: &str) -> Option<SubmitOrder> {
        let (message, call) = key.split_once('/')?;
        let session = self.session.upgrade()?;
        let steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
        steps.structured.order_of(message, call)
    }

    pub(super) fn counted_submit(&self, key: &str) {
        if let (Some((message, call)), Some(session)) =
            (key.split_once('/'), self.session.upgrade())
        {
            let mut steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
            if steps.structured.order_of(message, call) == Some(SubmitOrder::Counted) {
                steps.structured.accepted = Some((message.to_owned(), call.to_owned()));
            }
        }
    }
}

impl ClaudeCodeHost {
    pub(super) async fn committed_submit_ids(
        &self,
        reference: &str,
        ids: &[&str],
    ) -> std::collections::BTreeSet<String> {
        let (Some(runner), Some(session)) = (self.runner(), self.by_reference(reference)) else {
            return Default::default();
        };
        let mut journal = session.journal.lock().await;
        if journal.refresh().is_err() {
            return Default::default();
        }
        ids.iter()
            .filter_map(|id| {
                let holders = journal.tool_use_holders(id);
                let [mid] = holders.as_slice() else {
                    return None;
                };
                runner
                    .is_committed_submit(reference, mid, id)
                    .then(|| (*id).to_owned())
            })
            .collect()
    }

    pub(super) fn observe_submit_surface(
        &self,
        runner: &Runner,
        session: &Session,
        tools: &[Value],
    ) {
        if tools.iter().any(|tool| tool["name"] == SUBMIT_RESULT_TOOL)
            && matches!(
                runner.structured_submit_active(&session.reference),
                Ok(true)
            )
        {
            session
                .steps
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .structured
                .active = true;
        }
    }

    pub(super) async fn hold_submit_request(&self, reference: &str, request: &Value) -> bool {
        let Some(session) = self.by_reference(reference) else {
            return false;
        };
        let (send, generation, turns) = {
            let mut steps = session.steps.lock().unwrap_or_else(|p| p.into_inner());
            let Some((_, call)) = &steps.structured.accepted else {
                return false;
            };
            let Some(messages) = request["messages"].as_array() else {
                return false;
            };
            let mut cursor = messages
                .iter()
                .rev()
                .filter(|message| message["role"] != "system");
            let (Some(results), Some(answer)) = (cursor.next(), cursor.next()) else {
                return false;
            };
            if results["role"] != "user"
                || answer["role"] != "assistant"
                || !blocks(results)
                    .any(|block| block["type"] == "tool_result" && block["tool_use_id"] == *call)
                || !blocks(answer).any(|block| block["type"] == "tool_use" && block["id"] == *call)
            {
                return false;
            }
            let send = !std::mem::replace(&mut steps.structured.interrupt_sent, true);
            let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
            (
                send && state.busy && state.alive,
                state.generation,
                state.turns,
            )
        };
        if send {
            let _ = self.interrupt_session(&session).await;
        }
        // A response sent before the native result makes Claude Code retry the request.
        // Wait for that result (or the process to go away), not an arbitrary delay.
        loop {
            let ended = {
                let state = session.state.lock().unwrap_or_else(|p| p.into_inner());
                state.generation != generation
                    || state.turns != turns
                    || !state.alive
                    || !state.busy
            };
            if ended {
                return true;
            }
            tokio::time::sleep(KEY_POLL).await;
        }
    }
}

fn blocks(message: &Value) -> impl Iterator<Item = &Value> {
    message["content"].as_array().into_iter().flatten()
}

/// Read the finished reply and its matching results from the native journal. Neither
/// the order of incoming MCP calls nor a live gateway observation is needed here.
pub(super) fn stored_submit(
    runner: &Runner,
    session: &Session,
    journal: &Journal,
    result_message: &Value,
) -> Result<Option<SubmitStep>, JournalError> {
    let ids = blocks(result_message)
        .filter(|block| block["type"] == "tool_result")
        .filter_map(|block| block["tool_use_id"].as_str())
        .collect::<Vec<_>>();
    if ids.is_empty()
        || !matches!(
            runner.structured_submit_active(&session.reference),
            Ok(true)
        )
    {
        return Ok(None);
    }
    let mut examined = std::collections::HashSet::new();
    for id in &ids {
        let holders = journal.tool_use_holders(id);
        let [mid] = holders.as_slice() else {
            continue;
        };
        if !examined.insert(mid.clone()) {
            continue;
        }
        let Some(response) = journal.response(mid)? else {
            continue;
        };
        if response.step_facts(mid).finish_reason.as_deref() != Some("tool_use") {
            continue;
        }
        let mut bodies = journal.bodies(&[mid])?;
        let Some(answer) = bodies.remove(mid) else {
            continue;
        };
        let uses = blocks(&answer)
            .filter(|block| block["type"] == "tool_use")
            .collect::<Vec<_>>();
        let Some(counted) = uses
            .iter()
            .position(|block| block["name"] == SUBMIT_RESULT_TOOL)
        else {
            continue;
        };
        if !uses[counted]["id"]
            .as_str()
            .is_some_and(|id| ids.contains(&id))
        {
            continue;
        }
        let count = uses.len();
        let mut calls = Vec::with_capacity(count);
        for block in uses {
            let (Some(id), Some(name)) = (block["id"].as_str(), block["name"].as_str()) else {
                break;
            };
            let Some(result) = journal.result_block(mid, id)? else {
                break;
            };
            let content = &result["content"];
            let skipped = result["is_error"] == true && (content == SKIPPED
                || content.as_array().is_some_and(|parts| matches!(parts.as_slice(), [part] if part["type"] == "text" && part["text"] == SKIPPED)));
            let (state, result) = if skipped {
                (
                    CallState::NotExecuted,
                    serde_json::json!({"message": SKIPPED}),
                )
            } else if result["is_error"] == true {
                (CallState::Failed, result)
            } else {
                (CallState::Completed, result)
            };
            calls.push(StoredCall {
                tool_call_id: id.to_owned(),
                name: name.to_owned(),
                input: block["input"].clone(),
                state,
                result: Some(result),
                call_key: Some(format!("{mid}/{id}")),
            });
        }
        if calls.len() == count && calls[counted].state == CallState::Completed {
            return Ok(Some(SubmitStep {
                mid: mid.clone(),
                calls,
            }));
        }
    }
    Ok(None)
}
