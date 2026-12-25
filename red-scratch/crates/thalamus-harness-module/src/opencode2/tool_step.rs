//! OpenCode starts tools before storing their assistant message. Its reply events
//! supply model order; stored rows can still supply it for a recovered call.

use super::{Client, Opencode2Host};
use crate::runner::host::{ModelToolCall, ToolPosition};
use serde_json::Value;
use std::{collections::HashMap, sync::Mutex, time::Duration};
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Streams {
    sessions: Mutex<HashMap<String, Reply>>,
    changed: Notify,
}

struct Reply {
    mid: String,
    calls: Vec<ModelToolCall>,
}

impl Reply {
    fn observe(reply: &mut Option<Self>, event: &Value) -> bool {
        let data = &event["data"];
        let Some(mid) = data["assistantMessageID"].as_str() else {
            return false;
        };
        let kind = event["type"].as_str().unwrap_or_default();
        if kind == "session.step.started" {
            if reply.as_ref().is_none_or(|current| current.mid != mid) {
                *reply = Some(Self {
                    mid: mid.to_owned(),
                    calls: Vec::new(),
                });
            }
            return false;
        }
        let (Some(reply), Some(id)) = (
            reply.as_mut().filter(|reply| reply.mid == mid),
            data["id"].as_str(),
        ) else {
            return false;
        };
        match kind {
            "session.tool.input.started" => {
                if !reply.calls.iter().any(|call| call.id == id) {
                    reply.calls.push(ModelToolCall {
                        id: id.to_owned(),
                        name: data["name"].as_str().unwrap_or_default().to_owned(),
                        arguments: Value::Null,
                        refused: false,
                    });
                }
            }
            "session.tool.called" | "session.tool.input.ended" => {
                if let Some(call) = reply.calls.iter_mut().find(|call| call.id == id) {
                    let input = &data["input"];
                    if input.is_object() {
                        call.arguments = input.clone();
                    } else if let Some(decoded) = input
                        .as_str()
                        .and_then(|input| serde_json::from_str::<Value>(input).ok())
                        .filter(Value::is_object)
                    {
                        call.arguments = decoded;
                    }
                }
            }
            "session.tool.failed" => {
                if let Some(call) = reply.calls.iter_mut().find(|call| call.id == id) {
                    call.refused = true;
                }
            }
            _ => return false,
        }
        true
    }

    fn position(&self, mid: &str, id: &str) -> Option<ToolPosition> {
        if self.mid != mid {
            return None;
        }
        ToolPosition::find(mid, id, self.calls.clone())
    }
}

impl Streams {
    pub(super) fn forget(&self, native: &str) {
        self.sessions.lock().unwrap().remove(native);
    }

    pub(super) fn observe(&self, native: &str, event: &Value) {
        if !matches!(
            event["type"].as_str(),
            Some(
                "session.step.started"
                    | "session.tool.input.started"
                    | "session.tool.input.ended"
                    | "session.tool.called"
                    | "session.tool.failed"
            )
        ) {
            return;
        }
        let mut sessions = self.sessions.lock().unwrap();
        let mut reply = sessions.remove(native);
        let changed = Reply::observe(&mut reply, event);
        if let Some(reply) = reply {
            sessions.insert(native.to_owned(), reply);
        }
        if changed {
            self.changed.notify_waiters();
        }
    }

    pub(super) fn gap(&self, native: Option<&str>) {
        let mut sessions = self.sessions.lock().unwrap();
        if let Some(native) = native {
            sessions.remove(native);
        } else {
            sessions.clear();
        }
    }

    async fn wait(&self, native: &str, mid: &str, call: &str) -> ToolPosition {
        loop {
            let changed = self.changed.notified();
            if let Some(position) = self
                .sessions
                .lock()
                .unwrap()
                .get(native)
                .and_then(|reply| reply.position(mid, call))
            {
                return position;
            }
            changed.await;
        }
    }
}

impl Opencode2Host {
    pub(crate) async fn tool_position_for(
        &self,
        native: &str,
        mid: &str,
        call: &str,
    ) -> Option<ToolPosition> {
        if let Some(driver) = self.driver.get().and_then(std::sync::Weak::upgrade) {
            // The plugin's execute request and the corresponding event are on separate
            // connections. Give the event stream a chance to deliver the call's prefix.
            if let Ok(position) = tokio::time::timeout(
                Duration::from_millis(500),
                driver.tool_steps.wait(native, mid, call),
            )
            .await
            {
                return Some(position);
            }
        }
        if let Some(client) = self.running_client().await {
            if let Some(position) = read_position(&client, native, mid, call).await {
                return Some(position);
            }
        }
        tracing::debug!(target: "opencode2", session = native, call_id = call,
            "the tool call's model position is unknown; dispatching without step metadata");
        None
    }
}

async fn read_position(
    client: &Client,
    native: &str,
    mid: &str,
    call: &str,
) -> Option<ToolPosition> {
    let message = client.message(native, mid).await.ok()??;
    stored_position(mid, call, &message)
}

pub(super) fn stored_position(mid: &str, call: &str, message: &Value) -> Option<ToolPosition> {
    ToolPosition::find(
        mid,
        call,
        message["content"]
            .as_array()?
            .iter()
            .filter(|item| item["type"] == "tool")
            .map(|item| ModelToolCall {
                id: item["id"].as_str().unwrap_or_default().to_owned(),
                name: item["name"].as_str().unwrap_or_default().to_owned(),
                arguments: item["state"]["input"].clone(),
                refused: false,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native_tools::step::tests::{arguments, assert_sibling_step, CALLS};
    use serde_json::json;

    #[tokio::test]
    async fn an_unknown_tool_position_reads_only_the_named_message() {
        // Keep the mock listening for a second request so an event-log lookup
        // would be recorded rather than hidden by a closed listener.
        let server = super::super::prompt_tests::server(vec![(404, Value::Null); 2]).await;
        assert!(
            read_position(&server.client, "ses_head", "msg_missing", "call_1")
                .await
                .is_none()
        );
        assert_eq!(
            server.asked.lock().unwrap().as_slice(),
            ["GET /api/session/ses_head/message/msg_missing HTTP/1.1"]
        );
    }

    #[test]
    fn opencode2_provider_step_includes_only_eligible_siblings() {
        let mid = "msg_open";
        let mut reply = None;
        Reply::observe(
            &mut reply,
            &json!({"type":"session.step.started","data":{"assistantMessageID":mid}}),
        );
        // Text uses the same stream but does not occupy a tool-call position.
        Reply::observe(
            &mut reply,
            &json!({"type":"session.text.started","data":{"assistantMessageID":mid,"ordinal":0}}),
        );
        for (id, name) in CALLS {
            Reply::observe(
                &mut reply,
                &json!({"type":"session.tool.input.started","data":{"assistantMessageID":mid,"id":id,"name":name}}),
            );
            Reply::observe(
                &mut reply,
                &json!({"type":"session.tool.called","data":{"assistantMessageID":mid,"id":id,"input":arguments(id)}}),
            );
        }
        assert_sibling_step(reply.unwrap().position(mid, "later").unwrap());

        let blocks: Vec<_> = CALLS.iter().map(|(id, name)| json!({"type":"tool","id":id,"name":name,"state":{"input":arguments(id)}})).collect();
        assert_sibling_step(stored_position(mid, "later", &json!({"content":blocks})).unwrap());
    }
}
