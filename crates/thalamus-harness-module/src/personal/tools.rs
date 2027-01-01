//! Calls from a person's app use the personal runner's recorded tool calls, so a retry
//! can find its result instead of running the tool again.

mod catalog;
#[cfg(test)]
mod tests;

use super::{scopes, AWAY, AWAY_MESSAGE};
use crate::{
    bridge::shim_v4::Transport,
    head_tools::{HeadTools, ToolOp},
    native_tools::SubcProvider,
    runner::{route_session_ref, Refusal, Runner},
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::watch;

#[derive(Default)]
pub(super) struct Tools {
    heads: OnceLock<BTreeMap<String, Arc<HeadTools>>>,
    open: Mutex<BTreeMap<String, watch::Sender<bool>>>,
    catalogs: catalog::Cache,
}

impl Tools {
    pub(super) fn start(&self, runner: &Arc<Runner>, ledger: &super::SharedLedger) {
        self.heads.get_or_init(|| {
            let transport = Arc::new(Transport::default());
            transport.set_ingest(runner.clone());
            runner
                .hosts
                .iter()
                .map(|(harness, host)| {
                    (
                        harness.clone(),
                        HeadTools::new(
                            runner.clone(),
                            transport.clone(),
                            ledger.clone(),
                            Some(host.clone()),
                        ),
                    )
                })
                .collect()
        });
    }

    fn head(&self, harness: &str) -> Option<&Arc<HeadTools>> {
        self.heads.get()?.get(harness)
    }

    pub(super) fn lane(&self, harness: &str, session: &str) -> Result<Lane, Refusal> {
        let head = self.head(harness).cloned().ok_or_else(away)?;
        let closed = self
            .open
            .lock()
            .unwrap()
            .entry(session.into())
            .or_default()
            .subscribe();
        Ok(Lane {
            head,
            session: session.into(),
            reference: route_session_ref(harness, session),
            closed,
        })
    }

    pub(super) fn close(&self, harness: &str, session: &str) -> Option<Arc<HeadTools>> {
        if let Some(closed) = self.open.lock().unwrap().remove(session) {
            closed.send_replace(true);
        }
        self.head(harness).cloned()
    }
}

pub(super) fn operation(path: &str) -> Option<ToolOp> {
    match path {
        "/own/tools/execute" => Some(ToolOp::Execute),
        "/own/tools/wait" => Some(ToolOp::Wait),
        "/own/tools/cancel" => Some(ToolOp::Cancel),
        _ => None,
    }
}

pub(super) struct Lane {
    head: Arc<HeadTools>,
    session: String,
    reference: String,
    closed: watch::Receiver<bool>,
}

impl Lane {
    pub(super) async fn call(
        mut self,
        catalogs: &SubcProvider,
        op: ToolOp,
        body: Value,
    ) -> Result<Value, Refusal> {
        let key = body["call_key"]
            .as_str()
            .filter(|key| !key.is_empty() && key.len() <= 256 && !key.chars().any(char::is_control))
            .ok_or_else(invalid)?;
        let valid_call = body["call_id"].as_str().is_some_and(|id| {
            !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
        });
        if !valid_call {
            return Err(invalid());
        }
        let target = self.head.notice_target(&self.reference);
        let ordinary = |op| {
            self.head
                .call(target.clone(), &self.reference, &self.session, op, &body)
        };
        let refusal = |code| Refusal::new(code, "CortexKit could not answer this tool call.", None);
        if op == ToolOp::Cancel {
            return ordinary(op).await.map_err(refusal);
        }
        if *self.closed.borrow() {
            return Err(scopes::unavailable());
        }
        let questions = catalogs.questions().ok_or_else(away)?;
        if op == ToolOp::Execute && !body["read_rules"].is_null() {
            questions.follow_read_rules(&self.session, key, body["read_rules"].clone());
        }
        let knows = if op == ToolOp::Wait {
            if let Some(answer) = body.get("answer") {
                let answer = serde_json::from_value(answer.clone()).map_err(|_| invalid())?;
                questions.answer(&self.session, key, answer);
            }
            body["knows"].as_str()
        } else {
            None
        };
        let closed = async {
            let _ = self.closed.wait_for(|closed| *closed).await;
        };
        let mut reply = tokio::select! {
            biased;
            () = closed => {
                let _ = ordinary(ToolOp::Cancel).await;
                return Err(scopes::unavailable());
            },
            result = ordinary(op) => {
                let mut reply = result.map_err(refusal)?;
                if reply["pending"] == true {
                    if let Some(question) = questions.current(&self.session, key) {
                        reply["question"] = question;
                    }
                }
                reply
            },
            question = questions.wait_changed(&self.session, key, knows) => match question {
                Some(question) => json!({"pending": true, "question": question}),
                None => json!({"pending": true}),
            },
        };
        mark_harmless(&self.head.runner, &self.reference, key, &mut reply);
        if reply["pending"] != true && reply.get("step_asks").is_none() {
            if let Some(asks) = self.head.runner.step_asks(&self.reference) {
                reply["step_asks"] = json!(asks);
            }
        }
        Ok(reply)
    }
}

/// Says with a lost outcome that the tool that ran has no effects, so that the app may run the
/// call again. Only the call's record knows: the app's list of the folder's tools can be older
/// than the tool that ran.
fn mark_harmless(runner: &Runner, reference: &str, key: &str, reply: &mut Value) {
    if reply["result"]["outcome"] != "outcome_unknown" {
        return;
    }
    let record = runner.tool_call_record(reference, key).ok().flatten();
    if record.and_then(|call| call.execution_mode).as_deref() == Some("pure") {
        reply["pure"] = json!(true);
    }
}

fn away() -> Refusal {
    Refusal::new(AWAY, AWAY_MESSAGE, None)
}

fn invalid() -> Refusal {
    Refusal::new(
        "invalid_request",
        "The tool call does not have a valid key.",
        None,
    )
}
