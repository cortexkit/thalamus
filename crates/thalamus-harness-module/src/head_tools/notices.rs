//! A tool provider's notices for a session, sent through the runner's own `session.send`
//! machinery as a send from that provider: the plan must name the provider as a sender,
//! the send carries the `notice` mark, and its delivery order lets it ride the next tool
//! result of a running turn, else steer into the turn. A notice that may wake the session
//! also starts a run on an idle one, when the plan's grant lets the provider start runs.
use crate::native_tools::{NoticeSender, ProviderNotice};
use crate::runner::{Binding, Runner};
use cortexkit_role_llm_runner::{errors, ops};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How many times a notice is sent when the runner answers that it may succeed later,
/// and how long it waits before the first retry, doubling after it.
const ATTEMPTS: u32 = 3;
const RETRY_AFTER: Duration = Duration::from_secs(1);

/// The sessions, by reference, and providers already warned that the session's plan
/// doesn't name the provider as a sender, so the warning shows once per session.
pub(super) type Unnamed = Arc<Mutex<BTreeSet<(String, String)>>>;

/// The runner's send path for session `reference`.
pub(super) struct RunnerNotices {
    pub(super) runner: Arc<Runner>,
    pub(super) reference: String,
    pub(super) unnamed: Unnamed,
}

#[async_trait::async_trait]
impl NoticeSender for RunnerNotices {
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        let mut wait = RETRY_AFTER;
        for attempt in 1..=ATTEMPTS {
            let record = match self.runner.session(&self.reference) {
                Ok(Some(record)) => record,
                Ok(None) => return false,
                Err(_) if attempt < ATTEMPTS => {
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                    continue;
                }
                Err(_) => return false,
            };
            // A send to an ended or expired session would start a new one: a notice only
            // ever joins the session its command ran in.
            if record.ended_reason.is_some() || record.expired_at.is_some() {
                return false;
            }
            let Some(grant) = record
                .senders
                .iter()
                .find(|sender| sender.module == module_id)
            else {
                let first = self
                    .unnamed
                    .lock()
                    .unwrap()
                    .insert((self.reference.clone(), module_id.to_owned()));
                if first {
                    tracing::warn!(target: "head_tools", session = %self.reference, provider = module_id,
                        "a provider's notices are dropped: the session's plan doesn't name it as a sender");
                }
                return false;
            };
            let mut delivery = vec!["tool_result", "steer"];
            if notice.wakes && grant.idle_start {
                delivery.push("idle_start");
            }
            // The daemon attested the provider when it opened the route the notice came
            // on; the runner names the send's sender from this principal, never from the
            // push. With no scope stamp, the send can't start a new session.
            let binding = Binding {
                identity: record.session_bind().identity,
                principal: Some(subc_protocol::Principal::Reserved {
                    module_id: module_id.to_owned(),
                }),
                stamp: None,
                role_versions: None,
            };
            if binding.session_ref().ok().as_deref() != Some(self.reference.as_str()) {
                return false;
            }
            let body = json!({"method": ops::SESSION_SEND, "params": {
                "prompt": notice.text, "send_id": notice.send_id,
                "delivery": delivery, "notice": true}})
            .to_string();
            match self.runner.dispatch(&binding, body.as_bytes()).await {
                Ok(_) => return true,
                Err(refusal) if refusal.code == errors::TRANSIENT && attempt < ATTEMPTS => {
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
                Err(refusal) => {
                    tracing::warn!(target: "head_tools", session = %self.reference, provider = module_id,
                        send_id = %notice.send_id, code = %refusal.code, message = %refusal.message,
                        "a provider's notice was refused");
                    return false;
                }
            }
        }
        false
    }
}
