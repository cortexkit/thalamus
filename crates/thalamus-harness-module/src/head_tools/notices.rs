//! A tool provider's notices for a session, sent through the runner's own `session.send`
//! machinery as a send from that provider: the plan must name the provider as a sender,
//! the send carries the `notice` mark, and its delivery order lets it ride the next tool
//! result of a running turn, else steer into the turn. A notice that may wake the session
//! also starts a run on an idle one, when the plan's grant lets the provider start runs.
//!
//! A notice for a session whose plan doesn't name the provider yet waits for a plan that
//! does, for a bounded time: a plan change can take a while to be accepted, and a notice
//! dropped in that gap may be the only thing that would wake an idle session.
use crate::native_tools::{NoticeSender, ProviderNotice};
use crate::runner::{Binding, Runner};
use cortexkit_role_llm_runner::{errors, ops};
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::time::Instant;

/// How many times a notice is sent when the runner answers that it may succeed later,
/// and how long it waits before the first retry, doubling after it.
const ATTEMPTS: u32 = 3;
const RETRY_AFTER: Duration = Duration::from_secs(1);

/// How often a notice waiting for the session's plan to name its provider reads the
/// session record again. One read is a single store lookup, so every 5 seconds is cheap
/// even with many notices waiting, and a plan that lands is noticed within seconds.
pub(super) const PLAN_POLL: Duration = Duration::from_secs(5);
/// How long a notice waits for the session's plan to name its provider before it is
/// dropped. A plan refresh can be held back behind a long run before the runner accepts
/// it; 30 minutes covers that, while a notice that never finds a plan naming its provider
/// is still let go of in the end. The wait lives in memory only: a module restart loses
/// a waiting notice.
pub(super) const PLAN_WAIT: Duration = Duration::from_secs(30 * 60);

/// The sessions, by reference, and providers that have a notice waiting now for the
/// session's plan to name the provider. A gap is logged when its first notice starts
/// waiting, so two routes' notices waiting in the same gap log it once.
pub(super) type Unnamed = Arc<Mutex<BTreeSet<(String, String)>>>;

/// The runner's send path for session `reference`.
pub(super) struct RunnerNotices {
    pub(super) runner: Arc<Runner>,
    pub(super) reference: String,
    pub(super) unnamed: Unnamed,
}

/// A notice waiting for the session's plan to name its provider: when the wait started,
/// and the [`Unnamed`] entry its start-of-wait log took, which it gives back when the
/// wait ends, however it ends.
struct Waiting {
    since: Instant,
    logged: Option<(Unnamed, (String, String))>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        if let Some((unnamed, key)) = self.logged.take() {
            unnamed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&key);
        }
    }
}

impl RunnerNotices {
    /// Start `notice`'s wait for the session's plan to name provider `module_id`, and
    /// log it unless another notice of the provider already waits in the same gap.
    fn start_waiting(&self, module_id: &str, notice: &ProviderNotice) -> Waiting {
        let key = (self.reference.clone(), module_id.to_owned());
        let first = self
            .unnamed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone());
        if first {
            tracing::info!(target: "head_tools", session = %self.reference, provider = module_id,
                send_id = %notice.send_id,
                "a provider's notice waits for the session's plan to name the provider as a sender");
        }
        Waiting {
            since: Instant::now(),
            logged: first.then(|| (self.unnamed.clone(), key)),
        }
    }
}

#[async_trait::async_trait]
impl NoticeSender for RunnerNotices {
    async fn send(&self, module_id: &str, notice: &ProviderNotice) -> bool {
        let mut wait = RETRY_AFTER;
        // Only a failure the runner may get past later counts as an attempt: reading
        // the session again while the notice waits for a plan naming its provider uses
        // none of them.
        let mut attempt = 1;
        let mut waiting: Option<Waiting> = None;
        loop {
            let record = match self.runner.session(&self.reference) {
                Ok(Some(record)) => record,
                Ok(None) => return false,
                Err(_) if attempt < ATTEMPTS => {
                    attempt += 1;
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
                // The plan may name the provider once a pending plan change is accepted,
                // so the notice waits for it rather than being lost in that gap. A route
                // sends its notices one at a time, so its later notices wait behind this
                // one and keep their order.
                let waiting = waiting.get_or_insert_with(|| self.start_waiting(module_id, notice));
                let left = PLAN_WAIT.saturating_sub(waiting.since.elapsed());
                if left.is_zero() {
                    tracing::warn!(target: "head_tools", session = %self.reference, provider = module_id,
                        send_id = %notice.send_id, waited_s = PLAN_WAIT.as_secs(),
                        "a provider's notice was dropped: no plan of the session named the provider as a sender in time");
                    return false;
                }
                tokio::time::sleep(PLAN_POLL.min(left)).await;
                continue;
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
                Ok(_) => {
                    if let Some(waiting) = &waiting {
                        tracing::info!(target: "head_tools", session = %self.reference, provider = module_id,
                            send_id = %notice.send_id, waited_s = waiting.since.elapsed().as_secs(),
                            "a provider's notice that waited for the session's plan to name the provider was sent");
                    }
                    return true;
                }
                Err(refusal) if refusal.code == errors::TRANSIENT && attempt < ATTEMPTS => {
                    attempt += 1;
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
    }
}
