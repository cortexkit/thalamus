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
use cortexkit_role_llm_runner::errors;
use serde_json::json;
use std::collections::BTreeMap;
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
/// How long a gap in which the session's plan doesn't name a provider may hold that
/// provider's notices: from the moment the first notice meets the gap, every notice in it
/// waits at most this long, and once it has passed, notices in the gap are dropped at
/// once. A plan refresh can be held back behind a long run before the runner accepts it;
/// 30 minutes covers that, while a plan that never names the provider still lets its
/// notices go in the end, however many come. The wait lives in memory only: a module
/// restart loses a waiting notice.
pub(super) const PLAN_WAIT: Duration = Duration::from_secs(30 * 60);

/// The open gaps: by session reference and provider, a time in which the provider's
/// notices found the session's plan not naming the provider as a sender.
pub(super) type Unnamed = Arc<Mutex<BTreeMap<(String, String), Gap>>>;

/// A time in which a session's plan doesn't name a provider as a sender. It closes when
/// a notice of the provider finds a plan naming it, or once no notice has met it for
/// [`PLAN_WAIT`], so a much later gap gets a whole wait of its own.
pub(super) struct Gap {
    /// When the first notice met the gap. Every notice in it waits until [`PLAN_WAIT`]
    /// after this, so a backlog of notices ends with the gap's own bound rather than
    /// each notice starting a new wait.
    since: Instant,
    /// When a notice last met the gap.
    seen: Instant,
}

/// The runner's send path for session `reference`.
pub(super) struct RunnerNotices {
    pub(super) runner: Arc<Runner>,
    pub(super) reference: String,
    pub(super) unnamed: Unnamed,
}

impl RunnerNotices {
    /// `notice` found the session's plan not naming its provider `module_id`: the time by
    /// which the gap it met ends. Opens the gap, and logs it, when none is open, or when
    /// the open one is over because no notice has met it for [`PLAN_WAIT`].
    fn gap_ends(&self, module_id: &str, notice: &ProviderNotice) -> Instant {
        let now = Instant::now();
        let mut gaps = self.unnamed.lock().unwrap_or_else(PoisonError::into_inner);
        // Gaps no notice met for a whole wait are over, wherever they were, which also
        // lets go of the gaps of sessions that ended.
        gaps.retain(|_, gap| now.duration_since(gap.seen) < PLAN_WAIT);
        let gap = gaps
            .entry((self.reference.clone(), module_id.to_owned()))
            .or_insert_with(|| {
                tracing::info!(target: "head_tools", session = %self.reference, provider = module_id,
                    send_id = %notice.send_id,
                    "a provider's notices wait for the session's plan to name the provider as a sender");
                Gap {
                    since: now,
                    seen: now,
                }
            });
        gap.seen = now;
        gap.since + PLAN_WAIT
    }

    /// Close the session's gap for provider `module_id`, if one is open: its plan names
    /// the provider now.
    fn gap_closed(&self, module_id: &str) {
        let mut gaps = self.unnamed.lock().unwrap_or_else(PoisonError::into_inner);
        if !gaps.is_empty() {
            gaps.remove(&(self.reference.clone(), module_id.to_owned()));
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
        // When this notice started waiting for the session's plan to name its provider.
        let mut waiting: Option<Instant> = None;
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
                // so the notice waits for it rather than being lost in that gap, but no
                // longer than the gap's own bound. A route sends its notices one at a
                // time, so its later notices wait behind this one and keep their order.
                let ends = self.gap_ends(module_id, notice);
                let now = Instant::now();
                if now >= ends {
                    tracing::warn!(target: "head_tools", session = %self.reference, provider = module_id,
                        send_id = %notice.send_id,
                        waited_s = waiting.map_or(0, |since| now.duration_since(since).as_secs()),
                        "a provider's notice was dropped: the session's plan hasn't named the provider as a sender for the whole wait");
                    return false;
                }
                waiting.get_or_insert(now);
                tokio::time::sleep(PLAN_POLL.min(ends - now)).await;
                continue;
            };
            self.gap_closed(module_id);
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
            let params = json!({
                "prompt": notice.text, "send_id": notice.send_id,
                "delivery": delivery, "notice": true});
            match self
                .runner
                .send_provider_notice(&binding, params, module_id, notice)
                .await
            {
                Ok(_) => {
                    if let Some(since) = waiting {
                        tracing::info!(target: "head_tools", session = %self.reference, provider = module_id,
                            send_id = %notice.send_id, waited_s = since.elapsed().as_secs(),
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
