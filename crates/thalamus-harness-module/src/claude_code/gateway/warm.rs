//! Keeping a Claude Code session's prompt cache alive between its turns.
//!
//! On OpenCode 2 and Pi the auth plugin (anthropic-auth) writes each request to Anthropic,
//! and it keeps a session's cache warm when the session's cache request asks for it
//! (llm-runner §9.3.5). On Claude Code this gateway is the auth layer, so it warms the same
//! way, and an agent's cache lives the same whichever harness it runs on:
//!
//! - **What a warm is.** The session's last real request, unchanged byte for byte up to
//!   its last cache marker, with only the members that limit the answer changed
//!   ([`warm_body`]). Anthropic answers it from the cache with no output, and the read
//!   moves the cache's expiry on. A warm is never a step, a notice or usage of the
//!   session: it is billed as a `keep_warm` payer row, and the runner hears of it as a
//!   `cache_touch` from `warm`, which moves only the session's cache clock.
//! - **When.** Each touch (the answer to a real request, or a warm's) schedules the next
//!   warm `min(5 min, ttl/2)` before the cache would expire. A warm that fails tries again
//!   20, 40 and 60 s later. None starts in the last 5 s before expiry.
//! - **Which account.** The one the last real request went out on: a prompt cache belongs
//!   to one organization. A warm never asks routing. On a sign-in that costs money it asks
//!   the spending limits first, for a hold of its own, and a used-up limit ends the warming.
//! - **Until when.** As the caller's `keep_warm` mode says: `auto` until the warms since
//!   the last real request would cost as much as writing the cache again once, `always`
//!   and `hours` for at most 24 warms (`hours` only inside its window). `tool_waits` as
//!   `auto`, but only while the session's run is in progress: with no real request on its
//!   way, a Claude Code run waits on a plan tool call (or on routing's account for its
//!   next request). Claude Code sends a real request after each call, so the count starts
//!   again with every wait. A real request starts the count again. When warming stops
//!   after it warmed, the runner is told why (`cache_warm_stopped`).
//! - **Across a restart.** Each warming session's last request and counts are saved in a
//!   private file in its folder ([`record`]), and the next module start resumes them.
use super::{
    credential::Vault,
    forward,
    kept::{Kept, KeptRequest},
    payer,
    scan::{self, Span},
    stream::Usage,
    GatewaySessions, NotRead,
};
use crate::{kept_requests::Progress, runner::spend_check::WarmSpend};
use bytes::Bytes;
use cortexkit_role_llm_runner::cache::{Cache, Hours, KeepWarm};
use http_body_util::{BodyExt, Limited};
use hyper::header::{HeaderMap, HeaderValue, ACCEPT_ENCODING};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

mod record;
#[cfg(test)]
mod tests;

/// The longest a warm comes before the cache would expire.
const LEAD_MAX_MS: u64 = 5 * 60_000;
/// No warm starts this close to the cache's expiry: it might land after it.
const MARGIN_MS: u64 = 5_000;
/// After a failed warm, the waits before each further attempt.
const RETRY_MS: [u64; 3] = [20_000, 40_000, 60_000];
/// The most warms `always` and `hours` send without a real request between them.
const COUNT_CAP: u32 = 24;
/// Anthropic's prices relative to uncached input, in hundredths: a cache read, and a
/// cache write at each lifetime. Every Anthropic model has these ratios, so `auto`'s cost
/// cap needs no catalog price.
const READ: u64 = 10;
const WRITE_SHORT: u64 = 125;
const WRITE_LONG: u64 = 200;
/// Claude Code's own marker lifetime; anything longer is the hour `ttl: long` asks for.
const SHORT_MS: u64 = 300_000;
/// The most of a warm's response read, for its usage. An answer with no output is small.
const RESPONSE_LIMIT: usize = 1 << 20;
/// How long the body of a warm's answer is waited for once its headers are there.
const RESPONSE_TIME: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 60 });
/// A session's saved state is written at most this often.
const SAVE_EVERY_MS: u64 = 5_000;

/// Why warming stopped, as the runner's `cache_warm_stopped` report names it (llm-runner
/// §9.3.5).
pub(super) mod reasons {
    pub const COST_CAP: &str = "cost-cap";
    pub const COUNT_CAP: &str = "count-cap";
    pub const DEADLINE_MISSED: &str = "deadline-missed";
    pub const OUTSIDE_HOURS: &str = "outside-hours";
    pub const RUN_ENDED: &str = "run-ended";
    pub const SESSION_ENDED: &str = "session-ended";
    pub const SPEND_LIMIT: &str = "spend-limit";
    pub const UNSUPPORTED: &str = "unsupported";
}

/// Where a warming session's cache stands, kept with its last real request and saved
/// with it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Clock {
    /// The lifetime of the session's cache markers.
    pub ttl_ms: u64,
    /// When the cache expires unless something reads it first.
    pub expires_at_ms: u64,
    /// The warms that kept the cache since the last real request.
    pub warms: u32,
    /// The failed attempts since the last warm that kept the cache.
    pub retries: u8,
    /// What a warm reads from the cache, as the last real answer counted it. Absent in a
    /// file an older build saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_tokens: Option<u64>,
}

impl Clock {
    /// When the next warm is due.
    fn due(&self) -> u64 {
        self.expires_at_ms
            .saturating_sub((self.ttl_ms / 2).min(LEAD_MAX_MS))
    }
}

/// One warming session: the request its warms resend, and its clock.
struct Target {
    /// Tells this request's warming from that of a later one.
    generation: u64,
    request: Arc<KeptRequest>,
    clock: Clock,
    /// The sleeping task that starts the next warm. Re-arming aborts it; a warm already
    /// running is never aborted, it finds the generation changed and stops.
    timer: Option<tokio::task::AbortHandle>,
    /// A save is waiting for its turn; it writes the newest state when it runs.
    saving: bool,
    saved_at_ms: u64,
}

/// How a warm went.
#[derive(Debug, PartialEq)]
enum Outcome {
    Held,
    /// The provider read the cache (or wrote it): it lives on.
    Kept,
    /// The provider took the warm and touched no cache: there is nothing left to keep.
    Lost,
    /// The account can't be used any more (signed out, replaced, refused by the vault).
    Refused,
    /// The run that the warm was for ended before it went out.
    RunEnded,
    /// A spending limit for the account is used up.
    OverLimit,
    /// What had to be done before the send took too long: the cache can be gone.
    Late,
    /// Anything that may pass: a refusal of the request, a network failure, an answer that
    /// broke off, a store that couldn't be read.
    Failed,
}

/// The gateway's warming of every session it hosts that asks for it.
pub(super) struct Warmer {
    sessions: Arc<dyn GatewaySessions>,
    vault: Arc<Vault>,
    sender: Arc<forward::Sender>,
    /// The requests the gateway forwarded, to tell whether a session's real request is
    /// still waiting for its answer.
    kept: Arc<Kept>,
    targets: Mutex<HashMap<String, Target>>,
    generations: AtomicU64,
    me: Weak<Warmer>,
    now: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl Warmer {
    pub(super) fn new(
        sessions: Arc<dyn GatewaySessions>,
        vault: Arc<Vault>,
        sender: Arc<forward::Sender>,
        kept: Arc<Kept>,
    ) -> Arc<Self> {
        Self::with_clock(sessions, vault, sender, kept, Box::new(super::step_now_ms))
    }

    fn with_clock(
        sessions: Arc<dyn GatewaySessions>,
        vault: Arc<Vault>,
        sender: Arc<forward::Sender>,
        kept: Arc<Kept>,
        now: Box<dyn Fn() -> u64 + Send + Sync>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            sessions,
            vault,
            sender,
            kept,
            targets: Mutex::default(),
            generations: AtomicU64::new(0),
            me: me.clone(),
            now,
        })
    }

    /// Session `session_ref`'s real request `request` was answered whole with `usage`.
    /// When the answer touched the cache and the session asks for warming, warming resends
    /// `request` from now on, its counts started again.
    pub(super) fn real(&self, session_ref: &str, request: Arc<KeptRequest>, usage: &Usage) {
        let cached = usage
            .cache_read_input_tokens
            .unwrap_or(0)
            .saturating_add(usage.cache_creation_input_tokens.unwrap_or(0));
        if cached == 0 {
            return;
        }
        let Ok(policy) = self.sessions.warm_policy(session_ref) else {
            // Whether the session still asks for warming can't be told now. What is armed goes
            // on, and its next warm asks again.
            return;
        };
        let warming = policy
            .as_ref()
            .is_some_and(|cache| cache.keep_warm() != KeepWarm::Off);
        let lifetime =
            crate::claude_code::host::cache_ttl_ms(policy.as_ref().and_then(|cache| cache.ttl));
        let Some(ttl_ms) = lifetime.filter(|_| warming) else {
            // The session stopped asking for warming: its caller knows, so no report.
            self.stop(session_ref, None, None);
            return;
        };
        let clock = Clock {
            ttl_ms,
            expires_at_ms: (self.now)().saturating_add(ttl_ms),
            warms: 0,
            retries: 0,
            cached_tokens: Some(cached),
        };
        let generation = self.generations.fetch_add(1, Ordering::Relaxed) + 1;
        self.arm(session_ref, generation, request, clock);
        self.save(session_ref);
    }

    /// Make `request` and `clock` the session's warming, as `generation`, with its next
    /// warm scheduled.
    fn arm(&self, session_ref: &str, generation: u64, request: Arc<KeptRequest>, clock: Clock) {
        let mut targets = self.targets.lock().unwrap_or_else(|p| p.into_inner());
        let due = clock.due();
        let (saving, saved_at_ms) = match targets.remove(session_ref) {
            Some(old) => {
                if let Some(timer) = old.timer {
                    timer.abort();
                }
                (old.saving, old.saved_at_ms)
            }
            None => (false, 0),
        };
        targets.insert(
            session_ref.to_owned(),
            Target {
                generation,
                request,
                clock,
                timer: self.schedule(session_ref, generation, due),
                saving,
                saved_at_ms,
            },
        );
    }

    /// Schedule the session's next warm at `at_ms` with `clock`, if its warming is still
    /// `generation`.
    fn rearm(&self, session_ref: &str, generation: u64, at_ms: u64, clock: Clock) {
        let mut targets = self.targets.lock().unwrap_or_else(|p| p.into_inner());
        let Some(target) = targets
            .get_mut(session_ref)
            .filter(|target| target.generation == generation)
        else {
            return;
        };
        if let Some(timer) = target.timer.take() {
            timer.abort();
        }
        target.clock = clock;
        target.timer = self.schedule(session_ref, generation, at_ms);
    }

    fn schedule(
        &self,
        session_ref: &str,
        generation: u64,
        at_ms: u64,
    ) -> Option<tokio::task::AbortHandle> {
        let wait = Duration::from_millis(at_ms.saturating_sub((self.now)()));
        let (me, session_ref) = (self.me.clone(), session_ref.to_owned());
        let timer = tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            if let Some(me) = me.upgrade() {
                // On its own task, so a later re-arm aborting this timer can't cut it.
                tokio::spawn(me.fire(session_ref, generation));
            }
        });
        Some(timer.abort_handle())
    }

    /// End the session's warming, if it is still `generation` (any, for `None`), and
    /// delete its saved state. With a `reason`, the runner is told why, once the session
    /// warmed at all.
    fn stop(&self, session_ref: &str, generation: Option<u64>, reason: Option<&str>) {
        let removed = {
            let mut targets = self.targets.lock().unwrap_or_else(|p| p.into_inner());
            let current = targets
                .get(session_ref)
                .is_some_and(|target| generation.is_none_or(|g| g == target.generation));
            current.then(|| targets.remove(session_ref)).flatten()
        };
        let Some(removed) = removed else {
            return;
        };
        if let Some(timer) = removed.timer {
            timer.abort();
        }
        if let Some(reason) = reason.filter(|_| removed.clock.warms > 0) {
            tracing::info!(target: "claude_code", session = %session_ref, reason,
                warms = removed.clock.warms, "the session's cache is no longer kept warm");
            self.sessions.warm_report(
                session_ref,
                json!({"kind": "cache_warm_stopped", "at": (self.now)(), "reason": reason}),
            );
        }
        if let Some(dir) = self.sessions.warm_dir(session_ref) {
            tokio::task::spawn_blocking(move || record::remove(&dir));
        }
    }

    /// The session's request and clock, while its warming is `generation`.
    fn current(&self, session_ref: &str, generation: u64) -> Option<(Arc<KeptRequest>, Clock)> {
        self.targets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .filter(|target| target.generation == generation)
            .map(|target| (target.request.clone(), target.clock.clone()))
    }

    /// The warm due now for the session's warming `generation`, unless a rule stops it.
    async fn fire(self: Arc<Self>, session_ref: String, generation: u64) {
        let Some((request, clock)) = self.current(&session_ref, generation) else {
            return;
        };
        let now = (self.now)();
        if now.saturating_add(MARGIN_MS) >= clock.expires_at_ms {
            return self.stop(
                &session_ref,
                Some(generation),
                Some(reasons::DEADLINE_MISSED),
            );
        }
        if self.sessions.warm_held(&session_ref) {
            return self.wait_for_hold(&session_ref, generation, clock, now);
        }
        match self.sessions.warmable(&session_ref) {
            Ok(true) => {}
            Ok(false) => {
                return self.stop(&session_ref, Some(generation), Some(reasons::SESSION_ENDED));
            }
            Err(NotRead) => return self.again(&session_ref, generation, clock, now),
        }
        let Ok(policy) = self.sessions.warm_policy(&session_ref) else {
            return self.again(&session_ref, generation, clock, now);
        };
        if let Some(reason) = refusal(policy.as_ref(), &clock, now) {
            return self.stop(&session_ref, Some(generation), reason);
        }
        match self.kept.progress(&session_ref) {
            // A real request is on its way, and its answer re-arms warming. Look again
            // later, in case it fails before the provider answers it.
            Progress::Waiting => return self.again(&session_ref, generation, clock, now),
            // The provider touched the cache when it took that request. The finished answer
            // re-arms warming, and one that breaks off leaves this warming to go on.
            Progress::Answering { sent_at_ms } => {
                let clock = Clock {
                    expires_at_ms: sent_at_ms.saturating_add(clock.ttl_ms),
                    ..clock
                };
                let at = clock.due().max(now.saturating_add(RETRY_MS[0]));
                if at.saturating_add(MARGIN_MS) >= clock.expires_at_ms {
                    // A whole answer starts anew, but one that breaks off doesn't.
                    let reason = Some(reasons::DEADLINE_MISSED);
                    return self.stop(&session_ref, Some(generation), reason);
                }
                return self.rearm(&session_ref, generation, at, clock);
            }
            Progress::Over => {}
        }
        // No real request is on its way: a run in progress waits on a tool call (or on an
        // account for its next request); with none, the run has ended. One that waits at a
        // spending limit was turned away above.
        let mode = policy.as_ref().map_or(KeepWarm::Off, Cache::keep_warm);
        let run_id = match mode {
            KeepWarm::ToolWaits => self.sessions.warm_run(&session_ref),
            _ => Ok(None),
        };
        let Ok(run_id) = run_id else {
            return self.again(&session_ref, generation, clock, now);
        };
        if mode == KeepWarm::ToolWaits && run_id.is_none() {
            return self.stop(&session_ref, Some(generation), Some(reasons::RUN_ENDED));
        }
        let Ok(body) = warm_body(&request.body.whole()) else {
            return self.stop(&session_ref, Some(generation), Some(reasons::UNSUPPORTED));
        };
        match self
            .send(
                &session_ref,
                generation,
                &request,
                body.into(),
                &clock,
                run_id.as_deref(),
            )
            .await
        {
            Outcome::Held => self.wait_for_hold(&session_ref, generation, clock, (self.now)()),
            Outcome::Kept => {
                let now = (self.now)();
                let clock = Clock {
                    expires_at_ms: now.saturating_add(clock.ttl_ms),
                    warms: clock.warms + 1,
                    retries: 0,
                    ..clock
                };
                self.sessions.warm_report(
                    &session_ref,
                    json!({"kind": "cache_touch", "at": now, "ttl_ms": clock.ttl_ms,
                        "source": "warm"}),
                );
                self.rearm(&session_ref, generation, clock.due(), clock);
                self.save(&session_ref);
            }
            Outcome::Lost | Outcome::Refused => {
                self.stop(&session_ref, Some(generation), Some(reasons::UNSUPPORTED));
            }
            // A limit that is used up stays so for longer than the cache lives.
            Outcome::OverLimit => {
                self.stop(&session_ref, Some(generation), Some(reasons::SPEND_LIMIT));
            }
            Outcome::RunEnded => {
                self.stop(&session_ref, Some(generation), Some(reasons::RUN_ENDED));
            }
            Outcome::Late => {
                self.stop(
                    &session_ref,
                    Some(generation),
                    Some(reasons::DEADLINE_MISSED),
                );
            }
            Outcome::Failed => self.again(&session_ref, generation, clock, (self.now)()),
        }
    }

    fn wait_for_hold(&self, session_ref: &str, generation: u64, clock: Clock, now: u64) {
        // A hold isn't a failed warm: don't use up the retries needed after it lifts.
        let at = now.saturating_add(RETRY_MS[0]).min(clock.expires_at_ms);
        self.rearm(session_ref, generation, at, clock);
    }

    /// The warm at `now` couldn't go out or failed: try again on the retry schedule, or
    /// stop once it is used up or would run past the cache's expiry.
    fn again(&self, session_ref: &str, generation: u64, clock: Clock, now: u64) {
        let latest = clock.expires_at_ms.saturating_sub(MARGIN_MS + 1);
        let Some(wait) = RETRY_MS.get(usize::from(clock.retries)) else {
            return self.stop(
                session_ref,
                Some(generation),
                Some(reasons::DEADLINE_MISSED),
            );
        };
        if latest <= now {
            return self.stop(
                session_ref,
                Some(generation),
                Some(reasons::DEADLINE_MISSED),
            );
        }
        let at = now.saturating_add(*wait).min(latest);
        let clock = Clock {
            retries: clock.retries + 1,
            ..clock
        };
        self.rearm(session_ref, generation, at, clock);
    }

    /// Send the warm `body` of `request` on the account `request` went out on, if the
    /// spending limits let it, and tell how it went.
    async fn send(
        &self,
        session_ref: &str,
        generation: u64,
        request: &KeptRequest,
        body: Bytes,
        clock: &Clock,
        run_id: Option<&str>,
    ) -> Outcome {
        let lease = match self.vault.lease(&request.account, false).await {
            Ok(lease) => lease,
            Err(refusal) if refusal.retry => return Outcome::Failed,
            Err(_) => return Outcome::Refused,
        };
        // Without a choice of routing's, the account is one of the vault's subscriptions.
        let hold = match &request.account.routing {
            Some(choice) => {
                match self
                    .sessions
                    .warm_spend(
                        session_ref,
                        choice,
                        payer::PROVIDER,
                        &request.model,
                        clock.cached_tokens,
                    )
                    .await
                {
                    WarmSpend::Go(hold) => hold,
                    WarmSpend::Refused => return Outcome::OverLimit,
                    WarmSpend::Unknown => return Outcome::Failed,
                }
            }
            None => None,
        };
        let admission = hold.as_ref().map(|hold| hold.admission_id.as_str());
        let outcome = self
            .send_leased(
                session_ref,
                generation,
                request,
                body,
                clock,
                run_id,
                lease,
                admission,
            )
            .await;
        // After the row, so that the budget owner finds what the hold was spent on.
        if let Some(hold) = &hold {
            self.sessions.warm_over(session_ref, hold);
        }
        outcome
    }

    /// Send the warm with `lease`, with its payer row, on the budget hold placed under
    /// `admission`. A 401 renews the token once and sends again on the same hold.
    #[allow(clippy::too_many_arguments)]
    async fn send_leased(
        &self,
        session_ref: &str,
        generation: u64,
        request: &KeptRequest,
        body: Bytes,
        clock: &Clock,
        run_id: Option<&str>,
        mut lease: super::credential::Lease,
        admission: Option<&str>,
    ) -> Outcome {
        for renewed in [false, true] {
            let Ok(mut headers) =
                forward::upstream_headers(&request.headers, &lease.token, &lease.upstream)
            else {
                return Outcome::Refused;
            };
            // The usage is read from the response, so it must come uncompressed.
            headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
            let Ok(cleared) = forward::clear(&*self.sessions, &request.catalog).await else {
                return Outcome::Refused;
            };
            // Leasing and the checks above take time. A warm for a run goes out only while that
            // run still waits, never after it or for its successor, and never beside a real
            // request, which warms the cache itself.
            if let Some(run) = run_id {
                match self.sessions.warm_run(session_ref) {
                    Ok(now) if now.as_deref() == Some(run) => {}
                    Ok(_) => return Outcome::RunEnded,
                    Err(NotRead) => return Outcome::Failed,
                }
            }
            let over = matches!(self.kept.progress(session_ref), Progress::Over);
            if !over || self.current(session_ref, generation).is_none() {
                return Outcome::Failed;
            }
            if (self.now)().saturating_add(MARGIN_MS) >= clock.expires_at_ms {
                return Outcome::Late;
            }
            if self.sessions.warm_held(session_ref) {
                return Outcome::Held;
            }
            if !self.sessions.warm_account_allowed(
                session_ref,
                &request.model,
                &request.account.account_id,
                &request.account.credential_id,
            ) {
                tracing::debug!(target: "cache", session_ref, "skipping cache warm without a current account grant");
                return Outcome::Held;
            }
            let response = match self
                .sender
                .send(
                    cleared,
                    &lease.upstream,
                    &request.path,
                    headers,
                    body.clone(),
                    // The model writes nothing for a warm, so its head comes as soon as that
                    // of a streamed answer.
                    forward::Wait {
                        since: tokio::time::Instant::now(),
                        streamed: true,
                        progress: Default::default(),
                    },
                )
                .await
            {
                Ok(response) => response,
                Err(refusal) => {
                    if refusal.sent {
                        let (model, none) = (&request.model, HeaderMap::new());
                        let row = payer::warm(&lease, model, None, &none, None, clock.ttl_ms);
                        self.bill(session_ref, run_id, row, admission).await;
                    }
                    return Outcome::Failed;
                }
            };
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            let body = Limited::new(response.into_body(), RESPONSE_LIMIT).collect();
            let usage = match tokio::time::timeout(RESPONSE_TIME, body).await {
                Ok(Ok(read)) => serde_json::from_slice::<Value>(&read.to_bytes())
                    .ok()
                    .and_then(|answer| answer.get("usage").cloned()),
                Ok(Err(_)) | Err(_) => None,
            };
            self.bill(
                session_ref,
                run_id,
                payer::warm(
                    &lease,
                    &request.model,
                    Some(status),
                    &headers,
                    usage.as_ref(),
                    clock.ttl_ms,
                ),
                admission,
            )
            .await;
            if matches!(status, 401 | 429) && self.sessions.decision_in_force(session_ref) {
                self.sessions.discard_decision_grant(
                    session_ref,
                    &request.account.account_id,
                    &request.account.credential_id,
                );
                return Outcome::Refused;
            }
            if status == 401 && !renewed {
                self.vault.report_auth_failure(&lease, status).await;
                lease = match self.vault.lease(&request.account, true).await {
                    Ok(lease) => lease,
                    Err(refusal) if refusal.retry => return Outcome::Failed,
                    Err(_) => return Outcome::Refused,
                };
                continue;
            }
            // An answer that broke off, or that says nothing of the cache, is no word that the
            // cache is gone.
            if !(200..300).contains(&status) || usage.is_none() {
                return Outcome::Failed;
            }
            let count = |pointer: &str| {
                usage
                    .as_ref()
                    .and_then(|usage| usage.pointer(pointer))
                    .and_then(Value::as_u64)
                    .unwrap_or(0)
            };
            let touched =
                count("/cache_read_input_tokens") > 0 || count("/cache_creation_input_tokens") > 0;
            return if touched {
                Outcome::Kept
            } else {
                Outcome::Lost
            };
        }
        Outcome::Failed
    }

    /// Hand a warm's payer row to the runner.
    async fn bill(
        &self,
        session_ref: &str,
        run_id: Option<&str>,
        report: Value,
        admission: Option<&str>,
    ) {
        self.sessions
            .bill_warm(session_ref, report, run_id, admission)
            .await;
    }

    /// Save the session's warming state, at most every [`SAVE_EVERY_MS`]: a later change
    /// within that time is written by the save already waiting.
    fn save(&self, session_ref: &str) {
        let wait = {
            let mut targets = self.targets.lock().unwrap_or_else(|p| p.into_inner());
            let Some(target) = targets.get_mut(session_ref) else {
                return;
            };
            if target.saving {
                return;
            }
            target.saving = true;
            (target.saved_at_ms + SAVE_EVERY_MS).saturating_sub((self.now)())
        };
        let (me, session_ref) = (self.me.clone(), session_ref.to_owned());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            if let Some(me) = me.upgrade() {
                me.write(&session_ref).await;
            }
        });
    }

    async fn write(&self, session_ref: &str) {
        let Some((generation, request, clock)) = ({
            let mut targets = self.targets.lock().unwrap_or_else(|p| p.into_inner());
            targets.get_mut(session_ref).map(|target| {
                target.saving = false;
                target.saved_at_ms = (self.now)();
                (
                    target.generation,
                    target.request.clone(),
                    target.clock.clone(),
                )
            })
        }) else {
            return;
        };
        let Some(dir) = self.sessions.warm_dir(session_ref) else {
            return;
        };
        let owner = session_ref.to_owned();
        let written = tokio::task::spawn_blocking({
            let dir = dir.clone();
            move || record::save(&dir, &owner, &request, &clock)
        })
        .await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(target: "claude_code", session = %session_ref, %error,
                    "the session's warming state could not be saved");
            }
            Err(_) => {}
        }
        // Warming that stopped while the file was written leaves no file behind.
        let stopped = self
            .targets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .is_none_or(|target| target.generation != generation);
        if stopped {
            tokio::task::spawn_blocking(move || record::remove(&dir));
        }
    }

    /// Resume the warming of every session that saved its state before the module
    /// stopped, unless its cache expired since or the session ended.
    pub(super) async fn restore(self: Arc<Self>) {
        // The host names its sessions' folder once its runner is attached, which a module
        // start does before it starts the gateway; wait a little in case.
        let mut root = None;
        for _ in 0..60 {
            root = self.sessions.warm_root();
            if root.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let Some(root) = root else {
            return;
        };
        let found = match tokio::task::spawn_blocking(move || record::find(&root)).await {
            Ok(Ok(found)) => found,
            Ok(Err(error)) => {
                tracing::warn!(target: "claude_code", %error,
                    "the saved warming states could not be listed; no cache is kept warm before its session's next turn");
                return;
            }
            Err(_) => return,
        };
        for path in found {
            let path = match path {
                Ok(path) => path,
                Err(error) => {
                    tracing::warn!(target: "claude_code", %error,
                        "a session's folder could not be searched for a saved warming state; its cache is not kept warm before its next turn");
                    continue;
                }
            };
            let loaded = tokio::task::spawn_blocking({
                let path = path.clone();
                move || record::load(&path)
            })
            .await;
            let (session_ref, request, clock) = match loaded {
                Ok(Ok(loaded)) => loaded,
                Ok(Err(error)) => {
                    tracing::warn!(target: "claude_code", path = %path.display(), %error,
                        "a saved warming state could not be read; it is left in place");
                    continue;
                }
                Err(_) => continue,
            };
            let live = (self.now)().saturating_add(MARGIN_MS) < clock.expires_at_ms;
            // One that can't be told is armed: its first warm asks again before it goes out.
            if !live || self.sessions.warmable(&session_ref) == Ok(false) {
                tokio::task::spawn_blocking(move || record::remove_file(&path));
                continue;
            }
            let armed = self
                .targets
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&session_ref);
            // A real request since the start already armed it with newer facts.
            if armed {
                continue;
            }
            tracing::info!(target: "claude_code", session = %session_ref, warms = clock.warms,
                "warming resumes after the module's start");
            let generation = self.generations.fetch_add(1, Ordering::Relaxed) + 1;
            self.arm(&session_ref, generation, Arc::new(request), clock);
        }
    }
}

/// Delete the warming state that every session under the module's data folder `root` saved, so
/// that the next start warms nothing before a session's next turn. It was saved by a session
/// that is newer than the one a restore from the backup brings back. An error means that one can
/// still be there.
pub(crate) fn forget_saved_warming(
    root: &std::path::Path,
    kept: &std::collections::BTreeSet<String>,
) -> std::io::Result<()> {
    for file in record::find(&root.join("claude-code/sessions"))? {
        let file = file?;
        if !kept.is_empty() && record::session(&file).is_ok_and(|session| kept.contains(&session)) {
            continue;
        }
        record::delete(&file)?;
    }
    Ok(())
}

/// Why the session's cache request `policy` stops a warm due at `now`, with `clock`:
/// `Some(None)` when it no longer asks for warming (its caller knows, so nothing is
/// reported), `Some(Some(reason))` when a rule of its mode stops it, `None` when the warm
/// goes.
fn refusal(policy: Option<&Cache>, clock: &Clock, now: u64) -> Option<Option<&'static str>> {
    let mode = policy.map_or(KeepWarm::Off, Cache::keep_warm);
    let capped = clock.warms >= COUNT_CAP;
    match mode {
        KeepWarm::Off => Some(None),
        // Whether the run is still in progress is the caller's to check (`Warmer::fire`).
        KeepWarm::Auto | KeepWarm::ToolWaits => {
            (!affordable(clock.warms + 1, clock.ttl_ms)).then_some(Some(reasons::COST_CAP))
        }
        KeepWarm::Always => capped.then_some(Some(reasons::COUNT_CAP)),
        KeepWarm::Hours => {
            let inside = policy
                .and_then(|policy| policy.hours.as_ref())
                .and_then(|hours| in_hours(hours, now));
            if inside != Some(true) {
                Some(Some(reasons::OUTSIDE_HOURS))
            } else {
                capped.then_some(Some(reasons::COUNT_CAP))
            }
        }
        // A mode this build doesn't know.
        _ => Some(Some(reasons::UNSUPPORTED)),
    }
}

/// Whether `warms` warms since the last real request cost less than writing the cache
/// again once, at the lifetime `ttl_ms`.
fn affordable(warms: u32, ttl_ms: u64) -> bool {
    let rewrite = if ttl_ms > SHORT_MS {
        WRITE_LONG
    } else {
        WRITE_SHORT
    };
    u64::from(warms) * READ < rewrite
}

/// Whether `now_ms` lies in the window `hours`, in its zone: from `from` up to, not
/// including, `to`, across midnight when `to` comes first. `None` for a zone or a time
/// this build can't read.
fn in_hours(hours: &Hours, now_ms: u64) -> Option<bool> {
    let zone = jiff::tz::db().get(&hours.tz).ok()?;
    let at = jiff::Timestamp::from_millisecond(i64::try_from(now_ms).ok()?)
        .ok()?
        .to_zoned(zone);
    let minute = |text: &str| -> Option<i32> {
        let (hour, minute) = text.split_once(':')?;
        Some(hour.parse::<i32>().ok()? * 60 + minute.parse::<i32>().ok()?)
    };
    let (from, to) = (minute(&hours.from)?, minute(&hours.to)?);
    let now = i32::from(at.hour()) * 60 + i32::from(at.minute());
    Some(if from < to {
        from <= now && now < to
    } else {
        now >= from || now < to
    })
}

/// The warm of a request whose body is `body`: the same bytes, with `max_tokens` 0 so the
/// provider writes no answer, `stream` left out so the answer comes whole, a fixed
/// thinking budget left out (it can't fit in 0 tokens) and an `output_config` that asks
/// for a `format` left out. Adaptive thinking stays: Anthropic documents that a change of
/// thinking settings invalidates the cached messages. Every other byte is the request's
/// own, so the warm is identical to it up to each of its cache markers.
pub(super) fn warm_body(body: &[u8]) -> Result<Vec<u8>, scan::Malformed> {
    let root = scan::root(body)?;
    let top = scan::object(body, &root)?;
    let parsed = |member: &scan::Member| {
        serde_json::from_slice::<Value>(&body[member.value.clone()]).unwrap_or(Value::Null)
    };
    let mut edits = scan::Edits::default();
    let mut removed = Vec::new();
    for (index, member) in top.iter().enumerate() {
        match member.key.as_str() {
            "max_tokens" => edits.replace(member.value.clone(), b"0".to_vec()),
            "stream" => removed.push(index),
            "thinking" if parsed(member)["type"] == "enabled" => removed.push(index),
            "output_config" if parsed(member).get("format").is_some() => removed.push(index),
            _ => {}
        }
    }
    if scan::member(&top, "max_tokens").is_none() {
        let close = root.end - 1;
        let separator: &[u8] = if top.len() > removed.len() { b"," } else { b"" };
        edits.replace(close..close, [separator, b"\"max_tokens\":0"].concat());
    }
    let members: Vec<Span> = top
        .iter()
        .map(|member| member.start..member.value.end)
        .collect();
    for span in scan::removals(&members, &removed) {
        edits.remove(span);
    }
    edits.apply(body)
}
