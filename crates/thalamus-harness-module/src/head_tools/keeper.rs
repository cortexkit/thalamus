//! Keeping a live session's routes to the providers that push it notices open while no
//! tool call does. A provider such as AFT pushes a session's notices (a background command
//! finished, still runs, or printed a line a watch asked for) on the route the session's
//! tool calls reach it by. Every such route closes when the module or the provider
//! restarts, and a session waiting idle on its background commands makes no call that
//! would open one again: the provider's completions would have nowhere to go, and the
//! session would never wake.
//!
//! So each live session hosted here has a keeper while its plan names, among its senders, a
//! provider whose tools its lane runs and whose manifest declares [`SESSION_NOTICES_V1`].
//! The keeper opens the route through the session's lane, exactly as a tool call does, so
//! the two share one route bound with the same identity and scope, and a provider that held
//! completions for the session while no route was open hands them over on it. A completion
//! handed over again on a later route is filtered by the runner's durable per-push
//! receipt, even if the provider offers it in a different batch.
//!
//! A keeper starts at module start for every live session hosted here, when a tool call
//! freezes a session's lane, and when a plan change replaces it. It reads its session's
//! record only when it starts, when a kept route closes, when told the session's lane was
//! replaced or let go, and every [`RECHECK`]. It stops once the session ended or expired,
//! runs on another host, or its plan names no such provider any more.
use super::HeadTools;
use crate::native_tools::{KeptRoute, Outcome};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;
use thalamus_harness::contract::SessionHandle;
use tokio::sync::Notify;
use tokio::time::Instant;

/// The capability a tool module's manifest lists in `capabilities.provides` when it pushes
/// a session's notices on the session's tool route, as AFT does.
pub(super) const SESSION_NOTICES_V1: &str = "session-notices/v1";

/// How long a keeper waits before opening a route again after it closed, or after an open
/// failed: [`FIRST_RETRY`] at first, doubling after each try up to [`LAST_RETRY`]. The wait
/// starts again from [`FIRST_RETRY`] once a route stayed open for [`LAST_RETRY`].
pub(super) const FIRST_RETRY: Duration = Duration::from_secs(1);
pub(super) const LAST_RETRY: Duration = Duration::from_secs(60);
/// How often a keeper whose routes stay open reads its session's record again, to stop
/// once the session ended or its plan changed. A record can be hundreds of KB, so it is
/// read rarely; the lane's let-go pass tells the keeper of an ended session sooner.
const RECHECK: Duration = Duration::from_secs(5 * 60);
/// How often a keeper asks its routes whether they closed, besides learning it when a
/// route's pushes end: a route the daemon is closing reports so before its pushes end.
const ROUTE_CHECK: Duration = Duration::from_secs(5);
/// How long the daemon's list of the modules declaring [`SESSION_NOTICES_V1`] is reused.
const NOTICE_MODULES_FOR: Duration = Duration::from_secs(60);

/// Numbers each keeper, so one that stops never removes a newer one's place.
static KEEPER_IDS: AtomicU64 = AtomicU64::new(0);

/// A running keeper, as [`HeadTools`] holds it.
pub(super) struct Keeper {
    /// Wakes the keeper to read its session's record again now.
    wake: Arc<Notify>,
    /// How many times the keeper was asked to look again. One that found nothing to keep
    /// stops only if nobody asked since it read the record, so no request is lost.
    asked: Arc<AtomicU64>,
    id: u64,
}

/// The running keepers, by session reference.
pub(super) type Keepers = Mutex<BTreeMap<String, Keeper>>;
/// The modules the daemon listed as declaring [`SESSION_NOTICES_V1`], and when.
pub(super) type NoticeModules = Mutex<Option<(Instant, Arc<Vec<String>>)>>;

/// How a keeper hears that its session's lane was frozen or replaced.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Start {
    /// A tool call froze the session's lane: start a keeper if none runs. One already
    /// running keeps the lane's routes open, and isn't woken.
    Quiet,
    /// The session's lane was replaced: start a keeper if none runs, else wake it to read
    /// the session's record again now.
    Wake,
}

/// What a keeper keeps open, as its session's record said when last read.
struct Plan {
    /// The session as its host knows it, which its routes are bound for.
    handle: SessionHandle,
    /// The providers the plan names as senders that declare [`SESSION_NOTICES_V1`].
    providers: Vec<String>,
    read_at: Instant,
}

/// What reading a session's record found.
enum Reading {
    Keep(Plan),
    /// Nothing to keep: the session ended, expired or runs elsewhere, or its plan names no
    /// provider that pushes notices.
    Stop,
    /// The store or the daemon couldn't say now.
    Unknown,
}

/// Why a keeper stopped waiting on its open routes.
enum Woke {
    /// It was told to read its session's record again.
    Asked,
    /// [`RECHECK`] passed since it last read the record.
    Recheck,
    /// A route closed.
    Closed,
}

impl HeadTools {
    /// Start a keeper for every live session of this host whose plan names a notice
    /// provider among its senders, once, as the module starts. Without a host there are
    /// no sessions of its own to keep.
    pub(super) fn keep_at_start(&self) {
        if self.host.is_none() || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let tools = self.me.clone();
        tokio::spawn(async move {
            let Some(refs) = tools.upgrade().map(|tools| tools.runner.session_refs()) else {
                return;
            };
            let refs = match refs {
                Ok(refs) => refs,
                Err(error) => {
                    tracing::warn!(target: "head_tools", %error,
                        "sessions were not read: their notice routes open with their next tool call");
                    return;
                }
            };
            for reference in refs {
                let Some(tools) = tools.upgrade() else {
                    return;
                };
                match tools.read_plan(&reference).await {
                    Reading::Keep(plan) => tools.start(&reference, Some(plan), Start::Quiet),
                    // The keeper reads the record again until it can.
                    Reading::Unknown => tools.start(&reference, None, Start::Quiet),
                    Reading::Stop => {}
                }
            }
        });
    }

    /// Session `reference`'s lane was frozen or replaced: see that its keeper runs, as
    /// `start` says.
    pub(super) fn keep(&self, reference: &str, start: Start) {
        self.start(reference, None, start);
    }

    /// Wake session `reference`'s keeper, if one runs, to read the session's record again
    /// now: the runner no longer serves the session, and the keeper stops.
    pub(super) fn look_again(&self, reference: &str) {
        let keepers = self.keepers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(keeper) = keepers.get(reference) {
            keeper.asked.fetch_add(1, Ordering::SeqCst);
            keeper.wake.notify_one();
        }
    }

    fn start(&self, reference: &str, plan: Option<Plan>, start: Start) {
        if self.host.is_none() || tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let mut keepers = self.keepers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(keeper) = keepers.get(reference) {
            // Counted even when the keeper isn't woken: one about to stop for what it read
            // before then looks again.
            keeper.asked.fetch_add(1, Ordering::SeqCst);
            if start == Start::Wake {
                keeper.wake.notify_one();
            }
            return;
        }
        let keeper = Keeper {
            wake: Arc::default(),
            asked: Arc::default(),
            id: KEEPER_IDS.fetch_add(1, Ordering::Relaxed),
        };
        tokio::spawn(run(
            self.me.clone(),
            reference.to_owned(),
            keeper.id,
            keeper.wake.clone(),
            keeper.asked.clone(),
            plan,
        ));
        keepers.insert(reference.to_owned(), keeper);
    }

    /// Let keeper `id` of session `reference` go, unless it was asked to look again since
    /// it read the record (`seen`). Answers whether it may stop.
    fn unkeep(&self, reference: &str, id: u64, seen: u64) -> bool {
        let mut keepers = self.keepers.lock().unwrap_or_else(PoisonError::into_inner);
        match keepers.get(reference) {
            Some(keeper) if keeper.id == id => {
                if keeper.asked.load(Ordering::SeqCst) != seen {
                    return false;
                }
                keepers.remove(reference);
                true
            }
            // Another keeper has the place: this one is done.
            _ => true,
        }
    }

    /// What session `reference`'s record says to keep open: the routes to the providers
    /// its plan names as senders that push notices, while it is live and hosted here.
    async fn read_plan(&self, reference: &str) -> Reading {
        let Some(host) = &self.host else {
            return Reading::Stop;
        };
        let record = match self.runner.session(reference) {
            Ok(Some(record)) => record,
            Ok(None) => return Reading::Stop,
            Err(_) => return Reading::Unknown,
        };
        // As `Runner::runs_on` decides, from the record already read.
        let here = self
            .runner
            .host_of_harness(&record.harness)
            .is_some_and(|own| std::ptr::addr_eq(Arc::as_ptr(&own), Arc::as_ptr(host)));
        if !here || record.ended_reason.is_some() || record.expired_at.is_some() {
            return Reading::Stop;
        }
        let Some(handle) = record.host.clone() else {
            return Reading::Stop;
        };
        if record.senders.is_empty() || record.launch.scope.is_none() {
            return Reading::Stop;
        }
        let Some(notices) = self.notice_modules().await else {
            return Reading::Unknown;
        };
        let providers: Vec<String> = record
            .senders
            .iter()
            .map(|sender| sender.module.clone())
            .filter(|module| notices.contains(module))
            .collect();
        if providers.is_empty() {
            return Reading::Stop;
        }
        Reading::Keep(Plan {
            handle,
            providers,
            read_at: Instant::now(),
        })
    }

    /// The modules whose manifest declares [`SESSION_NOTICES_V1`], as the daemon lists
    /// them; `None` when it can't now.
    async fn notice_modules(&self) -> Option<Arc<Vec<String>>> {
        let cached = self
            .notice_modules
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some((read_at, modules)) = cached {
            if read_at.elapsed() < NOTICE_MODULES_FOR {
                return Some(modules);
            }
        }
        let Some(provider) = self.runner.plan_provider() else {
            // No daemon to reach providers through: no route can open.
            return Some(Arc::default());
        };
        match provider.modules_providing(SESSION_NOTICES_V1).await {
            Ok(modules) => {
                let modules = Arc::new(modules);
                *self
                    .notice_modules
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) =
                    Some((Instant::now(), modules.clone()));
                Some(modules)
            }
            Err(outcome) => {
                tracing::debug!(target: "head_tools", ?outcome,
                    "the modules that push session notices were not listed");
                None
            }
        }
    }

    /// The sessions a keeper runs for, by reference.
    #[cfg(test)]
    pub(crate) fn kept_sessions(&self) -> Vec<String> {
        let keepers = self.keepers.lock().unwrap_or_else(PoisonError::into_inner);
        keepers.keys().cloned().collect()
    }
}

/// Keep session `reference`'s routes to its notice providers open until it has none to
/// keep, starting from `plan` when the caller just read the record. Holds `tools` only
/// while it reads or opens, never while it waits, so tools let go of end their keepers.
async fn run(
    tools: Weak<HeadTools>,
    reference: String,
    id: u64,
    wake: Arc<Notify>,
    asked: Arc<AtomicU64>,
    mut plan: Option<Plan>,
) {
    let mut retry = FIRST_RETRY;
    let mut pause: Option<Duration> = None;
    loop {
        if let Some(pause) = pause.take() {
            tokio::select! {
                () = tokio::time::sleep(pause) => {}
                () = wake.notified() => plan = None,
            }
        }
        let Some(head) = tools.upgrade() else {
            return;
        };
        let seen = asked.load(Ordering::SeqCst);
        let current = match plan.take().filter(|plan| plan.read_at.elapsed() < RECHECK) {
            Some(current) => current,
            None => match head.read_plan(&reference).await {
                Reading::Keep(current) => current,
                Reading::Stop => {
                    if head.unkeep(&reference, id, seen) {
                        tracing::debug!(target: "head_tools", session = %reference,
                            "a session's notice routes are no longer kept open");
                        return;
                    }
                    continue;
                }
                Reading::Unknown => {
                    pause = Some(next(&mut retry));
                    continue;
                }
            },
        };
        // The lane a tool call would use, frozen as a tool call freezes it.
        let lane = match head
            .frozen_lane(&reference, &current.handle.native_id.0)
            .await
        {
            Ok((lane, _)) => lane,
            Err(why) => {
                tracing::debug!(target: "head_tools", session = %reference, why,
                    "a session's lane was not frozen for its notice routes; it is tried again");
                plan = Some(current);
                pause = Some(next(&mut retry));
                continue;
            }
        };
        let serving = lane.tool_modules();
        let providers: Vec<&String> = current
            .providers
            .iter()
            .filter(|provider| serving.contains(provider))
            .collect();
        if providers.is_empty() {
            if head.unkeep(&reference, id, seen) {
                return;
            }
            continue;
        }
        let mut kept = Vec::new();
        let mut failed = false;
        // A lane that was let go answers `Cancelled`: the session may have ended.
        let mut reread = false;
        for provider in providers {
            match lane
                .keep_route(
                    head.notice_target(&reference),
                    current.handle.clone(),
                    provider,
                )
                .await
            {
                Ok(route) => kept.push(route),
                Err(outcome) => {
                    tracing::debug!(target: "head_tools", session = %reference, provider = %provider,
                        ?outcome, retry_s = retry.as_secs(), "a notice route didn't open; it is tried again");
                    reread |= matches!(outcome, Outcome::Cancelled);
                    failed = true;
                }
            }
        }
        drop(lane);
        drop(head);
        if failed {
            if !reread {
                plan = Some(current);
            }
            pause = Some(next(&mut retry));
            continue;
        }
        let opened_at = Instant::now();
        let woke = watch(&mut kept, &wake, current.read_at + RECHECK).await;
        if opened_at.elapsed() >= LAST_RETRY {
            retry = FIRST_RETRY;
        }
        if matches!(woke, Woke::Closed) {
            tracing::debug!(target: "head_tools", session = %reference, retry_s = retry.as_secs(),
                "a kept notice route closed; it opens again");
            pause = Some(next(&mut retry));
        }
    }
}

/// The wait before the next try, which doubles `retry` for the try after it, up to
/// [`LAST_RETRY`].
fn next(retry: &mut Duration) -> Duration {
    let now = *retry;
    *retry = (now * 2).min(LAST_RETRY);
    now
}

/// Wait on `kept`, never empty, until a route closes, the keeper is woken, or `recheck`.
async fn watch(kept: &mut [KeptRoute], wake: &Notify, recheck: Instant) -> Woke {
    loop {
        if kept.iter().any(KeptRoute::closed) {
            return Woke::Closed;
        }
        let ended =
            futures_util::future::select_all(kept.iter_mut().map(|route| Box::pin(route.ended())));
        tokio::select! {
            () = wake.notified() => return Woke::Asked,
            () = tokio::time::sleep_until(recheck) => return Woke::Recheck,
            _ = ended => {}
            () = tokio::time::sleep(ROUTE_CHECK) => {}
        }
    }
}
