//! Opening a session's routes when the daemon says that its scope's epoch has ended.
//!
//! Every route the runner opens for a session goes through [`ScopeEpochs::open`]. A scope can
//! end and be registered again under a later epoch, and the daemon refuses each route under
//! the earlier one. Only such a refusal makes the runner ask the daemon which epoch is live
//! now (`scope.describe`), so an ordinary turn asks nothing. When a later epoch is live, the
//! session takes it over and the refused open is tried once more. A refused open sent
//! nothing, so nothing is sent twice.
//!
//! While no epoch is live, one task per scope repeats the question for as long as something
//! wants a route, and has the scope's runs ended once they have had none for
//! [`ENDED_AFTER`].

use crate::management::SessionScope;
use async_trait::async_trait;
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::Duration,
};
use subc_protocol::{
    error_codes::{SCOPE_ENDED, SCOPE_NOT_LIVE},
    scope::ScopeStamp,
    Principal,
};
use tokio::{
    sync::{watch, Notify},
    time::{timeout, Instant},
};

mod late_results;
pub(crate) use late_results::describes_chat;
pub use late_results::LegacyScope;

/// The wait after the first answer that names no live later epoch. It doubles with each
/// further one, up to [`LAST_WAIT`].
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LAST_WAIT: Duration = Duration::from_secs(15);

/// How long a run goes on without a live scope, once the scope's owner has registered its
/// scopes with the running daemon. Until then nothing is known of the scope (the owner can
/// take minutes after a restart), so that time doesn't count, and neither does any before it.
pub(crate) const ENDED_AFTER: Duration = Duration::from_secs(60);

/// The daemon answers from memory, so a longer wait means that it can't answer now.
const QUESTION_WAIT: Duration = Duration::from_secs(2);

/// How long a refused open waits for its session's record to take the later epoch. The open
/// doesn't need the record. An unbounded wait would never end if the opener itself held
/// the session's lock.
const RECORD_WAIT: Duration = Duration::from_secs(2);

/// Whether the daemon refused a route with `code` because the epoch named isn't live.
pub fn refused_for_epoch(code: &str) -> bool {
    matches!(
        code,
        SCOPE_ENDED | SCOPE_NOT_LIVE | "scope_parent_pending" | "scope_parent_ended"
    )
}

/// Whether `error` says so of a route's open, which proves that nothing was sent on it.
pub(crate) fn open_refused_for_epoch(error: &subc_client_rs::CallError) -> bool {
    error
        .route_open_refusal()
        .is_some_and(|body| refused_for_epoch(&body.code))
}

/// Why a question brought no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NoAnswer {
    /// The daemon doesn't serve `scope.describe`, or this process has no connection to ask on.
    NotServed,
    /// The question failed this time.
    Failed,
}

/// What the daemon says about a scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Described {
    /// The scope's stamp at its live epoch, or `None` while no epoch is live.
    pub live: Option<ScopeStamp>,
    /// Whether the scope's owner has registered its scopes since the daemon started, or never
    /// will because the daemon's settings don't name it.
    pub owner_synced: bool,
    /// Whether the daemon names this exact owner, without folding in aliases.
    pub owner_configured: bool,
    /// The daemon reports no scope and no owner registration is still outstanding.
    /// A scope reported as ended is not gone: its name may register again.
    pub gone: bool,
}

/// Asks the daemon about a scope.
#[async_trait]
pub trait Describe: Send + Sync {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<Described, NoAnswer>;
}

/// The runner's side: the sessions recorded under a scope, and their runs.
#[async_trait]
pub(crate) trait Sessions: Send + Sync {
    /// The agent of this root chat, if known. The outer option requires a usable root
    /// record that still names the recorded scope.
    fn legacy_late_agent(&self, _session: &str, _scope: &SessionScope) -> Option<Option<String>> {
        None
    }
    /// The scope that `stamp` names, if it is a later epoch of `refused` and stands for the
    /// same work. `None` leaves the sessions as they are.
    fn later(&self, refused: &SessionScope, stamp: &ScopeStamp) -> Option<SessionScope>;
    /// Record `later` for the sessions of the scope and for their live runs.
    async fn follow(&self, later: &SessionScope, stamp: &ScopeStamp);
    /// The live runs that `refused`, or an earlier epoch of it, is recorded for.
    fn live_runs(&self, refused: &SessionScope) -> Vec<LiveRun>;
    /// End `run`, whose scope has ended.
    async fn end_run(&self, refused: &SessionScope, run: &LiveRun);
    /// A parent that has not been verified is a temporary failure, not a closed scope.
    async fn parent_timed_out(&self, refused: &SessionScope, run: &LiveRun) {
        self.end_run(refused, run).await;
    }
    /// Do not reopen an account or spending route until the effective payer matches.
    async fn same_payer(&self, _scope: &SessionScope, _stamp: &ScopeStamp) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct LiveRun {
    pub session: String,
    pub run: String,
}

/// A scope whatever its epoch: the owner's module, and the ref.
type Key = (String, String);

fn key(scope: &SessionScope) -> Key {
    let owner = serde_json::to_string(&scope.owner).expect("a principal is JSON");
    (owner, scope.scope_ref.clone())
}

/// A scope whose epoch was refused. It exists as long as its task ([`ScopeEpochs::watch`]).
struct Refused {
    /// The latest epoch the daemon refused.
    scope: SessionScope,
    refused_at: Instant,
    /// An open was refused since the last question.
    wanted: bool,
    /// Nothing has shown the scope to be live since the last refusal. Only then does a live
    /// run keep the questions going.
    dead: bool,
    asking: bool,
    /// No question is asked before this.
    next: Instant,
    wait: Duration,
    /// The live epoch the last answer named, once the sessions follow it.
    later: Option<SessionScope>,
    /// Since when each live run is known to have no live scope ([`ENDED_AFTER`]).
    without: HashMap<LiveRun, Instant>,
    answered: watch::Sender<()>,
    wake: Arc<Notify>,
}

/// What a refused open does next.
enum Noted {
    /// Open under this epoch, which is known to be live.
    Later(SessionScope),
    /// Wait for the answer to the question under way, or about to be asked.
    Asked(watch::Receiver<()>),
    /// The last answer still counts, and named no later epoch.
    NotDue,
}

#[derive(Default)]
pub struct ScopeEpochs {
    describe: Arc<RwLock<Option<Arc<dyn Describe>>>>,
    sessions: RwLock<Option<std::sync::Weak<dyn Sessions>>>,
    refused: Mutex<HashMap<Key, Refused>>,
}

impl ScopeEpochs {
    pub(crate) fn for_another_runner(&self) -> Self {
        Self {
            describe: self.describe.clone(),
            ..Self::default()
        }
    }

    /// Ask through `describe` from now on. Without one, a refused open stays refused.
    pub fn ask_through(&self, describe: Arc<dyn Describe>) {
        *self
            .describe
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(describe);
    }

    pub(crate) fn attach_sessions(&self, sessions: std::sync::Weak<dyn Sessions>) {
        *self
            .sessions
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(sessions);
    }

    /// The stamp of the scope that `owner` and `scope_ref` name at its live epoch, whichever
    /// that is, `None` while none is live or the daemon doesn't serve the question.
    pub(crate) async fn live(
        &self,
        owner: &Principal,
        scope_ref: &str,
    ) -> Result<Option<ScopeStamp>, NoAnswer> {
        match self.described(owner, scope_ref).await {
            Ok(described) => Ok(described.live),
            Err(NoAnswer::NotServed) => Ok(None),
            Err(failed) => Err(failed),
        }
    }

    /// Whether the scope is live, at whichever epoch. `None` while that can't be said: the
    /// daemon gives no answer, or the scope's owner hasn't registered its scopes yet.
    pub(crate) async fn registered(&self, owner: &Principal, scope_ref: &str) -> Option<bool> {
        let described = self.described(owner, scope_ref).await.ok()?;
        let live = described.live.is_some();
        (live || described.owner_synced).then_some(live)
    }

    pub(crate) async fn described(
        &self,
        owner: &Principal,
        scope_ref: &str,
    ) -> Result<Described, NoAnswer> {
        let describe = self
            .describe
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(describe) = describe else {
            return Err(NoAnswer::NotServed);
        };
        let answer = timeout(QUESTION_WAIT, describe.describe(owner, scope_ref)).await;
        answer.unwrap_or(Err(NoAnswer::Failed))
    }

    /// Follow whatever `describe` names, without a runner: for tests of the routes themselves.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn follow_for_test(&self, describe: Arc<dyn Describe>) -> Arc<FollowedEpochs> {
        let followed = Arc::new(FollowedEpochs::default());
        let sessions: Arc<dyn Sessions> = followed.clone();
        self.ask_through(describe);
        self.attach_sessions(Arc::downgrade(&sessions));
        followed
    }

    /// Open a route with `attempt` under `scope`. If that is refused for the scope's epoch,
    /// as `refused` tells, and a later epoch is live, open it once more under that one.
    /// `refused` must be true only of an open that sent nothing.
    ///
    /// Never call it with the session's lock held: it can wait for the daemon, and the
    /// session's record changes under that lock.
    pub(crate) async fn open<T, E, F>(
        self: &Arc<Self>,
        scope: Option<&SessionScope>,
        refused: impl Fn(&E) -> bool,
        mut attempt: impl FnMut(Option<SessionScope>) -> F,
    ) -> Result<T, E>
    where
        F: Future<Output = Result<T, E>>,
    {
        let first = attempt(scope.cloned()).await;
        let Some(scope) = scope else {
            return first;
        };
        if first.is_ok() {
            self.opened(scope);
        }
        if !first.as_ref().is_err_and(&refused) {
            return first;
        }
        let Some(later) = self.later_epoch(scope).await else {
            return first;
        };
        let second = attempt(Some(later.clone())).await;
        if second.is_ok() {
            self.opened(&later);
        } else if second.as_ref().is_err_and(&refused) {
            // That epoch has ended meanwhile. The next open hears of a later one.
            self.note_refusal(&later);
        }
        second
    }

    fn refused(&self) -> MutexGuard<'_, HashMap<Key, Refused>> {
        self.refused.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A route opened under `scope`, so it is live, also when its owner registered the same
    /// epoch again.
    fn opened(&self, scope: &SessionScope) {
        let mut refused = self.refused();
        if refused.is_empty() {
            return;
        }
        if let Some(state) = refused.get_mut(&key(scope)) {
            if scope.epoch >= state.scope.epoch {
                state.dead = false;
                state.without.clear();
                state.wait = FIRST_WAIT;
            }
        }
    }

    /// The live epoch later than `scope`, whose open was just refused. Opens refused while a
    /// question is under way share its answer.
    async fn later_epoch(self: &Arc<Self>, scope: &SessionScope) -> Option<SessionScope> {
        match self.note_refusal(scope) {
            Noted::Later(later) => Some(later),
            Noted::Asked(mut answered) => {
                // An error means that the task has ended without an answer.
                answered.changed().await.ok()?;
                let refused = self.refused();
                let later = refused.get(&key(scope))?.later.as_ref()?;
                (later.epoch > scope.epoch).then(|| later.clone())
            }
            Noted::NotDue => None,
        }
    }

    /// Record that an open under `scope` was refused, and have the daemon asked if a question
    /// is due.
    fn note_refusal(self: &Arc<Self>, scope: &SessionScope) -> Noted {
        let key = key(scope);
        let mut refused = self.refused();
        let now = Instant::now();
        let state = refused.entry(key.clone()).or_insert_with(|| {
            tokio::spawn(self.clone().watch(key));
            Refused {
                scope: scope.clone(),
                refused_at: now,
                wanted: true,
                dead: true,
                asking: false,
                next: now,
                wait: FIRST_WAIT,
                later: None,
                without: HashMap::new(),
                answered: watch::Sender::new(()),
                wake: Arc::default(),
            }
        });
        // An opener can still name the epoch before the one its session follows by now.
        if let Some(later) = state.later.as_ref().filter(|l| l.epoch > scope.epoch) {
            return Noted::Later(later.clone());
        }
        if scope.epoch > state.scope.epoch {
            state.scope = scope.clone();
        }
        state.refused_at = now;
        state.wanted = true;
        state.dead = true;
        if !state.asking && now < state.next {
            return Noted::NotDue;
        }
        state.wake.notify_one();
        Noted::Asked(state.answered.subscribe())
    }

    /// An accepted prompt cannot start while its scope has no live epoch. Use the
    /// same wait and ending as a route refused because its scope ended.
    pub(crate) fn start_waits_for_live(self: &Arc<Self>, scope: &SessionScope) {
        self.note_refusal(scope);
    }

    /// Ask about one scope for as long as something wants a route under it.
    async fn watch(self: Arc<Self>, key: Key) {
        while let Some((next, wake)) = self.next_look(&key) {
            tokio::select! {
                () = tokio::time::sleep_until(next) => {}
                // A refused open that found a question due.
                () = wake.notified() => {}
            }
            let Some(scope) = self.question_due(&key) else {
                continue;
            };
            if !self.ask(&key, &scope).await {
                return;
            }
        }
    }

    /// When to look again whether a question is due. `None`, with the scope forgotten, once
    /// nothing has wanted a route under it for a while.
    fn next_look(&self, key: &Key) -> Option<(Instant, Arc<Notify>)> {
        let live = self.has_dead_runs(key)?;
        let mut refused = self.refused();
        let state = refused.get(key)?;
        if live || state.wanted {
            return Some((state.next, state.wake.clone()));
        }
        // Keep the waits so far for an open that comes again and again.
        let forget = state.refused_at + LAST_WAIT.max(state.wait);
        if Instant::now() < forget {
            return Some((forget, state.wake.clone()));
        }
        refused.remove(key);
        None
    }

    /// The scope to ask about now, or `None` when it's too early or nothing wants a route
    /// under it.
    fn question_due(&self, key: &Key) -> Option<SessionScope> {
        let live = self.has_dead_runs(key)?;
        let mut refused = self.refused();
        let state = refused.get_mut(key)?;
        if !(live || state.wanted) || Instant::now() < state.next {
            return None;
        }
        state.asking = true;
        state.wanted = false;
        Some(state.scope.clone())
    }

    /// Whether a run waits for the scope to come back. `None` when the scope is forgotten.
    fn has_dead_runs(&self, key: &Key) -> Option<bool> {
        let scope = {
            let refused = self.refused();
            let state = refused.get(key)?;
            if !state.dead {
                return Some(false);
            }
            state.scope.clone()
        };
        // The runs are read from the store, so not under this lock.
        let sessions = self.sessions();
        Some(sessions.is_some_and(|sessions| !sessions.live_runs(&scope).is_empty()))
    }

    /// Ask once, and act on the answer. False when the daemon can't be asked at all; the scope
    /// is forgotten then.
    async fn ask(&self, key: &Key, scope: &SessionScope) -> bool {
        let describe = self
            .describe
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let question = async {
            match &describe {
                Some(describe) => describe.describe(&scope.owner, &scope.scope_ref).await,
                None => Err(NoAnswer::NotServed),
            }
        };
        let answer = timeout(QUESTION_WAIT, question)
            .await
            .unwrap_or(Err(NoAnswer::Failed));
        if answer == Err(NoAnswer::NotServed) {
            self.refused().remove(key);
            return false;
        }
        let described = answer.as_ref().ok();
        let owner_synced = described.is_some_and(|described| described.owner_synced);
        let sessions = self.sessions();
        let stamp = described.and_then(|described| described.live.as_ref());
        let pending = stamp.is_some_and(|s| {
            s.billed_to_parent
                && matches!(
                    s.parent_state,
                    None | Some(subc_protocol::scope::ParentState::Pending)
                )
        });
        let live = match (stamp, sessions.as_ref()) {
            (Some(s), _)
                if s.billed_to_parent
                    && s.parent_state != Some(subc_protocol::scope::ParentState::Linked) =>
            {
                None
            }
            (Some(s), Some(sessions)) if !sessions.same_payer(scope, s).await => None,
            _ => stamp,
        };
        let later = live
            .zip(sessions.as_ref())
            .and_then(|(stamp, sessions)| sessions.later(scope, stamp));
        tracing::info!(target: "runner", scope_ref = %scope.scope_ref, epoch = scope.epoch,
            live_epoch = live.map(|stamp| stamp.scope_epoch), answered = answer.is_ok(),
            owner_synced, followed = later.is_some(),
            "asked the daemon which epoch of a scope is live");
        if let (Some(later), Some(sessions), Some(stamp)) = (&later, &sessions, live) {
            let mut follow = std::pin::pin!(sessions.follow(later, stamp));
            let recorded = timeout(RECORD_WAIT, &mut follow).await.is_ok();
            self.answered(key, Some(later.clone()), true);
            if !recorded {
                follow.await;
            }
            return true;
        }
        // The refused epoch itself can be live again: its owner registered it once more.
        let same = live.is_some_and(|stamp| stamp.scope_epoch == scope.epoch);
        self.answered(key, None, same);
        if let Some(sessions) = sessions.filter(|_| !same) {
            let live = sessions.live_runs(scope);
            let over = self.without_scope(key, live, owner_synced);
            let ends = over.iter().map(|run| {
                if pending {
                    sessions.parent_timed_out(scope, run)
                } else {
                    sessions.end_run(scope, run)
                }
            });
            futures_util::future::join_all(ends).await;
        }
        true
    }

    /// Hand an answer to the opens that wait for it, and plan the next question.
    fn answered(&self, key: &Key, later: Option<SessionScope>, live: bool) {
        let mut refused = self.refused();
        let Some(state) = refused.get_mut(key) else {
            return;
        };
        if live {
            state.dead = false;
            state.without.clear();
        }
        if later.is_some() {
            state.wait = FIRST_WAIT;
        }
        state.later = later;
        state.asking = false;
        let next = Instant::now() + state.wait;
        state.next = state
            .without
            .values()
            .map(|since| *since + ENDED_AFTER)
            .filter(|deadline| *deadline > Instant::now())
            .min()
            .map_or(next, |deadline| deadline.min(next));
        state.wait = (state.wait * 2).min(LAST_WAIT);
        state.answered.send_replace(());
    }

    /// Note that `live` have no live scope, and answer those for which that has been so for
    /// [`ENDED_AFTER`]. The time starts again whenever the owner isn't known to have
    /// registered its scopes.
    fn without_scope(&self, key: &Key, live: Vec<LiveRun>, owner_synced: bool) -> Vec<LiveRun> {
        let mut refused = self.refused();
        let Some(state) = refused.get_mut(key) else {
            return Vec::new();
        };
        if !owner_synced {
            state.without.clear();
            return Vec::new();
        }
        let now = Instant::now();
        state.without.retain(|run, _| live.contains(run));
        live.into_iter()
            .filter(|run| {
                let since = *state.without.entry(run.clone()).or_insert(now);
                now.duration_since(since) >= ENDED_AFTER
            })
            .collect()
    }

    fn sessions(&self) -> Option<Arc<dyn Sessions>> {
        self.sessions
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()?
            .upgrade()
    }
}

/// The epochs followed since [`ScopeEpochs::follow_for_test`]. Dropping it stops the following.
#[cfg(any(test, feature = "test-seams"))]
#[derive(Default)]
pub struct FollowedEpochs(Mutex<Vec<u64>>);

#[cfg(any(test, feature = "test-seams"))]
impl FollowedEpochs {
    pub fn epochs(&self) -> Vec<u64> {
        self.0.lock().unwrap().clone()
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[async_trait]
impl Sessions for FollowedEpochs {
    fn later(&self, refused: &SessionScope, stamp: &ScopeStamp) -> Option<SessionScope> {
        crate::runner::newer_scope(Some(refused), Some(stamp))
            .filter(|later| later.epoch > refused.epoch)
    }
    async fn follow(&self, later: &SessionScope, _stamp: &ScopeStamp) {
        self.0.lock().unwrap().push(later.epoch);
    }
    fn live_runs(&self, _: &SessionScope) -> Vec<LiveRun> {
        Vec::new()
    }
    async fn end_run(&self, _: &SessionScope, _: &LiveRun) {}
}

#[cfg(test)]
#[path = "scope_epochs_tests.rs"]
pub(crate) mod tests;
