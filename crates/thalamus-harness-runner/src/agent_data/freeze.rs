//! Process-local admission and the durable freeze share a single writer boundary.

use super::cuts;
use crate::{runner::Refusal, Error};
use cortexkit_role_llm_runner::{
    errors::SESSION_HELD_ELSEWHERE, session_retention::SessionHeldElsewhereDetail,
};
use cortexkit_store::SqliteStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard},
};

pub(crate) const CODE: &str = "session_moving";
/// The refusal while a chat is brought back from the backup. It may be repeated.
pub const RESTORING: &str = "session_restoring";
/// The refusal for a chat whose messages are neither here nor in the backup.
pub const NOT_BACKED_UP: &str = "session_not_backed_up";
/// When a caller may repeat what was refused with [`RESTORING`].
const RESTORING_RETRY_MS: u64 = 5_000;

#[derive(Clone, Debug)]
pub enum Frozen {
    Moving(String),
    Closed(SessionHeldElsewhereDetail),
    Returning(Returning),
}

/// Why a chat whose harness data are missing takes no work
/// ([`crate::agent_streams::bring_back`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Returning {
    /// It is being brought back, or waits for its turn.
    Restoring,
    /// No folder on this computer is known for it. It was in this one, on the computer that
    /// the backup is from.
    NeedsFolder(String),
    /// The computer that the backup is from still uses it, so it can't go on here yet.
    StillUsed,
    /// The last try failed for a reason that doesn't pass by itself. It is tried again.
    Failing,
    /// It is in use on another computer, with that computer's name if it is known.
    Elsewhere(Option<String>),
    /// The backup doesn't hold it, so it can't be brought back.
    NotBackedUp,
}

impl Returning {
    /// The name an app words the state by. `None` for a chat that isn't being brought back.
    fn reason(&self) -> Option<&'static str> {
        match self {
            Self::Restoring => Some("restoring"),
            Self::NeedsFolder(_) => Some("needs_folder"),
            Self::StillUsed => Some("still_used"),
            Self::Failing => Some("failing"),
            Self::Elsewhere(_) | Self::NotBackedUp => None,
        }
    }
}

impl Frozen {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Moving(_) => CODE,
            Self::Closed(_) | Self::Returning(Returning::Elsewhere(_)) => SESSION_HELD_ELSEWHERE,
            Self::Returning(
                Returning::Restoring
                | Returning::NeedsFolder(_)
                | Returning::StillUsed
                | Returning::Failing,
            ) => RESTORING,
            Self::Returning(Returning::NotBackedUp) => NOT_BACKED_UP,
        }
    }
}

impl std::fmt::Display for Frozen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Moving(cut) => write!(f, "session is frozen for agent-data cut {cut}"),
            Self::Closed(detail) if detail.archive.is_some() => {
                write!(f, "session is held in an archive")
            }
            Self::Returning(Returning::Elsewhere(Some(name))) => {
                write!(f, "This chat is in use on {name}.")
            }
            Self::Closed(_) | Self::Returning(Returning::Elsewhere(None)) => {
                write!(f, "session lives on another computer")
            }
            Self::Returning(Returning::NotBackedUp) => {
                write!(f, "This chat's messages are missing on this computer, and the backup doesn't hold them.")
            }
            Self::Returning(Returning::Restoring) => {
                write!(f, "This chat is being brought back from the backup.")
            }
            Self::Returning(Returning::NeedsFolder(folder)) => {
                write!(f, "Choose a folder for this chat on this computer to bring it back. Its previous folder was {folder}.")
            }
            Self::Returning(Returning::StillUsed) => {
                write!(f, "The computer that the backup is from still uses this chat. It comes back here a few minutes after CortexKit stops there.")
            }
            Self::Returning(Returning::Failing) => {
                write!(f, "This chat couldn't be brought back from the backup yet. CortexKit keeps trying.")
            }
        }
    }
}

impl std::error::Error for Frozen {}

impl From<Frozen> for Refusal {
    fn from(frozen: Frozen) -> Self {
        match frozen {
            Frozen::Moving(cut) => Self::new(
                CODE,
                "This agent is being moved between computers or between harnesses. Try again when the move is complete.",
                Some(serde_json::json!({"cutId": cut})),
            ),
            Frozen::Closed(ref detail) => Self::new(
                frozen.code(),
                &frozen.to_string(),
                serde_json::to_value(detail).ok(),
            ),
            Frozen::Returning(Returning::Elsewhere(_)) => Self::new(
                frozen.code(),
                &frozen.to_string(),
                serde_json::to_value(SessionHeldElsewhereDetail::new()).ok(),
            ),
            Frozen::Returning(Returning::NotBackedUp) => {
                Self::new(frozen.code(), &frozen.to_string(), None)
            }
            Frozen::Returning(ref why) => {
                let mut detail = serde_json::json!({
                    "retry_after_ms": RESTORING_RETRY_MS,
                    "reason": why.reason(),
                });
                if let Returning::NeedsFolder(folder) = why {
                    detail["folder"] = folder.as_str().into();
                }
                Self::new(frozen.code(), &frozen.to_string(), Some(detail))
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Work {
    Write,
    Compaction,
    Tool,
}

#[derive(Clone, Default)]
pub struct Gate(Option<Arc<Mutex<State>>>);

#[derive(Default)]
struct State {
    frozen: BTreeMap<String, String>,
    holds: BTreeMap<String, String>,
    /// The chats that live on another computer or in an archive, with what callers are told.
    /// A move closed the copy here, which its freeze says, or the restored record that waited
    /// for the chat was deleted, which its row on the bring-back list says.
    closed: BTreeMap<String, SessionHeldElsewhereDetail>,
    returning: BTreeMap<String, Returning>,
    /// The waiting chats whose records are written now by the work that brings them back
    /// ([`Gate::write_return`]) or by their deletion ([`Gate::stop_returning`]). Nobody else is
    /// let in yet.
    settling: BTreeMap<String, Stage>,
    /// The waiting chats that a move brings here, with the cuts that do, from the first
    /// `import` of a cut until it is activated or aborted. The bring-back task leaves them alone.
    arriving: BTreeMap<String, BTreeSet<String>>,
    active: BTreeMap<Arc<str>, [usize; 3]>,
}

#[derive(Clone, Copy)]
pub(crate) enum Blocked {
    Frozen,
    Active(Work),
}

impl State {
    fn pending(&self, session: &str) -> Option<Work> {
        let counts = self.active.get(session)?;
        if counts[Work::Compaction as usize] > 0 {
            Some(Work::Compaction)
        } else if counts[Work::Tool as usize] > 0 {
            Some(Work::Tool)
        } else {
            Some(Work::Write)
        }
    }

    fn blocked(&self, session: &str, same_cut: Option<&str>) -> Option<Blocked> {
        self.blocked_for_freeze(session, same_cut, false)
    }

    fn blocked_for_freeze(
        &self,
        session: &str,
        same_cut: Option<&str>,
        may_end_wait: bool,
    ) -> Option<Blocked> {
        if self.closed.contains_key(session)
            || (!may_end_wait && self.returning.contains_key(session))
            || (may_end_wait
                && (self.settling.contains_key(session) || self.arriving.contains_key(session)))
            || self
                .frozen
                .get(session)
                .or_else(|| self.holds.get(session))
                .is_some_and(|cut| Some(cut.as_str()) != same_cut)
        {
            Some(Blocked::Frozen)
        } else {
            self.pending(session).map(Blocked::Active)
        }
    }

    fn check(&self, session: &str) -> Result<(), Frozen> {
        if let Some(detail) = self.closed.get(session) {
            Err(Frozen::Closed(detail.clone()))
        } else if let Some(cut) = self.frozen.get(session) {
            Err(Frozen::Moving(cut.clone()))
        } else if self.settling.contains_key(session) {
            Ok(())
        } else {
            self.check_returned(session)
        }
    }

    fn check_returned(&self, session: &str) -> Result<(), Frozen> {
        match self.returning.get(session) {
            Some(why) => Err(Frozen::Returning(why.clone())),
            None => Ok(()),
        }
    }

    fn check_intake(&self, session: &str) -> Result<(), Frozen> {
        self.check(session)?;
        match self.holds.get(session) {
            Some(cut) => Err(Frozen::Moving(cut.clone())),
            None => Ok(()),
        }
    }
}

impl Gate {
    pub(crate) fn load(store: &SqliteStore) -> Result<Self, Error> {
        let frozen = cuts::active_freezes(store)?;
        let holds = store.with_read(crate::runner::harness_move::active_holds)?;
        let mut closed = cuts::closed_targets(store)?;
        for session in crate::agent_streams::bring_back::parked(store)? {
            closed
                .entry(session)
                .or_insert_with(SessionHeldElsewhereDetail::new);
        }
        Ok(Self(Some(Arc::new(Mutex::new(State {
            frozen,
            holds,
            closed,
            returning: crate::agent_streams::bring_back::waiting(store)?,
            settling: Default::default(),
            arriving: cuts::arriving(store)?,
            active: Default::default(),
        })))))
    }

    fn lock(&self) -> Option<MutexGuard<'_, State>> {
        self.0
            .as_ref()
            .map(|state| state.lock().unwrap_or_else(|p| p.into_inner()))
    }

    pub(crate) fn has_freezes(&self) -> bool {
        self.lock().is_some_and(|state| !state.frozen.is_empty())
    }

    pub(crate) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(crate) fn closed(&self, session: &str) -> bool {
        self.lock()
            .is_some_and(|state| state.closed.contains_key(session))
    }

    pub(crate) fn has_closed(&self) -> bool {
        self.lock().is_some_and(|state| !state.closed.is_empty())
    }

    pub(crate) fn closed_sessions(&self) -> Vec<String> {
        self.lock()
            .map(|state| state.closed.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// What the callers of `session` are told while it lives on another computer or in an
    /// archive. `None` for a chat that lives here, also while a move of it isn't final.
    pub(crate) fn elsewhere(&self, session: &str) -> Option<Frozen> {
        let state = self.lock()?;
        if let Some(detail) = state.closed.get(session) {
            return Some(Frozen::Closed(detail.clone()));
        }
        let why = state.returning.get(session)?;
        matches!(why, Returning::Elsewhere(_)).then(|| Frozen::Returning(why.clone()))
    }

    /// The chat `session`, which waited here while another computer has it, is deleted here.
    /// Nobody waits for it any more, but its name stays held.
    pub(crate) fn hold_deleted(&self, session: &str) {
        if let Some(mut state) = self.lock() {
            state.returning.remove(session);
            if !state.frozen.contains_key(session) {
                let held = state.closed.entry(session.to_owned());
                held.or_insert_with(SessionHeldElsewhereDetail::new);
            }
        }
    }

    /// Whether `session` is held as [`Self::hold_deleted`] says, and not by a move's freeze.
    pub(crate) fn is_deleted_wait(&self, session: &str) -> bool {
        self.lock().is_some_and(|state| {
            state.closed.contains_key(session) && !state.frozen.contains_key(session)
        })
    }

    /// The chat that [`Self::hold_deleted`] held lives on this computer again.
    pub(crate) fn end_deleted_wait(&self, session: &str) {
        if let Some(mut state) = self.lock() {
            if !state.frozen.contains_key(session) {
                state.closed.remove(session);
            }
        }
    }

    /// Why `session` waits for its harness data, while it does.
    pub(crate) fn returning(&self, session: &str) -> Option<Returning> {
        self.lock()?.returning.get(session).cloned()
    }

    /// Whether the chat may be used: nothing keeps it out, and its harness data are back whole.
    /// Whoever starts, observes or serves a chat asks this. [`Self::check`] also lets in what
    /// writes the records of a chat that is on its way back.
    pub(crate) fn check_served(&self, session: &str) -> Result<(), Frozen> {
        match self.lock() {
            Some(state) => {
                state.check(session)?;
                state.check_returned(session)
            }
            None => Ok(()),
        }
    }

    /// Whether the messages of a chat that is on its way back are being taken in now.
    pub(crate) fn settling(&self, session: &str) -> bool {
        self.lock()
            .is_some_and(|state| state.settling.get(session) == Some(&Stage::Intake))
    }

    /// Say why a chat waits. One that isn't waited for any more, because a move brought it or
    /// it was deleted, doesn't begin to wait again.
    pub(crate) fn set_returning(&self, session: &str, why: Returning) {
        if let Some(mut state) = self.lock() {
            if let Some(waits) = state.returning.get_mut(session) {
                *waits = why;
            }
        }
    }

    /// Close a chat whose data are being written back, although nobody waited for them.
    pub(crate) fn begin_returning(&self, session: &str) {
        if let Some(mut state) = self.lock() {
            let waits = state.returning.entry(session.to_owned());
            waits.or_insert(Returning::Restoring);
        }
    }

    /// Hold a live chat only if no operation that could write to it has already entered.
    pub(crate) fn hold_for_restore(&self, session: &str, why: Returning) -> bool {
        let Some(mut state) = self.lock() else {
            return false;
        };
        if state.blocked(session, None).is_some() {
            return false;
        }
        state.returning.insert(session.to_owned(), why);
        true
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn wait_for_test(&self, session: &str, why: Returning) {
        let mut state = self.lock().expect("a gate with a store");
        state.returning.insert(session.to_owned(), why);
    }

    /// Keep the bring-back task away from `session`, because `cut` brings it. Called inside
    /// the store's writer. `None` while the chat's data are being written; else whether this
    /// call was the first of the cut.
    pub(crate) fn arrive(&self, cut: &str, session: &str) -> Option<bool> {
        let Some(mut state) = self.lock() else {
            return Some(false);
        };
        if state.active.contains_key(session) {
            return None;
        }
        let cuts = state.arriving.entry(session.to_owned()).or_default();
        Some(cuts.insert(cut.to_owned()))
    }

    /// `cut` doesn't bring `session` any more, or not any chat when none is named.
    pub(super) fn arrival_ended(&self, cut: &str, session: Option<&str>) {
        if let Some(mut state) = self.lock() {
            state.arriving.retain(|key, cuts| {
                if session.is_none_or(|session| session == key) {
                    cuts.remove(cut);
                }
                !cuts.is_empty()
            });
        }
    }

    /// Whether a move is bringing the waiting chat here.
    pub(crate) fn arriving(&self, session: &str) -> bool {
        self.lock()
            .is_some_and(|state| state.arriving.contains_key(session))
    }

    /// Let the store take the deletion of a chat that waits, which for everybody else goes on
    /// waiting: the deletion can fail. [`ReturnWrites::end_wait`] ends the wait once it is
    /// stored. `None` for a chat that doesn't wait. Refused while the chat's data are written,
    /// or a move brings them.
    pub(crate) fn stop_returning(&self, session: &str) -> Result<Option<ReturnWrites>, Frozen> {
        let activity = {
            let Some(mut state) = self.lock() else {
                return Ok(None);
            };
            if state.active.contains_key(session) || state.arriving.contains_key(session) {
                return Err(Frozen::Returning(Returning::Restoring));
            }
            if !state.returning.contains_key(session) {
                return Ok(None);
            }
            let key: Arc<str> = session.into();
            state.active.entry(key.clone()).or_default()[Work::Write as usize] += 1;
            state.settling.insert(session.to_owned(), Stage::Deletion);
            Activity(Some((self.clone(), key, Work::Write)))
        };
        Ok(Some(ReturnWrites {
            gate: self.clone(),
            session: session.to_owned(),
            _activity: activity,
        }))
    }

    /// The chat's harness data are there again, or it isn't waited for any more.
    pub(crate) fn returned(&self, session: &str) {
        if let Some(mut state) = self.lock() {
            state.returning.remove(session);
        }
    }

    pub(super) fn close<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a str>,
        detail: SessionHeldElsewhereDetail,
    ) {
        if let Some(mut state) = self.lock() {
            for key in keys {
                state.closed.insert(key.to_owned(), detail.clone());
            }
        }
    }

    pub(crate) fn blocked(&self, session: &str, same_cut: Option<&str>) -> Option<Blocked> {
        self.lock()?.blocked(session, same_cut)
    }

    /// Runner writes check this inside the store's writer, which also serializes freezes.
    pub fn check(&self, session: &str) -> Result<(), Frozen> {
        match self.lock() {
            Some(state) => state.check(session),
            None => Ok(()),
        }
    }

    /// A hold closes intake, but does not stop work already accepted by the runner.
    pub(crate) fn check_intake(&self, session: &str) -> Result<(), Frozen> {
        match self.lock() {
            Some(state) => state.check_intake(session),
            None => Ok(()),
        }
    }

    pub(crate) fn hold(&self, cut: &str, session: &str) -> Result<Reservation, Frozen> {
        let mut state = self
            .lock()
            .expect("only a move-enabled runner can hold intake");
        state.check_intake(session)?;
        state.holds.insert(session.to_owned(), cut.to_owned());
        Ok(Reservation {
            gate: self.clone(),
            added: vec![session.to_owned()],
            cut: cut.to_owned(),
            hold: true,
        })
    }

    /// An operation that can write outside a store transaction (for example, launch a
    /// harness run) remains visible to prepare across its awaits.
    pub(crate) fn enter(&self, session: &str, work: Work) -> Result<Activity, Frozen> {
        self.enter_work(session, work, false)
    }

    pub(crate) fn enter_intake(&self, session: &str, work: Work) -> Result<Activity, Frozen> {
        self.enter_work(session, work, true)
    }

    /// The work that brings a waiting chat's harness data back: the one thing its wait
    /// admits. A move still keeps it out, and so does the chat's deletion.
    pub(crate) fn enter_return(&self, session: &str) -> Result<Activity, Frozen> {
        let Some(state) = self.0.as_ref() else {
            return Ok(Activity(None));
        };
        let key: Arc<str> = session.into();
        let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
        match state.check(session) {
            Ok(()) | Err(Frozen::Returning(_)) => {}
            Err(frozen) => return Err(frozen),
        }
        if let Some(cut) = state.arriving.get(session).and_then(BTreeSet::first) {
            return Err(Frozen::Moving(cut.clone()));
        }
        if state.settling.get(session) == Some(&Stage::Deletion) {
            return Err(Frozen::Returning(Returning::Restoring));
        }
        state.active.entry(key.clone()).or_default()[Work::Write as usize] += 1;
        Ok(Activity(Some((self.clone(), key, Work::Write))))
    }

    /// [`Self::enter_return`], which also lets the store take writes to the chat's records
    /// until the answer is dropped.
    pub(crate) fn write_return(&self, session: &str, stage: Stage) -> Result<ReturnWrites, Frozen> {
        let activity = self.enter_return(session)?;
        if let Some(mut state) = self.lock() {
            state.settling.insert(session.to_owned(), stage);
        }
        Ok(ReturnWrites {
            gate: self.clone(),
            session: session.to_owned(),
            _activity: activity,
        })
    }

    fn enter_work(&self, session: &str, work: Work, intake: bool) -> Result<Activity, Frozen> {
        let Some(state) = self.0.as_ref() else {
            return Ok(Activity(None));
        };
        let key: Arc<str> = session.into();
        let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
        if intake {
            state.check_intake(session)?;
        } else {
            state.check(session)?;
        }
        state.active.entry(key.clone()).or_default()[work as usize] += 1;
        Ok(Activity(Some((self.clone(), key, work))))
    }

    /// Called only from the fenced writer, after checking durable busy state. Checking
    /// the in-memory activity counts and closing admission must be one critical section.
    pub(crate) fn reserve(
        &self,
        cut: &str,
        sessions: &[&str],
    ) -> Result<Reservation, Vec<(usize, Blocked)>> {
        self.reserve_freeze(cut, sessions, false)
    }

    /// Leaving a restored session can end its wait for the harness's copy of its
    /// messages, but must not interrupt a writer or a move bringing that copy here.
    pub(crate) fn reserve_for_left(
        &self,
        cut: &str,
        sessions: &[&str],
    ) -> Result<Reservation, Vec<(usize, Blocked)>> {
        self.reserve_freeze(cut, sessions, true)
    }

    fn reserve_freeze(
        &self,
        cut: &str,
        sessions: &[&str],
        may_end_wait: bool,
    ) -> Result<Reservation, Vec<(usize, Blocked)>> {
        let mut state = self
            .lock()
            .expect("only a move-enabled runner can reserve a freeze");
        let blocked: Vec<_> = sessions
            .iter()
            .enumerate()
            .filter_map(|(i, session)| {
                state
                    .blocked_for_freeze(session, Some(cut), may_end_wait)
                    .map(|reason| (i, reason))
            })
            .collect();
        if !blocked.is_empty() {
            return Err(blocked);
        }
        let mut added = Vec::new();
        for &session in sessions {
            if !state.frozen.contains_key(session) {
                state.frozen.insert(session.to_owned(), cut.to_owned());
                added.push(session.to_owned());
            }
        }
        Ok(Reservation {
            gate: self.clone(),
            added,
            cut: cut.to_owned(),
            hold: false,
        })
    }

    pub(crate) fn thaw<'a>(&self, cut: &str, sessions: impl IntoIterator<Item = &'a str>) {
        if let Some(mut state) = self.lock() {
            for session in sessions {
                if state.frozen.get(session).is_some_and(|owner| owner == cut) {
                    state.frozen.remove(session);
                    state.closed.remove(session);
                }
            }
        }
    }

    pub(crate) fn lift_hold(&self, cut: &str, session: &str) {
        if let Some(mut state) = self.lock() {
            if state.holds.get(session).is_some_and(|owner| owner == cut) {
                state.holds.remove(session);
            }
        }
    }
}

pub struct Activity(Option<(Gate, Arc<str>, Work)>);

impl Drop for Activity {
    fn drop(&mut self) {
        let Some((gate, session, work)) = &self.0 else {
            return;
        };
        let mut state = gate.lock().expect("entered move gate");
        let counts = state.active.get_mut(session).expect("entered move gate");
        counts[*work as usize] -= 1;
        if *counts == [0; 3] {
            state.active.remove(session);
        }
    }
}

/// What the records of a waiting chat are written for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// It gets its places on this computer. Its data aren't here yet.
    Places,
    /// Its data are here, and the messages in them that the runner's store doesn't hold yet
    /// are taken in.
    Intake,
    /// It is deleted, so nobody waits for its data any more.
    Deletion,
}

/// The records of a waiting chat may be written ([`Gate::write_return`]).
pub(crate) struct ReturnWrites {
    gate: Gate,
    session: String,
    _activity: Activity,
}

impl ReturnWrites {
    /// The chat's deletion is stored: it isn't waited for any more.
    pub(crate) fn end_wait(self) {
        self.gate.returned(&self.session);
    }
}

impl Drop for ReturnWrites {
    fn drop(&mut self) {
        if let Some(mut state) = self.gate.lock() {
            state.settling.remove(&self.session);
        }
    }
}

/// A provisional freeze rolls back on a failed transaction, but must not reopen a
/// session whose freeze was already durable before the retry.
pub(crate) struct Reservation {
    gate: Gate,
    added: Vec<String>,
    cut: String,
    hold: bool,
}

impl Reservation {
    pub(crate) fn committed(mut self) {
        self.added.clear();
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.hold {
            for session in &self.added {
                self.gate.lift_hold(&self.cut, session);
            }
        } else if !self.added.is_empty() {
            self.gate
                .thaw(&self.cut, self.added.iter().map(String::as_str));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_check_and_activity_cost() {
        use std::{hint::black_box, time::Instant};

        if std::env::var_os("THALAMUS_MEASURE_MOVE_GATE").is_none() {
            return;
        }
        let enabled = Gate(Some(Arc::new(Mutex::new(State::default()))));
        let disabled = Gate::default();
        let key = "a0f4e704988dc2e82b6c3e2476ae9b7c";
        const ITERATIONS: u32 = 200_000;
        for (name, gate) in [("enabled", enabled), ("disabled", disabled)] {
            let gate = black_box(gate);
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                black_box(gate.check(black_box(key))).unwrap();
            }
            let check = start.elapsed().as_nanos() / u128::from(ITERATIONS);
            let start = Instant::now();
            for _ in 0..ITERATIONS {
                drop(black_box(gate.enter(black_box(key), Work::Write).unwrap()));
            }
            let activity = start.elapsed().as_nanos() / u128::from(ITERATIONS);
            eprintln!("{name} gate: {ITERATIONS} calls each; check {check} ns, enter+drop {activity} ns per call (mean)");
        }
    }
}
