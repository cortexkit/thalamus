//! How the turns of a chat ended that OpenCode failed or interrupted itself. OpenCode says it
//! only on the `idle` row that ends the turn, which the runner never stores, so the host keeps it
//! for the runner's question ([`Host::local_turn_ending`](crate::runner::host::Host::local_turn_ending)).
use super::{driver, Opencode2Host};
use crate::runner::host::TurnEnding;
use std::collections::HashMap;
use thalamus_harness::SessionId;

/// The most ended turns [`Opencode2Host::ended_turns`] keeps per session. Only the turn
/// of a run still active is ever asked about, which is one of the newest.
pub(super) const ENDED_TURNS_KEPT: usize = 8;

/// A turn OpenCode failed or interrupted itself ([`Opencode2Host::ended_turns`]).
pub(super) struct EndedTurn {
    /// The ids that may name the turn as the runner reads a run's newest prompt: the row
    /// that opened the turn, and the model or folder switch rows written during it, which
    /// the runner stores in the user role.
    prompts: Vec<String>,
    /// How the turn's `idle` row says it ended.
    ended: driver::IdleEnding,
    /// Whether the runner has the messages that were read with that row.
    stored: bool,
}

/// The newest turn among `kept` of `session` that the prompt `latest_user` names.
fn ended_turn<'a>(
    kept: &'a HashMap<String, Vec<EndedTurn>>,
    session: &SessionId,
    latest_user: Option<&str>,
) -> Option<&'a EndedTurn> {
    let latest_user = latest_user?;
    let mut turns = kept.get(&session.0)?.iter().rev();
    turns.find(|turn| turn.prompts.iter().any(|id| id == latest_user))
}

impl Opencode2Host {
    /// Whether the host keeps an ended turn of `native` ([`Self::ended_turns`]).
    pub(crate) fn keeps_ended_turns(&self, native: &str) -> bool {
        self.ended_turns.lock().unwrap().contains_key(native)
    }

    /// Take how turns of `native` ended, as a driver pass read them: for each turn, the
    /// ids that may name it ([`EndedTurn::prompts`]) and, when its last word is a failed
    /// or interrupted `idle` row, how that row says it ended. Such a turn is kept in place
    /// of what was kept for any of its ids; a turn that ended otherwise, or went on after
    /// such a row, drops it.
    pub(crate) fn turns_ended(
        &self,
        native: &str,
        ends: Vec<(Vec<String>, Option<driver::IdleEnding>)>,
    ) {
        let mut kept = self.ended_turns.lock().unwrap();
        let mut turns = kept.remove(native).unwrap_or_default();
        for (prompts, ended) in ends {
            turns.retain(|turn| !turn.prompts.iter().any(|id| prompts.contains(id)));
            if let Some(ended) = ended {
                turns.push(EndedTurn {
                    prompts,
                    ended,
                    stored: false,
                });
            }
        }
        let over = turns.len().saturating_sub(ENDED_TURNS_KEPT);
        turns.drain(..over);
        if !turns.is_empty() {
            kept.insert(native.to_owned(), turns);
        }
    }

    /// The runner has every message read with the ends that [`Self::turns_ended`] took.
    pub(crate) fn turns_stored(&self, native: &str) {
        if let Some(turns) = self.ended_turns.lock().unwrap().get_mut(native) {
            turns.iter_mut().for_each(|turn| turn.stored = true);
        }
    }

    /// How the newest kept turn of `session` that the prompt `latest_user` names ended.
    pub(super) fn turn_ended_as(
        &self,
        session: &SessionId,
        latest_user: Option<&str>,
    ) -> Option<TurnEnding> {
        let kept = self.ended_turns.lock().unwrap();
        let turn = ended_turn(&kept, session, latest_user)?;
        Some(match &turn.ended {
            driver::IdleEnding::Failed(error) => TurnEnding::Failed(Box::new(
                crate::runner::read::host_error(&crate::runner::read::opencode2_error(error)),
            )),
            driver::IdleEnding::Interrupted => TurnEnding::Interrupted,
        })
    }

    /// Whether the runner lacks messages that were read with that turn's end.
    pub(super) fn ended_turn_waits(&self, session: &SessionId, latest_user: Option<&str>) -> bool {
        let kept = self.ended_turns.lock().unwrap();
        ended_turn(&kept, session, latest_user).is_some_and(|turn| !turn.stored)
    }
}
