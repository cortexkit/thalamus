//! Dropping the unfinished reply of a stopped run (llm-runner §6.2, `stopped_reply`).
//!
//! What a chat shows as part of the conversation is what the model has. When a person stops
//! an answer, the part that had arrived belongs to neither: the session holds no entry of it,
//! it takes no number, and no later request carries it. A harness still keeps that part in
//! its own store, so the id it has there goes on the session's list of left-out messages
//! (`SessionRecord::excluded_message_ids`), which every read, fork, export and request path
//! already goes by.
//!
//! The provider bills what it produced before the stop. So the step is counted as if its
//! reply had been stored: its record in `harness_runner_stopped_step`, its `step.finished`
//! event and its place in the totals of its run and its session.
use super::{store, RunRecord, Runner, SessionRecord};
use crate::bridge::shim_v4::{Message, StepFacts};

/// The capability group that says so in `role.describe`. The pinned contract library has no
/// name for it before 0.10.70.
pub(crate) const GROUP: &str = "stopped_reply";

/// Whether `harness` leaves a stopped reply's unfinished part out of the chat.
pub(crate) fn declared(harness: &str) -> bool {
    use super::host::{ANTIGRAVITY, CLAUDE_CODE, OPENCODE2, PI};
    [OPENCODE2, PI, CLAUDE_CODE, ANTIGRAVITY].contains(&harness)
}

/// A model reply that its host wrote as ended by a stop, or never finished before the
/// program that wrote it was gone. The host reads that from its own store; a reply that
/// ended by itself in the moment of the stop is not one.
pub struct StoppedReply<'a> {
    /// The history line the host read the reply for.
    pub lineage: &'a str,
    /// The reply as intake would have stored it.
    pub message: Message,
    /// What the host knows of the reply beside its body.
    pub facts: Option<StepFacts>,
    /// The run the reply belongs to, where the messages stored before it don't tell: a turn
    /// that Pi started over a prompt it had stored earlier. `None` where they do.
    pub run: Option<String>,
    /// The ids to put on the list: every id the harness's store has a part of the reply
    /// under. A harness that writes a reply in several rows names each of them.
    pub ids: Vec<String>,
}

impl Runner {
    /// Leave `reply` out of the session for good, and count its step. The host calls this
    /// with the messages before the reply already stored and none of those after it, and
    /// before anything lets the run end.
    ///
    /// Answers `false`, with nothing changed, for a reply that stays an ordinary message:
    /// - its run wasn't stopped, or the module had already ended that run another way;
    /// - the session holds it already, stored by a version that kept such replies. Leaving
    ///   it out now would change requests that already went out;
    /// - one of its calls was handed to a tool: the model has to know what was done.
    ///
    /// `read_at` is where the hand-outs of calls stood when the host read the reply, as for
    /// [`Runner::batch_read_at`].
    pub async fn drop_stopped_reply(
        &self,
        session_ref: &str,
        mut reply: StoppedReply<'_>,
        read_at: super::DispatchMark,
    ) -> Result<bool, &'static str> {
        let _guard = self.bridge_lock(session_ref).await?;
        let session = self
            .session(session_ref)
            .map_err(super::window::unreadable!())?
            .ok_or("session_missing")?;
        if session.lineage != reply.lineage {
            return Err("reopen");
        }
        if session.expired_at.is_some() {
            return Err("session_expired");
        }
        if session.parked {
            return Err("host_parked");
        }
        if session.harness == super::host::PI {
            super::window_ingest::pi_served(&mut reply.message)?;
        }
        let codec =
            store::entry_codec::for_session(&session).map_err(super::window::unreadable!())?;
        let mid = reply.message.mid.as_str();
        let mut entry = store::entry_codec::decode_with_id(codec, &reply.message.message, mid);
        if entry.mid != Some(mid) || entry.role != Some("assistant") {
            return Err("invalid_message");
        }
        if let Some(facts) = &reply.facts {
            super::window_ingest::fill_step_facts(&mut entry.run_facts, facts);
        }
        // Not a stopped reply, whatever the host took it for: it has its answer.
        if entry.run_facts.completed_step {
            return Ok(false);
        }
        let mut ids = reply.ids;
        if ids.is_empty() {
            ids.push(mid.to_owned());
        }
        let keys = super::call_identity::CallKeys::of(&session);
        let now = self.now();
        let dropped = self
            .store
            .write(session_ref, |tx| {
                let Some(mut session) = tx.session::<SessionRecord>()? else {
                    return Ok(false);
                };
                let owner = match (reply.run, entry.parent_mid) {
                    (Some(run), _) => Some(run),
                    (None, Some(parent)) => tx.mid_owner(parent)?.map(|(run, _)| run),
                    (None, None) => None,
                };
                // Hosts whose replies don't name the prompt they answer: the reply belongs
                // to the turn stored last, as intake decides it.
                let owner = match owner {
                    Some(owner) => Some(owner),
                    None => tx.newest_entry_run(&session.lineage)?.flatten(),
                };
                let Some(run) = owner
                    .map(|owner| tx.run_state::<RunRecord>(&owner))
                    .transpose()?
                    .flatten()
                    .filter(was_stopped)
                else {
                    return Ok(false);
                };
                for id in ids.iter().map(String::as_str).chain([mid]) {
                    if tx.entry_by_mid(&session.lineage, id)?.is_some()
                        || tx.message_assignment(id)?.is_some()
                        || was_handed_out(tx, &keys, id)?
                    {
                        return Ok(false);
                    }
                }
                let before = session.excluded_message_ids.len();
                session.excluded_message_ids.extend(ids.iter().cloned());
                if session.excluded_message_ids.len() != before {
                    tx.put_session(&session, now)?;
                }
                tx.count_dropped_reply(&super::step_events::RecordedStep {
                    lineage: &session.lineage,
                    ordinal: tx.entry_catalog(&session.lineage)?.end,
                    mid,
                    run_id: &run.run_id,
                    row: entry.value,
                    facts: &entry.run_facts,
                })?;
                super::subscribe::drop_live_message(tx, mid)?;
                Ok(true)
            })
            .map_err(super::window::unreadable!())?;
        if !dropped {
            return Ok(false);
        }
        // The calls handed out before the reply was read belong to the steps before it, as
        // when a reply is stored.
        if entry.run_facts.step {
            self.dispatched_calls.forget_before(session_ref, read_at);
        }
        // Readers are told nothing: they may keep showing the words they had, and the end
        // of the run says that no stored message follows. One that attaches from now on
        // gets none of them.
        self.drop_display(session_ref, mid);
        tracing::info!(target: "runner", session = session_ref, mid,
            "the unfinished reply of a stopped run is left out of the session");
        Ok(true)
    }
}

impl Runner {
    /// Leave message `id` of the harness's store, its own sentence about a stop, out of the
    /// session for good: the model isn't told about a stop. Answers `false`, with nothing
    /// changed, when no caller stopped the turn it was written in. The host asks before
    /// anything after the sentence is stored.
    pub async fn leave_out_stop_note(
        &self,
        session_ref: &str,
        id: &str,
    ) -> Result<bool, &'static str> {
        let _guard = self.bridge_lock(session_ref).await?;
        let now = self.now();
        self.store
            .write(session_ref, |tx| {
                let Some(mut session) = tx.session::<SessionRecord>()? else {
                    return Ok(false);
                };
                // A stop can come before the run's prompt is stored, or be read only after
                // the run has ended.
                let mut stopped = tx
                    .live_runs::<RunRecord>()?
                    .iter()
                    .any(|run| run.cancel_requested);
                if !stopped {
                    stopped = match tx.newest_entry_run(&session.lineage)?.flatten() {
                        Some(run) => tx
                            .run_state::<RunRecord>(&run)?
                            .is_some_and(|run| was_stopped(&run)),
                        None => false,
                    };
                }
                if stopped && session.excluded_message_ids.insert(id.to_owned()) {
                    tx.put_session(&session, now)?;
                }
                Ok(stopped)
            })
            .map_err(super::window::unreadable!())
    }

    /// Whether a run of the session was stopped and hasn't ended yet.
    pub fn stop_under_way(&self, session_ref: &str) -> Result<bool, super::Error> {
        self.store.snapshot(session_ref, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .iter()
                .any(|run| run.cancel_requested))
        })
    }
}

/// Whether a caller stopped `run`, and nothing else ended it first. A run whose host could
/// not be reached at the stop ends `interrupted`, by that same stop.
fn was_stopped(run: &RunRecord) -> bool {
    use cortexkit_role_llm_runner::run::states;
    run.cancel_requested
        && (!run.terminal() || [states::CANCELLED, states::INTERRUPTED].contains(&&*run.state))
}

/// Whether a call that message `mid` asked for was handed to its tool.
fn was_handed_out(
    tx: &store::Tx<'_>,
    keys: &super::call_identity::CallKeys,
    mid: &str,
) -> rusqlite::Result<bool> {
    let stems = keys.named_stems(mid).into_iter().chain(keys.step_stem(mid));
    for stem in stems.chain([mid.to_owned()]) {
        if tx.has_calls_of_reply(&stem)? {
            return Ok(true);
        }
    }
    Ok(false)
}
