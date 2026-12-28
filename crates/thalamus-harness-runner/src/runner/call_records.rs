//! The runner's side of the durable records of the plan tool calls a host plugin runs in
//! the module (`head_tools`, [`store::tool_call_records`]).
use super::*;
use crate::native_tools::result_intake::{CutSettings, Format};
use crate::native_tools::saved_outputs::{may_save, Keeper, Saving};
use cortexkit_role_llm_runner::tool_result_limit::ResultCut;
use store::entry_codec::{CallState as HostCallState, EntryCodec};
use store::tool_call_records::{TombstonePrune, ToolCallRecord};
use store::tool_result::ResultDispatch;
use subc_protocol::BindIdentity;

/// A durable answer plus runner metadata that is never serialized into the provider body.
#[derive(Clone, Copy)]
pub(crate) struct CallAnswer<'a> {
    pub outcome: &'a Value,
    pub cut: Option<ResultCut>,
    /// What the result's `post_tool` hooks did, when it has any.
    pub hooked: Option<&'a store::post_tool::PostTool>,
}

impl<'a> From<&'a Value> for CallAnswer<'a> {
    fn from(outcome: &'a Value) -> Self {
        Self {
            outcome,
            cut: None,
            hooked: None,
        }
    }
}

/// The durable key of a call and its exact result location. A host either
/// reserves that part before dispatch or identifies it during journal intake.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultJoin {
    pub call_key: String,
    pub mid: String,
    pub part: String,
}

/// What became of a new call's record ([`Runner::record_new_tool_call`]).
pub(crate) enum NewCall {
    /// Recorded here: the call is to be sent.
    Recorded(shutdown_tools::Dispatch),
    /// Its key was recorded first by another request, whose record answers it.
    AlreadyRecorded,
    /// A restart cut the step or daemon shutdown fenced dispatch: the call is never sent.
    CutByRestart,
}

/// A finished host message was stored now: the calls whose results it holds no longer
/// need their outcomes kept ([`store::Tx::tombstone_tool_calls`]). OpenCode 2 keeps a
/// call's result in the assistant message's tool part, under the call's key; Pi keeps it
/// in a `toolResult` entry of its own, which names only the model's call id. A call a
/// stop cut off before its provider answered keeps its record whole
/// ([`ToolCallRecord::stopped_unanswered`]): reads take that stop from it.
pub(super) fn results_stored(
    tx: &store::Tx<'_>,
    codec: &dyn EntryCodec,
    message: &Value,
    now: u64,
) -> rusqlite::Result<()> {
    let mut keys: Vec<String> = Vec::new();
    for key in codec
        .tool_calls(message)
        .into_iter()
        .filter(|call| matches!(call.state, HostCallState::Completed | HostCallState::Failed))
        .filter_map(|call| call.call_key)
    {
        if !tx
            .tool_call_record(&key)?
            .is_some_and(|record| record.stopped_unanswered())
        {
            keys.push(key);
        }
    }
    let pi_result = call_identity::is_pi_entry(message)
        && message["type"] == "message"
        && message["message"]["role"] == "toolResult";
    let call_ids: Vec<String> = pi_result
        .then(|| message["message"]["toolCallId"].as_str())
        .flatten()
        .map(str::to_owned)
        .into_iter()
        .collect();
    tx.tombstone_tool_calls(&keys, &call_ids, now)
}

/// Show the counts of each result in `row` that a host's intake bound to message `mid`'s
/// display part ([`store::Tx::bind_result_part`]). One indexed lookup for the row; a
/// result already showing counts, or one the model provider ran itself, is left alone.
/// Display limits only ever set `truncated`, never these counts.
pub(super) fn show_bound_cuts(
    tx: &store::Tx<'_>,
    mid: &str,
    codec: &dyn EntryCodec,
    message: &Value,
    row: &mut cortexkit_role_llm_runner::display::DisplayRow,
) -> rusqlite::Result<()> {
    use cortexkit_role_llm_runner::display::DisplayPart;
    let open = |part: &DisplayPart| matches!(part, DisplayPart::ToolResult(result) if result.cut.is_none() && !result.provider_executed);
    if !row.parts.iter().any(open) {
        return Ok(());
    }
    let cuts = tx.result_cuts_in(mid, codec, message)?;
    if cuts.is_empty() {
        return Ok(());
    }
    for part in &mut row.parts {
        if let DisplayPart::ToolResult(result) = part {
            if result.cut.is_none() && !result.provider_executed {
                result.cut = cuts.get(&result.part).copied();
            }
        }
    }
    Ok(())
}

/// Bind the counts of the call whose result entry `mid` holds to that entry, when its host
/// chained it after the reply that made the call ([`EntryCodec::chained_result`]). The
/// chain is proven from the line's index alone, never from a body: the entry the result
/// names as its parent is the one stored right before it, and every entry between the
/// result and the newest host assistant entry before it is a host result entry like it
/// (that reply's earlier results). Any other entry in between (a person's message, a
/// runner entry) proves nothing, and the result binds nothing. The call is the one that
/// reply made, under its durable key, whose record names the same model call id: a model
/// call id is never matched across replies.
///
/// A call with no counts gets no binding, and taking in the same result again changes
/// nothing. A second result of the same chain claiming the same call makes the call
/// ambiguous: its counts are withdrawn, so neither result shows them.
pub(super) fn bind_chained_result(
    tx: &store::Tx<'_>,
    codec: &dyn EntryCodec,
    keys: &call_identity::CallKeys,
    lineage: &str,
    mid: &str,
    message: &Value,
) -> rusqlite::Result<()> {
    let Some(chained) = codec.chained_result(message) else {
        return Ok(());
    };
    let Some(entry) = tx.entry_index_by_mid(lineage, mid)? else {
        return Ok(());
    };
    let at = entry.ordinal;
    // The line's ordinals are contiguous, so the parent is the entry at `at - 1`.
    let parent = match at.checked_sub(1) {
        Some(before) => tx.entry_mid(lineage, before)?,
        None => None,
    };
    if parent.as_deref() != Some(chained.after) {
        return Ok(());
    }
    let Some((reply_at, reply, role, origin)) =
        tx.newest_entry_outside(lineage, at, &entry.role)?
    else {
        return Ok(());
    };
    if role != "assistant" || origin != "host" {
        return Ok(());
    }
    let call = chained.result.tool_call_id;
    let part = &chained.result.part;
    let keyed = keys.of_chained_result(&call_identity::index_of(tx), &reply, call)?;
    keyed.recorded(|key| {
        let Some(record) = tx.tool_call_record(key)? else {
            return Ok(None);
        };
        if record.tool_call_id != call {
            return Ok(Some(()));
        }
        match tx.result_binding(key)? {
            None => {}
            Some(None) => {
                tx.bind_result_part(key, mid, part)?;
            }
            Some(Some((bound, bound_part))) if bound == mid && bound_part == *part => {}
            Some(Some((bound, _))) => {
                // Another result of this reply's chain already claimed the call.
                let sibling = tx
                    .entry_ordinal(lineage, &bound)?
                    .is_some_and(|ordinal| reply_at < ordinal && ordinal < at);
                if sibling {
                    tx.withdraw_result_cut(key)?;
                }
            }
        }
        Ok(Some(()))
    })?;
    Ok(())
}

/// Whether call `key` of run `run` ended with no answer because a caller stopped the run:
/// its owner or a sender stopped it (`run.cancel`, `session.stop_all` and an interrupting
/// send all mark the run `cancel_requested`), and the call's record says its provider
/// never answered it ([`ToolCallRecord::stopped_unanswered`]). Reads mark such a call
/// `unanswered: cancelled` (llm-runner display rows); a call whose provider answered
/// before the stop keeps no mark.
pub(super) fn unanswered_by_stop(
    tx: &store::Tx<'_>,
    key: &str,
    run: Option<&str>,
) -> rusqlite::Result<bool> {
    let Some(run) = run else {
        return Ok(false);
    };
    let stopped = tx
        .run_state::<RunRecord>(run)?
        .is_some_and(|run| run.cancel_requested || run.state == "cancelled");
    Ok(stopped
        && tx
            .tool_call_record(key)?
            .is_some_and(|record| record.stopped_unanswered()))
}

impl Runner {
    pub(crate) fn record_result_dispatch(
        &self,
        reference: &str,
        key: &str,
        destination: (&str, &str),
        attempt: (&str, u64, &str),
        format: Format,
        epoch: Option<u64>,
    ) -> Result<(), Error> {
        let (incarnation, dispatches, provider_key) = attempt;
        self.store.write(reference, |tx| {
            tx.record_result_dispatch(
                key,
                destination.0,
                destination.1,
                ResultDispatch {
                    incarnation,
                    dispatches,
                    provider_key,
                },
                format,
                crate::now().0,
            )?;
            tx.record_late_dispatch_epoch(key, epoch)
        })
    }

    pub(crate) fn late_dispatch_epoch(
        &self,
        reference: &str,
        record: &ToolCallRecord,
    ) -> Result<Option<u64>, Error> {
        self.store
            .snapshot(reference, |tx| tx.late_dispatch_epoch(record))
    }

    pub(crate) fn result_dispatch_format(
        &self,
        reference: &str,
        record: &ToolCallRecord,
    ) -> Format {
        self.store
            .snapshot(reference, |tx| {
                tx.result_dispatch_format(
                    &record.call_key,
                    ResultDispatch {
                        incarnation: &record.incarnation,
                        dispatches: record.dispatches,
                        provider_key: &record.provider_key,
                    },
                )
            })
            .unwrap_or_default()
    }

    /// The hooks that the result of call `key` passes, as they were written down when it was
    /// sent.
    pub(crate) fn result_hooks(&self, reference: &str, key: &str) -> post_tool::ResultHooks {
        let hooks = self.store.snapshot(reference, |tx| tx.post_tool_hooks(key));
        match hooks {
            Ok(hooks) => post_tool::ResultHooks::new(self, reference, hooks),
            Err(error) => {
                tracing::warn!(target: "runner", session = %reference, %key, %error,
                    "a call's hooks could not be read; its result will be withheld");
                post_tool::ResultHooks::unreadable()
            }
        }
    }

    /// Write down the hooks of a call that has no record of its own ([`Self::record_call`]
    /// does it for every other), sent to a provider under a key.
    pub(crate) fn note_result_hooks(
        &self,
        reference: &str,
        key: &str,
        sent: (&str, &str),
        hooks: &post_tool::CallHooks,
    ) -> Result<(), Error> {
        self.store
            .write(reference, |tx| tx.put_post_tool(key, sent, hooks))
    }

    /// Whether this runner cuts provider results (llm-runner §11.3.1): the shipped
    /// switch, unless a test set it for this runner.
    pub(crate) fn cut_tool_results(&self) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(cut) = *self.tool_result_cut_for_test.lock().unwrap() {
            return cut;
        }
        crate::native_tools::result_intake::CUT_TOOL_RESULTS
    }

    /// How the runner's cut applies to a tool answer of the session `reference` names:
    /// the switch, the session host's own limits for text-only results, and, for the result
    /// of call `key`, where its whole text goes when it is cut.
    pub(crate) fn cut_settings(&self, reference: &str, key: Option<&str>) -> CutSettings {
        let session = self.session(reference).ok().flatten();
        let saving = session
            .as_ref()
            .zip(key)
            .and_then(|(session, key)| self.saving(session, key));
        let (failed, succeeded) = session
            .and_then(|session| self.host_for(&session).ok())
            .map(|host| (host.failed_results(), host.successful_results()))
            .unwrap_or_default();
        CutSettings {
            cut: self.cut_tool_results(),
            failed,
            succeeded,
            reserve: 0,
            saving,
        }
    }

    /// Where the whole text of call `key`'s result goes, or `None` when `session` has no saved
    /// outputs. Its tool routes are bound to its own identity.
    fn saving(&self, session: &SessionRecord, key: &str) -> Option<Saving> {
        may_save(session)
            .then(|| self.saving_on(&session.session_bind().identity, key))
            .flatten()
    }

    /// The same for a call on a route bound to `bind`, of a session that has saved outputs.
    pub(crate) fn saving_on(&self, bind: &BindIdentity, key: &str) -> Option<Saving> {
        let keeper = self.saved_outputs.get()?;
        Some(Saving::new(keeper.clone(), bind, key))
    }

    /// Keep the whole text of cut tool results below `data_folder`, the CortexKit data folder,
    /// and remove the old ones in the background. Until then a cut result has no file.
    pub fn save_outputs_below(&self, data_folder: std::path::PathBuf) {
        match Keeper::below(data_folder) {
            Ok(keeper) => {
                keeper.clean_daily();
                let _ = self.saved_outputs.set(keeper);
            }
            Err(error) => tracing::warn!(target: "runner", kind = ?error.kind(),
                "cut tool results are not saved: the data folder can't hold them"),
        }
    }

    /// The cut for a late result the runner hands the session as a notice: the notice
    /// is not a tool result passed through the host, so the shared limits apply. It is the
    /// result of call `key`, though, and its whole text is saved like any other's.
    pub(crate) fn notice_cut_settings(
        &self,
        session: Option<&SessionRecord>,
        key: &str,
    ) -> CutSettings {
        CutSettings {
            cut: self.cut_tool_results(),
            failed: None,
            succeeded: None,
            reserve: 0,
            saving: session.and_then(|session| self.saving(session, key)),
        }
    }

    /// Turn the cut on or off for this runner whatever the shipped switch says, so a test
    /// can see what a host does to a result the runner didn't cut.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_tool_result_cut_for_test(&self, cut: bool) {
        *self.tool_result_cut_for_test.lock().unwrap() = Some(cut);
    }

    pub(crate) async fn model_tool_position(
        &self,
        reference: &str,
        key: &str,
        call: &str,
    ) -> Option<super::host::ToolPosition> {
        let session = self.session(reference).ok()??;
        self.host_for(&session)
            .ok()?
            .tool_position(reference, &session.host.as_ref()?.native_id.0, key, call)
            .await
    }

    /// Read the whole sibling prefix in one snapshot, so `done` describes one point
    /// in time even when several providers are settling calls concurrently.
    pub(crate) fn sibling_records(
        &self,
        reference: &str,
        keys: impl Iterator<Item = String>,
    ) -> Result<Vec<Option<crate::native_tools::step::RecordedSibling>>, Error> {
        self.store.snapshot(reference, |tx| {
            keys.map(|key| {
                let Some(record) = tx.tool_call_record(&key)? else {
                    return Ok(None);
                };
                Ok(Some(crate::native_tools::step::RecordedSibling {
                    provider: record.provider,
                    state: record.state,
                    dispatched: tx.call_dispatch(&key)?.is_some(),
                    answered: tx.call_times(&key)?.answered_at.is_some(),
                }))
            })
            .collect()
        })
    }

    /// The host's intake proved that the stored message `mid` holds the result of call
    /// `call_key` as display part `part`, for each join: the call's counts, if the runner
    /// cut its answer, show on that part. One write for the batch. A host calls this
    /// before it hands the runner the message, so a restart between the two can't lose
    /// the link and no read can see the message before its link.
    pub fn bind_result_parts(&self, session_ref: &str, joins: &[ResultJoin]) -> Result<(), Error> {
        if joins.is_empty() {
            return Ok(());
        }
        self.store.write(session_ref, |tx| {
            for join in joins {
                tx.bind_result_part(&join.call_key, &join.mid, &join.part)?;
            }
            Ok(())
        })
    }

    /// The records of the calls among `keys` whose answers the runner cut, in one read:
    /// a host's intake checks these before it binds their stored results
    /// ([`Self::bind_result_parts`]), and a batch with no cut call needs no write at all.
    /// Each key is one lookup by the table's key, never a scan.
    pub fn cut_call_records(
        &self,
        session_ref: &str,
        keys: &[&str],
    ) -> Result<Vec<ToolCallRecord>, Error> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        self.store.snapshot(session_ref, |tx| {
            let mut records = Vec::new();
            for key in keys {
                if tx.result_cut(key)?.is_none() {
                    continue;
                }
                if let Some(record) = tx.tool_call_record(key)? {
                    records.push(record);
                }
            }
            Ok(records)
        })
    }

    /// The session's record of call `key`, if one was written.
    pub fn tool_call_record(
        &self,
        session_ref: &str,
        key: &str,
    ) -> Result<Option<ToolCallRecord>, Error> {
        self.store
            .snapshot(session_ref, |tx| tx.tool_call_record(key))
    }

    /// Whether call `key` names a host message the session's store lacked when it was
    /// repaired after a restore: a call that may have been sent before the restore
    /// ([`store::restore_calls`]).
    pub fn call_before_restore(&self, session_ref: &str, key: &str) -> Result<bool, Error> {
        self.store
            .snapshot(session_ref, |tx| tx.restore_message_call(key))
    }

    /// Record a call about to be sent, unless its key is already recorded; answers
    /// whether it was recorded here ([`store::Tx::record_tool_call`]). For tests that seed
    /// records; the module records a new call with [`Runner::record_new_tool_call`].
    #[cfg(any(test, feature = "test-seams"))]
    pub fn record_tool_call(
        &self,
        session_ref: &str,
        record: &ToolCallRecord,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.record_tool_call(record, crate::now().0)
        })
    }

    /// Record a new call about to be sent, unless its key is already recorded
    /// ([`store::Tx::record_tool_call`]) or a restart cut the step it belongs to
    /// ([`super::restart::fences_new_call`]). `step` is
    /// the host message the call's key names, when it names one. The check and the record
    /// are one write, so a seal of the run lands either before the check, which then
    /// refuses the call, or after the record, which the seal then finds in flight. `hooks`
    /// are the `post_tool` hooks that the call's result will pass.
    pub(crate) fn record_new_tool_call(
        &self,
        session_ref: &str,
        record: &ToolCallRecord,
        step: Option<&str>,
        slot: Option<&ResultJoin>,
        hooks: Option<&post_tool::CallHooks>,
    ) -> Result<NewCall, Error> {
        self.record_call(session_ref, record, step, (slot, hooks), None)
    }

    /// Record a new call that the plan's checks refused, with its error result, unless its
    /// key is already recorded or a restart cut its step, as for
    /// [`Self::record_new_tool_call`]. One write: a call is never seen as sent and unanswered
    /// when no provider has it.
    pub(crate) fn record_refused_tool_call(
        &self,
        session_ref: &str,
        record: &ToolCallRecord,
        step: Option<&str>,
        slot: Option<&ResultJoin>,
        answer: CallAnswer<'_>,
    ) -> Result<NewCall, Error> {
        self.record_call(session_ref, record, step, (slot, None), Some(answer))
    }

    fn record_call(
        &self,
        session_ref: &str,
        record: &ToolCallRecord,
        step: Option<&str>,
        (slot, hooks): (Option<&ResultJoin>, Option<&post_tool::CallHooks>),
        answer: Option<CallAnswer<'_>>,
    ) -> Result<NewCall, Error> {
        let resume = self.resume_after_restart();
        self.store.write(session_ref, |tx| {
            let Some(dispatch) = self.shutdown_tools.admit(Some(session_ref)) else {
                return Ok(NewCall::CutByRestart);
            };
            if super::restart::fences_new_call(tx, step, resume)? {
                let prefix = record
                    .call_key
                    .strip_suffix(&record.tool_call_id)
                    .and_then(|key| key.strip_suffix('/'));
                super::restart::exclude_unrun_pi_reply(tx, step, prefix, self.now())?;
                return Ok(NewCall::CutByRestart);
            }
            Ok(if tx.record_tool_call(record, crate::now().0)? {
                if let Some(slot) = slot {
                    if slot.call_key != record.call_key {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                    tx.reserve_result_part(slot)?;
                }
                if let Some(hooks) = hooks {
                    let sent = (&*record.provider, &*record.provider_key);
                    tx.put_post_tool(&record.call_key, sent, hooks)?;
                }
                if let Some(answer) = answer {
                    self.settle_call_in(
                        tx,
                        &record.call_key,
                        &record.incarnation,
                        record.dispatches,
                        answer,
                        crate::now().0,
                    )?;
                }
                NewCall::Recorded(dispatch)
            } else {
                NewCall::AlreadyRecorded
            })
        })
    }

    /// Whether a restart cut the step that made a new call, whose host message is `step`: the
    /// call will be refused when it is recorded. An unreadable store says no.
    pub(crate) fn cut_step(&self, session_ref: &str, step: Option<&str>) -> bool {
        let resume = self.resume_after_restart();
        self.store
            .snapshot(session_ref, |tx| {
                super::restart::fences_new_call(tx, step, resume)
            })
            .unwrap_or_default()
    }

    /// Whether run `run` ended or was asked to stop. An unreadable store says no.
    pub(crate) fn run_stopping(&self, session_ref: &str, run: &str) -> bool {
        self.store
            .snapshot(session_ref, |tx| tx.run_state::<RunRecord>(run))
            .ok()
            .flatten()
            .is_some_and(|run| run.terminal() || run.cancel_requested)
    }

    /// Whether the run that the session's host runs now was asked to stop
    /// ([`store::Tx::current_run_stopping`]). An unreadable store says no.
    pub(crate) fn current_run_stopping(&self, session_ref: &str) -> bool {
        self.store
            .snapshot(session_ref, |tx| tx.current_run_stopping())
            .unwrap_or_default()
    }

    /// The provider holds call `key` ([`store::Tx::tool_call_held`]).
    pub fn tool_call_held(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
    ) -> Result<bool, Error> {
        self.hold_tool_call(session_ref, key, incarnation, dispatches, None)
    }

    /// [`Self::tool_call_held`], with the reason in the provider's held reply and whether
    /// the provider can let the call go for a message.
    pub fn hold_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        reply: Option<(&str, bool)>,
    ) -> Result<bool, Error> {
        let now = crate::now().0;
        self.write_calls(session_ref, |tx| {
            let reply = match reply {
                Some((reason, releasable)) => Some(store::tool_call_records::HeldReply {
                    reason: reason.to_owned(),
                    at_ms: self.now(),
                    run_id: self.admitted_run_in(tx)?.map(|run| run.run_id),
                    releasable,
                }),
                None => None,
            };
            tx.tool_call_held(key, incarnation, dispatches, reply.as_ref(), now)
        })
        .inspect(|_| {
            self.holds
                .send_modify(|holds| *holds = holds.wrapping_add(1))
        })
    }

    /// Whether call `key` is held by a provider that can let it go for a message.
    pub(crate) fn held_call_is_releasable(&self, session_ref: &str, key: &str) -> bool {
        self.store
            .read(session_ref, |tx| tx.held_calls())
            .is_ok_and(|held| {
                held.iter()
                    .any(|row| row.releasable && row.call.call_key() == key)
            })
    }

    /// Whether call `key` waits for its provider's late result, or for what became of it in
    /// a daemon upgrade. An unreadable store says no.
    pub(crate) fn call_is_held(&self, session_ref: &str, key: &str) -> bool {
        self.daemon_upgrade.holds(session_ref, key)
            || self
                .tool_call_record(session_ref, key)
                .ok()
                .flatten()
                .is_some_and(|record| record.state == store::tool_call_records::CallState::Held)
    }

    /// Record call `key`'s outcome and take its stored late results, in one transaction
    /// ([`store::Tx::settle_tool_call`]).
    pub fn settle_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
    ) -> Result<bool, Error> {
        self.settle_tool_answer(session_ref, key, incarnation, dispatches, outcome.into())
    }

    /// [`Self::settle_tool_call`] with the counts the runner's cut left out of `outcome`,
    /// as the tool lane settles a cut answer, for tests of other crates.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn settle_cut_tool_call_for_test(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
        cut: ResultCut,
    ) -> Result<bool, Error> {
        let answer = CallAnswer {
            outcome,
            cut: Some(cut),
            hooked: None,
        };
        self.settle_tool_answer(session_ref, key, incarnation, dispatches, answer)
    }

    pub(crate) fn settle_tool_answer(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: CallAnswer<'_>,
    ) -> Result<bool, Error> {
        self.settle_tool_call_inner(session_ref, key, incarnation, dispatches, answer, false)
    }

    /// A kept host can receive the inherited result only while the original dispatch
    /// is still unanswered. In particular, don't replace a direct reply or a seal.
    pub(crate) fn settle_kept_tool_call(
        &self,
        session_ref: &str,
        record: &store::tool_call_records::ToolCallRecord,
        outcome: Option<CallAnswer<'_>>,
    ) -> Result<bool, Error> {
        use store::tool_call_records::CallState;
        self.store.write(session_ref, |tx| {
            if self.shutdown_tools.fenced()
                && outcome.is_none_or(|answer| answer.outcome["outcome"] == "outcome_unknown")
            {
                return Ok(false);
            }
            if !tx
                .tool_call_record(&record.call_key)?
                .is_some_and(|current| {
                    current.state == CallState::Dispatched
                        && current.withdrawal_retry_at().is_none()
                })
            {
                return Ok(false);
            }
            let now = crate::now().0;
            match outcome {
                Some(outcome) => self.settle_call_in(
                    tx,
                    &record.call_key,
                    &record.incarnation,
                    record.dispatches,
                    outcome,
                    now,
                ),
                None => tx.lose_tool_call(
                    &record.call_key,
                    &record.incarnation,
                    record.dispatches,
                    now,
                ),
            }
        })
    }

    /// Record an unknown result the accepting drain is about to give to the host.
    /// An unanswered dispatch instead stays open, so sealing the run can interrupt it.
    pub(crate) fn settle_shutdown_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: CallAnswer<'_>,
    ) -> Result<bool, Error> {
        self.settle_tool_call_inner(session_ref, key, incarnation, dispatches, outcome, true)
    }

    fn settle_tool_call_inner(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: CallAnswer<'_>,
        publishing_shutdown_result: bool,
    ) -> Result<bool, Error> {
        self.write_calls(session_ref, |tx| {
            // A lost route alone doesn't prove the host can store the unknown result.
            // Only publish it during the accepting drain's result window, while the
            // host can still record it. Otherwise leave the call unanswered for shutdown
            // sealing, which must not resume a run whose host has no result for it.
            if self.shutdown_tools.fenced()
                && answer.outcome["outcome"] == "outcome_unknown"
                && !(publishing_shutdown_result && self.shutdown_tools.publishing_unknown())
            {
                return Ok(false);
            }
            self.settle_call_in(tx, key, incarnation, dispatches, answer, crate::now().0)
        })
    }

    pub(crate) async fn wait_for_shutdown_result_journal(
        &self,
        reference: &str,
        key: &str,
        deadline: tokio::time::Instant,
    ) {
        let journaled = async {
            loop {
                if self.tool_call_record(reference, key).is_ok_and(|record| {
                    record.is_some_and(|record| {
                        record.state == store::tool_call_records::CallState::Tombstone
                    })
                }) {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        };
        let _ = tokio::time::timeout_at(deadline, journaled).await;
    }

    fn settle_call_in(
        &self,
        tx: &mut store::Tx<'_>,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: CallAnswer<'_>,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let outcome = answer.outcome;
        let settled = tx.settle_tool_call(key, incarnation, dispatches, outcome, now)?;
        if settled {
            // Save counts before clearing the dispatch record. Without the
            // counts, cleanup would delete the reserved result slot too.
            if let Some(cut) = answer.cut {
                tx.record_result_cut(key, cut)?;
            }
            if let Some(hooked) = answer.hooked {
                tx.settle_post_tool(key, hooked)?;
            }
            // A lost reply can still arrive as a notice and needs its negotiated format.
            // A known answer cannot be replaced by a duplicate from the provider feed.
            if outcome["outcome"] != "outcome_unknown" {
                tx.forget_result_dispatch(key)?;
            }
            tx.record_tool_change(key, outcome, |harness| self.tool_versions_on(harness))?;
        }
        Ok(settled)
    }

    /// The provider answered call `key`'s withdrawal ([`store::Tx::record_withdrawal`]).
    pub fn record_withdrawal(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: &Value,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.record_withdrawal(key, incarnation, dispatches, answer, crate::now().0)
        })
    }

    /// Replace the pending withdrawal with its final reply and settle the call in
    /// one write, so a restart can neither lose the retry nor repeat a settled call.
    pub(crate) fn settle_withdrawal(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: &Value,
        outcome: CallAnswer<'_>,
    ) -> Result<bool, Error> {
        self.write_calls(session_ref, |tx| {
            let now = crate::now().0;
            if !tx.record_withdrawal(key, incarnation, dispatches, answer, now)? {
                return Ok(false);
            }
            self.settle_call_in(tx, key, incarnation, dispatches, outcome, now)
        })
    }

    /// Call `key`'s result was lost ([`store::Tx::lose_tool_call`]).
    pub fn lose_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            tx.lose_tool_call(key, incarnation, dispatches, crate::now().0)
        })
    }

    /// Send call `key` again ([`store::Tx::resend_tool_call`]).
    pub(crate) fn resend_tool_call(
        &self,
        session_ref: &str,
        key: &str,
        from: (&str, u64),
        incarnation: &str,
        deadline_at: u64,
    ) -> Result<Option<(String, shutdown_tools::Dispatch)>, Error> {
        self.store.write(session_ref, |tx| {
            let Some(dispatch) = self.shutdown_tools.admit(Some(session_ref)) else {
                return Ok(None);
            };
            Ok(tx
                .resend_tool_call(key, from, incarnation, deadline_at, crate::now().0)?
                .map(|key| (key, dispatch)))
        })
    }

    /// Every recorded call still waiting for its outcome, with its session reference.
    pub fn open_tool_calls(&self) -> Result<Vec<(String, ToolCallRecord)>, Error> {
        self.store.open_tool_calls()
    }

    /// Session `session_ref`'s recorded calls still waiting for their outcomes.
    pub fn open_tool_calls_of(&self, session_ref: &str) -> Result<Vec<ToolCallRecord>, Error> {
        Ok(self
            .store
            .open_tool_calls()?
            .into_iter()
            .filter(|(reference, _)| reference == session_ref)
            .map(|(_, record)| record)
            .collect())
    }

    /// Call `key`, sent by an earlier run of the module, may have run and can't be
    /// stopped from here ([`store::Tx::tool_call_unknown`]).
    pub fn tool_call_unknown(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
    ) -> Result<bool, Error> {
        self.write_calls(session_ref, |tx| {
            // An accepted withdrawal is still reachable after restart and must stay open.
            if tx
                .tool_call_record(key)?
                .is_some_and(|record| record.withdrawal_retry_at().is_some())
            {
                return Ok(false);
            }
            tx.tool_call_unknown(key, incarnation, dispatches, crate::now().0)
        })
    }

    /// The host's history now holds the results of session `session_ref`'s calls named
    /// by `keys` ([`store::Tx::tombstone_tool_calls`]), for a host that keys its calls
    /// itself and passes no model call ids.
    pub fn tombstone_tool_calls(&self, session_ref: &str, keys: &[String]) -> Result<(), Error> {
        if keys.is_empty() {
            return Ok(());
        }
        self.store.write(session_ref, |tx| {
            tx.tombstone_tool_calls(keys, &[], crate::now().0)
        })
    }

    /// Whether the session `session_ref` runs on `host`. One module can host several
    /// harnesses over one store, and each host's plan tool calls are served by that host's
    /// own [`crate::head_tools::HeadTools`], which takes up again at start only its own
    /// sessions' calls: a call taken up by two of them would be sent again twice, and its
    /// late notice delivered twice. A session the runner no longer holds runs on none.
    pub(crate) fn runs_on(&self, session_ref: &str, host: &Arc<dyn host::Host>) -> bool {
        matches!(self.session(session_ref), Ok(Some(record))
            if self.host_for(&record).is_ok_and(|own| std::ptr::addr_eq(Arc::as_ptr(own), Arc::as_ptr(host))))
    }

    /// Record the latest drain reason before the daemon retires the provider routes.
    pub fn set_restarting_with_hosts(&self, restarting: bool) {
        self.restarting_with_hosts
            .store(restarting, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn restarting_with_held_session(&self, reference: &str) -> bool {
        self.restarting_with_hosts
            .load(std::sync::atomic::Ordering::Acquire)
            && self.carry_containment()
            && self.resume_after_restart()
            && self.session(reference).is_ok_and(|session| {
                session.is_some_and(|session| {
                    self.host_for(&session)
                        .is_ok_and(|host| host.holder_managed(session.content.as_ref()))
                })
            })
    }

    /// The host registered for `harness`'s sessions, if one is.
    pub fn host_of_harness(&self, harness: &str) -> Option<Arc<dyn host::Host>> {
        self.hosts.get(harness).cloned()
    }

    /// Call `key` was handed back on the person's steer: record `outcome`, its interim
    /// result, and that its late result is owed to the session as a notice, in one
    /// transaction ([`store::Tx::settle_yielded_call`]).
    pub fn settle_yielded_call(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        outcome: &Value,
        call: &crate::native_tools::HandedBack,
    ) -> Result<bool, Error> {
        self.settle_yielded_answer(
            session_ref,
            key,
            incarnation,
            dispatches,
            outcome.into(),
            call,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_yielded_answer(
        &self,
        session_ref: &str,
        key: &str,
        incarnation: &str,
        dispatches: u64,
        answer: CallAnswer<'_>,
        call: &crate::native_tools::HandedBack,
    ) -> Result<bool, Error> {
        self.store.write(session_ref, |tx| {
            let settled = tx.settle_yielded_call(
                key,
                incarnation,
                dispatches,
                answer.outcome,
                call,
                crate::now().0,
            )?;
            // A yielded call's counts are its interim's. The late result later reaches the
            // session only as notice text and never changes them.
            if let (true, Some(cut)) = (settled, answer.cut) {
                tx.record_result_cut(key, cut)?;
            }
            if let (true, Some(hooked)) = (settled, answer.hooked) {
                tx.settle_post_tool(key, hooked)?;
            }
            Ok(settled)
        })
    }

    /// Handed-back call `key`'s notice was dealt with ([`store::Tx::yielded_call_noticed`]).
    pub(crate) fn yielded_call_noticed(&self, session_ref: &str, key: &str) -> Result<(), Error> {
        self.store.write(session_ref, |tx| {
            tx.yielded_call_noticed(key, crate::now().0)
        })
    }

    /// Every handed-back call whose late result is still owed to its session.
    pub fn waiting_notices(&self) -> Result<Vec<store::handed_back_calls::WaitingNotice>, Error> {
        self.store.waiting_notices()
    }

    /// Run the store-wide expiry pass after startup publishes readiness.
    pub async fn prune_tool_call_tombstones_after_start(&self) {
        let mut prune = TombstonePrune::new(crate::now().0);
        loop {
            let store = self.store.clone();
            // On shutdown the module can stop between batches rather than waiting
            // for the entire scan and every deletion to finish.
            let result = tokio::task::spawn_blocking(move || (prune.next(&store), prune))
                .await
                .map_err(Error::from)
                .and_then(|(result, prune)| result.map(|deleted| (deleted, prune)));
            match result {
                Ok((Some(_), next)) => prune = next,
                Ok((None, _)) => break,
                Err(error) => {
                    tracing::warn!(target: "head_tools", %error, "old call records were not pruned");
                    break;
                }
            }
        }
    }

    /// End the session as its owner would, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn end_session_for_test(&self, session_ref: &str) {
        self.store
            .write(session_ref, |tx| {
                let mut record = tx.session::<SessionRecord>()?.expect("a session");
                record.ended_reason = Some("closed".into());
                tx.put_session(&record, crate::now().0)
            })
            .unwrap();
    }

    /// Move call `key`'s answer deadline to `at`, as time passing would, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_tool_call_deadline_for_test(&self, session_ref: &str, key: &str, at: u64) {
        self.store
            .write(session_ref, |tx| tx.set_tool_call_deadline(key, at))
            .unwrap();
    }

    /// The host stored `message` in the session's history, as the runner sees it when it
    /// stores the host's messages, for tests.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn results_stored_for_test(&self, session_ref: &str, message: &Value) {
        self.store
            .write(session_ref, |tx| {
                let session = tx.session::<SessionRecord>()?.expect("a session");
                let codec = store::entry_codec::for_session(&session)?;
                results_stored(tx, codec, message, crate::now().0)?;
                let mid = message["id"].as_str().unwrap_or_default();
                let keys = call_identity::CallKeys::of(&session);
                bind_chained_result(tx, codec, &keys, &session.lineage, mid, message)
            })
            .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StoreAssembly;

    fn record(key: &str, call: &str) -> ToolCallRecord {
        ToolCallRecord {
            tool_route: None,
            call_key: key.into(),
            tool_call_id: call.into(),
            incarnation: "run-1".into(),
            provider: "aft".into(),
            tool: "bash".into(),
            schema_pin: "pin".into(),
            args_digest: "digest".into(),
            args: None,
            execution_mode: None,
            scope: "{}".into(),
            deadline_at: 1,
            state: store::tool_call_records::CallState::Dispatched,
            outcome: None,
            provider_key: key.into(),
            dispatches: 1,
            withdrawal: None,
            pre_tool: None,
        }
    }

    #[test]
    fn tool_result_dispatch_proof_tracks_reopens_and_ignores_an_old_writer_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dispatch.db");
        let (db, ledger) = crate::tests::open(&path);
        let old_writer = db.clone();
        let key = "msg_a/call_a";
        let store = store::Store::open(db).unwrap();
        let first = || ResultDispatch {
            incarnation: "run-1",
            dispatches: 1,
            provider_key: key,
        };
        store
            .write("s", |tx| {
                assert!(tx.record_tool_call(&record(key, "call_a"), 1)?);
                assert_eq!(tx.result_dispatch_format(key, first())?, Format::Legacy);
                tx.record_result_dispatch(key, "aft", "pin", first(), Format::Legacy, 2)?;
                // Same provider attempt and schema pin after a never-forwarded refusal,
                // but the replacement route declares tool-result/v1.
                tx.record_result_dispatch(key, "aft", "pin", first(), Format::V1, 3)?;
                assert_eq!(tx.result_dispatch_format(key, first())?, Format::V1);
                assert_eq!(tx.call_dispatch(key)?, Some(("aft".into(), "pin".into())));
                Ok(())
            })
            .unwrap();

        // The old writer advances the original call row without knowing about format
        // proof. The provider key, count and incarnation belong to the new attempt.
        old_writer
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_tool_call SET incarnation='old-writer',
                       dispatches=2, provider_key=?2 WHERE session_ref='s' AND call_key=?1",
                    rusqlite::params![key, format!("{key}#rerun-1")],
                )?;
                Ok(())
            })
            .unwrap();
        drop((old_writer, store, ledger));
        let (db, _ledger) = crate::tests::open(&path);
        let reopened = store::Store::open(db).unwrap();
        reopened
            .read("s", |tx| {
                let recovered = tx.tool_call_record(key)?.unwrap();
                assert_eq!(
                    tx.result_dispatch_format(
                        key,
                        ResultDispatch {
                            incarnation: &recovered.incarnation,
                            dispatches: recovered.dispatches,
                            provider_key: &recovered.provider_key,
                        }
                    )?,
                    Format::Legacy
                );
                // The row still exists: absence and mismatch both mean legacy.
                assert_eq!(tx.result_dispatch_format(key, first())?, Format::V1);
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn late_result_dispatch_proof_survives_restart_for_the_same_attempt_only() {
        use crate::native_tools::{matching_late_result, HandedBack, LATE_SCOPE_MISMATCH};
        use cortexkit_role_tool_provider::late_results::LateEntry;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dispatch.db");
        let (db, ledger) = crate::tests::open(&path);
        let store = store::Store::open(db).unwrap();
        let scope: crate::management::SessionScope = serde_json::from_value(json!({
            "owner": "reserved:prefrontal-core", "ref": "chat", "epoch": 7,
        }))
        .unwrap();
        store
            .write("s", |tx| {
                for key in ["legacy", "proved", "later-attempt"] {
                    let mut record = record(key, key);
                    record.scope = serde_json::to_string(&scope).unwrap();
                    assert!(tx.record_tool_call(&record, 1)?);
                }
                tx.record_late_dispatch_epoch("proved", Some(9))?;
                tx.record_late_dispatch_epoch("later-attempt", Some(9))?;
                assert!(tx.settle_yielded_call(
                    "proved",
                    "run-1",
                    1,
                    &json!({}),
                    &HandedBack {
                        call: cortexkit_role_llm_runner::call_yield::YieldedCall::new(
                            crate::MODULE_ID,
                            "proved"
                        ),
                        provider: "aft".into(),
                        tool: "read".into(),
                        scope: scope.clone(),
                        dispatch_epoch: Some(9),
                    },
                    2
                )?);
                Ok(())
            })
            .unwrap();
        drop((store, ledger));

        let (db, _ledger) = crate::tests::open(&path);
        let store = store::Store::open(db).unwrap();
        store
            .read("s", |tx| {
                let legacy = tx.tool_call_record("legacy")?.unwrap();
                assert_eq!(tx.late_dispatch_epoch(&legacy)?, None);
                let exact = tx.tool_call_record("proved")?.unwrap();
                assert_eq!(tx.late_dispatch_epoch(&exact)?, Some(9));
                let mut other = tx.tool_call_record("later-attempt")?.unwrap();
                other.incarnation = "old-writer".into();
                other.provider_key.push_str("#rerun-1");
                other.dispatches += 1;
                assert_eq!(tx.late_dispatch_epoch(&other)?, None);
                Ok(())
            })
            .unwrap();
        let [waiting] = &store.waiting_notices().unwrap()[..] else {
            panic!("expected one waiting notice")
        };
        assert_eq!(waiting.call.dispatch_epoch, Some(9));
        let entry = |epoch| {
            serde_json::to_string(
                &LateEntry::new(
                    "result",
                    "reserved:prefrontal-core",
                    "chat",
                    epoch,
                    format!("reserved:{}", crate::MODULE_ID),
                    "proved",
                    "event",
                    100,
                )
                .with_result(json!({"content":[{"type":"text","text":"provider payload"}]})),
            )
            .unwrap()
        };
        for (epoch, completes) in [(7, false), (9, true), (10, false)] {
            let reply = matching_late_result(
                &[entry(epoch)],
                "proved",
                &waiting.call.scope,
                crate::MODULE_ID,
                waiting.call.dispatch_epoch,
                crate::scope_epochs::LegacyScope::Confirmed(10),
            )
            .unwrap()
            .raw_for_test();
            match reply {
                crate::native_tools::Outcome::Completed { .. } if completes => (),
                crate::native_tools::Outcome::OutcomeUnknown {
                    code,
                    detail: Value::Null,
                    ..
                } if !completes => assert_eq!(code, LATE_SCOPE_MISMATCH),
                _ => panic!("unexpected outcome at epoch {epoch}: {reply:?}"),
            }
        }
    }

    /// A call's outcome is kept until the host's history holds the call's result: an
    /// OpenCode 2 reply's finished tool part names the call by its key, a Pi
    /// `toolResult` entry by the model's call id. The record then keeps only that the
    /// call ran, for 30 days. A call still out is left alone.
    #[test]
    fn a_stored_result_turns_a_finished_calls_record_into_a_tombstone_for_30_days() {
        use store::tool_call_records::{CallState, TOMBSTONE_KEPT_MS};
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let raw = db.clone();
        let store = store::Store::open(db).unwrap();
        let outcome = json!({"outcome": "completed", "result": "RAN"});
        store
            .write("s", |tx| {
                for (key, call) in [
                    ("msg_a/call_1", "call_1"),
                    ("msg_a/call_3", "call_3"),
                    ("e1/call_2", "call_2"),
                ] {
                    assert!(tx.record_tool_call(&record(key, call), 10)?);
                }
                assert!(tx.settle_tool_call("msg_a/call_1", "run-1", 1, &outcome, 20)?);
                assert!(tx.settle_tool_call("e1/call_2", "run-1", 1, &outcome, 20)?);
                Ok(())
            })
            .unwrap();
        let state = |key: &str| {
            store
                .read("s", |tx| tx.tool_call_record(key))
                .unwrap()
                .map(|record| (record.state, record.outcome.is_some()))
        };
        let opencode2 = json!({"id": "msg_a", "time": {"completed": 5}, "content": [
            {"type": "tool", "id": "call_1", "name": "bash", "state": {"status": "completed", "content": []}},
            {"type": "tool", "id": "call_3", "name": "bash", "state": {"status": "completed", "content": []}}]});
        let pi = json!({"type": "message", "id": "e2", "parentId": "e1",
            "timestamp": "2026-11-06T00:00:00.000Z",
            "message": {"role": "toolResult", "toolCallId": "call_2", "content": []}});
        let now = 1_000;
        store
            .write("s", |tx| {
                results_stored(
                    tx,
                    store::entry_codec::for_harness(crate::runner::host::OPENCODE2)?,
                    &opencode2,
                    now,
                )?;
                results_stored(tx, store::entry_codec::for_harness("pi")?, &pi, now)
            })
            .unwrap();
        assert_eq!(state("msg_a/call_1"), Some((CallState::Tombstone, false)));
        assert_eq!(state("e1/call_2"), Some((CallState::Tombstone, false)));
        assert_eq!(
            state("msg_a/call_3"),
            Some((CallState::Dispatched, false)),
            "a call still out"
        );
        // Kept for 30 days, then gone.
        store
            .prune_tool_call_tombstones(now + TOMBSTONE_KEPT_MS)
            .unwrap();
        assert_eq!(state("msg_a/call_1"), Some((CallState::Tombstone, false)));
        // A session frozen for a move refuses every delete of its rows (the move's SQL
        // backstop): its tombstones wait for the move to end, and the prune doesn't fail.
        raw.with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE IF NOT EXISTS runner_move_cut(cut_id TEXT PRIMARY KEY NOT NULL,
                   refs TEXT NOT NULL, step TEXT NOT NULL);
                 INSERT INTO runner_move_cut VALUES ('cut','[]','none');
                 CREATE TABLE IF NOT EXISTS runner_move_freeze(session_ref TEXT PRIMARY KEY NOT NULL,
                   cut_id TEXT NOT NULL, runner_session TEXT NOT NULL, native_session TEXT NOT NULL);
                 INSERT INTO runner_move_freeze VALUES ('s','cut','s','s');
                 CREATE TRIGGER block_frozen BEFORE DELETE ON harness_runner_tool_call
                   WHEN OLD.session_ref IN ('s') BEGIN SELECT RAISE(ABORT, 'session_moving'); END;",
            )
        })
        .unwrap();
        store
            .prune_tool_call_tombstones(now + TOMBSTONE_KEPT_MS + 1)
            .unwrap();
        assert_eq!(state("msg_a/call_1"), Some((CallState::Tombstone, false)));
        raw.with_conn(|conn| {
            conn.execute_batch(
                "DROP TRIGGER block_frozen; DELETE FROM runner_move_freeze WHERE session_ref='s';",
            )
        })
        .unwrap();
        store
            .prune_tool_call_tombstones(now + TOMBSTONE_KEPT_MS + 1)
            .unwrap();
        assert_eq!(state("msg_a/call_1"), None);
        assert_eq!(state("e1/call_2"), None);
        assert_eq!(state("msg_a/call_3"), Some((CallState::Dispatched, false)));
    }

    /// A late result stored for a call whose record still waits for it is kept however
    /// old it gets (the module may be away for longer than the hour others are kept), and
    /// it goes in the same write that records it as the call's outcome.
    #[test]
    fn a_late_result_of_an_open_call_is_kept_until_the_call_takes_it() {
        use thalamus_harness::ledger::LATE_RESULT_KEPT_MS;
        let dir = tempfile::tempdir().unwrap();
        let (db, ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = store::Store::open(db).unwrap();
        let mut ledger = ledger.lock().unwrap();
        ledger.keep_late_results_while(store::tool_call_records::LATE_KEPT_WHILE);
        store
            .write("s", |tx| tx.record_tool_call(&record("m/open", "open"), 0))
            .unwrap();
        let entry = |key: &str| (format!("event-{key}"), key.to_owned(), "{}".to_owned());
        ledger
            .store_late_page("aft", &[entry("m/open"), entry("m/other")], "1", 0)
            .unwrap();
        ledger
            .store_late_page("aft", &[], "2", LATE_RESULT_KEPT_MS + 1)
            .unwrap();
        assert_eq!(ledger.late_entries("aft", "m/open").unwrap().len(), 1);
        assert!(ledger.late_entries("aft", "m/other").unwrap().is_empty());
        let outcome = json!({"outcome": "completed", "result": "LATE"});
        store
            .write("s", |tx| {
                tx.settle_tool_call("m/open", "run-1", 1, &outcome, 5)
            })
            .unwrap();
        assert!(ledger.late_entries("aft", "m/open").unwrap().is_empty());
    }

    /// A call asked to stop where nothing can reach it (an earlier run of the module sent
    /// it) is answered that it may have run, and the result that comes for it afterwards
    /// is still recorded as its outcome: the stop never stopped it. Only the sending the
    /// record names is set so or settled.
    #[test]
    fn a_call_set_unknown_still_takes_its_late_result() {
        use store::tool_call_records::CallState;
        let dir = tempfile::tempdir().unwrap();
        let (db, _ledger) = crate::tests::open(&dir.path().join("store.db"));
        let store = store::Store::open(db).unwrap();
        let state = |key: &str| {
            store
                .read("s", |tx| tx.tool_call_record(key))
                .unwrap()
                .map(|record| (record.state, record.outcome))
        };
        store
            .write("s", |tx| {
                assert!(tx.record_tool_call(&record("m/held", "held"), 1)?);
                assert!(tx.tool_call_held("m/held", "run-1", 1, None, 2)?);
                assert!(
                    !tx.tool_call_unknown("m/held", "run-2", 1, 3)?,
                    "another instance's sending"
                );
                assert!(tx.tool_call_unknown("m/held", "run-1", 1, 3)?);
                Ok(())
            })
            .unwrap();
        assert_eq!(state("m/held"), Some((CallState::Unknown, None)));
        let outcome = json!({"outcome": "completed", "result": "LATE"});
        store
            .write("s", |tx| {
                assert!(
                    !tx.settle_tool_call("m/held", "run-1", 2, &outcome, 4)?,
                    "a sending the record doesn't name"
                );
                assert!(tx.settle_tool_call("m/held", "run-1", 1, &outcome, 4)?);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            state("m/held"),
            Some((CallState::Done, Some(outcome))),
            "the late result settled the call"
        );
    }
}
