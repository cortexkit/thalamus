use super::{
    harness_move::waiting, ops, store::Tx, Binding, Refusal, Runner, SessionRecord,
    HOST_START_EXTENSION,
};
use crate::{
    agent_data::{
        self as data, cuts,
        export::Journal,
        freeze::{Activity, Blocked, Frozen, Work},
        parts,
    },
    agent_streams::{
        self,
        producer::{self, Cover, Head},
    },
    MODULE_ID,
};
use cortexkit_role_agent_data::{
    busy::{reason_codes, BusyEntry, BusyReply, BusyState},
    errors::{
        BusyDetail, BusyRef, Detail, ErrorBody, InvalidStateDetail, ParticipantFailedDetail,
        UnknownRefDetail,
    },
    export::{ExportReply, ExportedItem},
    prepare::{PrepareReply, PreparedItem},
    refs::{Ref, Refs},
    request::{CutRequest, Request},
    status::StatusReply,
    step::Step,
    EmptyReply,
};
use rusqlite::Connection;
use serde_json::Value;
use std::{collections::BTreeSet, time::Duration};

// Its gate-edge hooks are reached from the runner's own code in a test-seams build.
#[cfg(any(test, feature = "test-seams"))]
pub mod tests;

const COVER_LIMIT: Duration = Duration::from_secs(10 * 60);
pub(super) const TOOL_BUSY: (&str, &str) = (
    "tool_call_in_flight",
    "the session has a held or in-flight tool call",
);

impl Runner {
    pub(crate) async fn stop_closed_for_rebuild(
        &self,
        key: &str,
        shared: bool,
    ) -> Result<(), ErrorBody> {
        let mut guard = Some(self.lock(key).await);
        let session = self
            .session(key)
            .map_err(|why| data::unavailable(why.message))?
            .ok_or_else(|| data::unavailable("the closed runner record is missing"))?;
        if shared
            && !self
                .retirement_reader_ready(key, &session, &mut guard)
                .await
                .map_err(cuts::store_error)?
        {
            return Err(data::unavailable(
                "Astrocyte has not yet read past the closed copy",
            ));
        }
        if let Some(host) = &session.host {
            let adapter = self.host_for(&session).map_err(cuts::store_error)?;
            self.session_io(key, &mut guard, adapter.stop(&session.key, &host.id))
                .await
                .map_err(|why| {
                    if super::io_phase::stale(&why) {
                        data::unavailable(
                            "the closed copy changed during native stop; repeat activate",
                        )
                    } else {
                        cuts::store_error(why)
                    }
                })?
                .map_err(cuts::store_error)?;
        }
        Ok(())
    }

    pub(crate) fn drop_closed_for_rebuild<'a>(
        &'a self,
        tx: &'a rusqlite::Transaction<'a>,
        key: &'a str,
    ) -> rusqlite::Result<()> {
        let runner = self.store.reading(tx, key);
        let session = runner
            .session::<SessionRecord>()?
            .ok_or(rusqlite::Error::InvalidQuery)?;
        runner.erase_content()?;
        crate::runner_snapshot::clear_portable(tx, key)
            .map_err(|why| rusqlite::Error::ToSqlConversionFailure(Box::new(why)))?;
        runner.erase_delivery_content(session.host.as_ref().map(|host| host.id.0.as_str()))?;
        for (table, column) in [
            ("harness_runner_send", "session_ref"),
            ("harness_runner_session", "session_ref"),
        ] {
            tx.execute(&format!("DELETE FROM {table} WHERE {column}=?1"), [key])?;
        }
        Ok(())
    }

    /// Erase the records of a chat that waits for its data while another computer has it, for
    /// the copy that a move brings. Unlike a closed copy it was never brought to rest: the
    /// store was copied in the middle of its work, which the arriving copy has behind it.
    pub(crate) fn drop_waiting_for_arrival<'a>(
        &'a self,
        tx: &'a rusqlite::Transaction<'a>,
        key: &'a str,
    ) -> rusqlite::Result<()> {
        let runner = self.store.reading(tx, key);
        let session = runner
            .session::<SessionRecord>()?
            .ok_or(rusqlite::Error::InvalidQuery)?;
        if let Some(host) = &session.host {
            runner.erase_held_inbox(&host.id.0)?;
        }
        self.drop_closed_for_rebuild(tx, key)?;
        runner.end_forks_for_arrival()?;
        // The check whether the agent was deleted, saved when an earlier stay of the chat on
        // this computer ended. It would delete the backup of the chat that arrives.
        crate::agent_streams::discard::cancel_unconfirmed(tx, key)?;
        tx.execute(
            "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
            [key],
        )?;
        Ok(())
    }

    /// Drop what is kept in memory for the records that [`Self::drop_waiting_for_arrival`]
    /// erased, once that is committed. From then on the chat no longer waits for its data.
    pub(crate) fn finish_arrival(&self, key: &str) {
        self.finish_return(key, true);
        crate::routing::Relay::session_retired(&self.store, key);
        self.returned(key);
    }

    /// Drop what is kept in memory of the closed copy of a chat that came back. Its records and
    /// its harness's file may be the arrived ones now.
    pub(crate) fn finish_return(&self, key: &str, rebuilt: bool) {
        // The copy that the move brought isn't the one a restore of the store left behind.
        self.restore_pending.lock().unwrap().remove(key);
        self.forget_chat(key, rebuilt);
    }

    /// Drop what this process holds in memory of the chat, whose records were changed below it.
    pub(super) fn forget_chat(&self, key: &str, rebuilt: bool) {
        self.store.returned(key, rebuilt);
        self.forget_display(key);
        self.forget_host_activity(key);
        self.forget_cache_facts(key);
        self.dispatched_calls.forget(key);
        self.store.step_causes.forget(key);
        self.store.content.forget(key);
        if let Some(compaction) = self.compaction() {
            compaction.sessions.returned(key);
        }
        self.wake.notify_one();
        self.stream_discard_watch_wake.notify_one();
    }

    pub fn set_move_cover(&self, cover: Cover) {
        let _ = self.move_cover.set(cover);
    }

    pub fn set_move_receiver(&self, receiver: data::receive::Receiver) {
        let _ = self.move_receiver.set(receiver);
    }

    pub fn note_pi_move_version(&self, reference: &str, native: &str, version: &str) {
        self.pi_move_versions.lock().unwrap().insert(
            reference.to_owned(),
            (native.to_owned(), version.to_owned()),
        );
    }

    #[cfg(any(unix, windows))]
    pub fn pi_move_billing_at(
        &self,
        launch: &super::host::Launch,
        paths: &super::host::PrivateHostPaths,
    ) -> Result<(bool, Option<u64>), crate::Error> {
        use data::receive::{self, BillingCut, Kind};
        let key = &launch.session_ref;
        let Some(receiver) = self.move_receiver.get() else {
            return Ok((false, None));
        };
        self.store.snapshot(key, |tx| {
            let Some((true, receipt)) = receive::admission(tx.tx, key)? else {
                return Ok((false, None));
            };
            if receipt.kind != Kind::Pi
                || !receiver
                    .pi_paths(key, &receipt)
                    .is_ok_and(|expected| &expected == paths)
                || receipt.folder.path != launch.project_root
                || !launch
                    .native_id
                    .as_ref()
                    .is_some_and(|id| id.0 == receipt.native)
            {
                return Ok((false, None));
            }
            let pending = tx.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
                [key],
                |row| row.get(0),
            )?;
            let bytes = match receipt.billing_cut {
                Some(BillingCut::Bytes(bytes)) => Some(bytes),
                _ => None,
            };
            Ok((pending, bytes))
        })
    }

    pub fn claude_move_billing_bytes(
        &self,
        reference: &str,
        native: uuid::Uuid,
    ) -> Result<Option<u64>, crate::Error> {
        use data::receive::{self, BillingCut, Kind};
        self.store.snapshot(reference, |tx| {
            let Some((true, receipt)) = receive::admission(tx.tx, reference)? else {
                return Ok(None);
            };
            Ok(match receipt.billing_cut {
                Some(BillingCut::Bytes(bytes))
                    if receipt.kind == Kind::ClaudeCode && receipt.native == native.to_string() =>
                {
                    Some(bytes)
                }
                _ => None,
            })
        })
    }

    /// The session folders of the Pi chats that came here and wait for their first start: those
    /// moved from another computer, and those that a person imported.
    #[cfg(any(unix, windows))]
    pub fn unstarted_pi_folders(
        &self,
        journal_directory: impl Fn(&str) -> Result<std::path::PathBuf, crate::Error>,
    ) -> Result<Vec<std::path::PathBuf>, crate::Error> {
        let keys =
            self.store.cuts.db.with_read(|conn| {
                conn.prepare(
                "SELECT pending.session_ref, json_extract(move.metadata, '$.pi_paths.session_dir')
                 FROM harness_runner_pending_import pending
                 LEFT JOIN runner_move_receive move USING (session_ref)
                 WHERE json_extract(move.metadata, '$.kind') = 'pi'
                    OR json_extract(CAST(pending.snapshot AS TEXT), '$.session.harness') = 'pi'",
            )?
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()
            })?;
        keys.into_iter()
            .map(|(key, retained)| {
                if let Some(path) = retained {
                    return Ok(std::path::PathBuf::from(path));
                }
                journal_directory(&key)
            })
            .collect()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn move_store_for_test(&self) -> std::sync::Arc<cortexkit_store::SqliteStore> {
        self.store.cuts.db.clone()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn move_snapshot_for_test(&self, reference: &str) -> Vec<u8> {
        self.move_snapshot_with_source_for_test(reference, None)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn move_snapshot_with_source_for_test(
        &self,
        reference: &str,
        source: Option<crate::runner_snapshot::Source>,
    ) -> Vec<u8> {
        self.store
            .snapshot(reference, |tx| {
                Ok(crate::runner_snapshot::snapshot_with_parts(
                    tx.tx,
                    reference,
                    source,
                    None,
                    self.serves_turn_end_stamps(),
                ))
            })
            .unwrap()
            .unwrap()
    }

    /// Refuse known writes before waiting for recovery. The dispatcher must not own an
    /// activity count: even reads can wait there, and a poll is not a write. The store
    /// checks again inside its writer; host mutations that can outlive a store call enter where
    /// the work actually starts.
    pub(super) fn check_move_operation(
        &self,
        binding: &Binding,
        method: &str,
    ) -> Result<(), Refusal> {
        if self.store.cuts.gate.enabled()
            && matches!(
                method,
                ops::SESSION_SEND
                    | HOST_START_EXTENSION
                    | ops::SESSION_ADOPT
                    | ops::SESSION_RETRACT
                    | ops::RUN_CANCEL
                    | ops::SESSION_STOP_ALL
                    | ops::SESSION_USER_COMMAND
                    | ops::SESSION_UPLOAD_BEGIN
                    | ops::SESSION_UPLOAD_APPEND
                    | ops::SESSION_UPLOAD_COMMIT
                    | ops::SESSION_REFRESH
                    | ops::SESSION_REFRESH_POLICY
                    | ops::SESSION_FLUSH_PREFIX
                    | ops::SESSION_RELEASE
                    | ops::SESSION_PROMOTE
                    | "session.apply_view"
            )
        {
            let reference = binding.session_ref()?;
            if matches!(
                method,
                ops::SESSION_SEND | HOST_START_EXTENSION | ops::SESSION_USER_COMMAND
            ) {
                return self.check_move_intake(&reference);
            }
            if let Err(refusal) = self.check_move_write(&reference) {
                if method != ops::SESSION_RELEASE
                    || (!self.is_releasable_harness_source(&reference)?
                        && matches!(self.moves(&reference), Some(Frozen::Moving(_))))
                {
                    return Err(refusal);
                }
            }
        }
        Ok(())
    }

    pub fn check_move_write(&self, reference: &str) -> Result<(), Refusal> {
        self.store.cuts.gate.check(reference).map_err(Into::into)
    }

    pub fn check_move_intake(&self, reference: &str) -> Result<(), Refusal> {
        self.store
            .cuts
            .gate
            .check_intake(reference)
            .map_err(Into::into)
    }

    pub(crate) fn check_move_write_code(&self, reference: &str) -> Result<(), &'static str> {
        self.store
            .cuts
            .gate
            .check(reference)
            .map_err(|why| why.code())
    }

    pub(crate) fn move_activity(&self, reference: &str, work: Work) -> Result<Activity, Refusal> {
        self.store
            .cuts
            .gate
            .enter(reference, work)
            .map_err(Into::into)
    }

    pub(crate) fn move_activity_code(
        &self,
        reference: &str,
        work: Work,
    ) -> Result<Activity, &'static str> {
        self.store
            .cuts
            .gate
            .enter(reference, work)
            .map_err(|why| why.code())
    }

    pub async fn agent_data(&self, mut request: Request) -> Result<Value, ErrorBody> {
        // Kept beside the saved request, not in it: 0.1.1 reads that with a contract library that
        // doesn't know the member, and has to find a move that this version began.
        let others = match &mut request {
            Request::Prepare(cut) => cut.others.take(),
            _ => None,
        };
        let others = others.as_ref();
        let cuts = &self.store.cuts;
        match &request {
            Request::Describe(_) => {
                let mut formats = data::receive::formats(self.move_receiver.get()).await;
                if self.closed_files().is_some() {
                    let kind = parts::REF_KIND.to_owned();
                    formats.writes.insert(kind, parts::write_format());
                    formats.reads.extend(parts::read_formats());
                }
                return Ok(data::describe(formats));
            }
            Request::Busy(req) => return self.move_busy(&req.refs),
            Request::Status(req) => {
                return Ok(data::value(StatusReply::new(
                    cuts.status(req.cut_id.as_str())?,
                )))
            }
            Request::Diverged(req) => {
                return data::receive::diverged(cuts, self.move_receiver.get(), req).await;
            }
            _ => {}
        }
        let cut_id = request.cut_id().expect("state-changing cut op").as_str();
        let _cut = cuts.lock(cut_id).await;
        if let Some(reply) = cuts.next(&request, others)? {
            if matches!(
                request.op(),
                cortexkit_role_agent_data::Op::Activate | cortexkit_role_agent_data::Op::Abort
            ) {
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.remove_files(cut_id).await;
                }
                self.drop_arriving(cut_id).await;
            }
            return Ok(reply);
        }
        match &request {
            Request::Prepare(req) => self.move_prepare(&request, req, others).await,
            Request::Abort(req) => {
                self.finish_started_state_frames(req).await?;
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.check_abort(cuts, cut_id)?;
                }
                self.check_parts_abort(req)?;
                let frozen = cuts::frozen_by(&cuts.db, cut_id).map_err(cuts::store_error)?;
                let reply = data::value(EmptyReply::new());
                cuts.finish_abort(&request, &reply, self.now())?;
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.remove_files(cut_id).await;
                }
                self.drop_arriving(cut_id).await;
                self.stream_discard_wake.notify_one();
                // A restored chat detached from this cut wasn't thawed by this abort.
                self.seal_again(&req.refs, (!frozen.is_empty()).then_some(&frozen));
                Ok(reply)
            }
            Request::Export(req) => self.move_export(&request, req).await,
            Request::Import(req) | Request::Activate(req) => {
                let receiver = self
                    .move_receiver
                    .get()
                    .ok_or_else(|| data::unsupported(request.op()))?;
                if matches!(request, Request::Import(_)) {
                    receiver.import(self, cuts, &request, req).await
                } else {
                    receiver.activate(self, cuts, &request, req).await
                }
            }
            Request::Release(req) => {
                let chats = chats(&req.refs);
                let sessions = self.move_sessions(&chats)?;
                let sessions: Vec<_> = chats
                    .iter()
                    .zip(&sessions)
                    .map(|(reference, (key, session))| {
                        (*reference, key.as_str(), session.launch.agent.as_deref())
                    })
                    .collect();
                let reply = cuts.release(&request, req, &sessions, self.now())?;
                for (_, key, _) in &sessions {
                    // Ends the subscriptions that are open on the copy.
                    self.store.window_changed(key);
                }
                self.stream_discard_wake.notify_one();
                self.stream_discard_watch_wake.notify_one();
                Ok(reply)
            }
            _ => Err(data::unsupported(request.op())),
        }
    }

    pub(crate) async fn prune_return_copies(
        &self,
        harness: &str,
        native: &str,
        original_launch: Option<uuid::Uuid>,
    ) {
        let Some(host) = self.hosts.get(harness) else {
            return;
        };
        if let Err(why) = host.prune_return_copies(native, original_launch).await {
            tracing::warn!(harness, native, %why, "older copies of the returned chat could not be trimmed");
        }
    }

    pub(crate) async fn move_receive_gates<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a str>,
    ) -> Vec<tokio::sync::OwnedMutexGuard<()>> {
        // Use the same keys as send admission, in order to avoid deadlocking overlapping moves.
        let keys: std::collections::BTreeSet<_> = keys.into_iter().collect();
        let mut gates = Vec::with_capacity(keys.len());
        for key in keys {
            gates.push(self.send_gate(key).await);
        }
        gates
    }

    pub(crate) fn enter_legacy_discard(&self, session: &str) -> Result<Activity, Frozen> {
        self.store.cuts.gate.enter_intake(session, Work::Write)
    }

    fn move_sessions(&self, refs: &[&Ref]) -> Result<Vec<(String, SessionRecord)>, ErrorBody> {
        refs.iter()
            .map(|reference| self.move_session(reference))
            .collect()
    }

    fn move_session(&self, reference: &Ref) -> Result<(String, SessionRecord), ErrorBody> {
        self.store
            .snapshot("", |tx| self.read_move_session(tx.tx, reference))
            .map_err(cuts::store_error)?
    }

    fn read_move_session(
        &self,
        tx: &rusqlite::Transaction<'_>,
        reference: &Ref,
    ) -> rusqlite::Result<Result<(String, SessionRecord), ErrorBody>> {
        let Some(harness) = data::ref_harness(&reference.ref_kind) else {
            return Ok(Err(unknown_ref(reference)));
        };
        let read = |key: &str| self.store.reading(tx, key).session::<SessionRecord>();
        let raw = &reference.r#ref;
        if cortexkit_role_agent_data::refs::is_session_ref(raw) {
            if let Some(session) = read(raw)? {
                return Ok(
                    held_session(reference, Some(session)).map(|session| (raw.clone(), session))
                );
            }
        }
        let key = super::route_session_ref(harness, raw);
        Ok(held_session(reference, read(&key)?).map(|session| (key, session)))
    }

    fn move_busy(&self, refs: &Refs) -> Result<Value, ErrorBody> {
        let cuts = &self.store.cuts;
        // Nobody works in a sealed part: what a seal step adds waits for the move. It is idle
        // here also after it was deleted, because the driver asks before it brings a chat back.
        let sessions = refs
            .iter()
            .map(|reference| match parts::is_part(reference) {
                true => Ok(None),
                false => self.move_session(reference).map(Some),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let busy = self
            .store
            .snapshot("", |tx| {
                sessions
                    .iter()
                    .map(|session| {
                        let Some((key, _)) = session else {
                            return Ok(BusyEntry::new(BusyState::Idle));
                        };
                        // The copy that stayed here when the chat left takes no writes, so
                        // nothing in it is in use. The driver asks for it before it brings
                        // the chat back.
                        // Nor in a restored copy that an arriving cut is allowed to replace.
                        if cuts.gate.closed(key)
                            || agent_streams::bring_back::replaceable_elsewhere(tx.tx, key)?
                        {
                            return Ok(BusyEntry::new(BusyState::Idle));
                        }
                        let dropped = waiting::dropped_by_a_move(&Tx::detached(tx.tx, key))?;
                        let (durable, run_id) = durable_reason_beside(tx.tx, key, &dropped)?;
                        let Some((code, text)) = reason(cuts.gate.blocked(key, None), durable)
                        else {
                            return Ok(BusyEntry::new(BusyState::Idle));
                        };
                        let entry = BusyEntry::new(BusyState::Busy)
                            .with_reason_code(code)
                            .with_reason(text);
                        if let Some(run_id) = run_id.filter(|_| code == reason_codes::RUN_ACTIVE) {
                            entry
                                .with_detail(serde_json::json!({"run_id": run_id}))
                                .map_err(|why| rusqlite::Error::ToSqlConversionFailure(why.into()))
                        } else {
                            Ok(entry)
                        }
                    })
                    .collect::<rusqlite::Result<_>>()
            })
            .map_err(cuts::store_error)?;
        Ok(data::value(BusyReply::new(busy)))
    }

    /// Refuse a cut that names a sealed part this computer hasn't got, or that leaves behind
    /// one that a chat of the cut can't do without.
    fn check_move_parts(
        &self,
        tx: &rusqlite::Transaction<'_>,
        req: &CutRequest,
        others: Option<&Refs>,
    ) -> rusqlite::Result<Result<(), ErrorBody>> {
        for reference in req.refs.iter() {
            if parts::is_part(reference) {
                let store = self.store.reading(tx, "");
                if store.closed_part_at(&reference.r#ref)?.is_none() {
                    return Ok(Err(parts::send::unknown_part(reference)));
                }
                continue;
            }
            // A session that isn't held here is refused where the others are read.
            if let Ok((key, _)) = self.read_move_session(tx, reference)? {
                let session = self.store.reading(tx, &key);
                let whole = parts::send::check_complete(&session, &req.refs, others)?;
                if let Err(refusal) = whole {
                    return Ok(Err(refusal));
                }
            }
        }
        Ok(Ok(()))
    }

    fn freeze_move_sessions(
        &self,
        req: &CutRequest,
        others: Option<&Refs>,
    ) -> Result<Vec<Head>, ErrorBody> {
        let cuts = &self.store.cuts;
        let id = req.cut_id.as_str();
        let chats = chats(&req.refs);
        let refs = chats.as_slice();
        #[cfg(any(test, feature = "test-seams"))]
        tests::at_gate_edge(tests::GateEdge::PrepareWaiting);
        let (heads, reservation, held) = cuts
            .db
            .with_conn_fenced(|tx| {
                if let Err(refusal) = self.check_move_parts(tx, req, others)? {
                    return Ok(Err(refusal));
                }
                let mut sessions = Vec::with_capacity(refs.len());
                for reference in refs {
                    // This is the same snapshot that will acquire the cut, not an earlier
                    // read that might miss a writer changing the session before prepare.
                    match self.read_move_session(tx, reference)? {
                        Ok(session) => sessions.push(session),
                        Err(refusal) => return Ok(Err(refusal)),
                    };
                }
                let keys: Vec<_> = sessions.iter().map(|(key, _)| key.as_str()).collect();
                if keys
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    != keys.len()
                {
                    return Ok(Err(ErrorBody::new(
                        cortexkit_role_agent_data::errors::RefusalCode::InvalidRequest,
                        "more than one ref names the same session",
                    )));
                }
                let durable: Vec<_> = keys
                    .iter()
                    .map(|key| {
                        let dropped = waiting::dropped_by_a_move(&Tx::detached(tx, key))?;
                        durable_reason_beside(tx, key, &dropped).map(|(reason, _)| reason)
                    })
                    .collect::<rusqlite::Result<_>>()?;
                if durable.iter().any(Option::is_some) {
                    return Ok(Err(busy_reply(
                        refs,
                        keys.iter()
                            .zip(durable)
                            .enumerate()
                            .filter_map(|(i, (key, durable))| {
                                reason(cuts.gate.blocked(key, Some(id)), durable).map(|r| (i, r))
                            }),
                    )));
                }
                let heads = sessions
                    .iter()
                    .map(|(key, session)| producer::head_of(key, session))
                    .collect::<Option<Vec<_>>>();
                let Some(heads) = heads else {
                    return Ok(Err(data::unavailable(
                        "a session's harness history is not available",
                    )));
                };
                // Publish before the writer is released. The reservation rolls back just
                // the new in-memory entries if either the SQL or its commit fails.
                #[cfg(any(test, feature = "test-seams"))]
                tests::at_gate_edge(tests::GateEdge::PrepareChecked);
                let reservation = match cuts.gate.reserve(id, &keys) {
                    Ok(reservation) => reservation,
                    Err(blocked) => {
                        return Ok(Err(busy_reply(
                            refs,
                            blocked.into_iter().filter_map(|(i, blocked)| {
                                reason(Some(blocked), None).map(|r| (i, r))
                            }),
                        )))
                    }
                };
                for key in &keys {
                    waiting::drop_for_a_move(tx, key, self.now())?;
                }
                cuts::begin(
                    tx,
                    id,
                    &req.refs,
                    heads.iter().zip(&sessions).map(|(head, (_, session))| {
                        (
                            head.session_ref.as_str(),
                            session.session.as_str(),
                            head.native.as_str(),
                        )
                    }),
                )?;
                if others.is_some() {
                    parts::put_others(tx, id, others)?;
                }
                let held = cuts.parts.hold(id, parts::locators(&req.refs));
                Ok(Ok((heads, reservation, held)))
            })
            .map_err(cuts::store_error)??;
        reservation.committed();
        for head in &heads {
            self.cancel_history_intake(head.session_ref.as_str());
        }
        held.keep();
        // The senders of dropped messages are told.
        self.wake.notify_one();
        Ok(heads)
    }

    async fn move_prepare(
        &self,
        request: &Request,
        req: &CutRequest,
        others: Option<&Refs>,
    ) -> Result<Value, ErrorBody> {
        // Before anything of the chats is stopped. The freeze looks again.
        self.store
            .snapshot("", |tx| self.check_move_parts(tx.tx, req, others))
            .map_err(cuts::store_error)??;
        let mut at_work = false;
        for (key, _) in self.move_sessions(&chats(&req.refs))? {
            self.recover_restored(&key)
                .await
                .map_err(|refusal| data::unavailable(refusal.message))?;
            at_work |= !self
                .end_process_before_move(&key)
                .await
                .map_err(cuts::store_error)?;
        }
        // The freeze is refused with what the chat is busy with, if it can be named.
        let heads = self.freeze_move_sessions(req, others)?;
        if at_work {
            self.cancel_prepare(req)?;
            return Err(data::unavailable("a chat was at work as its move began"));
        }
        let covered = tokio::time::timeout(
            COVER_LIMIT,
            self.seal_move_sessions(req.cut_id.as_str(), &req.refs, heads),
        )
        .await
        .unwrap_or_else(|_| {
            Err(data::unavailable(
                "agent-data stream cover did not finish in 10 minutes",
            ))
        });
        let cuts = &self.store.cuts;
        match covered.and_then(|reply| {
            cuts.finish_prepare(request, &reply)?;
            Ok(reply)
        }) {
            Ok(reply) => Ok(reply),
            Err(refusal) => {
                self.cancel_prepare(req)?;
                Err(refusal)
            }
        }
    }

    fn cancel_prepare(&self, req: &CutRequest) -> Result<(), ErrorBody> {
        let cuts = &self.store.cuts;
        cuts.cancel_prepare(req.cut_id.as_str(), self.now())?;
        self.stream_discard_wake.notify_one();
        self.seal_again(&req.refs, None);
        Ok(())
    }

    /// Export does not append to the stream: prepare already wrote the frozen runner state
    /// and returned the end and digest that cover it. Export confirms that the frozen
    /// snapshot still frames to those bytes, and records the evidence a later return
    /// uses to reopen the closed local copy.
    async fn move_export(&self, request: &Request, req: &CutRequest) -> Result<Value, ErrorBody> {
        let cut = req.cut_id.as_str();
        let mut items = Vec::with_capacity(req.refs.len());
        let mut digests = Vec::with_capacity(req.refs.len());
        for reference in req.refs.as_slice() {
            if parts::is_part(reference) {
                let container = parts::container(&reference.r#ref);
                let end = self.confirm_part(cut, &container).await?;
                items.push(ExportedItem::new(container, end));
                continue;
            }
            let (key, _) = self.move_session(reference)?;
            let proof = self.confirm_move_state(cut, reference, &key).await?;
            items.push(ExportedItem::new(&key, proof.digest.end));
            digests.push((key, proof));
        }
        let reply = data::value(ExportReply::new(items));
        self.store.cuts.finish_export(request, &reply, &digests)?;
        Ok(reply)
    }

    async fn finish_started_state_frames(&self, req: &CutRequest) -> Result<(), ErrorBody> {
        let cut = req.cut_id.as_str();
        let journal = Journal(self.store.cuts.db.clone());
        tokio::time::timeout(COVER_LIMIT, async {
            for reference in req.refs.as_slice() {
                let Some(harness) = data::ref_harness(&reference.ref_kind) else {
                    continue;
                };
                let name_key = super::route_session_ref(harness, &reference.r#ref);
                for key in [&reference.r#ref, &name_key] {
                    if journal.unfinished(cut, key).map_err(cuts::store_error)? {
                        // Finish any partial frame before the freeze can lift. A normal
                        // harness write cannot follow a truncated runner-state frame.
                        self.write_move_state(cut, reference, key, None)
                            .await
                            .map_err(|error| {
                                data::unavailable(format!(
                                    "cannot finish a started runner-state frame: {}",
                                    error.message
                                ))
                            })?;
                    }
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            data::unavailable("finishing a started runner-state frame did not finish in 10 minutes")
        })?
    }

    /// Append the frozen runner snapshot after `base`, the stream end that the
    /// harness history just reached. Without `base`, only resume or confirm a frame this cut already
    /// journaled: the cursor and Engram's digest show how much of it is written, so a
    /// retry never appends it twice.
    async fn write_move_state(
        &self,
        cut: &str,
        reference: &Ref,
        key: &str,
        base: Option<agent_streams::door::Digest>,
    ) -> Result<agent_streams::door::Digest, ErrorBody> {
        let store = self.store.clone();
        let cut_owned = cut.to_owned();
        let reference_owned = reference.clone();
        let key = key.to_owned();
        let turn_end_stamps = self.serves_turn_end_stamps();
        let (head, snapshot) = tokio::task::spawn_blocking(move || {
            snapshot_for_export(&store, &cut_owned, &reference_owned, &key, turn_end_stamps)
        })
        .await
        .map_err(cuts::store_error)??;
        let cover = self
            .move_cover
            .get()
            .ok_or_else(|| data::unavailable("the agent-stream producer is not running"))?;
        cover
            .runner_state(head, cut, base, snapshot)
            .await
            .map_err(|error| match error.code.as_str() {
                "unavailable" => data::unavailable(error.message),
                "runner_state_not_frozen" => not_frozen(reference),
                _ => export_refusal(&error.code, error.message),
            })
    }

    async fn confirm_move_state(
        &self,
        cut: &str,
        reference: &Ref,
        key: &str,
    ) -> Result<cuts::ExportProof, ErrorBody> {
        let journal = Journal(self.store.cuts.db.clone());
        let store = self.store.clone();
        let cut_owned = cut.to_owned();
        let reference_owned = reference.clone();
        let key_owned = key.to_owned();
        let turn_end_stamps = self.serves_turn_end_stamps();
        let (snapshot, native, pi_header) = tokio::task::spawn_blocking(move || {
            let (head, snapshot) = snapshot_for_export(
                &store,
                &cut_owned,
                &reference_owned,
                &key_owned,
                turn_end_stamps,
            )?;
            let native = cuts::NativeStamp::read(&head).map_err(cuts::store_error)?;
            let pi_header = cuts::NativeStamp::pi_header(&head).map_err(cuts::store_error)?;
            Ok::<_, ErrorBody>((snapshot, native, pi_header))
        })
        .await
        .map_err(cuts::store_error)??;
        let Some((prefix, Some(digest))) = journal.written(cut, key).map_err(cuts::store_error)?
        else {
            return Err(data::unavailable(
                "prepare did not record this cut's runner state; abort the cut and prepare again",
            ));
        };
        agent_streams::check_journaled(snapshot.clone(), &prefix)
            .map_err(|error| export_refusal(&error.code, error.message))?;
        Ok(cuts::ExportProof {
            digest,
            native,
            snapshot: String::from_utf8(snapshot).expect("runner snapshot is JSON"),
            pi_header,
        })
    }

    /// Bring each frozen head's stream to the end of its harness history, then append its
    /// frozen runner state.
    /// The returned end and digest include that state, so a cut Entorhinal seals at
    /// prepare's values carries it to the receiver.
    async fn seal_move_sessions(
        &self,
        cut: &str,
        refs: &Refs,
        heads: Vec<Head>,
    ) -> Result<Value, ErrorBody> {
        let journal = Journal(self.store.cuts.db.clone());
        let chats = chats(refs);
        let sessions = futures_util::future::try_join_all(chats.into_iter().zip(heads).map(
            |(reference, head)| {
                let journal = journal.clone();
                async move {
                    let key = head.session_ref.clone();
                    let cover = self.move_cover.get().ok_or_else(|| {
                        data::unavailable("the agent-stream producer is not running")
                    })?;
                    // An earlier attempt at this prepare already started the frame. The
                    // stream stays suspended behind it, so no harness history can follow; the
                    // frame itself is resumed or confirmed from the journal.
                    let started = journal
                        .prefix(cut, &key)
                        .map_err(cuts::store_error)?
                        .is_some();
                    let base = if started {
                        None
                    } else {
                        let version = self.file_move_version(&head).await?;
                        Some(
                            cover
                                .session_at_version(head, version)
                                .await
                                .map_err(|error| cover_refusal(reference, error))?,
                        )
                    };
                    let sealed = self.write_move_state(cut, reference, &key, base).await?;
                    let format = self.recorded_format(reference, &key)?;
                    Ok::<_, ErrorBody>(PreparedItem::new(
                        &reference.ref_kind,
                        &reference.r#ref,
                        key,
                        format!("reserved:{MODULE_ID}"),
                        sealed.end,
                        sealed.digest,
                        format,
                        true,
                    ))
                }
            },
        ))
        .await?;
        // One after the other: a part is large, and each copy holds a piece of it in memory.
        let (mut sessions, mut items) = (sessions.into_iter(), Vec::with_capacity(refs.len()));
        for reference in refs.iter() {
            items.push(match parts::is_part(reference) {
                true => self.send_part(cut, reference).await?,
                false => sessions.next().expect("one item for each chat"),
            });
        }
        Ok(data::value(PrepareReply::new(items, Vec::new())))
    }

    /// The prepared item's format, from the harness version the runner state just written
    /// records for the conversation ([`snapshot_for_export`]).
    fn recorded_format(&self, reference: &Ref, key: &str) -> Result<String, ErrorBody> {
        let harness =
            data::ref_harness(&reference.ref_kind).ok_or_else(|| unknown_ref(reference))?;
        let version: String = self
            .store
            .cuts
            .db
            .with_read(|conn| {
                conn.query_row(
                    "SELECT host_version FROM harness_runner_move_stream WHERE session_ref=?1",
                    [key],
                    |row| row.get(0),
                )
            })
            .map_err(cuts::store_error)?;
        Ok(data::format(
            harness,
            &version,
            agent_streams::frame::FRAME_VERSION,
        ))
    }

    async fn file_move_version(&self, head: &Head) -> Result<Option<String>, ErrorBody> {
        let version = match head.harness.as_str() {
            crate::runner::host::PI => self
                .pi_move_versions
                .lock()
                .unwrap()
                .get(&head.session_ref)
                .filter(|(native, _)| native == &head.native)
                .map(|(_, version)| version.clone()),
            crate::runner::host::CLAUDE_CODE => {
                let agent_streams::sources::Source::File { path } = &head.source else {
                    unreachable!("Claude Code produces session files")
                };
                let path = path.clone();
                let native = head.native.clone();
                tokio::task::spawn_blocking(move || {
                    data::receive::claude_move_version(&path, &native)
                })
                .await
                .map_err(cuts::store_error)?
                .map_err(|why| {
                    if why.kind() == std::io::ErrorKind::NotFound {
                        ErrorBody::with_typed_detail(
                            Detail::Busy(BusyDetail::new(vec![BusyRef::new(
                                "claude-code-session",
                                &head.session_ref,
                                "the source journal is missing",
                            )
                            .with_reason_code(producer::STREAM_SOURCE_MISSING)])),
                            "the source journal is missing",
                        )
                    } else {
                        export_refusal("source_host_version_unknown", why.to_string())
                    }
                })?
            }
            crate::runner::host::ANTIGRAVITY => {
                let agent_streams::sources::Source::Journal { program, .. } = &head.source else {
                    unreachable!("Antigravity keeps a chat in a database")
                };
                Some(program.version.clone())
            }
            _ => return Ok(None),
        };
        let version = match (version, self.host_for_harness(&head.harness)) {
            (None, Ok(host)) => host.installed_move_version().await.map_err(|why| {
                let message = why.refusal(&head.harness).message;
                match why {
                    super::program_refusal::NoProgram::NoAnswer(_) => data::unavailable(message),
                    _ => export_refusal("source_host_version_unknown", message),
                }
            })?,
            (version, _) => version,
        };
        let version = version.ok_or_else(|| {
            export_refusal(
                "source_host_version_unknown",
                format!(
                    "the source did not report a host version for {}",
                    head.session_ref
                ),
            )
        })?;
        Ok(Some(version))
    }
}

fn snapshot_for_export(
    store: &super::store::Store,
    cut: &str,
    reference: &Ref,
    key: &str,
    turn_end_stamps: bool,
) -> Result<(Head, Vec<u8>), ErrorBody> {
    store
        .snapshot(key, |tx| {
            let session = match held_session(reference, tx.session::<SessionRecord>()?) {
                Ok(session) => session,
                Err(error) => return Ok(Err(error)),
            };
            let frozen: bool = tx.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM runner_move_freeze WHERE session_ref=?1 AND cut_id=?2)",
            rusqlite::params![key, cut],
            |row| row.get(0),
        )?;
            if !frozen {
                return Ok(Err(not_frozen(reference)));
            }
            let Some(head) = producer::head_of(key, &session) else {
                return Ok(Err(data::unavailable(
                    "the session's harness history is not available",
                )));
            };
            let source = if matches!(
                head.source,
                agent_streams::sources::Source::Records { .. }
                    | agent_streams::sources::Source::Journal { .. }
            ) || matches!(
                head.harness.as_str(),
                crate::runner::host::PI | crate::runner::host::CLAUDE_CODE
            ) {
                // The producer records the frozen file host's actual version at prepare;
                // for OpenCode the cursor already knows the stream header's version.
                let host_version: String = tx.tx.query_row(
                    "SELECT host_version FROM harness_runner_move_stream WHERE session_ref=?1",
                    [key],
                    |row| row.get(0),
                )?;
                Some(crate::runner_snapshot::Source {
                    agent_id: session.launch.agent.expect("held head has an agent"),
                    harness: session.harness,
                    host_version,
                })
            } else {
                None
            };
            let refs: String = tx.tx.query_row(
                "SELECT refs FROM runner_move_cut WHERE cut_id=?1",
                [cut],
                |row| row.get(0),
            )?;
            let refs: Refs = serde_json::from_str(&refs)
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let moving: Vec<&str> = parts::locators(&refs).collect();
            let sealed = tx.sealed_history(&moving)?;
            Ok(crate::runner_snapshot::snapshot_with_parts(
                tx.tx,
                key,
                source,
                sealed,
                turn_end_stamps,
            )
            .map(|snapshot| (head, snapshot))
            .map_err(|error| match error {
                crate::runner_snapshot::Error::Sql(error) => cuts::store_error(error),
                _ => export_refusal(error.code(), error.to_string()),
            }))
        })
        .map_err(cuts::store_error)?
}

/// Prepare returns busy for a stream still filling or a missing source file, so the
/// move coordinator can retry. Other stream errors return unavailable.
fn cover_refusal(reference: &Ref, error: agent_streams::door::DoorError) -> ErrorBody {
    if matches!(
        error.code.as_str(),
        producer::STREAM_NOT_READY | producer::STREAM_SOURCE_MISSING
    ) {
        ErrorBody::with_typed_detail(
            Detail::Busy(BusyDetail::new(vec![BusyRef::new(
                &reference.ref_kind,
                &reference.r#ref,
                &error.message,
            )
            .with_reason_code(error.code)])),
            error.message,
        )
    } else {
        data::unavailable(format!("{}: {}", error.code, error.message))
    }
}

fn not_frozen(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::InvalidState(InvalidStateDetail::new(Step::Prepared)),
        format!("session {} is not frozen by this cut", reference.r#ref),
    )
}

fn export_refusal(code: &str, message: impl Into<String>) -> ErrorBody {
    ErrorBody::with_participant_failed_detail(ParticipantFailedDetail::new(code), message)
}

fn unknown_ref(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&reference.ref_kind, &reference.r#ref)),
        "the runner does not hold this head session",
    )
}

fn held_session(
    reference: &Ref,
    session: Option<SessionRecord>,
) -> Result<SessionRecord, ErrorBody> {
    session
        .filter(|s| {
            agent_streams::is_agent_head(s)
                && data::REF_KINDS.contains(&(s.harness.as_str(), reference.ref_kind.as_str()))
        })
        .ok_or_else(|| unknown_ref(reference))
}

pub(super) type BusyReason = (&'static str, &'static str);

/// The references that name a chat, without the sealed parts among them.
fn chats(refs: &Refs) -> Vec<&Ref> {
    let chats = refs.iter().filter(|reference| !parts::is_part(reference));
    chats.collect()
}

fn busy_reply(refs: &[&Ref], busy: impl Iterator<Item = (usize, BusyReason)>) -> ErrorBody {
    let refs = busy
        .map(|(i, (code, text))| {
            let reference = &refs[i];
            BusyRef::new(&reference.ref_kind, &reference.r#ref, text).with_reason_code(code)
        })
        .collect();
    ErrorBody::with_typed_detail(
        Detail::Busy(BusyDetail::new(refs)),
        "one or more sessions are busy",
    )
}

pub(super) fn reason(blocked: Option<Blocked>, durable: Option<BusyReason>) -> Option<BusyReason> {
    match blocked {
        Some(Blocked::Frozen) => Some((
            "session_moving",
            "the session is frozen for an agent-data cut",
        )),
        Some(Blocked::Active(Work::Compaction)) => {
            Some(("compaction_wait", "the session is waiting for compaction"))
        }
        Some(Blocked::Active(Work::Tool)) => Some(TOOL_BUSY),
        Some(Blocked::Active(Work::Write)) => durable.or(Some((
            reason_codes::TURN_IN_FLIGHT,
            "a session operation is still writing",
        ))),
        None => durable,
    }
}

/// What the store says the session is busy with, and the run it concerns. Not counted are the
/// sends `beside`, which the caller found to wait for a turn that the session doesn't start.
pub(super) fn durable_reason_beside(
    conn: &Connection,
    session: &str,
    beside: &BTreeSet<String>,
) -> rusqlite::Result<(Option<BusyReason>, Option<String>)> {
    let beside = serde_json::to_string(beside).expect("send ids are JSON");
    let (reason, run_id): (u8, Option<String>) = conn.query_row(
        &format!("WITH current_run AS (
            SELECT run_id FROM harness_runner_run INDEXED BY harness_runner_live_run
            WHERE session_ref=?1 AND json_extract(summary,'$.state') IN ('active','pending')
            ORDER BY json_extract(summary,'$.state')='active' DESC, seq LIMIT 1
        ), current_fork AS (
            SELECT json_extract(a.record,'$.flight.run_id') AS run_id
            FROM harness_runner_fork f JOIN harness_runner_fork_ask a USING (fork_id)
            WHERE f.session_ref=?1 AND json_type(a.record,'$.flight')='object'
            ORDER BY f.fork_id, a.ask_id LIMIT 1
        )
         SELECT CASE
            WHEN EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND state IN ('dispatched','held'))
              OR EXISTS(SELECT 1 FROM harness_runner_live_call l WHERE l.session_ref=?1 AND {live_call_run_open})
              OR EXISTS(SELECT 1 FROM harness_runner_native_pending WHERE session_ref=?1)
              OR EXISTS(SELECT 1 FROM harness_runner_call WHERE session_ref=?1 AND outcome='pending') THEN 1
            WHEN EXISTS(SELECT 1 FROM current_run) OR EXISTS(SELECT 1 FROM current_fork) THEN 2
            WHEN EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted'
               AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)
               AND send_id NOT IN (SELECT value FROM json_each(?2))) THEN 3
            WHEN EXISTS(SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL) THEN 4
            ELSE 0 END, COALESCE((SELECT run_id FROM current_run), (SELECT run_id FROM current_fork))",
            live_call_run_open = super::store::records::live_call_run_open()
        ),
        [session, &beside], |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let reason = match reason {
        1 => Some(TOOL_BUSY),
        2 => Some((
            reason_codes::RUN_ACTIVE,
            "the session has an active or pending run",
        )),
        3 => Some((
            reason_codes::SEND_QUEUED,
            "a send is waiting to be delivered",
        )),
        4 => Some(("command_pending", "a user command is still in flight")),
        _ => None,
    };
    Ok((reason, run_id))
}
