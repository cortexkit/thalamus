use super::{ops, Binding, Refusal, Runner, SessionRecord, HOST_START_EXTENSION};
use crate::{
    agent_data::{
        self as data, cuts,
        export::Journal,
        freeze::{Activity, Blocked, Work},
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
        RefusalCode, UnknownRefDetail,
    },
    export::{ExportReply, ExportedItem},
    prepare::{PrepareReply, PreparedItem},
    refs::{Ref, Refs},
    release::ReleaseTarget,
    request::{CutRequest, Request},
    status::StatusReply,
    step::Step,
    EmptyReply,
};
use rusqlite::Connection;
use serde_json::Value;
use std::time::Duration;

#[cfg(test)]
pub(super) mod tests;

const COVER_LIMIT: Duration = Duration::from_secs(10 * 60);
const TOOL_BUSY: (&str, &str) = (
    "tool_call_in_flight",
    "the session has a held or in-flight tool call",
);

impl Runner {
    pub(crate) fn set_move_cover(&self, cover: Cover) {
        let _ = self.move_cover.set(cover);
    }

    pub(crate) fn set_move_receiver(&self, receiver: data::receive::Receiver) {
        let _ = self.move_receiver.set(receiver);
    }

    pub(crate) fn note_pi_move_version(&self, reference: &str, native: &str, version: &str) {
        if data::DECLARED || cfg!(test) {
            self.pi_move_versions.lock().unwrap().insert(
                reference.to_owned(),
                (native.to_owned(), version.to_owned()),
            );
        }
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn pending_pi_move_at(
        &self,
        launch: &super::host::Launch,
        paths: &super::host::PrivateHostPaths,
    ) -> bool {
        use data::receive::{self, Kind};
        if !(data::DECLARED || cfg!(test)) {
            return false;
        }
        let key = &launch.session_ref;
        self.move_receiver.get().is_some_and(|receiver| {
            receiver.pi_paths(key).is_ok_and(|expected| &expected == paths)
                && self.store.snapshot(key, |tx| {
                    let Some((true, pending)) = receive::admission(tx.tx, key)? else { return Ok(false); };
                    Ok(pending.kind == Kind::Pi
                        && pending.folder.path == launch.project_root
                        && launch.native_id.as_ref().is_some_and(|id| id.0 == pending.native)
                        && tx.tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
                            [key], |row| row.get::<_, bool>(0),
                        )?)
                }).unwrap_or(false)
        })
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn pending_pi_move_folders(
        &self,
        data_root: &std::path::Path,
    ) -> Result<Vec<std::path::PathBuf>, crate::Error> {
        if !(data::DECLARED || cfg!(test)) {
            return Ok(Vec::new());
        }
        let keys = self.store.cuts.db.with_read(|conn| {
            conn.prepare(
                "SELECT move.session_ref FROM runner_move_receive move
                 JOIN harness_runner_pending_import pending USING (session_ref)
                 WHERE json_extract(move.metadata, '$.kind') = 'pi'",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        keys.into_iter()
            .map(|key| {
                let paths = crate::pi_hosted::sessions::plan_paths(data_root, &key)?;
                Ok(paths
                    .session_file
                    .parent()
                    .expect("Pi journal directory")
                    .to_owned())
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn move_store_for_test(&self) -> std::sync::Arc<cortexkit_store::SqliteStore> {
        self.store.cuts.db.clone()
    }

    #[cfg(test)]
    pub(crate) fn move_snapshot_for_test(&self, reference: &str) -> Vec<u8> {
        self.move_snapshot_with_source_for_test(reference, None)
    }

    #[cfg(test)]
    pub(crate) fn move_snapshot_with_source_for_test(
        &self,
        reference: &str,
        source: Option<crate::runner_snapshot::Source>,
    ) -> Vec<u8> {
        self.store
            .snapshot(reference, |tx| {
                Ok(crate::runner_snapshot::snapshot_with_source(
                    tx.tx, reference, source,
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
            self.check_move_write(&binding.session_ref()?)?;
        }
        Ok(())
    }

    pub(crate) fn check_move_write(&self, reference: &str) -> Result<(), Refusal> {
        self.store.cuts.gate.check(reference).map_err(Into::into)
    }

    pub(crate) fn move_activity(&self, reference: &str, work: Work) -> Result<Activity, Refusal> {
        self.store
            .cuts
            .gate
            .enter(reference, work)
            .map_err(Into::into)
    }

    pub(crate) async fn agent_data(&self, request: Request) -> Result<Value, ErrorBody> {
        let cuts = &self.store.cuts;
        match &request {
            Request::Describe(_) => return Ok(data::value(data::describe())),
            Request::Busy(req) => return self.move_busy(&req.refs),
            Request::Status(req) => {
                return Ok(data::value(StatusReply::new(
                    cuts.status(req.cut_id.as_str())?,
                )))
            }
            Request::Diverged(_) => return Err(data::unsupported(request.op())),
            Request::Release(req) if !matches!(req.target, ReleaseTarget::Holder { .. }) => {
                return Err(ErrorBody::new(
                    RefusalCode::InvalidRequest,
                    "this participant only accepts a holder release target",
                ));
            }
            _ => {}
        }
        let cut_id = request.cut_id().expect("state-changing cut op").as_str();
        let _cut = cuts.lock(cut_id).await;
        if let Some(reply) = cuts.next(&request)? {
            if matches!(
                request.op(),
                cortexkit_role_agent_data::Op::Activate | cortexkit_role_agent_data::Op::Abort
            ) {
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.remove_files(cut_id);
                }
            }
            return Ok(reply);
        }
        match &request {
            Request::Prepare(req) => self.move_prepare(&request, req).await,
            Request::Abort(req) => {
                self.finish_started_exports(req).await?;
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.check_abort(cuts, cut_id).await?;
                }
                let reply = data::value(EmptyReply::new());
                cuts.finish_abort(&request, &reply)?;
                if let Some(receiver) = self.move_receiver.get() {
                    receiver.remove_files(cut_id);
                }
                Ok(reply)
            }
            Request::Export(req) => self.move_export(&request, req).await,
            Request::Import(req) | Request::Activate(req) => {
                let receiver = self
                    .move_receiver
                    .get()
                    .ok_or_else(|| data::unsupported(request.op()))?;
                // Prefrontal starting a brand-new head and a move arriving for the same
                // session must not both create it.
                // Lock in ref order so concurrent cuts with overlapping sets cannot deadlock.
                let mut keys: Vec<_> = req
                    .refs
                    .as_slice()
                    .iter()
                    .map(|reference| reference.r#ref.as_str())
                    .collect();
                keys.sort_unstable();
                keys.dedup();
                let mut gates = Vec::with_capacity(keys.len());
                for key in keys {
                    gates.push(self.send_gate(key).await);
                }
                if matches!(request, Request::Import(_)) {
                    receiver.import(cuts, &request, req).await
                } else {
                    receiver.activate(cuts, &request, req).await
                }
            }
            Request::Release(req) => {
                self.move_sessions(&req.refs)?;
                Err(data::unsupported(request.op()))
            }
            _ => Err(data::unsupported(request.op())),
        }
    }

    fn move_sessions(&self, refs: &Refs) -> Result<Vec<SessionRecord>, ErrorBody> {
        refs.as_slice()
            .iter()
            .map(|reference| self.move_session(reference))
            .collect()
    }

    fn move_session(&self, reference: &Ref) -> Result<SessionRecord, ErrorBody> {
        let session = self
            .store
            .snapshot(&reference.r#ref, |tx| tx.session::<SessionRecord>())
            .map_err(cuts::store_error)?;
        held_session(reference, session)
    }

    fn move_busy(&self, refs: &Refs) -> Result<Value, ErrorBody> {
        let cuts = &self.store.cuts;
        self.move_sessions(refs)?;
        let busy = cuts
            .db
            .with_read(|conn| {
                refs.as_slice()
                    .iter()
                    .map(|reference| {
                        let durable = durable_reason(conn, &reference.r#ref)?;
                        Ok(
                            match reason(cuts.gate.blocked(&reference.r#ref, None), durable) {
                                Some((code, text)) => BusyEntry::new(BusyState::Busy)
                                    .with_reason_code(code)
                                    .with_reason(text),
                                None => BusyEntry::new(BusyState::Idle),
                            },
                        )
                    })
                    .collect::<rusqlite::Result<_>>()
            })
            .map_err(cuts::store_error)?;
        Ok(data::value(BusyReply::new(busy)))
    }

    fn freeze_move_sessions(&self, req: &CutRequest) -> Result<Vec<Head>, ErrorBody> {
        let cuts = &self.store.cuts;
        let id = req.cut_id.as_str();
        let refs = req.refs.as_slice();
        let keys: Vec<_> = refs
            .iter()
            .map(|reference| reference.r#ref.as_str())
            .collect();
        #[cfg(test)]
        tests::at_gate_edge(tests::GateEdge::PrepareWaiting);
        let (heads, reservation) = cuts
            .db
            .with_conn_fenced(|tx| {
                let mut sessions = Vec::with_capacity(refs.len());
                for reference in refs {
                    // This is the same snapshot that will acquire the cut, not an earlier
                    // read that might miss a writer changing the session before prepare.
                    let session = self
                        .store
                        .reading(tx, &reference.r#ref)
                        .session::<SessionRecord>()?;
                    match held_session(reference, session) {
                        Ok(session) => sessions.push(session),
                        Err(refusal) => return Ok(Err(refusal)),
                    };
                }
                let durable: Vec<_> = keys
                    .iter()
                    .map(|key| durable_reason(tx, key))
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
                let heads = refs
                    .iter()
                    .zip(sessions.iter())
                    .map(|(r, s)| producer::head_of(&r.r#ref, s))
                    .collect::<Option<Vec<_>>>();
                let Some(heads) = heads else {
                    return Ok(Err(data::unavailable(
                        "a session's harness history is not available",
                    )));
                };
                // Publish before the writer is released. The reservation rolls back just
                // the new in-memory entries if either the SQL or its commit fails.
                #[cfg(test)]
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
                cuts::begin(
                    tx,
                    id,
                    &req.refs,
                    heads.iter().zip(&sessions).map(|(head, session)| {
                        (
                            head.session_ref.as_str(),
                            session.session.as_str(),
                            head.native.as_str(),
                        )
                    }),
                )?;
                Ok(Ok((heads, reservation)))
            })
            .map_err(cuts::store_error)??;
        reservation.committed();
        Ok(heads)
    }

    async fn move_prepare(&self, request: &Request, req: &CutRequest) -> Result<Value, ErrorBody> {
        let heads = self.freeze_move_sessions(req)?;
        let covered = tokio::time::timeout(COVER_LIMIT, self.cover_move_sessions(&req.refs, heads))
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
                cuts.cancel_prepare(req.cut_id.as_str(), &req.refs)?;
                Err(refusal)
            }
        }
    }

    async fn move_export(&self, request: &Request, req: &CutRequest) -> Result<Value, ErrorBody> {
        let cut = req.cut_id.as_str();
        let job = async {
            let mut items = Vec::with_capacity(req.refs.len());
            for reference in req.refs.as_slice() {
                let end = self.export_move_session(cut, reference).await?;
                items.push(ExportedItem::new(&reference.r#ref, end));
            }
            Ok(data::value(ExportReply::new(items)))
        };
        let reply = tokio::time::timeout(COVER_LIMIT, job)
            .await
            .map_err(|_| data::unavailable("agent-data export did not finish in 10 minutes"))??;
        self.store.cuts.finish_export(request, &reply)?;
        Ok(reply)
    }

    async fn finish_started_exports(&self, req: &CutRequest) -> Result<(), ErrorBody> {
        let cut = req.cut_id.as_str();
        let journal = Journal(self.store.cuts.db.clone());
        tokio::time::timeout(COVER_LIMIT, async {
            for reference in req.refs.as_slice() {
                if journal
                    .unfinished(cut, &reference.r#ref)
                    .map_err(cuts::store_error)?
                {
                    // Finish any partial frame before the freeze can lift. A normal
                    // harness write cannot follow a truncated runner-state frame.
                    self.export_move_session(cut, reference)
                        .await
                        .map_err(|error| {
                            data::unavailable(format!(
                                "cannot finish a started export: {}",
                                error.message
                            ))
                        })?;
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| data::unavailable("finishing a started export did not finish in 10 minutes"))?
    }

    async fn export_move_session(&self, cut: &str, reference: &Ref) -> Result<u64, ErrorBody> {
        let journal = Journal(self.store.cuts.db.clone());
        let store = self.store.clone();
        let cut_owned = cut.to_owned();
        let reference_owned = reference.clone();
        let (head, snapshot) = tokio::task::spawn_blocking(move || {
            snapshot_for_export(&store, &cut_owned, &reference_owned)
        })
        .await
        .map_err(cuts::store_error)??;
        let cover = self
            .move_cover
            .get()
            .ok_or_else(|| data::unavailable("the agent-stream producer is not running"))?;
        let base =
            if journal
                .prefix(cut, &reference.r#ref)
                .map_err(cuts::store_error)?
                .is_some()
            {
                None
            } else {
                Some(cover.session(head.clone()).await.map_err(|error| {
                    data::unavailable(format!("{}: {}", error.code, error.message))
                })?)
            };
        let result = cover
            .runner_state(head, cut, base, snapshot)
            .await
            .map_err(|error| match error.code.as_str() {
                "unavailable" => data::unavailable(error.message),
                "runner_state_not_frozen" => not_frozen(reference),
                _ => export_refusal(&error.code, error.message),
            })?;
        Ok(result.end)
    }

    async fn cover_move_sessions(&self, refs: &Refs, heads: Vec<Head>) -> Result<Value, ErrorBody> {
        let items = futures_util::future::try_join_all(refs.as_slice().iter().zip(heads).map(
            |(reference, head)| async move {
                let cover = self
                    .move_cover
                    .get()
                    .ok_or_else(|| data::unavailable("the agent-stream producer is not running"))?;
                let version = self.file_move_version(&head).await?;
                let covered = cover
                    .session_at_version(head, version)
                    .await
                    .map_err(|error| {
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
                    })?;
                Ok(PreparedItem::new(
                    &reference.ref_kind,
                    &reference.r#ref,
                    &reference.r#ref,
                    format!("reserved:{MODULE_ID}"),
                    covered.end,
                    covered.digest,
                    data::STREAM_FORMAT,
                    true,
                ))
            },
        ))
        .await?;
        Ok(data::value(PrepareReply::new(items, Vec::new())))
    }

    async fn file_move_version(&self, head: &Head) -> Result<Option<String>, ErrorBody> {
        use data::receive::{self, Kind};
        let (version, kind, required) = match head.harness.as_str() {
            crate::pi_head::HARNESS => (
                self.pi_move_versions
                    .lock()
                    .unwrap()
                    .get(&head.session_ref)
                    .filter(|(native, _)| native == &head.native)
                    .map(|(_, version)| version.clone()),
                Kind::Pi,
                receive::PI_MOVE_VERSION,
            ),
            crate::claude_code::HARNESS => {
                let agent_streams::sources::Source::File { path } = &head.source else {
                    unreachable!("Claude Code produces session files")
                };
                let path = path.clone();
                let native = head.native.clone();
                let version = tokio::task::spawn_blocking(move || {
                    receive::claude_move_version(&path, &native)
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
                })?;
                (version, Kind::ClaudeCode, receive::CLAUDE_MOVE_VERSION)
            }
            _ => return Ok(None),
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
        receive::check_version(kind, &version, required)?;
        Ok(Some(version))
    }
}

fn snapshot_for_export(
    store: &super::store::Store,
    cut: &str,
    reference: &Ref,
) -> Result<(Head, Vec<u8>), ErrorBody> {
    let key = &reference.r#ref;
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
            let source = if matches!(head.source, agent_streams::sources::Source::Records { .. })
                || matches!(
                    head.harness.as_str(),
                    crate::pi_head::HARNESS | crate::claude_code::HARNESS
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
            Ok(
                crate::runner_snapshot::snapshot_with_source(tx.tx, key, source)
                    .map(|snapshot| (head, snapshot))
                    .map_err(|error| match error {
                        crate::runner_snapshot::Error::Sql(error) => cuts::store_error(error),
                        _ => export_refusal(error.code(), error.to_string()),
                    }),
            )
        })
        .map_err(cuts::store_error)?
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

type BusyReason = (&'static str, &'static str);

fn busy_reply(refs: &[Ref], busy: impl Iterator<Item = (usize, BusyReason)>) -> ErrorBody {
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

fn reason(blocked: Option<Blocked>, durable: Option<BusyReason>) -> Option<BusyReason> {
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

fn durable_reason(conn: &Connection, session: &str) -> rusqlite::Result<Option<BusyReason>> {
    let reason: u8 = conn.query_row(
        "SELECT CASE
            WHEN EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND state IN ('dispatched','held'))
              OR EXISTS(SELECT 1 FROM harness_runner_live_call WHERE session_ref=?1)
              OR EXISTS(SELECT 1 FROM harness_runner_native_pending WHERE session_ref=?1)
              OR EXISTS(SELECT 1 FROM harness_runner_call WHERE session_ref=?1 AND outcome='pending') THEN 1
            WHEN EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.state') IN ('active','pending')) THEN 2
            WHEN EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted'
               AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)) THEN 3
            WHEN EXISTS(SELECT 1 FROM harness_runner_user_command WHERE session_ref=?1 AND invocation_id<>'' AND terminal_ms IS NULL) THEN 4
            ELSE 0 END",
        [session], |row| row.get(0),
    )?;
    Ok(match reason {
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
    })
}
