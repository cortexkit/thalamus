use super::{ops, Binding, Refusal, Runner, SessionRecord};
use crate::{
    agent_data::{
        self as data, cuts,
        freeze::{Activity, State, Work},
    },
    agent_streams::{
        self,
        producer::{self, Cover, Head},
    },
    MODULE_ID,
};
use cortexkit_role_agent_data::{
    busy::{reason_codes, BusyEntry, BusyReply, BusyState},
    errors::{BusyDetail, BusyRef, Detail, ErrorBody, UnknownRefDetail},
    prepare::{PrepareReply, PreparedItem},
    refs::{Ref, Refs},
    request::{CutRequest, Request},
    status::StatusReply,
    EmptyReply,
};
use rusqlite::Connection;
use serde_json::Value;
use std::time::Duration;

#[cfg(test)]
mod tests;

const COVER_LIMIT: Duration = Duration::from_secs(10 * 60);
const TOOL_BUSY: (&str, &str) = (
    "tool_call_in_flight",
    "the session has a held or in-flight tool call",
);

impl Runner {
    pub(crate) fn set_move_cover(&self, cover: Cover) {
        let _ = self.move_cover.set(cover);
    }

    pub(super) fn enter_move_operation(
        &self,
        binding: &Binding,
        method: &str,
    ) -> Result<Option<Activity>, Refusal> {
        if method == ops::ROLE_DESCRIBE
            || super::recovery_reads::stored_read(method)
            || super::fork::OPS.contains(&method)
            || matches!(method, "session.entries" | "session.applied_view")
        {
            return Ok(None);
        }
        self.move_activity(&binding.session_ref()?, Work::Write)
            .map(Some)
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
            _ => {}
        }
        let cut_id = request.cut_id().expect("state-changing cut op").as_str();
        let _cut = cuts.lock(cut_id).await;
        if let Some(reply) = cuts.next(&request)? {
            return Ok(reply);
        }
        match &request {
            Request::Prepare(req) => self.move_prepare(&request, req).await,
            Request::Abort(_) => {
                let reply = data::value(EmptyReply::new());
                cuts.finish_abort(&request, &reply)?;
                Ok(reply)
            }
            Request::Export(req) => {
                self.move_sessions(&req.refs)?;
                Err(data::unsupported(request.op()))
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
            .map(|reference| {
                let session = self
                    .store
                    .snapshot(&reference.r#ref, |tx| tx.session::<SessionRecord>())
                    .map_err(cuts::store_error)?;
                session
                    .filter(|s| {
                        agent_streams::is_agent_head(s)
                            && data::REF_KINDS
                                .contains(&(s.harness.as_str(), reference.ref_kind.as_str()))
                    })
                    .ok_or_else(|| unknown_ref(reference))
            })
            .collect()
    }

    fn move_busy(&self, refs: &Refs) -> Result<Value, ErrorBody> {
        let cuts = &self.store.cuts;
        let gate = cuts.gate.read();
        self.move_sessions(refs)?;
        let busy = cuts
            .db
            .with_read(|conn| {
                refs.as_slice()
                    .iter()
                    .map(|reference| {
                        Ok(match reason(conn, &gate, &reference.r#ref, None)? {
                            Some((code, text)) => BusyEntry::new(BusyState::Busy)
                                .with_reason_code(code)
                                .with_reason(text),
                            None => BusyEntry::new(BusyState::Idle),
                        })
                    })
                    .collect::<rusqlite::Result<_>>()
            })
            .map_err(cuts::store_error)?;
        Ok(data::value(BusyReply::new(busy)))
    }

    fn freeze_move_sessions(&self, req: &CutRequest) -> Result<Vec<Head>, ErrorBody> {
        let cuts = &self.store.cuts;
        let id = req.cut_id.as_str();
        let mut gate = cuts.gate.exclusive();
        let sessions = self.move_sessions(&req.refs)?;
        let busy = cuts
            .db
            .with_conn_fenced(|tx| {
                let mut busy = Vec::new();
                for reference in req.refs.as_slice() {
                    if let Some((code, text)) = reason(tx, &gate, &reference.r#ref, Some(id))? {
                        busy.push(
                            BusyRef::new(&reference.ref_kind, &reference.r#ref, text)
                                .with_reason_code(code),
                        );
                    }
                }
                if !busy.is_empty() {
                    return Ok(Err(busy));
                }
                let heads = req
                    .refs
                    .as_slice()
                    .iter()
                    .zip(sessions.iter())
                    .map(|(r, s)| producer::head_of(&r.r#ref, s))
                    .collect::<Option<Vec<_>>>();
                if let Some(heads) = &heads {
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
                }
                Ok(Ok(heads))
            })
            .map_err(cuts::store_error)?;
        let heads = busy
            .map_err(|busy| {
                ErrorBody::with_typed_detail(
                    Detail::Busy(BusyDetail::new(busy)),
                    "one or more sessions are busy",
                )
            })?
            .ok_or_else(|| data::unavailable("a session's harness history is not available"))?;
        gate.frozen.extend(
            req.refs
                .as_slice()
                .iter()
                .map(|r| (r.r#ref.clone(), id.to_owned())),
        );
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
                cuts.cancel_prepare(req.cut_id.as_str())?;
                Err(refusal)
            }
        }
    }

    async fn cover_move_sessions(&self, refs: &Refs, heads: Vec<Head>) -> Result<Value, ErrorBody> {
        let items = futures_util::future::try_join_all(refs.as_slice().iter().zip(heads).map(
            |(reference, head)| async move {
                let cover = self
                    .move_cover
                    .get()
                    .ok_or_else(|| data::unavailable("the agent-stream producer is not running"))?;
                let covered = cover.session(head).await.map_err(|error| {
                    data::unavailable(format!("{}: {}", error.code, error.message))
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
}

fn unknown_ref(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&reference.ref_kind, &reference.r#ref)),
        "the runner does not hold this head session",
    )
}

fn reason(
    conn: &Connection,
    gate: &State,
    session: &str,
    same_cut: Option<&str>,
) -> rusqlite::Result<Option<(&'static str, &'static str)>> {
    if gate
        .frozen
        .get(session)
        .is_some_and(|cut| Some(cut.as_str()) != same_cut)
    {
        return Ok(Some((
            "session_moving",
            "the session is frozen for an agent-data cut",
        )));
    }
    if matches!(gate.pending(session), Some(Work::Compaction)) {
        return Ok(Some((
            "compaction_wait",
            "the session is waiting for compaction",
        )));
    }
    if matches!(gate.pending(session), Some(Work::Tool)) {
        return Ok(Some(TOOL_BUSY));
    }
    let reason: u8 = conn.query_row(
        "SELECT CASE
            WHEN EXISTS(SELECT 1 FROM harness_runner_tool_call WHERE session_ref=?1 AND state IN ('dispatched','held'))
              OR EXISTS(SELECT 1 FROM harness_runner_live_call WHERE session_ref=?1)
              OR EXISTS(SELECT 1 FROM harness_runner_native_pending WHERE session_ref=?1)
              OR EXISTS(SELECT 1 FROM harness_runner_call WHERE session_ref=?1 AND outcome='pending') THEN 1
            WHEN EXISTS(SELECT 1 FROM harness_runner_run WHERE session_ref=?1 AND json_extract(summary,'$.state') IN ('active','pending')) THEN 2
            WHEN EXISTS(SELECT 1 FROM harness_runner_send WHERE session_ref=?1 AND json_extract(record,'$.state')='accepted'
              AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending' OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)) THEN 3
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
        _ if gate.pending(session).is_some() => Some((
            reason_codes::TURN_IN_FLIGHT,
            "a session operation is still writing",
        )),
        _ => None,
    })
}
