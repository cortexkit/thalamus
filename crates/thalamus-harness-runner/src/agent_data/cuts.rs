use super::{
    fences,
    freeze::Gate,
    parts::{self, hold::Holds},
    unavailable, value,
};
use crate::agent_streams::{bring_back, door::Digest};
use cortexkit_role_agent_data::{
    errors::{Detail, ErrorBody, InvalidStateDetail, RefusalCode},
    idempotency::{compare, Repeat},
    refs::{Ref, Refs},
    release::{ReleaseReply, ReleaseRequest, ReleaseTarget},
    request::Request,
    step::{self, Step, StepRefusal},
    Op,
};
use cortexkit_role_llm_runner::session_retention::SessionHeldElsewhereDetail;
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

#[derive(Clone)]
pub struct Cuts {
    pub db: Arc<SqliteStore>,
    pub gate: Gate,
    /// The sealed parts whose files a cut that isn't over needs as they are.
    pub(crate) parts: Holds,
    locks: Arc<Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub struct Closed {
    pub cut: String,
    pub native: String,
    pub digest: Digest,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub(crate) struct ExportProof {
    pub digest: Digest,
    pub native: NativeStamp,
    pub snapshot: String,
    pub pi_header: Option<usize>,
}

#[derive(Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
pub(crate) enum NativeStamp {
    Records(Option<i64>),
    File {
        len: u64,
        modified: std::time::SystemTime,
    },
    /// The highest key of each table of a chat's own database.
    Journal(BTreeMap<String, crate::agent_streams::journal::Key>),
}

impl NativeStamp {
    pub(crate) fn read(head: &crate::agent_streams::producer::Head) -> Result<Self, crate::Error> {
        use crate::agent_streams::sources::Source;
        match &head.source {
            Source::Records {
                database, native, ..
            } => {
                let db = crate::host_db::open_readonly(database)?;
                let newest = db.read(|conn| {
                    Ok(conn.query_row(
                        "SELECT MAX(seq) FROM session_message WHERE session_id=?1",
                        [native],
                        |row| row.get::<_, Option<i64>>(0),
                    )?)
                })?;
                Ok(Self::Records(newest))
            }
            Source::File { path } => {
                let metadata = std::fs::symlink_metadata(path)?;
                if !metadata.is_file() {
                    return Err("the native journal is not a regular file".into());
                }
                Ok(Self::File {
                    len: metadata.len(),
                    modified: metadata.modified()?,
                })
            }
            Source::Journal { file, .. } => crate::agent_streams::journal::write::newest_keys(file)
                .map(Self::Journal)
                .map_err(|why| why.message.into()),
        }
    }

    pub(crate) fn pi_header(
        head: &crate::agent_streams::producer::Head,
    ) -> Result<Option<usize>, crate::Error> {
        use std::io::{BufRead, Read};
        if head.harness != crate::runner::host::PI {
            return Ok(None);
        }
        let crate::agent_streams::sources::Source::File { path } = &head.source else {
            return Ok(None);
        };
        let mut header = Vec::new();
        let bytes = std::io::BufReader::new(std::fs::File::open(path)?.take(65_536))
            .read_until(b'\n', &mut header)?;
        if header.last() != Some(&b'\n') {
            return Err("the Pi journal has no complete header".into());
        }
        Ok(Some(bytes))
    }
}

pub(crate) fn closed(conn: &Connection, key: &str) -> rusqlite::Result<Option<Closed>> {
    let row: Option<(String, String)> = conn
        .query_row(
            "SELECT f.cut_id, f.native_session FROM runner_move_freeze f
         JOIN runner_move_cut c ON c.cut_id=f.cut_id
         WHERE f.session_ref=?1 AND c.step='released'",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    row.map(|(cut, native)| {
        let (_, digest) = export_digests(conn, &cut)?
            .into_iter()
            .find(|(r, _)| r == key)
            .ok_or(rusqlite::Error::InvalidQuery)?;
        Ok(Closed {
            cut,
            native,
            digest,
        })
    })
    .transpose()
}

/// A returning cut shares the session-ref container and the daemon-attested stream
/// with the cut that closed the local copy. The backup service appends without
/// rewinding offsets.
pub(super) fn compare_closed(closed: &Closed, incoming: &Digest) -> Option<Return> {
    match closed.digest.end.cmp(&incoming.end) {
        std::cmp::Ordering::Less => Some(Return::Rebuild),
        std::cmp::Ordering::Equal if closed.digest.digest == incoming.digest => {
            Some(Return::Reopen)
        }
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Return {
    Reopen,
    Rebuild,
}

pub(crate) fn open_closed(conn: &Connection, key: &str, closed: &Closed) -> rusqlite::Result<()> {
    fences::remove(conn, &closed.cut)?;
    if conn.execute(
        "DELETE FROM runner_move_freeze WHERE session_ref=?1 AND cut_id=?2",
        params![key, closed.cut],
    )? != 1
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    fences::install(conn, &closed.cut)?;
    erase_export_proof(conn, &closed.cut, key)?;
    crate::agent_streams::discard::cancel_unconfirmed(conn, key)?;
    conn.execute(
        "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
        [key],
    )?;
    Ok(())
}

fn erase_export_proof(conn: &Connection, cut: &str, key: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![cut, format!("internal.export_proof:{key}")],
    )?;
    Ok(())
}

pub(super) fn forget_restored_export(
    conn: &Connection,
    cut: &str,
    key: &str,
) -> rusqlite::Result<()> {
    erase_export_proof(conn, cut, key)?;
    let mut digests = export_digests(conn, cut)?;
    let before = digests.len();
    digests.retain(|(session, _)| session != key);
    if before != digests.len() {
        conn.execute("UPDATE runner_move_reply SET reply=?2 WHERE cut_id=?1 AND op='internal.export_digests'",
            params![cut, value(digests).to_string()])?;
    }
    Ok(())
}

/// The saved answer that marks a waiting chat as brought by a cut, before the chat's name.
pub(super) const ARRIVING: &str = "internal.arriving:";

/// The waiting chats that an open move brings here, each with its cuts.
pub(super) fn arriving(
    db: &SqliteStore,
) -> Result<BTreeMap<String, BTreeSet<String>>, crate::Error> {
    let rows: Vec<(String, String)> = db.with_read(|conn| {
        conn.prepare(
            "SELECT substr(r.op, length(?1)+1), r.cut_id FROM runner_move_reply r
             JOIN runner_move_cut c USING(cut_id)
             WHERE r.op GLOB ?1||'*' AND c.step IN ('none','imported')",
        )?
        .query_map([ARRIVING], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect()
    })?;
    let mut arriving = BTreeMap::<_, BTreeSet<_>>::new();
    for (session, cut) in rows {
        arriving.entry(session).or_default().insert(cut);
    }
    Ok(arriving)
}

/// Drop the marks of every cut, or of one.
pub(crate) fn forget_arrivals(conn: &Connection, cut: Option<&str>) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE op GLOB ?1||'*' AND (?2 IS NULL OR cut_id=?2)",
        params![ARRIVING, cut],
    )?;
    Ok(())
}

pub(crate) fn forget_restored_arrivals(conn: &Connection, kept: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM runner_move_reply WHERE op GLOB ?1||'*'
          AND substr(op,length(?1)+1) NOT IN (SELECT value FROM json_each(?2))",
        params![ARRIVING, kept],
    )?;
    Ok(())
}

impl Cuts {
    /// Those of `keys` that wait here while another computer has them come with cut `id` now:
    /// the bring-back task leaves them alone until the cut is activated or aborted, also after
    /// a restart and also when this import fails.
    pub(super) fn begin_arrival(
        &self,
        id: &str,
        refs: &Refs,
        keys: &[&str],
    ) -> Result<(), ErrorBody> {
        let mut added = Vec::new();
        let begun = self.db.with_conn_fenced(|tx| {
            for &key in keys {
                if !bring_back::waits_elsewhere(tx, key)?
                    && !(bring_back::checking(tx, key)? && is_closed(tx, key)?)
                {
                    continue;
                }
                match self.gate.arrive(id, key) {
                    Some(true) => added.push(key),
                    Some(false) => {}
                    None => {
                        return Ok(Err(unavailable(
                            "the chat's data are being written back from the backup",
                        )))
                    }
                }
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES (?1,?2,'none')
                     ON CONFLICT(cut_id) DO UPDATE SET refs=excluded.refs WHERE step='none'",
                    params![id, value(refs).to_string()],
                )?;
                tx.execute(
                    "INSERT OR IGNORE INTO runner_move_reply VALUES (?1,?2,'null','null')",
                    params![id, format!("{ARRIVING}{key}")],
                )?;
            }
            Ok(Ok(()))
        });
        // The refusal above commits what was written for an earlier key, so only a failed
        // transaction takes the marks back.
        if begun.is_err() {
            for key in added {
                self.gate.arrival_ended(id, Some(key));
            }
        }
        begun.map_err(store_error)?
    }

    pub(crate) fn open(db: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        let gate = Gate::load(&db)?;
        if gate.has_freezes() {
            db.with_conn_fenced(|tx| fences::restore(tx))?;
        }
        Ok(Self {
            gate,
            parts: Holds::load(&db)?,
            db,
            locks: Default::default(),
        })
    }

    pub(crate) async fn lock(&self, id: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.locks.lock().unwrap_or_else(|p| p.into_inner());
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(id).and_then(Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(id.to_owned(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        lock.lock_owned().await
    }

    pub(crate) fn status(&self, id: &str) -> Result<Step, ErrorBody> {
        self.db
            .with_read(|conn| cut(conn, id).map(|(step, _)| step))
            .map_err(store_error)
    }

    /// For mutation callers holding the cut lock: replay precedes the step and ref checks.
    /// `others` is what a `prepare` names beside its own references.
    pub(crate) fn next(
        &self,
        request: &Request,
        others: Option<&Refs>,
    ) -> Result<Option<Value>, ErrorBody> {
        let op = request.op();
        let id = request.cut_id().expect("cut operation").as_str();
        let (previous, (current, started), harness_move, before) =
            self.db
                .with_read(|conn| {
                    let previous = conn.query_row(
                "SELECT request, reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                params![id, op.method()],
                |r| Ok((read_json::<Value>(r, 0)?, read_json::<Value>(r, 1)?)),
            ).optional()?;
                    let harness_move = crate::runner::harness_move::owns_cut(conn, id)?;
                    let before = parts::others(conn, id)?;
                    Ok((previous, cut(conn, id)?, harness_move, before))
                })
                .map_err(store_error)?;
        // A harness switch (moving a head's conversation to another harness on this
        // computer) freezes the session through the same store write that freezes a
        // computer-to-computer move, so no send or run lands on it meanwhile. Only
        // harness_move may finish or abort that cut.
        if harness_move {
            return Err(ErrorBody::new(
                RefusalCode::IdReused,
                "this cut belongs to a harness move",
            ));
        }
        if let Some((params, reply)) = previous {
            let first = Request::decode(op.method(), &params)
                .map_err(|_| unavailable("the saved agent-data request is malformed"))?;
            let same = op != Op::Prepare || same_others(before.as_ref(), others);
            return if same && compare(&first, request) == Repeat::Replay {
                if op == Op::Export && current == Step::Exported {
                    // A restore can thaw one chat of a cut without discarding the kept
                    // chats' replies. The old export no longer describes the whole cut.
                    for reference in request.refs().expect("export refs").as_slice() {
                        if let Some(harness) = super::ref_harness(&reference.ref_kind) {
                            let routed =
                                crate::runner::route_session_ref(harness, &reference.r#ref);
                            let frozen = self
                                .db
                                .with_read(|conn| {
                                    conn.query_row(
                                        "SELECT EXISTS(SELECT 1 FROM runner_move_freeze
                                 WHERE cut_id=?1 AND session_ref IN (?2,?3))",
                                        params![id, reference.r#ref, routed],
                                        |row| row.get::<_, bool>(0),
                                    )
                                })
                                .map_err(store_error)?;
                            if !frozen {
                                return Err(ErrorBody::with_typed_detail(
                                    Detail::InvalidState(InvalidStateDetail::new(current)),
                                    format!(
                                        "session {} is not frozen by this cut",
                                        reference.r#ref
                                    ),
                                ));
                            }
                        }
                    }
                }
                Ok(Some(reply))
            } else {
                Err(ErrorBody::new(
                    RefusalCode::IdReused,
                    "this cut already answered a different request for this operation",
                ))
            };
        }
        step::advance(op, current).map_err(|error| match error {
            StepRefusal::CutUnknown => ErrorBody::new(error.code(), "no earlier step for this cut"),
            StepRefusal::InvalidState { step } => invalid(InvalidStateDetail::new(step)),
        })?;
        let refs = request.refs().expect("cut operation");
        step::check_ref_set(op, current, started.as_ref(), refs).map_err(invalid)?;
        // A crash before a prepare reply leaves a durable freeze, but not a prepared cut.
        // Only the same ref set can finish that interrupted prepare.
        if op == Op::Prepare {
            if let Some(started) = started.filter(|set| !set.same_set(refs)) {
                return Err(invalid(
                    InvalidStateDetail::new(current).with_refs(started.as_slice().to_vec()),
                ));
            }
        }
        Ok(None)
    }

    pub(crate) fn finish_prepare(&self, request: &Request, reply: &Value) -> Result<(), ErrorBody> {
        self.db
            .with_conn_fenced(|tx| finish(tx, request, Step::Prepared, reply))
            .map_err(store_error)
    }

    pub(crate) fn finish_export(
        &self,
        request: &Request,
        reply: &Value,
        proof: &[(String, ExportProof)],
    ) -> Result<(), ErrorBody> {
        self.db
            .with_conn_fenced(|tx| {
                let result = finish_after_export(tx, request, Step::Exported, reply)?;
                if matches!(result, Finish::Done) {
                    let id = request.cut_id().expect("export has a cut").as_str();
                    let digests: Vec<_> = proof.iter().map(|(key, proof)| (key, &proof.digest)).collect();
                    tx.execute(
                        "INSERT INTO runner_move_reply VALUES (?1, 'internal.export_digests', 'null', ?2)",
                        params![id, value(digests).to_string()],
                    )?;
                    for (key, proof) in proof {
                        tx.execute("INSERT INTO runner_move_reply VALUES (?1,?2,'null',?3)",
                            params![id, format!("internal.export_proof:{key}"), value(proof).to_string()])?;
                    }
                }
                Ok(result)
            })
            .map_err(store_error)?
            .require_finished()
    }

    pub(crate) fn release(
        &self,
        request: &Request,
        req: &ReleaseRequest,
        sessions: &[(&Ref, &str, Option<&str>)],
        now: u64,
    ) -> Result<Value, ErrorBody> {
        let id = req.cut_id.as_str();
        let reply = value(ReleaseReply::new(true));
        self.db.with_conn_fenced(|tx| {
            let digests = export_digests(tx, id)?;
            for &(reference, session, _) in sessions {
                let frozen = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM runner_move_freeze WHERE session_ref=?1 AND cut_id=?2)",
                    params![session, id], |r| r.get::<_, bool>(0),
                )?;
                if !frozen {
                    return Ok(Err(ErrorBody::with_typed_detail(
                        Detail::InvalidState(InvalidStateDetail::new(Step::Exported)),
                        format!("session {} is not frozen by this cut", reference.r#ref),
                    )));
                }
                if !digests.iter().any(|(key, _)| key == session) {
                    return Ok(Err(unavailable(format!("the exported stream digest for {} was not recorded", reference.r#ref))));
                }
            }
            finish(tx, request, Step::Released, &reply)?;
            fences::remove(tx, id)?;
            fences::install(tx, id)?;
            for &(_, key, agent) in sessions {
                if let Some(agent) = agent {
                    crate::agent_streams::discard::enqueue_closed(tx, key, agent, now)?;
                }
            }
            parts::discard_sent(tx, id, now)?;
            Ok(Ok(()))
        }).map_err(store_error)??;
        self.gate.close(
            sessions.iter().map(|(_, key, _)| *key),
            release_detail(&req.target),
        );
        self.parts.end(id);
        Ok(reply)
    }

    pub(crate) fn finish_abort(
        &self,
        request: &Request,
        reply: &Value,
        now: u64,
    ) -> Result<(), ErrorBody> {
        let id = request.cut_id().expect("abort has a cut").as_str();
        self.finish_thaw(id, |tx, keys| {
            let outcome = finish_after_export(tx, request, Step::Aborted, reply)?;
            if matches!(outcome, Finish::Done) {
                super::receive::unstage(tx, id)?;
                forget_arrivals(tx, Some(id))?;
                parts::discard_sent(tx, id, now)?;
                parts::forget_arrived(tx, None, Some(id))?;
                for key in keys {
                    erase_export_proof(tx, id, key)?;
                }
            }
            Ok(outcome)
        })?
        .require_finished()?;
        self.gate.arrival_ended(id, None);
        Ok(())
    }

    /// Undo a refused prepare. A runner-state frame that prepare started but did not
    /// finish keeps the freeze: harness bytes must never follow a partial frame, so a
    /// retry of the same prepare or an abort finishes the frame first. A finished frame
    /// may stay in the stream, because a later prepare appends a newer one.
    pub(crate) fn cancel_prepare(&self, id: &str, now: u64) -> Result<(), ErrorBody> {
        self.finish_thaw(id, |tx, _| {
            if cut(tx, id)?.0 != Step::None {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if !super::export::clear(tx, id)? {
                return Ok(Finish::StateWriting);
            }
            parts::discard_sent(tx, id, now)?;
            tx.execute(
                "DELETE FROM runner_move_cut WHERE cut_id=?1 AND step='none'",
                [id],
            )?;
            Ok(Finish::Done)
        })?;
        Ok(())
    }

    fn finish_thaw(
        &self,
        id: &str,
        finish: impl FnOnce(&Connection, &[String]) -> rusqlite::Result<Finish>,
    ) -> Result<Finish, ErrorBody> {
        let (outcome, keys) = self
            .db
            .with_conn_fenced(|tx| {
                let keys = tx
                    .prepare("SELECT session_ref FROM runner_move_freeze WHERE cut_id=?1")?
                    .query_map([id], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let outcome = finish(tx, &keys)?;
                if matches!(outcome, Finish::Done) {
                    fences::remove(tx, id)?;
                    tx.execute("DELETE FROM runner_move_freeze WHERE cut_id=?1", [id])?;
                }
                Ok((outcome, keys))
            })
            .map_err(store_error)?;
        if !matches!(outcome, Finish::Done) {
            return Ok(outcome);
        }
        // Keep admission closed through commit: opening before it would let external
        // work start even if SQLite rolled back the thaw. A racing writer can be refused
        // once more, but cannot slip through a freeze that is still durable.
        self.gate.thaw(id, keys.iter().map(String::as_str));
        self.parts.end(id);
        Ok(outcome)
    }
}

pub(crate) fn is_closed(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_move_freeze f JOIN runner_move_cut c ON c.cut_id=f.cut_id
         WHERE f.session_ref=?1 AND c.step='released')",
        [key], |r| r.get(0),
    )
}

/// Whether the chat `key` lives elsewhere, so that its name stays held here: a move closed the
/// copy that stayed, or the restored record that waited for the chat was deleted.
pub(crate) fn is_held(conn: &Connection, key: &str) -> rusqlite::Result<bool> {
    Ok(is_closed(conn, key)? || bring_back::is_parked(conn, key)?)
}

/// Retire what is left here of the chat `key`, which [`is_held`], past its move's fence.
pub(crate) fn retiring_held(
    conn: &Connection,
    key: &str,
    work: impl FnOnce() -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    let Some(closed) = closed(conn, key)? else {
        return past_held_fence(conn, key, work);
    };
    fences::remove(conn, &closed.cut)?;
    work()?;
    erase_export_proof(conn, &closed.cut, key)?;
    fences::install(conn, &closed.cut)
}

/// Do `work` on the rows of the closed copy `key`, which its move fences.
pub(crate) fn past_closed_fence<T>(
    conn: &Connection,
    key: &str,
    work: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    let closed = closed(conn, key)?.ok_or(rusqlite::Error::InvalidQuery)?;
    fences::remove(conn, &closed.cut)?;
    let done = work()?;
    fences::install(conn, &closed.cut)?;
    Ok(done)
}

/// Do `work` on the rows of the chat `key`, which [`is_held`]. No fence stands around the
/// record that only waited for its chat.
pub(crate) fn past_held_fence<T>(
    conn: &Connection,
    key: &str,
    work: impl FnOnce() -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    if is_closed(conn, key)? {
        past_closed_fence(conn, key, work)
    } else if bring_back::is_parked(conn, key)? {
        work()
    } else {
        Err(rusqlite::Error::InvalidQuery)
    }
}

/// The chat `key` comes to this computer again after what was left of it here was deleted: its
/// name is free. Answers the cut that had closed its copy, if a move had.
pub(crate) fn free_name(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    let closed = closed(conn, key)?;
    if let Some(closed) = &closed {
        open_closed(conn, key, closed)?;
    }
    bring_back::forget(conn, key)?;
    // Here stands whether the chat's stream is to be discarded once its agent is deleted. Left
    // from the copy that went, it could empty the stream of the chat that arrives.
    crate::agent_streams::discard::cancel_unconfirmed(conn, key)?;
    conn.execute(
        "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
        [key],
    )?;
    Ok(closed.map(|closed| closed.cut))
}

/// Whether a repeated `prepare` names the same rest of its cut. A missing list differs from an
/// empty one, as any other member of a request does.
fn same_others(first: Option<&Refs>, again: Option<&Refs>) -> bool {
    match (first, again) {
        (Some(first), Some(again)) => first.same_set(again),
        (first, again) => first.is_none() && again.is_none(),
    }
}

enum Finish {
    Done,
    StateWriting,
}

impl Finish {
    fn require_finished(self) -> Result<(), ErrorBody> {
        match self {
            Self::Done => Ok(()),
            Self::StateWriting => Err(unavailable(
                "this cut's runner-state frame is still being written; retry the request",
            )),
        }
    }
}

fn finish_after_export(
    conn: &Connection,
    request: &Request,
    step: Step,
    reply: &Value,
) -> rusqlite::Result<Finish> {
    let id = request.cut_id().expect("cut operation").as_str();
    if !super::export::clear(conn, id)? {
        return Ok(Finish::StateWriting);
    }
    finish(conn, request, step, reply)?;
    Ok(Finish::Done)
}

pub(crate) fn begin<'a>(
    conn: &Connection,
    id: &str,
    refs: &Refs,
    sessions: impl Iterator<Item = (&'a str, &'a str, &'a str)>,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO runner_move_cut VALUES (?1,?2,'none')",
        params![id, value(refs).to_string()],
    )?;
    for (reference, runner_session, native_session) in sessions {
        conn.execute(
            "INSERT INTO runner_move_freeze VALUES (?1,?2,?3,?4) ON CONFLICT(session_ref) DO NOTHING",
            params![reference, id, runner_session, native_session],
        )?;
    }
    fences::install(conn, id)
}

pub(super) fn finish(
    conn: &Connection,
    request: &Request,
    step: Step,
    reply: &Value,
) -> rusqlite::Result<()> {
    let id = request.cut_id().expect("cut operation").as_str();
    conn.execute(
        "INSERT INTO runner_move_cut VALUES (?1,?2,?3) ON CONFLICT(cut_id) DO UPDATE SET step=excluded.step",
        params![id, value(request.refs().expect("cut refs")).to_string(), step.as_str()],
    )?;
    conn.execute(
        "INSERT INTO runner_move_reply VALUES (?1,?2,?3,?4)",
        params![
            id,
            request.op().method(),
            request.params().to_string(),
            reply.to_string()
        ],
    )?;
    Ok(())
}

fn cut(conn: &Connection, id: &str) -> rusqlite::Result<(Step, Option<Refs>)> {
    conn.query_row(
        "SELECT step, refs FROM runner_move_cut WHERE cut_id=?1",
        [id],
        |row| {
            let step: String = row.get(0)?;
            let Some(step) = Step::ALL
                .into_iter()
                .find(|candidate| candidate.as_str() == step)
            else {
                return Err(rusqlite::Error::InvalidQuery);
            };
            Ok((step, Some(read_json(row, 1)?)))
        },
    )
    .optional()
    .map(|row| row.unwrap_or((Step::None, None)))
}

pub(super) fn active_freezes(db: &SqliteStore) -> Result<BTreeMap<String, String>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare("SELECT session_ref, cut_id FROM runner_move_freeze")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
    })?)
}

pub(crate) fn frozen_by(db: &SqliteStore, cut: &str) -> Result<BTreeSet<String>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare("SELECT session_ref FROM runner_move_freeze WHERE cut_id=?1")?
            .query_map([cut], |row| row.get(0))?
            .collect()
    })?)
}

fn release_detail(target: &ReleaseTarget) -> SessionHeldElsewhereDetail {
    let detail = SessionHeldElsewhereDetail::new();
    match target {
        ReleaseTarget::Holder {
            holder_box: Some(id),
            ..
        } => detail.with_holder(id),
        ReleaseTarget::Archive { archive } => detail.with_archive(archive.as_str()),
        _ => detail,
    }
}

pub(super) fn closed_targets(
    db: &SqliteStore,
) -> Result<BTreeMap<String, SessionHeldElsewhereDetail>, crate::Error> {
    Ok(db.with_read(|conn| {
        conn.prepare(
            "SELECT f.session_ref, r.request FROM runner_move_freeze f
             JOIN runner_move_cut c ON c.cut_id=f.cut_id
             JOIN runner_move_reply r ON r.cut_id=c.cut_id AND r.op='agent_data.release'
             WHERE c.step='released'",
        )?
        .query_map([], |row| {
            let request: ReleaseRequest = read_json(row, 1)?;
            Ok((row.get(0)?, release_detail(&request.target)))
        })?
        .collect()
    })?)
}

fn export_digests(conn: &Connection, cut: &str) -> rusqlite::Result<Vec<(String, Digest)>> {
    Ok(conn
        .query_row(
            "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op='internal.export_digests'",
            [cut],
            |row| read_json(row, 0),
        )
        .optional()?
        .unwrap_or_default())
}

pub(super) fn read_json<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    col: usize,
) -> rusqlite::Result<T> {
    serde_json::from_str(&row.get::<_, String>(col)?).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(col, rusqlite::types::Type::Text, Box::new(error))
    })
}

fn invalid(detail: InvalidStateDetail) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::InvalidState(detail),
        "the request does not match the cut's current state",
    )
}

pub(crate) fn store_error(error: impl std::fmt::Display) -> ErrorBody {
    tracing::warn!(%error, "could not access the runner's agent-data records");
    unavailable("could not access the runner's agent-data records")
}
