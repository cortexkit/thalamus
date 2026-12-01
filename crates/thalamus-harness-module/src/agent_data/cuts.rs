use super::{fences, freeze::Gate, unavailable, value};
use cortexkit_role_agent_data::{
    errors::{Detail, ErrorBody, InvalidStateDetail, RefusalCode},
    idempotency::{compare, Repeat},
    refs::Refs,
    request::Request,
    step::{self, Step, StepRefusal},
    Op,
};
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, Weak},
};

#[derive(Clone)]
pub(crate) struct Cuts {
    pub db: Arc<SqliteStore>,
    pub gate: Gate,
    locks: Arc<Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>>,
}

impl Cuts {
    pub(crate) fn open(db: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        let gate = Gate::load(&db)?;
        if gate.has_freezes() {
            db.with_conn_fenced(|tx| fences::restore(tx))?;
        }
        Ok(Self {
            gate,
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
    pub(crate) fn next(&self, request: &Request) -> Result<Option<Value>, ErrorBody> {
        let op = request.op();
        let id = request.cut_id().expect("cut operation").as_str();
        let (previous, (current, started)) =
            self.db
                .with_read(|conn| {
                    let previous = conn.query_row(
                "SELECT request, reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
                params![id, op.method()],
                |r| Ok((read_json::<Value>(r, 0)?, read_json::<Value>(r, 1)?)),
            ).optional()?;
                    Ok((previous, cut(conn, id)?))
                })
                .map_err(store_error)?;
        if let Some((params, reply)) = previous {
            let first = Request::decode(op.method(), &params)
                .map_err(|_| unavailable("the saved agent-data request is malformed"))?;
            return if compare(&first, request) == Repeat::Replay {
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

    pub(crate) fn finish_export(&self, request: &Request, reply: &Value) -> Result<(), ErrorBody> {
        self.db
            .with_conn_fenced(|tx| finish_after_export(tx, request, Step::Exported, reply))
            .map_err(store_error)?
            .require_finished()
    }

    pub(crate) fn finish_abort(&self, request: &Request, reply: &Value) -> Result<(), ErrorBody> {
        let id = request.cut_id().expect("abort has a cut").as_str();
        self.finish_thaw(id, request.refs().expect("abort has refs"), |tx| {
            let outcome = finish_after_export(tx, request, Step::Aborted, reply)?;
            if matches!(outcome, Finish::Done) {
                tx.execute("DELETE FROM runner_move_receive WHERE cut_id=?1", [id])?;
            }
            Ok(outcome)
        })
    }

    pub(crate) fn cancel_prepare(&self, id: &str, refs: &Refs) -> Result<(), ErrorBody> {
        self.finish_thaw(id, refs, |tx| {
            if cut(tx, id)?.0 != Step::None {
                return Err(rusqlite::Error::InvalidQuery);
            }
            tx.execute(
                "DELETE FROM runner_move_cut WHERE cut_id=?1 AND step='none'",
                [id],
            )?;
            Ok(Finish::Done)
        })
    }

    fn finish_thaw(
        &self,
        id: &str,
        refs: &Refs,
        finish: impl FnOnce(&Connection) -> rusqlite::Result<Finish>,
    ) -> Result<(), ErrorBody> {
        self.db
            .with_conn_fenced(|tx| {
                let outcome = finish(tx)?;
                if matches!(outcome, Finish::Done) {
                    fences::remove(tx, id)?;
                    tx.execute("DELETE FROM runner_move_freeze WHERE cut_id=?1", [id])?;
                }
                Ok(outcome)
            })
            .map_err(store_error)?
            .require_finished()?;
        // Keep admission closed through commit: opening before it would let external
        // work start even if SQLite rolled back the thaw. A racing writer can be refused
        // once more, but cannot slip through a freeze that is still durable.
        self.gate.thaw(
            id,
            refs.as_slice()
                .iter()
                .map(|reference| reference.r#ref.as_str()),
        );
        Ok(())
    }
}

enum Finish {
    Done,
    ExportWriting,
}

impl Finish {
    fn require_finished(self) -> Result<(), ErrorBody> {
        match self {
            Self::Done => Ok(()),
            Self::ExportWriting => Err(unavailable(
                "an export for this cut is still being written; retry the request",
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
        return Ok(Finish::ExportWriting);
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
