use super::{chat_deleted, failure, not_found, running, Context, Question};
use crate::runner::Refusal;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension, Row};
use serde_json::Value;

pub(crate) const CHAIN: &str = "thalamus-personal-tasks";
const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("schema.sql"),
}];

pub(crate) fn migrate(store: &SqliteStore) -> Result<(), crate::Error> {
    use thalamus_high_water::restore_install::VerifyError;
    thalamus_high_water::restore_install::apply(store, CHAIN, MIGRATIONS).map_err(|error| {
        match error {
            VerifyError::Ahead {
                recorded, chain, ..
            } => format!(
                "personal task storage is at version {recorded}; this build knows up to {chain}"
            )
            .into(),
            VerifyError::Other(message) => message.into(),
        }
    })
}

pub(crate) fn chain_version() -> (&'static str, u32) {
    (
        CHAIN,
        MIGRATIONS
            .last()
            .expect("there is a task migration")
            .version,
    )
}

fn unavailable() -> Refusal {
    Refusal::new(
        "personal_chat_unavailable",
        "CortexKit could not open the personal task store.",
        None,
    )
}

pub(super) fn key(db: &SqliteStore) -> Result<Vec<u8>, Refusal> {
    db.with_read(|db| {
        db.query_row(
            "SELECT key FROM personal_task_key WHERE singleton=1",
            [],
            |row| row.get(0),
        )
    })
    .map_err(|_| unavailable())
}

pub(super) fn remember_chat(
    db: &SqliteStore,
    session: &str,
    profile: &str,
    folder: &str,
    project: Option<&str>,
) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO personal_task_chat VALUES(?1,?2,?3,?4) ON CONFLICT(session) DO UPDATE SET \
             profile=excluded.profile, folder=excluded.folder, project=excluded.project",
            params![session, profile, folder, project],
        )?;
        tx.execute(
            "DELETE FROM personal_task_deleted_chat WHERE session=?1",
            [session],
        )?;
        Ok(())
    })
    .map_err(|_| unavailable())
}

pub(super) type Admission = (String, Option<String>, Option<String>, Option<String>);

pub(super) fn chat(db: &SqliteStore, session: &str) -> Result<Admission, Refusal> {
    db.with_read(|db| {
        let row = db
            .query_row(
                "SELECT c.harness,t.profile,t.folder,t.project FROM personal_app_chat c \
         LEFT JOIN personal_task_chat t USING(session) WHERE c.session=?1",
                [session],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        Ok(match row {
            Some(admission) => Ok(admission),
            None if was_deleted(db, session)? => Err(chat_deleted()),
            None => Err(not_found()),
        })
    })
    .map_err(|_| unavailable())?
}

fn was_deleted(db: &rusqlite::Connection, session: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS(SELECT 1 FROM personal_task_deleted_chat WHERE session=?1)",
        [session],
        |row| row.get(0),
    )
}

pub(super) struct Stored {
    pub receipt: i64,
    pub id: String,
    pub conversation: String,
    pub profile: String,
    pub harness: String,
    pub process: Option<String>,
    digest: Vec<u8>,
    pub handed: bool,
    pub recover_by: Option<i64>,
    pub answer_by: Option<i64>,
    pub result: Option<String>,
    pub deleted: bool,
}

const FIELDS: &str = "receipt,id,conversation,profile,harness,process,digest,handed_at_ms IS NOT NULL,recover_by_ms,result,answer_by_ms,deleted";

fn stored(row: &Row<'_>) -> rusqlite::Result<Stored> {
    Ok(Stored {
        receipt: row.get(0)?,
        id: row.get(1)?,
        conversation: row.get(2)?,
        profile: row.get(3)?,
        harness: row.get(4)?,
        process: row.get(5)?,
        digest: row.get(6)?,
        handed: row.get(7)?,
        recover_by: row.get(8)?,
        result: row.get(9)?,
        answer_by: row.get(10)?,
        deleted: row.get(11)?,
    })
}

impl Stored {
    pub fn terminal(&self) -> bool {
        self.deleted || self.result.is_some()
    }

    pub fn answer(&self) -> Result<Value, Refusal> {
        if self.deleted {
            return Ok(failure(&self.id, "chat_deleted", "maybe"));
        }
        match &self.result {
            Some(body) => serde_json::from_str(body).map_err(|_| unavailable()),
            None => Ok(running(&self.id)),
        }
    }

    pub fn repeat(&self, digest: &[u8]) -> Result<Value, Refusal> {
        if self.digest != digest {
            return Err(Refusal::new(
                "task_id_reuse",
                "that task_id belongs to another task",
                None,
            ));
        }
        if self.deleted {
            return Err(chat_deleted());
        }
        self.answer()
    }
}

pub(super) fn lookup(db: &SqliteStore, id: &str) -> Result<Option<Stored>, Refusal> {
    db.with_read(|db| {
        db.query_row(
            &format!("SELECT {FIELDS} FROM personal_task WHERE id=?1"),
            [id],
            stored,
        )
        .optional()
    })
    .map_err(|_| unavailable())
}

pub(super) enum Accepted {
    Already(Box<Stored>),
    Busy,
    Erased,
    Missing,
    New(i64),
}

pub(super) fn accept(
    db: &SqliteStore,
    question: &Question,
    context: &Context,
    process: Option<&str>,
    digest: &[u8],
    now: i64,
) -> Result<Accepted, Refusal> {
    db.with_conn_fenced(|tx| {
        if !tx.query_row("SELECT EXISTS(SELECT 1 FROM personal_app_chat WHERE session=?1)", [&context.chat.session], |row| row.get::<_, bool>(0))? {
            return Ok(if was_deleted(tx, &context.chat.session)? { Accepted::Erased } else { Accepted::Missing });
        }
        if let Some(old) = tx.query_row(&format!("SELECT {FIELDS} FROM personal_task WHERE id=?1"), [&question.task_id], stored).optional()? {
            return Ok(Accepted::Already(Box::new(old)));
        }
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM personal_task WHERE conversation=?1 AND finished_at_ms IS NULL)", [&question.conversation], |row| row.get::<_, bool>(0))? {
            return Ok(Accepted::Busy);
        }
        let receipt = tx.query_row(
            "INSERT INTO personal_task(id,conversation,chat,profile,harness,process,digest,accepted_at_ms) \
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8) RETURNING receipt",
            params![question.task_id, question.conversation, context.chat.session, context.profile, context.harness, process, digest, now],
            |row| row.get(0),
        )?;
        Ok(Accepted::New(receipt))
    }).map_err(|_| unavailable())
}

pub(super) fn handed(
    db: &SqliteStore,
    receipt: i64,
    now: i64,
    answer_by: i64,
) -> Result<bool, Refusal> {
    db.with_conn_fenced(|tx| tx.execute(
        "UPDATE personal_task SET handed_at_ms=?2,answer_by_ms=?3 WHERE receipt=?1 AND finished_at_ms IS NULL AND handed_at_ms IS NULL",
        params![receipt, now, answer_by],
    )).map(|n| n == 1).map_err(|_| unavailable())
}

pub(super) fn finish(
    db: &SqliteStore,
    receipt: i64,
    result: &Value,
    now: i64,
) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| tx.execute(
        "UPDATE personal_task SET result=?2,finished_at_ms=?3,recover_by_ms=NULL WHERE receipt=?1 AND finished_at_ms IS NULL",
        params![receipt, result.to_string(), now],
    )).map(|_| ()).map_err(|_| unavailable())
}

pub(super) fn recover_by(db: &SqliteStore, receipt: i64, deadline: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| tx.execute(
        "UPDATE personal_task SET recover_by_ms=?2 WHERE receipt=?1 AND finished_at_ms IS NULL AND handed_at_ms IS NOT NULL",
        params![receipt, deadline],
    )).map(|_| ()).map_err(|_| unavailable())
}

pub(super) fn recovering(db: &SqliteStore) -> Result<Vec<Stored>, Refusal> {
    db.with_read(|db| {
        let mut query = db.prepare(&format!("SELECT {FIELDS} FROM personal_task WHERE finished_at_ms IS NULL AND recover_by_ms IS NOT NULL ORDER BY receipt"))?;
        let rows = query.query_map([], stored)?;
        rows.collect()
    }).map_err(|_| unavailable())
}

pub(super) fn stops(db: &SqliteStore) -> Result<Vec<Stored>, Refusal> {
    db.with_read(|db| {
        let mut query = db.prepare(&format!(
            "SELECT {FIELDS} FROM personal_task WHERE stop_needed=1 ORDER BY receipt"
        ))?;
        let rows = query.query_map([], stored)?;
        rows.collect()
    })
    .map_err(|_| unavailable())
}

pub(super) fn stopped(db: &SqliteStore, receipt: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "UPDATE personal_task SET stop_needed=0 WHERE receipt=?1",
            [receipt],
        )
    })
    .map(|_| ())
    .map_err(|_| unavailable())
}

pub(super) fn end(db: &SqliteStore, conversation: &str) -> Result<Vec<Stored>, Refusal> {
    db.with_conn_fenced(|tx| {
        let mut query = tx.prepare(&format!(
            "DELETE FROM personal_task WHERE conversation=?1 RETURNING {FIELDS}"
        ))?;
        let rows = query.query_map([conversation], stored)?;
        rows.collect()
    })
    .map_err(|_| unavailable())
}

pub(super) fn startup(db: &SqliteStore, recover_by: i64, now: i64) -> Result<(), Refusal> {
    db.with_conn_fenced(|tx| {
        // The text of an accepted question was never persisted, so it cannot be re-sent.
        tx.execute(
            "UPDATE personal_task SET result=json_set(?1,'$.task_id',id),finished_at_ms=?2 \
             WHERE finished_at_ms IS NULL AND handed_at_ms IS NULL",
            params![failure("", "app_closed", "no").to_string(), now],
        )?;
        tx.execute(
            "UPDATE personal_task SET recover_by_ms=?1 WHERE finished_at_ms IS NULL AND handed_at_ms IS NOT NULL",
            [recover_by],
        )?;
        Ok(())
    }).map_err(|_| unavailable())
}

pub(super) fn prune(db: &SqliteStore, before: i64) -> Result<usize, Refusal> {
    db.with_conn_fenced(|tx| {
        tx.execute(
            "DELETE FROM personal_task_deleted_chat WHERE erased_at_ms<=?1",
            [before],
        )?;
        tx.execute(
            "DELETE FROM personal_task WHERE finished_at_ms<=?1",
            [before],
        )
    })
    .map_err(|_| unavailable())
}
