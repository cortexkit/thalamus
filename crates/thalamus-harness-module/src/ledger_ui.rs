//! Module-owned UI spool. Job completion/failure notices have no age eviction: only a
//! native receipt or explicit target retirement removes them. Progress may be
//! coalesced. When the finite row/byte budget is exhausted, ingestion refuses
//! before acknowledging Magic Context, so the sender remains responsible for replay.
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension};
use std::sync::Arc;
use thalamus_harness::mc_ui::{Event, EventKind, RelayCode, Request, Response, UiError};

pub const NAMESPACE: &str = "harness_ui";
pub const MIGRATION_VERSION: u32 = 1;
pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: include_str!("mc_ui/schema.sql"),
}];
pub const MAX_ROWS: usize = 1024;
pub const MAX_BYTES: usize = 8 * 1024 * 1024;

pub struct Outbox {
    store: Arc<SqliteStore>,
    rows: usize,
    bytes: usize,
}

fn storage(_: impl std::fmt::Display) -> UiError {
    UiError::relay(RelayCode::ProviderUnavailable, "UI store unavailable")
}

impl Outbox {
    pub fn open(store: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        let outcome = store.migrate(NAMESPACE, MIGRATIONS)?;
        if outcome.store_ahead() {
            return Err("harness_ui_schema_ahead".into());
        }
        Ok(Self {
            store,
            rows: MAX_ROWS,
            bytes: MAX_BYTES,
        })
    }

    fn transaction<T>(
        &self,
        f: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, UiError>,
    ) -> Result<T, UiError> {
        self.store
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let result = f(&tx);
                if result.is_ok() {
                    tx.commit()?;
                }
                Ok(result)
            })
            .map_err(storage)?
    }

    /// Returns whether the command ID is new. For an existing ID, the caller reads
    /// the cached response or job instead of submitting another mutation, even if
    /// the process stopped after saving the ID but before receiving a response.
    pub fn command(&self, binding: &str, request: &Request) -> Result<bool, UiError> {
        let id = request.command_id.as_deref().ok_or_else(|| {
            UiError::relay(RelayCode::InvalidArguments, "stable command ID required")
        })?;
        let fingerprint =
            serde_json::to_string(&(request.operation, &request.target, &request.params))
                .map_err(storage)?;
        self.transaction(|tx| {
            let old: Option<String> = tx.query_row("SELECT fingerprint FROM harness_ui_command WHERE binding=?1 AND command_id=?2", params![binding,id], |r| r.get(0)).optional().map_err(storage)?;
            if let Some(old) = old {
                if old != fingerprint { return Err(UiError::relay(RelayCode::InvalidArguments, "command ID parameter mismatch")); }
                return Ok(false);
            }
            let count: usize = tx.query_row("SELECT COUNT(*) FROM harness_ui_command", [], |r| r.get(0)).map_err(storage)?;
            let bytes: usize = tx.query_row("SELECT COALESCE(SUM(length(CAST(fingerprint AS BLOB))),0)+COALESCE(SUM(length(CAST(response AS BLOB))),0) FROM harness_ui_command", [], |r| r.get(0)).map_err(storage)?;
            if count >= self.rows || bytes + fingerprint.len() > self.bytes { return Err(UiError::relay(RelayCode::OutboxFull, "command journal full; retire a target explicitly")); }
            tx.execute("INSERT INTO harness_ui_command(binding,command_id,fingerprint) VALUES (?1,?2,?3)", params![binding,id,fingerprint]).map_err(storage)?;
            Ok(true)
        })
    }

    pub fn cursor(&self, binding: &str) -> Result<u64, UiError> {
        self.transaction(|tx| {
            Ok(tx
                .query_row(
                    "SELECT sequence FROM harness_ui_cursor WHERE binding=?1",
                    [binding],
                    |r| r.get(0),
                )
                .optional()
                .map_err(storage)?
                .unwrap_or(0))
        })
    }
    pub fn gap(&self, binding: &str) -> Result<bool, UiError> {
        self.transaction(|tx| {
            Ok(tx
                .query_row(
                    "SELECT gap FROM harness_ui_cursor WHERE binding=?1",
                    [binding],
                    |r| r.get(0),
                )
                .optional()
                .map_err(storage)?
                .unwrap_or(false))
        })
    }

    pub fn cached(&self, binding: &str, command: &str) -> Result<Option<Response>, UiError> {
        self.transaction(|tx| {
            let response: Option<String> = tx
                .query_row(
                    "SELECT response FROM harness_ui_command WHERE binding=?1 AND command_id=?2",
                    params![binding, command],
                    |r| r.get(0),
                )
                .optional()
                .map_err(storage)?
                .flatten();
            response
                .map(|value| serde_json::from_str(&value).map_err(storage))
                .transpose()
        })
    }
    pub fn commands(&self, binding: &str) -> Result<Vec<String>, UiError> {
        self.transaction(|tx| {
            let mut stmt=tx.prepare("SELECT command_id FROM harness_ui_command WHERE binding=?1 ORDER BY command_id").map_err(storage)?;
            let rows=stmt.query_map([binding],|r|r.get(0)).map_err(storage)?;
            rows.map(|row|row.map_err(storage)).collect()
        })
    }

    pub fn finish(&self, binding: &str, command: &str, response: &Response) -> Result<(), UiError> {
        let body = serde_json::to_string(response).map_err(storage)?;
        self.transaction(|tx| {
            let bytes: usize=tx.query_row("SELECT COALESCE(SUM(length(CAST(response AS BLOB))),0)+COALESCE(SUM(length(CAST(fingerprint AS BLOB))),0) FROM harness_ui_command",[],|r|r.get(0)).map_err(storage)?;
            if bytes+body.len()>self.bytes { return Err(UiError::relay(RelayCode::OutboxFull,"UI command result journal full")); }
            tx.execute("UPDATE harness_ui_command SET response=?3 WHERE binding=?1 AND command_id=?2",params![binding,command,body]).map_err(storage)?;
            Ok(())
        })
    }

    pub fn spool(&self, binding: &str, events: &[Event], gap: bool) -> Result<u64, UiError> {
        self.transaction(|tx| {
            let old: Option<u64> = tx.query_row("SELECT sequence FROM harness_ui_cursor WHERE binding=?1", [binding], |r| r.get(0)).optional().map_err(storage)?;
            if old.is_none() {
                let targets:usize=tx.query_row("SELECT COUNT(*) FROM harness_ui_cursor",[],|r|r.get(0)).map_err(storage)?;
                if targets>=self.rows { return Err(UiError::relay(RelayCode::OutboxFull,"UI target cursor capacity exhausted")); }
            }
            let mut cursor=old.unwrap_or(0);
            for event in events {
                if event.sequence <= cursor { continue; }
                if !gap && event.sequence != cursor + 1 { return Err(UiError::relay(RelayCode::MalformedReply, "event cursor gap")); }
                if event.kind == EventKind::Progress {
                    tx.execute("DELETE FROM harness_ui_event WHERE binding=?1 AND kind='progress' AND job_id IS ?2", params![binding,event.job_id]).map_err(storage)?;
                }
                let body = serde_json::to_string(event).map_err(storage)?;
                let (rows, bytes): (usize, usize) = tx.query_row("SELECT COUNT(*), COALESCE(SUM(length(CAST(body AS BLOB))),0) FROM harness_ui_event", [], |r| Ok((r.get(0)?,r.get(1)?))).map_err(storage)?;
                if rows >= self.rows || bytes + body.len() > self.bytes { return Err(UiError::relay(RelayCode::OutboxFull, "UI outbox full")); }
                let kind = if event.kind == EventKind::Progress { "progress" } else { "retained" };
                tx.execute("INSERT INTO harness_ui_event(binding,event_id,sequence,job_id,kind,body) VALUES (?1,?2,?3,?4,?5,?6)", params![binding,event.event_id,event.sequence,event.job_id,kind,body]).map_err(storage)?;
                cursor = event.sequence;
            }
            tx.execute("INSERT INTO harness_ui_cursor(binding,sequence,gap) VALUES (?1,?2,?3) ON CONFLICT(binding) DO UPDATE SET sequence=excluded.sequence,gap=MAX(gap,excluded.gap)", params![binding,cursor,gap]).map_err(storage)?;
            Ok(cursor)
        })
    }

    pub fn pending(&self, binding: &str) -> Result<Vec<Event>, UiError> {
        self.transaction(|tx| {
            let mut stmt = tx
                .prepare("SELECT body FROM harness_ui_event WHERE binding=?1 ORDER BY sequence")
                .map_err(storage)?;
            let rows = stmt
                .query_map([binding], |r| r.get::<_, String>(0))
                .map_err(storage)?;
            rows.map(|row| serde_json::from_str(&row.map_err(storage)?).map_err(storage))
                .collect()
        })
    }

    pub fn acknowledge(&self, binding: &str, id: &str, sequence: u64) -> Result<(), UiError> {
        self.transaction(|tx| {
            tx.execute(
                "DELETE FROM harness_ui_event WHERE binding=?1 AND event_id=?2 AND sequence=?3",
                params![binding, id, sequence],
            )
            .map_err(storage)?;
            Ok(())
        })
    }

    /// Deletes the binding's stored events and commands but retains its cursor.
    /// A socket disconnect never performs this deletion.
    pub fn retire(&self, binding: &str) -> Result<(), UiError> {
        self.transaction(|tx| {
            tx.execute("DELETE FROM harness_ui_event WHERE binding=?1", [binding])
                .map_err(storage)?;
            tx.execute("DELETE FROM harness_ui_command WHERE binding=?1", [binding])
                .map_err(storage)?;
            Ok(())
        })
    }
}

#[cfg(test)]
impl Outbox {
    pub(crate) fn limits(mut self, rows: usize, bytes: usize) -> Self {
        self.rows = rows;
        self.bytes = bytes;
        self
    }
}
