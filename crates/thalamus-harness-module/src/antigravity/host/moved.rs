//! A chat moved here from another harness: its Antigravity conversation is created
//! before the chat first starts, holding the moved history as the agent's own steps.
//!
//! The agent names a new conversation itself, but the move must name it up front, so
//! the conversation is created with the agent (which writes its metadata as for any new
//! conversation) and then renamed to the move's id. It lives in a folder named by the same
//! id, so the chat's launches find it without a record of the agent's own name.

use super::{selected_route, AntigravityHost, Surface};
use crate::antigravity::{history, process};
use crate::management::OpenModel;
use crate::runner::move_hosts::AntigravityStep;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::Duration;
use thalamus_harness::ledger::RunModel;
use uuid::Uuid;

impl AntigravityHost {
    /// The folder a moved conversation lives in.
    fn moved_folder(&self, id: Uuid) -> PathBuf {
        self.root.join(id.to_string())
    }

    /// The private folder of conversation `native` if a move created it there.
    pub(super) fn moved_launch(&self, native: Uuid) -> Option<Uuid> {
        history::path(&process::home(&self.moved_folder(native)), native)
            .is_file()
            .then_some(native)
    }

    pub(crate) fn move_limits(&self, model: &OpenModel) -> Option<(u64, u64)> {
        super::super::route::limits(&model.provider, &model.id)
    }

    pub(super) fn moved_marker(id: Uuid) -> String {
        format!("<thalamus-moved-chat id=\"{id}\"/>")
    }

    /// Create conversation `id` holding `steps` (one [`AntigravityStep`] per line). A
    /// repeat starts over: nothing of the conversation has been read or run before the
    /// chat's first start.
    pub(crate) async fn publish_moved(
        &self,
        id: Uuid,
        model: &OpenModel,
        steps: std::fs::File,
    ) -> Result<(), String> {
        let steps = BufReader::new(steps)
            .lines()
            .map(|line| {
                let line = line.map_err(|error| error.to_string())?;
                serde_json::from_str::<AntigravityStep>(&line).map_err(|error| error.to_string())
            })
            .collect::<Result<Vec<_>, String>>()?;
        let program = self.known_program().await?;
        let decoder = program.decoder.clone();
        let encoded = steps
            .iter()
            .map(|step| crate::antigravity::steps::encode(&decoder, step))
            .collect::<Result<Vec<_>, String>>()?;
        self.abort_moved(id).await?;
        let model = RunModel {
            provider: model.provider.clone(),
            model: model.id.clone(),
            variant: None,
        };
        let route = selected_route(&model).map_err(|error| error.to_string())?;
        // The agent keeps the text a conversation starts with, and the gateway puts the
        // plan in effect in its place in every request. The plan isn't known until the
        // chat starts, so the conversation starts with a placeholder only this chat holds.
        let surface = Surface {
            system: Self::moved_marker(id),
            tools: Vec::new(),
            check_wait: Duration::ZERO,
            no_tools: false,
        };
        let reference = format!("antigravity-move:{id}");
        let (created, _, live) = self
            .start_live(
                (program, decoder),
                &reference,
                id,
                None,
                surface,
                &model,
                route,
            )
            .await?;
        live.stop().await;
        let folder = self.moved_folder(id);
        let home = process::home(&folder);
        let file = history::path(&home, created);
        tokio::task::spawn_blocking(move || write(&home, &file, created, id, &encoded))
            .await
            .map_err(|error| error.to_string())?
    }

    /// Remove conversation `id`'s folder, if a move created it and the chat never started.
    pub(crate) async fn abort_moved(&self, id: Uuid) -> Result<(), String> {
        self.leftovers.claim(id).await;
        let folder = self.moved_folder(id);
        match std::fs::symlink_metadata(&folder) {
            Ok(meta) if meta.is_dir() => {
                if self
                    .sessions
                    .lock()
                    .unwrap()
                    .values()
                    .any(|session| session.native == id)
                {
                    return Err("the moved Antigravity chat has already started".into());
                }
                std::fs::remove_dir_all(&folder).map_err(|error| error.to_string())
            }
            Ok(_) => Err(format!("{} is not a folder", folder.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.to_string()),
        }
    }
}

/// Write the steps into the agent's new conversation `created` and rename it to `id`.
fn write(
    home: &Path,
    file: &Path,
    created: Uuid,
    id: Uuid,
    encoded: &[crate::antigravity::steps::Encoded],
) -> Result<(), String> {
    let sql = |error: rusqlite::Error| error.to_string();
    {
        let mut conn = rusqlite::Connection::open(file).map_err(sql)?;
        cortexkit_store::prepare_sqlite_connection(&conn).map_err(|error| error.to_string())?;
        let tx = conn.transaction().map_err(sql)?;
        let existing: i64 = tx
            .query_row("SELECT count(*) FROM steps", [], |row| row.get(0))
            .map_err(sql)?;
        if existing != 0 {
            return Err("the new Antigravity conversation already holds steps".into());
        }
        for (idx, step) in encoded.iter().enumerate() {
            // The agent keeps the step's metadata, and a failed call's error, in columns
            // of their own beside the full step.
            tx.execute(
                "INSERT INTO steps(idx, step_type, status, has_subtrajectory, metadata, error_details, step_payload)
                 VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6)",
                rusqlite::params![
                    idx as i64,
                    step.kind as i64,
                    step.status as i64,
                    step.metadata,
                    step.error,
                    step.payload
                ],
            )
            .map_err(sql)?;
        }
        let renamed = tx
            .execute(
                "UPDATE trajectory_meta SET cascade_id=?1 WHERE cascade_id=?2",
                [id.to_string(), created.to_string()],
            )
            .map_err(sql)?;
        if renamed != 1 {
            return Err("the new Antigravity conversation has no trajectory record".into());
        }
        tx.commit().map_err(sql)?;
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .map_err(sql)?;
    }
    let (from, to) = (created.to_string(), id.to_string());
    let base = home.join(".gemini/antigravity-cli");
    for suffix in ["", "-wal", "-shm"] {
        let old = base.join(format!("conversations/{from}.db{suffix}"));
        if old.exists() {
            std::fs::rename(&old, base.join(format!("conversations/{to}.db{suffix}")))
                .map_err(|error| error.to_string())?;
        }
    }
    for (old, new) in [
        (base.join("brain").join(&from), base.join("brain").join(&to)),
        (
            base.join(format!("annotations/{from}.pbtxt")),
            base.join(format!("annotations/{to}.pbtxt")),
        ),
    ] {
        if old.exists() {
            std::fs::rename(&old, &new).map_err(|error| error.to_string())?;
        }
    }
    rename_in_summaries(&base.join("conversation_summaries.db"), &from, &to)
}

/// Point the agent's conversation list at the new name: every stored mention of the old
/// id is replaced in place. Both ids are 36 bytes, so encoded lengths don't change.
fn rename_in_summaries(path: &Path, from: &str, to: &str) -> Result<(), String> {
    if !path.is_file() {
        return Ok(());
    }
    let sql = |error: rusqlite::Error| error.to_string();
    let mut conn = rusqlite::Connection::open(path).map_err(sql)?;
    cortexkit_store::prepare_sqlite_connection(&conn).map_err(|error| error.to_string())?;
    let tx = conn.transaction().map_err(sql)?;
    let tables: Vec<String> = tx
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        .map_err(sql)?
        .query_map([], |row| row.get(0))
        .map_err(sql)?
        .collect::<Result<_, _>>()
        .map_err(sql)?;
    for table in tables {
        let columns: Vec<String> = tx
            .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
            .map_err(sql)?
            .query_map([], |row| row.get(0))
            .map_err(sql)?
            .collect::<Result<_, _>>()
            .map_err(sql)?;
        for column in columns {
            let rows: Vec<(i64, rusqlite::types::Value)> = tx
                .prepare(&format!("SELECT rowid, \"{column}\" FROM \"{table}\""))
                .map_err(sql)?
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .map_err(sql)?
                .collect::<Result<_, _>>()
                .map_err(sql)?;
            for (rowid, value) in rows {
                let replaced = match value {
                    rusqlite::types::Value::Text(text) if text.contains(from) => {
                        rusqlite::types::Value::Text(text.replace(from, to))
                    }
                    rusqlite::types::Value::Blob(bytes) => {
                        match replace_bytes(&bytes, from.as_bytes(), to.as_bytes()) {
                            Some(bytes) => rusqlite::types::Value::Blob(bytes),
                            None => continue,
                        }
                    }
                    _ => continue,
                };
                tx.execute(
                    &format!("UPDATE \"{table}\" SET \"{column}\"=?1 WHERE rowid=?2"),
                    rusqlite::params![replaced, rowid],
                )
                .map_err(sql)?;
            }
        }
    }
    tx.commit().map_err(sql)
}

fn replace_bytes(bytes: &[u8], from: &[u8], to: &[u8]) -> Option<Vec<u8>> {
    let mut out = bytes.to_vec();
    let mut found = false;
    let mut at = 0;
    while let Some(offset) = out[at..].windows(from.len()).position(|w| w == from) {
        let start = at + offset;
        out[start..start + from.len()].copy_from_slice(to);
        at = start + from.len();
        found = true;
    }
    found.then_some(out)
}
