//! Cleanup of exports made by an older move to Model Runner.

use super::{files, state, unavailable, PathBuf, Refusal, Runner, Value};
use crate::private_fs;
use crate::runner::export;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::{fs, io};

// The stored operation key must still match exports an older build left behind.
const OP: &str = "harness_move.translate.broca";

#[derive(Serialize, Deserialize)]
pub(super) struct Record {
    pub(super) cut: String,
    folder: PathBuf,
    phase: Phase,
}

#[derive(Serialize, Deserialize)]
enum Phase {
    Preparing,
    Published(Value),
    Aborting,
}

impl Record {
    pub(super) fn published(&self) -> bool {
        matches!(self.phase, Phase::Published(_))
    }

    fn name(&self) -> String {
        format!("harness-move-{}", self.cut)
    }

    fn path(&self, suffix: &str) -> PathBuf {
        self.folder.join(format!("{}{suffix}", self.name()))
    }

    fn discard(&self, aborting: bool) -> Result<(), Refusal> {
        for path in [self.path(".json"), self.path(".source-map.json")] {
            files::remove_file(&path).map_err(unavailable)?;
        }
        if private_fs::directory_chain(&self.folder).map_err(unavailable)? {
            if aborting {
                self.remove_partial_exports().map_err(unavailable)?;
            }
            export::sync_folder(&self.folder);
        }
        Ok(())
    }

    /// Old exports staged each output under this cut and a separate random UUID. A crash
    /// could leave either temporary file behind before its final name was published.
    fn remove_partial_exports(&self) -> io::Result<()> {
        let prefix = format!(".{}.", self.name());
        for entry in fs::read_dir(&self.folder)? {
            let entry = entry?;
            let name = entry.file_name();
            let id = name
                .to_str()
                .and_then(|name| name.strip_prefix(&prefix))
                .and_then(|rest| rest.strip_suffix(".tmp"));
            if !id.is_some_and(|id| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit())) {
                continue;
            }
            let path = entry.path();
            match fs::symlink_metadata(&path) {
                Ok(metadata) if private_fs::regular(&metadata) => {
                    files::remove_file(&path)?;
                }
                Ok(_) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

pub(super) fn at_source(tx: &Connection, reference: &str) -> rusqlite::Result<Option<Record>> {
    let Some(cut) = state::hold_at_source(tx, reference)? else {
        return Ok(None);
    };
    tx.query_row(
        "SELECT reply FROM runner_move_reply WHERE cut_id=?1 AND op=?2",
        params![cut, OP],
        state::decode,
    )
    .optional()
}

pub(super) fn served_by_destination() -> Refusal {
    Refusal::new(
        "harness_move_served_by_destination",
        "Model Runner serves the move list and installs the moved view",
        None,
    )
}

impl Runner {
    pub(super) fn remove_broca_translation(
        &self,
        reference: &str,
        record: &Record,
    ) -> Result<(), Refusal> {
        let cut = &record.cut;
        let db = &self.store.cuts.db;
        // A release retries erasure through the still-published record.
        let aborting = !self
            .session(reference)?
            .is_some_and(|session| session.released.is_some());
        if aborting {
            let aborting = Record {
                cut: cut.clone(),
                folder: record.folder.clone(),
                phase: Phase::Aborting,
            };
            db.with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE runner_move_reply SET reply=?3 WHERE cut_id=?1 AND op=?2",
                    params![cut, OP, state::encode(&aborting)?],
                )?;
                Ok(())
            })
            .map_err(unavailable)?;
        }
        record.discard(aborting)?;
        db.with_conn_fenced(|tx| {
            crate::agent_data::fences::remove(tx, cut)?;
            tx.execute("DELETE FROM runner_move_cut WHERE cut_id=?1", [cut])?;
            Ok(())
        })
        .map_err(unavailable)?;
        self.store.cuts.gate.thaw(cut, [reference]);
        self.store.cuts.gate.lift_hold(cut, reference);
        if aborting {
            self.recover_again(reference);
        }
        Ok(())
    }
}
