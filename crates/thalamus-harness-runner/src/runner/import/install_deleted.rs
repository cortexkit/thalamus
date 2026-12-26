//! What an imported chat leaves behind when it is deleted: the files of its import, which hold
//! its text, and the records that keep its source from being imported again.

use super::{blocking, clean, Gate};
use crate::{
    private_fs,
    runner::{store::retention_fence, Refusal, Runner},
};
use rusqlite::{params, Connection, OptionalExtension};
use std::{io, path::Path};

/// Whether the session row `s` belongs to a deleted chat of which nothing is left to remove.
pub(in crate::runner) const GONE: &str = "json_extract(s.record,'$.expired_at') IS NOT NULL
    AND EXISTS (SELECT 1 FROM harness_runner_cleanup c
                WHERE c.session_ref=s.session_ref
                  AND c.lineage=json_extract(s.record,'$.lineage')
                  AND c.compaction=0 AND c.shim=0 AND c.host=0)
    AND NOT EXISTS (SELECT 1 FROM harness_runner_retirement_erase e
                    WHERE e.session_ref=s.session_ref)";

pub(crate) fn is_gone(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!(
            "SELECT EXISTS (SELECT 1 FROM harness_runner_session s
                            WHERE s.session_ref=?1 AND {GONE})"
        ),
        [reference],
        |row| row.get(0),
    )
}

/// Refuse a new import of a deleted chat while its backup is still to be deleted. The new chat
/// would use the same backup, and lose it to that deletion.
pub(super) fn check_backup_gone(runner: &Runner, reference: &str) -> Result<(), Refusal> {
    let pending: bool = runner.store.read("", |tx| {
        tx.tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM harness_runner_stream_discard
                            WHERE session_ref=?1 AND due_at_ms IS NOT NULL)",
            [reference],
            |row| row.get(0),
        )
    })?;
    if pending {
        return Err(Refusal::new(
            "busy",
            "the deleted chat is still being removed; try again in a few minutes",
            None,
        ));
    }
    Ok(())
}

struct Import {
    harness: String,
    session: String,
    list_id: String,
}

impl Runner {
    /// Remove what the import of the deleted chat `reference` left. Its files go as soon as the
    /// chat is retired. Its records go once nothing else of the chat is left, and always after
    /// the files, whose names only they hold. What fails here is tried again by
    /// [`Self::clean_import_preparations`].
    pub(in crate::runner) async fn erase_deleted_import(&self, reference: &str) {
        if !self.store.has_import(reference) {
            return;
        }
        if let Err(error) = erase(self, reference).await {
            tracing::warn!(target: "runner", session = %reference, error = %error.message,
                "the deleted chat's import was not removed; a later cleanup pass retries");
        }
    }
}

async fn erase(runner: &Runner, reference: &str) -> Result<(), Refusal> {
    let Some(root) = runner.harness_move_root.get() else {
        return Ok(());
    };
    let import = runner.store.read("", |tx| {
        tx.tx
            .query_row(
                "SELECT i.harness, i.session, i.list_id FROM thalamus_import_installed i
                 JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
                 WHERE i.session_ref_new=?1 AND json_extract(s.record,'$.expired_at') IS NOT NULL",
                [reference],
                |row| {
                    Ok(Import {
                        harness: row.get(0)?,
                        session: row.get(1)?,
                        list_id: row.get(2)?,
                    })
                },
            )
            .optional()
    })?;
    let Some(import) = import else {
        return Ok(());
    };
    // The gate is taken while an import of this source is at work.
    let Ok(gate) = Gate::take(runner, &import.harness, &import.session) else {
        return Ok(());
    };
    let (imports, list_id) = (root.join("imports"), import.list_id.clone());
    let (_gate, removed) = blocking(gate, move || remove_files(&imports, &list_id)).await?;
    removed.map_err(|error| Refusal::transient(&error.to_string()))?;
    let erased = runner.store.write("", |tx| {
        if !is_gone(tx.tx, reference)? {
            return Ok(false);
        }
        tx.tx.execute(
            "DELETE FROM thalamus_import_claim
             WHERE harness=?1 AND session=?2 AND session_ref_new=?3 AND phase='installed'",
            params![import.harness, import.session, reference],
        )?;
        for table in ["thalamus_import_range", "thalamus_import_installed"] {
            tx.tx.execute(
                &format!("DELETE FROM {table} WHERE session_ref_new=?1"),
                [reference],
            )?;
        }
        Ok(true)
    })?;
    if erased {
        runner.store.forget_installed_import(reference);
    }
    Ok(())
}

fn remove_files(imports: &Path, list_id: &str) -> io::Result<()> {
    let digest = list_id
        .strip_prefix("imp_")
        .filter(|digest| {
            !digest.is_empty() && digest.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        .ok_or_else(|| io::Error::other("the import's list has an invalid id"))?;
    private_fs::remove_regular(&imports.join(format!("{list_id}.entries.json")))?;
    private_fs::remove_regular(&imports.join(format!("{list_id}.json")))?;
    // The cleanup of an install's staging needs the claim, which goes next.
    clean(&imports.join("staging").join(digest))
}

/// Remove what is left of every deleted chat's import. That includes the chats that a build
/// without this cleanup deleted.
pub(super) async fn sweep(runner: &Runner) {
    let deleted = runner.store.read("", |tx| {
        let mut query = tx.tx.prepare(
            "SELECT i.session_ref_new FROM thalamus_import_installed i
             JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
             WHERE json_extract(s.record,'$.expired_at') IS NOT NULL",
        )?;
        let rows = query.query_map([], |row| row.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
    });
    match deleted {
        Ok(deleted) => {
            for reference in deleted {
                runner.erase_deleted_import(&reference).await;
            }
        }
        Err(error) => tracing::warn!(%error, "the deleted chats' imports were not listed"),
    }
}

/// Take away the record of the deleted chat that a new import replaces. A chat imported anew has
/// its old session reference, and starts as if no session ever had it. The caller holds the
/// reference's send gate.
pub(super) async fn make_room(
    runner: &Runner,
    reference: &str,
    native: &str,
) -> Result<(), Refusal> {
    let guard = runner.lock(reference).await;
    if !runner.store.read("", |tx| is_gone(tx.tx, reference))? {
        return Ok(());
    }
    check_backup_gone(runner, reference)?;
    runner.store.write(reference, |tx| {
        retention_fence::activate(tx.tx, reference)?;
        tx.remove_empty_move_destination(native)?;
        // A finished deletion of the backup stays recorded so that nothing is written to it.
        tx.tx.execute(
            "DELETE FROM harness_runner_stream_discard WHERE session_ref=?1",
            [reference],
        )?;
        Ok(())
    })?;
    runner.forget_chat(reference, true);
    drop(guard);
    if let Some(cover) = runner.move_cover.get() {
        cover.resume(reference).await;
    }
    Ok(())
}
