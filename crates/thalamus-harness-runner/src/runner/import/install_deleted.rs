//! What an imported chat leaves behind when it is deleted: the files of its import, which hold
//! its text, and the records that keep its source from being imported again.

use super::{blocking, clean, host_unavailable, prepared, store, Gate};
use crate::{
    private_fs,
    runner::{
        import::admission::pending_import_owner, store::retention_fence, Binding, Refusal, Runner,
    },
    sqlite_integer::sql_i64,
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

pub(super) fn busy() -> Refusal {
    Refusal::new(
        "busy",
        "the deleted chat is still being removed; try again in a few minutes",
        None,
    )
}

struct Import {
    harness: String,
    session: String,
    native: String,
    list_id: String,
    pending_release: bool,
}

impl Runner {
    /// Record the release before touching native files. The caller holds the same
    /// send gate and session lock as the first start of an imported chat.
    pub(in crate::runner) async fn release_pending_import(
        &self,
        binding: &Binding,
        reference: &str,
    ) -> Result<bool, Refusal> {
        if !pending_import_owner(binding) || !self.store.has_import(reference) {
            return Ok(false);
        }
        let released = self.store.write(reference, |tx| {
            let released = tx.tx.execute(
                "INSERT INTO thalamus_import_pending_release (session_ref_new, released_at_ms)
                 SELECT i.session_ref_new, ?2 FROM thalamus_import_installed i
                 JOIN harness_runner_pending_import p ON p.session_ref=i.session_ref_new
                 WHERE i.session_ref_new=?1
                 ON CONFLICT (session_ref_new) DO UPDATE SET released_at_ms=released_at_ms",
                params![reference, sql_i64(self.now())?],
            )? != 0;
            if released {
                retention_fence::retire(tx.tx, reference)?;
            }
            Ok(released)
        })?;
        if released {
            self.erase_deleted_import(reference).await;
        }
        Ok(released)
    }

    /// Remove what the import of the deleted chat `reference` left. For a chat that
    /// never started, remove the host copy before its other files. The records go
    /// last, once nothing of the import is left. What fails here is tried again by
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
                &format!("SELECT i.harness, i.session, i.native_session, i.list_id, d.session_ref_new IS NOT NULL
                 FROM thalamus_import_installed i
                 LEFT JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
                 LEFT JOIN thalamus_import_pending_release d USING (session_ref_new)
                 WHERE i.session_ref_new=?1 AND {}", store::DELETED),
                [reference],
                |row| {
                    Ok(Import {
                        harness: row.get(0)?,
                        session: row.get(1)?,
                        native: row.get(2)?,
                        list_id: row.get(3)?,
                        pending_release: row.get(4)?,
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
    if import.pending_release {
        runner.check_import_program(&import.harness).await?;
        match import.harness.as_str() {
            "pi" => {
                let path = runner
                    .move_hosts
                    .import_pi_path(root, reference)
                    .map_err(host_unavailable)?;
                private_fs::remove_regular(&path).map_err(host_unavailable)?;
            }
            _ => {
                runner
                    .move_hosts
                    .delete_import_destination(&import.native)
                    .await?
            }
        }
    }
    let (imports, list_id) = (root.join("imports"), import.list_id.clone());
    let (_gate, removed) = blocking(gate, move || remove_files(&imports, &list_id)).await?;
    removed.map_err(|error| Refusal::transient(&error.to_string()))?;
    let erased = runner.store.write("", |tx| {
        if !import.pending_release && !is_gone(tx.tx, reference)? {
            return Ok(false);
        }
        // The source's gate prevents another install or release from replacing this
        // record, but this pass could have read it before a previous pass finished.
        if tx.tx.execute(
            "DELETE FROM thalamus_import_installed WHERE session_ref_new=?1",
            [reference],
        )? == 0
        {
            return Ok(false);
        }
        prepared::invalidate(tx.tx, &import.harness, &import.session)?;
        tx.tx.execute(
            "DELETE FROM thalamus_import_range WHERE session_ref_new=?1",
            [reference],
        )?;
        if import.pending_release {
            tx.tx.execute(
                "DELETE FROM thalamus_import_pending_release WHERE session_ref_new=?1",
                [reference],
            )?;
            tx.tx.execute(
                "DELETE FROM harness_runner_pending_import WHERE session_ref=?1",
                [reference],
            )?;
        }
        tx.tx.execute(
            "DELETE FROM thalamus_import_claim
             WHERE harness=?1 AND session=?2 AND session_ref_new=?3 AND phase='installed'",
            params![import.harness, import.session, reference],
        )?;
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
        let mut query = tx.tx.prepare(&format!(
            "SELECT i.session_ref_new FROM thalamus_import_installed i
             LEFT JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
             LEFT JOIN thalamus_import_pending_release d USING (session_ref_new)
             WHERE {}",
            store::DELETED
        ))?;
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
