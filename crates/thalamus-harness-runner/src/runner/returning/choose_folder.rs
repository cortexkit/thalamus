use super::{Refusal, Runner, SessionRecord};
use crate::agent_streams::restore::NEEDS_FOLDER;
use rusqlite::{params, Connection, OptionalExtension};
use std::path::Path;

fn not_waiting() -> Refusal {
    Refusal::new(
        "not_waiting",
        "This chat is not waiting for a folder.",
        None,
    )
}

fn unavailable(why: impl ToString) -> Refusal {
    Refusal::new("unavailable", &why.to_string(), None)
}

pub(super) fn chosen(conn: &Connection, reference: &str) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT chosen_folder FROM harness_runner_bring_back WHERE session_ref=?1",
        [reference],
        |row| row.get::<_, Option<String>>(0),
    )
    .optional()
    .map(Option::flatten)
}

/// Once placement has a folder, a racing request must not change it before the files are taken in.
pub(super) fn placing(conn: &Connection, reference: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE harness_runner_bring_back SET code=NULL, reason=NULL
         WHERE session_ref=?1 AND code=?2",
        params![reference, NEEDS_FOLDER],
    )?;
    Ok(())
}

fn waiting(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_bring_back
                       WHERE session_ref=?1 AND state IN ('waiting','importing') AND code=?2)",
        params![reference, NEEDS_FOLDER],
        |row| row.get(0),
    )
}

impl Runner {
    /// Record a choice from an app on the management surface, not from the waiting chat.
    pub async fn choose_return_folder(&self, reference: &str, path: &Path) -> Result<(), Refusal> {
        if !self
            .db()
            .with_read(|conn| waiting(conn, reference))
            .map_err(unavailable)?
        {
            return Err(not_waiting());
        }
        let session = self.session(reference)?.ok_or_else(not_waiting)?;
        let folder = self.valid_return_folder(&session, path).await?;

        let _gate = self.send_gate(reference).await;
        // The gate refuses writes to a chat that waits, and this chat waits for this one.
        let recorded = self.store.write_past_gate(reference, |tx| {
            if self.moves(reference).is_some() || self.is_arriving(reference) {
                return Ok(false);
            }
            let Some(current) = tx.session::<SessionRecord>()? else {
                return Ok(false);
            };
            if current.released.is_some() || current.expired_at.is_some()
                || current.lineage != session.lineage || current.launch.scope != session.launch.scope
                || current.launch.agent != session.launch.agent {
                return Ok(false);
            }
            let updated = tx.tx.execute(
                "UPDATE harness_runner_bring_back SET chosen_folder=?2, due_at_ms=0, code=NULL, reason=NULL
                 WHERE session_ref=?1 AND state IN ('waiting','importing') AND code=?3",
                params![reference, folder, NEEDS_FOLDER],
            )?;
            Ok(updated == 1)
        }).map_err(unavailable)?;
        if !recorded {
            return Err(not_waiting());
        }
        self.set_returning(reference, super::Returning::Restoring);
        self.ask_for_returning(reference);
        Ok(())
    }

    pub(super) async fn valid_return_folder(
        &self,
        session: &SessionRecord,
        path: &Path,
    ) -> Result<String, Refusal> {
        let missing = || {
            Refusal::new(
                "folder_missing",
                "Choose an absolute path to a folder that can be used on this computer.",
                None,
            )
        };
        if !path.is_absolute() {
            return Err(missing());
        }
        let canonical = std::fs::canonicalize(path).map_err(|_| missing())?;
        // Opening the directory requires read access; looking up `.` requires search access.
        if !canonical.join(".").is_dir() || std::fs::read_dir(&canonical).is_err() {
            return Err(missing());
        }
        let folder = canonical.to_str().ok_or_else(missing)?;

        let receiver = self.move_receiver.get();
        let registry_missing =
            || unavailable("The project's approved folders could not be checked.");
        let agent = session
            .launch
            .agent
            .as_deref()
            .filter(|_| crate::agent_streams::is_agent_head(session));
        let project = match agent {
            Some(agent) => receiver
                .ok_or_else(registry_missing)?
                .agent_project(agent)
                .await
                .map_err(|why| unavailable(why.message))?,
            None => None,
        };
        let project = project
            .as_deref()
            .or_else(|| session.launch.scope.as_ref()?.project_id.as_deref());
        if let Some(project) = project {
            if !receiver
                .ok_or_else(registry_missing)?
                .project_has_folder(project, &canonical)
                .await
                .map_err(|why| unavailable(why.message))?
            {
                return Err(Refusal::new(
                    "folder_missing",
                    "Choose a folder that is approved and bound to this chat's project on this computer.",
                    None,
                ));
            }
        }
        Ok(folder.to_owned())
    }
}
