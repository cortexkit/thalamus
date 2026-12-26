use super::view::{corrupt, numbered_entries, sql_error, view_invalid};
use crate::{
    neutral::{
        session::Facts,
        views::{cut_through, Views, WindowBase},
    },
    runner::{Binding, Refusal, Runner},
    sqlite_integer::{read_optional_u64, read_u64},
};
use rusqlite::{Connection, OptionalExtension};
use subc_protocol::scope::ScopeKind;
use thalamus_harness::contract::NativeSessionId;

pub(in crate::runner) struct Installed {
    harness: String,
    native: String,
    folder: String,
    entries_path: String,
    tag_floor: u64,
    tag_highest: Option<u64>,
    has_view: bool,
    pending: bool,
}

pub(super) struct NewPlace {
    /// The chat's id on its host.
    pub(super) native: NativeSessionId,
    pub(super) from: String,
    pub(super) to: String,
}

impl Runner {
    pub(in crate::runner) fn unadopted_import(
        &self,
        reference: &str,
    ) -> Result<Option<Installed>, Refusal> {
        let installed = self.store.has_import(reference);
        self.store
            .read(reference, |tx| {
                if installed {
                    let released_at = tx.tx.query_row(
                        "SELECT released_at_ms FROM thalamus_import_pending_release WHERE session_ref_new=?1",
                        [reference], |row| read_u64(row, 0),
                    ).optional()?;
                    if let Some(at) = released_at {
                        return Ok(Err(Refusal::expired(at)));
                    }
                    if let Some(imported) = unadopted(tx.tx, reference)? {
                        return Ok(Ok(Some(imported)));
                    }
                }
                // A start may have waited for the release to erase the import. The
                // retired-route record still rejects it, even with no session row.
                let retired: bool = tx.tx.prepare_cached(
                    "SELECT EXISTS (SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1)
                     AND NOT EXISTS (SELECT 1 FROM harness_runner_session WHERE session_ref=?1)",
                )?.query_row(
                    [reference],
                    |row| row.get(0),
                )?;
                Ok(if retired {
                    Err(Refusal::new(cortexkit_role_llm_runner::errors::EXPIRED, "the session was released", None))
                } else {
                    Ok(None)
                })
            })?
    }

    pub(in crate::runner) fn import_launch_paths(
        &self,
        reference: &str,
    ) -> Result<crate::runner::host::PrivateHostPaths, Refusal> {
        self.move_hosts
            .import_pi_host_paths(self.move_root()?, reference)
            .map_err(|error| {
                Refusal::transient(&format!(
                    "the installed journal's launch paths are unavailable: {error}"
                ))
            })
    }

    /// Only the pending Pi import can declare billing ownership over its staged journal.
    #[cfg(any(unix, windows))]
    pub fn pending_pi_import_at(
        &self,
        launch: &crate::runner::host::Launch,
        paths: &crate::runner::host::PrivateHostPaths,
    ) -> bool {
        let reference = &launch.session_ref;
        self.unadopted_import(reference)
            .ok()
            .flatten()
            .is_some_and(|imported| {
                imported.harness == crate::runner::host::PI
                    && imported.pending
                    && imported.has_view
                    && imported.folder == launch.project_root
                    && launch
                        .native_id
                        .as_ref()
                        .is_some_and(|native| native.0 == imported.native)
                    && self
                        .import_launch_paths(reference)
                        .is_ok_and(|expected| &expected == paths)
            })
    }

    pub(in crate::runner) fn check_import_start(
        &self,
        binding: &Binding,
        reference: &str,
        plan: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<(), Refusal> {
        if let Some(imported) = self.unadopted_import(reference)? {
            imported.check_owner_and_view(binding)?;
            if self.compaction().is_none()
                || plan
                    .get("compaction_item")
                    .and_then(|item| item["provider"].as_str())
                    != Some("magic-context")
            {
                return Err(compaction_unavailable());
            }
        }
        Ok(())
    }

    /// Commit a head start. `imported` says that `write` makes the session's first view, and
    /// `arrived` that it puts in the records of a chat that came from another computer or
    /// harness.
    pub(in crate::runner) fn commit_head_start(
        &self,
        reference: &str,
        imported: bool,
        arrived: bool,
        write: impl FnOnce() -> Result<Option<Views>, crate::Error>,
    ) -> Result<(), crate::Error> {
        if imported {
            self.compaction()
                .expect("import admission requires compaction")
                .sessions
                .store
                .commit_admission(reference, || {
                    write().map(|views| views.expect("import admission writes a view"))
                })
        } else if arrived {
            self.commit_arrival(reference, || write().map(|_| ()))
        } else {
            write().map(|_| ())
        }
    }

    /// Run `write`, which puts in the records of a chat that came from elsewhere, so that its
    /// compaction state is read from them afterwards. Something may have asked for that state
    /// before the records were there.
    pub(in crate::runner) fn commit_arrival<R>(
        &self,
        reference: &str,
        write: impl FnOnce() -> R,
    ) -> R {
        match self.compaction() {
            Some(compaction) => compaction.sessions.store.read_anew_after(reference, write),
            None => write(),
        }
    }
}

fn unadopted(conn: &Connection, reference: &str) -> rusqlite::Result<Option<Installed>> {
    conn.query_row(
        "SELECT native_session, folder, entries_path, tag_floor, tag_highest, view_receipt IS NOT NULL,
                EXISTS (SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1), i.harness
         FROM thalamus_import_installed i
         LEFT JOIN harness_runner_session s ON s.session_ref=i.session_ref_new
         WHERE session_ref_new=?1 AND (s.session_ref IS NULL OR json_extract(s.record,'$.awaiting_adopt'))",
        [reference],
        |row| Ok(Installed {
            native: row.get(0)?,
            folder: row.get(1)?,
            entries_path: row.get(2)?,
            tag_floor: read_u64(row, 3)?,
            tag_highest: read_optional_u64(row, 4)?,
            has_view: row.get(5)?,
            pending: row.get(6)?,
            harness: row.get(7)?,
        }),
    ).optional()
}

impl Installed {
    pub(in crate::runner) fn check_owner_and_view(&self, binding: &Binding) -> Result<(), Refusal> {
        if !is_prefrontal(binding) {
            return Err(Refusal::new(
                "not_owner",
                "only prefrontal may start or adopt an imported chat",
                None,
            ));
        }
        if !matches_head(binding) {
            return Err(session_moving());
        }
        if !self.has_view {
            return Err(Refusal::new(
                "view_not_installed",
                "install the import view before starting the host",
                None,
            ));
        }
        Ok(())
    }

    pub(in crate::runner) fn start_native(
        &self,
        binding: &Binding,
        head: bool,
    ) -> Result<NativeSessionId, Refusal> {
        if !head || !self.pending || !self.has_view || !pending_import_owner(binding) {
            return Err(session_moving());
        }
        Ok(NativeSessionId(self.native.clone()))
    }

    /// Where the chat goes with its first start from `binding`, when it waits for that start.
    pub(super) fn new_place(&self, binding: &Binding) -> Option<NewPlace> {
        let folder = binding.project_root()?.to_string_lossy();
        self.pending.then(|| NewPlace {
            native: NativeSessionId(self.native.clone()),
            from: self.folder.clone(),
            to: folder.into_owned(),
        })
    }

    /// Apply the view in the admission transaction, after the pending snapshot has
    /// supplied the Views row. Only the installed snapshot is read, never host history.
    pub(in crate::runner) fn apply(
        &self,
        conn: &rusqlite::Transaction<'_>,
        reference: &str,
        facts: &Facts,
        rejected: &mut Option<Refusal>,
    ) -> rusqlite::Result<Views> {
        let encoded: String = conn.query_row(
            "SELECT views FROM runner_compaction_session WHERE session_ref=?1",
            [reference],
            |row| row.get(0),
        )?;
        let mut views: Views = serde_json::from_str(&encoded).map_err(sql_error)?;
        let waiting = views
            .waiting_moved_view
            .clone()
            .ok_or_else(|| corrupt("admitted import has no waiting view"))?;
        let entries = numbered_entries(
            conn,
            reference,
            &self.entries_path,
            self.tag_floor,
            self.tag_highest,
        )?;
        let rules = facts.rules();
        let floor = facts.check_floor_for_view(&rules);
        let applied = if let Some(through) = cut_through(&waiting.view) {
            let cut = entries
                .iter()
                .position(|entry| &entry.mid == through)
                .ok_or_else(|| corrupt("import view cut is not in the installed entries"))?;
            // Renumbering already checked that each tag range equals the stored range.
            let checkpoint = entries[..=cut]
                .iter()
                .rev()
                .find_map(|entry| crate::neutral::mapping::tagged(entry).map(|(_, high)| high))
                .unwrap_or(self.tag_floor);
            let window = WindowBase {
                through: through.clone(),
                ordinal: entries[cut].ordinal,
                checkpoint,
            };
            views.install_moved(
                waiting.view,
                checkpoint,
                &entries[cut + 1..],
                Some(&window),
                &rules,
                floor,
            )
        } else {
            views.install_imported(waiting.view, self.tag_floor, &entries, None, &rules, floor)
        };
        if let Err(error) = applied {
            *rejected = Some(view_invalid(
                "rejected_at_start",
                "the start plan rejected the installed view",
            ));
            return Err(corrupt(&format!(
                "the start plan rejected the import view: {error:?}"
            )));
        }
        views.import_tag_floor = Some(self.tag_floor);
        if self.harness == crate::runner::host::OPENCODE2 {
            crate::neutral::store::seed_omitted_parts(conn, reference, &entries)?;
        }
        if let Some(promote_floor) = facts.promoted_floor(&rules) {
            crate::runner::store::signed_floor::write_floor_binding(
                conn,
                reference,
                &promote_floor,
            )?;
        }
        conn.execute(
            "UPDATE runner_compaction_session SET views=?2 WHERE session_ref=?1",
            rusqlite::params![reference, serde_json::to_string(&views).map_err(sql_error)?],
        )?;
        Ok(views)
    }
}

/// Whether `binding` comes from a head's scope that names a project folder. It needn't be the
/// folder that the chat was in when it was imported: the first start puts the chat there
/// (`super::new_place`).
fn matches_head(binding: &Binding) -> bool {
    binding
        .stamp
        .as_ref()
        .is_some_and(|stamp| stamp.kind == ScopeKind::Head)
        && binding.project_root().is_some()
}

fn is_prefrontal(binding: &Binding) -> bool {
    binding
        .attested()
        .is_some_and(crate::module_identity::is_prefrontal)
}

pub(super) fn pending_import_owner(binding: &Binding) -> bool {
    is_prefrontal(binding) && matches_head(binding)
}

pub(in crate::runner) fn session_moving() -> Refusal {
    Refusal::new(
        "session_moving",
        "the imported chat is waiting for adoption",
        None,
    )
}

pub(in crate::runner) fn compaction_unavailable() -> Refusal {
    Refusal::new(
        "compaction_unavailable",
        "an imported head needs a magic-context compaction item",
        None,
    )
}
