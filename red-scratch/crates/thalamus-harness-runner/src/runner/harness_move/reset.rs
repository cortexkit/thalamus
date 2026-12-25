use super::{
    source_ref, state, unavailable, Refusal, Runner, SessionRecord, CLAUDE_CODE, OPENCODE2,
};
use crate::{agent_data::receive::stage, moved_view, private_fs};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{fs, io, path::Path, time::UNIX_EPOCH};
use thalamus_harness::contract::SessionId;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResetDestination {
    session_ref: String,
    source_ref: String,
}

fn refused(condition: &'static str, message: &str) -> Refusal {
    Refusal::new(
        "harness_move_reset_refused",
        message,
        Some(json!({"condition": condition})),
    )
}

impl Runner {
    /// Abort removes the translation record. A validated waiting first view is the
    /// remaining move evidence. It must predate every accepted send: Claude Code's
    /// gateway runs `ClaudeCodeHost::compaction_step` before forwarding a main-thread
    /// step, and `Runner::install_moved_view` refuses it while the first view cannot
    /// install. A view staged later cannot prove that earlier requests stayed here.
    pub(super) async fn reset_destination(
        &self,
        request: ResetDestination,
    ) -> Result<Value, Refusal> {
        let ResetDestination {
            session_ref: reference,
            source_ref: source,
        } = request;
        source_ref(&reference)?;
        source_ref(&source)
            .map_err(|_| refused("source", "source_ref must be a hosted session reference"))?;
        if source == reference {
            return Err(refused(
                "source",
                "source and destination must be different sessions",
            ));
        }
        if self
            .session(&reference)?
            .is_some_and(|s| s.harness != CLAUDE_CODE)
        {
            return Err(refused(
                "claude_code_destination",
                "the destination must be a Claude Code session",
            ));
        }
        let _source_gate = self.send_gate(&source).await;
        let source_record = self
            .session(&source)?
            .filter(|s| {
                s.harness == OPENCODE2
                    && s.released.is_none()
                    && s.expired_at.is_none()
                    && s.launch.agent.is_some()
            })
            .ok_or_else(|| {
                refused(
                    "source",
                    "the source must be a local, unreleased OpenCode 2 agent head",
                )
            })?;
        let _gate = self.send_gate(&reference).await;
        self.recover_restored(&reference).await?;
        let _guard = self.lock(&reference).await;

        let root = self.move_root()?;
        let set_aside = root.join("harness-move-reset");
        let receipts = set_aside.join(&reference).join(&source);
        if self.store.snapshot(&reference, |tx| {
            state::claude_reset_has_import(tx.tx, &reference)
        })? {
            return Err(refused(
                "translation_not_consumed",
                "the destination has a staged or consumed import",
            ));
        }
        let Some(session) = self.session(&reference)? else {
            return if private_directory(&receipts).map_err(unavailable)? {
                Ok(json!({"reset": false, "status": "already reset"}))
            } else {
                Err(refused(
                    "waiting_moved_view",
                    "there is no admitted destination with a waiting moved first view",
                ))
            };
        };
        if session.harness != CLAUDE_CODE {
            return Err(refused(
                "claude_code_destination",
                "the destination must be a Claude Code session",
            ));
        }
        if session.launch.agent != source_record.launch.agent
            || session.project_root != source_record.project_root
        {
            return Err(refused(
                "source",
                "the source and destination must name the same agent and project",
            ));
        }
        if session.released.is_some() || session.expired_at.is_some() {
            return Err(refused(
                "active_destination",
                "the destination has been released or retired",
            ));
        }
        // An admission's first line takes the store's lowest unused history-line
        // generation, not 0, so the generation alone can't tell a replaced line apart. A replaced or restored
        // history leaves a second line row for the session, or marks the restore.
        let other_lines = self.store.snapshot(&reference, |tx| {
            tx.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_lineage WHERE session_ref=?1 AND lineage<>?2)",
                rusqlite::params![reference, session.lineage],
                |row| row.get::<_, bool>(0),
            )
        })?;
        if session.lineage.starts_with("lin_move_") || other_lines || session.restore_recovery {
            return Err(refused(
                "translation_not_consumed",
                "the destination has an imported or replaced history line",
            ));
        }
        if !moved_view::valid_session_name(&session.session) {
            return Err(refused(
                "waiting_moved_view",
                "the destination has no valid name for a waiting moved first view",
            ));
        }
        let views_dir = moved_view::folder(root);
        if !self
            .compaction()
            .is_some_and(|state| state.moved_views.as_ref() == Some(&views_dir))
        {
            return Err(unavailable(
                "the destination's compaction does not check the module's waiting moved views",
            ));
        }
        let waiting_path = views_dir.join(format!("{}.json", session.session));
        let waiting_error = |why: &str| refused("waiting_moved_view", why);
        let metadata = fs::symlink_metadata(waiting_path).map_err(|e| {
            waiting_error(&format!(
                "the destination must have a waiting moved first view: {e}"
            ))
        })?;
        if !metadata.is_file()
            || moved_view::waiting(&views_dir, &session.session)
                .map_err(|e| waiting_error(&e))?
                .is_none()
        {
            return Err(waiting_error(
                "the destination must have a valid waiting moved first view",
            ));
        }
        let staged_at = metadata
            .modified()
            .map_err(unavailable)?
            .duration_since(UNIX_EPOCH)
            .map_err(unavailable)?
            .as_millis();
        let staged_at = i64::try_from(staged_at).map_err(unavailable)?;

        let native = session
            .host
            .as_ref()
            .map(|host| &host.native_id)
            .or(session.launch.native_id.as_ref())
            .map_or(session.session.as_str(), |native| native.0.as_str());
        let id = Uuid::parse_str(native).map_err(|_| {
            refused(
                "claude_code_destination",
                "the destination has no valid native Claude Code session id",
            )
        })?;
        let native = id.to_string();
        let folder = root.join("claude-code/sessions").join(&native);
        let canonical_project =
            crate::runner::host::canonicalize_project_root(&session.project_root)
                .map_err(unavailable)?;
        let journal = self
            .move_hosts
            .claude_session_file(&folder, &canonical_project, id);
        if session.content.as_ref().is_some_and(|content| {
            !matches!(content,
            crate::runner::store::harness_content::ContentLocator::ClaudeCode {file, session: bound}
                if *file == journal && *bound == native)
        }) {
            return Err(refused(
                "claude_code_destination",
                "the destination's journal is not in its private Claude Code session folder",
            ));
        }

        // Close new compaction steps before checking the view. A step that's already
        // rendering may install it, so do not reset while any such step is active.
        let cut = Uuid::new_v4().simple().to_string();
        let reservation = self
            .store
            .write(&reference, |_| {
                Ok(self.store.cuts.gate.reserve(&cut, &[&reference]))
            })?
            .map_err(|_| {
                refused(
                    "destination_busy",
                    "the destination has an in-flight write or model step; retry when it is idle",
                )
            })?;

        self.check_empty_move_destination(&reference, &session, &native, &journal, staged_at)?;
        let host_id = session
            .host
            .as_ref()
            .map(|host| host.id.clone())
            .unwrap_or_else(|| SessionId(native.clone()));
        self.host_for(&session)
            .map_err(unavailable)?
            .stop(&session.key, &host_id)
            .await
            .map_err(unavailable)?;
        self.check_empty_move_destination(&reference, &session, &native, &journal, staged_at)?;
        drop(reservation);

        let now = self.now();
        self.store.write(&reference, |tx| {
            for mut run in tx.live_runs::<super::super::RunRecord>()? {
                run.state = "interrupted".into();
                run.reason = Some("harness_move_reset".into());
                run.ended_at = Some(now);
                tx.put_run(&run.run_id, &run)?;
                tx.event(json!({"event": "run_ended", "run_id": run.run_id,
                    "state": run.state, "reason": run.reason}));
            }
            Ok(())
        })?;
        // The archive goes first. A failed store write leaves the old admission
        // blocking translation, and a retry can finish it without the native folder.
        let archived = archive_folder(&set_aside, &receipts, &reference, &folder, &native, now)?;
        if !self.erase_compaction(&reference, session.history_version) {
            return Err(unavailable(
                "the destination's compaction state could not be erased",
            ));
        }
        self.store
            .write(&reference, |tx| tx.remove_empty_move_destination(&native))?;
        self.forget_host_activity(&reference);
        self.dispatched_calls.forget(&reference);
        Ok(json!({"reset": true, "set_aside": archived}))
    }

    fn check_empty_move_destination(
        &self,
        reference: &str,
        session: &SessionRecord,
        native: &str,
        journal_path: &Path,
        staged_at: i64,
    ) -> Result<(), Refusal> {
        // When the gateway refuses a step, Claude Code writes its own `<synthetic>`
        // API-error reply into the journal. The index and the usage counts take that row
        // in under its content hash; a reply the provider sent is indexed under its
        // `msg_` id. Only provider replies, and the payer's own records, show the
        // destination reached the model.
        let (first_send, billed, replied, retired) = self.store.snapshot(reference, |tx| {
            tx.tx.query_row(
                "SELECT (SELECT MIN(COALESCE(json_extract(record,'$.accepted_at'),0))
                    FROM harness_runner_send WHERE session_ref=?1),
                 EXISTS(SELECT 1 FROM harness_runner_usage_step
                    WHERE session_ref=?1 AND mid LIKE 'msg\\_%' ESCAPE '\\')
                 OR EXISTS(SELECT 1 FROM harness_runner_payer_report WHERE session_ref=?1)
                 OR EXISTS(SELECT 1 FROM harness_runner_payer_awaiting WHERE session_ref=?1)
                 OR EXISTS(SELECT 1 FROM harness_runner_payer_outbox
                      WHERE json_extract(row,'$.harness')='claude-code' AND json_extract(row,'$.session')=?2),
                 EXISTS(SELECT 1 FROM harness_runner_entry e
                    LEFT JOIN harness_runner_entry_fact f USING(session_ref,lineage,ordinal)
                    WHERE e.session_ref=?1 AND e.role='assistant' AND e.origin='host'
                      AND e.mid LIKE 'msg\\_%' ESCAPE '\\'
                      AND COALESCE(json_extract(f.facts,'$.row_kind'),'normal') NOT IN ('api_error','synthetic')),
                 EXISTS(SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1)
                 OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1)
                 OR EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=?2)",
                rusqlite::params![reference, native],
                |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, bool>(1)?, row.get::<_, bool>(2)?, row.get::<_, bool>(3)?)),
            )
        })?;
        if retired {
            return Err(refused(
                "active_destination",
                "the destination has retention retirement evidence",
            ));
        }
        if self.handed_request(reference).is_some() {
            return Err(refused(
                "no_forwarded_request",
                "the destination forwarded a request upstream",
            ));
        }
        let payer = self
            .store
            .payer
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let published = payer
            .map(|payer| payer.has_session_records(crate::payer::CLAUDE_CODE, native))
            .transpose()
            .map_err(unavailable)?
            .unwrap_or(false);
        if billed || published {
            return Err(refused(
                "no_billing_report",
                "the destination has a billing or usage report",
            ));
        }
        let replied_in_file = self
            .move_hosts
            .claude_has_model_reply(journal_path)
            .map_err(unavailable)?;
        if replied || replied_in_file {
            return Err(refused(
                "no_model_reply",
                "the destination has a stored model reply",
            ));
        }
        if session.compaction.is_none() || first_send.is_some_and(|first| staged_at >= first) {
            return Err(refused("no_forwarded_request", "cannot prove the destination never forwarded: its compaction provider and a moved first view staged before every send are required"));
        }
        let compaction = self
            .compaction()
            .ok_or_else(|| unavailable("no compaction state to check"))?;
        let views = compaction.sessions.views(reference).map_err(unavailable)?;
        if views.applied.is_some()
            || views.pending.is_some()
            || views.moved.is_some()
            || views.base.is_some()
        {
            return Err(refused("no_installed_view", "the destination has an installed or accepted view, not a refused first view or no view"));
        }
        Ok(())
    }
}

fn private_directory(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if private_fs::directory(&meta) => Ok(true),
        Ok(_) => Err(io::Error::other(format!(
            "{} is not a private directory",
            path.display()
        ))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn archive_folder(
    root: &Path,
    receipts: &Path,
    reference: &str,
    folder: &Path,
    native: &str,
    now: u64,
) -> Result<std::path::PathBuf, Refusal> {
    for path in [root, receipts.parent().expect("destination ref"), receipts] {
        stage::mkdir(path).map_err(|why| unavailable(why.message))?;
    }
    let dest = receipts.join(format!("{reference}-{now}-{}", Uuid::new_v4().simple()));
    if private_directory(folder).map_err(unavailable)? {
        private_fs::create_dir(&dest).map_err(unavailable)?;
        fs::rename(folder, dest.join(native)).map_err(unavailable)?;
        for path in [
            folder.parent().expect("Claude sessions directory"),
            dest.as_path(),
            receipts,
        ] {
            stage::sync_directory(path).map_err(|why| unavailable(why.message))?;
        }
        return Ok(dest);
    }
    // A previous attempt can have moved the folder but not committed the store erase.
    for entry in fs::read_dir(receipts).map_err(unavailable)? {
        let entry = entry.map_err(unavailable)?;
        if private_directory(&entry.path()).map_err(unavailable)? {
            return Ok(entry.path());
        }
    }
    stage::mkdir(&dest).map_err(|why| unavailable(why.message))?;
    Ok(dest)
}
