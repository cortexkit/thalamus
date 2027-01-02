//! Durable cleanup receipts and write fences for retired session lifetimes.
use super::*;

pub mod erase;

use crate::runner::import::install::GONE;

const LANDED_TEXT_BATCH: i64 = 200;

// An aborted run can still send its original prompt again before the run's ending
// commits. Missing run records do not prove that a send is safe to scrub.
//
// `+d.id` drops the column's text affinity. With plain `d.id`, SQLite applies that
// affinity to the `json_extract` side, which then no longer matches the expression index
// `harness_send_notice_delivery`. The planner then scans every send record once per
// receipt, which on a live store (37,000 receipts, 52,000 sends) held a core for minutes
// per sweep. `the_receipt_worklist_searches_sends_by_index` pins the plan.
// A move fences all three names on the writer. Exclude them before limiting
// the batch, or frozen receipts can hold up every other chat indefinitely.
macro_rules! receipt_text_not_in_use {
    () => {
        "NOT EXISTS (SELECT 1 FROM harness_agent_fence f WHERE f.session = d.session) \
         AND d.session NOT IN (SELECT session_ref FROM runner_move_freeze \
             UNION ALL SELECT runner_session FROM runner_move_freeze \
             UNION ALL SELECT native_session FROM runner_move_freeze) \
         AND NOT EXISTS ( \
             SELECT 1 FROM harness_runner_send s INDEXED BY harness_send_notice_delivery \
             LEFT JOIN harness_runner_run r ON r.session_ref = s.session_ref \
                 AND r.run_id = json_extract(s.record,'$.run_id') \
             WHERE json_extract(s.record,'$.delivery_id') = +d.id \
             AND json_extract(s.record,'$.state') = 'accepted' \
             AND COALESCE(json_extract(r.record,'$.state'),'pending') IN ('pending','active') \
         )"
    };
}

/// The next batch of landed receipts whose text no run can still send again.
pub const LANDED_TEXT_WORKLIST: &str = concat!(
    "SELECT d.id, d.receipt -> '$.request.text' FROM harness_delivery d \
     INDEXED BY harness_delivery_landed_text \
     WHERE d.state = 'landed' AND json_extract(d.receipt,'$.request.text_sha256') IS NULL \
     AND json_type(d.receipt,'$.request.text') = 'text' AND d.receipt -> '$.request.text' <> '\"\"' AND ",
    receipt_text_not_in_use!(),
    " ORDER BY d.id LIMIT ?1"
);

/// Replace one landed receipt's text with its digest, rechecked under the writer.
pub const LANDED_TEXT_CONVERT: &str = concat!(
    "UPDATE harness_delivery AS d SET receipt=json_set(receipt,'$.request.text','', \
         '$.request.text_sha256',?3) \
     WHERE d.id = ?1 AND d.state = 'landed' AND d.receipt -> '$.request.text' = ?2 \
     AND json_extract(d.receipt,'$.request.text_sha256') IS NULL AND ",
    receipt_text_not_in_use!()
);

impl Store {
    /// The chats that live elsewhere and whose copy here is being deleted. The other sessions'
    /// list ([`Store::session_refs`]) leaves every chat out that lives elsewhere.
    pub(crate) fn held_deletions(&self) -> Result<Vec<String>, Error> {
        let mut held = self.cuts.gate.closed_sessions();
        if held.is_empty() {
            return Ok(held);
        }
        Ok(self.db.with_read(|conn| {
            let mut deleted = conn.prepare(&format!(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_session s WHERE s.session_ref=?1
                   AND (json_extract(s.record,'$.released') IS NOT NULL
                     OR json_extract(s.record,'$.expired_at') IS NOT NULL OR ?2)
                   AND NOT ({GONE}))"
            ))?;
            let mut failed = None;
            held.retain(|session| {
                let waited = self.cuts.gate.is_deleted_wait(session);
                let found = deleted.query_row(params![session, waited], |row| row.get(0));
                found.unwrap_or_else(|error| {
                    failed = Some(error);
                    false
                })
            });
            failed.map_or(Ok(held), Err)
        })?)
    }

    /// A committed retirement can still owe the host's copy. `updated_at` is the
    /// retirement transaction's time, not the earlier retention deadline.
    pub(crate) fn policy_host_cleanup_overdue(&self, before: u64) -> Result<bool, Error> {
        Ok(self.db.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM harness_runner_cleanup c
                 JOIN harness_runner_session s USING (session_ref)
                 WHERE c.host = 1 AND c.lineage = json_extract(s.record, '$.lineage')
                 AND s.updated_at < ?1
                 AND (json_type(s.record, '$.released') IS NOT NULL
                      OR json_type(s.record, '$.retention_policy') IS NOT NULL))",
                [before.min(i64::MAX as u64) as i64],
                |row| row.get(0),
            )
        })?)
    }

    pub fn scrub_landed_receipt_text(&self) -> Result<usize, Error> {
        use thalamus_harness::ledger::delivery_text_sha256;

        // The partial index is the worklist. A committed conversion removes the row
        // from it even across restarts. Empty text includes retired tombstones.
        // Read the JSON string rather than SQL text to preserve embedded NULs.
        let pending = self.db.with_read(|conn| {
            let mut query = conn.prepare_cached(LANDED_TEXT_WORKLIST)?;
            let rows = query.query_map([LANDED_TEXT_BATCH], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
        })?;
        if pending.is_empty() {
            return Ok(0);
        }
        let pending = pending
            .into_iter()
            .map(|(id, raw)| {
                let words: String = decode(&raw)?;
                Ok((id, raw, delivery_text_sha256(&words)))
            })
            .collect::<rusqlite::Result<Vec<_>>>()?;
        // Recheck the prompt and its eligibility under the writer: retirement or a
        // session move may have changed the receipt or the send since the read.
        Ok(self.db.with_conn_fenced(|tx| {
            let mut update = tx.prepare(LANDED_TEXT_CONVERT)?;
            let mut changed = 0;
            for (id, raw, digest) in pending {
                changed += update.execute(params![id, raw, digest])?;
            }
            Ok(changed)
        })?)
    }
}

const CONTENT_TABLES: &[&str] = &[
    // Startup validates entry counts for stored lineages, including on rollback.
    // Drain this metadata before deleting any of the entries it summarizes.
    "harness_runner_lineage",
    "harness_send_notice_position",
    "harness_send_notice_sequence",
    "harness_runner_output_ref_set",
    "harness_runner_output_ref_content",
    "harness_runner_output_ref_request",
    "harness_runner_output_ref_catalog",
    "harness_runner_call_dispatch",
    "harness_runner_tool_result",
    "harness_runner_call_times",
    "harness_runner_tool_call",
    "harness_runner_late_dispatch_epoch",
    "harness_runner_pre_tool",
    "harness_runner_post_tool",
    "harness_runner_yielded_call",
    "harness_runner_provider_notice_key",
    "harness_runner_signed_floor",
    "harness_runner_offered_tools",
    "harness_runner_stop_all",
    "harness_runner_request_answers",
    "harness_runner_run_request_facts",
    "harness_runner_step_refusals",
    "harness_runner_report_acks",
    "harness_runner_routing_admissions",
    "harness_runner_deferred_interrupts",
    "harness_runner_restore_calls",
    "harness_runner_resync",
    "harness_runner_retired_source",
    "harness_runner_window_transport",
    "harness_runner_window_view",
    "harness_runner_mid_owner",
    "harness_runner_native_pending",
    "harness_runner_live_call",
    "harness_runner_call",
    "harness_runner_run_steer",
    "harness_runner_call_cursor",
    "harness_runner_system",
    "harness_runner_run",
    "harness_runner_event",
    "harness_runner_tool_change",
    "harness_runner_tool_catalog",
    "harness_runner_tool_catalog_install",
    "harness_runner_tool_catalog_ready",
    "harness_runner_tool_catalog_probe",
    "harness_runner_adopt",
    "harness_runner_entry",
    "harness_runner_entry_media",
    "harness_runner_entry_part",
    "harness_runner_entry_fact",
    "thalamus_block_order",
    "harness_runner_imported_display",
    "harness_runner_imported_media",
    "harness_runner_window",
    "harness_runner_window_tag",
    "harness_runner_message_index",
    "harness_runner_message_numbers",
    "harness_runner_number_fill",
    "harness_runner_number_unknown",
    "harness_runner_run_summary",
    "harness_runner_crash_edit",
    "harness_runner_transition",
    "harness_runner_history_rewrite",
    "harness_runner_landing_intent",
    "harness_runner_user_command",
    "harness_runner_upload",
    "harness_runner_upload_send",
    "harness_runner_upload_chunk",
    "harness_runner_upload_digest",
    "harness_runner_media",
    "harness_runner_media_boundary",
    "harness_runner_usage_step",
    "harness_runner_held_step",
    "harness_runner_stopped_step",
    // The sealed files outlive the session that wrote them: other sessions of the chat can
    // hold messages in the same part.
    "harness_runner_closed_session",
    "harness_runner_restored_session",
    "harness_runner_fetched",
    "harness_runner_moved_message",
    "harness_runner_client_message",
    "harness_runner_live_name",
    "harness_runner_step_picture",
    "harness_runner_session_usage",
    "harness_runner_model_digest",
    "harness_runner_content_source",
    // A retiring session's queued payer reports go out to the payer outbox first
    // (`Tx::payer_retire`), so erasing them loses no payer row.
    "harness_runner_payer_report",
    "harness_runner_payer_awaiting",
];

const STREAM_TABLES: &[&str] = &[
    "harness_runner_agent_stream",
    "harness_runner_agent_stream_id",
    "harness_runner_move_stream",
    "harness_runner_move_stream_id",
    "harness_runner_journal_position",
    "harness_runner_bring_back",
    "harness_runner_stream_version",
    "harness_runner_head_backup",
];

impl Store {
    #[track_caller]
    pub(crate) fn publish_billing(
        &self,
        billing: &super::super::billing::Billing,
        done: Option<&str>,
        required_return: Option<(&str, &str, u64)>,
        clock: &dyn Fn() -> u64,
    ) -> Result<Option<u64>, Error> {
        billing.publish(
            || {
                #[cfg(any(test, feature = "test-seams"))]
                billing
                    .publish_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(self.db.with_read(|tx| {
                    // A session whose host copy was deleted holds nothing left to read, so it
                    // is not declared.
                    let mut query = tx.prepare(
                        "SELECT s.session_ref, s.record FROM harness_runner_session s \
                 WHERE NOT EXISTS (SELECT 1 FROM harness_runner_tombstone t \
                     WHERE t.session_ref=s.session_ref AND t.deleted<>0 \
                       AND t.lineage=json_extract(s.record,'$.lineage')) \
                 ORDER BY s.session_ref",
                    )?;
                    let sessions = query
                        .query_map([], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                super::session_parts::decode_record_row::<
                                    super::super::SessionRecord,
                                >(tx, &row.get::<_, String>(1)?)?,
                            ))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    // Fork children are declared from their own records (`runner::fork`).
                    let forks = super::forks::billing_forks(tx)?;
                    let copies = super::scenario_copies::all(tx)?;
                    let mut query = tx.prepare(
                        "SELECT r.session_ref, r.native_session, json_extract(r.metadata,'$.billing_cut.seq')
                         FROM runner_move_receive r JOIN harness_runner_session s USING(session_ref)
                         WHERE json_extract(r.metadata,'$.billing_cut.seq') IS NOT NULL",
                    )?;
                    let mut received: super::super::billing::MoveCuts = query.query_map([], |row| {
                        Ok((row.get(0)?, (row.get(1)?, super::read_u64(row, 2)?)))
                    })?.collect::<rusqlite::Result<_>>()?;
                    // A held copy can be rebuilt from the backup without an arriving move.
                    // Its existing billing identity must still pass the publication check.
                    if let Some((reference, native, seq)) = required_return {
                        if crate::agent_streams::bring_back::held_files_since(tx, reference)?.is_some() {
                            received.insert(reference.to_owned(), (native.to_owned(), seq));
                        }
                    }
                     let mut query = tx.prepare(
                         "SELECT r.session_ref, r.native_session, json_extract(r.metadata,'$.billing_cut.seq')
                          FROM runner_move_receive r JOIN runner_move_cut c USING(cut_id)
                          JOIN harness_runner_pending_import p USING(session_ref)
                          WHERE c.step='activated' AND r.started=1
                            AND json_extract(r.metadata,'$.closed') IS NOT NULL
                            AND json_extract(r.metadata,'$.billing_cut.seq') IS NOT NULL
                            AND NOT EXISTS (SELECT 1 FROM harness_runner_session s WHERE s.session_ref=r.session_ref)",
                     )?;
                     let pending_returns = query.query_map([], |row| {
                         Ok((row.get(0)?, (row.get(1)?, super::read_u64(row, 2)?)))
                     })?.collect::<rusqlite::Result<_>>()?;
                     let awaited = crate::agent_streams::bring_back::awaited(tx)?
                         .into_iter()
                         .filter(|session| received.contains_key(session))
                         // A chat that is only being taken in has its messages. The limit of
                         // one that a move brings must be listed before its messages come.
                         .filter(|session| {
                             !self.cuts.gate.settling(session) && !self.cuts.gate.arriving(session)
                         })
                         .collect();
                     Ok((sessions, forks, copies, received, pending_returns, awaited))
                })?)
            },
            |temporary| {
                let directory = temporary.parent().expect("billing temporary directory");
                {
                    let _timing = super::WriterTiming::new("");
                    // Serialize the file writer with the same fenced writer used by sessions.
                    // A superseded module cannot replace a newer module's declaration.
                    self.db.with_conn_fenced(|_| {
                        #[cfg(any(test, feature = "test-seams"))]
                        let started = std::time::Instant::now();
                        std::fs::rename(temporary, directory.join("roots.json")).map_err(
                            |error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)),
                        )?;
                        #[cfg(any(test, feature = "test-seams"))]
                        {
                            *billing.writer_hold.lock().unwrap() = started.elapsed();
                        }
                        Ok(())
                    })?;
                }
                // On a busy disk this takes seconds, in which no session could write.
                Ok(thalamus_harness::files::sync_dir(directory)?)
            },
            done,
            required_return,
            clock,
        )
    }

    #[track_caller]
    pub fn erase_shim(&self, native: Option<&str>) -> Result<(), Error> {
        let _timing = super::WriterTiming::new(native.unwrap_or_default());
        if let Some(native) = native {
            self.db.with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_shim_message WHERE session=?1",
                    [native],
                )?;
                tx.execute("DELETE FROM harness_shim_cursor WHERE session=?1", [native])?;
                Ok(())
            })?;
        }
        Ok(())
    }
}

impl Tx<'_> {
    /// Keep each delivery's row so a late accept of the same message is still refused,
    /// without keeping what was sent under it.
    pub(crate) fn erase_delivery_content(&self, host_id: Option<&str>) -> rusqlite::Result<()> {
        let table_exists = |name: &str| {
            self.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [name],
                |row| row.get::<_, bool>(0),
            )
        };
        // Removal replay can run before the ledger's tables have been migrated.
        if !table_exists("harness_delivery")? {
            return Ok(());
        }
        // Look up the runner's IDs as well as the current host's session: a relaunch can
        // replace or lose the handle, but the old attempts still belong to this session.
        let stem = format!(
            "{}{session}",
            super::super::DELIVERY_PREFIX,
            session = self.session_ref
        );
        let deliveries = self
            .tx
            .prepare(
                "SELECT id,state FROM harness_delivery WHERE id>=?1 AND id<?2
             UNION SELECT id,state FROM harness_delivery WHERE ?3 IS NOT NULL AND session=?3",
            )?
            .query_map(
                params![format!("{stem}:"), format!("{stem};"), host_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut settle = self.tx.prepare(
            "UPDATE harness_delivery SET state=?2,receipt=json_set(receipt,'$.state',json(?3)) WHERE id=?1",
        )?;
        let mut scrub = self.tx.prepare(
            "UPDATE harness_delivery SET receipt=json_remove(
                json_set(receipt,'$.request.text','', '$.state',
                    json(CASE WHEN json_extract(receipt,'$.state.reason.reason')='adapter_refused'
                        THEN '{\"state\":\"not_sent\",\"reason\":{\"reason\":\"no_longer_current\"}}'
                        ELSE json_extract(receipt,'$.state') END)),
                 '$.request.text_sha256','$.request.template','$.request.model','$.run_error','$.run_error_detail',
                '$.not_forwarded','$.blocker_resolved') WHERE id=?1",
        )?;
        let mut emulated = table_exists("harness_emulated_steer")?
            .then(|| {
                self.tx.prepare(
                    "UPDATE harness_emulated_steer
                SET record=json_set(record,'$.bytes',json('[]'),'$.handed_over',json('true'))
                WHERE delivery_id=?1",
                )
            })
            .transpose()?;
        for (id, state) in deliveries {
            // In-flight rows must no longer be candidates for sending or landing by text.
            // A handoff already underway might still turn up as native history later.
            match state.as_str() {
                "accepted" => settle.execute(params![
                    id,
                    "not_sent",
                    r#"{"state":"not_sent","reason":{"reason":"no_longer_current"}}"#
                ])?,
                "handed_to_host" => settle.execute(params![
                    id,
                    "outcome_unknown",
                    r#"{"state":"outcome_unknown"}"#
                ])?,
                _ => 0,
            };
            scrub.execute([&id])?;
            if let Some(stmt) = &mut emulated {
                stmt.execute([&id])?;
            }
        }
        Ok(())
    }

    pub(crate) fn erase_held_inbox(&self, session_id: &str) -> rusqlite::Result<()> {
        self.tx.execute("DELETE FROM harness_adapter_checkpoint WHERE session=?1 AND adapter LIKE 'native-held:%'", [session_id])?;
        Ok(())
    }
    /// Remove an unused move destination, or what is left of a deleted chat whose ref a new
    /// chat takes, without retiring the ref or its native id.
    /// Bump the generation so a writer opened by the discarded instance stays stale.
    pub(in crate::runner) fn remove_empty_move_destination(
        &self,
        native: &str,
    ) -> rusqlite::Result<()> {
        let table_exists = |name| {
            self.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [name],
                |row| row.get::<_, bool>(0),
            )
        };
        // The new native file still backs up under the same session ref. Keep
        // its cursor and index so the producer can append a replacing snapshot.
        self.erase_session_tables_with(&[])?;
        self.erase_held_inbox(native)?;
        for table in [
            "harness_runner_send",
            "harness_compaction_state",
            "harness_compaction_setup",
        ] {
            if table_exists(table)? {
                self.tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    [self.session_ref],
                )?;
            }
        }
        for table in ["harness_shim_message", "harness_shim_cursor"] {
            self.tx
                .execute(&format!("DELETE FROM {table} WHERE session=?1"), [native])?;
        }
        // A re-admitted head can receive the same send id again. The old delivery
        // must not replay even if both admissions used the same lineage number.
        let prefix = format!("{}{}", super::super::DELIVERY_PREFIX, self.session_ref);
        let ids = params![format!("{prefix}:"), format!("{prefix};")];
        if table_exists("harness_emulated_steer")? {
            self.tx.execute(
                "DELETE FROM harness_emulated_steer WHERE delivery_id>=?1 AND delivery_id<?2",
                ids,
            )?;
        }
        self.tx
            .execute("DELETE FROM harness_delivery WHERE id>=?1 AND id<?2", ids)?;
        self.change_session_record(
            self.session_ref,
            "DELETE FROM harness_runner_session WHERE session_ref=?1",
            &[],
        )?;
        self.tx.execute("INSERT INTO runner_retention VALUES (?1,1,0) ON CONFLICT(session) DO UPDATE SET generation=generation+1 WHERE retired=0", [self.session_ref])?;
        self.lifetime_changed.set(true);
        *self.native_session.borrow_mut() = Some(None);
        self.reclaim_retired_parts()
    }

    /// The deleted chat comes back with the history it has elsewhere, on the same line and
    /// under the same native id: nothing of its deletion refuses what arrives, and a later
    /// deletion begins anew. Writers from before the deletion stay out.
    pub(in crate::runner) fn forget_retirement(&self, native: &str) -> rusqlite::Result<()> {
        for table in ["harness_runner_tombstone", "harness_runner_cleanup"] {
            self.tx.execute(
                &format!("DELETE FROM {table} WHERE session_ref=?1"),
                [self.session_ref],
            )?;
        }
        self.tx.execute(
            "DELETE FROM harness_runner_retired_native WHERE native_id=?1",
            [native],
        )?;
        crate::runner::store::retention_fence::activate(self.tx, self.session_ref)
    }

    pub fn cleanup_started(&self, lineage: &str) -> rusqlite::Result<bool> {
        self.tx.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_cleanup WHERE session_ref=?1 AND lineage=?2)", params![self.session_ref, lineage], |r| r.get(0))
    }
    pub fn start_cleanup(&self, lineage: &str, native: Option<&str>) -> rusqlite::Result<()> {
        self.tx.execute(
            "INSERT OR IGNORE INTO harness_runner_cleanup VALUES (?1,?2,1,1,1)",
            params![self.session_ref, lineage],
        )?;
        if let Some(native) = native {
            self.tx.execute(
                "INSERT OR IGNORE INTO harness_runner_retired_native VALUES (?1)",
                [native],
            )?;
        }
        crate::runner::store::retention_fence::retire(self.tx, self.session_ref)?;
        self.install_retention_fences()
    }

    pub fn cleanup_pending(&self, lineage: &str) -> rusqlite::Result<[bool; 3]> {
        self.tx.query_row("SELECT compaction,shim,host FROM harness_runner_cleanup WHERE session_ref=?1 AND lineage=?2", params![self.session_ref, lineage], |r| Ok([r.get(0)?,r.get(1)?,r.get(2)?]))
    }

    pub fn cleanup_done(&self, lineage: &str, component: &str) -> rusqlite::Result<()> {
        assert!(["compaction", "shim", "host"].contains(&component));
        self.tx.execute(&format!("UPDATE harness_runner_cleanup SET {component}=0 WHERE session_ref=?1 AND lineage=?2"), params![self.session_ref, lineage])?;
        Ok(())
    }

    pub fn erase_session_tables(&self) -> rusqlite::Result<()> {
        self.erase_session_tables_with(STREAM_TABLES)
    }

    fn erase_session_tables_with(&self, stream_tables: &[&str]) -> rusqlite::Result<()> {
        let began = std::time::Instant::now();
        self.payer_retire()?;
        let payer_ms = began.elapsed().as_millis();
        // Each table's rows deleted and time taken, for the warning below.
        let mut deletes: Vec<(&str, usize, u128)> = Vec::new();
        for table in CONTENT_TABLES.iter().chain(stream_tables) {
            // The removals journal replays this erase onto restored copies of the store,
            // before migrations run; a copy older than a table has nothing in it.
            let exists: bool = self.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [table],
                |r| r.get(0),
            )?;
            if !exists {
                continue;
            }
            let started = std::time::Instant::now();
            let rows = self.tx.execute(
                &format!("DELETE FROM {table} WHERE session_ref=?1"),
                [self.session_ref],
            )?;
            deletes.push((table, rows, started.elapsed().as_millis()));
        }
        // Which part of a slow erase took the time: the payer store's retirement or a
        // table's delete, with the rows it removed. Logged only past the writer's own
        // long-call bound, so ordinary retirements stay quiet.
        if began.elapsed() > super::LONG_WRITER_CALL {
            deletes.sort_by_key(|(_, _, ms)| std::cmp::Reverse(*ms));
            let slowest: Vec<String> = deletes
                .iter()
                .take(3)
                .map(|(table, rows, ms)| format!("{table}:{rows}rows:{ms}ms"))
                .collect();
            tracing::warn!(target: "store", session = self.session_ref, payer_ms,
                total_rows = deletes.iter().map(|(_, rows, _)| rows).sum::<usize>(),
                slowest = %slowest.join(","), "slow session erase");
        }
        Ok(())
    }
}

/// The tables in which a row names a run. Their fences refuse a row whose run has no record, as
/// a late writer of an erased session would write it.
const RUN_ROWS: [&str; 5] = [
    "harness_runner_call",
    "harness_runner_live_call",
    "harness_runner_run_steer",
    "harness_runner_call_cursor",
    "harness_runner_mid_owner",
];

/// Write the rows of a session that comes from another store. Its messages still name the runs
/// that wrote them, but no record of a finished run comes along, so for this one transaction the
/// fences of [`RUN_ROWS`] are taken away. They come back before it ends, and a rollback brings
/// them back too.
pub(crate) fn past_run_fences<T, E: From<rusqlite::Error>>(
    tx: &Transaction<'_>,
    write: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    for table in RUN_ROWS {
        for op in FENCED_OPS {
            tx.execute_batch(&format!("DROP TRIGGER IF EXISTS retention_{table}_{op};"))?;
        }
    }
    let written = write()?;
    Tx::detached(tx, "").install_retention_fences()?;
    Ok(written)
}

const FENCED_OPS: [&str; 2] = ["INSERT", "UPDATE"];

impl Tx<'_> {
    /// Install the write fences that keep any writer off a retired session's rows. They
    /// are one trigger per table, covering every retired session, so installing them is
    /// idempotent; start-up reinstalls them after a migration rebuilt a fenced table.
    pub(crate) fn install_retention_fences(&self) -> rusqlite::Result<()> {
        // Transaction-level fences cover journal and ledger writers that do not take
        // the runner lock, including handles opened before the tombstone committed.
        let mut tables = vec![
            ("harness_shim_message", "session"),
            ("harness_shim_cursor", "session"),
            ("harness_compaction_state", "session_ref"),
            ("harness_compaction_setup", "session_ref"),
            ("runner_tag_session", "session_id"),
            ("runner_tag_message", "session_id"),
            ("runner_tag_part", "session_id"),
            ("harness_runner_send", "session_ref"),
        ];
        tables.extend(
            CONTENT_TABLES
                .iter()
                .chain(STREAM_TABLES)
                // A retired session's row says until its erasure whose the stream is. It
                // holds no content.
                .filter(|table| **table != "harness_runner_bring_back")
                .map(|table| (*table, "session_ref")),
        );
        // The retirement erase worklist is intentionally not fenced: only cleanup
        // writes it, after the session's content writers have been fenced out.
        for (table, key) in tables {
            let exists: bool = self.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
                [table],
                |r| r.get(0),
            )?;
            if !exists {
                continue;
            }
            let retired = if table.starts_with("harness_shim_") {
                format!(
                    "EXISTS(SELECT 1 FROM harness_runner_retired_native WHERE native_id=NEW.{key})"
                )
            } else {
                format!(
                    "EXISTS(SELECT 1 FROM runner_retention WHERE session=NEW.{key} AND retired=1)"
                )
            };
            let old_lineage = match table {
                "runner_tag_message" | "harness_compaction_setup" => format!(" OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.{key} AND lineage=NEW.lineage)"),
                "harness_runner_send" | "harness_runner_run" | "harness_runner_landing_intent" => format!(" OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.{key} AND lineage=json_extract(NEW.record,'$.lineage'))"),
                "harness_runner_entry" | "harness_runner_entry_media" | "harness_runner_media" | "harness_runner_entry_part" | "harness_runner_lineage" | "harness_runner_run_summary" | "harness_runner_entry_fact" | "harness_runner_window_view" => format!(" OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.{key} AND lineage=NEW.lineage)"),
                table if RUN_ROWS.contains(&table) => format!(" OR NOT EXISTS(SELECT 1 FROM harness_runner_run r WHERE r.session_ref=NEW.{key} AND r.run_id=NEW.run_id) OR EXISTS(SELECT 1 FROM harness_runner_run r JOIN harness_runner_tombstone t ON t.session_ref=r.session_ref AND t.lineage=json_extract(r.record,'$.lineage') WHERE r.session_ref=NEW.{key} AND r.run_id=NEW.run_id)"),
                "harness_runner_transition" => format!(" OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.{key} AND lineage=NEW.new_lineage)"),
                "harness_compaction_state" => format!(" OR EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.{key} AND lineage=json_extract(NEW.state,'$.lineage'))"),
                _ => String::new(),
            };
            for op in FENCED_OPS {
                self.tx.execute_batch(&format!("CREATE TRIGGER IF NOT EXISTS retention_{table}_{op} BEFORE {op} ON {table} WHEN {retired}{old_lineage} BEGIN SELECT RAISE(ABORT,'retired session writer'); END;"))?;
            }
        }
        self.tx.execute_batch("CREATE TRIGGER IF NOT EXISTS retention_session_update BEFORE UPDATE ON harness_runner_session WHEN json_extract(NEW.record,'$.expired_at') IS NULL AND EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=NEW.session_ref AND lineage=json_extract(NEW.record,'$.lineage')) BEGIN SELECT RAISE(ABORT,'retired session writer'); END;")?;
        Ok(())
    }
}
