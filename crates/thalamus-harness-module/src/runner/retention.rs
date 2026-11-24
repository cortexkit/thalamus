//! Shared permanent-deletion path for expiry and explicit deletion.
use super::*;
use store::tool_call_records::AwaitedCall;

impl Runner {
    pub(super) async fn retire_live(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let calls = self
            .store
            .snapshot(session_ref, |tx| tx.awaited_at_retirement())?;
        if !calls.is_empty() {
            self.session_io(
                session_ref,
                guard,
                crate::head_tools::withdraw_retiring_calls(self, session, &calls),
            )
            .await?;
        }
        self.retire_with_calls(session_ref, session, expired_at, &calls)
    }

    #[cfg(test)]
    pub(super) fn retire(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
    ) -> Result<(), Error> {
        self.retire_with_calls(session_ref, session, expired_at, &[])
    }

    /// Journal the removal, then commit the tombstone, late-result fence and content
    /// erasure together. A lifetime whose cleanup started is already retired.
    fn retire_with_calls(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        expired_at: u64,
        calls: &[AwaitedCall],
    ) -> Result<(), Error> {
        let reason = if session.ended_reason.as_deref() == Some("deleted") {
            "deleted"
        } else {
            "expired"
        };
        let now = self.now();
        self.dispatched_calls.forget(session_ref);
        self.forget_cache_facts(session_ref);
        // A restored copy with the lifetime still in it replays the journaled removal.
        self.store.remove(
            session_ref,
            crate::removals::RUNNER_SESSION,
            removal_ids(session_ref, &session.lineage, expired_at, reason),
            |tx| {
                if tx.cleanup_started(&session.lineage)? {
                    return Ok(());
                }
                tx.retire_late_results(calls, now)?;
                retire_lifetime(tx, session, expired_at, reason, now)
            },
        )?;
        crate::routing::Relay::session_retired(&self.store, session_ref);
        Ok(())
    }

    pub(super) fn cleanup_complete(&self, session_ref: &str, lineage: &str) -> Result<bool, Error> {
        self.store.read(session_ref, |tx| {
            Ok(tx.cleanup_pending(lineage)? == [false; 3])
        })
    }

    pub(super) async fn finish_cleanup(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        self.cleanup_current(session_ref, session)?;
        let pending = self
            .store
            .snapshot(session_ref, |tx| tx.cleanup_pending(&session.lineage))?;
        let head = session.head
            || session
                .host
                .as_ref()
                .is_some_and(|host| host.host.id.0.starts_with("launch-head-"));
        // Stop native writers before removing shared content. A failed stop leaves
        // all cleanup receipts pending; the watcher will try again.
        if pending[2] && !head {
            if let Some(host) = &session.host {
                self.session_io(
                    session_ref,
                    guard,
                    self.host_for(session)?.stop(&session.key, &host.id),
                )
                .await??;
                self.cleanup_current(session_ref, session)?;
            }
        }
        if pending[0] && self.erase_compaction(session_ref, session.history_version) {
            self.store.write(session_ref, |tx| {
                tx.cleanup_done(&session.lineage, "compaction")
            })?;
        }
        if pending[1] {
            let erased = self
                .store
                .erase_shim(session.host.as_ref().map(|host| host.native_id.0.as_str()));
            if erased.is_ok() {
                self.store
                    .write(session_ref, |tx| tx.cleanup_done(&session.lineage, "shim"))?;
            } else if let Err(error) = erased {
                tracing::warn!(target: "runner", %error, "shim journal erasure will retry");
            }
        }
        if pending[2] {
            // Head databases belong to the head. Retire module-owned content, but
            // never stop or delete a head as part of retention.
            if head {
                self.store
                    .write(session_ref, |tx| tx.cleanup_done(&session.lineage, "host"))?;
                self.publish_billing(None)?;
                return Ok(());
            }
            // The session can no longer write: a private server has exited, and a shared
            // one no longer takes its prompts. Publish its final state before asking
            // whether Astrocyte committed a read covering that publication.
            let permitted = self
                .session_io(
                    session_ref,
                    guard,
                    self.billing_permits_delete(session_ref, session),
                )
                .await??;
            self.cleanup_current(session_ref, session)?;
            if !permitted {
                return Ok(());
            }
            let parked_private_id = session.launch.private_host_paths.as_ref().and_then(|_| {
                session
                    .launch
                    .native_id
                    .as_ref()
                    .map(|native| thalamus_harness::contract::SessionId(native.0.clone()))
            });
            let id = session
                .host
                .as_ref()
                .map(|host| &host.id)
                .or(parked_private_id.as_ref());
            let deleted = match id {
                Some(id) => {
                    self.session_io(
                        session_ref,
                        guard,
                        self.host_for(session)?
                            .delete_recorded(&session.key, id, &session.launch),
                    )
                    .await?
                }
                None => true,
            };
            if deleted {
                self.cleanup_current(session_ref, session)?;
                self.store.write(session_ref, |tx| {
                    tx.tombstone_deleted(&session.lineage)?;
                    tx.cleanup_done(&session.lineage, "host")
                })?;
                self.publish_billing(None)?;
            }
        }
        Ok(())
    }

    /// Only mark the expired lifetime whose host was called as cleaned up.
    /// A new admission while external work was in flight must keep its own content.
    fn cleanup_current(&self, session_ref: &str, expired: &SessionRecord) -> Result<(), Error> {
        if self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?
            .is_some_and(|current| {
                current.lineage == expired.lineage && current.expired_at.is_some()
            })
        {
            Ok(())
        } else {
            Err(Box::new(super::io_phase::Stale))
        }
    }
}

/// What a retired lifetime's removals-journal record names, in this order: the
/// session, the lineage that was retired, when it expired (milliseconds) and why
/// (`expired` or `deleted`). All four are needed to repeat the erase exactly on an
/// older copy of the store, which may hold none of them any more.
pub(crate) fn removal_ids(
    session_ref: &str,
    lineage: &str,
    expired_at: u64,
    reason: &str,
) -> Vec<String> {
    vec![
        session_ref.to_owned(),
        lineage.to_owned(),
        expired_at.to_string(),
        reason.to_owned(),
    ]
}

/// The database half of retiring a session lifetime, run in one transaction: write
/// the tombstone, strip every conversation-bearing field from the session record, drop
/// the prompts kept on its sends, erase the session-owned tables (the user-command
/// records included) and start the cleanup receipts that finish the compaction, shim
/// and host copies. `session` is left as written, for the cleanup that follows.
///
/// The live expiry and deletion run this through `SqliteStore::remove`, which journals
/// the removal first; the removals journal's replay runs it again on any older copy of
/// the store, so a restored copy loses exactly what the live store lost. It touches
/// only the database: the host's own copy is deleted by the cleanup receipts it starts.
pub(crate) fn retire_lifetime(
    tx: &mut store::Tx<'_>,
    session: &mut SessionRecord,
    expired_at: u64,
    reason: &str,
    now: u64,
) -> rusqlite::Result<()> {
    // A tombstone written before cleanup receipts existed may already record that the
    // host's copy is gone.
    let host_deleted = tx.tombstone_host_deleted(&session.lineage)?;
    session.expired_at = Some(expired_at);
    // Configuration is not ID-only: selections, Setup and provider params can all
    // embed conversation text, just like the primary transcript.
    session.launch.bootstrap = Default::default();
    session.launch.selections = Default::default();
    session.launch.scope = None;
    session.launch.model = None;
    session.launch.variant = None;
    session.registrations.clear();
    session.compaction = None;
    session.host_model = None;
    session.baseline.items.clear();
    session.baseline.absent_items.clear();
    session.baseline.tool_names.clear();
    session.baseline.user_commands.clear();
    session.baseline.effective = None;
    session.baseline.pending = None;
    session.baseline.rungs = None;
    session.baseline.session_capabilities.clear();
    session.ended_reason = Some(reason.into());
    session.senders = Default::default();
    session.frozen = Default::default();
    *session.change = Default::default();
    tx.put_session(session, now)?;
    let mut sends: Vec<SendRecord> = tx.sends()?;
    for send in &mut sends {
        send.prompt = None;
        if let Some(ordered) = &mut send.ordered {
            ordered.dedupe_key = None;
            ordered.tool_result = None;
        }
        tx.put_send(&send.send_id.clone(), send)?;
    }
    // The tombstone comes after the scrubbed sends are written: once any session has
    // retired, triggers refuse every write to a tombstoned lineage's rows, sends
    // included, so a tombstone written first aborted every expiry after the first.
    tx.tombstone(&session.lineage, expired_at)?;
    tx.erase_content()?;
    tx.erase_delivery_content(session.host.as_ref().map(|host| host.id.0.as_str()))?;
    if let Some(host) = &session.host {
        tx.erase_held_inbox(&host.id.0)?;
    }
    tx.start_cleanup(
        &session.lineage,
        session.host.as_ref().map(|host| host.native_id.0.as_str()),
    )?;
    if host_deleted {
        tx.cleanup_done(&session.lineage, "host")?;
    }
    tx.reclaim_retired_parts()?;
    Ok(())
}

/// Replay one journaled retirement onto `tx`'s database: the same [`retire_lifetime`]
/// the live path ran, against the session record this copy holds.
///
/// - A copy without the runner's tables, or without this session, holds nothing of it.
/// - A copy whose session record already started its cleanup has had this erase (the
///   live store at adoption, or a copy restored twice), so nothing is written again.
/// - A copy holding an older lineage of the session is retired as it stands: the live
///   erase deleted every lineage's rows, since the content tables are keyed by session.
///   The journaled lineage gets its tombstone as well, so it can never be written.
pub(crate) fn replay_removal(
    tx: &rusqlite::Transaction<'_>,
    ids: &[String],
    at_ms: u64,
) -> rusqlite::Result<()> {
    let malformed = || {
        rusqlite::Error::ToSqlConversionFailure(
            format!("runner session removal ids {ids:?} are not [session_ref, lineage, expired_at, reason]").into(),
        )
    };
    let [session_ref, lineage, expired_at, reason] = ids else {
        return Err(malformed());
    };
    let expired_at: u64 = expired_at.parse().map_err(|_| malformed())?;
    let exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_session')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(());
    }
    let mut handle = store::Tx::detached(tx, session_ref);
    let Some(mut session) = handle.session::<SessionRecord>()? else {
        return Ok(());
    };
    if handle.cleanup_started(&session.lineage)? {
        return Ok(());
    }
    retire_lifetime(&mut handle, &mut session, expired_at, reason, at_ms)?;
    if session.lineage != *lineage {
        handle.tombstone(lineage, expired_at)?;
    }
    Ok(())
}

/// One journal record per lifetime retired before the store kept a removals journal:
/// each tombstone, with the reason its session record gives when it is still that
/// lineage's record, `expired` otherwise.
pub(crate) fn backfill_removals(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<Vec<(String, Vec<String>)>> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_tombstone')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(Vec::new());
    }
    let sessions: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='harness_runner_session')",
        [],
        |r| r.get(0),
    )?;
    let query = if sessions {
        "SELECT t.session_ref, t.lineage, t.expired_at,
                CASE WHEN json_extract(s.record,'$.lineage') = t.lineage
                     AND json_extract(s.record,'$.ended_reason') = 'deleted'
                     THEN 'deleted' ELSE 'expired' END
         FROM harness_runner_tombstone t
         LEFT JOIN harness_runner_session s ON s.session_ref = t.session_ref
         ORDER BY t.expired_at, t.session_ref, t.lineage"
    } else {
        "SELECT session_ref, lineage, expired_at, 'expired' FROM harness_runner_tombstone
         ORDER BY expired_at, session_ref, lineage"
    };
    let mut statement = conn.prepare(query)?;
    let rows = statement.query_map([], |r| {
        let session_ref: String = r.get(0)?;
        let lineage: String = r.get(1)?;
        let expired_at: i64 = r.get(2)?;
        let reason: String = r.get(3)?;
        Ok(removal_ids(
            &session_ref,
            &lineage,
            expired_at.max(0) as u64,
            &reason,
        ))
    })?;
    rows.map(|ids| ids.map(|ids| (crate::removals::RUNNER_SESSION.to_owned(), ids)))
        .collect()
}
