//! Nothing of a store that came back from the backup runs a second time.
//!
//! The computer that the backup is from went on after the copy was taken: it may have sent
//! what waited in line, finished what ran and called what was to be called. So the first start
//! after a restore from the backup ends all of that, before anything is served or recovered,
//! and leaves the rest to the person. It makes no difference whether the backup is from this
//! computer or from another one: it is older than what its computer did either way.
//!
//! This is only for an explicit restore from the backup. After a power loss, and after a
//! rollback copy was put back, the store is this computer's own from a moment ago, and what
//! waits in it is right.
//!
//! What ends, and how its owner reads it:
//! - a message in line or under way: delivered `unknown`, never sent. Its words stay in the
//!   send's record. One whose receipt says that it landed is delivered.
//! - a run: `interrupted`, or `cancelled` if somebody had asked for that or if it waited for a
//!   spending limit. None is resumed.
//! - a call to a tool: its outcome is unknown, and it isn't sent again, also if its tool only
//!   reads. A result that its provider still owes would come as a notice, which can start a
//!   turn, so none is waited for.
//! - a person's command: its outcome is unknown.
//! - a side question that was being asked: not asked again.

use super::send::delivered_for;
use super::{restart, store, user_commands, Delivered, Error, RunRecord, SendRecord};
use crate::sqlite_integer::sql_i64;
use cortexkit_role_llm_runner::run::{interrupt_reasons::RUNNER_CRASH, states};
use cortexkit_role_llm_runner::send::delivered_as;
use cortexkit_store::SqliteStore;
use rusqlite::{params, Connection, Transaction};
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{LedgerRefusal, ReceiptState, Timestamp},
    Ledger, LedgerError,
};

#[cfg(test)]
mod tests;

/// Replace the record of what came back, after ending open work and before serving.
/// If the restore marker survives a stop, the next start can replace the same rows again.
pub fn record_restored_sessions(db: &SqliteStore) -> Result<(), Error> {
    record_restored_sessions_except(db, &BTreeSet::new())
}

pub fn record_restored_sessions_except(
    db: &SqliteStore,
    kept: &BTreeSet<String>,
) -> Result<(), Error> {
    let kept = serde_json::to_string(kept)?;
    db.with_conn_fenced(|tx| -> rusqlite::Result<()> {
        tx.execute("DELETE FROM harness_runner_restored_session", [])?;
        tx.execute(
            "INSERT INTO harness_runner_restored_session(session_ref,last_activity)
             SELECT s.session_ref,json_extract(s.record,'$.last_activity')
               FROM harness_runner_session s
              WHERE NOT EXISTS (SELECT 1 FROM runner_retention r
                                WHERE r.session=s.session_ref AND r.retired=1)
                AND s.session_ref NOT IN (SELECT value FROM json_each(?1))",
            [&kept],
        )?;
        forget_local_folders(tx, None)?;
        Ok(())
    })?;
    Ok(())
}

/// A restored chat or a returning one needs a fresh local scope. Preserve the
/// fact that it needs a folder, never authority to use the previous path. A
/// retained local chat is not in the set of restored sessions.
pub(crate) fn forget_local_folders(
    tx: &Transaction<'_>,
    returning: Option<&str>,
) -> rusqlite::Result<()> {
    let rows = if returning.is_some() {
        "session_ref=?1"
    } else {
        "session_ref IN (SELECT session_ref FROM harness_runner_restored_session)"
    };
    tx.execute(
        &format!(
            "UPDATE harness_runner_session SET record=CASE
            WHEN json_extract(record,'$.live_folder.workdir') IS NOT NULL
              OR json_extract(record,'$.live_folder.needs_folder')
            THEN json_set(json_remove(record,'$.live_folder.workdir'),
                          '$.live_folder.needs_folder',json('true'),
                          '$.live_folder.detached',json('true'))
            ELSE json_set(record,'$.live_folder.detached',json('true')) END
         WHERE {rows} AND json_type(record,'$.live_folder')='object'"
        ),
        rusqlite::params_from_iter(returning),
    )?;
    Ok(())
}

pub(super) fn unchanged(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_restored_session r
         JOIN harness_runner_session s USING(session_ref)
         WHERE r.session_ref=?1 AND r.last_activity=json_extract(s.record,'$.last_activity')
           AND json_extract(s.record,'$.released') IS NULL
           AND json_extract(s.record,'$.expired_at') IS NULL
           AND NOT EXISTS (SELECT 1 FROM runner_retention t
                           WHERE t.session=s.session_ref AND t.retired=1))",
        params![reference],
        |row| row.get(0),
    )
}

pub(super) fn listed(conn: &Connection, reference: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_restored_session WHERE session_ref=?1)",
        [reference],
        |row| row.get(0),
    )
}

pub(super) fn forget(conn: &Connection, reference: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM harness_runner_restored_session WHERE session_ref=?1",
        [reference],
    )?;
    Ok(())
}

/// The sessions with something to end. Each part reads an index that holds only what hasn't
/// ended, so no chat is read that has nothing. A retired session has no such work, and its
/// rows refuse every write.
const WITH_OPEN_WORK: &str = "
    SELECT session_ref FROM (
        SELECT session_ref FROM harness_runner_run INDEXED BY harness_runner_live_run
         WHERE json_extract(summary,'$.state') IN ('active','pending')
        UNION SELECT session_ref FROM harness_runner_send INDEXED BY harness_runner_live_send
         WHERE json_extract(record,'$.state')='accepted'
           AND (COALESCE(json_extract(record,'$.delivered.as'),'pending')='pending'
                OR json_extract(record,'$.reconcile_deadline_ms') IS NOT NULL)
        UNION SELECT session_ref FROM harness_runner_tool_call INDEXED BY harness_runner_tool_call_open
         WHERE state IN ('dispatched','held')
        UNION SELECT session_ref FROM harness_runner_yielded_call INDEXED BY harness_runner_yielded_call_waiting
         WHERE noticed_at IS NULL
        UNION SELECT session_ref FROM harness_runner_user_command INDEXED BY harness_runner_command_due
         WHERE invocation_id<>'' AND terminal_ms IS NULL
        UNION SELECT f.session_ref FROM harness_runner_fork_ask a JOIN harness_runner_fork f USING(fork_id)
         WHERE json_type(a.record,'$.flight')='object'
    ) WHERE NOT EXISTS(SELECT 1 FROM runner_retention WHERE session=session_ref AND retired=1)
      AND session_ref NOT IN (SELECT value FROM json_each(?1))
    ORDER BY session_ref";

/// End everything that `db`, a store placed from the backup, still has open. The caller holds
/// the store's lease and serves nothing yet. A stop in between leaves the sessions that are
/// done and those that aren't, so the next call goes on. Answers how many sessions had work.
pub fn end_open_work(db: &SqliteStore, now: u64) -> Result<usize, Error> {
    end_open_work_except(db, now, &BTreeSet::new())
}

/// A coordinator outside this store cannot resume the backup's unfinished moves.
pub fn end_open_moves_except(
    db: &SqliteStore,
    data: &Path,
    now: u64,
    kept: &BTreeSet<String>,
) -> Result<(), Error> {
    crate::agent_data::restored::end(db, data, now, kept)
}

pub fn end_open_work_except(
    db: &SqliteStore,
    now: u64,
    kept: &BTreeSet<String>,
) -> Result<usize, Error> {
    let kept = serde_json::to_string(kept)?;
    // The computer that the copy is from has long told these: another "the turn has ended" now
    // would start somebody's automation again. The ends that follow here are told as new ones.
    db.with_conn_fenced(|tx| {
        let told = "UPDATE harness_event_body SET published_at=?1 WHERE published_at IS NULL
                    AND session_ref NOT IN (SELECT value FROM json_each(?2))";
        tx.execute(told, params![sql_i64(now)?, kept])
    })?;
    let sessions = db.with_read(|conn| with_open_work(conn, &kept))?;
    for session in &sessions {
        // A session that a move froze when the copy was taken goes on if the move is given
        // up, so its work ends too, although its fences refuse every other write.
        db.with_conn_fenced(|tx| {
            crate::agent_data::fences::lifted(tx, || end_in(tx, session, now))
        })?;
    }
    if !sessions.is_empty() {
        tracing::info!(target: "runner", sessions = sessions.len(),
            "the store came from the backup; what waited or ran in it was ended");
    }
    Ok(sessions.len())
}

fn with_open_work(conn: &Connection, kept: &str) -> rusqlite::Result<Vec<String>> {
    conn.prepare(WITH_OPEN_WORK)?
        .query_map([kept], |row| row.get(0))?
        .collect()
}

fn end_in(tx: &Transaction<'_>, session: &str, now: u64) -> rusqlite::Result<()> {
    let mut tx = store::Tx::detached(tx, session);
    for call in tx.open_tool_call_records()? {
        tx.tool_call_unknown(&call.call_key, &call.incarnation, call.dispatches, now)?;
    }
    tx.drop_late_notices(now)?;
    tx.end_fork_flights()?;
    for mut command in tx.open_user_commands::<user_commands::Invocation>()? {
        command.came_from_backup(now);
        tx.put_user_command(&command)?;
    }
    let (sends, runs) = tx.unsettled_ids()?;
    for id in &sends {
        end_send(&mut tx, id, now)?;
    }
    for id in &runs {
        let Some(mut run) = tx.run::<RunRecord>(id)? else {
            continue;
        };
        run.held_calls.clear();
        let (state, reason) = if run.cancel_requested || run.is_spend_paused() {
            (states::CANCELLED, None)
        } else {
            (states::INTERRUPTED, Some(RUNNER_CRASH))
        };
        restart::end(&mut tx, &mut run, now, state, reason)?;
    }
    tx.finish_detached()
}

fn end_send(tx: &mut store::Tx<'_>, id: &str, now: u64) -> rusqlite::Result<()> {
    let Some(mut send) = tx.send::<SendRecord>(id)? else {
        return Ok(());
    };
    let receipt = match send.delivery_id.as_str() {
        "" => None,
        delivery => settled_receipt(tx, delivery, now)?,
    };
    send.reconcile_deadline_ms = None;
    if send
        .delivered
        .as_ref()
        .is_none_or(|old| old.r#as == delivered_as::PENDING)
    {
        let starts_run = tx
            .run_state::<RunRecord>(&send.run_id)?
            .is_some_and(|run| run.send_id == send.send_id);
        // A steer that is in the chat may still not have reached the model.
        let landed = receipt
            .filter(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }))
            .filter(|_| starts_run || send.ordered.is_none());
        let delivered = landed
            .and_then(|receipt| {
                let message = receipt
                    .host_metadata
                    .as_ref()
                    .map(|ids| ids.message_id.0.as_str());
                delivered_for(&send, starts_run, &receipt.state, message)
            })
            .unwrap_or_else(|| Delivered::new(delivered_as::UNKNOWN));
        let mut event =
            json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as});
        if let Some(of) = &delivered.r#ref {
            event["ref"] = json!(of);
        }
        tx.event(event);
        send.delivered = Some(delivered);
    }
    tx.put_send(id, &send)
}

/// The receipt of `delivery`, with its outcome unknown unless it is known.
fn settled_receipt(
    tx: &store::Tx<'_>,
    delivery: &str,
    now: u64,
) -> rusqlite::Result<Option<thalamus_harness::ledger::Receipt>> {
    let id = DeliveryId(delivery.to_owned());
    let found = tx.delivery_receipt(delivery)?;
    let steps: &[ReceiptState] = match found.as_ref().map(|receipt| &receipt.state) {
        // The ledger lets nothing become unknown that wasn't handed over. This copy knows of
        // no hand-over, but its computer may have made it since.
        Some(ReceiptState::Accepted) => &[ReceiptState::HandedToHost, ReceiptState::OutcomeUnknown],
        Some(ReceiptState::HandedToHost) => &[ReceiptState::OutcomeUnknown],
        _ => return Ok(found),
    };
    let mut receipt = found;
    for step in steps {
        match Ledger::transition_before_open(tx.tx, &id, step.clone(), Timestamp(now)) {
            Ok(changed) => receipt = Some(changed),
            // A move that an older build began holds the receipt. Its send ends all the same,
            // and nothing else hands it over.
            Err(LedgerError::Refused(LedgerRefusal::SessionMoving { .. })) => break,
            Err(error) => return Err(rusqlite::Error::ToSqlConversionFailure(Box::new(error))),
        }
    }
    Ok(receipt)
}
