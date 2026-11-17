//! Transactional send-status notices. The outbox is shared with routing facts, but
//! sequence numbers live separately so pruning acknowledged notices cannot reuse an id.
use super::{send, store::Tx, RunRecord, SendRecord, SendState, SessionRecord};
use crate::session_events::Notice;
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::json;
use sha2::{Digest, Sha256};
use thalamus_harness::ledger::{Receipt, ReceiptState};

pub(crate) const NAMESPACE: &str = "runner_send_events";
pub(crate) const VERSION: u32 = 1;
const MIGRATIONS: &[Migration] = &[Migration {
    version: VERSION,
    statements: "CREATE TABLE harness_send_notice_position (
        session_ref TEXT NOT NULL, send_id TEXT NOT NULL,
        seq INTEGER NOT NULL, projection TEXT NOT NULL,
        PRIMARY KEY(session_ref,send_id));
    CREATE INDEX harness_send_notice_run ON harness_runner_send(session_ref,json_extract(record,'$.run_id'));
    CREATE INDEX harness_send_notice_delivery ON harness_runner_send(json_extract(record,'$.delivery_id'));",
}];

/// Only these senders have bus readers. Each stream has the routing fact outbox's
/// independent bound and oldest-pending drop rule, even while no bus is attached.
pub(crate) const READERS: [(&str, &str); 2] = [
    ("occipital", "send_state.occipital"),
    ("aft", "send_state.aft"),
];

pub(crate) fn sender(kind: &str) -> Option<&'static str> {
    READERS
        .iter()
        .find(|(_, name)| *name == kind)
        .map(|(sender, _)| *sender)
}

pub(crate) fn enable(store: &SqliteStore) -> Result<(), crate::Error> {
    crate::fact_events::enable(store)?;
    if store.migrate(NAMESPACE, MIGRATIONS)?.store_ahead() {
        return Err("send notice schema ahead".into());
    }
    Ok(())
}

fn encode(value: &impl serde::Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

fn wire_id(send: &SendRecord) -> String {
    serde_json::from_str::<[String; 2]>(&send.send_id)
        .ok()
        .filter(|[sender, _]| Some(sender.as_str()) == send.sender.as_deref())
        .map(|[_, id]| id)
        .unwrap_or_else(|| send.send_id.clone())
}

pub(super) fn record(tx: &Tx<'_>, id: &str) -> rusqlite::Result<()> {
    let sender: Option<String> = tx.tx.query_row("SELECT json_extract(record,'$.sender') FROM harness_runner_send WHERE session_ref=?1 AND send_id=?2",
        params![tx.session_ref,id], |r| r.get(0)).optional()?.flatten();
    let Some((_, kind)) = READERS
        .iter()
        .find(|(reader, _)| Some(*reader) == sender.as_deref())
    else {
        return Ok(());
    };
    let Some(send) = tx.send::<SendRecord>(id)? else {
        return Ok(());
    };
    // Retirement erases sequence positions but keeps scrubbed send identities. A
    // late receipt for that lineage must not recreate a position starting at one.
    let retired: bool = tx.tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2)",
        params![tx.session_ref, send.lineage],
        |r| r.get(0),
    )?;
    if retired {
        return Ok(());
    }
    let Some(session) = tx.session::<SessionRecord>()? else {
        return Ok(());
    };
    let run: Option<RunRecord> = tx.run(&send.run_id)?;
    let receipt = tx.delivery_receipt(&send.delivery_id)?;
    let handed = receipt.as_ref().is_some_and(|r| {
        matches!(
            r.state,
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown | ReceiptState::Landed { .. }
        )
    });
    // Retraction has no status reply: its notice lets other readers discover the refusal.
    let reply = if send.state == SendState::Retracted {
        json!({"state":"retracted"})
    } else {
        send::reply_for(&session, &send, run.as_ref(), handed)
    };
    // The ledger can change before the runner reconciles delivery into send status.
    // These are useful wakeups too, without changing when send_status exposes delivery.
    let receipt_state = receipt
        .as_ref()
        .filter(|_| send.state != SendState::Retracted)
        .map(|r| &r.state);
    let projection = format!(
        "{:x}",
        Sha256::digest(encode(&(&reply, receipt_state))?.as_bytes())
    );
    let previous: Option<(u64, String)> = tx.tx.query_row(
        "SELECT seq,projection FROM harness_send_notice_position WHERE session_ref=?1 AND send_id=?2",
        params![tx.session_ref, id], |r| Ok((r.get(0)?,r.get(1)?)),
    ).optional()?;
    if previous.as_ref().is_some_and(|(_, old)| old == &projection) {
        return Ok(());
    }
    let seq = previous.map_or(1, |(seq, _)| seq + 1);
    tx.tx.execute("INSERT INTO harness_send_notice_position(session_ref,send_id,seq,projection) VALUES (?1,?2,?3,?4)
        ON CONFLICT(session_ref,send_id) DO UPDATE SET seq=excluded.seq,projection=excluded.projection",
        params![tx.session_ref,id,seq,projection])?;
    let wire_id = wire_id(&send);
    let body = json!({"v":1,"session_ref":tx.session_ref,"send_id":wire_id,"seq":seq,"state":reply["state"]});
    crate::fact_events::queue(
        tx.tx,
        &Notice::fact(
            kind,
            format!("{}:{wire_id}:{seq}", tx.session_ref),
            encode(&body)?,
        ),
    )
}

pub(crate) fn receipt_changed(tx: &Transaction<'_>, receipt: &Receipt) -> rusqlite::Result<()> {
    let sends = tx
        .prepare(
            "SELECT session_ref,send_id FROM harness_runner_send
        WHERE json_extract(record,'$.delivery_id')=?1",
        )?
        .query_map([&receipt.request.delivery_id.0], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (session, id) in sends {
        record(&Tx::detached(tx, &session), &id)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
