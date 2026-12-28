//! Transactional send-status notices. The outbox is shared with routing facts, but
//! session sequence numbers live separately so pruning acknowledged notices cannot reuse an id.
use super::{send, store::Tx, Baseline, RunRecord, SendRecord, SendState};
use crate::session_events::Notice;
use crate::sqlite_integer::read_u64;
use rusqlite::{params, OptionalExtension, Transaction};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use thalamus_harness::ledger::{Receipt, ReceiptState};

pub(crate) fn sender(kind: &str) -> Option<&str> {
    kind.strip_prefix("send_state.").filter(|s| !s.is_empty())
}

fn encode(value: &impl serde::Serialize) -> rusqlite::Result<String> {
    serde_json::to_string(value).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))
}

pub(super) fn wire_id(send: &SendRecord) -> String {
    serde_json::from_str::<[String; 2]>(&send.send_id)
        .ok()
        .filter(|[sender, _]| Some(sender.as_str()) == send.sender.as_deref())
        .map(|[_, id]| id)
        .unwrap_or_else(|| send.send_id.clone())
}

/// What every send of one session reads alike to build its notice: the session's harness
/// and baseline, and each send's run header, each read once for a whole batch. A notice
/// uses neither the whole session record nor the run's calls and steer membership.
#[derive(Default)]
struct Shared {
    session: Option<Option<NoticeSession>>,
    runs: HashMap<String, Option<RunRecord>>,
}

/// The members of a session record a send's notice reads ([`send::reply_for`]).
#[derive(serde::Deserialize)]
struct NoticeSession {
    harness: String,
    baseline: Baseline,
    hold: Option<super::hold::State>,
}

/// Record the notices of `ids`, sends of the transaction's session, in that order.
pub(super) fn record_all<'i>(
    tx: &Tx<'_>,
    ids: impl IntoIterator<Item = &'i str>,
) -> rusqlite::Result<()> {
    let mut shared = Shared::default();
    for id in ids {
        record(tx, id, &mut shared)?;
    }
    Ok(())
}

fn record(tx: &Tx<'_>, id: &str, shared: &mut Shared) -> rusqlite::Result<()> {
    // Intake stores a sender only for module principals (`reserved:<module>`).
    // A plan's `person: true` describes who speaks, not who sends: a module
    // relaying the person's words still needs its notices.
    let Some((sender, send)) = tx.send_for_notice(id)? else {
        return Ok(());
    };
    let kind = format!("send_state.{sender}");
    // Retirement erases sequence positions but keeps scrubbed send identities. A
    // late receipt for that lineage must not recreate a position starting at one.
    // An undo leaves earlier sends on the lineage it replaced, which has no tombstone of
    // its own, so a retired session gets no notice for any of its sends. Writing one would
    // hit the retired session's write fence and roll the whole erase back.
    let retired: bool = tx.tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM harness_runner_tombstone WHERE session_ref=?1 AND lineage=?2)
             OR EXISTS(SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1)",
    )?.query_row(
        params![tx.session_ref, send.lineage],
        |r| r.get(0),
    )?;
    if retired {
        return Ok(());
    }
    if shared.session.is_none() {
        shared.session =
            Some(tx.session_projection::<NoticeSession>(&["$.harness", "$.baseline", "$.hold"])?);
    }
    let Some(Some(session)) = &shared.session else {
        return Ok(());
    };
    if !shared.runs.contains_key(&send.run_id) {
        let run = tx.run_state(&send.run_id)?;
        shared.runs.insert(send.run_id.clone(), run);
    }
    let run = shared.runs[&send.run_id].as_ref();
    let receipt = tx.delivery_receipt(&send.delivery_id)?;
    let handed = receipt.as_ref().is_some_and(|r| {
        matches!(
            r.state,
            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown | ReceiptState::Landed { .. }
        )
    });
    // Retraction has no status reply: its notice lets other readers discover the refusal.
    let mut reply = if send.state == SendState::Retracted {
        json!({"state":"retracted"})
    } else {
        send::reply::project(&session.harness, &session.baseline, &send, run, handed)
    };
    if let Some(hold) = session.hold.as_ref().filter(|hold| hold.on) {
        if !handed
            && reply["state"] == "pending"
            && send
                .send_awaits
                .as_deref()
                .is_some_and(super::plan_wait::is_account_wait)
        {
            reply["send_awaits"] = json!(hold.awaits(send.accepted_at));
        }
    }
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
    let previous: Option<String> = tx.tx.prepare_cached(
        "SELECT projection FROM harness_send_notice_position WHERE session_ref=?1 AND send_id=?2",
    )?.query_row(
        params![tx.session_ref, id], |r| r.get(0),
    ).optional()?;
    if previous.as_ref() == Some(&projection) {
        return Ok(());
    }
    // A session's sends share one clock, including receipt-only changes. It survives
    // outbox pruning and session moves to another runner; retirement removes it
    // only after tombstoning the lineage.
    let seq: u64 = tx
        .tx
        .prepare_cached(
            "INSERT INTO harness_send_notice_sequence(session_ref,seq) VALUES (?1,1)
         ON CONFLICT(session_ref) DO UPDATE SET seq=seq+1 RETURNING seq",
        )?
        .query_row([tx.session_ref], |r| read_u64(r, 0))?;
    tx.tx.prepare_cached(
        "INSERT INTO harness_send_notice_position(session_ref,send_id,projection) VALUES (?1,?2,?3)
        ON CONFLICT(session_ref,send_id) DO UPDATE SET projection=excluded.projection",
    )?.execute(
        params![tx.session_ref, id, projection],
    )?;
    let wire_id = wire_id(&send);
    let body = json!({"v":1,"session_ref":tx.session_ref,"send_id":wire_id,"seq":seq,"state":reply["state"]});
    // This fixed ASCII-keyed object contains only strings and integers, so sorted
    // serde_json object keys and compact encoding give the JSON Canonicalization
    // Scheme (JCS) representation.
    let body = encode(&body)?;
    if body.len() >= 512 {
        return crate::fact_events::skipped(tx.tx, &kind, "body_too_large");
    }
    crate::fact_events::queue(
        tx.tx,
        // Two modules may use one send id in a session, so the id names the sender, too.
        &Notice::fact(
            &kind,
            format!("{sender}:{}:{wire_id}:{seq}", tx.session_ref),
            body,
        ),
    )
}

/// Send IDs to recheck after rides are appended without rewriting the active run.
pub(super) fn ride_notice_repairs(tx: &Tx<'_>, run_id: &str) -> rusqlite::Result<Vec<String>> {
    // Send and run writes already track their projections, but a session baseline
    // can change independently of its first send, pending replies read the harness,
    // and ledger admission can insert a receipt without the transition observer.
    // Recheck those sends even if a position exists. For the others an unchanged
    // active run needs only the historical repair of missing positions.
    tx.tx
        .prepare_cached(
            "SELECT s.send_id FROM harness_runner_send s
             WHERE s.session_ref=?1 AND json_extract(s.record,'$.run_id')=?2
               AND json_extract(s.record,'$.sender') IS NOT NULL
               AND (json_extract(s.record,'$.first')=1
                    OR (json_type(s.record,'$.ordered')='object'
                        AND json_extract(s.record,'$.delivery') IN ('','steer')
                        AND COALESCE(json_extract(s.record,'$.delivered.as'),'pending')='pending')
                    OR EXISTS(SELECT 1 FROM harness_delivery d
                              WHERE d.id=json_extract(s.record,'$.delivery_id'))
                    OR NOT EXISTS(SELECT 1 FROM harness_send_notice_position p
                                  WHERE p.session_ref=s.session_ref AND p.send_id=s.send_id))",
        )?
        .query_map(params![tx.session_ref, run_id], |r| r.get(0))?
        .collect()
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
    let mut by_session: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (session, id) in sends {
        by_session.entry(session).or_default().push(id);
    }
    for (session, ids) in &by_session {
        let tx = Tx::detached(tx, session);
        if receipt.state != ReceiptState::Accepted {
            for id in ids {
                tx.set_send_awaits(id, None)?;
            }
        }
        record_all(&tx, ids.iter().map(String::as_str))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
