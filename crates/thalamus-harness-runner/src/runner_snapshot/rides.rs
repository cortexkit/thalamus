use super::*;
use crate::runner::{SendRecord, SendState};
use std::collections::HashSet;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    send_id: String,
    // Keep the stored JSON, including fields not used for request replay. Reader
    // notices use it to identify the sender and whom they were speaking for.
    record: String,
}

pub(super) fn collect(
    tx: &Transaction<'_>,
    reference: &str,
    session: &Value,
) -> Result<Vec<Record>, Error> {
    let lineage = session["lineage"].as_str().unwrap_or_default();
    // Rides that land at the same time replay in acceptance order.
    let mut query = tx.prepare(
        "SELECT send_id,record FROM harness_runner_send INDEXED BY harness_runner_landing_mid
          WHERE session_ref=?1 AND json_extract(record,'$.lineage')=?2
            AND json_extract(record,'$.state')='accepted'
            AND json_extract(record,'$.ordered.tool_result') IS NOT NULL ORDER BY seq",
    )?;
    let records = query.query_map(params![reference, lineage], |row| {
        Ok(Record {
            send_id: row.get(0)?,
            record: row.get(1)?,
        })
    })?;
    Ok(records.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn validate(
    snapshot: &Snapshot,
    lineage: &str,
    has_carrier: impl Fn(&str) -> bool,
) -> Result<(), Error> {
    let mut ids = HashSet::new();
    for ride in &snapshot.landed_rides {
        let send: SendRecord = serde_json::from_str(&ride.record)
            .map_err(|_| invalid("landed ride has an invalid send record"))?;
        if send.send_id.is_empty()
            || send.send_id != ride.send_id
            || !ids.insert(&ride.send_id)
            || send.lineage != lineage
            || send.state != SendState::Accepted
            || !send
                .delivered
                .is_some_and(|delivery| delivery.is_delivered())
            || send.reconcile_deadline_ms.is_some()
        {
            return Err(invalid(
                "landed ride is not a settled send on the moved lineage",
            ));
        }
        let landing = send
            .ordered
            .and_then(|order| order.tool_result)
            .ok_or_else(|| invalid("landed ride has no tool result"))?;
        if !has_carrier(&landing.mid) {
            return Err(validate::dangling("landed_rides", landing.mid));
        }
    }
    Ok(())
}

pub(super) fn restore(tx: &Transaction<'_>, snapshot: &Snapshot) -> Result<(), Error> {
    if snapshot.landed_rides.is_empty() {
        return Ok(());
    }
    // These records already landed on the source. Restore their ordering and
    // receipts in the runner, without handing any delivery to the new host.
    let mut insert = tx.prepare(
        "INSERT INTO harness_runner_send(session_ref,send_id,seq,record) VALUES (?1,?2,?3,?4)",
    )?;
    for (index, ride) in snapshot.landed_rides.iter().enumerate() {
        let seq = i64::try_from(index + 1).map_err(|_| invalid("too many landed rides"))?;
        insert.execute(params![
            snapshot.session_ref,
            ride.send_id,
            seq,
            ride.record
        ])?;
    }
    Ok(())
}
