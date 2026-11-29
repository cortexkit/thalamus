//! Adapter event ids outlive their SQLite checkpoints in event-bus consumers.

use rusqlite::{params, Connection, Transaction};
use thalamus_high_water::{Family, Scrub, Unbounded};

/// Version-one snapshots omit tag and adapter counters. Keep the marker until a
/// snapshot carrying those counters can explicitly replace it, including on return
/// visits to a destination that still has older local rows for the same session.
pub const MOVED: &str = "agent-move-v1";
pub const MOVED_REFERENCE: &str = "agent-move-ref-v1";

pub fn mark_moved_reference(tx: &Connection, reference: &str) -> rusqlite::Result<()> {
    if exists(tx, "high_water_affected")? {
        tx.execute("INSERT INTO high_water_affected(owner,subject,generation) VALUES (?1,?2,0) ON CONFLICT(owner,subject) DO NOTHING", params![MOVED_REFERENCE,reference])?;
    }
    Ok(())
}

pub fn is_moved_reference(tx: &Connection, reference: &str) -> rusqlite::Result<bool> {
    if !exists(tx, "high_water_affected")? {
        return Ok(false);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM high_water_affected WHERE owner=?1 AND subject=?2)",
        params![MOVED_REFERENCE, reference],
        |r| r.get(0),
    )
}

pub fn mark_moved(tx: &Connection, session: &str) -> rusqlite::Result<()> {
    if exists(tx, "high_water_affected")? {
        tx.execute("INSERT INTO high_water_affected(owner,subject,generation) VALUES (?1,?2,0) ON CONFLICT(owner,subject) DO NOTHING", params![MOVED,session])?;
    }
    Ok(())
}

pub fn is_moved(tx: &Connection, session: &str) -> rusqlite::Result<bool> {
    if !exists(tx, "high_water_affected")? {
        return Ok(false);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM high_water_affected WHERE owner=?1 AND subject=?2)",
        params![MOVED, session],
        |r| r.get(0),
    )
}

pub const SESSION_EVENT: Family = Family {
    name: "session_event",
    block: 4_096,
    unbounded: Unbounded::WallClock,
};
// Older builds still have callback rows in this table. The current ledger neither
// appends nor drains them, but a restore must not lower their AUTOINCREMENT floor.
pub const RECEIPT_OUTBOX: Family = Family {
    name: "receipt_outbox",
    block: 1_024,
    unbounded: Unbounded::WallClock,
};

pub fn exists(tx: &Connection, table: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [table],
        |r| r.get(0),
    )
}

pub fn repair(tx: &Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    let mut highest = 0;
    if exists(tx, "harness_adapter_checkpoint")? {
        let mut q = tx.prepare("SELECT adapter,session,checkpoint FROM harness_adapter_checkpoint WHERE json_type(checkpoint,'$.sequence')='integer'")?;
        let rows = q
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (adapter, session, raw) in rows {
            let mut value: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
            let old = value["sequence"]
                .as_u64()
                .ok_or(rusqlite::Error::InvalidQuery)?;
            highest = highest.max(old);
            value["sequence"] = scrub.raise(SESSION_EVENT.name).apply(old).into();
            tx.execute("UPDATE harness_adapter_checkpoint SET checkpoint=?3 WHERE adapter=?1 AND session=?2", params![adapter,session,value.to_string()])?;
        }
    }
    scrub.lift_floor(tx, SESSION_EVENT.name, highest)?;
    if exists(tx, "sqlite_sequence")? {
        let as_integer =
            |n| i64::try_from(n).map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)));
        let bounds = match scrub.raise(RECEIPT_OUTBOX.name) {
            thalamus_high_water::Raise::By(n) => [0, as_integer(n)?],
            thalamus_high_water::Raise::AtLeast(n) => [as_integer(n)?, 0],
        };
        tx.execute("UPDATE sqlite_sequence SET seq=CASE WHEN ?1=0 THEN seq+?2 ELSE MAX(seq,?1) END WHERE name='harness_outbox'", bounds)?;
    }
    scrub.lift_floor(tx, RECEIPT_OUTBOX.name, 0)?;
    Ok(())
}
