//! Startup restore repair shared by the harness's adapters and runner surface.

use crate::sqlite_integer::{read_optional_u64, read_u64, sql_i64};
use cortexkit_store::SqliteStore;
use runner_state::{self as runner, LostSession, RunnerStateLost};
use rusqlite::{params, Transaction};
use std::{collections::BTreeSet, path::Path, sync::Arc};
use thalamus_harness::high_water::{exists, RECEIPT_OUTBOX, SESSION_EVENT};
use thalamus_high_water::{HighWater, Scrub, LINEAGES};

pub mod runner_state;

#[cfg(any(test, feature = "test-seams"))]
type Registered = (std::sync::Weak<SqliteStore>, std::sync::Weak<HighWater>);
#[cfg(any(test, feature = "test-seams"))]
static TEST_HANDLES: std::sync::Mutex<Vec<Registered>> = std::sync::Mutex::new(Vec::new());

/// Counts event batches, not public WAL positions. Subscriber history can change
/// without allocating a tag, notice, lineage or adapter-event number.
pub const EVENT_LOG: thalamus_high_water::Family = thalamus_high_water::Family {
    name: "runner_event_log",
    block: 4_096,
    unbounded: thalamus_high_water::Unbounded::WallClock,
};

pub(crate) fn next_batch_after(last: u64) -> rusqlite::Result<i64> {
    if last >= thalamus_high_water::MAX_EVENT_BATCH {
        return Err(rusqlite::Error::ToSqlConversionFailure(
            "turn event sequence exhausted".into(),
        ));
    }
    sql_i64(last + 1)
}

/// Render confirmations reserve a restore-safe sequence just like notices.
/// The session record survives window replacement; a scrub raises its sequence
/// above confirmations that a restored database may have forgotten.
pub const RENDERS: thalamus_high_water::Family = thalamus_high_water::Family {
    name: "runner_renders",
    block: 4_096,
    unbounded: thalamus_high_water::Unbounded::WallClock,
};

pub const FAMILIES: &[thalamus_high_water::Family] = &[
    runner::TAGS,
    runner::NOTICES,
    SESSION_EVENT,
    RECEIPT_OUTBOX,
    LINEAGES,
    EVENT_LOG,
    RENDERS,
];

pub fn start_top_up(handle: &Arc<HighWater>) {
    let weak = Arc::downgrade(handle);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            interval.tick().await;
            let Some(handle) = weak.upgrade() else {
                break;
            };
            let result = tokio::task::spawn_blocking(move || handle.top_up()).await;
            if !matches!(result, Ok(Ok(_))) {
                tracing::warn!(target: "high_water", reason="reservation_top_up_failed", "allocations will reserve synchronously");
            }
        }
    });
}

/// Whether `session`'s lifetime is retired: the same condition the retention fence
/// triggers on `harness_runner_event` refuse writes under.
fn retired(tx: &Transaction<'_>, session: &str) -> rusqlite::Result<bool> {
    if !exists(tx, "runner_retention")? {
        return Ok(false);
    }
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_retention WHERE session=?1 AND retired=1)",
        [session],
        |r| r.get(0),
    )
}

pub(crate) fn repair(tx: &Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    repair_preserving(tx, scrub, &BTreeSet::new())
}

fn repair_preserving(
    tx: &Transaction<'_>,
    scrub: &Scrub,
    kept: &BTreeSet<String>,
) -> rusqlite::Result<()> {
    // The repair raises every session's counters, a session frozen for a move included:
    // otherwise numbers handed out before the restore could be handed out again once it
    // thaws. The move's write fences would refuse that and fail the whole open, so they
    // are dropped for this transaction only and put back before it commits.
    crate::agent_data::fences::lifted(tx, || {
        repair_counters(tx, scrub, kept)?;
        // In the same transaction, so that a stop right after it can't lose the order.
        crate::agent_streams::bring_back::owe(tx)
    })
}

fn repair_counters(
    tx: &Transaction<'_>,
    scrub: &Scrub,
    kept: &BTreeSet<String>,
) -> rusqlite::Result<()> {
    runner::repair_preserving(tx, scrub, kept)?;
    let mut native = BTreeSet::new();
    for session in kept {
        let keys = tx.query_row(
            "SELECT json_extract(record,'$.session'), json_extract(record,'$.host.native_id'),
                    json_extract(record,'$.launch.native_id'), json_extract(record,'$.host.id')
             FROM harness_runner_session WHERE session_ref=?1",
            [session],
            |row| {
                Ok([
                    row.get::<_, Option<String>>(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                ])
            },
        );
        use rusqlite::OptionalExtension;
        if let Some(keys) = keys.optional()? {
            native.extend(keys.into_iter().flatten());
        }
    }
    thalamus_harness::high_water::repair_preserving(tx, scrub, &native)?;
    let mut highest = 0;
    let mut highest_render = 0;
    if exists(tx, "harness_runner_session")? {
        // Read counters only. Include chats we keep unchanged: a turn notice's
        // key contains the batch number but nothing to distinguish two restores.
        let mut q = tx.prepare(
            "SELECT session_ref,json_extract(record,'$.lineage_no'),
                    json_extract(record,'$.lineage_generation'),json_extract(record,'$.history_version'),
                    (SELECT COALESCE(MAX(wal_seq),0) FROM harness_runner_event AS e
                     WHERE e.session_ref=s.session_ref)
             FROM harness_runner_session AS s",
        )?;
        let rows = q
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    read_optional_u64(r, 1)?.unwrap_or(0),
                    read_optional_u64(r, 2)?.unwrap_or(0),
                    read_optional_u64(r, 3)?.unwrap_or(0),
                    read_u64(r, 4)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let highest_batch = rows.iter().map(|r| r.4).max().unwrap_or(0);
        let floor = scrub.lift_floor(tx, EVENT_LOG.name, highest_batch)?;
        for (session, lineage_no, lineage_generation, history_version, last_batch) in rows {
            let rendered: u64 = tx.query_row("SELECT COALESCE(json_extract(record,'$.render_seq'),0) FROM harness_runner_session WHERE session_ref=?1", [&session], |row| read_u64(row, 0))?;
            highest_render = highest_render.max(rendered);
            highest = highest
                .max(lineage_no)
                .max(lineage_generation)
                .max(history_version);
            if kept.contains(&session) {
                continue;
            }
            tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.render_seq',?2) WHERE session_ref=?1", params![session,sql_i64(scrub.raise(RENDERS.name).apply(rendered))?])?;
            tx.execute(
                "UPDATE harness_runner_session SET record=json_set(record,'$.lineage_no',?2,'$.lineage_generation',?3,'$.history_version',?4) WHERE session_ref=?1",
                params![session, sql_i64(scrub.raise(LINEAGES.name).apply(lineage_no))?,sql_i64(scrub.raise(LINEAGES.name).apply(lineage_generation))?,sql_i64(scrub.raise(LINEAGES.name).apply(history_version))?],
            )?;
            scrub.mark_affected(tx, runner::OWNER, &session)?;
            // A retired session has no event log left to tell, and its retention fence
            // refuses every new event row, so the restore notice would fail the whole
            // open. Every restore of a store holding a retired session reaches this,
            // including one whose removals journal retired a session during the open.
            if retired(tx, &session)? {
                continue;
            }
            let wal = next_batch_after(last_batch.max(floor))?;
            tx.execute(
                "INSERT INTO harness_runner_event VALUES (?1,?2,0,?3)",
                params![
                    session,
                    wal,
                    serde_json::json!({"event":"store_restored","generation":scrub.generation()})
                        .to_string()
                ],
            )?;
            // Opening reserves these repaired clocks before exposing any handle or
            // subscriber, so count this control batch in the scrub transaction too.
            tx.execute(
                "UPDATE high_water_clock SET value=value+1 WHERE family=?1",
                [EVENT_LOG.name],
            )?;
        }
    }
    scrub.lift_floor(tx, LINEAGES.name, highest)?;
    scrub.lift_floor(tx, RENDERS.name, highest_render)?;
    if exists(tx, "harness_compaction_state")? {
        let kept = serde_json::to_string(kept)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        tx.execute("DELETE FROM harness_compaction_state WHERE session NOT IN (SELECT value FROM json_each(?1))", [kept])?;
    }
    Ok(())
}

pub fn open(store: Arc<SqliteStore>, path: &Path) -> Result<Arc<HighWater>, crate::Error> {
    open_preserving(store, path, &BTreeSet::new())
}

pub fn open_preserving(
    store: Arc<SqliteStore>,
    path: &Path,
    kept: &BTreeSet<String>,
) -> Result<Arc<HighWater>, crate::Error> {
    #[cfg(any(test, feature = "test-seams"))]
    let registered = Arc::downgrade(&store);
    let handle = thalamus_high_water::check(
        &store,
        &thalamus_high_water::Config::new(crate::MODULE_ID, path, FAMILIES),
    )?
    .finish(store.clone(), |tx, scrub| {
        if kept.is_empty() {
            repair(tx, scrub)
        } else {
            repair_preserving(tx, scrub, kept)
        }
    })?;
    // Moves' fences last only as long as the store is open. An offline command that writes to
    // the store opens it here and never opens a runner, which sets them up too.
    store.with_conn_fenced(|tx| {
        if exists(tx, "runner_move_freeze")? {
            crate::agent_data::fences::restore(tx)?;
        }
        Ok(())
    })?;
    if handle.report().is_warning() {
        tracing::warn!(target: "high_water", path = %path.display(), report = ?handle.report(), "store high-water repaired or anomalous");
    }
    #[cfg(any(test, feature = "test-seams"))]
    {
        // Startup already opened this handle. Fixtures must share it rather than
        // create competing in-memory reservations for the same sidecar.
        let mut handles = TEST_HANDLES.lock().unwrap_or_else(|p| p.into_inner());
        handles.retain(|(s, h)| {
            s.strong_count() > 0 && h.strong_count() > 0 && !s.ptr_eq(&registered)
        });
        handles.push((registered, Arc::downgrade(&handle)));
    }
    Ok(handle)
}

pub struct Transition<'a>(pub &'a crate::runner::Runner);
impl RunnerStateLost for Transition<'_> {
    type Error = crate::Error;
    fn runner_state_lost(&mut self, lost: &LostSession) -> Result<runner_state::Lost, Self::Error> {
        self.0.restore_lost(lost)
    }
}

#[cfg(any(test, feature = "test-seams"))]
pub fn test_handle(store: &Arc<SqliteStore>) -> Arc<HighWater> {
    let mut handles = TEST_HANDLES.lock().unwrap_or_else(|p| p.into_inner());
    handles.retain(|(s, h)| s.strong_count() > 0 && h.strong_count() > 0);
    if let Some(h) = handles
        .iter()
        .find(|(s, _)| s.upgrade().is_some_and(|s| Arc::ptr_eq(&s, store)))
        .and_then(|(_, h)| h.upgrade())
    {
        return h;
    }
    let path: String = store
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let handle = thalamus_high_water::check(
        store,
        &thalamus_high_water::Config::new(crate::MODULE_ID, Path::new(&path), FAMILIES),
    )
    .unwrap()
    .finish(store.clone(), repair)
    .unwrap();
    handles.push((Arc::downgrade(store), Arc::downgrade(&handle)));
    handle
}

/// Open `store` again as the start after a power loss does: the last run stopped without a
/// clean stop, and the computer has started since. The numbers are repaired with the real
/// check and repair, and every later [`test_handle`] of the store is the repaired one.
#[cfg(any(test, feature = "test-seams"))]
pub fn test_power_loss(store: &Arc<SqliteStore>) -> Arc<HighWater> {
    test_handle(store);
    let path: String = store
        .with_read(|c| {
            c.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let mut config = thalamus_high_water::Config::new(crate::MODULE_ID, Path::new(&path), FAMILIES);
    config.boot = Some("the boot after the power loss".into());
    let handle = thalamus_high_water::check(store, &config)
        .unwrap()
        .finish(store.clone(), repair)
        .unwrap();
    assert!(handle.report().scrubbed, "{:?}", handle.report());
    let mut handles = TEST_HANDLES.lock().unwrap_or_else(|p| p.into_inner());
    handles.retain(|(held, _)| !held.ptr_eq(&Arc::downgrade(store)));
    handles.push((Arc::downgrade(store), Arc::downgrade(&handle)));
    handle
}
