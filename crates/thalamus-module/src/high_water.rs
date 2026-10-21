//! The restore barrier runs before any gateway reader, writer or bus task is installed.

use cortexkit_store::SqliteStore;
use rusqlite::{Connection, Transaction};
use std::{path::Path, sync::Arc};
use thalamus_high_water::{HighWater, Scrub, LINEAGES};
use thalamus_runner_core::high_water::{self as runner, LostSession, RunnerStateLost};

pub const PRESERVE: &str = "gateway-sidecar";
/// The module id the gateway's high-water check writes into `store.high-water`,
/// whatever module id the daemon gives the gateway.
pub const SIDECAR_MODULE_ID: &str = "thalamus";
pub const FAMILIES: &[thalamus_high_water::Family] = &[runner::TAGS, runner::NOTICES, LINEAGES];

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

fn exists(tx: &Connection, table: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [table],
        |r| r.get(0),
    )
}

fn repair(tx: &Transaction<'_>, scrub: &Scrub) -> rusqlite::Result<()> {
    runner::repair(tx, scrub)?;
    for table in ["cc_async_compaction_setup", "cc_async_compaction_guidance"] {
        if exists(tx, table)? {
            tx.execute(&format!("DELETE FROM {table}"), [])?;
        }
    }
    let highest: u64 = if exists(tx, "cc_step_head")? {
        tx.query_row(
            "SELECT COALESCE(MAX(json_extract(state_json,'$.fork')),0) FROM cc_step_head",
            [],
            |r| r.get(0),
        )?
    } else {
        0
    };
    scrub.lift_floor(tx, LINEAGES.name, highest)?;
    if exists(tx, "cc_async_compaction_binding")? {
        let mut q = tx.prepare("SELECT session_ref FROM cc_async_compaction_binding")?;
        let sessions = q
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for session in sessions {
            scrub.mark_affected(tx, runner::OWNER, &session)?;
            // Kept until asynchronous recovery finishes, including across a crash.
            scrub.mark_affected(tx, PRESERVE, &session)?;
        }
    }
    Ok(())
}

pub fn open(store: Arc<SqliteStore>, path: &Path) -> Result<Arc<HighWater>, String> {
    let handle = thalamus_high_water::check(
        &store,
        &thalamus_high_water::Config::new(SIDECAR_MODULE_ID, path, FAMILIES),
    )
    .and_then(|opening| opening.finish(store, repair))
    .map_err(|e| e.to_string())?;
    if handle.report().is_warning() {
        tracing::warn!(target: "high_water", path = %path.display(), report = ?handle.report(), "store high-water repaired or anomalous");
    }
    Ok(handle)
}

/// The shared runner asks the module to persist its own recovery intent, rather than
/// reaching into gateway records. Async recovery consumes this intent before serving.
pub struct Transition<'a>(pub &'a crate::cc_step_lane::LaneInner);
impl RunnerStateLost for Transition<'_> {
    type Error = String;
    fn runner_state_lost(&mut self, lost: &LostSession) -> Result<(), String> {
        self.0.begin_sidecar_recovery(lost)
    }
}

#[cfg(test)]
pub fn test_handle(store: &Arc<SqliteStore>) -> Arc<HighWater> {
    use std::sync::{Mutex, Weak};
    type Entry = (Weak<SqliteStore>, Weak<HighWater>);
    static HANDLES: Mutex<Vec<Entry>> = Mutex::new(Vec::new());
    let mut handles = HANDLES.lock().unwrap_or_else(|p| p.into_inner());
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
    let handle = open(store.clone(), Path::new(&path)).unwrap();
    handles.push((Arc::downgrade(store), Arc::downgrade(&handle)));
    handle
}
