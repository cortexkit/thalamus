//! Opt-in, unit-test-only evidence of what the module saw of a session, in order: what
//! each model request's render reported about joining it from the one before, and what
//! the host did when it retried a request after its runner run had ended.
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

use serde_json::{json, Value};

static ON: AtomicBool = AtomicBool::new(false);
static ROWS: Mutex<Option<Vec<Value>>> = Mutex::new(None);
static RECORDING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub(crate) struct Recording {
    _serial: tokio::sync::MutexGuard<'static, ()>,
}

pub(crate) async fn start() -> Recording {
    // Recording starts before the host creates its native session id. Keep one async
    // guard through shutdown so concurrent tests cannot clear each other's buffer.
    let serial = RECORDING.lock().await;
    let mut rows = ROWS.lock().unwrap();
    *rows = Some(Vec::new());
    ON.store(true, Ordering::Release);
    Recording { _serial: serial }
}

pub(crate) fn record(native: &str, build: impl FnOnce() -> Value) {
    if !ON.load(Ordering::Acquire) {
        return;
    }
    let mut rows = ROWS.lock().unwrap();
    let Some(rows) = rows.as_mut() else {
        return;
    };
    let mut row = build();
    row["seq"] = json!(rows.len() + 1);
    row["at_ms"] = json!(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64);
    row["native"] = json!(native);
    rows.push(row);
}

impl Recording {
    pub(crate) fn rows(&self, native: &str) -> Vec<Value> {
        ROWS.lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .iter()
            .filter(|row| row["native"] == native)
            .cloned()
            .collect()
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        ON.store(false, Ordering::Release);
        *ROWS.lock().unwrap() = None;
    }
}
