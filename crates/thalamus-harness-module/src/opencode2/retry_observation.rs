//! Opt-in, unit-test-only evidence for a host retry that outlives its runner run.
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

use serde_json::{json, Value};

static ON: AtomicBool = AtomicBool::new(false);
static ROWS: Mutex<Option<Vec<Value>>> = Mutex::new(None);

pub(crate) struct Recording;

pub(crate) fn start() -> Recording {
    let mut rows = ROWS.lock().unwrap();
    assert!(rows.is_none(), "one observation test at a time");
    *rows = Some(Vec::new());
    ON.store(true, Ordering::Release);
    Recording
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
