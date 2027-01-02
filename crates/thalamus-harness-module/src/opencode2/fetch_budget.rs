//! Bounds the work of a single OpenCode transcript read before decoded rows accumulate.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use std::collections::HashSet;

pub(super) const WINDOW_BYTES: usize = 256 << 20;
pub(super) const WINDOW_ROWS: usize = 50_000;
pub(super) const INTAKE_BYTES: usize = 64 << 20;
pub(super) const INTAKE_ROWS: usize = 10_000;

pub(super) struct Budget {
    pub(super) bytes: usize,
    pub(super) rows: usize,
    byte_cap: usize,
    row_cap: usize,
}

impl Budget {
    pub(super) fn new(byte_cap: usize, row_cap: usize) -> Self {
        Self {
            bytes: 0,
            rows: 0,
            byte_cap,
            row_cap,
        }
    }

    pub(super) fn bytes_left(&self) -> usize {
        self.byte_cap.saturating_sub(self.bytes)
    }

    pub(super) fn limit(&self, requested: u32) -> u32 {
        requested.min(self.row_cap.saturating_sub(self.rows) as u32)
    }

    pub(super) fn charge(&mut self, bytes: usize, rows: usize) -> bool {
        self.bytes += bytes;
        // An empty page still costs one request. Charge it to the work budget.
        self.rows += rows.max(1);
        self.bytes <= self.byte_cap && self.rows <= self.row_cap
    }
}

pub(super) fn continuation(
    cursors: &serde_json::Value,
    seen: &mut HashSet<String>,
) -> Result<Option<String>, &'static str> {
    let Some(next) = cursors["next"].as_str() else {
        return Ok(None);
    };
    if next.len() > 1024 {
        return Err("transcript_cursor_too_long");
    }
    if !seen.insert(next.to_owned()) {
        return Err("transcript_cursor_repeated");
    }
    Ok(Some(next.to_owned()))
}

/// The server's cursor for the messages before `id`, which it gives with a page that ends there.
pub(super) fn before(id: &str) -> String {
    cursor(id, "desc")
}

/// The message that a cursor for the messages before it names.
pub(super) fn is_before(cursor: &str) -> Option<String> {
    let cursor = URL_SAFE_NO_PAD.decode(cursor).ok()?;
    let cursor: serde_json::Value = serde_json::from_slice(&cursor).ok()?;
    let backward = cursor["order"] == "desc" && cursor["direction"] == "next";
    backward.then(|| cursor["id"].as_str().map(str::to_owned))?
}

fn cursor(id: &str, order: &str) -> String {
    let cursor = serde_json::json!({"id": id, "order": order, "direction": "next"});
    URL_SAFE_NO_PAD.encode(cursor.to_string())
}

/// OpenCode 2.4.2's ascending next-page cursor, starting just after a row read as
/// the surviving anchor in descending order. A reverse-page cursor would instead
/// skip a different range and return it in descending order.
pub(super) fn ascending_after(id: &str) -> String {
    cursor(id, "asc")
}
