//! A test seam: a kept transcript that misses a message the server holds.
use super::*;

/// For tests: messages, by OpenCode session and message id, that driver passes leave out
/// of the kept transcript ([`Opencode2Host::miss_kept_row`]).
pub(crate) static MISSED_ROWS: Mutex<std::collections::BTreeSet<(String, String)>> =
    Mutex::new(std::collections::BTreeSet::new());

impl Opencode2Host {
    /// Make `native`'s kept transcript miss message `mid` from now on: it leaves the kept
    /// copy, and the driver's passes don't put it back, as with a copy that missed a row the
    /// server wrote while no driver followed its events. A read from the server still finds
    /// it. Answers whether the copy held it.
    pub(crate) async fn miss_kept_row(&self, native: &str, mid: &str) -> bool {
        MISSED_ROWS
            .lock()
            .unwrap()
            .insert((native.to_owned(), mid.to_owned()));
        let mut transcripts = self.transcripts.lock().await;
        let Some(held) = transcripts.take(native) else {
            return false;
        };
        let rows: Vec<Value> = held
            .rows
            .iter()
            .filter(|row| row["id"].as_str() != Some(mid))
            .map(|row| Value::clone(row))
            .collect();
        let dropped = rows.len() < held.rows.len();
        let mut kept = Held::new(rows, held.whole, held.launched_at_ms);
        kept.epoch = held.epoch;
        transcripts.keep(native, kept);
        dropped
    }
}
