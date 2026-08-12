//! Durable per-turn transform-decision log.
//!
//! One JSONL row per compaction-candidate turn, written to a per-launch file that
//! survives a module restart and records the forwarding outcome alongside transform
//! state without reconstructing the request path from transient logs.
//!
//! Design constraints (reviewed): the write must never add request latency, and a
//! long-lived module on a chatty session must not grow the log unbounded.
//! - Rows are handed to a dedicated writer thread over a bounded channel via
//!   `try_send`; when the channel is full the row is DROPPED and a counter bumps, so
//!   a slow disk costs log rows, never request time.
//! - The writer rotates the file at a size cap (keeping one prior segment), so the
//!   on-disk footprint is bounded regardless of session length.
//! - A per-conversation consecutive-degrade counter is tracked (reset on a healthy
//!   outcome) so a persistent-degrade alarm can read it. A degrade streak means this
//!   gateway has stopped reclaiming for that conversation; the harness compacts itself
//!   as a backstop, but only by discarding history into a summary, which is the outcome
//!   the transform exists to postpone.

use std::{
    collections::HashMap,
    io::Write,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        mpsc::{self, TrySendError},
        Arc, Mutex,
    },
    thread,
};

use serde::Serialize;

/// A single decision row. Field names are stable — external forensics reads them.
#[derive(Debug, Clone, Serialize)]
pub struct DecisionRow {
    pub ts_ms: u64,
    pub exchange_id: u64,
    pub session_id: String,
    /// The composite lineage key the transform resolved (subagent / post-`/clear`
    /// lineages key on their own state), or the bare session-id when none.
    pub resolved_key: String,
    /// "parent" | "subagent" | "untrusted".
    pub agent_class: &'static str,
    pub nmsgs: usize,
    /// Count of `role: "system"` messages in the wire array — the escalating-mid-array
    /// -system shape is visible at a glance without re-reading the body.
    pub role_system_count: usize,
    /// The token-pressure fill the decision ran against (`None` before the first
    /// response records usage for this key).
    pub fill_total: Option<u64>,
    pub fill_limit: Option<u64>,
    pub fill_pct: Option<f64>,
    /// "rewritten" | "passthrough" | "unavailable" | "raw_only_fence" |
    /// "not_compactable".
    pub outcome: &'static str,
    /// The degrade reason (encodes the step reached: `decode:` / `lineage:` /
    /// `deadline exceeded` / `fingerprint echo mismatch`). `None` on a healthy outcome.
    pub reason: Option<String>,
    /// Wall time of the transform+plan call.
    pub wall_ms: u64,
    /// Consecutive degrades for this `resolved_key` INCLUDING this row (0 on a healthy
    /// outcome). The substrate for a persistent-degrade alarm.
    ///
    /// Per-key by design, and that bounds what it can see: an outage spreading ACROSS
    /// lineages gives every row a streak of 1, since each key degrades once before the
    /// next one starts. So the value falls as a fault widens, and a threshold on it
    /// alone is quietest when the most sessions are affected. The process-wide outcome
    /// counters on `proxy.status` are the other half — they count every degrade whatever
    /// its key — and an alarm wants both: this to say one conversation is stuck, those to
    /// say many are failing at once.
    pub consecutive_degrades: u32,
    /// Rows dropped so far because the writer channel was full (a wedged/slow writer
    /// costs rows, never latency). Surfaced so a silent drop is itself visible.
    pub dropped_rows: u64,
}

/// A cloneable handle to the decision log. Disabled by default (a cheap no-op) so
/// callers need no branch; enable with a directory.
#[derive(Clone)]
pub struct DecisionLog {
    inner: Option<Arc<DecisionInner>>,
}

struct DecisionInner {
    tx: mpsc::SyncSender<DecisionRow>,
    /// The file the writer thread was handed. Kept so the log can name where it is
    /// writing rather than leaving the caller to report where it was asked to write:
    /// those differ whenever setup failed, which is the case worth seeing.
    path: PathBuf,
    dropped: AtomicU64,
    /// Per-key consecutive-degrade counters. Bounded: a healthy outcome REMOVES the
    /// key, so only actively-degrading conversations retain an entry; a hard cap
    /// guards a pathological many-sessions-degrading burst.
    streaks: Mutex<HashMap<String, u32>>,
    _writer: thread::JoinHandle<()>,
}

/// Channel depth: generous enough that a brief disk hiccup does not drop rows, small
/// enough to bound memory. Beyond this, rows drop (by design).
const CHANNEL_CAP: usize = 1024;
/// Rotate the active file once it exceeds this many bytes, keeping one prior segment.
const ROTATE_BYTES: u64 = 32 * 1024 * 1024;
/// Hard cap on tracked degrade-streak keys (diagnostic; healthy turns self-evict).
const MAX_STREAK_KEYS: usize = 4096;

impl DecisionLog {
    /// A disabled log: `record` is a no-op, `dropped` is 0.
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    /// Enable logging into `dir` under a per-launch file `decisions-<launch_id>.jsonl`
    /// (the caller passes a launch id so a restart never appends to — or truncates —
    /// a prior launch's file). On any setup failure the log degrades to disabled
    /// (diagnostics must never crash the proxy).
    pub fn to_dir(dir: impl Into<PathBuf>, launch_id: &str) -> Self {
        let dir = dir.into();
        if std::fs::create_dir_all(&dir).is_err() {
            return Self::disabled();
        }
        let path = dir.join(format!("decisions-{launch_id}.jsonl"));
        let reported_path = path.clone();
        let (tx, rx) = mpsc::sync_channel::<DecisionRow>(CHANNEL_CAP);
        let writer = thread::Builder::new()
            .name("thalamus-decision-log".into())
            .spawn(move || writer_loop(path, rx));
        let Ok(writer) = writer else {
            return Self::disabled();
        };
        Self {
            inner: Some(Arc::new(DecisionInner {
                tx,
                path: reported_path,
                dropped: AtomicU64::new(0),
                streaks: Mutex::new(HashMap::new()),
                _writer: writer,
            })),
        }
    }

    /// True when logging is active.
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// The file being written, or `None` when the log is disabled.
    pub fn path(&self) -> Option<&Path> {
        self.inner.as_ref().map(|i| i.path.as_path())
    }

    /// Rows dropped so far due to a full channel.
    pub fn dropped_rows(&self) -> u64 {
        self.inner
            .as_ref()
            .map(|i| i.dropped.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Update the per-key degrade streak for `resolved_key` and return the value to
    /// stamp on the row: 0 for a healthy outcome (and the key is forgotten), or the
    /// incremented streak for a degrade. Pure bookkeeping, no I/O.
    pub fn bump_streak(&self, resolved_key: &str, degraded: bool) -> u32 {
        let Some(inner) = &self.inner else { return 0 };
        let Ok(mut map) = inner.streaks.lock() else {
            return 0;
        };
        if !degraded {
            map.remove(resolved_key);
            return 0;
        }
        if !map.contains_key(resolved_key) && map.len() >= MAX_STREAK_KEYS {
            // Pathological burst: don't grow unbounded. Drop tracking for this key
            // (the row still logs streak=1); the alarm tolerates a rare reset.
            return 1;
        }
        let e = map.entry(resolved_key.to_string()).or_insert(0);
        *e = e.saturating_add(1);
        *e
    }

    /// Queue a row for the writer thread. Non-blocking: a full channel DROPS the row
    /// and bumps the dropped counter (never blocks the request).
    pub fn record(&self, row: DecisionRow) {
        let Some(inner) = &self.inner else { return };
        match inner.tx.try_send(row) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                inner.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Drain rows to the append file, rotating at the size cap (one prior segment kept).
fn writer_loop(path: PathBuf, rx: mpsc::Receiver<DecisionRow>) {
    let mut file = match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        Ok(f) => f,
        Err(_) => return,
    };
    let mut written = file.metadata().map(|m| m.len()).unwrap_or(0);
    for row in rx {
        let Ok(mut line) = serde_json::to_vec(&row) else {
            continue;
        };
        line.push(b'\n');
        if written + line.len() as u64 > ROTATE_BYTES {
            // Rotate: current -> .1 (overwriting an older .1), then reopen fresh.
            let rotated = path.with_extension("jsonl.1");
            let _ = std::fs::rename(&path, &rotated);
            match std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
            {
                Ok(f) => {
                    file = f;
                    written = 0;
                }
                Err(_) => return,
            }
        }
        if file.write_all(&line).is_ok() {
            written += line.len() as u64;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn tmp_dir(label: &str) -> PathBuf {
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "thalamus-declog-{label}-{}-{n}",
            std::process::id()
        ))
    }

    fn row(key: &str, outcome: &'static str, degrades: u32) -> DecisionRow {
        DecisionRow {
            ts_ms: 1,
            exchange_id: 1,
            session_id: "s".into(),
            resolved_key: key.into(),
            agent_class: "parent",
            nmsgs: 2,
            role_system_count: 1,
            fill_total: Some(100),
            fill_limit: Some(200),
            fill_pct: Some(50.0),
            outcome,
            reason: None,
            wall_ms: 3,
            consecutive_degrades: degrades,
            dropped_rows: 0,
        }
    }

    #[test]
    fn disabled_is_noop() {
        let log = DecisionLog::disabled();
        assert!(!log.is_enabled());
        log.record(row("k", "rewritten", 0));
        assert_eq!(log.dropped_rows(), 0);
        assert_eq!(log.bump_streak("k", true), 0);
    }

    #[test]
    fn streak_increments_on_degrade_and_resets_on_healthy() {
        let log = DecisionLog::to_dir(tmp_dir("streak"), "launch1");
        assert_eq!(log.bump_streak("k", true), 1);
        assert_eq!(log.bump_streak("k", true), 2);
        assert_eq!(log.bump_streak("k", true), 3);
        // A healthy outcome resets (forgets) the key.
        assert_eq!(log.bump_streak("k", false), 0);
        assert_eq!(log.bump_streak("k", true), 1);
        // Distinct keys track independently.
        assert_eq!(log.bump_streak("other", true), 1);
    }

    #[test]
    fn rows_are_written_as_jsonl() {
        let dir = tmp_dir("write");
        let log = DecisionLog::to_dir(&dir, "launchX");
        for i in 0..5 {
            let mut r = row("k", "unavailable", i + 1);
            r.exchange_id = i as u64;
            log.record(r);
        }
        // Drop the log so the writer thread's channel closes and it flushes/exits.
        drop(log);
        // Give the writer a moment (it exits when the sender is dropped).
        std::thread::sleep(std::time::Duration::from_millis(200));
        let path = dir.join("decisions-launchX.jsonl");
        let content = std::fs::read_to_string(&path).expect("log file exists");
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 5, "one JSONL row per record");
        for line in lines {
            let v: serde_json::Value = serde_json::from_str(line).expect("each line is JSON");
            assert!(v.get("outcome").is_some());
            assert!(v.get("consecutive_degrades").is_some());
        }
    }

    /// A row must say what actually happened, not merely exist.
    ///
    /// This log is the only durable account of why a turn was refused, and it is read
    /// after the fact by someone who cannot re-run the request. A row that exists but
    /// misreports its outcome is worse than a missing one: a gap prompts a question,
    /// while a confident wrong answer ends the investigation. The whole file can be
    /// checked for shape and still describe a day that never happened.
    #[test]
    fn a_row_reports_the_outcome_it_was_given() {
        let dir = tmp_dir("outcomes");
        let log = DecisionLog::to_dir(&dir, "launchY");
        // Every outcome the pipeline can reach, including the two that mean the harness
        // was refused -- those are the rows anyone reading this file is looking for.
        let outcomes = ["rewritten", "raw_only_fence", "unavailable", "passthrough"];
        for (index, outcome) in outcomes.iter().enumerate() {
            let mut r = row("k", outcome, index as u32 + 1);
            r.exchange_id = index as u64;
            r.reason = Some(format!("because {outcome}"));
            log.record(r);
        }
        drop(log);
        std::thread::sleep(std::time::Duration::from_millis(200));

        let content =
            std::fs::read_to_string(dir.join("decisions-launchY.jsonl")).expect("log file exists");
        let recorded: Vec<String> = content
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).expect("each line is JSON")
                    ["outcome"]
                    .as_str()
                    .expect("outcome is a string")
                    .to_string()
            })
            .collect();
        assert_eq!(
            recorded, outcomes,
            "the log did not report the outcomes it was given, in order"
        );

        // The exchange id is what joins a row to the bytes that produced it. Reading a
        // decision without being able to open the request it describes is most of the
        // value gone: the row says a turn was refused, and the capture says what was in
        // it. A log where every row named the same exchange would still be well-formed,
        // still pass a shape check, and point every reader at one arbitrary request.
        let joined: Vec<u64> = content
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).expect("each line is JSON")
                    ["exchange_id"]
                    .as_u64()
                    .expect("exchange_id is a number")
            })
            .collect();
        assert_eq!(
            joined,
            (0..outcomes.len() as u64).collect::<Vec<_>>(),
            "rows must name the exchange they describe, not a shared one"
        );

        // And the reason, which is what a refused row is opened for. An outcome says a
        // turn did not go out; the reason says whether that was a fingerprint mismatch, a
        // marker overflow or a peer that was simply down -- three different mornings for
        // whoever reads it.
        let reasons: Vec<Option<String>> = content
            .lines()
            .map(|line| {
                serde_json::from_str::<serde_json::Value>(line).expect("each line is JSON")
                    ["reason"]
                    .as_str()
                    .map(str::to_string)
            })
            .collect();
        assert_eq!(
            reasons,
            outcomes
                .iter()
                .map(|o| Some(format!("because {o}")))
                .collect::<Vec<_>>(),
            "rows must carry the reason they were given"
        );
    }
}
