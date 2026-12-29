//! The entries mapped from each session's window, kept in memory between model requests.
//!
//! Before every model request the runner reads the session's window (the messages after
//! the applied view's cut) and maps each message to a numbered contract entry. Mapping
//! is the costly part of a request's compaction step: building an entry computes a
//! checksum of every part and of the entry, and numbering computes the entry's checksum
//! again. Within a turn, each request's window differs from the one before only by the
//! newest messages, so the entries of the others are kept here and reused.
//!
//! An entry is reused only when everything its mapping read is unchanged: the message as
//! the host serves it now, compared whole with the one it was mapped from, and the
//! runner's own facts about it (which send delivered it, which view its reply was
//! written under, the sends delivered with each of its tool results, and on a host that
//! stores a tool's result in a message of its own, that result). Its numbers are kept
//! when it starts at the same number as before, and given again otherwise. So a message
//! a revert or a host edit changed is mapped again, and an entry reused here is the
//! entry mapping would build.
//!
//! What is kept also belongs to one reading of the window: the session's history line
//! and version, its model, the window's cut and the applied view. When any of them
//! changes nothing kept is reused. Nothing here is stored: a module restart starts
//! empty. Each session keeps only its latest window, a session's window is kept only up
//! to [`SESSION_BYTES`], and all sessions together up to [`TOTAL_BYTES`] or a twentieth
//! of the installed memory, the sessions that read their windows longest ago going first.
//! An idle session's window goes sooner ([`MappedWindows::let_go`]).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use cortexkit_role_compaction::part::{Delivered, PartBody};
use cortexkit_role_compaction::read::{Entry, NoticeOrigin, SpeaksFor};
use cortexkit_role_compaction::view::AppliedView;
use serde_json::Value;

use crate::neutral::views::WindowBase;
use crate::neutral::Unreadable;
use crate::runner::store::harness_content::Row;

/// The most a session's kept window may take, by [`approximate_bytes`]. Rows that
/// do not fit are mapped again without displacing earlier rows that still fit.
pub const SESSION_BYTES: usize = 32 << 20;

/// The most all sessions' kept windows together may take, by [`approximate_bytes`], on a
/// computer with enough memory ([`thalamus_harness::memory::at_most_a_twentieth`]). The
/// module serves about 15 long-lived sessions at once, each with a window of a few megabytes.
pub const TOTAL_BYTES: usize = 160 << 20;

/// The reading of a session's window that kept entries belong to: when any of it
/// differs from the reading they were mapped under, none is reused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scope {
    pub harness: String,
    /// The session's history line, which a revert or a store restore replaces.
    pub lineage: String,
    /// The version of the session's history, which rises whenever its history is
    /// rewritten.
    pub history_version: u64,
    /// The model the session's requests go to, as `(provider, model)`.
    pub model: Option<(String, String)>,
    /// The cut the window starts after, or `None` for the session's start.
    pub base: Option<WindowBase>,
    /// The view applied when the window was read.
    pub view: Option<AppliedView>,
}

/// What mapping one message read besides the message itself, compared before its entry
/// is reused: the runner's facts about it, and per tool part of its entry, in order, the
/// sends delivered with the call's result and, on a host that stores results in
/// messages of their own, that result. Facts the mapping reads only for some kinds of
/// message are compared for every message, which can only map a message again
/// needlessly, never reuse a stale entry.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Inputs {
    pub written_at: Option<u64>,
    pub media_sizes: bool,
    pub omitted: Option<std::collections::HashSet<String>>,
    pub host_parts: Option<Vec<cortexkit_role_llm_runner::read::HostPart>>,
    pub host_frames: Option<crate::neutral::FrameFacts>,
    pub sent: bool,
    pub pi_encrypted: bool,
    pub notice: Option<NoticeOrigin>,
    pub speaks_for: Option<SpeaksFor>,
    pub generated_under: Option<AppliedView>,
    pub calls: Vec<(Option<Vec<Delivered>>, Option<Value>)>,
}

/// [`Inputs`] as read from the runner's facts for the current request, borrowed from
/// them, so a kept entry is checked without copying anything.
#[derive(Debug, Default)]
pub struct InputsRef<'a> {
    pub written_at: Option<u64>,
    pub media_sizes: bool,
    pub omitted: Option<&'a std::collections::HashSet<String>>,
    pub host_parts: Option<&'a Vec<cortexkit_role_llm_runner::read::HostPart>>,
    pub host_frames: Option<&'a crate::neutral::FrameFacts>,
    pub sent: bool,
    pub pi_encrypted: bool,
    pub notice: Option<&'a NoticeOrigin>,
    pub speaks_for: Option<&'a SpeaksFor>,
    pub generated_under: Option<&'a AppliedView>,
    pub calls: Vec<(Option<&'a Vec<Delivered>>, Option<&'a Value>)>,
}

impl Inputs {
    fn matches(&self, now: &InputsRef<'_>) -> bool {
        self.written_at == now.written_at
            && self.media_sizes == now.media_sizes
            && self.notice.as_ref() == now.notice
            && self.omitted.as_ref() == now.omitted
            && self.host_parts.as_ref() == now.host_parts
            && self.host_frames.as_ref() == now.host_frames
            && self.sent == now.sent
            && self.pi_encrypted == now.pi_encrypted
            && self.speaks_for.as_ref() == now.speaks_for
            && self.generated_under.as_ref() == now.generated_under
            && self.calls.len() == now.calls.len()
            && self.calls.iter().zip(&now.calls).all(
                |((delivered, result), (now_delivered, now_result))| {
                    delivered.as_ref() == *now_delivered && result.as_ref() == *now_result
                },
            )
    }
}

impl InputsRef<'_> {
    fn to_owned(&self) -> Inputs {
        Inputs {
            written_at: self.written_at,
            media_sizes: self.media_sizes,
            omitted: self.omitted.cloned(),
            host_parts: self.host_parts.cloned(),
            host_frames: self.host_frames.cloned(),
            sent: self.sent,
            pi_encrypted: self.pi_encrypted,
            notice: self.notice.cloned(),
            speaks_for: self.speaks_for.cloned(),
            generated_under: self.generated_under.cloned(),
            calls: self
                .calls
                .iter()
                .map(|(delivered, result)| (delivered.cloned(), result.cloned()))
                .collect(),
        }
    }
}

/// The tool parts of `entry`, in order: what [`Inputs::calls`] lists one item for.
pub fn tool_parts(entry: Option<&Entry>) -> impl Iterator<Item = (&str, &str)> {
    entry
        .into_iter()
        .flat_map(|entry| entry.parts.iter())
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some((part.id.as_str(), tool.call_id.as_str())),
            _ => None,
        })
}

/// One message as it was mapped.
struct Mapped {
    /// The message as the host served it, shared with the host's own copy when it keeps
    /// one.
    row: Row,
    inputs: Inputs,
    /// Its entry, numbered from one above `from`; `None` for a message that is no entry.
    entry: Option<Entry>,
    from: u64,
    /// About what keeping it takes ([`approximate_bytes`]).
    bytes: usize,
    /// The size of each of `entry`'s parts, JSON-encoded, counted the first time a
    /// request's estimate needs it ([`PartSizes`]).
    part_bytes: OnceLock<Box<[usize]>>,
}

/// The size of each part of the entries [`MappedWindows::entries_sized`] answered,
/// JSON-encoded, as a request's estimate counts them (`crate::neutral::plan`): kept with
/// each mapped message, so a request counts only the parts of messages mapped since the
/// one before. One item per entry, in the same order.
pub struct PartSizes(Vec<Arc<Mapped>>);

impl PartSizes {
    /// The size of each part of the entry at `index` among the entries answered with
    /// these sizes, in the entry's order.
    pub fn of(&self, index: usize) -> &[usize] {
        let mapped = &self.0[index];
        mapped.part_bytes.get_or_init(|| {
            mapped
                .entry
                .iter()
                .flat_map(|entry| &entry.parts)
                .map(crate::neutral::plan::encoded)
                .collect()
        })
    }

    /// Whether these are sizes for `entries`: one item for each, as answered with them.
    pub fn cover(&self, entries: &[Entry]) -> bool {
        self.0.len() == entries.len()
    }
}

/// A session's kept window.
struct Window {
    scope: Scope,
    by_mid: HashMap<String, Arc<Mapped>>,
    bytes: usize,
    /// When the session last read its window, by [`Kept::reads`] and by the clock.
    read: u64,
    used: tokio::time::Instant,
}

#[derive(Default)]
struct Kept {
    windows: HashMap<String, Arc<Window>>,
    bytes: usize,
    /// Window reads so far, which orders the sessions by when they last read theirs.
    reads: u64,
}

/// Each session's kept window; see the module notes.
pub struct MappedWindows {
    kept: Mutex<Kept>,
    /// The most one session's window, and all sessions' together, may take.
    limits: (usize, usize),
    /// Set by tests that compare requests built without kept entries with requests built
    /// from kept entries.
    #[cfg(any(test, feature = "test-seams"))]
    fresh: std::sync::atomic::AtomicBool,
    /// How many rows were mapped, for tests that check what is reused.
    #[cfg(any(test, feature = "test-seams"))]
    maps: std::sync::atomic::AtomicUsize,
    /// How many kept rows were compared whole with a row read now, for tests that check
    /// that a shared row is known by its pointer.
    #[cfg(any(test, feature = "test-seams"))]
    compares: std::sync::atomic::AtomicUsize,
}

impl Default for MappedWindows {
    fn default() -> Self {
        Self::with_limits(
            SESSION_BYTES,
            thalamus_harness::memory::at_most_a_twentieth(TOTAL_BYTES),
        )
    }
}

impl MappedWindows {
    /// Windows kept up to `session` bytes each and `total` bytes together.
    fn with_limits(session: usize, total: usize) -> Self {
        Self {
            kept: Mutex::default(),
            limits: (session, total),
            #[cfg(any(test, feature = "test-seams"))]
            fresh: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-seams"))]
            maps: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            compares: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Whether entries are kept and reused. Only tests that build requests afresh, to
    /// compare them with requests built from kept entries, turn it off.
    #[cfg(not(any(test, feature = "test-seams")))]
    pub fn enabled(&self) -> bool {
        true
    }

    /// [`Self::enabled`] in a test build, where [`Self::set_fresh`] can turn it off.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn enabled(&self) -> bool {
        !self.fresh.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_fresh(&self, fresh: bool) {
        self.fresh.store(fresh, std::sync::atomic::Ordering::SeqCst);
    }

    /// Forget what is kept of the session's window if the session hasn't read it for
    /// `unused_for`.
    pub fn let_go(&self, session_ref: &str, unused_for: std::time::Duration) {
        let unused = {
            let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
            let window = kept.windows.get(session_ref);
            window.is_some_and(|window| window.used.elapsed() >= unused_for)
        };
        if unused {
            self.forget(session_ref);
        }
    }

    /// Forget what is kept of the session's window.
    pub fn forget(&self, session_ref: &str) {
        let mut kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(window) = kept.windows.remove(session_ref) {
            kept.bytes -= window.bytes;
        }
    }

    /// The numbered entries of `rows`, a session's window read under `scope`, as
    /// mapping them one by one gives them: the first takes ordinal `first_ordinal`, and
    /// their parts are numbered from one above `checkpoint`. `map` maps one row (its
    /// index in `rows`, the row and the ordinal it takes) to its entry, unnumbered, or
    /// to `None` for a row that is no entry; `inputs` reads what mapping a row read
    /// besides the row, for the row's id and the entry it mapped to. Rows whose entries
    /// are kept and whose inputs are unchanged aren't mapped again. The answer is kept
    /// for the next read of the session's window.
    #[allow(clippy::too_many_arguments)]
    pub fn entries<'a>(
        &self,
        session_ref: &str,
        scope: &Scope,
        rows: &[Row],
        first_ordinal: u64,
        checkpoint: u64,
        inputs: impl Fn(&str, Option<&Entry>) -> InputsRef<'a>,
        map: impl Fn(usize, &Value, u64) -> Result<Option<Entry>, Unreadable>,
    ) -> Result<Vec<Entry>, Unreadable> {
        self.entries_sized(
            session_ref,
            scope,
            rows,
            first_ordinal,
            checkpoint,
            inputs,
            map,
        )
        .map(|(entries, _)| entries)
    }

    /// [`Self::entries`], and the size of each of their parts ([`PartSizes`]).
    #[allow(clippy::too_many_arguments)]
    pub fn entries_sized<'a>(
        &self,
        session_ref: &str,
        scope: &Scope,
        rows: &[Row],
        first_ordinal: u64,
        checkpoint: u64,
        inputs: impl Fn(&str, Option<&Entry>) -> InputsRef<'a>,
        map: impl Fn(usize, &Value, u64) -> Result<Option<Entry>, Unreadable>,
    ) -> Result<(Vec<Entry>, PartSizes), Unreadable> {
        let previous = {
            let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
            kept.windows
                .get(session_ref)
                .filter(|window| window.scope == *scope)
                .cloned()
        };
        let mut entries = Vec::with_capacity(rows.len());
        let mut sizes = Vec::with_capacity(rows.len());
        let mut by_mid = HashMap::with_capacity(rows.len());
        let budget = self.limits.0.min(self.limits.1);
        let mut bytes = 0;
        let mut next = checkpoint;
        for (index, row) in rows.iter().enumerate() {
            let ordinal = first_ordinal + entries.len() as u64;
            let id = row["id"].as_str();
            let kept = id
                .zip(previous.as_ref())
                .and_then(|(id, window)| window.by_mid.get(id))
                .filter(|mapped| {
                    // The same shared row is the same message, without comparing it
                    // whole; a row read afresh is compared whole.
                    (Row::ptr_eq(&mapped.row, row) || self.compared(&mapped.row, row))
                        && mapped
                            .inputs
                            .matches(&inputs(id.unwrap_or_default(), mapped.entry.as_ref()))
                });
            let mapped = match kept {
                // Kept, numbered as it would be now, and from the same shared row.
                Some(mapped)
                    if (mapped.from == next || numbered(mapped.entry.as_ref()) == 0)
                        && Row::ptr_eq(&mapped.row, row) =>
                {
                    mapped.clone()
                }
                // Kept, but its numbers start elsewhere now, or the row was read afresh
                // (the host's copy was dropped and read again). Numbered again when its
                // numbers moved, with its parts' sizes counted again, since a number is
                // part of its part; and it holds the row as read now, so the next read of
                // the same copy finds it by pointer.
                Some(mapped) => {
                    let renumbered = mapped.from != next && numbered(mapped.entry.as_ref()) != 0;
                    let mut entry = mapped.entry.clone();
                    if renumbered {
                        number(next, entry.as_mut());
                    }
                    Arc::new(Mapped {
                        row: row.clone(),
                        inputs: mapped.inputs.clone(),
                        entry,
                        from: if renumbered { next } else { mapped.from },
                        bytes: mapped.bytes,
                        part_bytes: if renumbered {
                            OnceLock::new()
                        } else {
                            mapped.part_bytes.clone()
                        },
                    })
                }
                None => {
                    #[cfg(any(test, feature = "test-seams"))]
                    self.maps.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let mut entry = map(index, row, ordinal)?;
                    number(next, entry.as_mut());
                    let inputs = inputs(id.unwrap_or_default(), entry.as_ref()).to_owned();
                    // A call can retain a separate result even when the row
                    // containing that result does not fit in the kept window.
                    let results: usize = inputs
                        .calls
                        .iter()
                        .filter_map(|(_, result)| result.as_ref())
                        .map(approximate_bytes)
                        .sum();
                    Arc::new(Mapped {
                        row: row.clone(),
                        inputs,
                        entry,
                        from: next,
                        // The row and results, and an entry of about the same size.
                        bytes: 2 * (approximate_bytes(row) + results),
                        part_bytes: OnceLock::new(),
                    })
                }
            };
            if let Some(entry) = &mapped.entry {
                next += numbered(Some(entry));
                let mut entry = entry.clone();
                entry.ordinal = ordinal;
                entries.push(entry);
                sizes.push(mapped.clone());
            }
            if let Some(id) = id {
                if mapped.bytes > budget - bytes {
                    continue;
                }
                bytes += mapped.bytes;
                if let Some(replaced) = by_mid.insert(id.to_owned(), mapped) {
                    bytes -= replaced.bytes;
                }
            }
        }
        if by_mid.len() < rows.len() / 2 {
            by_mid.shrink_to_fit();
        }
        self.keep(session_ref, scope, by_mid, bytes);
        Ok((entries, PartSizes(sizes)))
    }

    /// Keep `by_mid` as the session's window, within the bounds the module notes give.
    fn keep(
        &self,
        session_ref: &str,
        scope: &Scope,
        by_mid: HashMap<String, Arc<Mapped>>,
        bytes: usize,
    ) {
        let mut kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(window) = kept.windows.remove(session_ref) {
            kept.bytes -= window.bytes;
        }
        if by_mid.is_empty() {
            return;
        }
        kept.reads += 1;
        let read = kept.reads;
        kept.bytes += bytes;
        kept.windows.insert(
            session_ref.to_owned(),
            Arc::new(Window {
                scope: scope.clone(),
                by_mid,
                bytes,
                read,
                used: tokio::time::Instant::now(),
            }),
        );
        while kept.bytes > self.limits.1 {
            let Some(oldest) = kept
                .windows
                .iter()
                .filter(|(session, _)| session.as_str() != session_ref)
                .min_by_key(|(_, window)| window.read)
                .map(|(session, _)| session.clone())
            else {
                break;
            };
            if let Some(window) = kept.windows.remove(&oldest) {
                kept.bytes -= window.bytes;
            }
        }
    }

    /// Whether kept row `kept` is the row `now` read now, compared whole.
    fn compared(&self, kept: &Value, now: &Value) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        self.compares
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        kept == now
    }

    /// How many kept rows were compared whole since the module started.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn compares(&self) -> usize {
        self.compares.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many rows were mapped since the module started, kept or not.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn maps(&self) -> usize {
        self.maps.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How much all sessions' kept windows take, by [`approximate_bytes`], and how many
    /// sessions keep one.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn kept(&self) -> (usize, usize) {
        let kept = self.kept.lock().unwrap_or_else(|p| p.into_inner());
        (kept.bytes, kept.windows.len())
    }
}

/// How many of `entry`'s parts carry a number.
fn numbered(entry: Option<&Entry>) -> u64 {
    entry.map_or(0, |entry| {
        entry.parts.iter().filter(|part| part.tag.is_some()).count() as u64
    })
}

/// Number `entry`'s parts from one above `checkpoint`, as numbering a window numbers
/// each of its entries in turn ([`crate::neutral::number`]).
fn number(checkpoint: u64, entry: Option<&mut Entry>) {
    if let Some(entry) = entry {
        crate::neutral::number(checkpoint, std::slice::from_mut(entry));
    }
}

/// About how many bytes `value` takes in memory: its strings and keys, and a little for
/// each value, counted without encoding it.
pub fn approximate_bytes(value: &Value) -> usize {
    const NODE: usize = 32;
    NODE + match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(approximate_bytes).sum(),
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| key.len() + approximate_bytes(value))
            .sum(),
        _ => 0,
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[test]
fn host_parts_changes_invalidate_kept_entry_inputs_even_when_not_compaction_marks() {
    use cortexkit_role_llm_runner::read::HostPart;

    let facts = vec![
        HostPart::new("image-note"),
        HostPart::new("marker").with_host_code("interrupted"),
    ];
    let kept = InputsRef {
        host_parts: Some(&facts),
        ..Default::default()
    }
    .to_owned();
    let same = facts.clone();
    assert!(kept.matches(&InputsRef {
        host_parts: Some(&same),
        ..Default::default()
    }));
    let mut moved_image_note = facts.clone();
    moved_image_note[0].part = "another-image-note".into();
    let mut changed_code = facts.clone();
    changed_code[1].host_code = Some("interrupted_for_tool_use".into());
    let mut reordered = facts.clone();
    reordered.reverse();
    for changed in [Vec::new(), moved_image_note, changed_code, reordered] {
        assert!(!kept.matches(&InputsRef {
            host_parts: Some(&changed),
            ..Default::default()
        }));
    }
    assert!(!kept.matches(&InputsRef::default()));
}

#[cfg(test)]
mod tests;
