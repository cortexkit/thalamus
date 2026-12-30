//! Host messages as entries of the compaction contract's neutral part model: one
//! module per host that maps the messages it stores to contract `Entry` values. Rule
//! ids such as W4.2 are the contract's (`ck-contract-draft`, to be published as
//! `cortexkit-role-compaction`, whose CONTRACT.md defines them).
//!
//! Every host message on the session's active path is an entry, except the host's own
//! compaction markers. An entry holds only what the model is sent: a host message the
//! model never sees (a dead step, an errored step) is still an entry, with no parts, so
//! ordinals stay final the moment a row appears. Tool calls and their results are one
//! `tool` part at the call's position.
//!
//! Some facts are the runner's, not the host's: which module's send delivered a user
//! message, which view an assistant step was generated under, and the sends delivered
//! with a tool result. They come in through [`Known`].

use std::collections::{HashMap, HashSet};

use cortexkit_role_compaction::part::{Delivered, Part};
use cortexkit_role_compaction::read::{Entry, NoticeOrigin, SpeaksFor};
use cortexkit_role_compaction::view::AppliedView;

pub mod antigravity;
pub mod claude_code;
pub mod content_refusal;
pub mod counts;
pub mod length_refusal;
pub mod mapping;
pub mod media;
pub mod media_refusal;
pub mod notices;
pub mod opencode2;
pub mod pi;
pub mod plan;
pub mod provider;
pub mod read;
pub mod reply_text;
pub mod rides;
pub mod route;
pub mod serve;
pub mod session;
pub mod setup;
pub mod shared_history;
pub mod store;
pub mod views;

/// What the runner records about a session's messages that the host does not store.
#[derive(Clone, Debug, Default)]
pub struct Known {
    /// Messages created at or after their session's media-size boundary.
    pub media_sizes: HashSet<String>,
    /// Raw journal-derived host facts, keyed as the served message's parts are. Each
    /// host's entry mapping chooses which facts belong on its compaction entries.
    pub host_parts: HashMap<String, Vec<cortexkit_role_llm_runner::read::HostPart>>,
    /// Verified wrappers matched to a durable send, keyed by native message id.
    pub host_frames: HashMap<String, FrameFacts>,
    /// Message ids written by a runner send, including sends made before sender facts
    /// were recorded. Their words are never inferred to be a host continuation.
    pub sent: std::collections::HashSet<String>,
    /// For a user-role message a module's send delivered, by message id: the sending
    /// module and the template it was rendered from.
    pub notices: HashMap<String, NoticeOrigin>,
    /// For an assistant message, by message id: the view applied to the request that
    /// produced it.
    pub generated_under: HashMap<String, AppliedView>,
    /// Sends delivered with a tool result, by the carrying call's key, in delivery order:
    /// `<message id>/<call id>` on OpenCode 2, which keeps no id of its own for a call
    /// and lets a model reuse a call id in a later step, and on Claude Code, whose call
    /// ids the host keys by the answer that made them; the call's id on Pi, whose
    /// provider ids are unique.
    pub delivered: HashMap<String, Vec<Delivered>>,
    /// For a user-role message a module's send delivered with a `speaks_for` mark, by
    /// message id: the agent whose words the message carries (llm-runner
    /// `message_marks`), with the agent's name when the send gave one. Mapping puts it
    /// on the entry (`Entry::speaks_for`) whatever the provider declared; what a provider
    /// is sent leaves it out unless the provider declared it at Setup
    /// ([`speaks_for_as_declared`]).
    pub speaks_for: HashMap<String, SpeaksFor>,
    /// OpenCode 2 parts the host omits, by stable message and part id.
    pub omitted: HashMap<String, HashSet<String>>,
    /// Pi assistant messages whose API supplies encrypted reasoning and whose stored
    /// ordinal is at or after the session's seal boundary.
    pub pi_encrypted: HashSet<String>,
    /// When messages that came from another harness were written, by message id. The file
    /// that the change of harness wrote can date them otherwise.
    pub written_at: HashMap<String, u64>,
    /// The message number after which a reply keeps its own section signs
    /// (`SessionRecord::signs_after`). It is only ever set behind every stored message, so
    /// no entry that was mapped before changes with it.
    pub signs_after: Option<u64>,
}

impl Known {
    /// How the reply with message number `ordinal` is cleaned of the numbers its model copied.
    pub(crate) fn reply(&self, ordinal: u64) -> reply_text::Cleaning {
        reply_text::Replies::cleaned(self.signs_after).at(ordinal)
    }

    /// When message `mid` was written, which its harness's file dates `stored`.
    pub(crate) fn written_at(&self, mid: &str, stored: u64) -> u64 {
        self.written_at.get(mid).copied().unwrap_or(stored)
    }
}

/// A host message that can't be mapped: the session's transcript can't be read as
/// entries until it is fixed or the session is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unreadable {
    /// The message's id, or its position when it has none.
    pub message: String,
    pub reason: &'static str,
}

/// Number the parts of `entries`, the entries after the latest marker's cut in
/// transcript order, starting one above that marker's `checkpoint`, the highest number
/// given before the cut. The view library
/// also recomputes each entry's checksum, which covers its parts' numbers.
pub fn number(checkpoint: u64, entries: &mut [Entry]) {
    cortexkit_compaction_view::tags::assign_tags(checkpoint, entries);
}

/// How many of `entry`'s parts [`number`] gives a number, by the contract's rule
/// (`cortexkit_compaction_view::tags::is_numbered`), without numbering them.
pub fn numbered_parts(entry: &Entry) -> u64 {
    entry
        .parts
        .iter()
        .filter(|part| cortexkit_compaction_view::tags::is_numbered(&entry.role, part))
        .count() as u64
}

/// Number the parts of all of a session's `entries` by position from 1, except that a
/// session moved here from another host numbers the parts after its first cut from one
/// above the move's checkpoint ([`views::Moved`]). The moved parts keep their
/// positional numbers, so their checksums are the same before and after the install.
/// When the cut's message is gone (a revert removed it), every entry is newer than the
/// moved history and is numbered above the checkpoint.
pub fn number_session(entries: &mut [Entry], moved: Option<&views::Moved>) {
    number_session_from(entries, moved, 0);
}

pub(crate) fn number_session_from(
    entries: &mut [Entry],
    moved: Option<&views::Moved>,
    tag_floor: u64,
) {
    number(tag_floor, entries);
    number_after_move(entries, moved);
}

pub(crate) fn number_after_move(entries: &mut [Entry], moved: Option<&views::Moved>) {
    let Some(moved) = moved else { return };
    let after = entries
        .iter()
        .position(|entry| entry.mid == moved.through)
        .map_or(0, |at| at + 1);
    number(moved.checkpoint, &mut entries[after..]);
}

/// An entry in compact form: its parts compacted, everything else, its checksum
/// included, unchanged, since the checksum covers the full parts.
pub fn compact(entry: &Entry) -> Entry {
    let mut compact = entry.clone();
    compact.parts = entry.parts.iter().map(Part::compact).collect();
    compact
}

/// Older providers see only the parts the model can see. Preserve the numbers
/// of those parts and hash the entry with the same parts the provider receives.
fn omissions_as_declared(entries: &[Entry], declared: bool) -> std::borrow::Cow<'_, [Entry]> {
    if declared
        || !entries
            .iter()
            .any(|entry| entry.parts.iter().any(|part| part.omitted))
    {
        return std::borrow::Cow::Borrowed(entries);
    }
    let mut projected = entries.to_vec();
    for entry in &mut projected {
        let before = entry.parts.len();
        entry.parts.retain(|part| !part.omitted);
        if before != entry.parts.len() {
            entry.digest = cortexkit_role_compaction::read::entry_digest(
                entry.role.clone(),
                entry.notice.as_ref(),
                &entry.parts,
            );
        }
    }
    std::borrow::Cow::Owned(projected)
}

/// `entry` as a provider that didn't declare `compaction-entry-speaks-for/v1` at its
/// last Setup is sent it: without the agent the entry carries words for (compaction
/// contract W1.4), so the entry is byte for byte what it was before the member existed.
/// The member is in no checksum, so nothing else about the entry changes.
pub fn speaks_for_as_declared(entry: &mut Entry, declared: bool) {
    if !declared {
        entry.speaks_for = None;
    }
}

/// Project entries for a provider without host-part support before page and notice
/// budgets are measured. These facts belong to no checksum or part digest.
pub fn host_parts_as_declared(entries: &[Entry], declared: bool) -> std::borrow::Cow<'_, [Entry]> {
    if declared || entries.iter().all(|entry| entry.host_parts.is_empty()) {
        return std::borrow::Cow::Borrowed(entries);
    }
    let mut legacy = entries.to_vec();
    for entry in &mut legacy {
        entry.host_parts.clear();
    }
    std::borrow::Cow::Owned(legacy)
}

/// Keep list emission off until read, display, and compaction readers are deployed. It is
/// on in tests and test-support builds; in a test-seams build (the harness module's
/// tests and the binary they launch) only once a test calls `test_seams::switch_on`.
pub(crate) fn serve_host_frame_lists() -> bool {
    #[cfg(any(test, feature = "test-support"))]
    return true;
    #[cfg(all(not(any(test, feature = "test-support")), feature = "test-seams"))]
    return crate::test_seams::on();
    #[cfg(not(any(test, feature = "test-support", feature = "test-seams")))]
    false
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrameFacts {
    Single(cortexkit_role_llm_runner::attribution::HostFrame),
    List(Vec<cortexkit_role_llm_runner::attribution::HostFrame>),
}

#[derive(Clone, Copy, Default)]
struct HostFrameDeclarations {
    single: bool,
    list: bool,
}

/// Apply the provider's independent host-frame declarations before measuring reply bytes.
fn host_frames_as_declared(
    mut entries: std::borrow::Cow<'_, [Entry]>,
    declared: HostFrameDeclarations,
) -> std::borrow::Cow<'_, [Entry]> {
    if entries.iter().any(|entry| {
        (!declared.single && entry.host_frame.is_some())
            || (!declared.list && entry.host_frames.is_some())
    }) {
        for entry in entries.to_mut() {
            if !declared.single {
                entry.host_frame = None;
            }
            if !declared.list {
                if let Some(mut frames) = entry.host_frames.take() {
                    // The legacy member cannot represent part of a list.
                    if declared.single && frames.len() == 1 {
                        entry.host_frame = frames.pop();
                    }
                }
            }
        }
    }
    entries
}
