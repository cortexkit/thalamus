//! What a person's stop leaves in a session file, and how the chat goes on without it: neither
//! the unfinished answer nor a word about the stop reaches the model again
//! ([`crate::runner::stopped_reply`]).
//!
//! When a turn is stopped, Claude Code writes the part of the answer that had arrived as an
//! answer of its own, and after it a user row holding an interrupt marker
//! ([`super::host_parts`]). Both go into every later request: the unfinished answer as a
//! message, and the marker merged with the user messages next to it. Read from 2.1.358, for a
//! stop at each point of an answer:
//!
//! | Stopped | The next request |
//! |---|---|
//! | before the first finished block | one user message: the stopped prompt, the marker, the next prompt |
//! | later | the unfinished answer, then one user message: the marker, the next prompt |
//! | after a call of the answer ran | the answer, then one user message: the call's result, the marker, the next prompt |
//!
//! When the chat's process has ended before the next prompt, the new one first writes an answer
//! of its own, "No response requested.", behind the marker. It sends that too, so the marker's
//! message ends before it and the next prompt is a message of its own.
//!
//! The chat has neither the unfinished answer nor the marker, and the model isn't told of the
//! stop. The runner decides that for each stop when it ends the run, and keeps the answer's
//! message id and the marker row's uuid with the session. Stops it decided nothing about, like
//! those before this version, stay in the history and in the requests as they are.
//!
//! So a merged message stands for the messages it was made of ([`Part`]), and an
//! unfinished answer for none. The history names them so, and the gateway sends them so
//! (`gateway::stopped`): a prompt that was sent once keeps its bytes and its number.
use super::host_parts::{self, merged};
use super::index::Source;
use super::{as_blocks, message_hash, unhex, Hash, Journal, JournalError, Span};
use cortexkit_role_llm_runner::display::host_codes;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// A stop at the end of the file that nothing was decided about yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UndecidedStop {
    /// The uuid of the marker's row.
    pub marker: String,
    /// The message id of the answer that the stop left unfinished, when some of it was
    /// written.
    pub reply: Option<String>,
}

/// One message of the chat inside a message Claude Code sends: which of its blocks, and which
/// of them end in a line feed that Claude Code added when it merged them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    pub hash: Hash,
    pub blocks: Vec<usize>,
    pub trims: Vec<usize>,
}

/// What the gateway takes out at one message of a request.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cut {
    /// The answer right before it goes.
    pub unfinished: bool,
    /// The messages of the chat it stands for.
    pub parts: Vec<Part>,
}

/// An interrupt marker's row.
struct Row {
    uuid: String,
    /// How many requests the file held before it.
    requests: usize,
}

#[derive(Default)]
pub(super) struct Stops {
    /// The answers and marker rows that the runner left out of the chat.
    left_out: HashSet<String>,
    /// The interrupt rows, by the byte offset of their line.
    rows: HashMap<u64, Row>,
    /// Interrupt rows that stay, as the runner said while this reader was open.
    stay: HashSet<String>,
    /// The user rows with a left-out marker that a new process wrote its own answer behind,
    /// until the model answers.
    answered_by_host: Vec<Span>,
    /// What the messages holding a left-out marker stand for, by the hash Claude Code gives
    /// them.
    messages: HashMap<Hash, Vec<Part>>,
    /// Each unfinished answer that a request carries, with the message after it, by hash. The
    /// answer alone doesn't tell: another one can have the same words and stay.
    unfinished: HashSet<(Hash, Hash)>,
}

impl Stops {
    /// A row of host text was read: remember it when it is an interrupt marker's.
    pub(super) fn note_row(&mut self, entry: &Value, code: &str, span: Span, requests: usize) {
        if [
            host_codes::INTERRUPTED,
            host_codes::INTERRUPTED_FOR_TOOL_USE,
        ]
        .contains(&code)
        {
            if let Some(uuid) = entry["uuid"].as_str() {
                let uuid = uuid.to_owned();
                self.rows.insert(span.offset, Row { uuid, requests });
            }
        }
    }

    /// The row at `span` is a marker that the chat leaves out.
    fn marks(&self, span: &Span) -> bool {
        self.rows
            .get(&span.offset)
            .is_some_and(|row| self.left_out.contains(&row.uuid))
    }

    /// A new process wrote an answer of its own behind the user rows `rows`.
    ///
    /// Only a stop that was decided by a version that knows this counts
    /// ([`also_in_a_new_process`]). An older one sent the model what the stop left again once the
    /// module had restarted, and taking it out now would change requests whose start the provider
    /// has cached.
    pub(super) fn host_answered(&mut self, rows: &[Span]) {
        let decided = |span: &Span| {
            self.rows
                .get(&span.offset)
                .is_some_and(|row| self.left_out.contains(&also_in_a_new_process(&row.uuid)))
        };
        if rows.iter().any(decided) {
            self.answered_by_host = rows.to_vec();
        }
    }

    /// The model answered: every user row before is settled.
    pub(super) fn model_answered(&mut self) {
        self.answered_by_host.clear();
    }

    /// The messages of the chat that message `hash` of a request, with message `after` after
    /// it, stands for, when a stop decided that: none for an unfinished answer. `None` for
    /// any other message.
    pub(super) fn stands_for(&self, hash: Hash, after: Option<Hash>) -> Option<Vec<Hash>> {
        if self.left_out.is_empty() {
            return None;
        }
        if let Some(parts) = self.messages.get(&hash) {
            return Some(parts.iter().map(|part| part.hash).collect());
        }
        after
            .is_some_and(|after| self.unfinished.contains(&(hash, after)))
            .then(Vec::new)
    }

    /// Whether any message of a request stands for something else than itself.
    pub(super) fn any(&self) -> bool {
        !self.messages.is_empty()
    }
}

/// What the chat's list of left-out ids holds beside marker row `marker` when the stop is taken
/// out also where a new process answered it. An older version finds no row by this name.
pub(crate) fn also_in_a_new_process(marker: &str) -> String {
    format!("{marker}/new-process")
}

impl Journal {
    /// This reader, for a chat that leaves out the answers and rows `ids`.
    pub(crate) fn leaving_out(mut self, ids: impl IntoIterator<Item = String>) -> Self {
        self.stops.left_out = ids.into_iter().collect();
        self
    }

    /// The chat leaves out `ids` too from now on. Answers `false` when a request that already
    /// carried one of them has an answer: then the file has to be read again from its start.
    pub(crate) fn leave_out(&mut self, ids: impl IntoIterator<Item = String>) -> bool {
        let new: HashSet<String> = ids
            .into_iter()
            .filter(|id| !self.stops.left_out.contains(id))
            .collect();
        let requests = self.index.request_count();
        let past = !new.is_empty()
            && self
                .stops
                .rows
                .values()
                .any(|row| row.requests < requests && new.contains(&row.uuid));
        self.stops.left_out.extend(new);
        if past && self.stop_is_open() {
            self.take_stop();
            self.reindex_open();
            return true;
        }
        !past
    }

    /// Whether the chat leaves out answer or row `id`.
    pub(crate) fn leaves_out(&self, id: &str) -> bool {
        self.stops.left_out.contains(id)
    }

    /// The runner said that the marker row `uuid` stays in the chat.
    pub(crate) fn keep_stop(&mut self, uuid: String) {
        self.stops.stay.insert(uuid);
    }

    /// The newest marker row after the newest answer that no request carried yet.
    fn newest_stop(&self, wanted: impl Fn(&str) -> bool) -> Option<&str> {
        let requests = self.index.request_count();
        self.user_stretch
            .iter()
            .rev()
            .filter_map(|span| self.stops.rows.get(&span.offset))
            .filter(|row| row.requests == requests)
            .map(|row| row.uuid.as_str())
            .find(|uuid| wanted(uuid))
    }

    /// A stop that no request carried yet and that the runner didn't decide about.
    pub(crate) fn undecided_stop(&self) -> Result<Option<UndecidedStop>, JournalError> {
        let undecided =
            |uuid: &str| !self.stops.left_out.contains(uuid) && !self.stops.stay.contains(uuid);
        let Some(marker) = self.newest_stop(undecided) else {
            return Ok(None);
        };
        let reply = self
            .latest_request()
            .and_then(|request| self.index.reply_id(request))
            .filter(|mid| !self.stops.left_out.contains(*mid));
        let reply = match reply {
            Some(mid) => self.is_unfinished(mid)?.then(|| mid.to_owned()),
            None => None,
        };
        Ok(Some(UndecidedStop {
            marker: marker.to_owned(),
            reply,
        }))
    }

    /// The file holds the marker row of the turn that ended last. While the next turn already
    /// runs (`next_runs`), its first request may carry that row.
    pub(crate) fn stop_is_written(&self, next_runs: bool) -> bool {
        let requests = self.index.request_count();
        let carried = || {
            let mut rows = self.stops.rows.values();
            rows.any(|row| row.requests + 1 == requests)
        };
        self.newest_stop(|_| true).is_some() || (next_runs && carried())
    }

    /// Whether Claude Code wrote answer `mid` without the reason it ended for: it was stopped
    /// before the provider had told one.
    fn is_unfinished(&self, mid: &str) -> Result<bool, JournalError> {
        let Some(last) = self.index.rows_of_answer(mid).and_then(<[Span]>::last) else {
            return Ok(false);
        };
        let row = self.read_line(&mut self.open()?, *last)?;
        Ok(row["message"]["stop_reason"].is_null() && row["isApiErrorMessage"] != true)
    }

    /// The newest request's answer isn't part of the chat.
    pub(super) fn reply_left_out(&self) -> bool {
        self.latest_request()
            .and_then(|request| self.index.reply_id(request))
            .is_some_and(|mid| self.stops.left_out.contains(mid))
    }

    /// A request was read: when it is the first after a stop, its last user message holds the
    /// marker, merged with the rows next to it.
    pub(super) fn take_stop(&mut self) {
        if !self.stop_is_open() {
            return;
        }
        let Ok(path) = &self.latest else { return };
        let role = |hash| self.index.message(hash).map(|message| message.role);
        let mut path = &path[..];
        if self.stops_in(&self.user_stretch).is_none() {
            // The marker's message stands before the new process's own answer.
            let answer = path
                .iter()
                .rposition(|hash| role(hash) == Some("assistant"));
            path = &path[..answer.unwrap_or(0)];
        }
        // Claude Code can send an effort control after the prompt.
        let Some(at) = path.iter().rposition(|hash| role(hash) != Some("system")) else {
            return;
        };
        let (whole, before) = (path[at], at.checked_sub(1).map(|at| path[at]));
        match self.resolve_stop(whole, before) {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(target: "claude_code", file = %self.path.display(),
                    "a message after a stopped answer isn't made of the rows around it; it keeps Claude Code's sentence about the stop");
            }
            Err(error) => {
                tracing::warn!(target: "claude_code", file = %self.path.display(), %error,
                    "the rows around a stopped answer couldn't be read; its message keeps Claude Code's sentence about the stop");
            }
        }
        let carried_at = self
            .index
            .last_request()
            .and_then(|last| last.started_at_ms);
        let parts: Vec<Hash> = self
            .stops
            .messages
            .get(&self.named(whole))
            .into_iter()
            .flatten()
            .map(|part| part.hash)
            .collect();
        for (hash, at) in parts.iter().zip(std::iter::repeat(carried_at)) {
            if let Some(at) = at {
                self.index.carry(hash, at);
            }
        }
    }

    /// A left-out marker stands among the newest user rows, so the message made of them holds
    /// it.
    pub(crate) fn stop_is_open(&self) -> bool {
        self.stopped_rows().is_some()
    }

    /// The newest user rows that hold a left-out marker, which the model hasn't answered yet.
    fn stopped_rows(&self) -> Option<&[Span]> {
        self.stops_in(&self.user_stretch)
            .or_else(|| self.stops_in(&self.stops.answered_by_host))
    }

    /// `rows`, when a left-out marker is among them.
    fn stops_in<'a>(&self, rows: &'a [Span]) -> Option<&'a [Span]> {
        rows.iter()
            .any(|span| self.stops.marks(span))
            .then_some(rows)
    }

    /// The hash the chat knows a request's message by.
    fn named(&self, hash: Hash) -> Hash {
        self.restart_continuations
            .as_ref()
            .map_or(hash, |aliases| aliases.original(hash))
    }

    /// Find out what message `whole` of a request, sent right after `before`, stands for, from
    /// the newest user rows. Answers whether it is known.
    fn resolve_stop(&mut self, whole: Hash, before: Option<Hash>) -> Result<bool, JournalError> {
        let whole = self.named(whole);
        let known = self.stops.messages.contains_key(&whole);
        if !self.stop_is_open() {
            return Ok(known);
        }
        let Some((starts_with_marker, found)) = self.traced_stop(&whole)? else {
            return Ok(known);
        };
        if let Some(before) = before.map(|before| self.named(before)) {
            let left_out = self
                .index
                .answers_of(&before)
                .any(|mid| self.stops.left_out.contains(mid));
            if starts_with_marker && left_out {
                self.stops.unfinished.insert((before, whole));
            }
        }
        if known {
            return Ok(true);
        }
        let mut parts = Vec::with_capacity(found.len());
        for (part, row) in found {
            if let Some(row) = row {
                self.add_message(part.hash, "user", Source::Rows(&[row]));
            }
            parts.push(part);
        }
        self.stops.messages.insert(whole, parts);
        Ok(true)
    }

    /// Take the message `whole` apart into the rows it was merged from, without the left-out
    /// markers: whether it begins with such a marker, and each message it stands for, with its
    /// row when it was made of one. `None` when no merge of the rows has its hash.
    ///
    /// Rows that Claude Code already sent as one message stay one, so that the message keeps
    /// its number; others are messages of their own.
    #[allow(clippy::type_complexity)]
    fn traced_stop(
        &self,
        whole: &Hash,
    ) -> Result<Option<(bool, Vec<(Part, Option<Span>)>)>, JournalError> {
        let stretch = self.stopped_rows().unwrap_or_default();
        let mut file = self.open()?;
        let mut rows = Vec::with_capacity(stretch.len());
        for span in stretch {
            let line = self.read_line(&mut file, *span)?;
            rows.push((*span, as_blocks(&line["message"]["content"])));
        }
        let marked: Vec<bool> = rows
            .iter()
            .map(|(span, _)| self.stops.marks(span))
            .collect();
        let (Some(first), Some(last)) = (
            marked.iter().position(|marked| *marked),
            marked.iter().rposition(|marked| *marked),
        ) else {
            return Ok(None);
        };
        let tagged = |range: std::ops::Range<usize>| {
            merged(range.map(|row| (row, rows[row].1.clone())).collect())
        };
        let hash_of = |blocks: Vec<Value>| {
            unhex(&message_hash(&json!({"role": "user", "content": blocks})))
                .expect("a message's hash is one")
        };
        let bodies = |blocks: &[(usize, Value)]| blocks.iter().map(|(_, b)| b.clone()).collect();
        let Some((start, end, blocks)) = (0..=first)
            .flat_map(|start| (last + 1..=rows.len()).rev().map(move |end| (start, end)))
            .map(|(start, end)| (start, end, tagged(start..end)))
            .find(|(_, _, blocks)| hash_of(bodies(blocks)) == *whole)
        else {
            return Ok(None);
        };
        let mut parts = Vec::new();
        let mut group = start;
        for row in (start..end).filter(|row| marked[*row]).chain([end]) {
            let rows_of = std::mem::replace(&mut group, row + 1)..row;
            if rows_of.is_empty() {
                continue;
            }
            let together = hash_of(bodies(&tagged(rows_of.clone())));
            let sent_once = rows_of.len() > 1 && self.index.carried(&together).is_some();
            let messages: Vec<_> = if sent_once {
                vec![rows_of]
            } else {
                rows_of.map(|row| row..row + 1).collect()
            };
            for message in messages {
                let own = tagged(message.clone());
                let at: Vec<usize> = (0..blocks.len())
                    .filter(|at| message.contains(&blocks[*at].0))
                    .collect();
                let trims = at
                    .iter()
                    .zip(&own)
                    .filter(|(at, (_, own))| blocks[**at].1 != *own)
                    .map(|(at, _)| *at)
                    .collect();
                let part = Part {
                    hash: hash_of(bodies(&own)),
                    blocks: at,
                    trims,
                };
                let row = (message.len() == 1).then(|| rows[message.start].0);
                parts.push((part, row));
            }
        }
        Ok(Some((marked[start], parts)))
    }

    /// What goes at message `hash` of a request that Claude Code sends right after `before`.
    /// `None` for a message that holds no left-out marker. The newest one is told from its
    /// rows, before the file holds its request.
    pub(crate) fn stop_cut(
        &mut self,
        hash: &str,
        before: Option<&str>,
    ) -> Result<Option<Cut>, JournalError> {
        let Some(whole) = unhex(hash) else {
            return Ok(None);
        };
        let before = before.and_then(unhex);
        self.resolve_stop(whole, before)?;
        let whole = self.named(whole);
        let before = before.map(|before| self.named(before));
        Ok(self.stops.messages.get(&whole).map(|parts| Cut {
            unfinished: before
                .is_some_and(|before| self.stops.unfinished.contains(&(before, whole))),
            parts: parts.clone(),
        }))
    }
}

/// Whether `message`, a message of a request, holds the text of an interrupt marker as a block
/// of its own, whoever wrote it.
pub(crate) fn holds_interrupt(message: &Value) -> bool {
    message["role"] == "user"
        && message["content"].as_array().is_some_and(|blocks| {
            blocks.iter().any(|block| {
                matches!(
                    host_parts::marker_block(block),
                    Some(host_codes::INTERRUPTED | host_codes::INTERRUPTED_FOR_TOOL_USE)
                )
            })
        })
}

#[cfg(test)]
mod tests;
