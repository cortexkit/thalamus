//! The compaction service's source for a session's stored lineage.
//!
//! A source is opened once per compaction operation and pins the lineage's entry count
//! and newest facts from one store snapshot; every later read is limited to those
//! entries, which never change within a lineage, so the operation sees one consistent
//! transcript even if the host appends meanwhile. Bodies are read only when a question
//! is about a specific message: the entries appended since the last step, a view's
//! witnesses, the newest entry for a notice, the parts a plan edits. A rebuild reads
//! every body through [`Tx::rebuild_entries`], which the cost tests count apart.
//!
//! Rendering and estimating a plan need the part shapes (tool output or text, and the
//! estimator's character count) of the messages its edits name. Those are stored with
//! each entry's fact row and found by message id, so naming an old message never reads
//! its body; within one operation each message's shapes are looked up once.
use super::store::compaction_facts::StoredFacts;
use super::*;
use crate::compaction::{
    opencode::{self, WrittenMarker},
    source::{EntrySource, LineageFacts, Lookup},
};
use std::borrow::Cow;
use thalamus_runner_core::compaction::{
    source::Source, store::Error as EngineError, Plan, Transcript,
};

/// A message's ordinal and part shapes, or `None` when the lineage has no such message.
type Shapes = Option<(u64, opencode::PartShapes)>;

pub(super) struct StoredLineage<'r> {
    store: &'r super::store::Store,
    session_ref: String,
    lineage: String,
    first: u64,
    base_chars: u64,
    count: u64,
    len: u64,
    last_mid: Option<String>,
    facts: StoredFacts,
    /// Bodies already read during this operation.
    bodies: Mutex<BTreeMap<u64, Value>>,
    /// Part shapes already looked up during this operation, by message id.
    shapes: Mutex<BTreeMap<String, Shapes>>,
    /// Whether each entry read so far was written by a tag-rendering run, by ordinal.
    writers: Mutex<BTreeMap<u64, bool>>,
    input: Option<Arc<WindowInput>>,
    /// For a Pi session: its rows are Pi journal entries, read through the contract's
    /// Pi projection, and plans are checked against Pi's harness.
    pi: Option<crate::compaction::pi::Pi>,
}

pub(super) struct WindowInput {
    pub lineage: String,
    pub first: u64,
    pub end: u64,
    pub entries: BTreeMap<u64, (Value, bool)>,
}

fn source_error(error: impl std::fmt::Display) -> EngineError {
    EngineError::Source(error.to_string())
}

impl<'r> StoredLineage<'r> {
    pub(super) fn with_input(mut self, input: Option<Arc<WindowInput>>) -> Self {
        self.input = input.filter(|input| {
            input.lineage == self.lineage && input.first == self.first && input.end == self.count
        });
        self
    }
    pub(super) fn open(
        store: &'r super::store::Store,
        session_ref: &str,
        lineage: &str,
    ) -> Result<Self, Error> {
        let (count, first, base_chars, last_mid, facts, len, pi) =
            store.snapshot(session_ref, |tx| {
                let pi = tx.session::<SessionRecord>()?.is_some_and(|session| {
                    crate::compaction::serializer_profile(&session.harness)
                        == Some(crate::compaction::PI_SERIALIZER_PROFILE)
                });
                let catalog = tx.entry_catalog(lineage)?;
                // A lineage that starts above 0 and stores nothing yet (a moved session's
                // adoption cut before its first batch) has no facts: the rows before its
                // first ordinal belong to no lineage.
                let facts = if catalog.entry_count > catalog.first_ordinal {
                    tx.compaction_facts(lineage, catalog.entry_count)?
                } else {
                    Default::default()
                };
                let base_chars = match catalog.first_ordinal.checked_sub(1) {
                    Some(at) => tx.chars_through(lineage, at)?.unwrap_or(0),
                    None => 0,
                };
                Ok((
                    catalog.entry_count,
                    catalog.first_ordinal,
                    base_chars,
                    catalog.last_mid,
                    facts,
                    tx.window_len(lineage)?,
                    pi,
                ))
            })?;
        Ok(Self {
            store,
            session_ref: session_ref.to_owned(),
            lineage: lineage.to_owned(),
            count,
            len,
            first,
            base_chars,
            last_mid,
            facts,
            bodies: Mutex::new(BTreeMap::new()),
            shapes: Mutex::new(BTreeMap::new()),
            writers: Mutex::new(BTreeMap::new()),
            input: None,
            pi: pi.then(crate::compaction::pi::Pi::default),
        })
    }

    /// Whether the turn of the entry at `ordinal` has completed: a later user message
    /// started a new run, or the newest entry is an assistant message that ended its run
    /// without an error and without asking for tools (see [`opencode::transcript`]).
    fn completed_turn(&self, ordinal: u64) -> bool {
        self.facts.settled || self.facts.turn_user.is_some_and(|user| ordinal < user)
    }

    /// Whether a plan that keeps the entry at `ordinal` must keep its signed reasoning
    /// as sent (see [`opencode::keeps_signed`]).
    fn keep_signed(&self, ordinal: u64) -> bool {
        let strips = self
            .facts
            .facts
            .model
            .as_ref()
            .is_some_and(|(_, model)| opencode::strips_open_tool_reasoning(model));
        opencode::keeps_signed(
            self.completed_turn(ordinal),
            self.facts.pair == Some(ordinal),
            strips,
        )
    }

    fn transcript(&self, ordinal: u64, message: &Value) -> Transcript {
        let tag_rendered = self
            .writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ordinal)
            .copied()
            .unwrap_or(false);
        if let Some(pi) = &self.pi {
            pi.note_row(message);
            return crate::compaction::pi::transcript_entry(
                ordinal,
                message,
                self.completed_turn(ordinal),
                self.keep_signed(ordinal),
                tag_rendered,
            );
        }
        opencode::transcript_entry(
            ordinal,
            message,
            self.completed_turn(ordinal),
            self.keep_signed(ordinal),
            tag_rendered,
        )
    }

    /// Check a stored body the way every compaction reader does, and remember whether
    /// its writing run rendered tags.
    fn checked(&self, entry: &super::store::entries::Entry) -> Result<Value, Error> {
        self.writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(entry.ordinal, entry.tag_rendered);
        Ok(super::compaction::entry(entry.ordinal, &entry.raw)?)
    }

    fn body(&self, ordinal: u64) -> Result<Option<Value>, Error> {
        if ordinal < self.first || ordinal >= self.count {
            return Ok(None);
        }
        if let Some(input) = &self.input {
            if let Some((message, writer)) = input.entries.get(&ordinal) {
                self.writers
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(ordinal, *writer);
                return Ok(Some(message.clone()));
            }
        }
        if let Some(message) = self
            .bodies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ordinal)
        {
            return Ok(Some(message.clone()));
        }
        let Some(entry) = self
            .store
            .snapshot(&self.session_ref, |tx| tx.entry_at(&self.lineage, ordinal))?
        else {
            return Ok(None);
        };
        let message = self.checked(&entry)?;
        self.bodies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(ordinal, message.clone());
        Ok(Some(message))
    }

    fn bodies_from(&self, from: u64) -> Result<Vec<(u64, Value)>, Error> {
        let from = from.max(self.first);
        if from >= self.count {
            return Ok(Vec::new());
        }
        if let Some(input) = &self.input {
            let mut writers = self.writers.lock().unwrap_or_else(|p| p.into_inner());
            return Ok(input
                .entries
                .range(from..self.count)
                .map(|(ordinal, (message, writer))| {
                    writers.insert(*ordinal, *writer);
                    (*ordinal, message.clone())
                })
                .collect());
        }
        {
            let bodies = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
            if (from..self.count).all(|ordinal| bodies.contains_key(&ordinal)) {
                return Ok(bodies
                    .range(from..self.count)
                    .map(|(ordinal, message)| (*ordinal, message.clone()))
                    .collect());
            }
        }
        let entries = self.store.snapshot(&self.session_ref, |tx| {
            tx.entry_range(&self.lineage, from, self.count)
        })?;
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            out.push((entry.ordinal, self.checked(&entry)?));
        }
        let mut bodies = self.bodies.lock().unwrap_or_else(|p| p.into_inner());
        for (ordinal, message) in &out {
            bodies.insert(*ordinal, message.clone());
        }
        Ok(out)
    }

    /// Look up the part shapes of every message `plan` edits that this operation has not
    /// looked up yet, through the fact rows' message-id index: one read per 256 messages.
    fn look_up_shapes(&self, plan: &Plan) -> Result<(), Error> {
        use thalamus_runner_core::compaction::Edit;
        let missing: std::collections::BTreeSet<&str> = {
            let known = self.shapes.lock().unwrap_or_else(|p| p.into_inner());
            plan.edits
                .iter()
                .filter_map(|edit| match edit {
                    Edit::PrependTag { mid, .. }
                    | Edit::RemovePart { mid, .. }
                    | Edit::ReplaceText { mid, .. }
                    | Edit::ReplacePart { mid, .. } => Some(mid.as_str()),
                    Edit::ReplaceRange { .. } => None,
                })
                .filter(|mid| !known.contains_key(*mid))
                .collect()
        };
        if missing.is_empty() {
            return Ok(());
        }
        let mids: Vec<&str> = missing.into_iter().collect();
        let found = self.store.snapshot(&self.session_ref, |tx| {
            tx.part_shapes_of(&self.lineage, &mids, self.count)
        })?;
        let mut known = self.shapes.lock().unwrap_or_else(|p| p.into_inner());
        for mid in &mids {
            known.entry((*mid).to_owned()).or_insert(None);
        }
        for (mid, ordinal, shapes) in found {
            if ordinal >= self.first {
                known.insert(mid, Some((ordinal, shapes)));
            }
        }
        Ok(())
    }

    /// The ordinal and part shapes of message `mid`, `None` when this lineage's first
    /// `count` entries hold no such message. Reads no body.
    fn shapes(&self, mid: &str) -> Result<Shapes, Error> {
        if let Some(known) = self
            .shapes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(mid)
        {
            return Ok(known.clone());
        }
        let found = self
            .store
            .snapshot(&self.session_ref, |tx| {
                tx.part_shapes_of(&self.lineage, &[mid], self.count)
            })?
            .into_iter()
            .next()
            .filter(|(_, ordinal, _)| *ordinal >= self.first)
            .map(|(_, ordinal, shapes)| (ordinal, shapes));
        self.shapes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(mid.to_owned(), found.clone());
        Ok(found)
    }

    fn chars_through(&self, ordinal: u64) -> Result<u64, Error> {
        self.store
            .snapshot(&self.session_ref, |tx| {
                tx.chars_through(&self.lineage, ordinal)
            })?
            .ok_or_else(|| "compaction facts missing below the catalog count".into())
    }
}

impl Source for StoredLineage<'_> {
    fn first(&self) -> Option<u64> {
        (self.count > self.first).then_some(self.first)
    }
    fn len(&self) -> usize {
        self.len as usize
    }
    fn mid_at_index(&self, index: usize) -> Result<Option<String>, EngineError> {
        match self.ordinal_at_index(index as u64).map_err(source_error)? {
            Some(ordinal) => self.mid_at(ordinal),
            None => Ok(None),
        }
    }
    fn last_mid(&self) -> Result<Option<String>, EngineError> {
        Ok((self.count > self.first)
            .then(|| self.last_mid.clone())
            .flatten())
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, EngineError> {
        if ordinal < self.first || ordinal >= self.count {
            return Ok(None);
        }
        if let Some(message) = self
            .bodies
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ordinal)
        {
            let id = if self.pi.is_some() {
                &message["id"]
            } else {
                &message["info"]["id"]
            };
            return Ok(id.as_str().map(str::to_owned));
        }
        self.store
            .snapshot(&self.session_ref, |tx| tx.entry_mid(&self.lineage, ordinal))
            .map_err(source_error)
    }
    fn entry_at(&self, ordinal: u64) -> Result<Option<Cow<'_, Transcript>>, EngineError> {
        Ok(self
            .body(ordinal)
            .map_err(source_error)?
            .map(|message| Cow::Owned(self.transcript(ordinal, &message))))
    }
    fn suffix(&self, from: usize) -> Result<Cow<'_, [Transcript]>, EngineError> {
        let ordinal = self
            .ordinal_at_index(from as u64)
            .map_err(source_error)?
            .unwrap_or(self.count);
        Ok(Cow::Owned(
            self.bodies_from(ordinal)
                .map_err(source_error)?
                .iter()
                .map(|(ordinal, message)| self.transcript(*ordinal, message))
                .collect(),
        ))
    }
    fn rebuild_snapshot(&self) -> Result<Cow<'_, [Transcript]>, EngineError> {
        if self.input.is_some() {
            let entries = self.bodies_from(self.first).map_err(source_error)?;
            super::store::entries::rebuild_from_input(entries.len());
            return Ok(Cow::Owned(
                entries
                    .iter()
                    .map(|(ordinal, message)| self.transcript(*ordinal, message))
                    .collect(),
            ));
        }
        let entries = self
            .store
            .snapshot(&self.session_ref, |tx| {
                tx.rebuild_entries(&self.lineage, self.count)
            })
            .map_err(source_error)?;
        let mut out = Vec::with_capacity(entries.len());
        for entry in entries {
            let message = self.checked(&entry).map_err(source_error)?;
            out.push(self.transcript(entry.ordinal, &message));
        }
        Ok(Cow::Owned(out))
    }
}

impl EntrySource for StoredLineage<'_> {
    fn step_harness(&self) -> crate::compaction::pi::StepHarness<'_> {
        match &self.pi {
            Some(pi) => crate::compaction::pi::StepHarness::Pi(pi),
            None => crate::compaction::pi::StepHarness::OpenCode,
        }
    }
    fn first_ordinal(&self) -> u64 {
        self.first
    }
    fn ordinal_at_index(&self, index: u64) -> Result<Option<u64>, Error> {
        if index >= self.len {
            return Ok(None);
        }
        if self.count - self.first == self.len {
            return Ok(Some(self.first + index));
        }
        self.store.snapshot(&self.session_ref, |tx| {
            tx.ordinal_at_index(&self.lineage, index as usize)
        })
    }
    fn messages(&self, from: u64) -> Result<Vec<(u64, Value)>, Error> {
        self.bodies_from(self.ordinal_at_index(from)?.unwrap_or(self.count))
    }
    fn message(&self, ordinal: u64) -> Result<Option<Value>, Error> {
        self.body(ordinal)
    }
    fn tag_rendered(&self, ordinal: u64) -> Result<bool, Error> {
        if let Some(bit) = self
            .writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ordinal)
        {
            return Ok(*bit);
        }
        // Reading the body records its writer bit.
        self.body(ordinal)?;
        Ok(self
            .writers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&ordinal)
            .copied()
            .unwrap_or(false))
    }
    fn facts(&self, count: u64) -> Result<LineageFacts, Error> {
        if count == 0 {
            return Ok(LineageFacts::default());
        }
        let end = self
            .ordinal_at_index(count.saturating_sub(1))?
            .map(|at| at + 1)
            .unwrap_or(self.count);
        let mut facts = if count >= self.len {
            self.facts.facts.clone()
        } else {
            self.store
                .snapshot(&self.session_ref, |tx| {
                    tx.compaction_facts(&self.lineage, end)
                })?
                .facts
        };
        facts.chars = facts.chars.saturating_sub(self.base_chars);
        Ok(facts)
    }
    fn host_after(&self, ordinal: u64) -> Result<Option<String>, Error> {
        let Some(last) = self.count.checked_sub(1) else {
            return Ok(None);
        };
        self.store.snapshot(&self.session_ref, |tx| {
            tx.host_entry_in(&self.lineage, ordinal.saturating_add(1), last, true)
        })
    }
    fn estimate(&self, plan: &Plan) -> Result<u64, Error> {
        self.look_up_shapes(plan)?;
        opencode::estimate_with(
            plan,
            self.count,
            self.facts.facts.chars.saturating_sub(self.base_chars),
            |from, to| {
                let from = from.max(self.first);
                if from >= to {
                    return Ok::<_, Error>(0);
                }
                let before = match from.checked_sub(1) {
                    Some(at) => self.chars_through(at)?,
                    None => 0,
                };
                Ok::<_, Error>(self.chars_through(to - 1)?.saturating_sub(before))
            },
            |mid, key| {
                let Ok(index) = key.parse::<usize>() else {
                    return Ok(None);
                };
                if index.to_string() != key {
                    return Ok(None);
                }
                Ok(self.shapes(mid)?.and_then(|(ordinal, shapes)| {
                    shapes.get(index).map(|(_, chars)| (ordinal, *chars))
                }))
            },
        )
    }
    fn render(
        &self,
        plan: &Plan,
        marker: Option<&WrittenMarker>,
    ) -> Result<Result<Vec<crate::bridge::shim::Edit>, &'static str>, Error> {
        if self.pi.is_some() {
            // Pi writes its own compaction entry at a cut, so no marker renders here.
            return Ok(crate::compaction::pi::render(plan));
        }
        self.look_up_shapes(plan)?;
        let mid_at = |ordinal: u64| -> Result<Option<String>, Error> {
            if ordinal >= self.count {
                return Ok(None);
            }
            match Source::mid_at(self, ordinal).map_err(|e| e.to_string())? {
                Some(mid) => Ok(Some(mid)),
                None => self
                    .store
                    .snapshot(&self.session_ref, |tx| tx.indexed_mid(ordinal)),
            }
        };
        let last = || -> Result<Option<(u64, String)>, Error> {
            Ok(self.count.checked_sub(1).zip(self.last_mid.clone()))
        };
        let part = |mid: &str, key: &str| -> Result<Option<(u32, bool)>, Error> {
            let Ok(index) = key.parse::<u32>() else {
                return Ok(None);
            };
            Ok(self
                .shapes(mid)?
                .and_then(|(_, shapes)| shapes.get(index as usize).map(|(tool, _)| (index, *tool))))
        };
        opencode::render_with(
            plan,
            &Lookup {
                first: self
                    .store
                    .snapshot(&self.session_ref, |tx| tx.window_cut(&self.lineage))?
                    .map(|cut| (cut.first_ordinal, cut.first_mid)),
                mid_at: &mid_at,
                last: &last,
                part: &part,
            },
            marker,
        )
    }
    fn marker_pair(
        &self,
        native_session: &str,
        tail: Option<&str>,
        now_ms: u64,
    ) -> Result<Option<(Value, Value)>, Error> {
        if self.pi.is_some() {
            // Pi appends its own compaction entry through the two-phase cut.
            return Ok(None);
        }
        let (Some(user), Some(pathed)) = (self.facts.marker_user, self.facts.path) else {
            return Ok(None);
        };
        let (Some(user), Some(pathed)) = (self.body(user)?, self.body(pathed)?) else {
            return Ok(None);
        };
        Ok(opencode::marker_pair_of(
            &user,
            &pathed,
            native_session,
            tail,
            now_ms,
        ))
    }
}
