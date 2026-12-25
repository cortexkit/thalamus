//! A request's note-size snapshot. Reading candidates precedes the compaction step;
//! selecting and counting them for each candidate render plan is entirely in memory.

use std::collections::{HashMap, HashSet};

use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::{part::PartBody, read::Entry};

use super::{unavailable, Runner, SessionRecord};
use crate::neutral::plan::{HostPlan, NoteSize};
use crate::runner::plan_notes::{listed, ListedNote, PlanNote};
use crate::runner::SendRecord;

struct Turn {
    live: bool,
    bytes: usize,
}

pub(super) struct Notes {
    plan: Vec<ListedNote>,
    turns: HashMap<String, Turn>,
}

impl Notes {
    pub(super) fn read(
        runner: &Runner,
        session_ref: &str,
        session: &SessionRecord,
        entries: &[Entry],
        preview: Option<&PlanNote>,
        model: &str,
        installing: bool,
    ) -> Result<Self, crate::runner::Refusal> {
        let mut plan = if installing {
            Vec::new()
        } else {
            listed(&session.change)
        };
        if let Some(note) = preview.filter(|note| {
            !installing
                && session
                    .change
                    .pending
                    .as_ref()
                    .is_some_and(|pending| pending.generation == note.generation)
                && !session.change.notes.iter().any(|listed| {
                    listed.after == note.after
                        && listed.texts == note.texts
                        && listed.lost_at_ms.is_none()
                })
        }) {
            plan.push(ListedNote {
                after: note.after.clone(),
                texts: note.texts.clone(),
            });
        }
        let ids: Vec<&str> = entries
            .iter()
            .flat_map(|entry| &entry.parts)
            .filter_map(|part| match &part.body {
                PartBody::Tool(tool) => tool.delivered(),
                _ => None,
            })
            .flatten()
            .filter_map(|delivered| delivered.send_id.as_deref())
            .collect();
        let sends: Vec<SendRecord> = runner
            .store
            .read(session_ref, |tx| tx.turn_note_sends_among(&ids))
            .map_err(|error| unavailable(format!("the request's notes are unreadable: {error}")))?;
        let turns = crate::runner::tool_result::landings(&sends, &session.lineage)
            .into_iter()
            .filter(|(send, _)| crate::runner::turn_notes::is_note(send))
            .map(|(send, landing)| {
                let ordered = send.ordered.as_ref().expect("a note is ordered");
                let supported = session.harness == crate::runner::host::CLAUDE_CODE
                    || crate::runner::turn_notes::note_mode(send)
                        != Some(cortexkit_role_llm_runner::delivery_order::Mode::TurnSystemCleared)
                    || !session.turn_notes.takes_none(Some(model));
                let text = landing
                    .rendered
                    .strip_prefix(crate::runner::tool_result::SEPARATOR)
                    .unwrap_or(&landing.rendered);
                (
                    send.send_id.clone(),
                    Turn {
                        live: ordered.turn_note_skipped.is_none() && supported,
                        bytes: text.len(),
                    },
                )
            })
            .collect();
        Ok(Self { plan, turns })
    }

    /// The notes this plan renders, in UTF-8 bytes, together with the historical JSON
    /// text to remove from the estimate. The entries themselves are never changed.
    pub(super) fn size(&self, entries: &[Entry], plan: &HostPlan) -> NoteSize {
        if self.plan.is_empty() && self.turns.is_empty() {
            return NoteSize::default();
        }
        let covered = plan
            .through
            .as_ref()
            .and_then(|mid| entries.iter().find(|entry| &entry.mid == mid))
            .map(|entry| entry.ordinal);
        let kept = |entry: &Entry, part: Option<&str>| match plan
            .items
            .iter()
            .find(|item| matches!(item, PlanItem::Entry { mid, .. } if mid == &entry.mid))
        {
            Some(PlanItem::Entry { parts, .. }) => {
                part.is_none_or(|id| parts.iter().any(|part| part.id == id))
            }
            _ => covered.is_none_or(|through| entry.ordinal > through),
        };
        let mut size = NoteSize::default();
        for note in &self.plan {
            if entries
                .iter()
                .any(|entry| entry.mid == note.after && kept(entry, None))
            {
                let bytes = note.texts.iter().map(String::len).sum::<usize>();
                size.bytes += bytes;
                size.persistent_bytes += bytes;
            }
        }
        if self.turns.is_empty() {
            return size;
        }
        let mut counted = HashSet::new();
        for item in &plan.items {
            let PlanItem::Entry { parts, .. } = item else {
                continue;
            };
            for ride in parts.iter().flat_map(|part| &part.rides) {
                let Some(id) = ride.delivered.send_id.as_deref() else {
                    continue;
                };
                if let Some(note) = self.turns.get(id).filter(|note| note.live) {
                    if counted.insert(id) {
                        size.bytes += note.bytes;
                    }
                }
            }
        }
        for entry in entries {
            for part in &entry.parts {
                let PartBody::Tool(tool) = &part.body else {
                    continue;
                };
                if !tool
                    .delivered()
                    .unwrap_or_default()
                    .iter()
                    .any(|delivered| {
                        delivered
                            .send_id
                            .as_ref()
                            .is_some_and(|id| self.turns.contains_key(id))
                    })
                    || !kept(entry, Some(&part.id))
                {
                    continue;
                }
                for delivered in tool.delivered().unwrap_or_default() {
                    if delivered
                        .send_id
                        .as_ref()
                        .is_some_and(|id| self.turns.contains_key(id))
                    {
                        if let Some(text) = &delivered.text {
                            // Keep the empty string's quotes and all delivery metadata;
                            // only its JSON-escaped text payload leaves the history count.
                            size.history_bytes +=
                                serde_json::to_string(text).expect("a string encodes").len() - 2;
                        }
                    }
                }
            }
        }
        size
    }
}
