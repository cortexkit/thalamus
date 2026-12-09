use std::borrow::Cow;

use cortexkit_role_compaction::part::{PartBody, ToolStatus};
use serde_json::Value;

use super::{Compaction, Entry, HashMap, HashSet, Mutex, Route};
use crate::neutral::opencode2::omitted::{ran, replay_omissions};
use crate::neutral::store::{Decision, OmissionWrite, PartDecision, Reseed};
use crate::neutral::views::WindowBase;

#[derive(Default)]
pub(super) struct Declarations {
    sessions: Mutex<HashMap<String, Declaration>>,
    next: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct Declaration {
    latest: Option<bool>,
    staged: Option<(u64, bool)>,
}

impl Declarations {
    pub(super) fn forget(&self, session_ref: &str) {
        self.sessions.lock().unwrap().remove(session_ref);
    }

    pub(super) fn declared(&self, session_ref: &str) -> Option<bool> {
        let sessions = self.sessions.lock().unwrap();
        let state = sessions.get(session_ref)?;
        state.staged.map(|(_, declared)| declared).or(state.latest)
    }

    pub(super) fn token(&self, session_ref: &str) -> Option<u64> {
        self.sessions
            .lock()
            .unwrap()
            .get(session_ref)?
            .staged
            .map(|(token, _)| token)
    }

    pub(super) fn complete(&self, session_ref: &str, token: u64, ready: bool) {
        let mut sessions = self.sessions.lock().unwrap();
        let Some(state) = sessions.get_mut(session_ref) else {
            return;
        };
        if let Some((_, declared)) = state.staged.filter(|(current, _)| *current == token) {
            state.staged = None;
            if ready {
                state.latest = Some(declared);
            } else if state.latest.is_none() {
                sessions.remove(session_ref);
            }
        }
    }

    pub(super) fn project<'a>(&self, session_ref: &str, entries: &'a [Entry]) -> Cow<'a, [Entry]> {
        crate::neutral::omissions_as_declared(entries, self.declared(session_ref) == Some(true))
    }
}

/// Drop the in-flight declaration on any exit that didn't complete Setup.
pub(crate) struct Staged<'a> {
    declarations: &'a Declarations,
    session_ref: &'a str,
    token: u64,
}

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        self.declarations
            .complete(self.session_ref, self.token, false);
    }
}

impl Compaction {
    pub(crate) async fn stage_omitted_setup<'a>(
        &'a self,
        session_ref: &'a str,
        route: &dyn Route,
        now_ms: u64,
        forced: bool,
    ) -> Result<Option<Staged<'a>>, String> {
        if !forced {
            let _guard = self.lock(session_ref).lock_owned().await;
            let stored = self.load(session_ref)?;
            if stored.setup.ready || stored.setup.failed_at_ms.is_some_and(|at| at >= now_ms) {
                return Ok(None);
            }
        }
        let declared = route.provides_omitted_parts().await.unwrap_or(false);
        let mut sessions = self.omitted.sessions.lock().unwrap();
        let state = sessions.entry(session_ref.to_owned()).or_default();
        if state.staged.is_some() {
            return Ok(None);
        }
        let token = self
            .omitted
            .next
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        state.staged = Some((token, declared));
        Ok(Some(Staged {
            declarations: &self.omitted,
            session_ref,
            token,
        }))
    }

    pub(crate) fn has_omitted_declaration(&self, session_ref: &str) -> bool {
        self.omitted.declared(session_ref).is_some()
    }

    pub(crate) fn recorded_omissions(
        &self,
        session_ref: &str,
        mids: &[&str],
    ) -> Result<HashMap<String, HashSet<String>>, String> {
        self.store
            .omitted_parts(session_ref, mids)
            .map_err(|error| error.to_string())
    }

    /// Decide for rows known to be final, with the window already numbered. Every part of
    /// a row in `left_behind` is omitted: the host's requests leave out the whole message.
    /// A decision and any resulting notice obligation commit together.
    pub(crate) async fn decide_omissions(
        &self,
        session_ref: &str,
        candidates: &HashMap<&str, &Value>,
        left_behind: &HashSet<&str>,
        entries: &mut [Entry],
        base: Option<&WindowBase>,
        lineage: Option<&str>,
    ) -> Result<(bool, bool), String> {
        if candidates.is_empty() {
            return Ok((false, false));
        }
        let _guard = self.lock(session_ref).lock_owned().await;
        let Some(declared) = self.omitted.declared(session_ref) else {
            return Ok((false, false));
        };
        let ids: Vec<_> = candidates.keys().copied().collect();
        let stored = self
            .store
            .part_decisions(session_ref, &ids)
            .map_err(|error| error.to_string())?;
        let highest = self
            .store
            .highest_number(session_ref)
            .map_err(|error| error.to_string())?
            .unwrap_or(0);
        let views = self.views(session_ref)?;
        let tag_floor = views.import_tag_floor.unwrap_or(0);
        let mut previous = base.map_or(tag_floor, |base| base.checkpoint);
        let mut decisions = Vec::new();
        let mut changed_from: Option<u64> = None;
        let mut renumber_from = None;
        for (position, entry) in entries.iter_mut().enumerate() {
            let row = candidates.get(entry.mid.as_str());
            let left = declared && left_behind.contains(entry.mid.as_str());
            let omitted = row
                .filter(|_| declared && !left)
                .map(|row| replay_omissions(row));
            let old = stored.get(&entry.mid);
            for part in &mut entry.parts {
                let number = part.tag.unwrap_or(previous.saturating_add(1));
                previous = part.tag.unwrap_or(previous);
                let Some(row) = row else { continue };
                let old = old.and_then(|parts| parts.get(&part.id)).copied();
                let decision = match old {
                    Some(decision @ (Decision::Kept | Decision::Omitted)) => decision,
                    _ => {
                        let index = part.id.parse::<usize>().ok();
                        if declared
                            && !left
                            && old == Some(Decision::Running)
                            && matches!(&part.body, PartBody::Tool(tool) if tool.status == ToolStatus::Running)
                        {
                            // An abandoned row can still hold an unfinished call until
                            // OpenCode closes it at the start of the next turn.
                            continue;
                        }
                        let mut may_omit = number > highest
                            && (left
                                || index.is_some_and(|index| {
                                    omitted
                                        .as_ref()
                                        .is_some_and(|parts| parts.get(index) == Some(&true))
                                        && (old != Some(Decision::Running)
                                            || !ran(&row["content"][index]))
                                }));
                        if may_omit && highest > 0 {
                            // A history rewrite can place the same part at another
                            // position. Its earlier number still protects its identity.
                            may_omit = !self
                                .store
                                .part_was_rendered(session_ref, &entry.mid, &part.id)
                                .map_err(|error| error.to_string())?;
                        }
                        let decision = if may_omit {
                            Decision::Omitted
                        } else {
                            Decision::Kept
                        };
                        if decision == Decision::Omitted && old == Some(Decision::Running) {
                            changed_from = Some(
                                changed_from.map_or(entry.ordinal, |from| from.min(entry.ordinal)),
                            );
                        }
                        decisions.push((entry.mid.clone(), part.id.clone(), decision));
                        decision
                    }
                };
                if decision == Decision::Omitted && !part.omitted {
                    part.omitted = true;
                    renumber_from.get_or_insert((position, number));
                }
            }
        }
        if renumber_from.is_some() {
            match base {
                Some(base) => crate::neutral::number(base.checkpoint, entries),
                None => {
                    crate::neutral::number_session_from(entries, views.moved.as_ref(), tag_floor)
                }
            }
        }
        if !decisions.is_empty() {
            let mut stored = self.load(session_ref)?;
            if let Some(from) = changed_from {
                stored.outbox.changed_from(from);
            }
            let decisions: Vec<_> = decisions
                .iter()
                .map(|(mid, part, decision)| (mid.as_str(), part.as_str(), *decision))
                .collect();
            let suffix: Vec<_> = renumber_from.map_or_else(Vec::new, |(position, _)| {
                entries[position..]
                    .iter()
                    .map(|entry| {
                        let mut tags = entry.parts.iter().filter_map(|part| part.tag);
                        let range = tags
                            .next()
                            .map(|low| (low, tags.next_back().unwrap_or(low)));
                        (entry.mid.clone(), range)
                    })
                    .collect()
            });
            let reseed = lineage
                .zip(renumber_from)
                .map(|(lineage, (_, first_number))| Reseed {
                    lineage,
                    first_number,
                    messages: &suffix,
                });
            self.store
                .save_omissions(
                    session_ref,
                    &mut stored,
                    OmissionWrite {
                        parts: &decisions,
                        reseed,
                    },
                )
                .map_err(|error| error.to_string())?;
        }
        Ok((renumber_from.is_some(), changed_from.is_some()))
    }

    pub(super) fn observe_omission_parts(
        &self,
        session_ref: &str,
        entries: &[Entry],
    ) -> Result<(), String> {
        let observations = self.omission_observations(session_ref, entries);
        self.store
            .observe_parts(session_ref, &observations)
            .map_err(|error| error.to_string())
    }

    pub(super) fn omission_observations<'a>(
        &self,
        session_ref: &str,
        entries: &'a [Entry],
    ) -> Vec<PartDecision<'a>> {
        use cortexkit_role_compaction::read::Role;
        if self.omitted.declared(session_ref).is_none() {
            return Vec::new();
        }
        entries.iter().filter(|entry| entry.role == Role::Assistant)
            .flat_map(|entry| entry.parts.iter().filter(|part| !part.omitted).map(|part| {
                let decision = if matches!(&part.body, PartBody::Tool(tool) if tool.status == ToolStatus::Running) {
                    Decision::Running
                } else {
                    Decision::Kept
                };
                (entry.mid.as_str(), part.id.as_str(), decision)
            })).collect()
    }
}
