use super::{call_identity, Runner, SessionRecord};
use crate::agent_streams::{door::DoorError, kept_parts::Transcript};
use cortexkit_role_llm_runner::display::{DisplayRow, Limits};
use serde_json::Value;
use std::collections::BTreeMap;

/// If the runner still knows a held part's chat, use only facts recorded for the
/// exact message (or call). An older message does not inherit today's send or plan.
pub struct KeptPartFacts<'a> {
    runner: &'a Runner,
    reference: &'a str,
    session: Option<SessionRecord>,
    same_harness: bool,
}

impl Runner {
    pub fn kept_part_facts<'a>(
        &'a self,
        reference: &'a str,
        harness: &str,
        lifetime: &str,
    ) -> Result<KeptPartFacts<'a>, DoorError> {
        let session = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())
            .map_err(unavailable)?;
        if !session.as_ref().is_some_and(|session| {
            session.expired_at.is_none() && session.incarnation() == lifetime
        }) {
            return Err(DoorError::new(
                "fragment_gone",
                "the earlier part is no longer available",
            ));
        }
        let same_harness = session
            .as_ref()
            .is_some_and(|session| session.harness == harness);
        Ok(KeptPartFacts {
            runner: self,
            reference,
            session,
            same_harness,
        })
    }
}

impl KeptPartFacts<'_> {
    pub fn host_text_rules(&self) -> Option<u32> {
        self.session
            .as_ref()
            .filter(|_| self.same_harness)?
            .launch
            .host_text_rules
    }

    pub fn visit_step_ids(&self, mut visit: impl FnMut(&str)) -> Result<(), DoorError> {
        self.runner
            .store
            .snapshot(self.reference, |tx| {
                let mut query = tx.tx.prepare(
                "SELECT mid FROM harness_runner_entry WHERE session_ref=?1 AND mid GLOB 'step-*'
                 UNION ALL
                 SELECT id FROM harness_runner_imported_display
                 WHERE session_ref=?1 AND kind='message' AND id GLOB 'step-*'",
            )?;
                let mut rows = query.query([self.reference])?;
                while let Some(row) = rows.next()? {
                    let id: String = row.get(0)?;
                    visit(&id);
                }
                Ok(())
            })
            .map_err(unavailable)?;
        for id in self.excluded_host_messages() {
            visit(id);
        }
        Ok(())
    }

    pub fn excluded_host_messages(&self) -> impl Iterator<Item = &String> {
        self.session
            .iter()
            .flat_map(|session| session.excluded_message_ids())
    }

    pub fn excludes(&self, mid: &str) -> bool {
        self.session
            .as_ref()
            .is_some_and(|session| session.excluded_message_ids().contains(mid))
    }

    pub fn project(&self, profile: &str, mid: &str, body: &Value) -> Result<Projected, DoorError> {
        let mut row = Transcript::project(profile, body)?;
        let mut labels = BTreeMap::new();
        if mid.is_empty() {
            return Ok(Projected { row, labels });
        }
        let session = self.session.as_ref().filter(|_| self.same_harness);

        let steer = match session {
            Some(session) => self
                .runner
                .steer_row(self.reference, session, mid, body)
                .map_err(|_| {
                    DoorError::new("unavailable", "stored delivery facts were not readable")
                })?,
            None => None,
        };
        if let Some(steer) = &steer {
            row = steer
                .project(profile, body, Some(&Limits::new(0, 0, 0)))
                .map_err(|_| DoorError::new("unavailable", "a stored steer cannot be displayed"))?;
        }

        self.runner
            .store
            .snapshot(self.reference, |tx| {
                // A steer can be written during someone else's turn. Its recorded
                // delivery, not the turn or chat owner, is the source of the sender.
                let facts = if let Some(steer) = steer {
                    steer.facts
                } else {
                    tx.message_send_facts(mid)?
                };
                if facts.sender.is_some() {
                    row.sender = facts.sender;
                }
                row.notice = facts.marks.notice;
                if let Some(session) = session {
                    labels = call_identity::recorded_display_labels(
                        tx, session, profile, mid, body, &row,
                    )?;
                }
                Ok(())
            })
            .map_err(unavailable)?;
        Ok(Projected { row, labels })
    }
}

pub struct Projected {
    pub row: DisplayRow,
    pub labels: BTreeMap<String, String>,
}

fn unavailable(error: impl std::fmt::Display) -> DoorError {
    DoorError::new("unavailable", error.to_string())
}
