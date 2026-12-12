//! Display facts for a send the host wrapped inside a running turn.
//!
//! The wrapper alone proves nothing. Only an exact match to a send that landed at
//! this entry as a step can change how readers attribute the message. The body and
//! its stored part identities remain unchanged.

use super::store::{entry_codec, records::SendFacts, Tx};
use super::{Refusal, Runner, SessionRecord};
use crate::neutral::FrameFacts;
use cortexkit_role_llm_runner::attribution::HostFrame;
use cortexkit_role_llm_runner::display::{self, DisplayRow, ProjectionFacts};
use cortexkit_role_llm_runner::read::HostPart;
use serde_json::Value;
use thalamus_harness::ledger::delivery_text_sha256;

pub(super) struct SteerRow {
    pub frames: FrameFacts,
    pub facts: SendFacts,
}

impl SteerRow {
    pub fn project(
        &self,
        profile: &str,
        message: &Value,
        limits: Option<&display::Limits>,
    ) -> Result<DisplayRow, Refusal> {
        let facts = ProjectionFacts::default();
        let facts = match &self.frames {
            FrameFacts::Single(frame) => facts.with_host_frame(frame),
            FrameFacts::List(frames) => facts.with_host_frames(frames),
        };
        display::project_with_facts(profile, message, limits, &facts)
            .map_err(|_| Refusal::transient("host display projection unavailable"))
    }

    pub fn host_parts(row: &DisplayRow) -> Vec<HostPart> {
        row.parts
            .iter()
            .filter_map(|part| Some(HostPart::new(part.part()).with_host_code(part.host_code()?)))
            .collect()
    }

    fn matches(words: &str, facts: &SendFacts) -> bool {
        let joined = facts.delivered_as.as_deref()
            == Some(cortexkit_role_llm_runner::send::delivered_as::STEP);
        if !facts.wrote_message || !joined || facts.sender.is_none() {
            return false;
        }
        match facts.text_sha256.as_deref() {
            Some(digest) => digest == delivery_text_sha256(words),
            None => facts.text.as_deref() == Some(words),
        }
    }

    pub fn recorded(
        tx: &Tx<'_>,
        mid: &str,
        candidates: Vec<(&str, HostFrame)>,
        list: bool,
    ) -> rusqlite::Result<Option<Self>> {
        if !list {
            let Some((words, frame)) = candidates.into_iter().next() else {
                return Ok(None);
            };
            let facts = tx.message_send_facts(mid)?;
            return Ok(Self::matches(words, &facts).then_some(Self {
                frames: FrameFacts::Single(frame),
                facts,
            }));
        }
        let mut deliveries = tx.message_send_deliveries(mid)?;
        let mut frames = Vec::new();
        // Keep the existing row-wide metadata for a message with multiple sends.
        // The facts proving individual frames aren't additional row-wide marks.
        let mut facts = deliveries.first().cloned().unwrap_or_default();
        let single = candidates.len() == 1;
        for (words, frame) in candidates {
            if let Some(at) = deliveries
                .iter()
                .position(|facts| Self::matches(words, facts))
            {
                let matched = deliveries.remove(at);
                if single {
                    facts = matched;
                }
                frames.push(frame);
            }
        }
        Ok((!frames.is_empty()).then_some(Self {
            frames: FrameFacts::List(frames),
            facts,
        }))
    }
}

impl Runner {
    pub(super) fn serve_host_frame_lists(&self) -> bool {
        #[cfg(any(test, feature = "test-seams"))]
        if self
            .legacy_host_frames
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return false;
        }
        crate::neutral::serve_host_frame_lists()
    }

    /// Resolve a candidate against the runner's record of landing this send.
    pub(super) fn steer_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        mid: &str,
        message: &Value,
    ) -> Result<Option<SteerRow>, Refusal> {
        let Ok(codec) = entry_codec::for_session(session) else {
            return Ok(None);
        };
        let list = self.serve_host_frame_lists();
        let candidates = codec.steer_frames(message, list);
        if candidates.is_empty() {
            return Ok(None);
        }
        Ok(self.store.snapshot(session_ref, |tx| {
            SteerRow::recorded(tx, mid, candidates, list)
        })?)
    }
}
