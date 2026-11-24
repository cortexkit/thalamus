//! Display facts for a send the host wrapped inside a running turn.
//!
//! The wrapper alone proves nothing. Only an exact match to a send that landed at
//! this entry as a step can change how readers attribute the message. The body and
//! its stored part identities remain unchanged.

use super::store::{entry_codec, records::SendFacts};
use super::{Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::attribution::HostFrame;
use cortexkit_role_llm_runner::display::{self, DisplayRow, ProjectionFacts};
use cortexkit_role_llm_runner::read::HostPart;
use serde_json::Value;
use thalamus_harness::ledger::delivery_text_sha256;

pub(super) struct SteerRow {
    pub frame: HostFrame,
    pub facts: SendFacts,
}

impl SteerRow {
    pub fn project(
        &self,
        profile: &str,
        message: &Value,
        limits: Option<&display::Limits>,
    ) -> Result<DisplayRow, Refusal> {
        display::project_with_facts(
            profile,
            message,
            limits,
            &ProjectionFacts::default().with_host_frame(&self.frame),
        )
        .map_err(|_| Refusal::transient("host display projection unavailable"))
    }

    pub fn host_parts(row: &DisplayRow) -> Vec<HostPart> {
        row.parts
            .iter()
            .filter_map(|part| Some(HostPart::new(part.part()).with_host_code(part.host_code()?)))
            .collect()
    }

    pub fn recorded(words: &str, frame: HostFrame, facts: SendFacts) -> Option<Self> {
        let joined = facts.delivered_as.as_deref()
            == Some(cortexkit_role_llm_runner::send::delivered_as::STEP);
        if !facts.wrote_message || !joined || facts.sender.is_none() {
            return None;
        }
        let matches = match facts.text_sha256.as_deref() {
            Some(digest) => digest == delivery_text_sha256(words),
            None => facts.text.as_deref() == Some(words),
        };
        matches.then_some(Self { frame, facts })
    }
}

impl Runner {
    /// Resolve a candidate against the runner's record of landing this send.
    pub(super) fn steer_row(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        role: &str,
        mid: &str,
        message: &Value,
    ) -> Result<Option<SteerRow>, Refusal> {
        if role != "system" {
            return Ok(None);
        }
        let Some((words, frame)) = entry_codec::for_session(session)
            .ok()
            .and_then(|codec| codec.steer_frame(message))
        else {
            return Ok(None);
        };
        let facts = self
            .store
            .snapshot(session_ref, |tx| tx.message_send_facts(mid))?;
        Ok(SteerRow::recorded(words, frame, facts))
    }
}
