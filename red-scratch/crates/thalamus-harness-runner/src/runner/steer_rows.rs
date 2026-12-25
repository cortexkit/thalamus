//! Display facts for a send the host wrapped inside a running turn.
//!
//! The wrapper alone proves nothing. Only an exact match to a send that landed at
//! this entry as a step can change how readers attribute the message. The body and
//! its stored part identities remain unchanged.

use super::joined_sends;
use super::store::{entry_codec, records::SendFacts, Tx};
use super::{Refusal, Runner, SessionRecord};
use crate::neutral::FrameFacts;
use cortexkit_role_llm_runner::attribution::HostFrame;
use cortexkit_role_llm_runner::display::{self, DisplayRow, ProjectionFacts};
use cortexkit_role_llm_runner::read::{HostPart, JoinedSend};
use serde_json::Value;
use thalamus_harness::ledger::delivery_text_sha256;

pub(super) struct SteerRow {
    pub frames: FrameFacts,
    pub facts: SendFacts,
    /// Each send of a row that holds several.
    pub joined: Vec<JoinedSend>,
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
        // The runner names Antigravity's profile by its compaction serializer, while the
        // contract projects the agent's steps as `gemini-steps`.
        let gemini = profile == crate::compaction::GEMINI_SERIALIZER_PROFILE;
        let projected = if gemini {
            cortexkit_role_llm_runner::serializer_profile::GEMINI_STEPS
        } else {
            profile
        };
        let mut row = display::project_with_facts(projected, message, limits, &facts)
            .map_err(|_| Refusal::transient("host display projection unavailable"))?;
        // A steer's row replaces the plain display row, so it names Antigravity's plan
        // tools by their plan names just as that row does.
        if gemini {
            entry_codec::gemini_name_plan_tools(&mut row);
        }
        Ok(row)
    }

    pub fn host_parts(row: &DisplayRow) -> Vec<HostPart> {
        row.parts
            .iter()
            .filter_map(|part| Some(HostPart::new(part.part()).with_host_code(part.host_code()?)))
            .collect()
    }

    /// Whether the send went into the running turn as a message of its own.
    fn is_steer(facts: &SendFacts) -> bool {
        let step = cortexkit_role_llm_runner::send::delivered_as::STEP;
        facts.wrote_message && facts.delivered_as.as_deref() == Some(step)
    }

    fn matches(words: &str, facts: &SendFacts) -> bool {
        if !Self::is_steer(facts) || facts.sender.is_none() {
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
                joined: Vec::new(),
            }));
        }
        Ok(Self::of(tx.message_send_deliveries(mid)?, candidates))
    }

    /// The row of a message whose framed texts are `candidates`, sent with `deliveries`.
    fn of(mut deliveries: Vec<SendFacts>, candidates: Vec<(&str, HostFrame)>) -> Option<Self> {
        let (mut frames, mut joined) = (Vec::new(), Vec::new());
        // Keep the existing row-wide metadata for a message with multiple sends.
        // The facts proving individual frames aren't additional row-wide marks.
        let mut facts = deliveries.first().cloned().unwrap_or_default();
        let changed_by = SendFacts::of_message(deliveries.clone());
        let changed_by = changed_by.map(|facts| facts.changed_by).unwrap_or_default();
        let single = candidates.len() == 1;
        let framed = candidates.len();
        for (words, frame) in candidates {
            if let Some(at) = deliveries
                .iter()
                .position(|facts| Self::matches(words, facts))
            {
                let matched = deliveries.remove(at);
                let start = frame.head_bytes as usize;
                joined.push(joined_sends::item(
                    frame.part,
                    start..start + words.len(),
                    &matched,
                ));
                if single {
                    facts = matched;
                }
                frames.push(frame);
            }
        }
        // A reader takes every other word of these parts for the host's own, so the list names
        // all of the sends or none.
        let complete =
            framed > 1 && frames.len() == framed && !deliveries.iter().any(Self::is_steer);
        let joined = joined.into_iter().collect::<Option<Vec<_>>>();
        let joined = joined.filter(|_| complete).unwrap_or_default();
        facts.changed_by = changed_by;
        (!frames.is_empty()).then_some(Self {
            frames: FrameFacts::List(frames),
            facts,
            joined,
        })
    }
}

/// The marks of the host's own words before and after a person's in `frame`, as a projection of
/// the framed message names them ([`SteerRow::host_parts`]).
pub(super) fn edge_marks(frame: &HostFrame) -> [HostPart; 2] {
    ["head", "tail"].map(|edge| {
        HostPart::new(format!("{}#host_frame:{edge}", frame.part)).with_host_code(&frame.code)
    })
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn steer(id: &str, text: &str) -> SendFacts {
        SendFacts {
            wrote_message: true,
            delivered_as: Some("step".into()),
            sender: Some("occipital".into()),
            send_id: Some(id.into()),
            text_sha256: Some(delivery_text_sha256(text)),
            ..SendFacts::default()
        }
    }

    /// Several messages sent into one turn, stored as framed texts of one user message.
    #[test]
    fn a_row_names_all_of_its_framed_sends_or_none() {
        let words = ["same", "Straße", "same"];
        let candidates = || {
            let frame = |(at, words): (usize, &&'static str)| {
                (*words, HostFrame::new(at as u32 + 1, "steer", 5, 2))
            };
            words.iter().enumerate().map(frame).collect::<Vec<_>>()
        };
        let all = vec![steer("a", "same"), steer("b", "Straße"), steer("c", "same")];
        let named = |deliveries: &[SendFacts]| {
            let row = SteerRow::of(deliveries.to_vec(), candidates()).unwrap();
            let item = |sent: &JoinedSend| {
                (
                    sent.send_id.clone().unwrap(),
                    sent.part,
                    sent.start,
                    sent.end,
                )
            };
            row.joined.iter().map(item).collect::<Vec<_>>()
        };
        assert_eq!(
            named(&all),
            [
                ("a".into(), 1, 5, 9),
                ("b".into(), 2, 5, 12),
                ("c".into(), 3, 5, 9)
            ]
        );
        let mut changed = all.clone();
        changed[1].changed_by = vec!["hide".into()];
        let row = SteerRow::of(changed, candidates()).unwrap();
        assert_eq!(row.facts.send_id.as_deref(), Some("a"));
        assert_eq!(row.facts.changed_by, ["hide"], "one of them was changed");
        // A notice that went out with a tool result of the same message is no part of it.
        let mut riding = all.clone();
        riding.push(SendFacts {
            delivered_as: Some("tool_result".into()),
            ..steer("ride", "a reminder")
        });
        assert_eq!(named(&riding).len(), 3);
        // A framed text whose send isn't known would be read as the host's own words.
        assert_eq!(named(&all[..2]), []);
        // A send that isn't found in the message would be missing from it.
        let mut lost = all;
        lost.push(steer("d", "other words"));
        assert_eq!(named(&lost), []);
    }

    fn call_names(mut row: DisplayRow) -> Vec<String> {
        row.tool_calls_mut().map(|call| call.name.clone()).collect()
    }

    /// A steer's row replaces the plain display row, so an Antigravity steer projects as a
    /// `gemini-steps` body and a plan call in it reads by the plan's name, as the plain row
    /// and the live tool events name it. The agent's own tools keep their names, and the
    /// stored body keeps the agent's names.
    #[test]
    fn an_antigravity_steer_row_names_plan_tools_by_their_plan_names() {
        let body = json!({"id":"step-1","kind":"model","role":"model","status":3,"parts":[
            {"functionCall":{"id":"plan","name":"mcp_thalamus_echo","args":{}}},
            {"functionCall":{"id":"own","name":"manage_task","args":{}}}]});
        let before = body.clone();
        // A frame that matches no part of the body: the row projects as a plain row would.
        let steer = SteerRow {
            frames: FrameFacts::Single(HostFrame::new(0, "steer", 1, 1)),
            facts: SendFacts::default(),
            joined: Vec::new(),
        };
        let profile = crate::compaction::GEMINI_SERIALIZER_PROFILE;
        let row = steer
            .project(profile, &body, None)
            .unwrap_or_else(|_| panic!("the steer row did not project"));
        let plain = entry_codec::gemini_display_row(&body, None).unwrap();
        assert_eq!(call_names(row), ["echo", "manage_task"]);
        assert_eq!(call_names(plain), ["echo", "manage_task"]);
        assert_eq!(body, before);
    }
}
