//! The closing word in force at each durable model-step boundary.

use super::{Runner, SessionRecord};
use cortexkit_role_llm_runner::turn_end_stamp::PlanReply;
pub(crate) use cortexkit_role_llm_runner::turn_end_stamp::TurnEndStamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::Ordering;

impl Runner {
    pub(crate) fn serves_turn_end_stamps(&self) -> bool {
        self.turn_end_stamps.load(Ordering::Relaxed)
    }

    pub fn set_turn_end_stamps(&self, on: bool) {
        self.turn_end_stamps.store(on, Ordering::Relaxed);
    }
}

pub(super) fn plan_reply(session: &SessionRecord) -> Option<PlanReply> {
    session.plan_identity.as_ref()?;
    let mut reply = PlanReply::default();
    reply.reply_method = session.reply_method;
    reply.turn_end_word = from_applied_word(session.turn_end_word.as_ref());
    Some(reply)
}

pub(super) fn from_applied_word(word: Option<&String>) -> Option<TurnEndStamp> {
    match word {
        Some(word) => decode(Value::String(word.clone())),
        None => Some(TurnEndStamp::NoWord),
    }
}

pub(crate) fn decode(value: Value) -> Option<TurnEndStamp> {
    TurnEndStamp::deserialize(value).ok()
}

pub(super) fn decode_optional<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<TurnEndStamp>, D::Error> {
    Value::deserialize(deserializer).map(decode)
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub(super) struct Recorded {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_optional"
    )]
    pub start: Option<TurnEndStamp>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    changes: Vec<StepStamp>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StepStamp {
    after_ordinal: u64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "decode_optional"
    )]
    word: Option<TurnEndStamp>,
}

impl Recorded {
    pub fn for_start(session: &SessionRecord) -> Option<Box<Self>> {
        session.plan_identity.as_ref()?;
        let word = match super::session_change::starts_with_the_run(session) {
            Some(change) => change.turn_end_word.as_ref(),
            None => session.turn_end_word.as_ref(),
        };
        Some(Box::new(Self {
            start: from_applied_word(word),
            changes: Vec::new(),
        }))
    }

    pub fn at(&self, ordinal: u64) -> Option<&TurnEndStamp> {
        self.changes
            .iter()
            .rfind(|change| ordinal > change.after_ordinal)
            .map_or(self.start.as_ref(), |change| change.word.as_ref())
    }

    pub fn latest(&self) -> Option<&TurnEndStamp> {
        self.changes
            .last()
            .map_or(self.start.as_ref(), |change| change.word.as_ref())
    }

    pub fn change(&mut self, after_ordinal: u64, word: Option<TurnEndStamp>) {
        self.changes.push(StepStamp {
            after_ordinal,
            word,
        });
    }
}

/// A pre-stamp run has no record of the plan that wrote it. The session's current
/// plan is not evidence about the run, even when it happens to be the latest run.
#[derive(Deserialize)]
pub(crate) struct RunStamp {
    turn_end_stamp: Option<Recorded>,
}

impl RunStamp {
    pub(crate) fn at(&self, ordinal: u64) -> Option<&TurnEndStamp> {
        self.turn_end_stamp.as_ref()?.at(ordinal)
    }
}
