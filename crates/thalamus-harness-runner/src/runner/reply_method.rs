//! Display-only plan method and durable boundaries between model steps.

use super::{declares_group, groups, Refusal, RunRecord, SessionRecord};
pub use cortexkit_role_llm_runner::reply_method::ReplyMethod;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub(super) fn check_plan(harness: &str, plan: &Map<String, Value>) -> Result<(), Refusal> {
    use cortexkit_role_llm_runner::reply_method as contract;

    if !plan.contains_key(contract::PLAN_REPLY_METHOD) {
        return Ok(());
    }
    if !declares_group(harness, groups::PLANS) {
        return Err(Refusal::invalid("plan"));
    }
    if !declares_group(harness, groups::REPLY_METHOD) {
        return Err(Refusal::invalid(contract::PLAN_REPLY_METHOD_FIELD));
    }
    contract::plan_reply_method(plan).map_err(Refusal::invalid)?;
    Ok(())
}

pub(crate) fn enabled(harness: &str) -> bool {
    declares_group(harness, groups::REPLY_METHOD)
}

/// The method of the plan in effect.
pub(super) fn in_effect(session: &SessionRecord) -> Option<ReplyMethod> {
    session.reply_method.filter(|_| enabled(&session.harness))
}

/// The method of a run that starts now. Only the plan it runs under can name it: that is the
/// plan in effect or a change that takes effect with this start. Identical system text can
/// lend a newer rich UI stamp but cannot tell us how the plan told the model to answer.
pub(super) fn for_start(session: &SessionRecord) -> Option<ReplyMethod> {
    match super::session_change::starts_with_the_run(session) {
        Some(change) => change.reply_method.filter(|_| enabled(&session.harness)),
        None => in_effect(session),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StepStamp {
    pub after_ordinal: u64,
    #[serde(deserialize_with = "decode_optional")]
    pub reply_method: Option<ReplyMethod>,
}

pub(crate) fn known(value: &str) -> Option<ReplyMethod> {
    match value {
        "say" => Some(ReplyMethod::Say),
        "text" => Some(ReplyMethod::Text),
        _ => None,
    }
}

pub(super) fn decode_optional<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<ReplyMethod>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?
        .as_deref()
        .and_then(known))
}

#[derive(Deserialize)]
pub(crate) struct Recorded {
    #[serde(default, deserialize_with = "decode_optional")]
    reply_method: Option<ReplyMethod>,
    #[serde(default)]
    reply_method_steps: Vec<StepStamp>,
}

impl Recorded {
    pub(crate) fn at(&self, ordinal: u64) -> Option<ReplyMethod> {
        at_step(self.reply_method, &self.reply_method_steps, ordinal)
    }
}

pub(super) fn latest(start: Option<ReplyMethod>, changes: &[StepStamp]) -> Option<ReplyMethod> {
    changes.last().map_or(start, |change| change.reply_method)
}

pub(super) fn at_step(
    start: Option<ReplyMethod>,
    changes: &[StepStamp],
    ordinal: u64,
) -> Option<ReplyMethod> {
    changes
        .iter()
        .rfind(|change| ordinal > change.after_ordinal)
        .map_or(start, |change| change.reply_method)
}

impl RunRecord {
    pub(super) fn started_event(&self) -> Value {
        let mut event = super::rich_ui::run_started(&self.run_id, self.rich_ui.as_ref());
        if let Some(method) = self.reply_method {
            event["reply_method"] = serde_json::json!(method);
        }
        if let Some(word) = self
            .turn_end_stamp
            .as_deref()
            .and_then(|stamp| stamp.start.as_ref())
        {
            event["turn_end_word"] = serde_json::json!(word);
        }
        event
    }
}

#[cfg(test)]
#[test]
fn reply_method_old_and_unknown_stamps_decode_to_absent() {
    use serde_json::json;

    let old = json!({"run_id":"old","lineage":"line","send_id":"send","state":"completed"});
    let run: RunRecord = serde_json::from_value(old.clone()).unwrap();
    let stored = serde_json::to_value(run).unwrap();
    assert!(stored.get("reply_method").is_none());
    assert!(stored.get("reply_method_steps").is_none());
    let mut future = old;
    future["reply_method"] = json!("future-method");
    future["reply_method_steps"] = json!([
        {"after_ordinal":2,"reply_method":"say"},
        {"after_ordinal":3,"reply_method":"future-method"}
    ]);
    let history: Recorded = serde_json::from_value(future.clone()).unwrap();
    assert_eq!(history.at(2), None);
    assert_eq!(history.at(3), Some(ReplyMethod::Say));
    assert_eq!(history.at(4), None);
    future["reply_method"] = json!({"say":null});
    assert!(serde_json::from_value::<Recorded>(future).is_err());
}
