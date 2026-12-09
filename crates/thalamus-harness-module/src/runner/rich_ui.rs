//! The rich UI stamp (llm-runner §9.17). The plan's stamp comes from the system-text
//! answers fetched at admission, or at an applied plan change, and is kept with the
//! session's frozen fields. At a run's start, a pending answer can update the stamp of
//! the same provider item with identical text. Only its stamp moves, durably in the
//! run-start transaction. Each run keeps its own copy, so earlier replies never change.

use cortexkit_role_llm_runner::rich_ui::RichUiStamp;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use super::SessionRecord;

/// The frozen field holding the plan's stamp. The runner derives it from the fetched
/// answers; no caller ever sends it.
const FROZEN_FIELD: &str = "rich_ui_stamp";
const ANSWERS_FIELD: &str = "rich_ui_answers";
const ANSWERS_PLAN_FIELD: &str = "rich_ui_answers_plan";

/// A fetched system-text item's stamp and a runner-computed hash of only its text bytes.
/// Provider catalog digests can cover more than text and cannot prove text equality.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Answer {
    pub provider: String,
    pub item: String,
    pub preset: Option<String>,
    pub params: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stamp: Option<RichUiStamp>,
}

impl Answer {
    pub(super) fn new(
        item: &super::plan::PlanItem,
        text: Option<&str>,
        stamp: Option<RichUiStamp>,
    ) -> Self {
        Self {
            provider: item.provider.clone(),
            item: "system_text".into(),
            preset: item.preset.clone(),
            params: item.params.clone(),
            text_digest: text.map(|text| format!("{:x}", Sha256::digest(text.as_bytes()))),
            stamp,
        }
    }

    fn same_item(&self, other: &Self) -> bool {
        self.provider == other.provider
            && self.item == other.item
            && self.preset == other.preset
            && self.params == other.params
    }
}

pub(super) fn freeze_answers(
    frozen: &mut Map<String, Value>,
    answers: &[Answer],
    plan_identity: Option<&str>,
    generation: u64,
) {
    if answers.is_empty() {
        frozen.remove(ANSWERS_FIELD);
        frozen.remove(ANSWERS_PLAN_FIELD);
    } else {
        frozen.insert(
            ANSWERS_FIELD.into(),
            serde_json::to_value(answers).expect("system-text answer metadata is JSON"),
        );
        frozen.insert(
            ANSWERS_PLAN_FIELD.into(),
            serde_json::json!([plan_identity, generation]),
        );
    }
}

pub(super) fn answers(session: &SessionRecord) -> Option<Vec<Answer>> {
    // An older build preserves unknown frozen keys when applying a plan, but cannot
    // replace this metadata. Bind it to the applied plan so that stale provenance is
    // never reused after a rollback and a later upgrade.
    if session.frozen.get(ANSWERS_PLAN_FIELD)?
        != &serde_json::json!([session.plan_identity, session.baseline.applied_generation])
    {
        return None;
    }
    session
        .frozen
        .get(ANSWERS_FIELD)
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

fn promotion(session: &SessionRecord) -> Option<(Vec<Answer>, Option<RichUiStamp>)> {
    let pending = session.change.pending.as_ref()?;
    let mut effective = answers(session)?;
    let mut changed = false;
    let identities = effective.clone();
    for answer in &mut effective {
        // Repeated identities cannot establish which answer a stamp belongs to.
        if identities.iter().filter(|a| a.same_item(answer)).count() != 1 {
            continue;
        }
        let mut matching = pending
            .rich_ui_answers
            .iter()
            .filter(|new| new.same_item(answer));
        if let (Some(new), None) = (matching.next(), matching.next()) {
            if new.text_digest.is_none() || new.text_digest != answer.text_digest {
                continue;
            }
            if answer.stamp != new.stamp {
                answer.stamp = new.stamp.clone();
                changed = true;
            }
        }
    }
    if !changed {
        return None;
    }
    // Apply the same agreement rule as admission, but over the answers still in force.
    // A pending plan can agree internally while conflicting with an unchanged answer.
    let stamp = cortexkit_role_llm_runner::rich_ui::plan_stamp(
        effective
            .iter()
            .map(|a| (a.provider.as_str(), a.stamp.as_ref())),
    )
    .ok()?;
    Some((effective, stamp))
}

/// The stamp a run starting now would carry. A stamp describes its answer's text, so
/// an identical answer from the same provider item can already supply the newer stamp
/// without applying the rest of the pending plan. Legacy records without per-item
/// metadata cannot prove that equality and keep their frozen stamp.
pub(super) fn for_start(session: &SessionRecord) -> Option<RichUiStamp> {
    promotion(session).map_or_else(|| of_frozen(&session.frozen), |(_, stamp)| stamp)
}

/// Move only eligible stamps, including their per-item provenance. The caller persists
/// the frozen fields in the same transaction as the run's start, never on a mere read.
pub(super) fn promote(session: &mut SessionRecord) -> bool {
    let Some((answers, stamp)) = promotion(session) else {
        return false;
    };
    freeze_answers(
        session.frozen.make_mut(),
        &answers,
        session.plan_identity.as_deref(),
        session.baseline.applied_generation,
    );
    freeze(session.frozen.make_mut(), stamp.as_ref());
    true
}

/// Person-started runs have no other session write. Merge only the frozen stamp fields
/// into the current record so unrelated concurrent changes are never written back.
pub(super) fn record_start(
    tx: &mut super::store::Tx<'_>,
    session: &mut SessionRecord,
    now: u64,
) -> rusqlite::Result<()> {
    let mut stored = tx
        .session::<SessionRecord>()?
        .unwrap_or_else(|| session.clone());
    if promote(&mut stored) {
        tx.put_session(&stored, now)?;
    }
    session.frozen = stored.frozen;
    Ok(())
}

/// The stamp of the plan in effect, if its answers declared one.
pub(super) fn of_frozen(frozen: &Map<String, Value>) -> Option<RichUiStamp> {
    frozen
        .get(FROZEN_FIELD)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// Record the plan's stamp with the frozen fields, or remove it when the plan has none.
pub(super) fn freeze(frozen: &mut Map<String, Value>, stamp: Option<&RichUiStamp>) {
    match stamp {
        Some(stamp) => {
            frozen.insert(
                FROZEN_FIELD.into(),
                serde_json::to_value(stamp).expect("a stamp is JSON"),
            );
        }
        None => {
            frozen.remove(FROZEN_FIELD);
        }
    }
}

/// A fetched system-text answer's stamp as the runner contract types it. The two crates
/// share one wire form and one validation (tool-provider §3, llm-runner §9.17), so an
/// answer that decoded always converts.
pub(super) fn of_answer(
    stamp: Option<&cortexkit_role_tool_provider::rich_ui::RichUiStamp>,
) -> Option<RichUiStamp> {
    stamp.and_then(|stamp| {
        serde_json::to_value(stamp)
            .ok()
            .and_then(|value| serde_json::from_value(value).ok())
    })
}

/// The stored `run_started` event, carrying the run's stamp when it has one, so a replay
/// to a subscriber serves the stamp the run started with.
pub(super) fn run_started(run_id: &str, stamp: Option<&RichUiStamp>) -> Value {
    let mut event = serde_json::json!({"event": "run_started", "run_id": run_id});
    if let Some(stamp) = stamp {
        event["rich_ui"] = serde_json::to_value(stamp).expect("a stamp is JSON");
    }
    event
}

/// A mid-run apply uses the newest stored message in the request as its anchor.
/// That message is still from before the apply; only later rows take the new stamp.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StepStamp {
    pub after_ordinal: u64,
    pub rich_ui: Option<RichUiStamp>,
}

pub(super) fn latest<'a>(
    start: Option<&'a RichUiStamp>,
    changes: &'a [StepStamp],
) -> Option<&'a RichUiStamp> {
    changes
        .last()
        .map_or(start, |change| change.rich_ui.as_ref())
}

pub(super) fn at_step<'a>(
    start: Option<&'a RichUiStamp>,
    changes: &'a [StepStamp],
    ordinal: u64,
) -> Option<&'a RichUiStamp> {
    changes
        .iter()
        .rfind(|change| ordinal > change.after_ordinal)
        .map_or(start, |change| change.rich_ui.as_ref())
}

#[cfg(test)]
mod tests;
