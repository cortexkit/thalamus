//! The rich UI stamp (llm-runner §9.17). The plan's stamp comes from the system-text
//! answers fetched at admission, or at an applied plan change, and is kept with the
//! session's frozen fields. Each run copies it when it starts, so a later plan change
//! never restamps an earlier run's replies, and every surface serves the run's copy.

use cortexkit_role_llm_runner::rich_ui::RichUiStamp;
use serde_json::{Map, Value};

/// The frozen field holding the plan's stamp. The runner derives it from the fetched
/// answers; no caller ever sends it.
const FROZEN_FIELD: &str = "rich_ui_stamp";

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
