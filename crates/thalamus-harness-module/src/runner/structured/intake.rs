use super::*;
use crate::runner::{store, RunRecord};
use store::entry_codec::{CallState, EntryCodec};

/// The stored submit step is authoritative, including after losing all provisional
/// lane answers in a restart. Called inside the transaction that ingests its calls.
pub(in crate::runner) fn finish_step(
    tx: &mut store::Tx<'_>,
    codec: &dyn EntryCodec,
    message: &Value,
    owner: &str,
    now: u64,
) -> rusqlite::Result<()> {
    let Some(mut run) = tx.run_state::<RunRecord>(owner)? else {
        return Ok(());
    };
    if run.terminal() {
        return Ok(());
    }
    let Some(frozen) = &run.structured_request else {
        return Ok(());
    };
    if frozen.mode != Mode::SubmitTool || !message["time"]["completed"].is_number() {
        return Ok(());
    }
    let calls = codec.tool_calls(message);
    let Some(counted) = calls
        .iter()
        .position(|call| call.name == SUBMIT_RESULT_TOOL)
    else {
        return Ok(());
    };
    if calls.iter().any(|call| {
        matches!(
            call.state,
            CallState::Writing | CallState::Running | CallState::CutOff
        ) || call.result.is_none()
    }) {
        return Ok(());
    }
    let mut skipped = Vec::new();
    for call in &calls[counted + 1..] {
        if super::lane::skipped(call) {
            skipped.push(SkippedSibling::new(&call.tool_call_id, &call.name));
        } else {
            tracing::error!(target: "runner", run = %owner, call = %call.tool_call_id,
                "a call after submit_result was dispatched instead of skipped");
        }
    }
    let result = frozen.result(Produced::Submit(calls[counted].input.clone()), skipped);
    run.structured_output = Some(serde_json::to_value(result).expect("structured output is JSON"));
    run.state = "completed".into();
    run.error = None;
    run.reason = None;
    run.ended_at = Some(now);
    tx.put_run_state(owner, &run)?;
    tx.event(json!({"event":"run_ended","run_id":owner,"state":"completed"}));
    Ok(())
}
