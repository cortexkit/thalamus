use super::*;
use crate::runner::{store, RunRecord};
use store::entry_codec::{CallState, EntryCodec, StoredCall};

/// A host's stored assistant reply and the results it wrote outside that reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SubmitStep {
    pub mid: String,
    pub calls: Vec<StoredCall>,
}

/// The stored submit step is authoritative, including after losing all provisional
/// lane answers in a restart. Called inside the transaction that ingests its calls.
pub(in crate::runner) fn finish_step(
    tx: &mut store::Tx<'_>,
    codec: &dyn EntryCodec,
    message: &Value,
    owner: &str,
    now: u64,
) -> rusqlite::Result<()> {
    if !message["time"]["completed"].is_number() {
        return Ok(());
    }
    let Some(run) = submit_run(tx, owner)? else {
        return Ok(());
    };
    finish_calls(tx, &codec.tool_calls(message), run, now).map(|_| ())
}

pub(in crate::runner) fn finish_split_step(
    tx: &mut store::Tx<'_>,
    step: &SubmitStep,
    lineage: &str,
    now: u64,
) -> rusqlite::Result<()> {
    let Some(assignment) = tx.entry_index_by_mid(lineage, &step.mid)? else {
        return Ok(());
    };
    let Some(owner) = assignment.run_id.as_deref() else {
        return Ok(());
    };
    let Some(run) = submit_run(tx, owner)? else {
        return Ok(());
    };
    if !finish_calls(tx, &step.calls, run, now)? {
        return Ok(());
    }
    for (position, stored) in step.calls.iter().enumerate() {
        use cortexkit_role_llm_runner::tool_calls::{outcomes, RunToolCall};
        let outcome = match stored.state {
            CallState::Completed => outcomes::SUCCEEDED,
            CallState::NotExecuted => outcomes::NOT_EXECUTED,
            _ => outcomes::FAILED,
        };
        let mut call = RunToolCall::new(
            stored.tool_call_id.as_str(),
            stored.name.as_str(),
            stored.input.clone(),
            outcome,
            assignment.ordinal,
        )
        .with_position(position as u32);
        call.call_key = stored.call_key.clone();
        tx.upsert_call(owner, &step.mid, &call)?;
    }
    Ok(())
}

fn submit_run(tx: &store::Tx<'_>, owner: &str) -> rusqlite::Result<Option<RunRecord>> {
    Ok(tx.run_state::<RunRecord>(owner)?.filter(|run| {
        !run.terminal()
            && run
                .structured_request
                .as_ref()
                .is_some_and(|frozen| frozen.mode == Mode::SubmitTool)
    }))
}

fn finish_calls(
    tx: &mut store::Tx<'_>,
    calls: &[StoredCall],
    mut run: RunRecord,
    now: u64,
) -> rusqlite::Result<bool> {
    let frozen = run
        .structured_request
        .as_ref()
        .expect("run has a submit request");
    let owner = &run.run_id;
    let Some(counted) = calls
        .iter()
        .position(|call| call.name == SUBMIT_RESULT_TOOL)
    else {
        return Ok(false);
    };
    if calls.iter().any(|call| {
        matches!(
            call.state,
            CallState::Writing | CallState::Running | CallState::CutOff
        ) || call.result.is_none()
    }) {
        return Ok(false);
    }
    let mut skipped = Vec::new();
    // A streamed sibling can reach the submit gate after the counted submit even
    // if its stored row comes before the submit in emission order.
    for (index, call) in calls.iter().enumerate() {
        if index == counted {
            continue;
        }
        if super::lane::skipped(call) {
            skipped.push(SkippedSibling::new(&call.tool_call_id, &call.name));
        } else if index > counted {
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
    Ok(true)
}
