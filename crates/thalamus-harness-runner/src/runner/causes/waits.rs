//! Explain the wait the reply already selected, without changing its state or scheduling.
use super::{classify, detail_with, enabled, Entries};
use crate::runner::{live_waits::LiveRun, read::RunMeta, store, RunRecord, SendRecord};
use cortexkit_causes::Started;
use serde_json::Value;

#[derive(Default)]
pub(super) struct Facts<'a> {
    pub provider: Option<&'a str>,
    pub reset: Option<u64>,
    pub routing_refusal: bool,
    pub attempt_error: Option<&'a Value>,
    pub origin: &'a [Value],
    pub part: Option<&'a str>,
    pub spending: Option<&'a cortexkit_role_budget::SpendLimitReached>,
    pub held: bool,
}

impl Facts<'_> {
    fn list(&self, wait: &Value, started: Started) -> Option<Value> {
        let cause = classify::wait_cause(wait, self)?;
        let mut entries = Entries::new(cause, Some(started));
        entries.origin = self.origin.to_vec();
        entries.json()
    }
}

/// Send awaits are serialized without causes for notices and only decorated in replies.
pub(in crate::runner) fn send_wait(wait: &mut Value, send: &SendRecord, held: bool) {
    if !enabled() || !wait.is_object() {
        return;
    }
    let facts = Facts {
        provider: send.model.as_ref().map(|model| model.provider.as_str()),
        // The send's plan wait records the actual reset, not the next routing poll.
        reset: wait["next_ms"].as_u64(),
        held,
        ..Facts::default()
    };
    if let Some(list) = facts.list(wait, Started::NO.into()) {
        wait["causes"] = list;
    }
}

/// The causes of what `live` waits for. None for a run that waits for nothing a person could
/// be told about.
pub(in crate::runner) fn of_wait(
    runner: &super::super::Runner,
    session_ref: &str,
    run: &RunMeta,
    live: &LiveRun,
) -> Result<Option<Value>, super::super::Error> {
    let Some(wait) = live.awaits.as_ref().filter(|_| enabled()) else {
        return Ok(None);
    };
    let wait = serde_json::json!(wait);
    let plan = run.plan_pause();
    let spend = run.spend_pause();
    let error = plan.map(|plan| &plan.error);
    let attempt_error = live.retry_status.map(|status| {
        serde_json::json!({"provider_code": "provider_error", "status": status,
            "provider": run.model.as_ref().map(|model| &model.provider)})
    });
    let mut facts = Facts {
        provider: error
            .and_then(|error| error["provider"].as_str())
            .or_else(|| run.model.as_ref().map(|model| model.provider.as_str())),
        reset: plan.and_then(|plan| plan.cause_reset()),
        // Routing's refusal can have the same provider code as an exhausted plan.
        // The routing code distinguishes it from a refusal by the provider itself.
        routing_refusal: error.is_some_and(|error| error["routing_code"].is_string()),
        attempt_error: attempt_error.as_ref(),
        origin: &live.account_causes.entries,
        part: live.account_causes.part.as_deref(),
        held: live.chat_held,
        spending: None,
    };
    match wait["reason"].as_str() {
        _ if live.chat_held => facts.origin = &[],
        Some("spend_limit") => {
            facts.spending = spend.as_ref().and_then(|pause| pause.limit());
            facts.origin = spend.as_ref().map_or(&[], |pause| pause.origin_causes());
        }
        Some("account_limit") => {
            facts.origin = error
                .and_then(|error| error.pointer("/detail/causes"))
                .and_then(Value::as_array)
                .map_or(&[], Vec::as_slice);
        }
        _ => {}
    }
    // Check for a cause before looking for run-level evidence: ordinary active polls and
    // tool/compaction waits need no extra read.
    let Some(mut list) = facts.list(&wait, Started::UNKNOWN.into()) else {
        return Ok(None);
    };
    let evidence = attempt_error.as_ref().or(error);
    let started = runner
        .store
        .snapshot(session_ref, |tx| start_proof(tx, run, evidence))?;
    list[0]["started"] = started.into();
    Ok(Some(list))
}

/// Put the causes of `live`'s wait into a run's answer: into its error if it has one, else
/// beside its state.
pub(in crate::runner) fn tell_wait(
    runner: &super::super::Runner,
    session_ref: &str,
    run: &RunMeta,
    live: &LiveRun,
    reply: &mut Value,
) -> Result<(), super::super::Error> {
    let Some(list) = of_wait(runner, session_ref, run, live)? else {
        return Ok(());
    };
    if reply["error"].is_object() && reply["error"]["provider_code"] != "spend_limit_reached" {
        if let Some(detail) = detail_with(reply["error"].get("detail"), list) {
            reply["error"]["detail"] = detail;
        }
    } else {
        reply["causes"] = list;
    }
    Ok(())
}

fn start_proof(
    tx: &store::Tx<'_>,
    run: &RunMeta,
    error: Option<&Value>,
) -> rusqlite::Result<&'static str> {
    if error.is_some_and(|error| {
        error["status"]
            .as_u64()
            .is_some_and(|status| (100..=599).contains(&status))
    }) || tx
        .run_facts(&run.lineage, &run.run_id)?
        .is_some_and(|facts| {
            facts.completed_steps != 0
                || facts.final_assistant.is_some()
                || facts.usage.input_tokens.unwrap_or_default() != 0
                || facts.usage.output_tokens.unwrap_or_default() != 0
        })
        || tx
            .held_calls()?
            .iter()
            .any(|held| held.run_id.as_deref() == Some(run.run_id.as_str()))
    {
        return Ok(Started::YES);
    }
    let Some(record) = tx.run_state::<RunRecord>(&run.run_id)? else {
        return Ok(Started::UNKNOWN);
    };
    Ok(if !record.held_calls.is_empty() {
        Started::YES
    } else if super::never_handed(
        tx,
        &run.run_id,
        &run.send_id,
        record.started_at.is_some()
            || record.start_message.is_some()
            || record.first_reply.is_some(),
    )? {
        Started::NO
    } else {
        Started::UNKNOWN
    })
}
