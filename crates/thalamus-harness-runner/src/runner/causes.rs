//! Facts common to both runners, independent of the host and the English error text.
use super::Refusal;
mod classify;
mod waits;
pub(super) use classify::{run_cause, send_outcome, send_refusal};
use cortexkit_causes::{Cause, Causes, Started, MAX_CAUSES};
pub use cortexkit_role_llm_runner::causes::{CauseThing as Thing, LlmRunnerCause as RunnerCause};
use serde::{Serialize, Serializer};
use serde_json::Value;
pub(super) use waits::{of_wait, send_wait, tell_wait};

impl super::Runner {
    pub async fn send(&self, binding: &super::Binding, params: Value) -> Result<Value, Refusal> {
        self.send_inner(binding, params, false, false)
            .await
            .map_err(|refusal| send_refusal(refusal, binding.harness()))
    }
}

const EMIT_CAUSES: bool = true;

#[cfg(any(test, feature = "test-seams"))]
tokio::task_local! { static WITHOUT_CAUSES_FOR_TEST: (); }

#[cfg(any(test, feature = "test-seams"))]
pub async fn without_causes_for_test<F: std::future::Future>(test: F) -> F::Output {
    WITHOUT_CAUSES_FOR_TEST.scope((), test).await
}

pub(crate) fn enabled() -> bool {
    EMIT_CAUSES && !disabled_for_test()
}

/// Share the task-local test override without tying other producers to the runner's switch.
#[doc(hidden)]
pub fn disabled_for_test() -> bool {
    #[cfg(any(test, feature = "test-seams"))]
    {
        WITHOUT_CAUSES_FOR_TEST.try_with(|_| ()).is_ok()
    }
    #[cfg(not(any(test, feature = "test-seams")))]
    {
        false
    }
}

/// Keep the producer's typed cause separate from the untouched wire objects we forward.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Entries {
    own: Option<Cause>,
    origin: Vec<Value>,
    proof: Option<Started>,
}

impl Entries {
    fn new(cause: RunnerCause, started: Option<Started>) -> Self {
        let mut cause = cause.cause();
        cause.started = started.clone();
        Self {
            own: cause.check().ok().map(|()| cause),
            origin: Vec::new(),
            proof: started,
        }
    }

    fn json(&self) -> Option<Value> {
        let own = self.own.as_ref()?;
        Some(Value::Array(
            std::iter::once(own.to_json_value())
                .chain(self.origin.iter().cloned())
                .take(MAX_CAUSES)
                .collect(),
        ))
    }
}

/// Validate only what a reader needs, then keep the original object, not its decoded view.
pub(crate) fn origin_causes(detail: &Value, module: &str) -> Vec<Value> {
    if !enabled() {
        return Vec::new();
    }
    read_origin_causes(detail, module)
}

fn read_origin_causes(detail: &Value, module: &str) -> Vec<Value> {
    detail
        .get("causes")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            Causes::from_detail(&serde_json::json!({"causes": [entry]}))?;
            let mut entry = entry.clone();
            entry
                .as_object_mut()?
                .entry("module")
                .or_insert_with(|| Value::String(module.into()));
            Some(entry)
        })
        .take(MAX_CAUSES - 1)
        .collect()
}

/// A model change always explains a refusal, even when run-cause reporting is disabled.
pub(crate) fn model_change_failure(
    error: &Value,
    chosen: Option<&Value>,
    program: Option<&str>,
    part: Option<&str>,
) -> Value {
    let detail = &error["detail"];
    let mut origin = read_origin_causes(detail, part.unwrap_or(crate::MODULE_ID));
    if !origin.is_empty() {
        return Value::Array(origin);
    }
    if let Some(cause) = classify::connection_cause(error) {
        origin.push(cause.to_json_value());
    }
    let cause = run_cause(error, chosen, program)
        .or_else(|| {
            Thing::new(part?)
                .ok()
                .map(|part| RunnerCause::PartRefused { part })
        })
        .unwrap_or_else(|| {
            if error["status"].as_u64().is_some() {
                let provider = error["provider"]
                    .as_str()
                    .or_else(|| chosen?["provider"].as_str())
                    .and_then(|provider| Thing::new(provider).ok());
                RunnerCause::ProviderRefused { provider }
            } else {
                RunnerCause::RunnerFault
            }
        });
    origin.push(cause.cause().to_json_value());
    Value::Array(origin)
}

fn detail_with(detail: Option<&Value>, causes: Value) -> Option<Value> {
    let mut detail = detail
        .cloned()
        .unwrap_or_else(|| Value::Object(Default::default()));
    // Scalar legacy details have no room to add a member without changing their meaning.
    detail.as_object_mut()?.insert("causes".into(), causes);
    Some(detail)
}

/// A producer with proof that no request reached the model may seal its error here.
pub(super) fn set_unstarted_error(
    error: &mut cortexkit_role_llm_runner::run::RunError,
    cause: RunnerCause,
) {
    if enabled() {
        if let Some(detail) = Entries::new(cause, Some(Started::NO.into()))
            .json()
            .and_then(|list| detail_with(error.detail.as_ref(), list))
        {
            error.detail = Some(detail);
        }
    }
}

/// A withheld request can end because routing didn't answer, not because it refused an account.
/// When the ending is stored, `seal_run` fills `started` from what the run sent.
pub(super) fn routing_unanswered_error(
    error: &mut cortexkit_role_llm_runner::run::RunError,
    part: Option<&str>,
) {
    if enabled() {
        // If discovery could not identify the router, the empty list tells `seal_run`
        // not to infer a refusal from the provider code. It is removed before storage.
        let list = part
            .and_then(|id| Thing::new(id).ok())
            .and_then(|part| Entries::new(RunnerCause::PartNotAnswering { part }, None).json())
            .unwrap_or_else(|| Value::Array(Vec::new()));
        error.detail = detail_with(error.detail.as_ref(), list);
    }
}

pub(crate) fn finish_run_error(error: &mut Value, cause: RunnerCause, started: Started) {
    let mut entries = Entries::new(cause, Some(started));
    if let Some(origin) = error.pointer("/detail/causes").and_then(Value::as_array) {
        entries.origin = origin.clone();
    }
    if let Some(tls) = classify::connection_cause(error) {
        entries.origin.insert(0, tls.to_json_value());
    }
    if let Some(detail) = entries
        .json()
        .and_then(|list| detail_with(error.get("detail"), list))
    {
        error["detail"] = detail;
    }
}

pub(super) fn project_run_causes(causes: Option<&Value>, out: &mut Value) {
    if let Some(causes) = causes.filter(|_| enabled()) {
        out["causes"] = causes.clone();
    }
}

pub(super) fn run_event_causes(run: &super::RunRecord) -> Option<&Value> {
    told(run.error.as_ref(), run.causes.as_ref())
}

/// The causes that a run's answers tell: its error's own, else the ones beside its state.
pub(super) fn told<'a>(error: Option<&'a Value>, causes: Option<&'a Value>) -> Option<&'a Value> {
    match error {
        _ if !enabled() => None,
        Some(error) if error["provider_code"] == "spend_limit_reached" => None,
        Some(error) => error.pointer("/detail/causes"),
        None => causes,
    }
}

pub(super) fn published_error(mut error: Value) -> Value {
    if (!enabled() || error["provider_code"] == "spend_limit_reached")
        && error
            .get_mut("detail")
            .and_then(Value::as_object_mut)
            .is_some_and(|detail| detail.remove("causes").is_some() && detail.is_empty())
    {
        error
            .as_object_mut()
            .expect("run error is an object")
            .remove("detail");
    }
    error
}

impl Refusal {
    pub fn with_cause(mut self, cause: RunnerCause, started: Option<Started>) -> Self {
        let entries = self.causes.get_or_insert_with(Default::default);
        let mut cause = cause.cause();
        cause.started = started.or_else(|| entries.proof.clone());
        entries.own = cause.check().ok().map(|()| cause);
        self
    }

    pub(crate) fn with_origin_causes(mut self, detail: &Value, module: &str) -> Self {
        let origin = origin_causes(detail, module);
        if !origin.is_empty() {
            self.causes.get_or_insert_with(Default::default).origin = origin;
        }
        self
    }

    /// `detail` with the causes in it, or none while there is nothing to add. A spending
    /// refusal never gets any: released readers compare its detail as a whole.
    fn detail_with_causes(&self) -> Option<Value> {
        if !enabled() || self.code == "spend_limit_reached" {
            return None;
        }
        detail_with(self.detail.as_ref(), self.causes.as_ref()?.json()?)
    }

    pub(super) fn with_start_proof(mut self, started: Started) -> Self {
        if enabled() {
            let entries = self.causes.get_or_insert_with(Default::default);
            if let Some(cause) = &mut entries.own {
                cause.started = Some(started.clone());
            }
            entries.proof = Some(started);
        }
        self
    }
}

/// The error of a side question that was refused after a model request of it went out.
pub(super) fn ended_side_question(
    refusal: Refusal,
    program: &str,
) -> cortexkit_role_llm_runner::fork_answer::ForkAskError {
    let refusal = send_refusal(refusal.with_start_proof(Started::YES.into()), program);
    let detail = refusal.detail_with_causes().or(refusal.detail);
    cortexkit_role_llm_runner::fork_answer::ForkAskError::new(refusal.code, detail)
}

pub(super) fn unrecorded_send(refusal: Refusal) -> Refusal {
    refusal.with_start_proof(Started::NO.into())
}

/// Seal causes in the same transaction that stores the terminal run. Delivery is not
/// proof of a model request; look for provider evidence or a provably unhanded send.
pub(super) fn seal_run(tx: &super::store::Tx<'_>, id: &str, run: &mut Value) {
    use super::SessionRecord;

    let error = &run["error"];
    if error["provider_code"] == "account_selection_refused"
        && error
            .pointer("/detail/causes")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
    {
        remove_causes(&mut run["error"]);
        return;
    }
    let local_proof = error.pointer("/detail/causes/0").is_some_and(|first| {
        first["module"] == "llm-runner"
            && match error["provider_code"].as_str() {
                Some("provider_not_signed_in" | "model_unknown") => first["started"].is_string(),
                Some("account_limit_exhausted") => {
                    first["code"] == "plan_used_up" && first["started"] == "yes"
                }
                _ => {
                    error["cause"] == "switched_off"
                        && first["code"] == "program_off"
                        && first["started"] == "no"
                }
            }
    });
    if local_proof {
        return;
    }
    // A terminal record can be rewritten by work that held an earlier snapshot of it.
    // Keep the original proof when its state and reason haven't changed.
    if let Some(previous) = tx.run_state::<super::RunRecord>(id).ok().flatten() {
        if run["state"].as_str() == Some(previous.state.as_str())
            && previous.reason.as_deref() == run["reason"].as_str()
        {
            if let Some(causes) = previous.causes.filter(|_| !error.is_object()) {
                run["causes"] = causes;
                return;
            }
            if let Some(mut past) = previous.error {
                let earlier = remove_causes(&mut past);
                let mut present = error.clone();
                let carried = remove_causes(&mut present);
                if past == present && (carried.is_none() || carried == earlier) {
                    // A rewrite is not new evidence when the ending had no cause to tell.
                    if earlier.is_none() {
                        return;
                    }
                    if let Some(detail) =
                        earlier.and_then(|list| detail_with(error.get("detail"), list))
                    {
                        run["error"]["detail"] = detail;
                        return;
                    }
                }
            }
        }
    }
    let error = &run["error"];
    let mut effort = None;
    let cause = if error.is_object() {
        let session = tx.session::<SessionRecord>().ok().flatten();
        let harness = session.as_ref().map(|session| session.harness.as_str());
        effort = classify::effort_refusal(error, &run["model"], harness);
        run_cause(error, run.get("model"), harness)
    } else {
        let reason = run["reason"].as_str().or_else(|| run["state"].as_str());
        reason
            .and_then(|reason| run_cause(&serde_json::json!({"provider_code": reason}), None, None))
    };
    if cause.is_none() && effort.is_none() {
        return;
    }
    let usage = if let Some(lineage) = run["lineage"].as_str() {
        tx.run_facts(lineage, id).ok().flatten()
    } else {
        None
    };
    let answered = error["status"]
        .as_u64()
        .is_some_and(|s| (100..=599).contains(&s));
    let used = usage.is_some_and(|facts| {
        facts.usage.input_tokens.unwrap_or_default() != 0
            || facts.usage.output_tokens.unwrap_or_default() != 0
    });
    let started = if answered || used {
        Started::YES
    } else if run["send_id"].as_str().is_some_and(|send_id| {
        never_handed(
            tx,
            id,
            send_id,
            ["started_at", "start_message", "first_reply"]
                .into_iter()
                .any(|key| !run[key].is_null()),
        )
        .unwrap_or(false)
    }) {
        Started::NO
    } else {
        Started::UNKNOWN
    };
    if let Some(entry) = effort {
        let causes = Value::Array(vec![entry.with_started(started).to_json_value()]);
        if let Some(detail) = detail_with(error.get("detail"), causes) {
            run["error"]["detail"] = detail;
        }
        return;
    }
    let Some(cause) = cause else { return };
    if error.is_object() {
        if error.pointer("/detail/causes/0").is_some_and(|first| {
            first["module"] == "llm-runner" && first["code"] == "part_not_answering"
        }) && error["provider_code"] == "account_selection_refused"
        {
            run["error"]["detail"]["causes"][0]["started"] = started.into();
            return;
        }
        if matches!(cause, RunnerCause::MemoryUnavailable) {
            if let Ok(Some(origin)) = tx.compaction_refusal_causes(error["provider"].as_str()) {
                if let Some(detail) = detail_with(error.get("detail"), origin) {
                    run["error"]["detail"] = detail;
                }
            }
        }
        finish_run_error(&mut run["error"], cause, started.into());
    } else if let Some(causes) = Entries::new(cause, Some(started.into())).json() {
        run["causes"] = causes;
    }
}

fn never_handed(
    tx: &super::store::Tx<'_>,
    id: &str,
    send_id: &str,
    admitted: bool,
) -> rusqlite::Result<bool> {
    use super::SendRecord;
    use thalamus_harness::ledger::ReceiptState;
    if admitted {
        return Ok(false);
    }
    let Some(send) = tx.send::<SendRecord>(send_id)? else {
        return Ok(false);
    };
    // A replay can own a fresh delivery id even though an earlier attempt reached a host.
    if send.redelivered
        || send
            .ordered
            .as_ref()
            .is_some_and(|order| order.requeued != 0)
    {
        return Ok(false);
    }
    let stem = send
        .delivery_id
        .strip_suffix(":start")
        .or_else(|| send.delivery_id.strip_suffix(":join"))
        .unwrap_or(&send.delivery_id);
    if stem
        .rsplit_once(':')
        .is_some_and(|(_, tail)| tail.starts_with("again"))
    {
        return Ok(false);
    }
    let retained = tx.deliveries_under(stem)?;
    let unhanded = |receipt: &thalamus_harness::ledger::Receipt| {
        receipt.state == ReceiptState::Accepted
            || (matches!(receipt.state, ReceiptState::NotSent { .. })
                && receipt.not_forwarded.is_some())
    };
    Ok(send.run_id == id
        && tx
            .delivery_receipt(&send.delivery_id)?
            .as_ref()
            .is_none_or(unhanded)
        && retained.iter().all(unhanded))
}

fn remove_causes(error: &mut Value) -> Option<Value> {
    let detail = error.get_mut("detail")?.as_object_mut()?;
    let causes = detail.remove("causes")?;
    if detail.is_empty() {
        error.as_object_mut()?.remove("detail");
    }
    Some(causes)
}

impl super::store::Tx<'_> {
    fn compaction_refusal_causes(&self, provider: Option<&str>) -> rusqlite::Result<Option<Value>> {
        use rusqlite::OptionalExtension;
        let Some(provider) = provider else {
            return Ok(None);
        };
        let causes: Option<String> = self.tx.query_row(
            "SELECT json_extract(setup,'$.setup_refusal_causes[1]') FROM runner_compaction_progress
             WHERE session_ref=?1 AND json_extract(setup,'$.setup_refusal_causes[0]')=?2",
            rusqlite::params![self.session_ref, provider],
            |row| row.get(0),
        ).optional()?;
        Ok(causes.and_then(|raw| serde_json::from_str(&raw).ok()))
    }
}

impl Serialize for Refusal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Wire<'a> {
            code: &'a str,
            message: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            detail: Option<&'a Value>,
        }

        let enriched = self.detail_with_causes();
        Wire {
            code: &self.code,
            message: &self.message,
            detail: enriched.as_ref().or(self.detail.as_ref()),
        }
        .serialize(serializer)
    }
}

#[cfg(test)]
pub(super) mod tests;
