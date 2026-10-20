//! The per-send run limits this runner honours on OpenCode 1: `tools: []` (the session
//! is offered no tools), `generation.max_output_tokens` (an output cap on every model
//! request) and `stop_when.max_steps` (the run ends `max_steps` after that many model
//! steps). They ride in a send's runner parameters, as llm-runner 0.3.4 section 9.3.1
//! defines them for its `no_tools`, `max_output_tokens` and `max_steps` groups. The
//! runner declares each group only while it can enforce it ([`super::describe_with`]).
//!
//! All three are fixed when the session is admitted. `tools: []` is accepted only on
//! the admitting send, with or without a plan: the model is then offered no tools at
//! all, the plan's included (llm-runner §9.3.1). OpenCode 1 can only deny tools for
//! good when it creates the session: a later change would rewrite the session's
//! permissions, and putting tools back could widen them, so `tools` on any later send
//! is refused, whatever it holds. `generation` and `stop_when`
//! are frozen like the other admission members: a later send repeats them exactly or
//! omits them, and one that differs is refused naming the member.
use super::read::Row;
use super::*;

/// The error text the OpenCode plugin puts on a tool call it blocked before execution
/// because the run reached its step limit. The runner contract requires such a call to
/// be recorded as never executed. It must match `NOT_EXECUTED` in
/// `opencode-plugin/thalamus/shim/index.mjs`.
pub(super) const NOT_EXECUTED: &str = "THALAMUS_TOOL_NOT_EXECUTED";

/// The run limits a single send asks for: an output-token cap and a maximum number of
/// model steps. Absent fields mean the send asks for no such limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RunParams {
    /// `tools: []`: the session is created with every tool denied.
    pub no_tools: bool,
    pub max_output_tokens: Option<u64>,
    pub max_steps: Option<u64>,
}

/// Refuse any member of `group` (`generation`, `stop_when`) other than the one limit
/// this runner honours there, by its full name: `generation.temperature`, say.
fn only_member(object: &Map<String, Value>, group: &str, name: &str) -> Result<(), Refusal> {
    let other = object
        .get(group)
        .and_then(Value::as_object)
        .and_then(|members| members.keys().find(|k| k.as_str() != name).cloned());
    match other {
        Some(other) => Err(Refusal::invalid(format!("{group}.{other}"))),
        None => Ok(()),
    }
}

/// Decode the run limits a send names, through llm-runner 0.3.4's typed accessors
/// (`SendRequest::no_tools`, `max_output_tokens`, `max_steps`), which read the members
/// at their wire positions and name the offending field of a malformed one. A
/// non-empty `tools` is still refused: this runner offers no per-send tool list, only
/// "no tools at all". A null member is taken as absent, as for the send's other members.
pub(super) fn parse(object: &Map<String, Value>) -> Result<RunParams, Refusal> {
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    for member in ["tools", "generation", "stop_when"] {
        if let Some(value) = object.get(member).filter(|v| !v.is_null()) {
            request
                .runner_params
                .insert(member.to_owned(), value.clone());
        }
    }
    let no_tools = match request.no_tools().map_err(Refusal::invalid)? {
        Some(true) => true,
        Some(false) => return Err(Refusal::invalid("tools")),
        None => false,
    };
    let max_output_tokens = request.max_output_tokens().map_err(Refusal::invalid)?;
    let max_steps = request.max_steps().map_err(Refusal::invalid)?;
    only_member(&request.runner_params, "generation", "max_output_tokens")?;
    only_member(&request.runner_params, "stop_when", "max_steps")?;
    Ok(RunParams {
        no_tools,
        max_output_tokens,
        max_steps,
    })
}

/// Refuse with `invalid_params`, naming the field, any limit this host can't enforce,
/// whether the send asks for it or the session recorded it when it was admitted. The
/// runner contract says a run limit is either honoured or refused by name, never
/// silently ignored (llm-runner §9.3.1).
pub(super) fn check_support(
    sent: &RunParams,
    frozen: Option<&Map<String, Value>>,
    support: super::host::RunLimitSupport,
) -> Result<(), Refusal> {
    let session = frozen.map(of_session).unwrap_or_default();
    if sent.no_tools && !support.no_tools {
        return Err(Refusal::invalid("tools"));
    }
    if (sent.max_output_tokens.is_some() || session.max_output_tokens.is_some())
        && !support.max_output_tokens
    {
        return Err(Refusal::invalid("generation.max_output_tokens"));
    }
    if (sent.max_steps.is_some() || session.max_steps.is_some()) && !support.max_steps {
        return Err(Refusal::invalid("stop_when.max_steps"));
    }
    Ok(())
}

/// The run limits recorded in the session when it was admitted, stored beside
/// `FROZEN_FIELDS`, so every later send runs under the same limits.
pub(super) fn frozen(params: &RunParams) -> Map<String, Value> {
    let mut frozen = Map::new();
    if let Some(cap) = params.max_output_tokens {
        frozen.insert("generation".into(), json!({ "max_output_tokens": cap }));
    }
    if let Some(steps) = params.max_steps {
        frozen.insert("stop_when".into(), json!({ "max_steps": steps }));
    }
    frozen
}

/// The limits the session froze at admission.
pub(super) fn of_session(frozen: &Map<String, Value>) -> RunParams {
    RunParams {
        no_tools: false,
        max_output_tokens: frozen
            .get("generation")
            .and_then(|g| g["max_output_tokens"].as_u64()),
        max_steps: frozen
            .get("stop_when")
            .and_then(|s| s["max_steps"].as_u64()),
    }
}

/// Check a later send's limits against what the session froze. `tools` is refused on
/// every later send, whatever it holds.
pub(super) fn check_follow(
    object: &Map<String, Value>,
    frozen: &Map<String, Value>,
) -> Result<(), Refusal> {
    if object.contains_key("tools") {
        return Err(Refusal::invalid("tools"));
    }
    let sent = parse(object)?;
    let session = of_session(frozen);
    if object.get("generation").is_some_and(|v| !v.is_null())
        && sent.max_output_tokens != session.max_output_tokens
    {
        return Err(Refusal::invalid("generation.max_output_tokens"));
    }
    if object.get("stop_when").is_some_and(|v| !v.is_null()) && sent.max_steps != session.max_steps
    {
        return Err(Refusal::invalid("stop_when.max_steps"));
    }
    Ok(())
}

/// The model steps a run has completed: its finished, error-free answers. OpenCode 1
/// writes one assistant message per model step.
fn completed_steps(rows: &[&Row]) -> u64 {
    rows.iter()
        .filter(|r| r.role == "assistant" && !r.summary && r.completed && r.error.is_none())
        .count() as u64
}

/// Whether a run whose host rows are `rows` has used its last allowed step and that
/// step asked for another (it ended on tool calls): the run ends `max_steps` instead.
/// A last step that answered in full completes the run as usual.
pub(super) fn reached(max_steps: Option<u64>, rows: &[&Row]) -> bool {
    let Some(max) = max_steps else {
        return false;
    };
    let steps = completed_steps(rows);
    let last = rows
        .iter()
        .rev()
        .find(|r| r.role == "assistant" && !r.summary && r.completed);
    steps >= max
        && last.is_some_and(|r| {
            r.error.is_none() && matches!(r.finish.as_deref(), Some("tool-calls" | "unknown"))
        })
}

/// How long the runner waits for OpenCode to abort a run held at its step limit before
/// it answers the held step anyway. The refused step sends nothing either way.
const STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl Runner {
    /// The limits for the model step OpenCode is about to send in `session_ref`.
    ///
    /// The step belongs to the run of the newest message OpenCode holds: its user
    /// message, or that run's latest answer. If that run already ended `max_steps`, the
    /// step is the one past its limit: the runner aborts the host's run while the step
    /// is held and refuses it, so nothing is sent. Otherwise the step carries the
    /// session's output cap, and is marked final when it is the run's last allowed
    /// step, so the plugin blocks the step's tool calls before they execute.
    pub(super) async fn step_limits(
        &self,
        session_ref: &str,
    ) -> Result<crate::bridge::shim::StepLimits, &'static str> {
        let (session, run, steps) = {
            let _guard = self.lock(session_ref).await;
            self.observe_locked(session_ref).await;
            let session = match self.session(session_ref) {
                Ok(Some(session)) => session,
                Ok(None) => return Err("session_missing"),
                Err(_) => return Err("session_unreadable"),
            };
            let rows = super::read::parse_rows(
                session
                    .history
                    .iter()
                    .filter_map(|s| serde_json::value::RawValue::from_string(s.clone()).ok())
                    .collect(),
            );
            let messages = self
                .delivered_messages(session_ref, &session)
                .map_err(|_| "ledger_unavailable")?;
            let attribution = super::read::attribute(&rows, &messages);
            let run_id = attribution.last().cloned().flatten();
            let run: Option<RunRecord> = match &run_id {
                Some(id) => self
                    .store
                    .read(session_ref, |tx| tx.run(id))
                    .map_err(|_| "runs_unreadable")?,
                None => None,
            };
            let mine: Vec<&Row> = rows
                .iter()
                .zip(&attribution)
                .filter(|(_, a)| a.is_some() && *a == &run_id)
                .map(|(r, _)| r)
                .collect();
            let steps = completed_steps(&mine);
            (session, run, steps)
        };
        let limits = of_session(&session.frozen);
        if run.as_ref().is_some_and(|r| {
            r.lineage == session.lineage
                && r.state == cortexkit_role_llm_runner::run::states::MAX_STEPS
        }) {
            tracing::info!(target: "runner", reason = "max_steps", "model step past the run's step limit refused; aborting the host run");
            if let Some(host) = &session.host {
                let _ =
                    tokio::time::timeout(STOP_WAIT, self.host.interrupt(&session.key, &host.id))
                        .await;
            }
            return Err("max_steps");
        }
        let final_step = run.is_some_and(|r| matches!(r.state.as_str(), "active" | "pending"))
            && limits.max_steps.is_some_and(|max| steps + 1 >= max);
        Ok(crate::bridge::shim::StepLimits {
            max_output_tokens: limits.max_output_tokens,
            final_step,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn decodes_the_three_limits_and_refuses_anything_else_by_name() {
        let params = parse(&object(json!({
            "tools": [], "generation": {"max_output_tokens": 300}, "stop_when": {"max_steps": 1}
        })))
        .unwrap();
        assert_eq!(
            params,
            RunParams {
                no_tools: true,
                max_output_tokens: Some(300),
                max_steps: Some(1)
            }
        );
        for (value, field) in [
            (json!({"tools": [{"name": "read"}]}), "tools"),
            (json!({"tools": "none"}), "tools"),
            (
                json!({"generation": {"temperature": 0.2}}),
                "generation.temperature",
            ),
            (
                json!({"generation": {"max_output_tokens": 0}}),
                "generation.max_output_tokens",
            ),
            (json!({"generation": 5}), "generation"),
            (
                json!({"stop_when": {"max_steps": -1}}),
                "stop_when.max_steps",
            ),
            (json!({"stop_when": {"text": "END"}}), "stop_when.text"),
        ] {
            let refusal = parse(&object(value.clone())).unwrap_err();
            assert_eq!(refusal.detail, Some(json!({"field": field})), "{value}");
        }
    }

    #[test]
    fn a_later_send_repeats_the_frozen_limits_or_omits_them_and_never_names_tools() {
        let frozen = frozen(
            &parse(&object(json!({
                "generation": {"max_output_tokens": 300}, "stop_when": {"max_steps": 2}
            })))
            .unwrap(),
        );
        assert!(check_follow(&object(json!({})), &frozen).is_ok());
        assert!(check_follow(
            &object(
                json!({"generation": {"max_output_tokens": 300}, "stop_when": {"max_steps": 2}})
            ),
            &frozen
        )
        .is_ok());
        for (value, field) in [
            (
                json!({"generation": {"max_output_tokens": 301}}),
                "generation.max_output_tokens",
            ),
            (
                json!({"stop_when": {"max_steps": 3}}),
                "stop_when.max_steps",
            ),
            (json!({"tools": []}), "tools"),
        ] {
            let refusal = check_follow(&object(value.clone()), &frozen).unwrap_err();
            assert_eq!(refusal.detail, Some(json!({"field": field})), "{value}");
        }
        // A session that froze no cap refuses one added later.
        let refusal = check_follow(
            &object(json!({"generation": {"max_output_tokens": 300}})),
            &Map::new(),
        )
        .unwrap_err();
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "generation.max_output_tokens"}))
        );
    }
}
