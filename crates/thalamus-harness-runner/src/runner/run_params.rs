//! The limits a send can name under llm-runner §9.3.1: `tools: []` (no tools),
//! `generation.max_output_tokens` (an output cap per model request), and
//! `stop_when.max_steps` (a cap on model steps per run). Each host declares and
//! enforces the limits it supports. The fourth run parameter, `generation.temperature`,
//! is read here too, but belongs to one run ([`super::temperature`]).
//!
//! These three are fixed when the session is admitted. `tools: []` is accepted only on
//! the admitting send, with or without a plan: the model is then offered no tools at
//! all, the plan's included. A later send carrying `tools` is refused regardless of
//! its value. `generation` and `stop_when`
//! are frozen like the other admission members: a later send repeats them exactly or
//! omits them, and one that differs is refused naming the member.
use super::read::Row;
use super::*;

pub const MAX_STEPS_REACHED: &str = "max_steps_reached";
pub const OUTPUT_LIMIT_REACHED: &str = "output_limit_reached";

/// The run limits a single send asks for: an output-token cap and a maximum number of
/// model steps. Absent fields mean the send asks for no such limit.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RunParams {
    /// `tools: []`: the session is created with every tool denied.
    pub no_tools: bool,
    pub max_output_tokens: Option<u64>,
    pub max_steps: Option<u64>,
    /// `generation.temperature`, for the send's own run.
    pub temperature: Option<f64>,
}

/// Refuse any member of `group` (`generation`, `stop_when`) other than those this runner
/// honours there, by its full name: `generation.top_p`, say.
fn only_members(object: &Map<String, Value>, group: &str, names: &[&str]) -> Result<(), Refusal> {
    let other = object
        .get(group)
        .and_then(Value::as_object)
        .and_then(|members| {
            members
                .keys()
                .find(|k| !names.contains(&k.as_str()))
                .cloned()
        });
    match other {
        Some(other) => Err(Refusal::invalid(format!("{group}.{other}"))),
        None => Ok(()),
    }
}

/// Decode the run limits a send names, through llm-runner's typed accessors
/// (`SendRequest::no_tools`, `max_output_tokens`, `max_steps`), which read the members
/// at their wire positions and name the offending field of a malformed one. A
/// non-empty `tools` is still refused: this runner offers no per-send tool list, only
/// "no tools at all". A null `tools` or `stop_when` is taken as absent, as for the send's other
/// members. A null `generation` is refused: llm-runner §9.3.1 accepts only an object there.
pub(super) fn parse(object: &Map<String, Value>) -> Result<RunParams, Refusal> {
    let mut request = cortexkit_role_llm_runner::send::SendRequest::new("", "");
    for member in ["tools", "generation", "stop_when"] {
        let kept = |value: &&Value| member == "generation" || !value.is_null();
        if let Some(value) = object.get(member).filter(kept) {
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
    let temperature = request.temperature().map_err(Refusal::invalid)?;
    let generation = ["max_output_tokens", "temperature"];
    only_members(&request.runner_params, "generation", &generation)?;
    only_members(&request.runner_params, "stop_when", &["max_steps"])?;
    Ok(RunParams {
        no_tools,
        max_output_tokens,
        max_steps,
        temperature,
    })
}

/// Refuse with `invalid_params`, naming the field, any limit this host can't enforce,
/// whether the send asks for it or it is an output cap or step limit the session froze
/// at admission. The runner contract says a run limit is either honoured or refused by name, never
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
    if sent.temperature.is_some() && !support.temperature {
        return Err(Refusal::invalid(super::temperature::FIELD));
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
pub fn of_session(frozen: &Map<String, Value>) -> RunParams {
    RunParams {
        no_tools: false,
        max_output_tokens: frozen
            .get("generation")
            .and_then(|g| g["max_output_tokens"].as_u64()),
        max_steps: frozen
            .get("stop_when")
            .and_then(|s| s["max_steps"].as_u64()),
        temperature: None,
    }
}

/// Limits resolved by routing for a run. Their rule or catalog source is not stored.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RoutedLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
}

/// A selection's limits are for the model that admission asked routing to serve.
pub(crate) struct ModelLimits<'a> {
    pub(crate) provider: &'a str,
    pub(crate) model: &'a str,
    pub(crate) limits: RoutedLimits,
}

impl ModelLimits<'_> {
    pub(super) fn for_run(&self, run: &RunRecord) -> Option<RoutedLimits> {
        run.model
            .as_ref()
            .is_none_or(|model| model.provider == self.provider && model.model == self.model)
            .then_some(self.limits)
    }
}

impl RoutedLimits {
    pub(crate) fn from_answer(answer: &Value) -> Option<Self> {
        let limits =
            <cortexkit_role_routing::limits::ResolvedLimits as serde::Deserialize>::deserialize(
                answer.get("limits")?,
            )
            .ok()?;
        Self::from_resolved(&limits)
    }

    pub(crate) fn from_resolved(
        limits: &cortexkit_role_routing::limits::ResolvedLimits,
    ) -> Option<Self> {
        (limits.context_tokens.is_some() || limits.output_tokens.is_some()).then_some(Self {
            context_tokens: limits.context_tokens,
            output_tokens: limits.output_tokens,
        })
    }

    pub(super) fn lower(self, next: Self) -> Self {
        fn lower(left: Option<u64>, right: Option<u64>) -> Option<u64> {
            match (left, right) {
                (Some(left), Some(right)) => Some(left.min(right)),
                _ => left.or(right),
            }
        }
        Self {
            context_tokens: lower(self.context_tokens, next.context_tokens),
            output_tokens: lower(self.output_tokens, next.output_tokens),
        }
    }

    pub(super) fn exact_output(self, caller: Option<u64>) -> Option<u64> {
        self.output_tokens
            .map(|cap| caller.map_or(cap, |caller| cap.min(caller)))
    }
}

impl RunRecord {
    pub(super) fn freeze_routed_limits(&mut self, limits: Option<RoutedLimits>) -> bool {
        let Some(limits) = limits else { return false };
        let next = Some(
            self.routed_limits
                .map_or(limits, |frozen| frozen.lower(limits)),
        );
        if next == self.routed_limits {
            return false;
        }
        self.routed_limits = next;
        true
    }
}

pub(super) fn routed_limits(
    tx: &super::store::Tx<'_>,
    session: &super::SessionRecord,
    run: Option<&RunRecord>,
) -> rusqlite::Result<RoutedLimits> {
    if let Some(limits) = run.and_then(|run| run.routed_limits) {
        return Ok(limits);
    }
    let selected = session.head_selection.current.as_ref();
    let model = run
        .and_then(|run| run.model.as_ref())
        .map(|model| (model.provider.as_str(), model.model.as_str()))
        .or_else(|| selected.map(|model| (model.provider.as_str(), model.model.as_str())))
        .or_else(|| {
            session
                .host_model
                .as_ref()
                .or(session.launch.model.as_ref())
                .map(|model| (model.provider.as_str(), model.id.as_str()))
        });
    let Some((provider, model)) = model else {
        return Ok(RoutedLimits::default());
    };
    Ok(tx
        .previous_routed_limits(
            &session.lineage,
            run.map(|run| run.run_id.as_str()),
            provider,
            model,
            selected
                .filter(|choice| choice.provider == provider && choice.model == model)
                .map(|choice| {
                    session
                        .head_selection
                        .model_switched_at_ms
                        .unwrap_or(choice.at_ms)
                }),
        )?
        .unwrap_or_default())
}

impl Runner {
    /// The run limits session `session_ref` froze when it was admitted, which hold every
    /// run of it: for a host that holds them itself at each model request and tool call
    /// (Claude Code's gateway and gate). `no_tools` is the session's launch's.
    pub fn run_limits(&self, session_ref: &str) -> Result<RunParams, Refusal> {
        self.gateway_run_limits(session_ref)
            .map(|(limits, _)| limits)
    }

    /// Also tell a gateway whether it needs to keep evidence of the messages it sends.
    /// This shares the limits' session read so an ordinary request adds no store work.
    pub fn gateway_run_limits(&self, session_ref: &str) -> Result<(RunParams, bool), Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::transient("session record missing"))?;
        Ok((
            RunParams {
                no_tools: session.launch.no_tools,
                ..of_session(&session.frozen)
            },
            super::answer_check::applicable(&session).is_some(),
        ))
    }

    /// Read the exact cap after account selection, for the run that asked for the account.
    pub fn exact_output_limit(
        &self,
        session_ref: &str,
        run_id: &str,
    ) -> Result<Option<u64>, Refusal> {
        self.exact_output_limit_for(session_ref, Some(run_id))
    }

    /// The exact output cap to hand to a host before its model request asks for a step.
    pub fn surface_output_limit(&self, session_ref: &str) -> Result<Option<u64>, Refusal> {
        self.exact_output_limit_for(session_ref, None)
    }

    fn exact_output_limit_for(
        &self,
        session_ref: &str,
        run_id: Option<&str>,
    ) -> Result<Option<u64>, Refusal> {
        Ok(self.store.snapshot(session_ref, |tx| {
            let Some(session) = tx.session::<super::SessionRecord>()? else {
                return Ok(None);
            };
            let run = if let Some(run_id) = run_id {
                let Some(run) = tx.run_state::<RunRecord>(run_id)? else {
                    return Ok(None);
                };
                Some(run)
            } else {
                tx.live_runs::<RunRecord>()?
                    .into_iter()
                    .max_by_key(|run| run.state == "active")
            };
            Ok(routed_limits(tx, &session, run.as_ref())?
                .exact_output(of_session(&session.frozen).max_output_tokens))
        })?)
    }

    /// Freeze an output cap and a step limit on session `session_ref`, as an admitting send
    /// naming them records them: for tests whose session was opened another way.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn freeze_run_limits(
        &self,
        session_ref: &str,
        max_output_tokens: Option<u64>,
        max_steps: Option<u64>,
    ) {
        let mut session = self.session(session_ref).unwrap().unwrap();
        session.frozen.make_mut().extend(frozen(&RunParams {
            no_tools: false,
            max_output_tokens,
            max_steps,
            temperature: None,
        }));
        self.store
            .write(session_ref, |tx| tx.put_session(&session, self.now()))
            .unwrap();
    }

    /// The run limits the next model request of `session_ref` is held to, for a host
    /// that renders each request itself (OpenCode 2): the frozen output cap, and the
    /// step limit with the steps the session's current run has completed. `final_step`
    /// marks the run's last allowed step, whose tool calls must not run; `reached` marks
    /// a request past it, which is not sent. `cut` marks a request after the run's answer
    /// was cut at the output cap: the host asks again to continue that answer, which
    /// the cap forbids, so it isn't sent either. The newest indexed entry can also
    /// identify a run whose limit or tool-loop stop still applies. An empty object means
    /// no frozen limit or stop to report.
    /// Steps are counted from the run's stored answers, so the host must hand over the
    /// run's finished messages before asking.
    pub fn step_limits(&self, session_ref: &str) -> Result<Value, Refusal> {
        self.step_limits_with(session_ref, false)
    }

    /// Pi takes in the journal before it answers a step. If intake has already ended
    /// the run, the newest entry can still identify the turn trying to continue. A
    /// queued send is not that turn until its prompt actually lands.
    pub fn pi_step_limits(&self, session_ref: &str) -> Result<Value, Refusal> {
        self.step_limits_with(session_ref, true)
    }

    fn step_limits_with(&self, session_ref: &str, pi_step: bool) -> Result<Value, Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::transient("session record missing"))?;
        let limits = of_session(&session.frozen);
        // The run a request belongs to: the active one, or else the newest still pending,
        // whose prompt the host may have started on before the runner saw it land.
        let tool_loop = cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP;
        let (own, (run_id, steps, cut, three_cuts, loop_stopped, exact_output)) =
            self.store.read(session_ref, |tx| {
                let runs = tx.live_runs::<RunRecord>()?;
                let newest =
                    |state: &str| runs.iter().rev().find(|run| run.state == state).cloned();
                let journal_run = if pi_step {
                    tx.newest_entry_run(&session.lineage)?.flatten()
                } else {
                    None
                };
                let run_id = journal_run.or_else(|| {
                    newest("active")
                        .or_else(|| newest("pending"))
                        .map(|run| run.run_id)
                });
                let run_id = match run_id {
                    // A limit stop's empty abort row is not owned by the model run. If
                    // there is no new prompt, the ended run can still be the one asked for.
                    None if pi_step => tx
                        .newest_run_summary::<RunRecord>(&session.lineage, None)?
                        .map(|(_, run)| run.run_id),
                    None => {
                        let last = tx.newest_entry_run(&session.lineage)?.flatten();
                        if let Some(run) = last {
                            let (three, cut) =
                                super::cut_steps::decision(tx, &session.lineage, &run)?;
                            let stopped = tx.run_state::<RunRecord>(&run)?.is_some_and(|run| {
                                run.error
                                    .as_ref()
                                    .is_some_and(|error| error["provider_code"] == tool_loop)
                            });
                            (three || cut || stopped).then_some(run)
                        } else {
                            None
                        }
                    }
                    other => other,
                };
                let Some(run_id) = run_id else {
                    let exact =
                        routed_limits(tx, &session, None)?.exact_output(limits.max_output_tokens);
                    return Ok((Default::default(), (None, 0, false, false, false, exact)));
                };
                let facts = tx.run_facts(&session.lineage, &run_id)?;
                let (three_cuts, cut) = super::cut_steps::decision(tx, &session.lineage, &run_id)?;
                let run = tx.run_state::<RunRecord>(&run_id)?;
                let own = match &run {
                    Some(run) if !run.terminal() => super::temperature::OwnTerms::of(run),
                    // Pi's newest entry can still be of the run before this one.
                    _ => self
                        .admitted_run_in(tx)?
                        .as_ref()
                        .map_or_else(Default::default, super::temperature::OwnTerms::of),
                };
                let loop_stopped = run.as_ref().is_some_and(|run| {
                    run.error
                        .as_ref()
                        .is_some_and(|error| error["provider_code"] == tool_loop)
                });
                Ok((
                    own,
                    (
                        Some(run_id),
                        facts.map_or(0, |facts| facts.completed_steps),
                        cut,
                        three_cuts,
                        loop_stopped,
                        routed_limits(tx, &session, run.as_ref())?
                            .exact_output(limits.max_output_tokens),
                    ),
                ))
            })?;
        let max_output_tokens = exact_output.or(limits.max_output_tokens);
        if max_output_tokens.is_none()
            && limits.max_steps.is_none()
            && own == Default::default()
            && !cut
            && !three_cuts
            && !loop_stopped
        {
            return Ok(json!({}));
        }
        let max = limits.max_steps;
        let mut answer = json!({
            "max_output_tokens": max_output_tokens,
            "max_steps": max,
            // A temperature or a reasoning mode holds for one run, so each of the run's
            // requests has to ask whether it has one.
            "every_step": max.is_some()
                || limits.max_output_tokens.is_some()
                || own != Default::default(),
            "run_id": run_id,
            "completed_steps": steps,
            "final_step": max.is_some_and(|max| steps + 1 >= max),
            "reached": max.is_some_and(|max| steps >= max),
            "cut": cut,
            "three_cuts": three_cuts,
            "tool_loop": loop_stopped,
        });
        if exact_output.is_some() {
            answer["output_exact"] = json!(true);
        }
        if let Some(temperature) = own.temperature {
            answer["temperature"] = json!(temperature);
        }
        if own.fast_claude {
            answer["service_tier"] = json!(super::service_tier::ServiceTier::Fast);
        }
        if own.persistent {
            answer["reasoning_mode"] = json!(super::persistent::PERSISTENT);
        }
        Ok(answer)
    }

    /// Count a Pi call's stored reply, not whichever run is active now. A call
    /// already dispatched is answered from its existing record before this check.
    pub fn pi_tool_at_step_limit(
        &self,
        reference: &str,
        mid: &str,
        max: u64,
    ) -> Result<bool, &'static str> {
        self.store
            .snapshot(reference, |tx| {
                let Some(session) = tx.session::<SessionRecord>()? else {
                    return Ok(Err("session_missing"));
                };
                let Some(entry) = tx.entry_index_by_mid(&session.lineage, mid)? else {
                    return Ok(Err("unmatched_call_key"));
                };
                let Some(run) = entry.run_id.as_deref() else {
                    return Ok(Err("unmatched_call_key"));
                };
                let Some(facts) = tx.run_facts(&session.lineage, run)? else {
                    return Ok(Err("unmatched_call_key"));
                };
                if facts.final_assistant != Some(entry.ordinal) {
                    return Ok(Err("unmatched_call_key"));
                }
                if facts.completed_steps >= max {
                    return Ok(Ok(true));
                }
                if tx
                    .run_state::<RunRecord>(run)?
                    .is_none_or(|run| run.state != "active")
                {
                    return Ok(Err("unmatched_call_key"));
                }
                Ok(Ok(false))
            })
            .map_err(|_| "shim_unavailable")?
    }

    /// Keep the refusal before asking Pi to stop. If Pi records the aborted attempt,
    /// journal intake can distinguish it from an aborted response the model started,
    /// even if it has already ended a run on its cut final answer.
    pub fn keep_pi_limit_stop(
        &self,
        reference: &str,
        run_id: &str,
        reason: &str,
    ) -> Result<bool, &'static str> {
        self.store
            .write(reference, |tx| {
                let Some(run) = tx.run_state::<RunRecord>(run_id)? else {
                    return Ok(false);
                };
                if reason == OUTPUT_LIMIT_REACHED {
                    super::cut_steps::guard_final_answer(tx, &run, reason)?;
                }
                if run.terminal() {
                    return Ok(false);
                }
                tx.set_step_refusal(
                    Some(&StepRefusal {
                        run_id: run_id.to_owned(),
                        reason: reason.to_owned(),
                    }),
                    self.now(),
                )?;
                Ok(true)
            })
            .map_err(|_| "store_busy")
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
    if object
        .get("generation")
        .is_some_and(|generation| generation.get("max_output_tokens").is_some())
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

/// The model steps a run has completed: its finished, error-free answers. Each host
/// writes one assistant entry per model step.
fn completed_steps(rows: &[&Row]) -> u64 {
    rows.iter()
        .filter(|r| r.role == "assistant" && !r.summary && r.completed && r.error.is_none())
        .count() as u64
}

/// Whether `row`, a finished model step, asked for a tool call that leads to another
/// step. Read from the step's own tool calls, never from its finish reason: a provider
/// can report `unknown` for a step with no tool call, or `stop` for one with tool calls,
/// and the host keeps looping on a call it runs whatever the step's finish reason says.
/// A call the provider ran itself needs no further model step.
pub(super) fn requested_tool_call(row: &Row) -> bool {
    row.calls_host_tools
}

/// The run's newest finished model step, when it finished without an error.
fn last_good_step<'a>(rows: &[&'a Row]) -> Option<&'a Row> {
    rows.iter()
        .rev()
        .find(|r| r.role == "assistant" && !r.summary && r.completed)
        .copied()
        .filter(|r| r.error.is_none())
}

/// Whether a run whose host rows are `rows` has used its last allowed step and that
/// step asked for a tool call that would need another step: the run ends `max_steps`
/// (CONTRACT.md §9.3.1). A last step with no tool call ends the run `completed`
/// instead ([`answered_at_limit`]).
pub(super) fn reached(max_steps: Option<u64>, rows: &[&Row]) -> bool {
    let Some(max) = max_steps else {
        return false;
    };
    completed_steps(rows) >= max && last_good_step(rows).is_some_and(requested_tool_call)
}

/// Whether a run whose host rows are `rows` has used its last allowed step and that
/// step asked for no tool call: the run ends `completed` with that step as its final
/// message, whatever finish reason OpenCode recorded for it. OpenCode keeps looping
/// after a step it reports as `unknown`, so the run has to end here rather than wait
/// for the host to go idle; the plugin refuses the step OpenCode starts next, because
/// the window's limits name the run's step limit as reached.
pub(super) fn answered_at_limit(max_steps: Option<u64>, rows: &[&Row]) -> bool {
    let Some(max) = max_steps else {
        return false;
    };
    completed_steps(rows) >= max && last_good_step(rows).is_some_and(|r| !requested_tool_call(r))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn object(value: Value) -> Map<String, Value> {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn decodes_each_parameter_and_refuses_anything_else_by_name() {
        let params = parse(&object(json!({
            "tools": [], "generation": {"max_output_tokens": 300}, "stop_when": {"max_steps": 1}
        })))
        .unwrap();
        assert_eq!(
            params,
            RunParams {
                no_tools: true,
                max_output_tokens: Some(300),
                max_steps: Some(1),
                temperature: None,
            }
        );
        for temperature in [json!(0), json!(0.7), json!(2)] {
            let params =
                parse(&object(json!({"generation": {"temperature": temperature}}))).unwrap();
            assert_eq!(params.temperature, temperature.as_f64());
        }
        for (value, field) in [
            (json!({"tools": [{"name": "read"}]}), "tools"),
            (json!({"tools": "none"}), "tools"),
            (
                json!({"generation": {"temperature": 2.1}}),
                "generation.temperature",
            ),
            (
                json!({"generation": {"temperature": -0.1}}),
                "generation.temperature",
            ),
            (
                json!({"generation": {"temperature": "0.2"}}),
                "generation.temperature",
            ),
            (json!({"generation": {"top_p": 0.2}}), "generation.top_p"),
            (
                json!({"generation": {"max_output_tokens": 0}}),
                "generation.max_output_tokens",
            ),
            (json!({"generation": 5}), "generation"),
            (json!({"generation": null}), "generation"),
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
        // A temperature is the run's own, so it leaves the frozen cap as it is.
        let own = json!({"generation": {"temperature": 0.2}});
        assert!(check_follow(&object(own), &frozen).is_ok());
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

    /// A Claude Code step (an `anthropic-messages` body) that holds a `tool_use` block asked
    /// for a call, which needs another step: a run whose last allowed step it is ends
    /// `max_steps`. A step with only text ends such a run `completed`.
    #[test]
    fn a_claude_code_step_asks_for_another_step_by_its_tool_use_blocks() {
        let body =
            |value: Value| serde_json::value::RawValue::from_string(value.to_string()).unwrap();
        let rows = super::super::read::parse_indexed(vec![
            (
                "msg_call".into(),
                body(json!({"role": "assistant", "content": [
                    {"type": "text", "text": "calling"},
                    {"type": "tool_use", "id": "toolu_1", "name": "echo", "input": {}}]})),
            ),
            (
                "msg_text".into(),
                body(json!({"role": "assistant", "content": [{"type": "text", "text": "done"}]})),
            ),
        ]);
        assert!(requested_tool_call(&rows[0]));
        assert!(!requested_tool_call(&rows[1]));
        assert!(reached(Some(1), &[&rows[0]]));
        assert!(!answered_at_limit(Some(1), &[&rows[0]]));
        assert!(!reached(Some(1), &[&rows[1]]));
        assert!(answered_at_limit(Some(1), &[&rows[1]]));
    }

    /// A Pi step that holds a `toolCall` block asked for a call Pi runs, which needs
    /// another step, whatever its `stopReason` says: a run whose last allowed step it is
    /// ends `max_steps`. A Pi step with only text ends such a run `completed`.
    #[test]
    fn a_pi_step_asks_for_another_step_by_its_tool_call_blocks() {
        let entry = |id: &str, content: Value| {
            serde_json::value::RawValue::from_string(
                json!({"type": "message", "id": id, "parentId": null,
                    "timestamp": "2026-10-31T10:00:00.000Z",
                    "message": {"role": "assistant", "stopReason": "stop", "content": content}})
                .to_string(),
            )
            .unwrap()
        };
        let rows = super::super::read::parse_rows(vec![
            entry(
                "e1",
                json!([{"type": "text", "text": "calling"},
                    {"type": "toolCall", "id": "call_1", "name": "read", "arguments": {}}]),
            ),
            entry("e2", json!([{"type": "text", "text": "done"}])),
        ]);
        assert!(requested_tool_call(&rows[0]));
        assert!(!requested_tool_call(&rows[1]));
        assert!(reached(Some(1), &[&rows[0]]));
        assert!(!answered_at_limit(Some(1), &[&rows[0]]));
        assert!(!reached(Some(1), &[&rows[1]]));
        assert!(answered_at_limit(Some(1), &[&rows[1]]));
    }
}
