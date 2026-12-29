//! Claude Code head forks run through the gateway without starting another host process.
//!
//! Every main-thread request of a Claude Code head goes through the module's gateway, which
//! keeps the session's last few exactly as they went out, each with its reply
//! (`claude_code::gateway`'s `kept.rs`). So a fork needs no Claude Code process and writes
//! nothing to one: the gateway sends the fork's request itself, and the head's session file
//! never sees it.
//!
//! - Prepare starts no host process. It saves the newest request the head had sent, with
//!   its answer if it was whole by then, finished its turn and asks for no tool. The
//!   fork's own session (`cc-fork-<id>`) names its request to routing and to billing.
//! - An ask uses the kept base if it's still in memory, or the saved copy otherwise. It
//!   refuses `fork_base_unavailable` if neither exists, or if the head no longer holds the
//!   message at which the fork was prepared. Claude Code builds its requests from its
//!   journal in ways the module can't reproduce, so it never supplies a replacement base.
//! - Routing must admit the head's account, frozen at the preparation, for each attempt
//!   ([`fork_account`]); any refusal or hold refuses the ask before anything is sent.
//! - Requests go out on the admitted account (the base's own when routing admitted none).
//!   Without an allowlist a tool call still ends the fork. With one, the shared runner
//!   authorizes each send and each call, and records each answered request before any tool
//!   wait. Only the legacy single-request path bills at the end of the ask.
use super::{
    gateway::{ForkAsk, ForkBase, ForkSent},
    host::ClaudeCodeHost,
};
use crate::payer::report::{Row, Usage};
use crate::runner::{
    fork::{
        base_unavailable,
        claude_code::{base_path, erase_base, fork_account, PROVIDER, SESSION_PREFIX},
        effort, fork_answer_row, state, tools, AskRecord, Flight, FlightRecord, ForkBill, ForkHost,
        ForkRecord, ForkReply, Forks, ReplyFinish,
    },
    Refusal, Runner, SessionRecord,
};
use cortexkit_role_llm_runner::usage::{RunUsage, StepUsage};
use serde_json::{json, Value};
use std::sync::Arc;

#[async_trait::async_trait]
impl ForkHost for ClaudeCodeHost {
    fn forks(&self) -> &Arc<Forks> {
        self.fork_flights()
    }

    fn fork_session(&self, id: &str) -> String {
        format!("{SESSION_PREFIX}{id}")
    }

    /// The question has no message of its own anywhere: the branch lists the fork's
    /// answered asks by their ids.
    fn question_entry(&self, ask_id: &str) -> String {
        ask_id.to_owned()
    }

    /// The model the head's newest run selected; else the one its newest kept request went
    /// to; else the one it was launched on.
    async fn session_model(&self, session: &SessionRecord, _head: &str) -> Option<Value> {
        let reference = &session.launch.session_ref;
        let model = self
            .selected_model(reference)
            .or_else(|| self.fork_lane()?.newest_model(reference))
            .or_else(|| session.launch.model.as_ref().map(|model| model.id.clone()))?;
        Some(json!({"providerID": PROVIDER, "id": model}))
    }

    /// Save this fork's base beside the head's files, never on the head's request path.
    async fn prepare(
        &self,
        runner: &Runner,
        _session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal> {
        let Some(lane) = self.fork_lane() else {
            return Ok(());
        };
        let deadline = tokio::time::Instant::now() + self.forks().ask_limit();
        let Some(base) = lane
            .wait_base(&record.session_ref, record.based_at_ms, deadline)
            .await
        else {
            // A head with no kept request still gets a fork id, but its asks are refused.
            return Ok(());
        };
        let path = base_path(runner, record)?
            .ok_or_else(|| Refusal::transient("the Claude Code session folder isn't known"))?;
        let (head, fork_id) = (record.head.clone(), record.fork_id.clone());
        let writer = lane.clone();
        let base = tokio::task::spawn_blocking(move || {
            writer
                .save_base(&base, &path, &head, &fork_id)
                .map(|()| base)
        })
        .await
        .map_err(|_| Refusal::transient("saving the Claude Code fork's base did not finish"))?
        .map_err(|error| {
            tracing::warn!(target: "runner", fork = %record.fork_id, %error,
                    "could not save the Claude Code fork's base");
            Refusal::transient("the Claude Code fork's base couldn't be saved")
        })?;
        lane.remember_base(&record.fork_id, &base);
        Ok(())
    }

    /// The flight's step names the message the head stored at the fork's preparation, which
    /// the head must still hold for the fork to have a base.
    fn flight(
        &self,
        _runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        _question: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        let mut step = json!({"at": fork.at, "based_at_ms": fork.based_at_ms});
        if let Some(hint) = record.effort_hint {
            step["effort"] = json!(hint.effort);
        }
        Arc::new(Flight::of(fork, ask_id, record, step, Value::Null))
    }

    /// Take the fork's base, have routing admit the head's account, and send the question
    /// through the gateway.
    async fn turn(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        flight: &Arc<Flight>,
        question: &str,
    ) -> Result<ForkReply, Refusal> {
        let lane = self
            .fork_lane()
            .ok_or_else(|| Refusal::transient("the Claude Code gateway isn't running"))?;
        let deadline = tokio::time::Instant::now() + self.forks().ask_limit();
        let mut stop = flight.stop.subscribe();
        let failed = || Ok(ForkReply::failed(RunUsage::new()));
        let base = match lane.prepared_base(&fork.fork_id, fork.based_at_ms) {
            Some(base) => base,
            None => {
                let unavailable = || base_unavailable("the fork's prepared base isn't available");
                let path = base_path(runner, fork)?.ok_or_else(unavailable)?;
                let (head, fork_id) = (fork.head.clone(), fork.fork_id.clone());
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => return failed(),
                    saved = tokio::task::spawn_blocking(move || ForkBase::load(&path, &head, &fork_id)) => {
                        saved.ok().and_then(Result::ok).ok_or_else(unavailable)?
                    }
                }
            }
        };
        let tool_run = flight.tool_run.get();
        if tool_run.is_none() {
            if !runner.fork_base_stands(flight) {
                return Err(base_unavailable("the head no longer holds the fork's base"));
            }
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => return failed(),
                _ = tokio::time::sleep_until(deadline) => {
                    flight.stop.send_replace(true);
                    return failed();
                }
                result = fork_account(runner, flight) => result?,
            }
        }
        let branch = runner.fork_branch(fork);
        // The head's own output cap, as OpenCode 2's plugin and Pi's extension take it for
        // a fork's request.
        let max_tokens = runner
            .session(&fork.session_ref)
            .ok()
            .flatten()
            .and_then(|session| {
                crate::runner::run_params::of_session(&session.frozen).max_output_tokens
            });
        let ask = ForkAsk {
            #[cfg(feature = "test-support")]
            test_fork_id: Some(&fork.fork_id),
            effort: runner.fork_effort_hint(
                crate::runner::host::CLAUDE_CODE,
                &json!({"providerID": PROVIDER, "id": base.model()}),
                effort::level(&flight.step["effort"]),
            ),
            branch: &branch,
            question,
            max_tokens,
            account: flight.admitted().map(|admitted| admitted.account),
            limit: deadline.saturating_duration_since(tokio::time::Instant::now()),
            stop: &flight.stop,
        };
        if let Some(run) = tool_run {
            // The runner owns the deadline and gives a stopped send time to report its usage.
            return lane
                .ask_with_tools(
                    &base,
                    ask,
                    ToolAsk {
                        runner,
                        fork,
                        flight,
                        policy: &run.policy,
                    },
                )
                .await;
        }
        runner.fork_grant_legacy_step(flight)?;
        let sent = lane.ask(&base, ask).await;
        let sent = match sent {
            Ok(sent) => sent,
            Err(why) => {
                runner.fork_step_not_bought(flight, 1)?;
                if let super::gateway::NotSent::Untrusted(refusal) = why {
                    return Err(refusal.refusal());
                }
                tracing::warn!(target: "runner", fork = %fork.fork_id, %why,
                    "a fork's request couldn't be sent; the question fails");
                return Ok(ForkReply::failed(RunUsage::new()));
            }
        };
        note_unbought(runner, flight, 1, &sent)?;
        tracing::info!(target: "runner", fork = %fork.fork_id, attempt = flight.attempt,
            status = ?sent.status, answer_joins = base.answer_joins(), model = %base.model(),
            "a fork's request was sent through the Claude Code gateway");
        let mut reply = sent_reply(&sent);
        reply.effort_applied =
            effort::confirmed(effort::level(&flight.step["effort"]), sent.effort_applied);
        reply.payer = claude_code_fork_payer(runner, fork, flight, &sent);
        Ok(reply)
    }

    /// The last instance's request went with its process: the attempt is answered
    /// `model_error`, as one whose answer never came.
    async fn resume(
        &self,
        runner: &Runner,
        fork: &ForkRecord,
        ask_id: &str,
        ask: &AskRecord,
        record: &FlightRecord,
        _claim: &mut state::Claim,
    ) -> Result<(Arc<Flight>, Result<ForkReply, Refusal>), Refusal> {
        let flight = self.flight(runner, fork, ask_id, &ask.question, record);
        tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
            "a fork's question in flight at restart has no answer to wait for; it failed");
        Ok((flight, Ok(ForkReply::failed(RunUsage::new()))))
    }

    /// Stop the request of the question the fork is asking now, if any.
    async fn interrupt(&self, _runner: &Runner, fork: &ForkRecord) {
        if let Some(flight) = self.forks().flying(&fork.fork_id) {
            flight.stop.send_replace(true);
        }
    }

    async fn end(&self, runner: &Runner, fork: &ForkRecord) -> bool {
        if let Some(lane) = self.fork_lane() {
            lane.forget_base(&fork.fork_id);
        }
        erase_base(runner, fork)
    }
}

/// The gateway's link to the shared runner for this question, not the head's tool lane.
pub(crate) struct ToolAsk<'a> {
    runner: &'a Runner,
    fork: &'a ForkRecord,
    flight: &'a Flight,
    pub(crate) policy: &'a tools::AskPolicy,
}

impl ToolAsk<'_> {
    pub(crate) fn base(&self, generation: Option<u64>) {
        self.runner.fork_tool_base(
            crate::runner::host::CLAUDE_CODE,
            &self.flight.fork_id,
            &self.flight.run_id,
            generation,
        );
    }

    pub(crate) async fn step(&self) -> Result<Value, Refusal> {
        let answer = self
            .runner
            .fork_step_for(
                crate::runner::host::CLAUDE_CODE,
                &self.flight.fork_id,
                &self.flight.run_id,
            )
            .await;
        if let Some(refusal) = self.flight.refusal() {
            return Err(refusal);
        }
        Ok(answer)
    }

    pub(crate) fn account(&self) -> Option<crate::routing::Choice> {
        self.flight.admitted().map(|admitted| admitted.account)
    }

    pub(crate) fn report(&self, step: u64, sent: &ForkSent) -> Result<bool, Refusal> {
        note_unbought(self.runner, self.flight, step, sent)?;
        let payer = claude_code_fork_payer(self.runner, self.fork, self.flight, sent);
        if let Some(stopped) = &sent.stopped {
            let mut content = tools::ReplyContent::default();
            for block in &stopped.blocks {
                match block["type"].as_str() {
                    Some("text") => {
                        content.push_text(block["text"].as_str().unwrap_or_default(), false)
                    }
                    Some("thinking") if block["redacted"] != true => {
                        content.push_text(block["thinking"].as_str().unwrap_or_default(), true);
                    }
                    Some("tool_use" | "server_tool_use") => content.arguments(&block["input"]),
                    _ => {}
                }
            }
            let request = (sent.usage.input.is_none()
                && (stopped.started || !stopped.blocks.is_empty()))
            .then(|| {
                let body: Value = serde_json::from_slice(&stopped.request).ok()?;
                let prompt = ["system", "messages", "tools"]
                    .into_iter()
                    .filter_map(|member| body.get(member).map(Value::to_string))
                    .collect::<Vec<_>>();
                tools::ReplyRequest::from_payload(&sent.model, prompt.iter().map(String::as_str))
            })
            .flatten();
            return self.runner.fork_cut_report(
                self.flight,
                step,
                tools::CutStep {
                    provider: PROVIDER,
                    model: &sent.model,
                    counts: Usage {
                        output: stopped.output,
                        ..reported_usage(sent)
                    },
                    content,
                    reply_began: stopped.started,
                    output_includes_reasoning: true,
                    request,
                    payer,
                },
            );
        }
        self.runner.fork_step_report(
            crate::runner::host::CLAUDE_CODE,
            &self.flight.fork_id,
            &self.flight.run_id,
            step,
            PROVIDER,
            &sent.model,
            step_usage(sent),
            payer,
            sent.outcome == crate::payer::report::names::COMPLETED,
        )
    }

    pub(crate) fn not_bought(&self, step: u64) -> Result<(), Refusal> {
        self.runner.fork_step_not_bought(self.flight, step)
    }

    pub(crate) async fn execute(
        &self,
        step: u64,
        name: &str,
        id: &str,
        input: Value,
        position: Option<crate::runner::host::ToolPosition>,
    ) -> crate::native_tools::Outcome {
        self.runner
            .fork_tool_execute(
                crate::runner::host::CLAUDE_CODE,
                &self.flight.fork_id,
                &self.flight.run_id,
                step,
                name,
                id,
                input,
                position,
            )
            .await
    }

    pub(crate) fn reply(&self, sent: &ForkSent) -> ForkReply {
        let mut reply = sent_reply(sent);
        reply.effort_applied = effort::confirmed(
            effort::level(&self.flight.step["effort"]),
            sent.effort_applied,
        );
        reply
    }
}

fn note_unbought(
    runner: &Runner,
    flight: &Flight,
    step: u64,
    sent: &ForkSent,
) -> Result<(), Refusal> {
    if (!sent.reached && sent.status.is_none())
        || sent
            .status
            .is_some_and(|status| (400..500).contains(&status) && status != 408)
    {
        runner.fork_step_not_bought(flight, step)?;
    }
    Ok(())
}

fn step_usage(sent: &ForkSent) -> StepUsage {
    let mut step = StepUsage::unreported();
    step.input_tokens = sent.usage.input;
    step.cached_input_tokens = sent.usage.cache_read;
    step.cache_write_tokens = sent.usage.cache_write;
    step.output_tokens = sent.usage.output;
    step
}

/// What a fork's request came to, as a [`ForkReply`]: its usage under the model it went
/// to, and its answer unless it failed.
fn sent_reply(sent: &ForkSent) -> ForkReply {
    let mut usage = RunUsage::new();
    if sent.usage.reported() || sent.finish != ReplyFinish::ModelError {
        usage.record_step(PROVIDER, &sent.model, None, step_usage(sent));
    }
    if sent.finish == ReplyFinish::ModelError {
        return ForkReply::failed(usage);
    }
    ForkReply {
        text: sent.text.clone(),
        effort_applied: None,
        finish: sent.finish,
        usage,
        messages: Vec::new(),
        payer: None,
    }
}

/// The payer row of a fork's request that came to `sent`, attempt `run_id`: under the
/// fork's own session, with the login the request went out on and the counts its reply
/// reported, cache writes split by lifetime when the reply split them.
fn reported_usage(sent: &ForkSent) -> Usage {
    Usage {
        input: sent.usage.input,
        output: sent.usage.output,
        cache_read: sent.usage.cache_read,
        cache_write: sent.usage.cache_write,
        cache_write_5m: sent.usage.cache_write_5m,
        cache_write_1h: sent.usage.cache_write_1h,
        ..Usage::default()
    }
}

fn payer_row(fork: &ForkRecord, run_id: &str, sent: &ForkSent) -> Row {
    let usage = sent.usage.reported().then(|| reported_usage(sent));
    let mut row = fork_answer_row(
        fork,
        ForkBill {
            harness: crate::payer::feed_name(crate::runner::host::CLAUDE_CODE)
                .unwrap_or("claude-code"),
            run_id,
            provider: PROVIDER,
            model: &sent.model,
            credential_id: sent.credential_id.clone(),
            account_id: Some(sent.account_id.clone()),
            paid_credits: sent.paid_credits,
            // `credential_id` is the vault's own credential id, which the Spending Tracker
            // values the call by, so Thalamus states no charge basis of its own.
            charge_basis: None,
            outcome: sent.outcome,
            provider_request_id: sent.request_id.clone(),
            provider_response_id: sent.message_id.clone(),
            usage,
        },
    );
    row.sign_in.clone_from(&sent.sign_in);
    row
}

/// The payer row of the attempt's request, when the payer store is open and the provider got
/// at least some of the request.
fn claude_code_fork_payer(
    runner: &Runner,
    fork: &ForkRecord,
    flight: &Flight,
    sent: &ForkSent,
) -> Option<Row> {
    if !sent.reached {
        return None;
    }
    let payer = runner.payer()?;
    // Declared before its first row, should the prepare's declaration have failed.
    payer.observe_fork(fork);
    Some(payer_row(fork, &flight.run_id, sent))
}

#[cfg(test)]
mod tests;
