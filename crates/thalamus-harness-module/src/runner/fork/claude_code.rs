//! Claude Code head forks run through the gateway without starting another host process.
//!
//! Every main-thread request of a Claude Code head goes through the module's gateway, which
//! keeps the session's last few exactly as they went out, each with its reply
//! (`claude_code::gateway`'s `kept.rs`). So a fork needs no Claude Code process and writes
//! nothing to one: the gateway sends the fork's request itself, and the head's session file
//! never sees it.
//!
//! - Prepare creates nothing on the host. The fork's own session (`cc-fork-<id>`) names its
//!   request to routing and to billing.
//! - An ask's base is the newest request the head had sent by the fork's preparation, with
//!   the head's answer when that was whole by then, finished its turn and asks for no tool.
//!   A head the gateway keeps no request of that moment for (it ran nothing since the
//!   module started, or sent more than the gateway keeps since), or one that no longer
//!   holds the message it stored at the preparation (an undo), has no base: the ask is
//!   refused `fork_base_unavailable`. The base can't be rebuilt from the session file:
//!   Claude Code builds its requests from that file in ways the module can't reproduce.
//! - Routing must admit the head's account, frozen at the preparation, for each attempt
//!   ([`fork_account`]); any refusal or hold refuses the ask before anything is sent.
//! - Requests go out on the admitted account (the base's own when routing admitted none).
//!   Without an allowlist a tool call still ends the fork. With one, the shared runner
//!   authorizes each send and each call, and records each answered request before any tool
//!   wait. Only the legacy single-request path bills at the end of the ask.
use super::*;
use crate::claude_code::gateway::{ForkAsk, ForkSent};
use crate::claude_code::host::ClaudeCodeHost;
use crate::payer::report::{Row, Usage};
use cortexkit_role_llm_runner::usage::StepUsage;

/// What a Claude Code fork's own session id starts with. The session names the fork's
/// request to routing and to billing; no Claude Code process or session file holds it, and
/// the billing roots file never lists it.
pub(crate) const SESSION_PREFIX: &str = "cc-fork-";

/// Whether `session` is a Claude Code fork's own session.
pub(crate) fn is_fork_session(session: &str) -> bool {
    session.starts_with(SESSION_PREFIX)
}

/// The provider a Claude Code head's requests go to.
pub(crate) const PROVIDER: &str = "anthropic";

/// The fork attempt's account: routing must admit the head's account frozen at the fork's
/// preparation, or the attempt is refused before any request.
///
/// This is where routing's own fork admission will go once routing declares
/// `account_fork_of`: `route.account_for` for the fork's session with `fork_of` naming the
/// head's live admission and `head_turn` marked as on the parent. Until that contract is
/// published, a Claude Code fork is admitted as OpenCode 2 and Pi forks are
/// ([`Runner::fork_admit`]).
async fn fork_account(runner: &Runner, flight: &Arc<Flight>) -> Result<(), Refusal> {
    let runner = runner
        .self_ref
        .upgrade()
        .ok_or_else(|| Refusal::transient("the runner is stopping"))?;
    let flight = flight.clone();
    // Let the routing exchange finish even when the ask stops waiting for it. Routing
    // may already have reserved the account and a grant must get its release.
    tokio::spawn(async move {
        let result = runner.fork_admit(&flight).await;
        let stopped = *flight.stop.borrow();
        if let Some(admitted) = stopped.then(|| flight.take_admission()).flatten() {
            runner.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
        }
        result
    })
    .await
    .map_err(|_| Refusal::transient("the fork's routing exchange failed"))?
}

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

    /// Nothing is created for a fork: the gateway sends its requests itself.
    async fn prepare(
        &self,
        _runner: &Runner,
        _session: &SessionRecord,
        _record: &ForkRecord,
    ) -> Result<(), Refusal> {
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
        Arc::new(Flight::new(
            fork.fork_id.clone(),
            ask_id.to_owned(),
            record.attempt,
            record.run_id.clone(),
            fork.session_ref.clone(),
            fork.child.clone(),
            step,
            fork.account.clone(),
            Value::Null,
        ))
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
        let base = tokio::select! {
            biased;
            _ = stop.wait_for(|stopped| *stopped) => return failed(),
            base = lane.wait_base(&fork.session_ref, fork.based_at_ms, deadline) => base,
        }
        .ok_or_else(|| {
            base_unavailable("none of the head's requests as of the fork's preparation is kept")
        })?;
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
            effort: runner.fork_effort_hint(
                crate::claude_code::HARNESS,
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
            // The runner owns the deadline for the whole loop and drops it on cancellation.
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
        let sent = lane.ask(&base, ask).await;
        let sent = match sent {
            Ok(sent) => sent,
            Err(why) => {
                tracing::warn!(target: "runner", fork = %fork.fork_id, %why,
                    "a fork's request couldn't be sent; the question fails");
                return Ok(ForkReply::failed(RunUsage::new()));
            }
        };
        tracing::info!(target: "runner", fork = %fork.fork_id, attempt = flight.attempt,
            status = ?sent.status, answer_joins = base.answer_joins(), model = %base.model(),
            "a fork's request was sent through the Claude Code gateway");
        let mut reply = sent_reply(&sent);
        reply.effort_applied =
            effort::confirmed(effort::level(&flight.step["effort"]), sent.effort_applied);
        reply.payer = runner.claude_code_fork_payer(fork, flight, &sent);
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

    /// Nothing of a Claude Code fork is kept on the host.
    async fn end(&self, _runner: &Runner, _fork: &ForkRecord) -> bool {
        true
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
            crate::claude_code::HARNESS,
            &self.flight.fork_id,
            &self.flight.run_id,
            generation,
        );
    }

    pub(crate) async fn step(&self) -> Result<Value, Refusal> {
        let answer = self
            .runner
            .fork_step_for(
                crate::claude_code::HARNESS,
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
        self.runner.fork_step_report(
            crate::claude_code::HARNESS,
            &self.flight.fork_id,
            &self.flight.run_id,
            step,
            PROVIDER,
            &sent.model,
            step_usage(sent),
            self.runner
                .claude_code_fork_payer(self.fork, self.flight, sent),
        )
    }

    pub(crate) async fn execute(
        &self,
        step: u64,
        name: &str,
        id: &str,
        input: Value,
    ) -> crate::native_tools::Outcome {
        self.runner
            .fork_tool_execute(
                crate::claude_code::HARNESS,
                &self.flight.fork_id,
                &self.flight.run_id,
                step,
                name,
                id,
                input,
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
fn payer_row(fork: &ForkRecord, run_id: &str, sent: &ForkSent) -> Row {
    let usage = sent.usage.reported().then(|| Usage {
        input: sent.usage.input,
        output: sent.usage.output,
        cache_read: sent.usage.cache_read,
        cache_write: sent.usage.cache_write,
        cache_write_5m: sent.usage.cache_write_5m,
        cache_write_1h: sent.usage.cache_write_1h,
        ..Usage::default()
    });
    fork_answer_row(
        fork,
        ForkBill {
            harness: crate::payer::feed_name(crate::claude_code::HARNESS).unwrap_or("claude-code"),
            run_id,
            provider: PROVIDER,
            model: &sent.model,
            credential_id: sent.credential_id.clone(),
            account_id: Some(sent.account_id.clone()),
            charge_basis: sent.charge_basis.map(str::to_owned),
            outcome: sent.outcome,
            provider_request_id: sent.request_id.clone(),
            provider_response_id: sent.message_id.clone(),
            usage,
        },
    )
}

impl Runner {
    /// The payer row of the attempt's request, when the payer store is open and the
    /// provider answered the request. As with the gateway's own rows, a request that never
    /// reached the provider is billed nothing.
    fn claude_code_fork_payer(
        &self,
        fork: &ForkRecord,
        flight: &Flight,
        sent: &ForkSent,
    ) -> Option<Row> {
        sent.status?;
        let payer = self.payer()?;
        // Declared before its first row, should the prepare's declaration have failed.
        payer.observe_fork(fork);
        Some(payer_row(fork, &flight.run_id, sent))
    }
}

#[cfg(test)]
mod tests;
